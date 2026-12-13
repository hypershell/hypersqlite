# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0


"""The planner: a query becomes fragments, a combine and a schedule, or one DuckDB statement.

1. Resolve the condition against the store's clock (`Task.id.since('2h')` becomes an id range)
   and AND in the scope.
2. Prune: the engine's plan keeps the chunks whose recorded bounds may match.
3. Split by operator:

   | Query | Per chunk (SQLite) | Combine | Schedule |
   |---|---|---|---|
   | rows | same SQL | concatenate | in order, calling thread (a limit stops early) |
   | rows, ordered | same SQL, ORDER BY | k-way merge | in order, calling thread |
   | rows, ordered, limit | top N | k-way merge, first N | in order, calling thread |
   | newest(n) | top N by key | first N by key | newest chunk first, stop early |
   | get(key) | point lookup | first hit | newest chunk first, stop |
   | count, sum, min, max, avg | partials (avg as sum and count) | reduce | pool past threshold |
   | group | partial groups | merge by group key | pool past threshold |
   | join to an ordinary table | join, index.db attached | concatenate | in order, calling thread |
   | median, count_distinct, quantile | none | none | whole query in DuckDB |

4. Route: SQLite fragments on the chunk files, or the whole query in DuckDB over the chunks'
   Parquet replicas (`engine='duckdb'` forces it, for the oracle). The only automatic DuckDB
   route is an aggregate with no per-chunk part; an integer sum that overflows in a SQLite
   partial is run again in DuckDB, whose sum is exact (HUGEINT).

The pool (the thread rule): only partial aggregates use it, and only when the plan keeps more
chunks than the store's `parallel_after`; everything else runs in the calling thread.

NULLs sort first ascending and last descending, as SQLite does, and both dialects are told so
(DuckDB's default puts them last both ways, E16).
"""

from __future__ import annotations

import heapq
import math
import sqlite3
import uuid
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from datetime import datetime
from typing import TYPE_CHECKING, Any

from hypersqlite.catalog import quote
from hypersqlite.chunk import chunk_path
from hypersqlite.duck import DuckSession
from hypersqlite.execute import Executor, Fragment
from hypersqlite.expr import Agg, Order, resolve
from hypersqlite.model import ColumnInfo, ModelInfo, info_of
from hypersqlite.predicate import And, Pred, row_sql
from hypersqlite.query import Query

if TYPE_CHECKING:
    from hypersqlite.store import Store

__all__ = ['Planned', 'plan', 'decoder']


# ---------------------------------------------------------------- decoding


def _converter(info: ColumnInfo) -> Callable[[Any], Any] | None:
    if info.python is uuid.UUID:
        return lambda v: v if v is None or isinstance(v, uuid.UUID) else uuid.UUID(bytes=v)
    if info.python is datetime:
        return lambda v: v if v is None or isinstance(v, datetime) else datetime.fromisoformat(v)
    return None


def decoder(row_type: type, sources: Sequence[ColumnInfo | Agg[Any] | None]) -> Callable:
    """rows (tuples in `sources` order) to row_type instances, converting UUID and datetime.

    The fields are keyword-only, so each row is built with keywords (E14 compares the paths).
    """
    names = row_type.__struct_fields__  # type: ignore[attr-defined]
    convert = [
        (i, c) for i, s in enumerate(sources) if isinstance(s, ColumnInfo) and (c := _converter(s))
    ]

    def decode(rows: list[tuple]) -> list[Any]:
        out = []
        for found in rows:
            row = list(found)
            for i, fn in convert:
                row[i] = fn(row[i])
            out.append(row_type(**dict(zip(names, row, strict=True))))
        return out

    return decode


# ---------------------------------------------------------------- the plan


@dataclass
class Planned:
    """What a query will do: inspect it with explain()."""

    query: Query[Any]
    operator: str
    route: str  # 'sqlite' or 'duckdb'
    schedule: str  # 'in order', 'pool', 'newest first, stop early', 'one statement', ...
    fragments: list[Fragment] = field(default_factory=list)
    considered: int | Callable[[], int] = 0  # a callable counts when explain() asks
    duck_sql: str = ''
    duck_params: list[Any] = field(default_factory=list)
    predicate: Pred | None = None
    run: Callable[[], list[Any]] = field(default=lambda: [], repr=False)

    def explain(self) -> str:
        lines = [
            f'query: {self.operator} on {self.query.model.__name__}',
            f'route: {self.route}, {self.schedule}',
            f'predicate: {self.predicate}',
        ]
        if self.route == 'duckdb':
            lines.append(f'duckdb: {self.duck_sql}')
        else:
            total = self.considered() if callable(self.considered) else self.considered
            if self.operator == 'newest':
                lines.append(f'chunks: walked newest first until the rows are found, of {total}')
            else:
                lines.append(f'chunks: {len(self.fragments)} kept of {total}')
            if self.fragments:
                lines.append(f'per chunk: {self.fragments[0].sql}')
        return '\n'.join(lines)


def _scoped(store: Store, query: Query[Any]) -> Pred | None:
    parts: list[Pred] = []
    if query.condition is not None:
        parts.append(query.condition.pred)
    for scope in store.scope:
        if scope.models == {query.model}:
            parts.append(scope.pred)
    now = store.engine.clock()
    if not parts:
        return None
    return resolve(parts[0] if len(parts) == 1 else And(tuple(parts)), now)


class _Sql:
    """Builds one statement for a dialect; table prefixes differ per route."""

    def __init__(self, query: Query[Any], dialect: str, base: str, joined: str | None) -> None:
        self.q, self.dialect, self.base, self.joined_table = query, dialect, base, joined
        self.params: list[Any] = []
        self.minfo: ModelInfo = info_of(query.model)

    def col(self, info: ColumnInfo) -> str:
        alias = 't' if info.model is self.q.model else 'j'
        return f'{alias}.{quote(info.name)}'

    def where(self, pred: Pred | None, model: ModelInfo) -> str:
        # Only a uuid key needs the engine's key conversion (a UUID in DuckDB, bytes in SQLite).
        key = model.key if model.key_info.python is uuid.UUID else None
        sql, params = row_sql(pred, self.dialect, key=key)
        self.params.extend(params)
        return sql

    def from_clause(self, pred: Pred | None, filtered: bool = True) -> str:
        """FROM the base (filtered in a subquery) and the joined table (filtered likewise)."""
        if filtered and pred is not None:
            base = f'(SELECT * FROM {self.base} WHERE {self.where(pred, self.minfo)}) AS t'
        else:
            base = f'{self.base} AS t'
        if self.q.joined is None:
            return base
        jinfo = info_of(self.q.joined)
        ref = self.q.ref_to(self.q.joined)
        jpred = self.q.join_condition.pred if self.q.join_condition is not None else None
        joined = self.joined_table
        if jpred is not None:
            joined = f'(SELECT * FROM {joined} WHERE {self.where(jpred, jinfo)})'
        return f'{base} JOIN {joined} AS j ON t.{quote(ref.name)} = j.{quote(jinfo.key)}'

    def order_by(self, orders: Sequence[Order] | None = None) -> str:
        orders = self.q.orders if orders is None else orders
        if not orders:
            return ''
        terms = [
            f'{self.col(o.info)} {"DESC NULLS LAST" if o.desc else "ASC NULLS FIRST"}'
            for o in orders
        ]
        return ' ORDER BY ' + ', '.join(terms)


def total_order(query: Query[Any], sources: Sequence[ColumnInfo]) -> tuple[Order, ...]:
    """The query's order, with the model's key appended when it is selected and not there yet.

    Rows that tie on the order columns would otherwise come back in whatever order each engine
    reads them, and a limit would keep different rows on different routes.
    """
    if not query.orders:
        return ()
    key = info_of(query.model).key_info
    if any(o.info is key for o in query.orders) or key not in sources:
        return query.orders
    return (*query.orders, Order(key, False))


def _row_sources(query: Query[Any]) -> list[ColumnInfo]:
    if query.row is None:
        return list(info_of(query.model).columns.values())
    return [source for _, source in query.fields]  # type: ignore[misc]


def _partials(agg: Agg[Any], col: Callable[[ColumnInfo], str]) -> list[str]:
    c = col(agg.info) if agg.info is not None else None
    match agg.kind:
        case 'count':
            return ['count(*)' if c is None else f'count({c})']
        case 'sum':
            return [f'sum({c})']
        case 'min' | 'max':
            return [f'{agg.kind}({c})']
        case 'avg':
            return [f'sum({c})', f'count({c})']
    raise ValueError(f'{agg.kind} has no per-chunk part')


def _combine(agg: Agg[Any], parts: list[list[Any]]) -> Any:
    """Reduce one aggregate's partials (one list per chunk)."""
    match agg.kind:
        case 'count':
            return sum(p[0] for p in parts)
        case 'sum':
            found = [p[0] for p in parts if p[0] is not None]
            if not found:
                return None
            if any(isinstance(v, float) for v in found):
                return math.fsum(found)
            return sum(found)
        case 'min':
            found = [p[0] for p in parts if p[0] is not None]
            return min(found) if found else None
        case 'max':
            found = [p[0] for p in parts if p[0] is not None]
            return max(found) if found else None
        case 'avg':
            n = sum(p[1] for p in parts)
            total = [p[0] for p in parts if p[0] is not None]
            return math.fsum(total) / n if n else None
    raise ValueError(agg.kind)


def _duck_agg(agg: Agg[Any], col: Callable[[ColumnInfo], str]) -> str:
    c = col(agg.info) if agg.info is not None else None
    match agg.kind:
        case 'count':
            return 'count(*)' if c is None else f'count({c})'
        case 'sum':
            # fsum: compensated, as SQLite's sum(); a HUGEINT sum comes back as a Python int
            return f'sum({c})' if agg.info.python is int else f'fsum({c})'  # type: ignore[union-attr]
        case 'count_distinct':
            return f'count(DISTINCT {c})'
        case 'quantile':
            return f'quantile_cont({c}, {agg.arg!r})'
        case _:
            return f'{agg.kind}({c})'


def _null_first(value: Any) -> tuple[bool, Any]:
    return (value is not None, value)


class _Desc:
    __slots__ = ('v',)

    def __init__(self, v: Any) -> None:
        self.v = v

    def __lt__(self, other: _Desc) -> bool:
        return other.v < self.v

    def __eq__(self, other: object) -> bool:
        return isinstance(other, _Desc) and self.v == other.v


def _sort_key(positions: list[tuple[int, bool]]) -> Callable[[tuple], tuple]:
    """A merge key matching ORDER BY ... ASC NULLS FIRST / DESC NULLS LAST."""

    def key(row: tuple) -> tuple:
        out = []
        for i, desc in positions:
            k = _null_first(row[i])
            out.append(_Desc(k) if desc else k)
        return tuple(out)

    return key


def plan(store: Store, query: Query[Any], *, engine: str | None = None) -> Planned:
    """Plan a query on a store (its scope and clock), without running it."""
    minfo = info_of(query.model)
    pred = _scoped(store, query)
    whole = query.is_aggregate and not query.distributive
    route = 'duckdb' if (engine == 'duckdb' or whole) else 'sqlite'
    if engine == 'sqlite' and whole:
        raise ValueError('median, count_distinct and quantile run in DuckDB only')
    if route == 'duckdb':
        return _plan_duck(store, query, minfo, pred)
    return _plan_sqlite(store, query, minfo, pred)


def _chunks(
    store: Store, minfo: ModelInfo, pred: Pred | None
) -> tuple[list[Any], Callable[[], int]]:
    if not minfo.hyper:
        return [None], lambda: 1
    engine_plan = store.engine.site.plan(minfo.table, pred, prune=not store.engine.test_mode)
    return list(engine_plan.chunks), lambda: engine_plan.considered


def _plan_sqlite(store: Store, query: Query[Any], minfo: ModelInfo, pred: Pred | None) -> Planned:
    index = store.engine.path / 'index.db'
    planned: dict[str, Any] = {}

    def chunk_refs() -> list[Any]:  # planned when a schedule needs every chunk kept
        if 'refs' not in planned:
            planned['refs'], planned['considered'] = _chunks(store, minfo, pred)
        return planned['refs']

    def considered() -> int:
        if 'considered' in planned:
            return planned['considered']()
        return _chunks(store, minfo, pred)[1]()

    hyper = minfo.hyper
    base = f'main.{quote(minfo.table)}'
    joined = None
    if query.joined is not None:
        prefix = 'idx' if hyper else 'main'
        joined = f'{prefix}.{quote(info_of(query.joined).table)}'
    b = _Sql(query, 'sqlite', base, joined)
    from_clause = b.from_clause(pred)
    row_type = query.row or query.model

    def fragment(ref: Any, sql: str, params: list[Any]) -> Fragment:
        if ref is None:
            return Fragment(None, index, sql, tuple(params))
        path = chunk_path(store.engine.path, minfo.table, ref.id)
        store.engine.site._ensure_file(minfo.table, ref.id)
        return Fragment(
            ref.id,
            path,
            sql,
            tuple(params),
            ref.key_max,
            index if joined else None,
            reach=ref.reach,
        )

    def fragments(sql: str, params: list[Any]) -> list[Fragment]:
        return [fragment(ref, sql, params) for ref in chunk_refs()]

    ex: Executor = store.executor
    if query.is_aggregate:
        groups = [b.col(g) for g in query.groups]
        partial_cols: list[str] = []
        spans: list[tuple[str, Agg[Any], int, int]] = []
        for name, agg in query.aggs:
            parts = _partials(agg, b.col)
            start = len(groups) + len(partial_cols)
            partial_cols += parts
            spans.append((name, agg, start, start + len(parts)))
        select = ', '.join(groups + partial_cols)
        group_by = f' GROUP BY {", ".join(groups)}' if groups else ''
        sql = f'SELECT {select} FROM {from_clause}{group_by}'
        frags = fragments(sql, b.params)
        ng = len(groups)

        def run_agg() -> list[Any]:
            try:
                parts = ex.partials(frags)
            except sqlite3.OperationalError as error:
                if 'integer overflow' not in str(error):
                    raise
                return _plan_duck(store, query, minfo, pred).run()  # an exact sum (HUGEINT)
            merged: dict[tuple, list[list[Any]]] = {}
            for rows in parts:
                for row in rows:
                    merged.setdefault(tuple(row[:ng]), []).append(list(row))
            if not groups and not merged:
                merged[()] = []
            out_rows = []
            for gkey, rows in merged.items():
                values = dict(zip([g.name for g in query.groups], gkey, strict=True))
                for name, agg, lo, hi in spans:
                    values[name] = _combine(agg, [r[lo:hi] for r in rows])
                if not groups and not rows:  # no chunk at all: count 0, the rest NULL
                    values = {
                        name: (0 if agg.kind == 'count' else None) for name, agg, _, _ in spans
                    }
                out_rows.append(values)
            out_rows.sort(key=lambda v: tuple(_null_first(v[g.name]) for g in query.groups))
            if query.row is None:
                return out_rows
            names = query.row.__struct_fields__  # type: ignore[attr-defined]
            return [query.row(**{n: v[n] for n in names}) for v in out_rows]

        return Planned(
            query, 'group' if groups else 'aggregate', 'sqlite',
            f'pool of {ex.workers}' if ex.parallel(frags) else 'in order', frags,
            considered, predicate=pred, run=run_agg,
        )  # fmt: skip

    sources = _row_sources(query)
    select = ', '.join(b.col(s) for s in sources)
    limit = f' LIMIT {query.limit_}' if query.limit_ is not None else ''
    orders = total_order(query, sources)
    sql = f'SELECT {select} FROM {from_clause}{b.order_by(orders)}{limit}'
    decode = decoder(row_type, sources)
    key_pos = next((i for i, s in enumerate(sources) if s.key and s.model is query.model), None)
    newest = (
        hyper
        and query.limit_ is not None
        and len(query.orders) == 1
        and query.orders[0].info.key
        and query.orders[0].desc
        and key_pos is not None
        and query.joined is None
    )
    if newest:
        site, prune = store.engine.site, not store.engine.test_mode

        def run_newest() -> list[Any]:
            from operator import itemgetter

            walked = (
                fragment(ref, sql, b.params) for ref in site.walk(minfo.table, pred, prune=prune)
            )
            return decode(ex.newest(walked, query.limit_ or 0, key=itemgetter(key_pos)))  # type: ignore[arg-type]

        return Planned(
            query, 'newest', 'sqlite', 'newest chunk first, stop early', [], considered,
            predicate=pred, run=run_newest,
        )  # fmt: skip
    frags = fragments(sql, b.params)
    if orders:
        positions = []
        for o in orders:
            if o.info not in sources:
                raise TypeError(f'order by {o.info.qualname}: select it too')
            positions.append((sources.index(o.info), o.desc))
        key = _sort_key(positions)

        def run_merge() -> list[Any]:
            runs = ex.each(frags)
            merged = heapq.merge(*runs, key=key)
            if query.limit_ is not None:
                merged = (row for _, row in zip(range(query.limit_), merged, strict=False))
            return decode(list(merged))

        return Planned(
            query, 'rows, ordered', 'sqlite', 'in order, k-way merge', frags, considered,
            predicate=pred, run=run_merge,
        )  # fmt: skip

    def run_rows() -> list[Any]:
        if query.limit_ is not None:  # stop once the limit is held
            return decode(ex.until(frags, query.limit_))
        return decode([row for part in ex.each(frags) for row in part])

    return Planned(
        query, 'join' if query.joined else 'rows', 'sqlite', 'in order', frags, considered,
        predicate=pred, run=run_rows,
    )  # fmt: skip


def _plan_duck(store: Store, query: Query[Any], minfo: ModelInfo, pred: Pred | None) -> Planned:
    """The whole query in DuckDB, over the kept chunks' replicas (the engine's DuckSession)."""
    joined = quote(info_of(query.joined).table) if query.joined is not None else None
    b = _Sql(query, 'duckdb', quote(minfo.table), joined)
    from_clause = b.from_clause(pred, filtered=False)  # the session's view holds the predicate
    if query.is_aggregate:
        groups = [b.col(g) for g in query.groups]
        aggs = [_duck_agg(agg, b.col) for _, agg in query.aggs]
        group_by = f' GROUP BY {", ".join(groups)}' if groups else ''
        order = f' ORDER BY {", ".join(g + " ASC NULLS FIRST" for g in groups)}' if groups else ''
        sql = f'SELECT {", ".join(groups + aggs)} FROM {from_clause}{group_by}{order}'
        names = [g.name for g in query.groups] + [n for n, _ in query.aggs]
        sources: list[Any] = [*query.groups, *[a for _, a in query.aggs]]
    else:
        sources = _row_sources(query)
        limit = f' LIMIT {query.limit_}' if query.limit_ is not None else ''
        sql = (
            f'SELECT {", ".join(b.col(s) for s in sources)} FROM {from_clause}'
            f'{b.order_by(total_order(query, sources))}{limit}'
        )
        names = [s.name for s in sources]

    def run_duck() -> list[Any]:
        engine_plan = (
            store.engine.site.plan(minfo.table, pred, prune=not store.engine.test_mode)
            if minfo.hyper
            else None
        )
        tables = [info_of(query.joined).table] if query.joined is not None else []
        if engine_plan is None:
            session = DuckSession(store.engine.site, [], tables=[minfo.table, *tables])
        else:
            session = DuckSession(store.engine.site, [engine_plan], tables=tables)
        with session:
            rows = session.execute(sql, b.params or None).fetchall()
        if query.is_aggregate:
            dicts = [dict(zip(names, row, strict=True)) for row in rows]
            if query.row is None:
                return dicts
            fields = query.row.__struct_fields__  # type: ignore[attr-defined]
            return [query.row(**{n: d[n] for n in fields}) for d in dicts]
        return decoder(query.row or query.model, sources)(rows)

    return Planned(
        query, 'whole query' if query.is_aggregate else 'rows', 'duckdb', 'one statement',
        duck_sql=sql, duck_params=b.params, predicate=pred, run=run_duck,
    )  # fmt: skip
