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
   | count, sum, min, max, avg | partials (avg as sum and count) | reduce | pool on rows |
   | group | partial groups | merge by group key | pool on rows |
   | join to an ordinary table | join, index.db attached | concatenate | in order, calling thread |
   | median, count_distinct, quantile | none | none | whole query in DuckDB |

   A read of rows (first, all, newest) whose condition holds a Mapped column equal to one value,
   alone or under AND, on a store with no scope on the model, reads through the column's map
   (hypersqlite.maps): the chunks the map names and the ones it cannot vouch for, in the same
   order as without it. Every other query, and every write by condition, plans as above.

4. Route: SQLite fragments on the chunk files, or the whole query in DuckDB over the chunks'
   Parquet replicas (`engine='duckdb'` forces it, for the oracle). Median, count_distinct and
   quantile always run in DuckDB. A distributive aggregate splits: the sealed chunks it keeps
   with fresh replicas run as one DuckDB statement of partials when their recorded rows exceed
   `duck_rows + duck_rows_per_chunk × those chunks` (E20, E21), and every other chunk (live,
   dirty, a stale replica) as SQLite partials; with no other chunk, the whole query runs in
   DuckDB. An integer sum that overflows in a SQLite partial is run again in DuckDB, whose sum
   is exact (HUGEINT).

Threads (the thread rule): the store's `workers` is the most a query uses. Only partial
aggregates use the pool, and only when the plan keeps two or more chunks averaging the store's
`parallel_rows`; everything else runs in the calling thread. DuckDB runs with `workers` threads.

NULLs sort first ascending and last descending, as SQLite does, and both dialects are told so
(DuckDB's default puts them last both ways, E16).
"""

from __future__ import annotations

import heapq
import math
import sqlite3
import uuid
from collections.abc import Callable, Collection, Sequence
from dataclasses import dataclass, field, replace
from datetime import datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any

from hypersqlite import maps
from hypersqlite.catalog import key_index, quote
from hypersqlite.chunk import chunk_path
from hypersqlite.duck import DuckSession, exact_filter
from hypersqlite.errors import NotExactError, ScopeError, TransactionError
from hypersqlite.execute import WALK_ROWS, Executor, Fragment, StandIn
from hypersqlite.expr import Agg, Order, resolve
from hypersqlite.guard import WALK_VIEW, private, view_of
from hypersqlite.model import ColumnInfo, ModelInfo, info_of
from hypersqlite.predicate import (
    And,
    Atom,
    Or,
    Pred,
    _conjuncts,
    _sqlite_value,
    flat_items,
    join_depth,
    keeps_all,
    key_range,
    normalize,
    row_sql,
    window,
)
from hypersqlite.query import Query

if TYPE_CHECKING:
    from hypersqlite.site import Plan as SitePlan
    from hypersqlite.store import Store

__all__ = ['Planned', 'plan', 'decoder']


# ---------------------------------------------------------------- decoding


def _converter(info: ColumnInfo) -> Callable[[Any], Any] | None:
    if info.python is uuid.UUID:
        return lambda v: v if v is None or isinstance(v, uuid.UUID) else uuid.UUID(bytes=v)
    if info.python is datetime:
        return lambda v: v if v is None or isinstance(v, datetime) else datetime.fromisoformat(v)
    if info.python is bool:
        return lambda v: v if v is None else bool(v)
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
    route: str  # 'sqlite', 'duckdb', or 'split' (fresh replicas in DuckDB, the rest on SQLite)
    schedule: str  # 'in order', 'pool', 'newest first, stop early', 'one statement', ...
    fragments: list[Fragment] = field(default_factory=list)  # the SQLite chunks
    considered: int | Callable[[], int] = 0  # a callable counts when explain() asks
    duck_sql: str = ''
    duck_params: list[Any] = field(default_factory=list)
    predicate: Pred | None = None
    routed: str = ''  # why a distributive aggregate went to DuckDB (whole, or split)
    duck_chunks: int = 0  # on a split plan: the fresh replicas its DuckDB part reads
    run: Callable[[], list[Any]] = field(default=lambda: [], repr=False)

    def explain(self) -> str:
        lines = [
            f'query: {self.operator} on {self.query.model.__name__}',
            f'route: {self.route}, {self.schedule}',
            f'predicate: {self.predicate}',
        ]
        if self.route == 'duckdb':
            if self.routed:
                lines.append(f'routed: {self.routed}')
            lines.append(f'duckdb: {self.duck_sql}')
        else:
            total = self.considered() if callable(self.considered) else self.considered
            if self.operator == 'newest':
                lines.append(f'chunks: walked newest first until the rows are found, of {total}')
            elif self.route == 'split':
                lines.append(f'routed: {self.routed}')
                lines.append(
                    f'chunks: {self.duck_chunks + len(self.fragments)} kept of {total}: '
                    f'{self.duck_chunks} fresh replicas in DuckDB, {len(self.fragments)} on SQLite'
                )
                lines.append(f'duckdb partials: {self.duck_sql}')
            else:
                lines.append(f'chunks: {len(self.fragments)} kept of {total}')
            if self.fragments:
                lines.append(f'per chunk: {self.fragments[0].sql}')
        return '\n'.join(lines)


def _scoped(store: Store, query: Query[Any]) -> Pred | None:
    """The query's condition and the model's scope, ANDed and resolved against the clock.

    A join to a model the store scopes is refused: its rows would come through unfiltered.
    """
    return _scoped_parts(store, query)[0]


def _scoped_parts(store: Store, query: Query[Any]) -> tuple[Pred | None, Pred | None]:
    """The query's condition and the model's scope ANDed, and the scope alone (None: the
    store does not scope the model), both resolved at one reading of the clock."""
    if query.joined is not None and any(s.models == {query.joined} for s in store.scope):
        raise ScopeError(f'a join to {query.joined.__name__}, which this store scopes')
    scopes = [scope.pred for scope in store.scope if scope.models == {query.model}]
    parts = scopes if query.condition is None else [query.condition.pred, *scopes]
    if not parts:
        return None, None
    now = store.engine.clock()
    pred = resolve(parts[0] if len(parts) == 1 else And(tuple(parts)), now)
    if not scopes:
        return pred, None
    return pred, resolve(scopes[0] if len(scopes) == 1 else And(tuple(scopes)), now)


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
            # a float sum carries its count: SQLite gives NULL for a NaN sum (inf + -inf), and
            # a NULL sum over counted values poisons the total as it would in one statement
            return [f'sum({c})', f'count({c})'] if _floats(agg) else [f'sum({c})']
        case 'min' | 'max':
            return [f'{agg.kind}({c})']
        case 'avg':
            return [f'sum({c})', f'count({c})']
    raise ValueError(f'{agg.kind} has no per-chunk part')


def _floats(agg: Agg[Any]) -> bool:
    return agg.info is not None and agg.info.python is float


def _fsum(values: list[float]) -> float | None:
    """A compensated sum as SQLite gives it: NULL where the sum is NaN (inf + -inf)."""
    try:
        total = math.fsum(values)
    except ValueError:  # inf and -inf
        return None
    return None if math.isnan(total) else total


def _combine(agg: Agg[Any], parts: list[list[Any]]) -> Any:
    """Reduce one aggregate's partials (one list per chunk)."""
    match agg.kind:
        case 'count':
            return sum(p[0] for p in parts)
        case 'sum':
            if any(len(p) > 1 and p[0] is None and p[1] for p in parts):
                return None  # a NaN partial: the whole sum is NaN, NULL as SQLite gives it
            found = [p[0] for p in parts if p[0] is not None]
            if not found:
                return None
            if any(isinstance(v, float) for v in found):
                return _fsum(found)
            return sum(found)
        case 'min':
            found = [p[0] for p in parts if p[0] is not None]
            return min(found) if found else None
        case 'max':
            found = [p[0] for p in parts if p[0] is not None]
            return max(found) if found else None
        case 'avg':
            if any(p[0] is None and p[1] for p in parts):
                return None  # a NaN partial, as for sum
            n = sum(p[1] for p in parts)
            total = _fsum([p[0] for p in parts if p[0] is not None])
            return total / n if n and total is not None else None
    raise ValueError(agg.kind)


def _duck_agg(agg: Agg[Any], col: Callable[[ColumnInfo], str]) -> str:
    c = col(agg.info) if agg.info is not None else None
    match agg.kind:
        case 'count':
            return 'count(*)' if c is None else f'count({c})'
        case 'sum':
            # fsum: compensated, as SQLite's sum(); a HUGEINT sum comes back as a Python int
            whole = agg.info.python in (int, bool)  # type: ignore[union-attr]
            return f'sum({c})' if whole else f'fsum({c})'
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


def plan(
    store: Store, query: Query[Any], *, engine: str | None = None, maps: bool = True
) -> Planned:
    """Plan a query on a store (its scope and clock), without running it. `maps=False`: never
    through a map (a write by condition)."""
    minfo = info_of(query.model)
    pred, scope = _scoped_parts(store, query)
    whole = query.is_aggregate and not query.distributive
    route = 'duckdb' if (engine == 'duckdb' or whole) else 'sqlite'
    if engine == 'sqlite' and whole:
        raise ValueError('median, count_distinct and quantile run in DuckDB only')
    if route == 'duckdb':
        return _plan_duck(store, query, minfo, pred)
    mapped = _mapped(store, query, minfo, pred) if maps else None
    return _plan_sqlite(store, query, minfo, pred, route=engine is None, mapped=mapped, scope=scope)


def _mapped(
    store: Store, query: Query[Any], minfo: ModelInfo, pred: Pred | None
) -> tuple[maps.MapInfo, tuple[Any, ...]] | None:
    """The map a read of rows goes through, and the values it asks for, or None.

    A read of rows (no aggregate, no join) of a hyper model the store does not scope, whose
    condition holds a mapped column equal to one value, or in a list of them, at its top level
    (alone, or under AND). Of two such items, the one with fewer values (the first on a tie).
    A condition SQLite might refuse without the map reads without it, as it would today: one
    holding more values in all than `maps.longest`, or deeper than `maps.deepest` as its search
    of index.db would build it (`_depth`).
    """
    if not minfo.hyper or pred is None or query.is_aggregate or query.joined is not None:
        return None
    if any(scope.models == {query.model} for scope in store.scope):
        return None  # a row scope (a role's, or scoped()): read as without a map
    from hypersqlite.predicate import _conjuncts, normalize

    normal = normalize(pred)
    best: tuple[maps.MapInfo, tuple[Any, ...]] | None = None
    for item in _conjuncts(normal):
        if isinstance(item, Atom) and item.op in ('=', 'in') and item.values:
            found = store._map_for(minfo.table, item.column)
            if found is not None:
                values = tuple(dict.fromkeys(_sqlite_value(v) for v in item.values))
                if best is None or len(values) < len(best[1]):
                    best = found, values
    if best is None:
        return None
    site = store.engine.site
    if _count_values(normal) > maps.longest(site.index):
        return None
    if _depth(normal, site.info(minfo.table).stats) > maps.deepest(site.index):
        return None
    return best


def _depth(pred: Pred, bounded: Collection[str]) -> int:
    """The depth of the condition on chunk bounds that `bounds_sql` builds from a normalized
    condition, as SQLite counts it, or a little over: an atom is at most four deep (a comparison
    of both bounds under NOT), a list on a column with bounds is a join of ORs (`join_depth`)
    above such atoms, and AND and OR are a join above their deepest item."""
    if isinstance(pred, And | Or):
        items = flat_items(pred)
        return join_depth(len(items)) + max((_depth(item, bounded) for item in items), default=0)
    if isinstance(pred, Atom) and pred.op in ('in', 'not in') and pred.column in bounded:
        return join_depth(len(pred.values)) + 4
    return 4


def _count_values(pred: Pred) -> int:
    """The values a normalized condition binds, over all its atoms."""
    if isinstance(pred, And | Or):
        return sum(_count_values(item) for item in pred.items)
    return len(pred.values) if isinstance(pred, Atom) else 0


def _engine_plan(store: Store, minfo: ModelInfo, pred: Pred | None) -> SitePlan:
    return store.engine.site.plan(minfo.table, pred, prune=not store.engine.test_mode)


def _chunks(
    store: Store, minfo: ModelInfo, pred: Pred | None
) -> tuple[list[Any], Callable[[], int], SitePlan | None]:
    if not minfo.hyper:
        return [None], lambda: 1, None
    engine_plan = _engine_plan(store, minfo, pred)
    return list(engine_plan.chunks), lambda: engine_plan.considered, engine_plan


def _route_refs(
    store: Store, query: Query[Any], minfo: ModelInfo, pred: Pred | None, refs: Sequence[Any]
) -> Sequence[Any]:
    """The chunks the routing rule is applied to: the plan's, or for a role with a row scope
    the chunks its budget counts (`counted_refs`). The plan's would move the route, and
    DuckDB's float sums with it, at a key or value the role cannot see."""
    if not refs or refs[0] is None:
        return refs
    if query.model not in store.windowed and query.model not in store.edged:
        return refs
    return counted_refs(store, query.model, minfo, pred, refs)


def counted_refs(
    store: Store,
    model: type,
    minfo: ModelInfo,
    pred: Pred | None,
    refs: Sequence[Any] | None = None,
) -> list[Any]:
    """The chunks a role's budget counts, and its route follows, for a hyper model's query
    (`pred`, the scope's included). A scope on another column (`store.windowed`): the chunks
    the bounds on the key keep, widened to whole milliseconds. A scope on the key alone
    (`store.edged`): the chunks the plan keeps, and every chunk the scope cuts (rows on both
    sides of its bounds) that the bounds on the key keep, since a cut chunk's Stat bounds cover
    rows the role cannot see. Any other store: the plan's chunks (`refs`, else planned).

    For either kind of role, a sealed chunk under a write is judged by the bounds on the key it
    recorded (`Site.recorded`), as it would be if clean: every plan keeps such a chunk, and
    counting it wherever it lies would show where another caller writes. The plan that runs
    still keeps it."""
    if model in store.windowed:
        bounds = window(pred, minfo.key)
        return _recorded(store, minfo, bounds, _engine_plan(store, minfo, bounds).chunks)
    found = list(refs) if refs is not None else list(_engine_plan(store, minfo, pred).chunks)
    if model not in store.edged:
        return found
    scope = store._scope_of(model)
    kept = {ref.id for ref in found if not _written(ref)}
    keyed = _key_only(pred, minfo.key)
    return [
        ref
        for ref in _recorded(store, minfo, keyed, _engine_plan(store, minfo, keyed).chunks)
        if ref.id in kept
        or _written(ref)  # kept by its recorded bounds on the key alone
        or ref.key_min is None
        or ref.key_max is None  # a live chunk: no bounds recorded, always kept
        or not keeps_all(scope, minfo.key, ref.key_min, ref.key_max)
    ]


def _written(ref: Any) -> bool:
    """A sealed chunk under a write: its plan entry carries no bounds, its tracking row does."""
    return ref.state == 'sealed' and bool(ref.dirty)


def _recorded(store: Store, minfo: ModelInfo, pred: Pred | None, refs: Sequence[Any]) -> list:
    """The chunks of a plan on the key alone, with each one under a write kept only if the
    bounds on the key it recorded may match `pred`."""
    written = [ref.id for ref in refs if _written(ref)]
    if not written or store.engine.test_mode:  # test mode prunes nothing, so nor does this
        return list(refs)
    kept = store.engine.site.recorded(minfo.table, pred, written)
    return [ref for ref in refs if not _written(ref) or ref.id in kept]


def _key_only(pred: Pred | None, key: str) -> Pred | None:
    """A condition's top-level comparisons on the key, and nothing else (None: no such one)."""
    from hypersqlite.predicate import Atom, _conjuncts, normalize

    if pred is None:
        return None
    parts = [p for p in _conjuncts(normalize(pred)) if isinstance(p, Atom) and p.column == key]
    if not parts:
        return None
    return parts[0] if len(parts) == 1 else And(tuple(parts))


def _routed(store: Store, query: Query[Any], refs: Sequence[Any]) -> str:
    """Why a distributive aggregate over these chunks runs in DuckDB, or '' to stay on SQLite.

    Every chunk sealed and clean with a fresh replica, and their recorded rows over
    `duck_rows + duck_rows_per_chunk × chunks`. A join stays on SQLite.
    """
    if store.duck_rows is None or query.joined is not None or not refs or refs[0] is None:
        return ''
    if not all(ref.fresh and ref.rows is not None for ref in refs):
        return ''
    rows = sum(ref.rows for ref in refs)
    bar = store.duck_rows + store.duck_rows_per_chunk * len(refs)
    if rows <= bar:
        return ''
    return f'{rows} rows in {len(refs)} fresh replicas, over {bar}'


def _split(store: Store, query: Query[Any], refs: Sequence[Any]) -> tuple[list, list, str]:
    """The split plan's parts (fresh replicas for DuckDB, the rest for SQLite) and why, or
    ([], [], '') to keep every chunk on SQLite.

    The routing rule, applied to the plan's sealed chunks with fresh replicas: their recorded
    rows over `duck_rows + duck_rows_per_chunk × fresh chunks`. Every other chunk (live, dirty,
    a stale replica) stays on SQLite. A join stays on SQLite.
    """
    if store.duck_rows is None or query.joined is not None or not refs or refs[0] is None:
        return [], [], ''
    fresh = [ref for ref in refs if ref.fresh and ref.rows is not None]
    rest = [ref for ref in refs if not (ref.fresh and ref.rows is not None)]
    if not fresh or not rest:
        return [], [], ''  # none to route, or all of them (the whole query: _routed)
    rows = sum(ref.rows for ref in fresh)
    bar = store.duck_rows + store.duck_rows_per_chunk * len(fresh)
    if rows <= bar:
        return [], [], ''
    why = f'{rows} rows in {len(fresh)} fresh replicas, over {bar}; {len(rest)} chunks on SQLite'
    return fresh, rest, why


def _duck_partials(agg: Agg[Any], col: Callable[[ColumnInfo], str]) -> list[str]:
    """One aggregate's partials in DuckDB, combinable with SQLite's (_partials, _combine)."""
    c = col(agg.info) if agg.info is not None else None
    match agg.kind:
        case 'count' | 'min' | 'max':
            return [_duck_agg(agg, col)]
        case 'sum':  # fsum for floats, as SQLite compensates, with its count (_partials)
            return [_duck_agg(agg, col), f'count({c})'] if _floats(agg) else [_duck_agg(agg, col)]
        case 'avg':
            assert agg.info is not None
            total = f'sum({c})' if agg.info.python in (int, bool) else f'fsum({c})'
            return [total, f'count({c})']
    raise ValueError(f'{agg.kind} has no per-chunk part')


def _as_sqlite(value: Any) -> Any:
    """A DuckDB value as SQLite returns it for the same column: UUIDs as their 16 bytes, NaN
    as NULL."""
    if isinstance(value, uuid.UUID):
        return value.bytes
    if isinstance(value, float) and math.isnan(value):
        return None
    return value


def _nan_null(value: Any) -> Any:
    """NaN as NULL, as SQLite stores and sums it."""
    return None if isinstance(value, float) and math.isnan(value) else value


def _agg_converters(query: Query[Any]) -> list[tuple[str, Callable[[Any], Any]]]:
    """Output names whose values come back in storage form (a UUID's bytes, a datetime's text):
    the groups, and min and max of such a column. Both routes convert them alike."""
    found = [(g.name, c) for g in query.groups if (c := _converter(g))]
    for name, agg in query.aggs:
        if agg.kind in ('min', 'max') and agg.info is not None and (c := _converter(agg.info)):
            found.append((name, c))
    return found


_KEY_INDEX: dict[tuple[Path, str], str | None] = {}


def _key_index(store: Store, table: str) -> str | None:
    """The index SQLite makes for a hyper table's key, kept per store and table: a hyper
    table's key is fixed when it is made (reading its DDL costs about 7 µs a plan, E39)."""
    found = (store.engine.path, table)
    if found not in _KEY_INDEX:
        _KEY_INDEX[found] = key_index(store.engine.site.info(table).ddl[0])
    return _KEY_INDEX[found]


def _key_walk(
    store: Store,
    query: Query[Any],
    minfo: ModelInfo,
    pred: Pred | None,
    base: str,
    sql: str,
    scoped: bool = False,
) -> tuple[str, str, tuple[Any, ...]] | None:
    """For a read ordered by the key, with a limit, a bound on the key where the read starts
    and some other condition: the statement walking the key's own index, and a count of the
    rows past the bound (up to WALK_ROWS) that decides, in each chunk, whether to run it.

    SQLite takes an equality on an indexed column over a range on the key, reads every row
    of that value in the chunk and sorts them, even when no row lies past the bound (E38).
    Where few rows do, walking the key reads only those. Where many do, or with no bound,
    the column's index may serve better, and SQLite still decides.

    Under a scope the walked statement reads the scope's second view, which walks the key
    (guard.WALK_VIEW): `INDEXED BY` names no index on a view. The count reads the table
    itself, past the guard, as the library's own statement.
    """
    if pred is None or query.joined is not None or query.limit_ is None:
        return None
    if len(query.orders) != 1 or not query.orders[0].info.key:
        return None
    if query.orders[0].info.model is not query.model:
        return None
    key = minfo.key
    found = key_range(pred, key)
    if found is None:
        return None
    desc = query.orders[0].desc
    bound = found[1] if desc else found[0]
    if bound is None:
        return None
    if all(isinstance(item, Atom) and item.column == key for item in _conjuncts(normalize(pred))):
        return None  # the key alone: SQLite walks it already
    index = _key_index(store, minfo.table)
    inner = f'FROM {base} WHERE'
    if index is None or sql.count(inner) != 1:
        return None
    by = f'main.{quote(minfo.table)} INDEXED BY {quote(index)}'
    op = '<=' if desc else '>='
    probe = f'SELECT count(*) FROM (SELECT 1 FROM {by} WHERE {quote(key)} {op} ? LIMIT {WALK_ROWS})'
    probe = private(probe) if scoped else probe  # run past the guard: never replayable
    walked = f'FROM {quote(WALK_VIEW)} WHERE' if scoped else f'FROM {by} WHERE'
    return sql.replace(inner, walked, 1), probe, (bound,)


def _plan_sqlite(
    store: Store,
    query: Query[Any],
    minfo: ModelInfo,
    pred: Pred | None,
    *,
    route: bool = True,
    mapped: tuple[maps.MapInfo, tuple[Any, ...]] | None = None,
    scope: Pred | None = None,
) -> Planned:
    """The plan on SQLite. Under a scope every fragment carries the scope's view, and its SQL
    names the table without a schema, so it reads the view, under the view's guard."""
    index = store.engine.path / 'index.db'
    planned: dict[str, Any] = {}

    def chunk_refs() -> list[Any]:  # planned when a schedule needs every chunk kept
        if 'refs' not in planned:
            if mapped is not None:  # a read of rows through a map: the chunks it keeps, by id
                planned['refs'] = maps.chunks(store.engine.site, store.executor, *mapped)
                planned['considered'] = lambda: _chunks(store, minfo, None)[1]()
                planned['engine'] = None
            else:
                planned['refs'], planned['considered'], planned['engine'] = _chunks(
                    store, minfo, pred
                )
        return planned['refs']

    def considered() -> int:
        if 'considered' in planned:
            return planned['considered']()
        return _chunks(store, minfo, pred)[1]()

    hyper = minfo.hyper
    base = f'main.{quote(minfo.table)}' if scope is None else quote(minfo.table)
    joined = None
    joins: frozenset[tuple[str, str]] = frozenset()
    if query.joined is not None:
        prefix = 'idx' if hyper else 'main'
        joined = f'{prefix}.{quote(info_of(query.joined).table)}'
        joins = frozenset({(prefix, info_of(query.joined).table)})
    view = None
    if scope is not None:
        pk = _key_index(store, minfo.table) if hyper else None
        view = view_of(minfo.table, scope, key=minfo.key, guard=True, joins=joins, walk=pk)
    b = _Sql(query, 'sqlite', base, joined)
    from_clause = b.from_clause(pred)
    row_type = query.row or query.model

    def fragment(ref: Any, sql: str, params: list[Any], walk: Any = None) -> Fragment:
        if ref is None:
            return Fragment(None, index, sql, tuple(params), view=view)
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
            rows=ref.rows,
            walk=walk,
            view=view,
        )

    def fragments(sql: str, params: list[Any]) -> list[Fragment]:
        return [fragment(ref, sql, params) for ref in chunk_refs()]

    ex: Executor = store.executor
    if query.is_aggregate:
        decide = _route_refs(store, query, minfo, pred, chunk_refs()) if route else []
        routed = _routed(store, query, decide) if route else ''
        if routed:
            return _plan_duck(store, query, minfo, pred, planned['engine'], routed=routed)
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
        fresh, rest, why = _split(store, query, decide) if route else ([], [], '')
        if fresh and decide is not chunk_refs():  # the window decided: the plan's chunks run
            fresh = [r for r in chunk_refs() if r.fresh and r.rows is not None]
            rest = [r for r in chunk_refs() if not (r.fresh and r.rows is not None)]
        if fresh and pred is not None and not exact_filter(store.engine.site, minfo.table, pred):
            fresh, rest, why = [], [], ''  # no exact DuckDB form: every chunk on SQLite
        frags = (
            [fragment(ref, sql, b.params) for ref in rest] if fresh else fragments(sql, b.params)
        )
        ng = len(groups)
        threads = ex.workers
        duck_sql = ''
        d: _Sql | None = None
        engine_plan: SitePlan | None = None
        if fresh:  # the DuckDB part: partials over the fresh replicas, the predicate in the view
            d = _Sql(query, 'duckdb', quote(minfo.table), None)
            dgroups = [d.col(g) for g in query.groups]
            dcols = [p for _, agg in query.aggs for p in _duck_partials(agg, d.col)]
            dgroup_by = f' GROUP BY {", ".join(dgroups)}' if dgroups else ''
            duck_sql = (
                f'SELECT {", ".join(dgroups + dcols)} FROM {d.from_clause(pred, filtered=False)}'
                f'{dgroup_by}'
            )
            engine_plan = planned['engine']

        def duck_parts() -> list[list[Any]]:
            """The fresh replicas' partials, before the SQLite part: one after the other, so
            the threads of both stay within `workers`."""
            if d is None or engine_plan is None:
                return []
            site = store.engine.site
            with DuckSession(
                site, [replace(engine_plan, chunks=fresh)], threads=threads
            ) as session:
                found = session.execute(duck_sql, d.params or None).fetchall()
            return [[_as_sqlite(v) for v in row] for row in found]

        converters = _agg_converters(query)

        def gather() -> list[list[list[Any]]]:
            if not fresh:
                return ex.partials(frags)
            try:
                parts = [duck_parts()]
            except NotExactError, KeyError:
                # no exact DuckDB form after all, or a chunk dropped since the plan (the
                # replica is gone): every chunk the index now keeps runs on SQLite
                planned.pop('refs', None)
                return ex.partials(fragments(sql, b.params))
            return parts + ex.partials(frags)

        def run_agg() -> list[Any]:
            try:
                parts = gather()
            except sqlite3.OperationalError as error:
                if 'integer overflow' not in str(error):
                    raise
                if getattr(store, '_block', None) is not None:  # no DuckDB inside a block
                    raise TransactionError(
                        'an integer sum overflows on SQLite, and its exact rerun needs DuckDB: '
                        'run it outside the transaction'
                    ) from error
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
                for name, convert in converters:
                    values[name] = convert(values[name])
                out_rows.append(values)
            out_rows.sort(key=lambda v: tuple(_null_first(v[g.name]) for g in query.groups))
            if query.row is None:
                return out_rows
            names = query.row.__struct_fields__  # type: ignore[attr-defined]
            return [query.row(**{n: v[n] for n in names}) for v in out_rows]

        schedule = f'pool of {ex.workers}' if ex.parallel(frags) else 'in order'
        if fresh:
            return Planned(
                query, 'group' if groups else 'aggregate', 'split',
                f'one DuckDB statement over {len(fresh)} fresh replicas ({threads} threads), '
                f'then {len(frags)} chunks on SQLite, {schedule}', frags, considered,
                duck_sql=duck_sql, predicate=pred, routed=why, duck_chunks=len(fresh), run=run_agg,
            )  # fmt: skip
        return Planned(
            query, 'group' if groups else 'aggregate', 'sqlite', schedule, frags,
            considered, predicate=pred, run=run_agg,
        )  # fmt: skip

    sources = _row_sources(query)
    select = ', '.join(b.col(s) for s in sources)
    limit = f' LIMIT {query.limit_}' if query.limit_ is not None else ''
    orders = total_order(query, sources)
    sql = f'SELECT {select} FROM {from_clause}{b.order_by(orders)}{limit}'
    walk = _key_walk(store, query, minfo, pred, base, sql, view is not None) if hyper else None
    walks = f', the key walked where under {WALK_ROWS:,} rows pass its bound' if walk else ''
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

            if mapped is not None:
                walked: Any = (
                    item if isinstance(item, StandIn) else fragment(item, sql, b.params, walk)
                    for item in maps.walk(site, ex, *mapped)
                )
            else:
                walked = (
                    fragment(ref, sql, b.params, walk)
                    for ref in site.walk(minfo.table, pred, prune=prune)
                )
            return decode(ex.newest(walked, query.limit_ or 0, key=itemgetter(key_pos)))

        schedule = 'newest chunk first, stop early' + walks
        if mapped is not None:
            schedule += f', through the map of {mapped[0].column}'
        return Planned(
            query, 'newest', 'sqlite', schedule, [], considered, predicate=pred, run=run_newest,
        )  # fmt: skip
    frags = [fragment(ref, sql, b.params, walk) for ref in chunk_refs()]
    through = ('' if mapped is None else f', through the map of {mapped[0].column}') + walks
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
            query, 'rows, ordered', 'sqlite', f'in order, k-way merge{through}', frags,
            considered, predicate=pred, run=run_merge,
        )  # fmt: skip

    def run_rows() -> list[Any]:
        if query.limit_ is not None:  # stop once the limit is held
            return decode(ex.until(frags, query.limit_))
        return decode([row for part in ex.each(frags) for row in part])

    return Planned(
        query, 'join' if query.joined else 'rows', 'sqlite', f'in order{through}', frags,
        considered, predicate=pred, run=run_rows,
    )  # fmt: skip


def _plan_duck(
    store: Store,
    query: Query[Any],
    minfo: ModelInfo,
    pred: Pred | None,
    engine_plan: SitePlan | None = None,
    *,
    routed: str = '',
) -> Planned:
    """The whole query in DuckDB, over the kept chunks' replicas (the engine's DuckSession).

    DuckDB's threads are capped at the store's `workers`. `engine_plan` is the chunks the router
    already planned; without it they are planned when the query runs.
    """
    threads = store.executor.workers
    joined = quote(info_of(query.joined).table) if query.joined is not None else None
    b = _Sql(query, 'duckdb', quote(minfo.table), joined)
    # a hyper table's session view holds the predicate; an ordinary table is copied whole
    from_clause = b.from_clause(pred, filtered=not minfo.hyper)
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

    converters = _agg_converters(query) if query.is_aggregate else []

    def run_duck() -> list[Any]:
        chunks = engine_plan
        if chunks is None and minfo.hyper:
            chunks = _engine_plan(store, minfo, pred)
        tables = [info_of(query.joined).table] if query.joined is not None else []
        site = store.engine.site
        if chunks is None:
            session = DuckSession(site, [], tables=[minfo.table, *tables], threads=threads)
        else:
            session = DuckSession(site, [chunks], tables=tables, threads=threads)
        with session:
            rows = session.execute(sql, b.params or None).fetchall()
        if query.is_aggregate:
            dicts = [dict(zip(names, map(_nan_null, row), strict=True)) for row in rows]
            for d in dicts:
                for name, convert in converters:
                    if name in d:
                        d[name] = convert(d[name])
            if query.row is None:
                return dicts
            fields = query.row.__struct_fields__  # type: ignore[attr-defined]
            return [query.row(**{n: d[n] for n in fields}) for d in dicts]
        return decoder(query.row or query.model, sources)(rows)

    return Planned(
        query, 'whole query' if query.is_aggregate else 'rows', 'duckdb',
        f'one statement, {threads} threads', duck_sql=sql, duck_params=b.params, predicate=pred,
        routed=routed, run=run_duck,
    )  # fmt: skip
