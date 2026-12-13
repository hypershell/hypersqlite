# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

# Prototype, not the API: the ORM exploration round (interfaces/orm/README.md).

"""The hatch: raw DuckDB SQL as a template string, over pruned, scoped views.

    db.duck(t'''
        SELECT host, median(duration) AS p50
        FROM {Task.where(Task.id.since('6h'))} GROUP BY host ORDER BY host
    ''', into=HostP50)

- An interpolated model or query names a relation holding exactly its rows: the chunks its
  condition keeps (pruned on the index), its condition and the store's scope applied. The
  relation is a view over the chunks' Parquet replicas (the engine's DuckSession).
- Any other interpolated value is bound as a parameter (`?`): no value ever reaches the SQL text.
- An interpolated column (`{Task.duration}`) is its quoted name: the only way a name enters.
- A t-string interpolated in a t-string is part of the SQL, so fragments compose.
- A conversion (`{x!r}`) or a format spec (`{x:>10}`) is refused: either would be text.
- A plain str is refused: only a t-string separates the SQL from the values.
- `into=` types the rows: a Struct whose fields match the result's column names.

On a scoped store the rows are copied into temporary tables first, the engine's own relations
(a view over every replica, a copy of every ordinary table) are dropped, then DuckDB's file
access is switched off and its configuration locked, so the SQL cannot reach a row around the
scope by name or by file (E18, E19). An unscoped store keeps plain views, which read lazily.
"""

from __future__ import annotations

from string.templatelib import Interpolation, Template
from typing import TYPE_CHECKING, Any

import msgspec

from hypersqlite.catalog import COLLATE, quote, table_columns
from hypersqlite.duck import DuckSession
from hypersqlite.predicate import And, Or, Pred, duckdb_filter
from orm_proto.expr import Column, resolve
from orm_proto.model import info_of
from orm_proto.query import Query

if TYPE_CHECKING:
    from orm_proto.store import Store

__all__ = ['run', 'compose']


def _is_model(value: Any) -> bool:
    return isinstance(value, type) and '__hsq__' in value.__dict__


def compose(
    store: Store, template: Template
) -> tuple[str, list[Any], list[tuple[type, Pred | None]]]:
    """The SQL text with relation names and `?` marks, its parameters, and the sources."""
    if not isinstance(template, Template):
        raise TypeError(
            f'the hatch takes a t-string (t"..."), not {type(template).__name__}: only a template '
            'keeps values out of the SQL text'
        )
    text: list[str] = []
    params: list[Any] = []
    sources: list[tuple[type, Pred | None]] = []
    now = store.engine.clock()

    def items(found: Template) -> Any:  # a t-string inside a t-string is part of the SQL
        for item in found:
            if isinstance(item, Interpolation) and isinstance(item.value, Template):
                if item.conversion is not None or item.format_spec:
                    raise TypeError(f'{{{item.expression}}}: no conversion or format spec')
                yield from items(item.value)
            else:
                yield item

    for item in items(template):
        if isinstance(item, str):
            text.append(item)
            continue
        assert isinstance(item, Interpolation)
        if item.conversion is not None or item.format_spec:
            raise TypeError(f'{{{item.expression}}}: no conversion or format spec in the hatch')
        value = item.value
        if isinstance(value, Column):  # a name from a model: the only way a name enters
            text.append(quote(value.name))
            continue
        if _is_model(value) or isinstance(value, Query):
            model: type = value.model if isinstance(value, Query) else value
            if isinstance(value, Query):
                if value.is_aggregate or value.orders or value.joined or value.limit_ is not None:
                    raise TypeError(
                        f'{{{item.expression}}}: interpolate a model or a where() query; shape the '
                        'rows in the SQL'
                    )
                condition = value.condition.pred if value.condition is not None else None
            else:
                condition = None
            parts = [p for p in (condition, store._scope_of(model)) if p is not None]
            joined = And(tuple(parts)) if len(parts) > 1 else parts[0] if parts else None
            pred = resolve(joined, now)
            sources.append((model, pred))
            text.append(f'_hsq_{len(sources)}')
        else:
            params.append(value)
            text.append('?')
    return ''.join(text), params, sources


def run[R](store: Store, template: Template, into: type[R] | None) -> list[Any]:
    sql, params, sources = compose(store, template)
    site = store.engine.site
    by_table: dict[str, list[Pred | None]] = {}
    ordinary: list[str] = []
    for model, pred in sources:
        info = info_of(model)
        if info.hyper:
            by_table.setdefault(info.table, []).append(pred)
        elif info.table not in ordinary:
            ordinary.append(info.table)
    plans = []
    for table, preds in by_table.items():
        if any(p is None for p in preds):
            union: Pred | None = None
        elif len(preds) == 1:
            union = preds[0]
        else:
            union = Or(tuple(p for p in preds if p is not None))
        plans.append(site.plan(table, union, prune=not store.engine.test_mode))
    lock = bool(store.scope)
    with DuckSession(site, plans, tables=ordinary) as session:
        conn = session.connection
        for n, (model, pred) in enumerate(sources, start=1):
            info = info_of(model)
            ddl = site.info(info.table).ddl[0] if info.hyper else _ordinary_ddl(store, info.table)
            columns = table_columns(ddl)
            where = duckdb_filter(
                pred,
                key=info.key,
                types={c.name: c.type for c in columns},
                collated=bool(COLLATE.search(ddl)),
            )
            kind = 'TEMP TABLE' if lock else 'TEMP VIEW'
            conn.execute(
                f'CREATE {kind} _hsq_{n} AS SELECT * FROM {quote(info.table)} WHERE {where}'
            )
        if lock:  # only the scoped copies remain: the engine's own relations hold every row
            for table in by_table:
                conn.execute(f'DROP VIEW {quote(table)}')
            for table in ordinary:
                conn.execute(f'DROP TABLE {quote(table)}')
            conn.execute('SET enable_external_access = false')
            conn.execute('SET lock_configuration = true')
        cursor = conn.execute(sql, params or None)
        rows = cursor.fetchall()
        names = [d[0] for d in cursor.description]
    if into is None:
        return rows
    fields = into.__struct_fields__  # type: ignore[attr-defined]
    if set(fields) != set(names):
        raise TypeError(f'{into.__name__} has fields {list(fields)}; the SQL returns {names}')
    return [msgspec.convert(dict(zip(names, row, strict=True)), into) for row in rows]


def _ordinary_ddl(store: Store, table: str) -> str:
    row = store.engine.index.execute(
        "SELECT sql FROM sqlite_schema WHERE type = 'table' AND name = ?", (table,)
    ).fetchone()
    return row[0]
