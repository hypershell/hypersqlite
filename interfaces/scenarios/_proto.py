# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""PROTOTYPES of surface variants the library does not have, so the scenarios can run them.

Nothing here is the API. Each helper is the smallest code that makes a variant real enough to
run and compare; the library would do it inside Plan, Table and Store.
"""

from __future__ import annotations

import asyncio
import dataclasses
import math
import sqlite3
import uuid
from collections.abc import Callable, Iterable, Mapping
from concurrent.futures import ThreadPoolExecutor
from typing import Any, get_type_hints

from hypersqlite.catalog import quote
from hypersqlite.predicate import Pred, row_sql
from hypersqlite.tables import Chunk, Plan, Table

# ---------------------------------------------------------------- axis 1: a TEMP view per chunk


def literal(value: Any) -> str:
    """A value as an SQLite literal that reads back exactly (E11, part D)."""
    if value is None:
        return 'NULL'
    if isinstance(value, bool):
        return '1' if value else '0'
    if isinstance(value, int):
        return str(value) if value != -(1 << 63) else '(-9223372036854775807 - 1)'
    if isinstance(value, float):
        if math.isnan(value):
            raise ValueError('SQLite has no NaN')
        return repr(value) if math.isfinite(value) else ('9e999' if value > 0 else '-9e999')
    if isinstance(value, str):
        if '\x00' in value:
            return f"CAST(X'{value.encode().hex()}' AS TEXT)"
        return "'" + value.replace("'", "''") + "'"
    if isinstance(value, bytes | bytearray | memoryview):
        return f"X'{bytes(value).hex()}'"
    if isinstance(value, uuid.UUID):
        return f"X'{value.hex}'"
    raise TypeError(type(value))


def install_view(conn: sqlite3.Connection, table: Table, predicate: Pred | None) -> None:
    """Hide the table behind a TEMP view of the same name that carries the predicate."""
    sql, params = row_sql(predicate, key=table.key)
    parts = sql.split('?')
    where = parts[0] + ''.join(literal(v) + rest for v, rest in zip(params, parts[1:], strict=True))
    name = quote(table.name)
    conn.execute(f'DROP VIEW IF EXISTS temp.{name}')
    conn.execute(f'CREATE TEMP VIEW {name} AS SELECT * FROM main.{name} WHERE {where}')


class ViewChunk(Chunk):
    def open(self) -> sqlite3.Connection:
        conn = super().open()
        install_view(conn, self.plan.table, self.plan.predicate)
        return conn


class ViewPlan(Plan):
    """A plan whose chunk connections are scoped already: templates take no {where}."""

    def __init__(self, table: Table, predicate: Pred | None = None, *, prune: bool = True) -> None:
        super().__init__(table, predicate, prune)
        self.chunks = [ViewChunk(self, chunk.ref) for chunk in self.chunks]

    def _render(self, template: str, params: Mapping[str, Any] | None) -> tuple:
        if '{where' in template:
            raise ValueError('a scoped chunk needs no {where}: the view carries the predicate')
        return template, dict(params or {})

    def verify(self, template: str, params: Mapping[str, Any] | None = None) -> int:
        pruned = sorted(self.query(template, params))
        full = sorted(ViewPlan(self.table, self.predicate, prune=False).query(template, params))
        assert pruned == full
        return len(full)


# ---------------------------------------------------------------- axis 2: rows


def into(kind: type) -> Callable[[sqlite3.Cursor, tuple], Any]:
    """A row factory building a dataclass by column name; 16-byte blobs into UUID fields."""
    hints = get_type_hints(kind)
    uuids = {name for name, hint in hints.items() if hint is uuid.UUID}

    def build(cursor: sqlite3.Cursor, row: tuple) -> Any:
        names = [column[0] for column in cursor.description]
        values = {
            name: uuid.UUID(bytes=value) if name in uuids and value is not None else value
            for name, value in zip(names, row, strict=True)
        }
        return kind(**values)

    return build


def query(
    plan: Plan,
    template: str,
    params: Mapping[str, Any] | None = None,
    *,
    rows: Callable[[sqlite3.Cursor, tuple], Any] | None = None,
) -> list[Any]:
    """plan.query with a row factory on each chunk connection (into=, or sqlite3.Row)."""
    sql, values = plan._render(template, params)
    found = []
    for chunk in plan:
        with chunk as conn:
            conn.row_factory = rows
            found += conn.execute(sql, values).fetchall()
    return found


# ---------------------------------------------------------------- axis 3: get


def get(table: Table, key: Any, *, rows: Any = None) -> Any | None:
    """The row with this key, or None: a plan on the key, the first chunk that has it."""
    plan = table.plan(table.c[table.key] == key)  # type: ignore[index]
    sql, values = plan._render(f'SELECT * FROM {quote(table.name)} WHERE {{where}}', None)
    for chunk in plan:
        with chunk as conn:
            conn.row_factory = rows
            if (row := conn.execute(sql, values).fetchone()) is not None:
                return row
    return None


def get_many(table: Table, keys: Iterable[Any], *, rows: Any = None) -> list[Any]:
    """Rows for these keys, in key order; missing keys are left out."""
    wanted = list(keys)
    plan = table.plan(table.c[table.key].isin(wanted))  # type: ignore[index]
    return sorted(
        query(plan, f'SELECT * FROM {quote(table.name)} WHERE {{where}}', rows=rows),
        key=lambda row: row[0] if isinstance(row, tuple) else getattr(row, table.key),  # type: ignore[arg-type]
    )


# ---------------------------------------------------------------- axis 4: write forms


def update_row(table: Table, key: Any, template: str, **params: Any) -> int:
    """A write template with {id} bound to the row's key; returns rows changed (0 or 1)."""
    sql = template.replace('{id}', f'{quote(table.key)} = :_id')  # type: ignore[arg-type]
    with table.update(key) as conn:
        return conn.execute(sql, {**params, '_id': _blob(key)}).rowcount


def set_row(table: Table, key: Any, **values: Any) -> int:
    """UPDATE t SET column = value, ... WHERE key = ?: a mapping, no SQL."""
    sets = ', '.join(f'{quote(name)} = :{name}' for name in values)
    return update_row(table, key, f'UPDATE {quote(table.name)} SET {sets} WHERE {{id}}', **values)


def insert_objects(table: Table, objects: Iterable[Any]) -> list[uuid.UUID] | None:
    """table.insert of dataclass instances (fields named like columns; None keys minted)."""
    rows = []
    for item in objects:
        row = dataclasses.asdict(item)
        if isinstance(row.get(table.key), uuid.UUID):  # type: ignore[arg-type]
            row[table.key] = row[table.key].bytes  # type: ignore[index]
        rows.append({k: v for k, v in row.items() if not (k == table.key and v is None)})
    return table.insert(rows)


def _blob(key: Any) -> Any:
    return key.bytes if isinstance(key, uuid.UUID) else key


# ---------------------------------------------------------------- axis 7: hypersqlite.aio


class AsyncTable:
    """async wrappers over a Table: every call runs in one worker thread.

    One worker, because a Table's writer and the store's index connection are not shared across
    threads safely today (review finding 7); a real aio module would give each worker its own.
    """

    _pool = ThreadPoolExecutor(1, thread_name_prefix='hypersqlite-aio')

    def __init__(self, table: Table) -> None:
        self.table = table

    async def _run(self, fn: Callable[..., Any], *args: Any, **kwargs: Any) -> Any:
        loop = asyncio.get_running_loop()
        return await loop.run_in_executor(self._pool, lambda: fn(*args, **kwargs))

    async def insert(self, rows: Iterable[Mapping[str, Any]]) -> list[uuid.UUID] | None:
        return await self._run(self.table.insert, list(rows))

    async def get(self, key: Any, *, rows: Any = None) -> Any | None:
        return await self._run(get, self.table, key, rows=rows)

    async def query(self, plan: Plan, template: str, params: Mapping[str, Any] | None = None):
        return await self._run(query, plan, template, params)

    async def set(self, key: Any, **values: Any) -> int:
        return await self._run(set_row, self.table, key, **values)
