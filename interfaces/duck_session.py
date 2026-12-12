# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""A prototype of `.duckdb()`, shared by the three proposals; each wraps it in its own shape.

Every chunk keeps its .db, the copy of record. `.duckdb()` presents a plan's chunks to DuckDB as
Parquet: one in-memory DuckDB connection with a view per hyper table, so `SELECT ... FROM alert`
needs no `read_parquet()`. Its SQL is DuckDB's.

What this prototype shows:

- The index prunes first: the session is built from the chunks a plan kept.
- DuckDB never opens a .db. A chunk with a Parquet file uses it; every other chunk is
  refreshed just in time by stdlib sqlite3 streaming its rows (one statement, one snapshot)
  into a Parquet snapshot under `{site}/.tmp-{uuid7}/`, removed when the session closes.
  `live=False` leaves those chunks out instead, and `explain()` says which.
- A view holds exactly the plan's rows: the plan's predicate is rendered in DuckDB SQL into the
  view. A predicate DuckDB would not evaluate exactly as SQLite does (a collated column, a value
  of another type) is refused rather than widened.
- Ordinary tables named in `tables=` are copied into the session (DuckDB may not open index.db in
  a process that holds it through sqlite3).

What it leaves to phase 3: the `version` column, replicas kept beside the .db as
`{id}.v{version}.pq` and reused while fresh, parallel refresh, the warming policy. The concept
engine still converts a chunk to Parquet in place when it archives; under the replica ruling
that file is the chunk's replica and the .db stays.
"""

from __future__ import annotations

import shutil
import sqlite3
import uuid
from collections.abc import Iterable, Mapping, Sequence
from pathlib import Path
from typing import Any

import duckdb

from hypersqlite.catalog import quote, table_columns
from hypersqlite.errors import HyperError
from hypersqlite.parquet import DUCK_TYPES, _duck_type, duckdb_connect, write_parquet
from hypersqlite.predicate import _UNSAFE, Atom, Pred, _parquet_value, _render, _row_atom, normalize
from hypersqlite.site import ChunkRef, Site

__all__ = ['DuckSession', 'NotExactError']


class NotExactError(HyperError):
    """The plan's predicate has a part DuckDB would not evaluate exactly as SQLite does."""


def _literal(value: Any) -> str:
    """A DuckDB literal for a value `_parquet_value` accepted."""
    if value is None:
        return 'NULL'
    if isinstance(value, uuid.UUID):
        return f"'{value}'::UUID"
    if isinstance(value, bytes):
        return f"from_hex('{value.hex()}')"
    if isinstance(value, int | float):
        return repr(value)
    return "'" + str(value).replace("'", "''") + "'"


def exact_filter(pred: Pred | None, *, key: str, types: Mapping[str, str], collated: bool) -> str:
    """The predicate as a DuckDB filter on a replica, with literals inlined (a view takes none)."""
    if pred is None:
        return 'TRUE'

    def atom(item: Atom) -> tuple[str, list[Any]]:
        declared = types.get(item.column)
        values = [
            _parquet_value(value, declared, item.column == key, collated) for value in item.values
        ]
        if declared is None or any(value is _UNSAFE for value in values):
            raise NotExactError(
                f'{item.column} {item.op} {item.values!r}: DuckDB would not compare this exactly '
                f'as SQLite does; read it through the plan instead'
            )
        return _row_atom(item, values)

    sql, params = _render(normalize(pred), atom)
    parts = sql.split('?')
    out = [parts[0]]
    for value, rest in zip(params, parts[1:], strict=True):
        out += [_literal(value), rest]
    return ''.join(out)


class DuckSession:
    """One DuckDB connection over the chunks of one or more plans. Close it when done."""

    def __init__(
        self,
        site: Site,
        plans: Sequence[tuple[str, Pred | None, Sequence[ChunkRef]]],
        *,
        live: bool = True,
        tables: Iterable[str] = (),
    ) -> None:
        self.site, self.live = site, live
        self.tmp = site.path / f'.tmp-{uuid.uuid7()}'
        self.lines: list[str] = []
        self.connection = duckdb_connect()
        try:
            for table, predicate, chunks in plans:
                self._view(table, predicate, chunks)
            for name in tables:
                self._copy(name)
        except BaseException:
            self.close()
            raise

    # -- building

    def _view(self, table: str, predicate: Pred | None, chunks: Sequence[ChunkRef]) -> None:
        info = self.site.info(table)
        columns = table_columns(info.ddl[0])
        types = {column.name: column.type for column in columns}
        where = exact_filter(
            predicate, key=info.key, types=types, collated='COLLATE' in info.ddl[0].upper()
        )
        files: list[Path] = []
        counts = {'replica': 0, 'refreshed': 0, 'left out': 0}
        for ref in chunks:
            if ref.format == 'parquet':
                files.append(ref.path)
                verdict = 'replica'
            elif not self.live:
                verdict = 'left out'
            else:
                files.append(self._refresh(info, ref))
                verdict = 'refreshed'
            counts[verdict] += 1
            self.lines.append(f'  {table} {ref.id} {ref.state:<8} {verdict}')
        name = quote(table)
        if files:
            listed = ', '.join(f"'{path}'" for path in files)
            self.connection.execute(
                f'CREATE VIEW {name} AS SELECT * FROM read_parquet([{listed}], '
                f'union_by_name = true) WHERE {where}'
            )
        else:  # no rows to show: an empty relation with the table's columns
            definition = ', '.join(
                f'{quote(column.name)} {_duck_type(column, info.key)}' for column in columns
            )
            self.connection.execute(f'CREATE TEMP TABLE {quote("_empty_" + table)} ({definition})')
            self.connection.execute(
                f'CREATE VIEW {name} AS SELECT * FROM {quote("_empty_" + table)}'
            )
        self.lines.insert(
            0,
            f'{table}: {len(chunks)} chunks in the plan; {counts["replica"]} from a replica, '
            f'{counts["refreshed"]} refreshed, {counts["left out"]} left out; view filter: {where}',
        )

    def _refresh(self, info: Any, ref: ChunkRef) -> Path:
        """A Parquet snapshot of a live or sealed chunk, read by stdlib sqlite3 in one statement."""
        self.tmp.mkdir(exist_ok=True)
        target = self.tmp / f'{ref.id}.pq'
        conn = ref.read()
        try:
            write_parquet(self.connection, conn, info, ref.id, target)
        finally:
            conn.close()
        return target

    def _copy(self, name: str) -> None:
        """An ordinary table from index.db, copied into the session's memory."""
        index = sqlite3.connect(f'file:{self.site.path / "index.db"}?mode=ro', uri=True)
        try:
            columns = index.execute(f'PRAGMA table_info({quote(name)})').fetchall()
            definition = ', '.join(
                f'{quote(column[1])} {DUCK_TYPES.get(column[2].upper(), "VARCHAR")}'
                for column in columns
            )
            self.connection.execute(f'CREATE TABLE {quote(name)} ({definition})')
            rows = index.execute(f'SELECT * FROM {quote(name)}').fetchall()
        finally:
            index.close()
        if rows:
            marks = ', '.join('?' * len(columns))
            self.connection.executemany(f'INSERT INTO {quote(name)} VALUES ({marks})', rows)
        self.lines.append(f'  {name} ordinary table, {len(rows)} rows copied')

    # -- using

    def execute(self, sql: str, params: Any = None) -> duckdb.DuckDBPyConnection:
        """DuckDB SQL on the session's views."""
        return self.connection.execute(sql, params)

    def sql(self, sql: str) -> duckdb.DuckDBPyRelation:
        return self.connection.sql(sql)

    def explain(self) -> str:
        """What each view holds: chunks from replicas, refreshed, or left out."""
        return '\n'.join(self.lines)

    def close(self) -> None:
        self.connection.close()
        if self.tmp.exists():
            shutil.rmtree(self.tmp)

    def __enter__(self) -> DuckSession:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()
