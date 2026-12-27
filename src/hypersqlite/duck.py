# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0
# The engine's DuckDB session, beneath the typed surface (its DuckDB route, and the hatch): its
#   names may change, since whether the engine is public is not ruled.

"""`.duckdb()`: one DuckDB connection over the chunks of one or more plans. DuckDB's SQL.

Every chunk keeps its .db. A session presents chunks to DuckDB as Parquet, one view per hyper
table, so `SELECT sum(x) FROM results` needs no `read_parquet()`:

- The index prunes first: a session is built from the chunks plans kept.
- A sealed, clean chunk uses its kept replica, built or rebuilt first if missing or stale
  (Site.refresh). Any other chunk (active, closing, or held by a writer) is snapshotted for
  this session only, under `{site}/.tmp-{uuid7}/`, removed when the session closes. With
  `live=False` nothing is built: existing replicas are used as they are, stale ones included,
  and chunks without one are left out. `explain()` says which.
- A view holds exactly a plan's rows: the plan's predicate is written into it in DuckDB SQL,
  and a predicate DuckDB would not evaluate exactly as SQLite does raises NotExactError.
- Ordinary tables named in `tables=` are copied into the session's memory (DuckDB never opens
  index.db in a process that holds it through sqlite3, E2).
- An offloaded chunk is read from the backup target (hypersqlite.remote). Where an application's
  SQL will run on the session, its rows are copied into the session first, and DuckDB is then
  closed to everything outside it: the target's keys dropped, no file but the session's own
  replicas, no network, and the configuration locked.
- Each replica is a consistent read of its chunk; a session is not one point in time across
  chunks, as with plans.
- `threads` caps DuckDB's threads and the pool that builds the session's sources (None:
  DuckDB's default, and `WORKERS` builders).
"""

from __future__ import annotations

import shutil
import sqlite3
import uuid
from collections.abc import Iterable, Iterator, Sequence
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal

import duckdb

from hypersqlite.catalog import COLLATE, quote, table_columns
from hypersqlite.chunk import chunk_uri, replica_path
from hypersqlite.errors import HyperError, OffloadError
from hypersqlite.predicate import duckdb_filter
from hypersqlite.remote import exact, location, shut
from hypersqlite.replica import duck_type, duckdb_connect

if TYPE_CHECKING:
    from hypersqlite.site import ChunkRef, Plan, Site

__all__ = ['DuckSession', 'Source']

WORKERS = 4


@dataclass
class Source:
    """What one chunk contributes to a session."""

    table: str
    chunk: uuid.UUID
    state: str
    verdict: str  # 'replica', 'refreshed', 'snapshot', 'stale replica', 'left out', 'remote'
    path: Path | str | None  # for an offloaded chunk, the object's place in the target


def _affinity(declared: str) -> str:
    """SQLite's column affinity for a declared type (the rules of datatype3.html, 3.1)."""
    upper = declared.upper()
    if 'INT' in upper:
        return 'BIGINT'
    if any(word in upper for word in ('CHAR', 'CLOB', 'TEXT')):
        return 'VARCHAR'
    if not upper or 'BLOB' in upper:
        return 'BLOB'
    if any(word in upper for word in ('REAL', 'FLOA', 'DOUB')):
        return 'DOUBLE'
    return 'NUMERIC'


def _ordinary_type(declared: str, found: set[str]) -> str:
    """The DuckDB type for an ordinary table's column: from the values it holds, which in
    SQLite need not match the declared type; by affinity when it holds none."""
    if found == {'integer'}:
        return 'BIGINT'
    if found and found <= {'integer', 'real'}:
        return 'DOUBLE'
    if found == {'blob'}:
        return 'BLOB'
    if found:
        return 'VARCHAR'
    return {'NUMERIC': 'DOUBLE'}.get(_affinity(declared), _affinity(declared))


def _as_text(value: Any) -> str:
    return value.hex() if isinstance(value, bytes) else str(value)


def exact_filter(site: Site, table: str, predicate: Any) -> bool:
    """Whether a predicate has an exact DuckDB form on a hyper table's replicas (duckdb_filter
    would not raise NotExactError): what a plan checks before it routes chunks to DuckDB."""
    from hypersqlite.errors import NotExactError

    info = site.info(table)
    columns = table_columns(info.ddl[0])
    try:
        duckdb_filter(
            predicate,
            key=info.key,
            types={column.name: column.type for column in columns},
            collated=bool(COLLATE.search(info.ddl[0])),
        )
    except NotExactError:
        return False
    return True


def _parquet(paths: Sequence[Path | str | None]) -> str:
    listed = ', '.join("'" + str(path).replace("'", "''") + "'" for path in paths)
    # A folder of the site's path named like `n=5` is no column of the table.
    return f'read_parquet([{listed}], union_by_name = true, hive_partitioning = false)'


# What an application's SQL may be in a session whose local replicas stay within reach. COPY,
# EXPORT and ATTACH reach files; EXPLAIN, PREPARE and EXECUTE can carry one of them.
WITHIN = {
    getattr(duckdb.StatementType, name)
    for name in ('SELECT', 'CREATE', 'INSERT', 'UPDATE', 'DELETE', 'DROP', 'ALTER', 'TRANSACTION')
}


class DuckSession:
    """One DuckDB connection with a view per plan's table. Close it (or use `with`) when done."""

    def __init__(
        self,
        site: Site,
        plans: Sequence[Plan],
        *,
        live: bool = True,
        tables: Iterable[str] = (),
        workers: int = WORKERS,
        threads: int | None = None,
        runs: Literal['application', 'library', 'copies'] = 'application',
        named: bool = True,
    ) -> None:
        """`runs` is whose SQL the session is for, which matters where a plan keeps offloaded
        chunks. An application's: their rows are copied in and DuckDB is shut. The library's
        own: they are read where they are, on the connection that holds the target's keys.
        `copies`: the library copies what it wants, then calls `shut`, before other SQL runs.
        `named=False`: an error names no chunk (a store with a scope)."""
        self.site, self.live = site, live
        self.runs, self.named = runs, named
        self.away = {plan.table: [ref for ref in plan.chunks if ref.remote] for plan in plans}
        self.away = {table: refs for table, refs in self.away.items() if refs}
        self.address = site.remote.address() if self.away else None
        if threads is not None:
            workers = min(workers, threads)
        self.tmp = site.path / f'.tmp-{uuid.uuid7()}'
        self.sources: list[Source] = []
        self.filters: dict[str, str] = {}
        self.copied: dict[str, int] = {}
        self._shut = self._within = False
        self.shared = runs == 'library' and self.address is not None
        if self.shared:
            with self.reading():
                self.connection = site.remote.connect(self.address)
        else:
            self.connection = duckdb_connect(
                site.extension_directory, self.tmp if self.away else None, threads=threads
            )
        try:
            if self.address is not None and not self.shared:
                with self.reading():
                    site.remote.prepare(self.connection, self.address)
            for plan in plans:  # refuse an inexact predicate before building anything
                info = site.info(plan.table)
                if plan.table in self.away:
                    chunks = [ref.id for ref in self.away[plan.table]]
                    self.filters[plan.table] = exact(info, plan.predicate, chunks, named=named)
                    continue
                columns = table_columns(info.ddl[0])
                self.filters[plan.table] = duckdb_filter(
                    plan.predicate,
                    key=info.key,
                    types={column.name: column.type for column in columns},
                    collated=bool(COLLATE.search(info.ddl[0])),
                )
            jobs = [(plan.table, ref) for plan in plans for ref in plan.chunks]
            with ThreadPoolExecutor(max(1, min(workers, len(jobs) or 1))) as pool:
                self.sources = list(pool.map(lambda job: self._source(*job), jobs))
            for plan in plans:
                self._view(plan.table)
            for name in tables:
                self._copy(name)
            if self.away and runs == 'application':
                self.shut(readable=True)
        except BaseException:
            self.close()
            raise

    # -- building

    def _source(self, table: str, ref: ChunkRef) -> Source:
        site = self.site
        if ref.offloaded is not None:
            assert self.address is not None
            place = location(self.address, ref.offloaded.replica['key'])
            return Source(table, ref.id, ref.state, 'remote', place)
        if not self.live:
            if ref.replica is not None:
                path = replica_path(site.path, table, ref.id, ref.replica)
                if path.exists():
                    verdict = 'replica' if ref.fresh else 'stale replica'
                    return Source(table, ref.id, ref.state, verdict, path)
            return Source(table, ref.id, ref.state, 'left out', None)
        if ref.state == 'sealed' and not ref.dirty:
            had = ref.fresh and replica_path(site.path, table, ref.id, ref.version).exists()
            path = site.refresh(table, ref.id)
            if path is not None:
                return Source(table, ref.id, ref.state, 'replica' if had else 'refreshed', path)
        path, _route = site.snapshot_replica(table, ref.id, self.tmp)
        return Source(table, ref.id, ref.state, 'snapshot', path)

    def _view(self, table: str) -> None:
        info = self.site.info(table)
        mine = [s for s in self.sources if s.table == table and s.path is not None]
        copied = [s for s in mine if s.verdict == 'remote' and self.runs == 'application']
        files = [s.path for s in mine if s not in copied]
        name = quote(table)
        where = self.filters[table]
        parts = []
        if copied:  # the rows, not a way to them: an application's SQL runs here
            rows = quote(f'_remote_{table}')
            with self.reading():
                self.connection.execute(
                    f'CREATE TEMP TABLE {rows} AS '
                    f'SELECT * FROM {_parquet([s.path for s in copied])} WHERE {where}'
                )
            parts.append(f'SELECT * FROM {rows}')
        if files:
            parts.append(f'SELECT * FROM {_parquet(files)} WHERE {where}')
        if parts:
            # The site's own connection to the target is shared: what a session makes is TEMP.
            kind = 'TEMP VIEW' if self.shared else 'VIEW'
            with self.reading():
                self.connection.execute(
                    f'CREATE {kind} {name} AS {" UNION ALL BY NAME ".join(parts)}'
                )
        else:  # no rows to show: an empty relation with the table's columns
            columns = table_columns(info.ddl[0])
            definition = ', '.join(
                f'{quote(column.name)} {duck_type(column, info.key)}' for column in columns
            )
            empty = quote(f'_empty_{table}')
            self.connection.execute(f'CREATE TEMP TABLE {empty} ({definition})')
            self.connection.execute(f'CREATE VIEW {name} AS SELECT * FROM {empty}')

    def _copy(self, name: str) -> None:
        """An ordinary table from index.db, copied into the session's memory."""
        index = sqlite3.connect(chunk_uri(self.site.path / 'index.db', 'ro'), uri=True)
        try:
            columns = index.execute(f'PRAGMA table_info({quote(name)})').fetchall()
            if not columns:
                raise KeyError(f'no table {name!r} in index.db')
            kinds = [
                {
                    row[0]
                    for row in index.execute(
                        f'SELECT DISTINCT typeof({quote(column[1])}) FROM {quote(name)}'
                    )
                }
                - {'null'}
                for column in columns
            ]
            types = [
                _ordinary_type(column[2], kind) for column, kind in zip(columns, kinds, strict=True)
            ]
            definition = ', '.join(
                f'{quote(column[1])} {kind}' for column, kind in zip(columns, types, strict=True)
            )
            rows = index.execute(f'SELECT * FROM {quote(name)}').fetchall()
            text = [
                i
                for i, (kind, found) in enumerate(zip(types, kinds, strict=True))
                if kind == 'VARCHAR' and found - {'text'}
            ]
            if text:  # a mixed column: carry every value as text
                rows = [
                    tuple(
                        _as_text(value) if i in text and value is not None else value
                        for i, value in enumerate(row)
                    )
                    for row in rows
                ]
        finally:
            index.close()
        kind = 'TEMP TABLE' if self.shared else 'TABLE'
        self.connection.execute(f'CREATE {kind} {quote(name)} ({definition})')
        if rows:
            marks = ', '.join('?' * len(columns))
            self.connection.executemany(f'INSERT INTO {quote(name)} VALUES ({marks})', rows)
        self.copied[name] = len(rows)

    # -- using

    @contextmanager
    def reading(self) -> Iterator[None]:
        """Around a statement that may read the target: what stops it is an OffloadError."""
        if not self.away or self.runs == 'application' and self._shut:
            yield
            return
        table = next(iter(self.away))
        chunks = [ref.id for refs in self.away.values() for ref in refs]
        try:
            with self.site.remote.reading(table, chunks, named=self.named, address=self.address):
                yield
        except OffloadError:
            here = [s for s in self.sources if isinstance(s.path, Path) and s.verdict != 'remote']
            if gone := [s.path for s in here if not s.path.exists()]:  # not the target's doing
                which = f' ({gone[0].name})' if self.named else ''
                raise HyperError(
                    f'a replica here{which} was superseded or dropped while the query ran, its '
                    'grace shorter than the query: run it again'
                ) from None
            raise

    def shut(self, *, readable: bool = False) -> None:
        """Close DuckDB to everything outside the session (`remote.shut`), once its copies are
        made; with `readable`, the local replicas its views read stay within reach."""
        files = [s.path for s in self.sources if isinstance(s.path, Path)] if readable else []
        shut(self.connection, files)
        self._shut, self._within = True, bool(files)

    def _allowed(self, sql: str) -> None:
        """Refuse a statement that could write a file, where files are within reach: DuckDB
        lets SQL write what it lets it read, and those are the store's own replicas."""
        if not self._within:
            return
        for statement in self.connection.extract_statements(sql):
            if statement.type not in WITHIN:
                raise OffloadError(
                    f'a {statement.type.name} statement in a session that holds offloaded rows: '
                    'it runs queries, and statements on tables of its own, and no other'
                )

    def execute(self, sql: str, params: Any = None) -> duckdb.DuckDBPyConnection:
        """DuckDB SQL on the session's views and copies."""
        self._allowed(sql)
        with self.reading():
            return self.connection.execute(sql, params)

    def sql(self, sql: str) -> duckdb.DuckDBPyRelation:
        self._allowed(sql)
        return self.connection.sql(sql)

    def explain(self) -> str:
        """Per table: the view's filter, and each chunk's source (replica, refreshed, ...)."""
        lines = []
        for table, where in self.filters.items():
            mine = [s for s in self.sources if s.table == table]
            counts = {
                verdict: sum(1 for s in mine if s.verdict == verdict)
                for verdict in (
                    'replica', 'refreshed', 'snapshot', 'stale replica', 'left out', 'remote',
                )
            }  # fmt: skip
            summary = ', '.join(f'{n} {verdict}' for verdict, n in counts.items() if n)
            lines.append(f'{table}: {len(mine)} chunks ({summary or "none"}); filter: {where}')
            lines += [f'  {s.chunk} {s.state:<8} {s.verdict}' for s in mine]
        lines += [f'{name}: ordinary table, {n} rows copied' for name, n in self.copied.items()]
        return '\n'.join(lines)

    def close(self) -> None:
        self.connection.close()
        shutil.rmtree(self.tmp, ignore_errors=True)

    def __enter__(self) -> DuckSession:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()
