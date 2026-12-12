# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""Prototype of the "tables" interface: table handles that carry their own plans.

It stands in for the package in the examples. It sits on the engine in src/hypersqlite and
never changes it. Where the engine lacks something, the gap is filled here and marked
ENGINE GAP; cost.md lists them.
"""

from __future__ import annotations

import atexit
import heapq
import os
import re
import socket
import sqlite3
import sys
import threading
import uuid
import warnings
from collections import Counter
from collections.abc import Callable, Iterable, Iterator, Mapping
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, closing, contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from operator import itemgetter
from pathlib import Path
from typing import Any

from cmdkit.logging import Rotation
from cmdkit.types import TimeDelta

from hypersqlite.catalog import bound_columns, connect, immediate, quote, table_columns
from hypersqlite.chunk import chunk_uri
from hypersqlite.errors import ArchivedChunkError, ChunkBusyError, HyperError
from hypersqlite.ids import as_blob, as_uuid, format_time, id_floor, id_time, new_id, parse_time
from hypersqlite.predicate import And, Atom, Col, Not, Or, Pred, row_sql
from hypersqlite.site import CheckReport, DropReport, Site

# The shared .duckdb() prototype lives one folder up.
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from duck_session import DuckSession, NotExactError  # noqa: E402, F401 (re-exported)

__all__ = [
    'Store',
    'Table',
    'Column',
    'Plan',
    'Chunk',
    'Policy',
    'Col',
    'describe',
    'id_floor',
    'id_time',
    'HyperError',
    'ArchivedChunkError',
    'ChunkBusyError',
    'IdRangeError',
    'PlanMismatchError',
    'TrackingTableWarning',
]

INDEX = 'index.db'
LIBRARY_TABLES = {'_hyper', '_deferred', '_lease', '_policy', '_claim'}
WRITES = {sqlite3.SQLITE_INSERT, sqlite3.SQLITE_UPDATE, sqlite3.SQLITE_DELETE}
# ENGINE GAP: _hyper has no id_tolerance, and its archive_after counts from the seal, not
# from the data. The prototype keeps both in a table of its own.
EXTRA_DDL = (
    'CREATE TABLE IF NOT EXISTS "_policy" '
    '(name TEXT PRIMARY KEY, archive_age REAL, id_tolerance REAL NOT NULL)',
    'CREATE TABLE IF NOT EXISTS "_claim" '
    '(tbl TEXT NOT NULL, chunk BLOB, host TEXT NOT NULL, pid INTEGER NOT NULL, '
    'token TEXT NOT NULL, started TEXT NOT NULL)',
)
_SLOT = re.compile(r'\{where(?::([A-Za-z_][A-Za-z0-9_]*))?\}')
_TOKEN = re.compile(r'"(?:[^"]|"")*"|\?')
_LITERALS = re.compile(r"'(?:[^']|'')*'|\"(?:[^\"]|\"\")*\"")


class IdRangeError(HyperError):
    """A supplied id is further from the active chunk's time span than the table allows."""


class PlanMismatchError(HyperError):
    """Plan.verify found that the pruned read and the full read disagree."""


class TrackingTableWarning(UserWarning):
    """Raw SQL touched a hyper table's tracking rows or a library table in index.db."""


def _seconds(value: str | float | timedelta | None) -> float | None:
    return None if value is None else TimeDelta(value).total_seconds()


def _columns_of(pred: Pred) -> set[str]:
    match pred:
        case Atom(column, _, _):
            return {column}
        case Not(item):
            return _columns_of(item)
        case And(items) | Or(items):
            return set().union(*(_columns_of(item) for item in items))
    raise TypeError(f'not a predicate: {pred!r}')


def _named(sql: str, params: list[Any]) -> tuple[str, dict[str, Any]]:
    """Positional ? in rendered predicate SQL become :_w0, :_w1, ... (identifiers untouched)."""
    named: dict[str, Any] = {}

    def swap(match: re.Match[str]) -> str:
        if match.group(0) != '?':
            return match.group(0)
        slot = f'_w{len(named)}'
        named[slot] = params[len(named)]
        return f':{slot}'

    return _TOKEN.sub(swap, sql), named


def _qualify(sql: str, alias: str | None) -> str:
    """Prefix every quoted column in rendered predicate SQL with a table alias."""
    if alias is None:
        return sql
    return _TOKEN.sub(lambda m: f'{quote(alias)}.{m.group(0)}' if m.group(0) != '?' else '?', sql)


def render(template: str, where: str, where_params: Mapping[str, Any], params: Any) -> tuple:
    """A template with {where} (or {where:alias}) filled in, and the merged parameters."""
    if not _SLOT.search(template):
        raise ValueError('a plan template must contain {where}, ANDed into its WHERE clause')
    if '?' in _LITERALS.sub('', template):
        raise ValueError('use named parameters (:name) in a plan template, not ?')
    given = dict(params or {})
    if clash := [name for name in given if name.startswith('_w')]:
        raise ValueError(f"parameter names starting with _w are the plan's: {clash}")
    text = _SLOT.sub(lambda m: f'({_qualify(where, m.group(1))})', template)
    return text, {**given, **where_params}


@dataclass(frozen=True)
class Policy:
    """A hyper table's policies, as recorded."""

    rotation: Rotation
    stats: tuple[str, ...]
    grace: float
    archive_age: float | None  # seconds; archive a sealed chunk once its newest row is this old
    id_tolerance: float  # seconds a supplied id may lie outside the active chunk's span


class Column(Col):
    """A column of one table, for building predicates: tasks.c.exit_code > 0."""

    def __init__(self, table: Table, name: str) -> None:
        super().__init__(name)
        self.table = table

    @property
    def stats(self) -> bool:
        """Whether sealed chunks record this column's bounds (so it can prune)."""
        policy = self.table.policy
        return policy is not None and self.name in policy.stats


class Columns:
    """The columns of a table by name: tasks.c.status, or tasks.c['status']."""

    def __init__(self, table: Table, names: tuple[str, ...]) -> None:
        self._table, self._names = table, names

    def __getattr__(self, name: str) -> Column:
        if name.startswith('_') or name not in self._names:
            raise AttributeError(f'{self._table.name!r} has no column {name!r}: {self._names}')
        return Column(self._table, name)

    def __getitem__(self, name: str) -> Column:
        if name not in self._names:
            raise KeyError(f'{self._table.name!r} has no column {name!r}: {self._names}')
        return Column(self._table, name)

    def __iter__(self) -> Iterator[Column]:
        return (Column(self._table, name) for name in self._names)

    def __dir__(self) -> list[str]:
        return list(self._names)


class Chunk:
    """One chunk of a plan. `with chunk as conn:` gives a read-only connection to its rows."""

    def __init__(self, plan: Plan, ref: Any, upper: bytes | None) -> None:
        self.plan, self.ref, self.upper = plan, ref, upper  # upper: newest id, if known
        self.id = None if ref is None else ref.id
        self.state = 'ordinary' if ref is None else ref.state
        self.format = 'sqlite' if ref is None else ref.format
        self._conn: sqlite3.Connection | None = None

    @property
    def where(self) -> str:
        return self.plan.where()[0]

    @property
    def params(self) -> dict[str, Any]:
        return self.plan.where()[1]

    def render(self, template: str, params: Mapping[str, Any] | None = None) -> tuple:
        """The template with this plan's predicate in {where}, and the merged parameters."""
        return render(template, self.where, self.params, params)

    def open(self) -> sqlite3.Connection:
        store = self.plan.table.store
        if self.ref is None:  # an ordinary table: index.db itself, attached as idx too
            uri = chunk_uri(store.path / INDEX, 'ro')
            conn = sqlite3.connect(uri, uri=True, isolation_level=None)
            conn.execute('ATTACH DATABASE ? AS idx', (uri,))
        else:  # archived chunks load only the rows the predicate may match
            conn = self.ref.read(self.plan.predicate)
        conn.set_authorizer(store._authorizer('idx'))
        return conn

    def __enter__(self) -> sqlite3.Connection:
        self._conn = self.open()
        return self._conn

    def __exit__(self, *exc: object) -> None:
        if self._conn is not None:
            self._conn.close()
            self._conn = None

    def __repr__(self) -> str:
        return f'Chunk({self.id}, {self.state}, {self.format})'


class Plan:
    """The chunks a predicate may match, with the ways to run the application's SQL on them."""

    def __init__(self, table: Table, predicate: Pred | None, prune: bool) -> None:
        self.table, self.predicate, self.prune = table, predicate, prune
        self.chunks_read = 0  # set by the helpers, for explain and tests
        if not table.is_hyper:
            self.engine = None
            self.chunks = [Chunk(self, None, None)]
            self.considered = 1
            return
        site = table.store.site
        self.engine = site.plan(table.name, predicate, prune=prune)
        high = quote(bound_columns(table.key)[1])
        uppers = {  # ENGINE GAP: ChunkRef does not carry the key's upper bound
            as_uuid(row[0]): row[1]
            for row in site.index.execute(
                f'SELECT id, {high} FROM {quote(table.name)} '
                "WHERE state IN ('sealed', 'archived') AND dirty = 0"
            )
        }
        self.chunks = [Chunk(self, ref, uppers.get(ref.id)) for ref in self.engine.chunks]
        self.considered = self.engine.considered

    def __iter__(self) -> Iterator[Chunk]:
        return iter(self.chunks)

    def __len__(self) -> int:
        return len(self.chunks)

    @property
    def pruned(self) -> int:
        return self.considered - len(self.chunks)

    def where(self, alias: str | None = None) -> tuple[str, dict[str, Any]]:
        """The predicate on one chunk's rows, SQLite dialect, with named parameters."""
        sql, params = row_sql(self.predicate, key=self.table.key)
        sql, named = _named(sql, params)
        return _qualify(sql, alias), named

    def _render(self, template: str, params: Mapping[str, Any] | None) -> tuple:
        sql, named = self.where()
        return render(template, sql, named, params)

    def query(
        self, template: str, params: Mapping[str, Any] | None = None, *, newest_first: bool = False
    ) -> Iterator[tuple]:
        """Run the template on every chunk in turn, rows chained (oldest chunk first)."""
        sql, values = self._render(template, params)
        for chunk in reversed(self.chunks) if newest_first else self.chunks:
            with chunk as conn:
                self.chunks_read += 1
                yield from conn.execute(sql, values)

    def merge(
        self,
        template: str,
        params: Mapping[str, Any] | None = None,
        *,
        key: Callable[[tuple], Any] = itemgetter(0),
        reverse: bool = False,
    ) -> Iterator[tuple]:
        """Rows in one order across chunks: the template must ORDER BY that key in each chunk.

        Holds every kept chunk open at once (archived ones loaded in memory).
        """
        sql, values = self._render(template, params)

        def ordered(rows: Iterable[tuple]) -> Iterator[tuple]:
            previous = None
            for row in rows:
                found = key(row)
                if previous is not None and (found < previous if not reverse else found > previous):
                    raise ValueError("merge() needs each chunk's rows in key order: ORDER BY it")
                previous = found
                yield row

        with ExitStack() as stack:
            cursors = []
            for chunk in self.chunks:
                conn = stack.enter_context(chunk)
                cursors.append(ordered(conn.execute(sql, values)))
            self.chunks_read += len(cursors)
            yield from heapq.merge(*cursors, key=key, reverse=reverse)

    def latest(
        self,
        n: int,
        template: str,
        params: Mapping[str, Any] | None = None,
        *,
        key: Callable[[tuple], Any] = itemgetter(0),
    ) -> list[tuple]:
        """The n rows with the newest keys. The template must ORDER BY the key DESC.

        Chunks are read newest first; a chunk whose recorded newest id is older than the n-th
        row found so far is skipped, so ranges that overlap (route by arrival) stay correct.
        Test mode reads every chunk.
        """
        sql, values = self._render(template, params)
        best: list[tuple[bytes, int, tuple]] = []
        for chunk in sorted(self.chunks, key=lambda c: c.id or uuid.UUID(int=0), reverse=True):
            if self.prune and len(best) >= n and chunk.upper is not None:
                if chunk.upper < best[0][0]:
                    continue
            with chunk as conn:
                self.chunks_read += 1
                previous = None
                for row in conn.execute(sql, values):
                    found = as_blob(key(row))
                    if previous is not None and found > previous:
                        raise ValueError('latest() needs rows newest first: ORDER BY the key DESC')
                    previous = found
                    if len(best) < n:
                        heapq.heappush(best, (found, len(best), row))
                    elif found > best[0][0]:
                        heapq.heapreplace(best, (found, best[0][1], row))
                    else:
                        break  # this chunk has nothing newer
        return [row for _, _, row in sorted(best, key=itemgetter(0), reverse=True)]

    def map(
        self, fn: Callable[[sqlite3.Connection, Chunk], Any], *, workers: int | None = None
    ) -> list[Any]:
        """fn(conn, chunk) on every chunk, in threads; results in chunk order."""
        lock = threading.Lock()  # ENGINE GAP: opening a chunk uses the shared index connection

        def run(chunk: Chunk) -> Any:
            with lock:
                conn = chunk.open()
            with closing(conn):
                return fn(conn, chunk)

        with ThreadPoolExecutor(workers) as pool:
            results = list(pool.map(run, self.chunks))
        self.chunks_read += len(self.chunks)
        return results

    def verify(self, template: str, params: Mapping[str, Any] | None = None) -> int:
        """Run the template pruned and unpruned; raise PlanMismatchError if the rows differ."""
        pruned = Counter(self.query(template, params))
        full = Counter(self.table.plan(self.predicate, prune=False).query(template, params))
        if pruned != full:
            missing, extra = full - pruned, pruned - full
            raise PlanMismatchError(
                f'{sum(missing.values())} rows only without pruning, {sum(extra.values())} only '
                f'with it: the template must imply the plan predicate {self.predicate}'
            )
        return sum(full.values())

    def duckdb(self, *, live: bool = True, tables: Iterable[str] = ()) -> DuckSession:
        """A DuckDB session whose view holds exactly this plan's rows. Its SQL is DuckDB's.

        On an ordinary table the session holds a copy of it instead.
        """
        site = self.table.store.site
        if self.engine is None:
            return DuckSession(site, [], tables=[self.table.name, *tables])
        return DuckSession(
            site, [(self.table.name, self.predicate, self.engine.chunks)], live=live, tables=tables
        )

    def explain(self) -> str:
        """The predicate, the pruning SQL, and each chunk with its verdict."""
        if self.engine is None:
            return f'table: {self.table.name} (ordinary, in index.db): one chunk, no pruning'
        lines = [self.engine.explain()]
        if self.predicate is not None:
            policy = self.table.policy
            blind = sorted(c for c in _columns_of(self.predicate) if c not in policy.stats)
            if blind:
                lines.append(f'columns without stats (prune nothing): {", ".join(blind)}')
        return '\n'.join(lines)


class Table:
    """A handle on one table in index.db: ordinary, or hyper with its chunks."""

    def __init__(self, store: Store, name: str) -> None:
        self.store, self.name = store, name
        self._writer: Any = None
        self._columns: tuple[str, ...] | None = None

    # ------------------------------------------------------------ description

    @property
    def is_hyper(self) -> bool:
        found = self.store.site.index.execute('SELECT 1 FROM "_hyper" WHERE name = ?', (self.name,))
        return found.fetchone() is not None

    @property
    def columns(self) -> tuple[str, ...]:
        if self._columns is None:
            if self.is_hyper:
                ddl = self.store.site.info(self.name).ddl[0]
                self._columns = tuple(column.name for column in table_columns(ddl))
            else:
                rows = self.store.site.index.execute(f'PRAGMA table_info({quote(self.name)})')
                self._columns = tuple(row[1] for row in rows)
            if not self._columns:
                raise KeyError(f'no table {self.name!r} in index.db')
        return self._columns

    @property
    def c(self) -> Columns:
        return Columns(self, self.columns)

    @property
    def key(self) -> str | None:
        if self.is_hyper:
            return self.store.site.info(self.name).key
        rows = self.store.site.index.execute(f'PRAGMA table_info({quote(self.name)})')
        keys = [row[1] for row in rows if row[5] == 1]
        return keys[0] if keys else None

    @property
    def policy(self) -> Policy | None:
        if not self.is_hyper:
            return None
        info = self.store.site.info(self.name)
        age, tolerance = self.store.site.index.execute(
            'SELECT archive_age, id_tolerance FROM "_policy" WHERE name = ?', (self.name,)
        ).fetchone()
        return Policy(info.rotation, info.stats, info.grace, age, tolerance)

    # ------------------------------------------------------------ marking hyper

    def make_hyper(
        self,
        rotation: Rotation | str | int,
        *,
        no_stats: Iterable[str] = (),
        archive_age: str | float | timedelta | None = None,
        id_tolerance: str | float | timedelta = '5m',
        grace: str | float | timedelta = '60s',
    ) -> Policy:
        """Make this STRICT table hyper. Every column carries stats unless named in no_stats."""
        skip = set(no_stats)
        if unknown := skip - set(self.columns):
            raise ValueError(f'no such columns in {self.name!r}: {sorted(unknown)}')
        ddl = self.store.site.index.execute(
            "SELECT sql FROM sqlite_schema WHERE type = 'table' AND name = ?", (self.name,)
        ).fetchone()[0]
        collated = set()
        if 'COLLATE' in ddl.upper():
            collated = {column.name for column in table_columns(ddl) if column.type == 'TEXT'}
        if collated - skip:  # ENGINE GAP: the engine refuses collated stats columns
            warnings.warn(
                f'no stats on {sorted(collated - skip)} until the engine supports collations',
                stacklevel=2,
            )
        stats = [c for c in self.columns if c not in skip and c not in collated]
        self.store.site.make_hyper(self.name, rotation=rotation, stats=stats, grace=grace)
        with immediate(self.store.site.index) as idx:
            idx.execute(
                'INSERT INTO "_policy" (name, archive_age, id_tolerance) VALUES (?, ?, ?)',
                (self.name, _seconds(archive_age), _seconds(id_tolerance)),
            )
        self._columns = None
        self.store._hyper_names.add(self.name)
        return self.policy  # type: ignore[return-value]

    def set_policy(
        self,
        *,
        rotation: Rotation | str | None = None,
        archive_age: str | float | timedelta | None | bool = False,
        id_tolerance: str | float | timedelta | None = None,
    ) -> Policy:
        """Change policies; each governs only what happens next. archive_age=None: never."""
        if rotation is not None:
            self.store.site.set_rotation(self.name, rotation)
        with immediate(self.store.site.index) as idx:
            if archive_age is not False:
                idx.execute(
                    'UPDATE "_policy" SET archive_age = ? WHERE name = ?',
                    (_seconds(archive_age), self.name),  # type: ignore[arg-type]
                )
            if id_tolerance is not None:
                idx.execute(
                    'UPDATE "_policy" SET id_tolerance = ? WHERE name = ?',
                    (_seconds(id_tolerance), self.name),
                )
        return self.policy  # type: ignore[return-value]

    # ------------------------------------------------------------ writing

    def new_id(self) -> uuid.UUID:
        """A fresh uuid7 key, at the store's clock."""
        return self.store.new_id()

    def _writer_for(self) -> Any:
        if self._writer is None:
            self._writer = self.store.site.writer(self.name)
        return self._writer

    @contextmanager
    def batch(self) -> Iterator[sqlite3.Connection]:
        """A write transaction: the active chunk for a hyper table, index.db otherwise.

        On a hyper table, new_id() is an SQL function on the connection, and the ids of the
        rows inserted are checked against the table's id tolerance before the commit.
        """
        self.store._wrote()
        if not self.is_hyper:
            with immediate(self.store.index) as conn:
                yield conn
            return
        writer = self._writer_for()
        name, key = quote(self.name), quote(self.key)  # type: ignore[arg-type]
        with writer.insert() as conn:
            conn.create_function('new_id', 0, lambda: self.store.new_id().bytes)
            before = conn.execute(f'SELECT coalesce(max(rowid), 0) FROM {name}').fetchone()[0]
            yield conn
            low, high = conn.execute(
                f'SELECT min({key}), max({key}) FROM {name} WHERE rowid > ?', (before,)
            ).fetchone()
            if low is not None:
                self._check_ids(low, high, writer.created)

    def _check_ids(self, low: bytes, high: bytes, started: datetime) -> None:
        tolerance = timedelta(seconds=self.policy.id_tolerance)  # type: ignore[union-attr]
        earliest, latest = started - tolerance, self.store.clock() + tolerance
        if id_time(low) < earliest or id_time(high) > latest:
            raise IdRangeError(
                f'ids from {format_time(id_time(low))} to {format_time(id_time(high))} fall '
                f'outside {format_time(earliest)} .. {format_time(latest)} for {self.name!r} '
                f'(the active chunk began {format_time(started)}; tolerance {tolerance})'
            )

    def insert(self, rows: Iterable[Mapping[str, Any]]) -> list[uuid.UUID] | None:
        """INSERT INTO t (keys) VALUES (?, ...) for each mapping, in one transaction.

        On a hyper table the library mints the key for rows without one and returns every
        row's key, in order. Keys of the mappings must be columns of the table.
        """
        rows = list(rows)
        hyper, key = self.is_hyper, self.key
        ids: list[uuid.UUID] = []
        groups: dict[tuple[str, ...], list[tuple]] = {}
        for row in rows:
            row = dict(row)
            if hyper:
                row.setdefault(key, self.new_id())
                row[key] = as_uuid(row[key])
                ids.append(row[key])
                row[key] = row[key].bytes
            groups.setdefault(tuple(row), []).append(tuple(row.values()))
        for names in groups:
            if unknown := [name for name in names if name not in self.columns]:
                raise ValueError(f'no such columns in {self.name!r}: {unknown}')
        with self.batch() as conn:
            for names, values in groups.items():
                marks = ', '.join('?' * len(names))
                columns = ', '.join(quote(name) for name in names)
                conn.executemany(
                    f'INSERT INTO {quote(self.name)} ({columns}) VALUES ({marks})', values
                )
        return ids if hyper else None

    @contextmanager
    def _claim(self, chunk: uuid.UUID | None) -> Iterator[None]:
        # ENGINE GAP: a real claim is written in the dirty + 1 transaction, not its own.
        stamp = format_time(self.store.clock())
        mine = (self.name, None if chunk is None else chunk.bytes, *self.store.owner, stamp)
        with immediate(self.store.site.index) as idx:
            cursor = idx.execute('INSERT INTO "_claim" VALUES (?, ?, ?, ?, ?, ?)', mine)
            rowid = cursor.lastrowid
        try:
            yield
        finally:
            with immediate(self.store.site.index) as idx:
                idx.execute('DELETE FROM "_claim" WHERE rowid = ?', (rowid,))

    @contextmanager
    def update(self, row_id: uuid.UUID | bytes | str) -> Iterator[sqlite3.Connection]:
        """A write transaction on the chunk holding a row (index.db for an ordinary table)."""
        self.store._wrote()
        if not self.is_hyper:
            with immediate(self.store.index) as conn:
                found = conn.execute(
                    f'SELECT 1 FROM {quote(self.name)} WHERE {quote(self.key)} = ?', (row_id,)
                ).fetchone()
                if found is None:
                    raise KeyError(f'no row {row_id!r} in {self.name!r}')
                yield conn
            return
        with self._claim(None), self.store.site.update(self.name, row_id) as conn:
            yield conn

    def update_many(
        self, ids: Iterable[uuid.UUID | bytes | str]
    ) -> Iterator[tuple[sqlite3.Connection, list[bytes]]]:
        """(conn, ids in that chunk) per chunk, each under one write transaction.

        Every id is found before anything is written: an unknown id raises KeyError and one in
        an archived chunk ArchivedChunkError, and nothing changes. Leaving the loop early
        rolls back the chunk in hand; chunks already done stay committed.
        """
        self.store._wrote()
        wanted = sorted({as_blob(row_id) for row_id in ids})
        if not wanted:
            return
        key = self.c[self.key]  # type: ignore[index]
        found: dict[uuid.UUID, list[bytes]] = {}
        archived: set[bytes] = set()
        for chunk in self.plan(key.between(as_uuid(wanted[0]), as_uuid(wanted[-1]))):
            with chunk as conn:
                for start in range(0, len(wanted), 500):
                    part = wanted[start : start + 500]
                    marks = ', '.join('?' * len(part))
                    hits = conn.execute(
                        f'SELECT {quote(key.name)} FROM {quote(self.name)} '
                        f'WHERE {quote(key.name)} IN ({marks})',
                        part,
                    ).fetchall()
                    if chunk.format == 'parquet':
                        archived.update(hit[0] for hit in hits)
                    else:
                        found.setdefault(chunk.id, []).extend(hit[0] for hit in hits)
        live = {hit for hits in found.values() for hit in hits}
        if missing := set(wanted) - live - archived:
            raise KeyError(
                f'{len(missing)} ids not in {self.name!r}, such as {as_uuid(min(missing))}'
            )
        if archived - live:
            raise ArchivedChunkError(f'{len(archived - live)} ids are in archived chunks')
        for chunk_id, hits in found.items():
            with self._claim(chunk_id), self.store.site.write_chunk(self.name, chunk_id) as conn:
                yield conn, hits

    @contextmanager
    def rewrite(self, row_id: uuid.UUID | bytes | str) -> Iterator[sqlite3.Connection]:
        """Thaw the archived chunk holding a row, edit it, and write it back as Parquet."""
        key = self.c[self.key]  # type: ignore[index]
        for chunk in self.plan(key == as_uuid(row_id)):
            if chunk.format != 'parquet':
                continue
            with chunk as conn:
                hit = conn.execute(
                    f'SELECT 1 FROM {quote(self.name)} WHERE {quote(key.name)} = ?',
                    (as_blob(row_id),),
                ).fetchone()
            if hit:
                with self._claim(chunk.id), self.store.site.rewrite(self.name, chunk.id) as conn:
                    yield conn
                return
        raise KeyError(f'no row {as_uuid(row_id)} in an archived chunk of {self.name!r}')

    # ------------------------------------------------------------ reading

    def duckdb(self, *, live: bool = True, tables: Iterable[str] = ()) -> DuckSession:
        """A DuckDB session with this table as a view of every row. Its SQL is DuckDB's."""
        return self.plan().duckdb(live=live, tables=tables)

    def plan(self, predicate: Pred | None = None, *, prune: bool | None = None) -> Plan:
        """The chunks that may hold rows matching the predicate (all of them in test mode)."""
        if predicate is not None and (unknown := _columns_of(predicate) - set(self.columns)):
            raise ValueError(f'no such columns in {self.name!r}: {sorted(unknown)}')
        return Plan(self, predicate, not self.store.test_mode if prune is None else prune)

    # ------------------------------------------------------------ operations

    def rotate(self) -> uuid.UUID:
        return self.store.site.rotate(self.name)

    def rotate_due(self) -> bool:
        """Rotate the active chunk if its policy says it is due, with or without a writer."""
        writer = self._writer_for()  # ENGINE GAP: no public rotate_due; uses Writer internals
        writer._refresh(force=True)
        if writer._due(self.store.clock()):
            writer._rotate()
            return True
        return False

    def seal_due(self) -> list[uuid.UUID]:
        return self.store.site.seal_due(self.name)

    def archive(self, chunk_id: uuid.UUID | bytes | str) -> Path:
        return self.store.site.archive(self.name, chunk_id)

    def archive_due(self) -> list[uuid.UUID]:
        """Archive clean sealed chunks whose newest row is older than archive_age."""
        age = self.policy.archive_age  # type: ignore[union-attr]
        if age is None:
            return []
        cutoff = id_floor(self.store.clock() - timedelta(seconds=age)).bytes
        high = quote(bound_columns(self.key)[1])  # type: ignore[arg-type]
        due = self.store.site.index.execute(
            f"SELECT id FROM {quote(self.name)} WHERE state = 'sealed' AND dirty = 0 "
            f'AND ({high} < ? OR ({high} IS NULL AND id < ?)) ORDER BY id',
            (cutoff, cutoff),
        ).fetchall()
        done = []
        for (chunk_bytes,) in due:
            try:
                self.store.site.archive(self.name, chunk_bytes)
                done.append(as_uuid(chunk_bytes))
            except HyperError:  # written to or archived since we looked: next pass
                continue
        return done

    def check(self, *, repair: bool = False) -> CheckReport:
        """Verify bounds and files; repair only chunks no live process has claimed."""
        report = self.store.site.check(self.name)
        if not repair or not (report.bad_bounds or report.dirty):
            return report
        live = self.store._live_claims(self.name, report.dirty)
        if live:  # ENGINE GAP: engine repair is all chunks or none, and zeroes dirty
            report.busy = live  # type: ignore[attr-defined]
            return report
        repaired = self.store.site.check(self.name, repair=True)
        with immediate(self.store.site.index) as idx:
            idx.execute('DELETE FROM "_claim" WHERE tbl = ?', (self.name,))
        return repaired

    def drop_before(self, when: datetime) -> DropReport:
        return self.store.site.drop_before(self.name, when)

    def rebuild_index(self) -> list[uuid.UUID]:
        return self.store.site.rebuild_index(self.name)

    def info(self) -> dict[str, Any]:
        """Policies and chunk counts (a hyper table) or the row count (an ordinary one)."""
        idx = self.store.site.index
        name = quote(self.name)
        if not self.is_hyper:
            return {
                'table': self.name,
                'hyper': False,
                'rows': idx.execute(f'SELECT count(*) FROM {name}').fetchone()[0],
            }
        policy = self.policy
        states = dict(idx.execute(f'SELECT state, count(*) FROM {name} GROUP BY state'))
        rows, size, dirty = idx.execute(
            f'SELECT sum(rows), sum(bytes), sum(dirty > 0) FROM {name}'
        ).fetchone()
        return {
            'table': self.name,
            'hyper': True,
            'rotation': str(policy.rotation),
            'archive_age': policy.archive_age,
            'id_tolerance': policy.id_tolerance,
            'stats': len(policy.stats),
            'chunks': states,
            'rows_recorded': rows or 0,
            'bytes_sealed': size or 0,
            'dirty_chunks': dirty or 0,
        }


class Store:
    """A HyperSQLite site: index.db and the chunk folders of its hyper tables."""

    def __init__(
        self,
        path: str | os.PathLike[str],
        *,
        clock: Callable[[], datetime] | None = None,
        test_mode: bool | None = None,
        maintain: bool | str = 'auto',
        interval: str | float = '60s',
        busy_timeout: float = 30.0,
    ) -> None:
        self.path = Path(path)
        self.clock = clock or (lambda: datetime.now(UTC))
        self._custom_clock = clock is not None
        self._last_id, self._id_lock = 0, threading.Lock()
        if test_mode is None:
            test_mode = os.environ.get('HYPERSQLITE_TEST_MODE', '') not in ('', '0')
        self.test_mode = test_mode
        self.site = Site.open(self.path, clock=self.clock, busy_timeout=busy_timeout)
        with immediate(self.site.index) as idx:
            for statement in EXTRA_DDL:
                idx.execute(statement)
        self._hyper_names = {r[0] for r in self.site.index.execute('SELECT name FROM "_hyper"')}
        self.index = connect(self.path / INDEX, busy_timeout=busy_timeout)
        self.index.set_authorizer(self._authorizer('main'))
        self.owner = (socket.gethostname(), os.getpid(), uuid.uuid4().hex[:12])
        self._maintain, self._interval = maintain, _seconds(interval) or 60.0
        self._tables: dict[str, Table] = {}
        self._thread: threading.Thread | None = None
        self._stop = threading.Event()

    # ------------------------------------------------------------ basics

    def table(self, name: str) -> Table:
        if name not in self._tables:
            table = Table(self, name)
            table.columns  # noqa: B018 - raises KeyError for an unknown table
            self._tables[name] = table
        return self._tables[name]

    def tables(self) -> list[str]:
        rows = self.site.index.execute(
            "SELECT name FROM sqlite_schema WHERE type = 'table' AND name NOT LIKE '\\_%' "
            "ESCAPE '\\' AND name NOT LIKE 'sqlite%' ORDER BY name"
        )
        return [row[0] for row in rows]

    def new_id(self) -> uuid.UUID:
        """A uuid7 at the store's clock, increasing within this store like stdlib uuid7()."""
        if not self._custom_clock:
            return new_id()
        with self._id_lock:
            minted = max(new_id(self.clock()).int, self._last_id + 1)
            self._last_id = minted
        return uuid.UUID(int=minted)

    def _authorizer(self, schema: str) -> Callable[..., int]:
        def check(action: int, arg1: str | None, arg2: str | None, db: str | None, _: Any) -> int:
            if action == sqlite3.SQLITE_READ or action in WRITES:
                db = db or ('main' if schema == 'main' else None)  # count(*) names no schema
                if arg1 in LIBRARY_TABLES or (db == schema and arg1 in self._hyper_names):
                    verb = 'writes' if action in WRITES else 'reads'
                    warnings.warn(
                        f'this statement {verb} {db}.{arg1}, which holds chunk bookkeeping, '
                        f'not rows; plan the table through its handle',
                        TrackingTableWarning,
                        stacklevel=2,
                    )
            return sqlite3.SQLITE_OK

        return check

    def close(self) -> None:
        self.stop_maintenance()
        self.index.close()
        self.site.close()

    def __enter__(self) -> Store:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    # ------------------------------------------------------------ maintenance

    def _wrote(self) -> None:
        if self._maintain == 'auto' and self._thread is None:
            self.start_maintenance()

    @contextmanager
    def lease(self, name: str = 'maintain', *, keep: bool = False) -> Iterator[bool]:
        """Try to hold a named lease in index.db; yields whether this process holds it."""
        me = ':'.join(map(str, self.owner))
        now = self.clock()
        expires = format_time(now + timedelta(seconds=5 * self._interval))
        with immediate(self.site.index) as idx:
            row = idx.execute('SELECT owner, expires FROM "_lease" WHERE name = ?', (name,))
            row = row.fetchone()
            held = row is None or row[0] == me or parse_time(row[1]) <= now
            if held:
                idx.execute(
                    'INSERT OR REPLACE INTO "_lease" (name, owner, expires) VALUES (?, ?, ?)',
                    (name, me, expires),
                )
        try:
            yield held
        finally:
            if held and not keep:
                with immediate(self.site.index) as idx:
                    idx.execute('DELETE FROM "_lease" WHERE name = ? AND owner = ?', (name, me))

    def maintain(self, *, keep_lease: bool = False) -> dict[str, Any] | None:
        """One maintenance pass over every hyper table, under the lease (None: not ours)."""
        with self.lease('maintain', keep=keep_lease) as held:
            if not held:
                return None
            report: dict[str, Any] = {}
            names = self.site.index.execute('SELECT name FROM "_hyper" ORDER BY name')
            self._hyper_names = {row[0] for row in names}
            for name in sorted(self._hyper_names):
                table = self.table(name)
                report[name] = {
                    'rotated': table.rotate_due(),
                    'sealed': table.seal_due(),
                    'archived': table.archive_due(),
                }
            report['gc'] = self.site.gc()
            return report

    def start_maintenance(self, interval: str | float | None = None) -> None:
        """Run maintain() in a background thread, on its own connections, until close()."""
        if self._thread is not None:
            return
        seconds = _seconds(interval) if interval is not None else self._interval

        def loop() -> None:
            with Store(self.path, clock=self.clock, maintain=False, interval=seconds) as own:
                while not self._stop.wait(seconds):  # type: ignore[arg-type]
                    try:  # the first pass waits one interval: short scripts rarely maintain
                        own.maintain(keep_lease=True)
                    except HyperError as error:  # a race with a writer: next pass
                        warnings.warn(f'maintenance pass failed: {error}', stacklevel=1)
                with own.lease('maintain'):  # give the lease back on the way out
                    pass

        self._stop.clear()
        self._thread = threading.Thread(target=loop, name='hypersqlite-maintain', daemon=True)
        self._thread.start()
        atexit.register(self.stop_maintenance)

    def stop_maintenance(self) -> None:
        if self._thread is not None:
            self._stop.set()
            self._thread.join()
            self._thread = None

    def _live_claims(self, table: str, chunks: list[uuid.UUID]) -> list[str]:
        """Claims on these chunks (or on the whole table) whose owner may still be running."""
        wanted = {chunk.bytes for chunk in chunks}
        rows = self.site.index.execute(
            'SELECT chunk, host, pid, token, started FROM "_claim" WHERE tbl = ?', (table,)
        ).fetchall()
        live = []
        for chunk, host, pid, _token, started in rows:
            if chunk is not None and chunk not in wanted:
                continue
            if host != self.owner[0]:  # another machine: cannot look; trust it for an hour
                alive = self.clock() - parse_time(started) < timedelta(hours=1)
            else:  # this machine: is the process still there? (a reused pid only says yes)
                try:
                    os.kill(pid, 0)
                    alive = True
                except ProcessLookupError:
                    alive = False
                except PermissionError:
                    alive = True
            if alive:
                live.append(f'{host}:{pid}')
        return live

    def duckdb(
        self, *sources: Plan | Table, live: bool = True, tables: Iterable[str] = ()
    ) -> DuckSession:
        """One DuckDB session over several plans or tables (a view each), ordinary tables copied."""
        plans = [source.plan() if isinstance(source, Table) else source for source in sources]
        hyper = [(p.table.name, p.predicate, p.engine.chunks) for p in plans if p.engine]
        ordinary = [p.table.name for p in plans if p.engine is None]
        return DuckSession(self.site, hyper, live=live, tables=[*ordinary, *tables])

    def gc(self) -> list[Path]:
        """Delete files queued for deletion whose grace period has passed."""
        return self.site.gc()

    def check(self, *, repair: bool = False) -> dict[str, CheckReport]:
        return {name: self.table(name).check(repair=repair) for name in sorted(self._hyper_names)}

    def info(self) -> list[dict[str, Any]]:
        return [self.table(name).info() for name in self.tables()]


def describe(info: list[dict[str, Any]]) -> str:
    """Store.info() as text."""
    lines = []
    for item in info:
        if not item['hyper']:
            lines.append(f'{item["table"]}: ordinary, {item["rows"]} rows')
            continue
        chunks = ', '.join(f'{count} {state}' for state, count in sorted(item['chunks'].items()))
        age = item['archive_age']
        lines.append(
            f'{item["table"]}: hyper, rotation {item["rotation"]}, archive after '
            f'{"never" if age is None else timedelta(seconds=age)}, stats on {item["stats"]} '
            f'columns; chunks: {chunks}; {item["rows_recorded"]} rows recorded in closed '
            f'chunks; {item["dirty_chunks"]} dirty'
        )
    return '\n'.join(lines)
