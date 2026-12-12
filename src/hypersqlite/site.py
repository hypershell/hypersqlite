# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""The engine facade: a site directory, its index, its hyper tables and their chunks."""

from __future__ import annotations

import json
import os
import re
import shutil
import sqlite3
import threading
import uuid
from collections.abc import Callable, Iterable, Iterator
from contextlib import AbstractContextManager, closing, contextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import TracebackType
from typing import Any, Self

import duckdb
from cmdkit.logging import Rotation
from cmdkit.types import TimeDelta

from hypersqlite.catalog import (
    SCHEMA_VERSION,
    HyperInfo,
    bound_columns,
    connect,
    declared_types,
    immediate,
    load_hyper,
    open_index,
    quote,
    tracking_ddl,
)
from hypersqlite.chunk import (
    Bounds,
    ChunkCache,
    chunk_path,
    chunk_uri,
    compute_bounds,
    live_size,
    meta_state,
    open_chunk,
    read_bounds,
    rebound,
    seal,
)
from hypersqlite.errors import ArchivedChunkError, ChunkBusyError, HyperError
from hypersqlite.ids import (
    as_blob,
    as_uuid,
    format_time,
    id_floor,
    id_time,
    new_id,
    parse_time,
    register_functions,
)
from hypersqlite.parquet import (
    duckdb_connect,
    load_parquet,
    parquet_bounds,
    parquet_metadata,
    write_parquet,
)
from hypersqlite.predicate import Col, Pred, prune_sql, row_sql

__all__ = ['Site', 'Writer', 'ChunkRef', 'Plan', 'CheckReport', 'DropReport']

INDEX = 'index.db'
RETRIES = 10
CACHE_SIZE = 32

type Clock = Callable[[], datetime]
type Duration = str | float | timedelta


def _utc_now() -> datetime:
    return datetime.now(UTC)


def _seconds(value: Duration) -> float:
    """Seconds in a length of time given as text ('60s'), a number, or a timedelta."""
    return TimeDelta(value).total_seconds()


def _naive(when: datetime) -> datetime:
    """Aware to naive UTC, for cmdkit.types.Cron."""
    return when.astimezone(UTC).replace(tzinfo=None)


def _bounds_update(info: HyperInfo, bounds: Bounds) -> tuple[str, list[Any]]:
    """SET clause and parameters copying bounds into a tracking row."""
    sets, params = [], []
    for column in info.stats:
        if column in bounds:
            for name, value in zip(bound_columns(column), bounds[column], strict=True):
                sets.append(f'{quote(name)} = ?')
                params.append(value)
    return ', '.join(sets), params


def _swap_active(
    index: sqlite3.Connection, table: str, old: bytes, new: uuid.UUID, stamp: str
) -> None:
    """Inside an index transaction: the active chunk becomes closing, a new one active."""
    name = quote(table)
    index.execute(
        f"UPDATE {name} SET state = 'closing', closing = ? WHERE id = ? AND state = 'active'",
        (stamp, old),
    )
    added = index.execute(
        f'INSERT OR IGNORE INTO {name} (id, state, format, created) '
        "VALUES (?, 'active', 'sqlite', ?)",
        (new.bytes, stamp),
    )
    if added.rowcount != 1:
        raise HyperError(f'chunk {new} already exists in {table!r}')


def _unlink_database(path: Path) -> None:
    """Remove a private SQLite file and its journal, if present."""
    for suffix in ('', '-journal', '-wal', '-shm'):
        Path(f'{path}{suffix}').unlink(missing_ok=True)


def _belongs(meta: dict[str, Any], table: str, chunk_id: uuid.UUID, default: bool = False) -> bool:
    """Whether a chunk file's own metadata names this table and chunk (absent: `default`)."""
    if 'table' not in meta or 'chunk' not in meta:
        return default
    return meta['table'] == table and meta['chunk'] == str(chunk_id)


@dataclass
class _Found:
    """A chunk file rebuild_index will register."""

    id: uuid.UUID
    state: str
    format: str
    bounds: Bounds
    rows: int
    size: int | None
    stale_db: bool  # an archived chunk whose old .db is still there


@dataclass
class ChunkRef:
    """One chunk of a hyper table, as a plan returns it."""

    site: Site
    table: str
    id: uuid.UUID
    state: str
    format: str
    dirty: int

    @property
    def path(self) -> Path:
        return chunk_path(self.site.path, self.table, self.id, self.format)

    def read(self, where: Pred | None = None) -> sqlite3.Connection:
        """A read-only SQLite connection holding this chunk's rows; the caller closes it.

        The table has its usual name, index.db is attached read-only as idx, and ts() is
        registered, so the same SQLite-dialect query runs on any chunk. A live chunk is opened
        read-only in place (`where` is not needed there). An archived chunk is loaded into a
        private in-memory database: DuckDB reads the Parquet file and pushes down what it can
        of `where`, so pass the predicate (plan.predicate) to load only rows that may match;
        without one the whole chunk loads. Run the full predicate on the result either way:
        the pushdown may keep extra rows.
        """
        if self.format == 'sqlite':
            self.site._ensure_file(self.table, self.id)
            conn = sqlite3.connect(
                chunk_uri(self.path, 'ro'),
                uri=True,
                timeout=self.site.busy_timeout,
                isolation_level=None,
            )
        else:
            conn = sqlite3.connect(':memory:', uri=True, isolation_level=None)
            try:
                info = self.site.info(self.table)
                conn.execute(info.ddl[0])
                self.site._load_archived(info, self.id, conn, where)
                conn.execute('PRAGMA query_only = ON')
            except BaseException:
                conn.close()
                raise
        register_functions(conn)
        conn.execute('ATTACH DATABASE ? AS idx', (chunk_uri(self.site.path / INDEX, 'ro'),))
        return conn


@dataclass
class Plan:
    """The chunks a predicate may match, chosen in SQL against index.db."""

    site: Site
    table: str
    key: str
    predicate: Pred | None
    prune: bool
    sql: str
    params: list[Any]
    chunks: list[ChunkRef]
    considered: int

    @property
    def pruned(self) -> int:
        return self.considered - len(self.chunks)

    def where(self, dialect: str = 'sqlite') -> tuple[str, list[Any]]:
        """The predicate for the rows of each chunk, to AND the application's own onto."""
        return row_sql(self.predicate, dialect, key=self.key)

    def explain(self) -> str:
        """The predicate, the pruning SQL, and every chunk with its state and verdict."""
        rows = self.site.index.execute(
            f'SELECT id, state, format, dirty, ({self.sql}) FROM {quote(self.table)} ORDER BY id',
            self.params,
        ).fetchall()
        lines = [
            f'table: {self.table}',
            f'predicate: {self.predicate if self.predicate is not None else "(none)"}',
            f'prune: {"on" if self.prune else "off (test mode)"}',
            f'sql: {self.sql}',
            f'params: {self.params!r}',
            f'chunks: {len(rows)} considered, {sum(1 for row in rows if row[4])} kept',
        ]
        for chunk_id, state, fmt, dirty, keep in rows:
            verdict = 'kept' if keep else 'pruned'
            lines.append(f'  {as_uuid(chunk_id)} {state:<8} {fmt:<7} dirty={dirty} {verdict}')
        return '\n'.join(lines)


@dataclass
class DropReport:
    """What drop_before() did."""

    table: str
    dropped: list[uuid.UUID] = field(default_factory=list)  # unregistered whole
    trimmed: dict[uuid.UUID, int] = field(default_factory=dict)  # rows deleted, by chunk
    skipped: list[uuid.UUID] = field(default_factory=list)  # archived, claimed by a rewrite


@dataclass
class CheckReport:
    """What check() found."""

    table: str
    bad_bounds: list[tuple[uuid.UUID, str, str]] = field(default_factory=list)
    orphans: list[Path] = field(default_factory=list)
    dirty: list[uuid.UUID] = field(default_factory=list)
    missing: list[uuid.UUID] = field(default_factory=list)
    repaired: list[uuid.UUID] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return not (self.bad_bounds or self.orphans or self.dirty or self.missing)


class Writer:
    """Inserts into one hyper table's active chunk, rotating it by the table's policy.

    The chunk connection is borrowed from the site's per-thread cache on each use.
    """

    def __init__(self, site: Site, table: str) -> None:
        self.site = site
        self.table = table
        self.index = connect(site.path / INDEX, busy_timeout=site.busy_timeout)
        self.info: HyperInfo | None = None
        self.active: uuid.UUID | None = None
        self.created: datetime | None = None
        self.deadline: datetime | None = None
        self._version: int | None = None

    def close(self) -> None:
        self.index.close()

    def _data_version(self) -> int:
        return self.index.execute('PRAGMA data_version').fetchone()[0]

    def _active_row(self) -> tuple[bytes, str]:
        row = self.index.execute(
            f"SELECT id, created FROM {quote(self.table)} WHERE state = 'active'"
        ).fetchone()
        if row is None:
            raise HyperError(f'hyper table {self.table!r} has no active chunk')
        return row

    def _chunk(self) -> AbstractContextManager[sqlite3.Connection]:
        """Borrow the active chunk's connection."""
        assert self.info is not None and self.active is not None
        return self.site._chunk(self.info, self.active)

    def _adopt(self, info: HyperInfo, row: tuple[bytes, str]) -> None:
        """Make a chunk the cached active one, and work out its deadline."""
        self.info = info
        self.active = as_uuid(row[0])
        with self._chunk():  # creates the chunk file and schema if needed
            pass
        self.created = parse_time(row[1])
        schedule = info.rotation.schedule
        if schedule is None:
            self.deadline = None
        else:  # the first scheduled time after the chunk began (its boundary, or creation)
            self.deadline = schedule.after(_naive(self.created)).replace(tzinfo=UTC)

    def _refresh(self, force: bool = False) -> None:
        """Re-read the catalog only if index.db changed since we last looked."""
        version = self._data_version()
        if not force and version == self._version and self.active is not None:
            return
        self._version = version
        self._adopt(load_hyper(self.index, self.table), self._active_row())

    def _due(self, now: datetime) -> bool:
        assert self.info is not None
        size = self.info.rotation.size
        if size is not None:
            with self._chunk() as conn:
                return live_size(conn) >= size
        assert self.deadline is not None
        return now >= self.deadline

    def _boundary(self, now: datetime) -> datetime:
        """The latest scheduled time at or before now, walking forward from the deadline."""
        assert self.info is not None and self.deadline is not None
        schedule = self.info.rotation.schedule
        assert schedule is not None
        boundary = _naive(self.deadline)
        while (following := schedule.after(boundary)) <= _naive(now):
            boundary = following
        return boundary.replace(tzinfo=UTC)

    def _rotate(self) -> None:
        """Close the active chunk and register a new one, if still due and still ours."""
        now = self.site.clock()
        with immediate(self.index):
            seen = self.active
            info = load_hyper(self.index, self.table)
            row = self._active_row()
            version = self._data_version()
            self._adopt(info, row)
            if as_uuid(row[0]) != seen or not self._due(now):  # adopted another's, or not due
                self._version = version
                return
            if info.rotation.schedule is not None:
                new = id_floor(self._boundary(now))
            else:
                new = new_id(now)
            stamp = format_time(now)
            _swap_active(self.index, self.table, row[0], new, stamp)
        self._version = version
        self._adopt(info, (new.bytes, stamp))

    @contextmanager
    def insert(self) -> Iterator[sqlite3.Connection]:
        """The active chunk's connection inside BEGIN IMMEDIATE; commits on exit."""
        for _ in range(RETRIES):
            self._refresh()
            if self._due(self.site.clock()):
                self._rotate()
            with self._chunk() as conn:
                conn.execute('BEGIN IMMEDIATE')
                if meta_state(conn) == 'sealed':  # sealed under us since we last looked
                    conn.execute('ROLLBACK')
                    self._version = None
                    continue
                try:
                    yield conn
                except BaseException:
                    conn.execute('ROLLBACK')
                    raise
                conn.execute('COMMIT')
                return
        raise HyperError(f'could not find a writable active chunk for {self.table!r}')


class Site:
    """A database directory: index.db plus one folder of chunk files per hyper table."""

    def __init__(
        self,
        path: Path,
        index: sqlite3.Connection,
        *,
        busy_timeout: float,
        extension_directory: Path | None,
        clock: Clock,
        cache_size: int = CACHE_SIZE,
    ) -> None:
        self.path = path
        self.index = index
        self.busy_timeout = busy_timeout
        self.extension_directory = extension_directory
        self.clock = clock
        self._writers: list[Writer] = []
        self._chunks = ChunkCache(cache_size, busy_timeout=busy_timeout)
        self._duck: duckdb.DuckDBPyConnection | None = None
        self._duck_lock = threading.Lock()
        # Guards the shared index connection on the read path, so threads reading chunks at
        # once (a parallel map over a plan) don't interleave statements on it.
        self._index_lock = threading.RLock()
        self._duck_temp = path / f'.duckdb-{os.getpid()}-{uuid.uuid4().hex[:8]}'

    @classmethod
    def open(
        cls,
        path: str | os.PathLike[str],
        *,
        create: bool = True,
        busy_timeout: float = 30.0,
        extension_directory: str | os.PathLike[str] | None = None,
        clock: Clock | None = None,
        cache_size: int = CACHE_SIZE,
    ) -> Self:
        """Open a site directory, creating it if allowed.

        `cache_size` bounds the open chunk write connections kept per thread.
        `extension_directory` is passed to DuckDB; no extension is loaded today.
        """
        site = Path(path)
        if create:
            site.mkdir(parents=True, exist_ok=True)
        elif not (site / INDEX).exists():
            raise FileNotFoundError(f'no site at {site}')
        index = open_index(site / INDEX, busy_timeout=busy_timeout)
        return cls(
            site,
            index,
            busy_timeout=busy_timeout,
            extension_directory=None if extension_directory is None else Path(extension_directory),
            clock=clock or _utc_now,
            cache_size=cache_size,
        )

    def close(self) -> None:
        for writer in self._writers:
            writer.close()
        self._writers.clear()
        self._chunks.close()
        with self._duck_lock:
            if self._duck is not None:
                self._duck.close()
                self._duck = None
        shutil.rmtree(self._duck_temp, ignore_errors=True)
        self.index.close()

    def __enter__(self) -> Self:
        return self

    def __exit__(
        self,
        kind: type[BaseException] | None,
        value: BaseException | None,
        trace: TracebackType | None,
    ) -> None:
        self.close()

    # ---------------------------------------------------------------- helpers

    def info(self, table: str) -> HyperInfo:
        """A hyper table's registration."""
        with self._index_lock:
            return load_hyper(self.index, table)

    def _duckdb(self) -> duckdb.DuckDBPyConnection:
        """A DuckDB cursor: the one way this library reaches DuckDB.

        All cursors share one in-memory connection, made offline (no extension installs or
        autoloads), with a private spill directory. DuckDB only ever opens Parquet files and
        its own temporary files, never a SQLite file (E2). The caller closes the cursor.
        """
        with self._duck_lock:
            if self._duck is None:
                self._duck = duckdb_connect(self.extension_directory, self._duck_temp)
            return self._duck.cursor()

    def _chunk(
        self, info: HyperInfo, chunk_id: uuid.UUID
    ) -> AbstractContextManager[sqlite3.Connection]:
        """Borrow this thread's cached write connection to a live chunk."""
        return self._chunks.use(chunk_path(self.path, info.name, chunk_id), info, chunk_id)

    def _open_chunk(self, info: HyperInfo, chunk_id: uuid.UUID) -> sqlite3.Connection:
        return open_chunk(
            chunk_path(self.path, info.name, chunk_id),
            info,
            chunk_id,
            busy_timeout=self.busy_timeout,
        )

    def _ensure_file(self, table: str, chunk_id: uuid.UUID) -> None:
        """Create an empty chunk's file (a catalog row with no file yet is an empty chunk)."""
        if not chunk_path(self.path, table, chunk_id).exists():
            with self._index_lock:
                _state, fmt, _dirty = self._chunk_row(table, chunk_id)
                if fmt != 'sqlite':  # archived, and the old file collected: plan again
                    raise HyperError(f'chunk {chunk_id} has been archived; plan again')
                self._open_chunk(self.info(table), chunk_id).close()

    def _chunk_row(self, table: str, chunk_id: uuid.UUID) -> tuple[str, str, int]:
        with self._index_lock:
            row = self.index.execute(
                f'SELECT state, format, dirty FROM {quote(table)} WHERE id = ?', (chunk_id.bytes,)
            ).fetchone()
        if row is None:
            raise KeyError(f'no chunk {chunk_id} in {table!r}')
        return row

    def _load_archived(
        self, info: HyperInfo, chunk_id: uuid.UUID, out: sqlite3.Connection, where: Pred | None
    ) -> int:
        """Load an archived chunk's rows (those `where` may match) into a stdlib table."""
        with closing(self._duckdb()) as duck:
            return load_parquet(
                duck, chunk_path(self.path, info.name, chunk_id, 'parquet'), info, out, where
            )

    def _defer(self, relative: str, now: datetime, grace: float) -> None:
        """Inside an index transaction: queue a file for deletion once grace has passed."""
        self.index.execute(
            'INSERT OR REPLACE INTO "_deferred" (path, after) VALUES (?, ?)',
            (relative, format_time(now + timedelta(seconds=grace))),
        )

    # ---------------------------------------------------------------- make_hyper

    def make_hyper(
        self,
        table: str,
        *,
        rotation: Rotation | str | int,
        stats: Iterable[str] = (),
        key: str = 'id',
        grace: Duration = '60s',
        archive_after: Duration | None = None,
    ) -> HyperInfo:
        """Turn an ordinary STRICT table in index.db into a hyper table."""
        if not re.fullmatch(r'[A-Za-z][A-Za-z0-9_]*', table):
            raise ValueError(f'hyper table names are letters, digits and _: {table!r}')
        rotation = rotation if isinstance(rotation, Rotation) else Rotation(rotation)
        idx = self.index
        name = quote(table)
        found = idx.execute(
            "SELECT strict FROM pragma_table_list WHERE schema = 'main' "
            "AND type = 'table' AND name = ?",
            (table,),
        ).fetchone()
        if found is None:
            raise ValueError(f'no table {table!r} in index.db')
        if idx.execute('SELECT 1 FROM "_hyper" WHERE name = ?', (table,)).fetchone():
            raise ValueError(f'{table!r} is already a hyper table')
        if not found[0]:
            raise ValueError(f'{table!r} is not declared STRICT')
        columns = {row[1]: row for row in idx.execute(f'PRAGMA table_info({name})')}
        keys = [row for row in columns.values() if row[5] > 0]
        if len(keys) != 1 or keys[0][2].upper() != 'BLOB':
            raise ValueError(f'{table!r} needs a single-column BLOB primary key')
        if keys[0][1] != key:
            raise ValueError(f'the primary key of {table!r} is {keys[0][1]!r}, not {key!r}')
        chosen = [key] + [column for column in dict.fromkeys(stats) if column != key]
        if unknown := [column for column in chosen if column not in columns]:
            raise ValueError(f'no such columns in {table!r}: {unknown}')
        create = idx.execute(
            "SELECT sql FROM sqlite_schema WHERE type = 'table' AND name = ?", (table,)
        ).fetchone()[0]
        types = declared_types(create, tuple(chosen))
        if 'COLLATE' in create.upper() and any(types[column] == 'TEXT' for column in chosen):
            raise ValueError('stats on TEXT columns with a collation are not supported yet')
        if idx.execute(
            "SELECT 1 FROM sqlite_schema WHERE type = 'trigger' AND tbl_name = ?", (table,)
        ).fetchone():
            raise ValueError(f'{table!r} has triggers, which hyper tables do not support yet')
        indexes = [
            row[0]
            for row in idx.execute(
                "SELECT sql FROM sqlite_schema WHERE type = 'index' AND tbl_name = ? "
                'AND sql IS NOT NULL ORDER BY name',
                (table,),
            )
        ]
        now = self.clock()
        info = HyperInfo(
            name=table,
            key=key,
            rotation=rotation,
            stats=tuple(chosen),
            grace=_seconds(grace),
            archive_after=None if archive_after is None else _seconds(archive_after),
            schema_version=SCHEMA_VERSION,
            ddl=(create, *indexes),
            created=format_time(now),
            types=types,
        )
        chunk_id = new_id(now)
        folder = self.path / table
        folder.mkdir(exist_ok=True)
        final = chunk_path(self.path, table, chunk_id)
        temp = final.with_name(final.name + '.tmp')
        # Hold the index write lock from the copy to the swap, so no row lands in between.
        with immediate(idx):
            try:
                with closing(
                    open_chunk(temp, info, chunk_id, busy_timeout=self.busy_timeout)
                ) as conn:
                    conn.execute('ATTACH DATABASE ? AS src', (str(self.path / INDEX),))
                    # Plain BEGIN: IMMEDIATE would also lock src, which idx already holds.
                    conn.execute('BEGIN')
                    conn.execute(f'INSERT INTO main.{name} SELECT * FROM src.{name}')
                    conn.execute('COMMIT')
                    conn.execute('DETACH DATABASE src')
                os.replace(temp, final)
            except BaseException:
                temp.unlink(missing_ok=True)
                raise
            idx.execute(
                'INSERT INTO "_hyper" (name, key, rotation, stats, grace, archive_after, '
                'schema_version, ddl, created) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)',
                (
                    table,
                    key,
                    str(rotation),
                    json.dumps(list(chosen)),
                    info.grace,
                    info.archive_after,
                    SCHEMA_VERSION,
                    json.dumps(list(info.ddl)),
                    info.created,
                ),
            )
            idx.execute(f'DROP TABLE {name}')
            for statement in tracking_ddl(table, chosen, types):
                idx.execute(statement)
            idx.execute(
                f'INSERT INTO {name} (id, state, format, created) '
                "VALUES (?, 'active', 'sqlite', ?)",
                (chunk_id.bytes, info.created),
            )
        return info

    def set_rotation(self, table: str, rotation: Rotation | str | int) -> None:
        """Change a hyper table's policy; it governs only when the next rotation happens."""
        rotation = rotation if isinstance(rotation, Rotation) else Rotation(rotation)
        with immediate(self.index):
            self.index.execute(
                'UPDATE "_hyper" SET rotation = ? WHERE name = ?', (str(rotation), table)
            )

    # ---------------------------------------------------------------- writing

    def writer(self, table: str) -> Writer:
        """A writer for a hyper table (meant to be one per process and table)."""
        self.info(table)
        writer = Writer(self, table)
        self._writers.append(writer)
        return writer

    def rotate(self, table: str) -> uuid.UUID:
        """Rotate the active chunk now, whatever the policy; returns the new chunk's id.

        Same transaction as a policy rotation: the active chunk becomes closing (sealed once
        grace has passed) and a new one becomes active. A size-rotated table gets a fresh id.
        A schedule-rotated table names the new chunk id_floor(now): an off-schedule boundary,
        after which the schedule carries on from the next scheduled time.
        """
        now = self.clock()
        stamp = format_time(now)
        with immediate(self.index):
            info = load_hyper(self.index, table)
            row = self.index.execute(
                f"SELECT id FROM {quote(table)} WHERE state = 'active'"
            ).fetchone()
            if row is None:
                raise HyperError(f'hyper table {table!r} has no active chunk')
            new = id_floor(now) if info.rotation.schedule is not None else new_id(now)
            _swap_active(self.index, table, row[0], new, stamp)
        return new

    @contextmanager
    def update(self, table: str, row_id: uuid.UUID | bytes | str) -> Iterator[sqlite3.Connection]:
        """A write connection on the chunk holding a row, inside a transaction."""
        info = self.info(table)
        key = as_blob(row_id)
        sql, params = prune_sql(Col(info.key) == key, info.stats)
        candidates = self.index.execute(
            f'SELECT id, format FROM {quote(table)} WHERE {sql} ORDER BY id DESC', params
        ).fetchall()
        archived = []
        for chunk_bytes, fmt in candidates:
            chunk_id = as_uuid(chunk_bytes)
            if fmt == 'parquet':
                archived.append(chunk_id)
                continue
            if not chunk_path(self.path, table, chunk_id).exists():
                continue
            with self._chunk(info, chunk_id) as conn:
                hit = conn.execute(
                    f'SELECT 1 FROM {quote(table)} WHERE {quote(info.key)} = ?', (key,)
                ).fetchone()
            if hit:
                break
        else:
            if archived:
                raise ArchivedChunkError(
                    f'row {as_uuid(key)} can only be in archived chunks '
                    f'{[str(chunk) for chunk in archived]}'
                )
            raise KeyError(f'no row {as_uuid(key)} in {table!r}')
        with self.write_chunk(table, chunk_id) as conn:
            yield conn

    @contextmanager
    def write_chunk(
        self, table: str, chunk_id: uuid.UUID | bytes | str
    ) -> Iterator[sqlite3.Connection]:
        """A write connection on one chunk inside a transaction, under one dirty cycle."""
        info = self.info(table)
        chunk_id = as_uuid(chunk_id)
        for _ in range(RETRIES):
            state, fmt, _dirty = self._chunk_row(table, chunk_id)
            if fmt == 'parquet':
                raise ArchivedChunkError(f'chunk {chunk_id} is archived (read-only)')
            if state != 'active':
                break
            with self._chunk(info, chunk_id) as conn:
                conn.execute('BEGIN IMMEDIATE')
                if meta_state(conn) == 'sealed':  # sealed since we read the catalog: again
                    conn.execute('ROLLBACK')
                    continue
                try:  # the active chunk: no bounds to keep yet
                    yield conn
                except BaseException:
                    conn.execute('ROLLBACK')
                    raise
                conn.execute('COMMIT')
                return
        yield from self._dirty_cycle(info, chunk_id)

    def _dirty_cycle(self, info: HyperInfo, chunk_id: uuid.UUID) -> Iterator[sqlite3.Connection]:
        """Write to a closing or sealed chunk: dirty + 1, write, copy _bounds, dirty - 1."""
        name = quote(info.name)
        with immediate(self.index):
            marked = self.index.execute(
                f"UPDATE {name} SET dirty = dirty + 1 WHERE id = ? AND format = 'sqlite'",
                (chunk_id.bytes,),
            )
            if marked.rowcount != 1:
                raise ArchivedChunkError(f'chunk {chunk_id} is archived or no longer registered')
        released = False
        try:
            with self._chunk(info, chunk_id) as conn:
                try:
                    with immediate(conn):
                        yield conn
                finally:
                    with immediate(self.index):
                        # Read _bounds under the index lock, so the last writer copies the widest.
                        self._release(info, chunk_id, read_bounds(conn))
                    released = True
        finally:
            if not released:  # failed before the release: release without copying bounds
                with immediate(self.index):
                    self._release(info, chunk_id, None)

    def _release(self, info: HyperInfo, chunk_id: uuid.UUID, bounds: Bounds | None) -> None:
        """Inside an index transaction: copy bounds into the tracking row and dirty - 1."""
        sets, params = _bounds_update(info, bounds or {})
        sets = f'{sets}, dirty = dirty - 1' if sets else 'dirty = dirty - 1'
        self.index.execute(
            f'UPDATE {quote(info.name)} SET {sets} WHERE id = ?', [*params, chunk_id.bytes]
        )

    # ---------------------------------------------------------------- reading

    def plan(self, table: str, predicate: Pred | None = None, *, prune: bool = True) -> Plan:
        """The chunks that may hold rows matching a predicate, ordered by chunk id."""
        info = self.info(table)
        sql, params = prune_sql(predicate, info.stats) if prune else ('TRUE', [])
        name = quote(table)
        self.index.execute('BEGIN')
        try:
            rows = self.index.execute(
                f'SELECT id, state, format, dirty FROM {name} WHERE {sql} ORDER BY id', params
            ).fetchall()
            considered = self.index.execute(f'SELECT count(*) FROM {name}').fetchone()[0]
        finally:
            self.index.execute('COMMIT')
        chunks = [ChunkRef(self, table, as_uuid(row[0]), row[1], row[2], row[3]) for row in rows]
        return Plan(self, table, info.key, predicate, prune, sql, params, chunks, considered)

    # ---------------------------------------------------------------- maintenance

    def seal_due(self, table: str) -> list[uuid.UUID]:
        """Seal every closing chunk whose closing time plus grace has passed."""
        info = self.info(table)
        name = quote(table)
        now = self.clock()
        cutoff = format_time(now - timedelta(seconds=info.grace))
        due = [
            as_uuid(row[0])
            for row in self.index.execute(
                f"SELECT id FROM {name} WHERE state = 'closing' AND closing <= ? ORDER BY id",
                (cutoff,),
            )
        ]
        for chunk_id in due:
            with self._chunk(info, chunk_id) as conn:
                rows = seal(conn, info)  # bounds computed outside the index lock
                size = live_size(conn)
                with immediate(self.index):
                    sets, params = _bounds_update(info, read_bounds(conn) or {})
                    self.index.execute(
                        f"UPDATE {name} SET state = 'sealed', sealed = ?, rows = ?, bytes = ?, "
                        f"{sets} WHERE id = ? AND state = 'closing'",
                        [format_time(now), rows, size, *params, chunk_id.bytes],
                    )
        return due

    def archive(self, table: str, chunk_id: uuid.UUID | bytes | str) -> Path:
        """Convert a clean sealed chunk to Parquet, sorted by key; queue the .db for deletion.

        Rows stream from the chunk (read under its write lock, so writers wait for the flip)
        through Python into DuckDB, which writes the Parquet file (zstd, key as UUID).
        DuckDB never opens the chunk file.
        """
        info = self.info(table)
        chunk_id = as_uuid(chunk_id)
        state, fmt, dirty = self._chunk_row(table, chunk_id)
        if fmt == 'parquet':
            raise ArchivedChunkError(f'chunk {chunk_id} is already archived')
        if state != 'sealed' or dirty:
            raise HyperError(
                f'only a sealed chunk with dirty = 0 can be archived '
                f'(chunk {chunk_id} is {state}, dirty = {dirty})'
            )
        source = chunk_path(self.path, table, chunk_id)
        target = chunk_path(self.path, table, chunk_id, 'parquet')
        staged = target.with_name(f'{target.name}.{os.getpid()}-{uuid.uuid4().hex[:8]}.tmp')
        name = quote(table)
        with self._chunk(info, chunk_id) as conn:
            conn.execute('BEGIN IMMEDIATE')  # writers wait until the flip is committed
            try:
                # Check again under the chunk's lock: another archiver may have flipped it while
                # we waited, and its registered file must never be replaced or unlinked here.
                # Only a holder of this lock can flip the row, so past this check the target
                # file is ours until the flip commits.
                state, fmt, dirty = self._chunk_row(table, chunk_id)
                if fmt != 'sqlite' or state != 'sealed' or dirty:
                    raise HyperError(f'chunk {chunk_id} changed before archive (now {state})')
                with closing(self._duckdb()) as duck:
                    write_parquet(duck, conn, info, chunk_id, staged)
                os.replace(staged, target)
                now = self.clock()
                try:
                    with immediate(self.index):
                        flipped = self.index.execute(
                            f"UPDATE {name} SET format = 'parquet', state = 'archived', "
                            "archived = ? WHERE id = ? AND state = 'sealed' "
                            "AND format = 'sqlite' AND dirty = 0",
                            (format_time(now), chunk_id.bytes),
                        )
                        if flipped.rowcount != 1:
                            raise HyperError(f'chunk {chunk_id} changed during archive')
                        self._defer(f'{table}/{source.name}', now, info.grace)
                except BaseException:
                    target.unlink(missing_ok=True)
                    raise
            finally:
                conn.execute('ROLLBACK')
                staged.unlink(missing_ok=True)
        self._chunks.discard(source)
        return target

    def archive_due(self, table: str) -> list[uuid.UUID]:
        """Archive every clean sealed chunk sealed longer ago than archive_after."""
        info = self.info(table)
        if info.archive_after is None:
            return []
        cutoff = format_time(self.clock() - timedelta(seconds=info.archive_after))
        due = [
            as_uuid(row[0])
            for row in self.index.execute(
                f"SELECT id FROM {quote(table)} WHERE state = 'sealed' AND dirty = 0 "
                'AND sealed <= ? ORDER BY id',
                (cutoff,),
            )
        ]
        for chunk_id in due:
            self.archive(table, chunk_id)
        return due

    @contextmanager
    def rewrite(
        self, table: str, chunk_id: uuid.UUID | bytes | str
    ) -> Iterator[sqlite3.Connection]:
        """Thaw, edit, and freeze an archived chunk.

        Claims the chunk (dirty 0 to 1, refused with ChunkBusyError unless it is archived and
        unclaimed), loads its rows into a private SQLite file built from the recorded DDL, and
        yields a write connection to that file inside a transaction. On a clean exit the edit
        commits, fresh bounds are computed, a new Parquet file replaces the old one, and the
        bounds and dirty = 0 are recorded in one index transaction. On error the copy is
        discarded, the old file stays, and dirty goes back to 0. While claimed, every plan
        keeps the chunk.
        """
        info = self.info(table)
        chunk_id = as_uuid(chunk_id)
        name = quote(table)
        with immediate(self.index):
            claimed = self.index.execute(
                f"UPDATE {name} SET dirty = 1 WHERE id = ? AND state = 'archived' AND dirty = 0",
                (chunk_id.bytes,),
            )
            if claimed.rowcount != 1:
                raise ChunkBusyError(
                    f'chunk {chunk_id} of {table!r} is not an unclaimed archived chunk'
                )
        target = chunk_path(self.path, table, chunk_id, 'parquet')
        staged = target.with_name(target.name + '.tmp')
        copy = target.with_suffix('.rewrite')
        replaced = False
        conn: sqlite3.Connection | None = None
        try:
            _unlink_database(copy)
            conn = sqlite3.connect(str(copy), timeout=self.busy_timeout, isolation_level=None)
            conn.execute('PRAGMA synchronous = OFF')  # private, and thrown away on a crash
            for statement in info.ddl:
                conn.execute(statement)
            register_functions(conn)
            self._load_archived(info, chunk_id, conn, None)
            with immediate(conn):
                yield conn
            bounds, rows = compute_bounds(conn, info)
            with closing(self._duckdb()) as duck:
                write_parquet(duck, conn, info, chunk_id, staged)
            conn.close()
            conn = None
            os.replace(staged, target)
            replaced = True
            with immediate(self.index):
                sets, params = _bounds_update(info, bounds)
                self.index.execute(
                    f'UPDATE {name} SET {sets}, rows = ?, dirty = 0 WHERE id = ?',
                    [*params, rows, chunk_id.bytes],
                )
        except BaseException:
            if not replaced:  # the old file stands, and its recorded bounds with it
                with immediate(self.index):
                    self.index.execute(
                        f'UPDATE {name} SET dirty = 0 WHERE id = ?', (chunk_id.bytes,)
                    )
            # Replaced but not recorded: leave dirty = 1, so plans keep the chunk and
            # check(repair=True) recomputes its bounds.
            raise
        finally:
            if conn is not None:
                conn.close()
            staged.unlink(missing_ok=True)
            _unlink_database(copy)

    def drop_before(self, table: str, when: datetime) -> DropReport:
        """Remove every row whose key is older than id_floor(when).

        Sealed and archived chunks wholly before the cutoff (id_max below it, or empty and
        named before it) are unregistered in one index transaction, their files queued for
        deletion after grace. Every other chunk that may hold older rows (active, closing,
        dirty, or straddling the cutoff) has them deleted through the normal write paths:
        write_chunk for a live chunk, rewrite for an archived one. An archived chunk claimed
        by another rewrite is skipped and reported.
        """
        info = self.info(table)
        name = quote(table)
        cutoff = id_floor(when)
        high = quote(bound_columns(info.key)[1])
        report = DropReport(table)
        now = self.clock()
        with immediate(self.index):
            whole = self.index.execute(
                f"SELECT id, format FROM {name} WHERE state IN ('sealed', 'archived') "
                f'AND dirty = 0 AND ({high} < ? OR ({high} IS NULL AND id < ?)) ORDER BY id',
                (cutoff.bytes, cutoff.bytes),
            ).fetchall()
            for chunk_bytes, fmt in whole:
                chunk_id = as_uuid(chunk_bytes)
                self.index.execute(f'DELETE FROM {name} WHERE id = ?', (chunk_bytes,))
                self._defer(
                    f'{table}/{chunk_path(self.path, table, chunk_id, fmt).name}', now, info.grace
                )
                report.dropped.append(chunk_id)
        for chunk_id in report.dropped:
            self._chunks.discard(chunk_path(self.path, table, chunk_id))
        sql, params = prune_sql(Col(info.key) < cutoff, info.stats)
        straddlers = self.index.execute(
            f'SELECT id, format FROM {name} WHERE {sql} ORDER BY id', params
        ).fetchall()
        delete = f'DELETE FROM {name} WHERE {quote(info.key)} < ?'
        for chunk_bytes, fmt in straddlers:
            chunk_id = as_uuid(chunk_bytes)
            if fmt == 'sqlite':
                try:
                    with self.write_chunk(table, chunk_id) as conn:
                        count = conn.execute(delete, (cutoff.bytes,)).rowcount
                except ArchivedChunkError:  # archived since we looked
                    fmt = 'parquet'
                except KeyError:  # dropped since we looked
                    continue
            if fmt == 'parquet':
                try:
                    with self.rewrite(table, chunk_id) as conn:
                        count = conn.execute(delete, (cutoff.bytes,)).rowcount
                except ChunkBusyError:
                    report.skipped.append(chunk_id)
                    continue
            if count:
                report.trimmed[chunk_id] = count
        return report

    def rebuild_index(self, table: str) -> list[uuid.UUID]:
        """Register chunk files the tracking table has lost; returns the chunks added.

        Walks {site}/{table}/. A .db chunk is read through its _meta (its state, and that it
        belongs to this table) and, if sealed, its _bounds; a .pq chunk through its metadata,
        with fresh bounds from the file. Rows already in the tracking table are left alone
        (it is created if missing). The newest unsealed .db becomes active if no chunk is,
        the others closing as of now, so they seal after grace. If no chunk is active at the
        end, a new one is registered. Times the files do not record (closing, sealed,
        archived) are set to now; created comes from the chunk id. The _hyper row must exist.
        """
        info = self.info(table)
        name = quote(table)
        folder = self.path / table
        deferred = {row[0] for row in self.index.execute('SELECT path FROM "_deferred"')}
        files: dict[uuid.UUID, dict[str, Path]] = {}
        for path in sorted(folder.iterdir()) if folder.exists() else []:
            if path.suffix not in ('.db', '.pq') or f'{table}/{path.name}' in deferred:
                continue  # queued for deletion (archived or dropped): not a chunk any more
            try:
                chunk_id = uuid.UUID(path.stem)
            except ValueError:
                continue
            files.setdefault(chunk_id, {})[path.suffix] = path
        exists = self.index.execute(
            "SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = ?", (table,)
        ).fetchone()
        known = (
            {as_uuid(row[0]) for row in self.index.execute(f'SELECT id FROM {name}')}
            if exists
            else set()
        )
        found: list[_Found] = []
        for chunk_id, paths in sorted(files.items()):
            if chunk_id in known:
                continue
            if '.pq' in paths:
                with closing(self._duckdb()) as duck:
                    meta = parquet_metadata(duck, paths['.pq'])
                    if not _belongs(meta, table, chunk_id, default=True):
                        continue
                    bounds, rows = parquet_bounds(duck, paths['.pq'], info)
                found.append(
                    _Found(chunk_id, 'archived', 'parquet', bounds, rows, None, '.db' in paths)
                )
            else:
                with closing(
                    sqlite3.connect(
                        chunk_uri(paths['.db'], 'ro'), uri=True, timeout=self.busy_timeout
                    )
                ) as conn:
                    meta = dict(conn.execute('SELECT key, value FROM _meta').fetchall())
                    if not _belongs(meta, table, chunk_id):
                        continue
                    state = 'sealed' if meta.get('state') == 'sealed' else 'closing'
                    bounds = (read_bounds(conn) or {}) if state == 'sealed' else {}
                    rows = conn.execute(f'SELECT count(*) FROM {name}').fetchone()[0]
                    size = live_size(conn)
                found.append(_Found(chunk_id, state, 'sqlite', bounds, rows, size, False))
        added: list[uuid.UUID] = []
        now = self.clock()
        stamp = format_time(now)
        with immediate(self.index):
            if not exists:
                for statement in tracking_ddl(table, info.stats, info.types):
                    self.index.execute(statement)
            has_active = self.index.execute(
                f"SELECT 1 FROM {name} WHERE state = 'active'"
            ).fetchone()
            unsealed = [item for item in found if item.state == 'closing']
            if unsealed and not has_active:
                unsealed[-1].state = 'active'
                has_active = True
            for item in found:
                columns = [
                    'id',
                    'state',
                    'format',
                    'rows',
                    'bytes',
                    'created',
                    'closing',
                    'sealed',
                    'archived',
                ]
                values = [
                    item.id.bytes,
                    item.state,
                    item.format,
                    item.rows if item.state in ('sealed', 'archived') else None,
                    item.size if item.state == 'sealed' else None,
                    format_time(id_time(item.id)),
                    stamp if item.state == 'closing' else None,
                    stamp if item.state in ('sealed', 'archived') else None,
                    stamp if item.state == 'archived' else None,
                ]
                for column, value in zip(
                    info.stats, [item.bounds.get(c) for c in info.stats], strict=True
                ):
                    if value is not None:
                        columns += list(bound_columns(column))
                        values += list(value)
                marks = ', '.join('?' * len(values))
                inserted = self.index.execute(
                    f'INSERT OR IGNORE INTO {name} ({", ".join(quote(c) for c in columns)}) '
                    f'VALUES ({marks})',
                    values,
                )
                if inserted.rowcount != 1:  # registered meanwhile
                    continue
                if item.stale_db:
                    self._defer(f'{table}/{item.id}.db', now, info.grace)
                added.append(item.id)
            if not has_active:
                new = id_floor(now) if info.rotation.schedule is not None else new_id(now)
                inserted = self.index.execute(
                    f'INSERT OR IGNORE INTO {name} (id, state, format, created) '
                    "VALUES (?, 'active', 'sqlite', ?)",
                    (new.bytes, stamp),
                )
                if inserted.rowcount != 1:
                    raise HyperError(f'chunk {new} already exists in {table!r}')
                added.append(new)
        return sorted(added)

    def gc(self, table: str | None = None) -> list[Path]:
        """Delete deferred files whose time has passed."""
        now = format_time(self.clock())
        query = 'SELECT path FROM "_deferred" WHERE after <= ?'
        params: list[Any] = [now]
        if table is not None:
            prefix = f'{table}/'
            query += ' AND substr(path, 1, ?) = ?'
            params += [len(prefix), prefix]
        removed = []
        for (relative,) in self.index.execute(query, params).fetchall():
            path = self.path / relative
            self._chunks.discard(path)
            for suffix in ('', '-wal', '-shm'):
                Path(f'{path}{suffix}').unlink(missing_ok=True)
            with immediate(self.index):
                self.index.execute('DELETE FROM "_deferred" WHERE path = ?', (relative,))
            removed.append(path)
        return removed

    def check(self, table: str, *, repair: bool = False) -> CheckReport:
        """Verify sealed bounds, and report orphan files and chunks left dirty."""
        info = self.info(table)
        name = quote(table)
        report = CheckReport(table)
        labels = [label for column in info.stats for label in bound_columns(column)]
        select = ', '.join(quote(label) for label in labels)
        rows = self.index.execute(
            f'SELECT id, state, format, dirty, {select} FROM {name} ORDER BY id'
        ).fetchall()
        known = {(as_uuid(row[0]), row[2]) for row in rows}
        deferred = {row[0] for row in self.index.execute('SELECT path FROM "_deferred"')}
        folder = self.path / table
        for path in sorted(folder.iterdir()) if folder.exists() else []:
            if path.name.endswith(('-wal', '-shm')):
                continue
            fmt = {'.db': 'sqlite', '.pq': 'parquet'}.get(path.suffix)
            try:
                chunk_id = uuid.UUID(path.stem)
            except ValueError:
                chunk_id = None
            if (chunk_id, fmt) in known or f'{table}/{path.name}' in deferred:
                continue
            report.orphans.append(path)
        for chunk_bytes, state, _fmt, dirty, *stored in rows:
            chunk_id = as_uuid(chunk_bytes)
            broken = False
            if dirty:
                report.dirty.append(chunk_id)
            if state == 'archived' and dirty and repair:
                # A rewrite that died after replacing the file: bounds from the file itself.
                # Only safe when no rewrite of this chunk is running.
                with closing(self._duckdb()) as duck:
                    bounds, count = parquet_bounds(
                        duck, chunk_path(self.path, table, chunk_id, 'parquet'), info
                    )
                with immediate(self.index):
                    sets, params = _bounds_update(info, bounds)
                    self.index.execute(
                        f'UPDATE {name} SET {sets}, rows = ?, dirty = 0 WHERE id = ?',
                        [*params, count, chunk_bytes],
                    )
                report.repaired.append(chunk_id)
            if state != 'sealed':
                continue
            path = chunk_path(self.path, table, chunk_id)
            if not path.exists():
                report.missing.append(chunk_id)
                continue
            with closing(
                sqlite3.connect(chunk_uri(path, 'ro'), uri=True, timeout=self.busy_timeout)
            ) as conn:
                actual, _ = compute_bounds(conn, info)
            for position, column in enumerate(info.stats):
                low, high, nulls = stored[3 * position : 3 * position + 3]
                problem = self._outside(actual[column], (low, high, nulls))
                if problem:
                    broken = True
                    report.bad_bounds.append((chunk_id, column, problem))
            if repair and (broken or dirty):
                with closing(self._open_chunk(info, chunk_id)) as conn:
                    rebound(conn, info)
                    with immediate(self.index):
                        sets, params = _bounds_update(info, read_bounds(conn) or {})
                        self.index.execute(
                            f'UPDATE {name} SET {sets}, dirty = 0 WHERE id = ?',
                            [*params, chunk_bytes],
                        )
                report.repaired.append(chunk_id)
        return report

    def _outside(self, actual: tuple[Any, Any, int], stored: tuple[Any, Any, Any]) -> str:
        """Why stored bounds fail to cover the actual ones ('' if they do), compared in SQL."""
        (low, high, nulls), (stored_low, stored_high, stored_nulls) = actual, stored
        problems = []
        if low is not None:
            covered = self.index.execute(
                'SELECT ? IS NOT NULL AND ? <= ? AND ? IS NOT NULL AND ? >= ?',
                (stored_low, stored_low, low, stored_high, stored_high, high),
            ).fetchone()[0]
            if not covered:
                problems.append(
                    f'values [{low!r}, {high!r}] outside [{stored_low!r}, {stored_high!r}]'
                )
        if nulls and (stored_nulls is None or stored_nulls < nulls):
            problems.append(f'{nulls} NULLs but {stored_nulls!r} recorded')
        return '; '.join(problems)
