# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""The engine facade: a site directory, its index, its hyper tables and their chunks."""

from __future__ import annotations

import json
import os
import re
import sqlite3
import uuid
from collections.abc import Callable, Iterable, Iterator
from contextlib import closing, contextmanager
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
from hypersqlite.errors import ArchivedChunkError, HyperError
from hypersqlite.ids import (
    as_blob,
    as_uuid,
    format_time,
    id_floor,
    new_id,
    parse_time,
    register_functions,
)
from hypersqlite.predicate import Col, Pred, prune_sql, row_sql

__all__ = ['Site', 'Writer', 'ChunkRef', 'Plan', 'CheckReport']

INDEX = 'index.db'
RETRIES = 10

type Clock = Callable[[], datetime]
type Duration = str | float | timedelta


def _utc_now() -> datetime:
    return datetime.now(UTC)


def _seconds(value: Duration) -> float:
    """Seconds in a length of time given as text ('60s'), a number, or a timedelta."""
    return TimeDelta(value).total_seconds()


def _literal(text: str | Path) -> str:
    """A quoted SQL string literal (for DuckDB statements that cannot take parameters)."""
    return "'" + str(text).replace("'", "''") + "'"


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

    def read_sqlite(self) -> sqlite3.Connection:
        """A read-only connection to the chunk, with index.db attached read-only as idx."""
        if self.format != 'sqlite':
            raise HyperError(f'chunk {self.id} is archived; read it with read_duckdb()')
        self.site._ensure_file(self.table, self.id)
        conn = sqlite3.connect(
            chunk_uri(self.path, 'ro'),
            uri=True,
            timeout=self.site.busy_timeout,
            isolation_level=None,
        )
        register_functions(conn)
        conn.execute('ATTACH DATABASE ? AS idx', (chunk_uri(self.site.path / INDEX, 'ro'),))
        return conn

    def read_duckdb(self) -> duckdb.DuckDBPyConnection:
        """A DuckDB connection with a view named after the table over this chunk."""
        if self.format == 'sqlite':
            self.site._ensure_file(self.table, self.id)
            source = f'sqlite_scan({_literal(self.path)}, {_literal(self.table)})'
        else:
            source = f'read_parquet({_literal(self.path)})'
        conn = self.site._duckdb()
        conn.execute(f'ATTACH {_literal(self.site.path / INDEX)} AS idx (TYPE sqlite, READ_ONLY)')
        conn.execute(f'CREATE VIEW {quote(self.table)} AS SELECT * FROM {source}')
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
    """Inserts into one hyper table's active chunk, rotating it by the table's policy."""

    def __init__(self, site: Site, table: str) -> None:
        self.site = site
        self.table = table
        self.index = connect(site.path / INDEX, busy_timeout=site.busy_timeout)
        self.info: HyperInfo | None = None
        self.active: uuid.UUID | None = None
        self.created: datetime | None = None
        self.deadline: datetime | None = None
        self.conn: sqlite3.Connection | None = None
        self._version: int | None = None

    def close(self) -> None:
        if self.conn is not None:
            self.conn.close()
            self.conn = None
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

    def _adopt(self, info: HyperInfo, row: tuple[bytes, str]) -> None:
        """Make a chunk the cached active one, and work out its deadline."""
        self.info = info
        chunk_id = as_uuid(row[0])
        if chunk_id != self.active or self.conn is None:
            if self.conn is not None:
                self.conn.close()
            self.conn = open_chunk(
                chunk_path(self.site.path, self.table, chunk_id),
                info,
                chunk_id,
                busy_timeout=self.site.busy_timeout,
            )
            self.active = chunk_id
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
        assert self.info is not None and self.conn is not None
        size = self.info.rotation.size
        if size is not None:
            return live_size(self.conn) >= size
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
        name = quote(self.table)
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
            self.index.execute(
                f"UPDATE {name} SET state = 'closing', closing = ? "
                "WHERE id = ? AND state = 'active'",
                (stamp, row[0]),
            )
            added = self.index.execute(
                f'INSERT OR IGNORE INTO {name} (id, state, format, created) '
                "VALUES (?, 'active', 'sqlite', ?)",
                (new.bytes, stamp),
            )
            if added.rowcount != 1:
                raise HyperError(f'chunk {new} already exists in {self.table!r}')
        self._version = version
        self._adopt(info, (new.bytes, stamp))

    @contextmanager
    def insert(self) -> Iterator[sqlite3.Connection]:
        """The active chunk's connection inside BEGIN IMMEDIATE; commits on exit."""
        for _ in range(RETRIES):
            self._refresh()
            if self._due(self.site.clock()):
                self._rotate()
            conn = self.conn
            assert conn is not None
            conn.execute('BEGIN IMMEDIATE')
            if meta_state(conn) != 'sealed':
                break
            conn.execute('ROLLBACK')  # sealed under us since we last looked
            self._version = None
        else:
            raise HyperError(f'could not find a writable active chunk for {self.table!r}')
        try:
            yield conn
        except BaseException:
            conn.execute('ROLLBACK')
            raise
        conn.execute('COMMIT')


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
    ) -> None:
        self.path = path
        self.index = index
        self.busy_timeout = busy_timeout
        self.extension_directory = extension_directory
        self.clock = clock
        self._writers: list[Writer] = []

    @classmethod
    def open(
        cls,
        path: str | os.PathLike[str],
        *,
        create: bool = True,
        busy_timeout: float = 30.0,
        extension_directory: str | os.PathLike[str] | None = None,
        clock: Clock | None = None,
    ) -> Self:
        """Open a site directory, creating it if allowed."""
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
        )

    def close(self) -> None:
        for writer in self._writers:
            writer.close()
        self._writers.clear()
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
        return load_hyper(self.index, table)

    def _duckdb(self) -> duckdb.DuckDBPyConnection:
        config: dict[str, Any] = {
            'autoinstall_known_extensions': False,
            'autoload_known_extensions': False,
        }
        if self.extension_directory is not None:
            config['extension_directory'] = str(self.extension_directory)
        conn = duckdb.connect(config=config)
        conn.execute('LOAD sqlite')
        return conn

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
            self._open_chunk(self.info(table), chunk_id).close()

    def _chunk_row(self, table: str, chunk_id: uuid.UUID) -> tuple[str, str, int]:
        row = self.index.execute(
            f'SELECT state, format, dirty FROM {quote(table)} WHERE id = ?', (chunk_id.bytes,)
        ).fetchone()
        if row is None:
            raise KeyError(f'no chunk {chunk_id} in {table!r}')
        return row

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
            path = chunk_path(self.path, table, chunk_id)
            if not path.exists():
                continue
            with closing(
                sqlite3.connect(chunk_uri(path, 'ro'), uri=True, timeout=self.busy_timeout)
            ) as conn:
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
        conn: sqlite3.Connection | None = None
        for _ in range(RETRIES):
            state, fmt, _dirty = self._chunk_row(table, chunk_id)
            if fmt == 'parquet':
                raise ArchivedChunkError(f'chunk {chunk_id} is archived (read-only)')
            if state != 'active':
                break
            conn = self._open_chunk(info, chunk_id)
            conn.execute('BEGIN IMMEDIATE')
            if meta_state(conn) != 'sealed':
                break
            conn.execute('ROLLBACK')  # sealed since we read the catalog: go round again
            conn.close()
            conn = None
        if conn is not None:  # the active chunk: no bounds to keep yet
            try:
                yield conn
            except BaseException:
                conn.execute('ROLLBACK')
                raise
            else:
                conn.execute('COMMIT')
            finally:
                conn.close()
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
                raise ArchivedChunkError(f'chunk {chunk_id} is archived (read-only)')
        conn = None
        try:
            conn = self._open_chunk(info, chunk_id)
            with immediate(conn):
                yield conn
        finally:
            with immediate(self.index):
                # Read _bounds under the index lock, so the last writer copies the widest.
                bounds = read_bounds(conn) if conn is not None else None
                sets, params = _bounds_update(info, bounds or {})
                sets = f'{sets}, dirty = dirty - 1' if sets else 'dirty = dirty - 1'
                self.index.execute(
                    f'UPDATE {name} SET {sets} WHERE id = ?', [*params, chunk_id.bytes]
                )
            if conn is not None:
                conn.close()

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
            with closing(self._open_chunk(info, chunk_id)) as conn:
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
        """Convert a clean sealed chunk to Parquet, sorted by key; queue the .db for deletion."""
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
        staged = target.with_name(target.name + '.tmp')
        copy = source.with_name(source.name + '.copy')
        name = quote(table)
        with closing(self._open_chunk(info, chunk_id)) as conn:
            conn.execute('BEGIN IMMEDIATE')  # writers wait until the flip is committed
            try:
                # DuckDB reads a private copy: a second SQLite library in this process must
                # never open a file that sqlite3 holds locks on (POSIX locks are per process).
                self._copy_rows(conn, info, copy)
                with closing(self._duckdb()) as duck:
                    duck.execute(
                        f'COPY (SELECT * FROM sqlite_scan({_literal(copy)}, '
                        f'{_literal(table)}) ORDER BY {quote(info.key)}) '
                        f'TO {_literal(staged)} (FORMAT parquet)'
                    )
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
                        self.index.execute(
                            'INSERT OR REPLACE INTO "_deferred" (path, after) VALUES (?, ?)',
                            (
                                f'{table}/{source.name}',
                                format_time(now + timedelta(seconds=info.grace)),
                            ),
                        )
                except BaseException:
                    target.unlink(missing_ok=True)
                    raise
            finally:
                conn.execute('ROLLBACK')
                staged.unlink(missing_ok=True)
                copy.unlink(missing_ok=True)
        return target

    def _copy_rows(self, conn: sqlite3.Connection, info: HyperInfo, copy: Path) -> None:
        """Copy a chunk's rows (as this connection sees them) into a fresh private file."""
        copy.unlink(missing_ok=True)
        name = quote(info.name)
        with closing(sqlite3.connect(str(copy), isolation_level=None)) as out:
            out.execute(info.ddl[0])
            width = len(out.execute(f'PRAGMA table_info({name})').fetchall())
            marks = ', '.join('?' * width)
            out.execute('BEGIN')
            out.executemany(
                f'INSERT INTO {name} VALUES ({marks})', conn.execute(f'SELECT * FROM {name}')
            )
            out.execute('COMMIT')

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

    def rewrite(self, table: str, chunk_id: uuid.UUID | bytes | str) -> None:
        """Thaw, edit, and freeze an archived chunk. Not built in this pass."""
        raise NotImplementedError('archive rewrite is not built yet')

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
            if state != 'sealed':
                continue
            path = chunk_path(self.path, table, chunk_id)
            if not path.exists():
                report.missing.append(chunk_id)
                continue
            with closing(
                sqlite3.connect(chunk_uri(path, 'ro'), uri=True, timeout=self.busy_timeout)
            ) as conn:
                actual, _ = compute_bounds(conn, table, info.stats)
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
