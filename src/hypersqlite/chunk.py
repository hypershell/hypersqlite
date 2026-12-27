# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""Chunk files: creating, sizing, bounds, and sealing."""

from __future__ import annotations

import errno
import os
import secrets
import sqlite3
import threading
import uuid
import weakref
from collections import Counter, OrderedDict
from collections.abc import Callable, Iterable, Iterator, Sequence
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Self

from hypersqlite.catalog import (
    FORMAT,
    HyperInfo,
    db_uri,
    held_alone,
    immediate,
    quote,
    registration,
    table_columns,
)
from hypersqlite.errors import HyperError, OffloadError
from hypersqlite.ids import register_functions

__all__ = [
    'chunk_path',
    'replica_path',
    'replica_version',
    'chunk_uri',
    'open_chunk',
    'creating',
    'second_names',
    'sync_folder',
    'ensure_schema',
    'live_size',
    'compute_bounds',
    'seal',
    'read_bounds',
    'meta_state',
    'Bounds',
    'ChunkCache',
]

type Bounds = dict[str, tuple[Any, Any, int]]  # column -> (lo, hi, nulls)

_NO_LINKS = {errno.EPERM, errno.EOPNOTSUPP, errno.ENOTSUP, errno.EXDEV, errno.EMLINK}


def chunk_path(site: Path, table: str, chunk_id: uuid.UUID) -> Path:
    """Where a chunk's file lives: {site}/{table}/{uuid}.db. Every chunk keeps it for life."""
    return site / table / f'{chunk_id}.db'


def replica_path(site: Path, table: str, chunk_id: uuid.UUID, version: int) -> Path:
    """A sealed chunk's Parquet replica, built from one version: {uuid}.v{version}.pq."""
    return site / table / f'{chunk_id}.v{version}.pq'


def replica_version(path: Path) -> tuple[uuid.UUID, int] | None:
    """The chunk id and version a replica file's name records, or None if it is not one."""
    if path.suffix != '.pq':
        return None
    stem, _, version = path.stem.rpartition('.v')
    try:
        return uuid.UUID(stem), int(version)
    except ValueError:
        return None


def chunk_uri(path: Path, mode: str = 'ro') -> str:
    """A SQLite URI for a file, with an open mode (and the VFS of a store held alone)."""
    return db_uri(path, mode)


_CHANGES = {
    sqlite3.SQLITE_INSERT,
    sqlite3.SQLITE_UPDATE,
    sqlite3.SQLITE_DELETE,
    sqlite3.SQLITE_CREATE_TABLE,
    sqlite3.SQLITE_CREATE_INDEX,
    sqlite3.SQLITE_CREATE_TRIGGER,
    sqlite3.SQLITE_CREATE_VIEW,
    sqlite3.SQLITE_DROP_TABLE,
    sqlite3.SQLITE_DROP_INDEX,
    sqlite3.SQLITE_DROP_TRIGGER,
    sqlite3.SQLITE_DROP_VIEW,
    sqlite3.SQLITE_ALTER_TABLE,
    sqlite3.SQLITE_REINDEX,
    sqlite3.SQLITE_ANALYZE,
}


def _reads_only(
    action: int, arg1: str | None, _: str | None, db: str | None, __: str | None
) -> int:
    if action in _CHANGES and db != 'temp':
        return sqlite3.SQLITE_DENY
    if action == sqlite3.SQLITE_PRAGMA and (arg1 or '').lower() == 'writable_schema':
        return sqlite3.SQLITE_DENY
    return sqlite3.SQLITE_OK


def reads_only(conn: sqlite3.Connection, path: Path) -> None:
    """Keep a reader to its reads. Opened by `chunk_uri(path, 'ro')`, it is read-only, except in
    a store held alone, where it opens read-write (`db_uri`): there an authorizer refuses its
    changes to the files, as the open mode would, and still lets it make TEMP objects."""
    if held_alone(path):
        conn.set_authorizer(_reads_only)


CREATING = '.creating'  # the suffix of a chunk file being made (see _create)


def sync_folder(folder: Path) -> None:
    """Flush a folder's entries to disk, where the platform allows it: a filesystem that
    refuses to open a folder, or to sync one, is passed over. One rule for every folder the
    library syncs: a chunk's, a backup's, a restored table's."""
    try:
        handle = os.open(folder, os.O_RDONLY)
    except OSError:
        return
    try:
        os.fsync(handle)
    except OSError:
        pass
    finally:
        os.close(handle)


def second_names(folder: Path, names: Iterable[str]) -> list[Path]:
    """Hidden names (`_create`) in a folder that are a second name of one of these chunk files:
    left by a process that died after the link and before it removed the hidden name. Only the
    same file counts, so a hidden name whose maker may still be at work, before its link, is
    never among them; a chunk's file is never replaced by another, so it stays that file."""
    wanted = set(names)
    found = []
    try:
        entries = [entry for entry in os.scandir(folder) if creating(Path(entry.path))]
    except FileNotFoundError, NotADirectoryError:
        return []
    for entry in entries:
        own = entry.name[1:].rsplit('.', 2)[0]  # .{name}.{random}.creating -> {name}
        if own not in wanted:
            continue
        try:
            if os.path.samefile(entry.path, folder / own):
                found.append(Path(entry.path))
        except OSError:
            continue
    return found


def inode(path: Path) -> tuple[int, int] | None:
    """Which file a name stands for now (None: no file)."""
    try:
        found = os.stat(path)
    except FileNotFoundError:
        return None
    return found.st_dev, found.st_ino


def creating(path: Path) -> bool:
    """Whether a file in a table's folder is a chunk being made (see _create)."""
    return path.name.startswith('.') and path.name.endswith(CREATING)


def _create(path: Path, info: HyperInfo, chunk_id: uuid.UUID, busy_timeout: float) -> None:
    """Make a new chunk's file whole under a hidden name, then link it to its own name.

    A reader takes a chunk with no file for an empty one, and reads any file that exists. Made in
    place, the file would exist before its table did, and a reader in another connection that
    found it then would fail on the missing table. The link fails if the name exists already:
    another connection made the chunk first, and this one uses that file.
    """
    temp = path.with_name(f'.{path.name}.{secrets.token_hex(6)}{CREATING}')
    try:
        alone = held_alone(temp)
        conn = sqlite3.connect(
            db_uri(temp) if alone else str(temp),
            timeout=busy_timeout,
            isolation_level=None,
            uri=alone,
        )
        try:
            conn.execute('PRAGMA auto_vacuum = INCREMENTAL')  # only before any table
            conn.execute('PRAGMA journal_mode = WAL')
            register_functions(conn)
            ensure_schema(conn, info, chunk_id)
        finally:
            conn.close()  # the last connection: SQLite checkpoints and removes the WAL
        try:
            os.link(temp, path)
        except FileExistsError:
            return
        sync_folder(path.parent)  # the name lasts as long as the rows committed to it
    finally:
        for suffix in ('', '-wal', '-shm'):
            temp.with_name(temp.name + suffix).unlink(missing_ok=True)


GUARD = 'hypersqlite: key refused by the write guard'


def update_refused(table: str) -> HyperError:
    """The error of an update context whose guard refused an insert or a key change."""
    return HyperError(
        f'an update context on {table!r} changes rows in place: it cannot insert rows or '
        f'change a key (insert new rows with the writer, which routes them to the active chunk)'
    )


class ChunkConnection(sqlite3.Connection):
    """A chunk's write connection. A statement that an update context's write guard refuses
    (an insert, or a key change) raises that context's HyperError at the statement, wherever
    the connection is handed out: update(), update_many(). Any other refusal of the guard (a
    writer's id outside its window) stays sqlite3.IntegrityError, for the writer to name.
    Inside a writer's transaction, `mint` gives keys above every key the table holds."""

    table = ''
    file: tuple[int, int] | None = None  # the file it was opened on (ChunkCache.use)
    mint: Callable[[], uuid.UUID]

    def _refused(self, error: sqlite3.IntegrityError) -> HyperError | None:
        if GUARD not in str(error):
            return None
        try:
            row = super().execute('SELECT armed, refuse FROM temp._hsq_guard').fetchone()
        except sqlite3.Error:
            return None
        return update_refused(self.table) if row is not None and row[0] and row[1] else None

    def execute(self, sql: str, parameters: Any = (), /) -> sqlite3.Cursor:
        try:
            return super().execute(sql, parameters)
        except sqlite3.IntegrityError as error:
            if (found := self._refused(error)) is not None:
                raise found from error
            raise

    def executemany(self, sql: str, parameters: Any, /) -> sqlite3.Cursor:
        try:
            return super().executemany(sql, parameters)
        except sqlite3.IntegrityError as error:
            if (found := self._refused(error)) is not None:
                raise found from error
            raise

    def executescript(self, sql_script: str, /) -> sqlite3.Cursor:
        try:
            return super().executescript(sql_script)
        except sqlite3.IntegrityError as error:
            if (found := self._refused(error)) is not None:
                raise found from error
            raise

    def cursor(self, factory: Any = None) -> sqlite3.Cursor:  # type: ignore[override]
        """A cursor that names the guard's refusal as the connection does."""
        return super().cursor(factory or ChunkCursor)


class ChunkCursor(sqlite3.Cursor):
    """A cursor on a ChunkConnection: an update context's refusal is its HyperError here too."""

    def _translate(self, error: sqlite3.IntegrityError) -> HyperError | None:
        connection = self.connection
        return connection._refused(error) if isinstance(connection, ChunkConnection) else None

    def execute(self, sql: str, parameters: Any = (), /) -> Self:
        try:
            return super().execute(sql, parameters)
        except sqlite3.IntegrityError as error:
            if (found := self._translate(error)) is not None:
                raise found from error
            raise

    def executemany(self, sql: str, parameters: Any, /) -> Self:
        try:
            return super().executemany(sql, parameters)
        except sqlite3.IntegrityError as error:
            if (found := self._translate(error)) is not None:
                raise found from error
            raise

    def executescript(self, sql_script: str, /) -> sqlite3.Cursor:
        try:
            return super().executescript(sql_script)
        except sqlite3.IntegrityError as error:
            if (found := self._translate(error)) is not None:
                raise found from error
            raise


def open_chunk(
    path: Path, info: HyperInfo, chunk_id: uuid.UUID, *, busy_timeout: float = 30.0
) -> ChunkConnection:
    """Open a chunk for writing, creating the file and its schema if absent.

    A new chunk is made whole before it appears under its name (see _create), unless the
    filesystem has no hard links: then it is made in place, as before.
    """
    if not path.exists():
        try:
            _create(path, info, chunk_id, busy_timeout)
        except OSError as error:
            if error.errno not in _NO_LINKS:  # no hard links here: made in place, below
                raise
    alone = held_alone(path)
    conn = sqlite3.connect(
        db_uri(path) if alone else str(path),
        timeout=busy_timeout,
        isolation_level=None,
        check_same_thread=False,
        factory=ChunkConnection,
        uri=alone,
    )
    conn.table = info.name
    conn.execute(f'PRAGMA busy_timeout = {int(busy_timeout * 1000)}')
    if conn.execute('PRAGMA page_count').fetchone()[0] == 0:
        # Only takes effect before any table. On an existing file the pragma writes the
        # header and so waits for the chunk's write lock, which would stall a rotation.
        conn.execute('PRAGMA auto_vacuum = INCREMENTAL')
    conn.execute('PRAGMA journal_mode = WAL')
    register_functions(conn)
    ensure_schema(conn, info, chunk_id)
    return conn


def _has_table(conn: sqlite3.Connection, name: str) -> bool:
    return (
        conn.execute(
            "SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = ?", (name,)
        ).fetchone()
        is not None
    )


def ensure_schema(conn: sqlite3.Connection, info: HyperInfo, chunk_id: uuid.UUID) -> None:
    """Create the table, its indexes, and _meta from the stored DDL, if absent. A file that is
    an offloaded chunk's stub (hypersqlite.stub) is refused."""
    if _has_table(conn, info.name) and _has_table(conn, '_meta'):
        return
    if _has_table(conn, '_meta') and meta_state(conn) == 'offloaded':
        raise OffloadError(
            f'{info.name!r}: chunk {chunk_id} is offloaded, and its file is a stub: it takes no '
            f'write until it is brought back (restore_chunk)'
        )
    with immediate(conn):  # two processes may race to create the same chunk
        if not _has_table(conn, info.name):
            for statement in info.ddl:
                conn.execute(statement)
        conn.execute('CREATE TABLE IF NOT EXISTS _meta (key TEXT PRIMARY KEY, value ANY) STRICT')
        conn.executemany(
            'INSERT OR IGNORE INTO _meta (key, value) VALUES (?, ?)',
            [
                ('table', info.name),
                ('chunk', str(chunk_id)),
                ('schema_version', info.schema_version),
                ('state', 'active'),
                ('registration', registration(info)),
                ('format', FORMAT),  # the store format of the release that made the chunk
            ],
        )


def meta_state(conn: sqlite3.Connection) -> str | None:
    """The state recorded inside a chunk file ('active' or 'sealed')."""
    row = conn.execute("SELECT value FROM _meta WHERE key = 'state'").fetchone()
    return None if row is None else row[0]


def live_size(conn: sqlite3.Connection) -> int:
    """Bytes in use: (page_count - freelist_count) * page_size."""
    pages = conn.execute('PRAGMA page_count').fetchone()[0]
    free = conn.execute('PRAGMA freelist_count').fetchone()[0]
    size = conn.execute('PRAGMA page_size').fetchone()[0]
    return (pages - free) * size


def compute_bounds(conn: sqlite3.Connection, info: HyperInfo) -> tuple[Bounds, int]:
    """Exact min, max, and NULL count per stats column, plus the row count.

    One scan of the table computes every column but the key; the key's bounds come from its
    primary-key index (two separate statements, each answered in microseconds). Columns
    declared NOT NULL, and the key, record 0 NULLs without counting (E7).
    """
    name = quote(info.name)
    notnull = {column.name for column in table_columns(info.ddl[0]) if column.notnull}
    others = [column for column in info.stats if column != info.key]
    parts = ['count(*)']
    for column in others:
        col = quote(column)
        parts += [f'min({col})', f'max({col})']
        if column not in notnull:
            parts.append(f'count(*) - count({col})')
    values = iter(conn.execute(f'SELECT {", ".join(parts)} FROM {name}').fetchone())
    rows = next(values)
    found: Bounds = {}
    for column in others:
        low, high = next(values), next(values)
        found[column] = (low, high, 0 if column in notnull else next(values))
    if info.key in info.stats:
        key = quote(info.key)
        low = conn.execute(f'SELECT min({key}) FROM {name}').fetchone()[0]
        high = conn.execute(f'SELECT max({key}) FROM {name}').fetchone()[0]
        found[info.key] = (low, high, 0)
    return {column: found[column] for column in info.stats}, rows


def _literal(text: str) -> str:
    return "'" + text.replace("'", "''") + "'"


def _widen(column: str, nulls: str) -> str:
    """The UPDATE that widens one column's row of _bounds from NEW (and OLD)."""
    new = f'NEW.{quote(column)}'
    return (
        f'UPDATE _bounds SET '
        f'lo = CASE WHEN {new} IS NULL THEN lo WHEN lo IS NULL OR {new} < lo '
        f'THEN {new} ELSE lo END, '
        f'hi = CASE WHEN {new} IS NULL THEN hi WHEN hi IS NULL OR {new} > hi '
        f'THEN {new} ELSE hi END, '
        f'nulls = nulls + ({nulls}) '
        f'WHERE col = {_literal(column)};'
    )


def trigger_ddl(table: str, columns: Sequence[str]) -> list[str]:
    """Triggers that widen _bounds in the same transaction as a row change."""
    statements = []
    for column in columns:
        col = quote(column)
        statements.append(
            f'CREATE TRIGGER IF NOT EXISTS {quote(f"_bounds_insert_{column}")} '
            f'AFTER INSERT ON {quote(table)} BEGIN '
            f'{_widen(column, f"NEW.{col} IS NULL")} END'
        )
        statements.append(
            f'CREATE TRIGGER IF NOT EXISTS {quote(f"_bounds_update_{column}")} '
            f'AFTER UPDATE OF {col} ON {quote(table)} BEGIN '
            f'{_widen(column, f"NEW.{col} IS NULL AND OLD.{col} IS NOT NULL")} END'
        )
    return statements


def seal(conn: sqlite3.Connection, info: HyperInfo) -> int:
    """Seal a chunk in one transaction: fill _bounds, install triggers. Returns the row count."""
    with immediate(conn):
        conn.execute(
            'CREATE TABLE IF NOT EXISTS _bounds '
            '(col TEXT PRIMARY KEY, lo, hi, nulls INTEGER NOT NULL)'
        )
        bounds, rows = compute_bounds(conn, info)
        conn.executemany(
            'INSERT OR REPLACE INTO _bounds (col, lo, hi, nulls) VALUES (?, ?, ?, ?)',
            [(column, *values) for column, values in bounds.items()],
        )
        for statement in trigger_ddl(info.name, info.stats):
            conn.execute(statement)
        conn.execute("UPDATE _meta SET value = 'sealed' WHERE key = 'state'")
    return rows


def rebound(conn: sqlite3.Connection, info: HyperInfo) -> None:
    """Recompute _bounds exactly (a repair); the chunk must already be sealed."""
    with immediate(conn):
        bounds, _ = compute_bounds(conn, info)
        conn.executemany(
            'INSERT OR REPLACE INTO _bounds (col, lo, hi, nulls) VALUES (?, ?, ?, ?)',
            [(column, *values) for column, values in bounds.items()],
        )


def read_bounds(conn: sqlite3.Connection) -> Bounds | None:
    """The contents of _bounds, or None if the chunk is not sealed."""
    if not _has_table(conn, '_bounds'):
        return None
    return {
        row[0]: (row[1], row[2], row[3])
        for row in conn.execute('SELECT col, lo, hi, nulls FROM _bounds')
    }


def _close_all(entries: OrderedDict[Path, ChunkConnection]) -> None:
    while entries:
        entries.popitem()[1].close()


class _Entries:
    """One thread's cached connections: closed when the thread's locals are collected."""

    __slots__ = ('__weakref__', '_finalizer', 'entries')

    def __init__(self) -> None:
        self.entries: OrderedDict[Path, ChunkConnection] = OrderedDict()
        self._finalizer = weakref.finalize(self, _close_all, self.entries)

    def close(self) -> None:
        self._finalizer()


class ChunkCache:
    """Open chunk write connections, kept per thread and closed least recently used first.

    Opening and closing a chunk costs far more than one small write (E6), so the write paths
    borrow connections from here. Every connection is stdlib sqlite3, so closing one never
    drops locks another connection in the process relies on (SQLite tracks them per file).
    A connection in use (borrowed and not yet returned) is never closed by eviction.
    """

    def __init__(self, size: int = 32, *, busy_timeout: float = 30.0) -> None:
        if size < 1:
            raise ValueError(f'the chunk cache needs room for one connection, not {size}')
        self.size = size
        self.busy_timeout = busy_timeout
        self._local = threading.local()
        self._lock = threading.Lock()
        self._caches: weakref.WeakSet[_Entries] = weakref.WeakSet()

    def _entries(self) -> tuple[OrderedDict[Path, ChunkConnection], Counter[Path]]:
        held = getattr(self._local, 'entries', None)
        if held is None:
            held = self._local.entries = _Entries()
            self._local.busy = Counter()
            with self._lock:
                self._caches.add(held)
        return held.entries, self._local.busy

    @contextmanager
    def use(
        self, path: Path, info: HyperInfo, chunk_id: uuid.UUID, *, check: bool = False
    ) -> Iterator[sqlite3.Connection]:
        """Borrow this thread's connection to a chunk, opening (and creating) it if needed.

        With `check`, a kept connection whose file is no longer the one under its name is closed
        and opened again: a sealed chunk's file is replaced when it is offloaded, and again when
        it is brought back, and a write through the old connection would reach neither.

        If the body raises, the connection is closed once no one else in this thread holds it,
        so a connection left in an unknown state is never handed out again.
        """
        entries, busy = self._entries()
        conn = entries.get(path)
        if check and conn is not None and path not in busy and conn.file != inode(path):
            self.discard(path)
            conn = None
        if conn is None:
            found = inode(path)  # before the open: a file replaced since is opened again, later
            conn = open_chunk(path, info, chunk_id, busy_timeout=self.busy_timeout)
            conn.file = found
            entries[path] = conn
        else:
            entries.move_to_end(path)
        busy[path] += 1
        failed = False
        try:
            yield conn
        except BaseException:
            failed = True
            raise
        finally:
            busy[path] -= 1
            if busy[path] == 0:
                del busy[path]
                if failed:
                    self.discard(path)
            self._trim(entries, busy)

    def _trim(self, entries: OrderedDict[Path, ChunkConnection], busy: Counter[Path]) -> None:
        for path in list(entries):
            if len(entries) <= self.size:
                break
            if path not in busy:
                entries.pop(path).close()

    def discard(self, path: Path) -> None:
        """Close this thread's connection to a file, unless it is in use."""
        entries, busy = self._entries()
        if path in entries and path not in busy:
            entries.pop(path).close()

    def __len__(self) -> int:
        return len(self._entries()[0])

    def close(self) -> None:
        """Close every cached connection, in every thread (the site is shutting down)."""
        with self._lock:
            caches, self._caches = list(self._caches), weakref.WeakSet()
        for held in caches:
            held.close()
        self._local = threading.local()
