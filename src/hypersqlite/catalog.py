# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""The index database: library tables, tracking tables, and connection settings."""

from __future__ import annotations

import json
import re
import sqlite3
import threading
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime
from functools import lru_cache
from pathlib import Path

from cmdkit.logging import Rotation

from hypersqlite.errors import FormatError
from hypersqlite.ids import format_time, register_functions

__all__ = [
    'quote',
    'take_lease',
    'give_lease',
    'connect',
    'immediate',
    'HyperInfo',
    'load_hyper',
    'tracking_ddl',
    'REACH',
    'ABOVE_EVERY_KEY',
    'LIVE_WHERE',
    'DIRTY_WHERE',
    'bound_columns',
    'Column',
    'table_columns',
    'key_index',
    'SCHEMA_VERSION',
    'FORMAT',
    'READS',
    'KNOWN',
    'OFFLOADED',
    'Stamp',
    'read_stamp',
    'write_refusal',
    'STATES',
    'registration',
]

SCHEMA_VERSION = 1
STATES = ('active', 'closing', 'sealed')

# The store's format (docs/layout.md, "The format stamp"). FORMAT is the format this release
# gives every store it writes; READS is the lowest format a reader must know to read that.
# KNOWN is the highest format this release knows. A store with no stamp, as 0.1.0a1 and
# 0.1.0a2 leave it, is format 1. A change that an older release would read or write wrongly
# raises the format; one it would also misread raises `reads` with it. A change an older
# release passes over safely raises neither.
FORMAT = 1
READS = 1
# Format 2, `reads` 2: a sealed chunk may be offloaded, its rows only in a backup target and a
# stub in its file's place. A store takes it with its first offloaded chunk, never before, so
# a store that never offloads stays at format 1.
OFFLOADED = 2
KNOWN = OFFLOADED

LIBRARY_TABLES = (
    """CREATE TABLE IF NOT EXISTS "_hyper" (
        name TEXT PRIMARY KEY,
        key TEXT NOT NULL,
        rotation TEXT NOT NULL,
        stats TEXT NOT NULL,
        grace REAL NOT NULL,
        columnar_after REAL,
        id_tolerance REAL NOT NULL DEFAULT 300,
        schema_version INTEGER NOT NULL,
        ddl TEXT NOT NULL,
        created TEXT NOT NULL,
        offload_after TEXT)""",
    """CREATE TABLE IF NOT EXISTS "_deferred" (
        path TEXT PRIMARY KEY,
        after TEXT NOT NULL)""",
    # Offloaded chunks whose file is still the chunk: gc puts the stub in its place at `after`.
    # They are never in `_deferred`, which an older release's gc would clear by deleting the
    # file, and it takes a chunk with no file for an empty one.
    """CREATE TABLE IF NOT EXISTS "_stub" (
        path TEXT PRIMARY KEY,
        tbl TEXT NOT NULL,
        chunk BLOB NOT NULL,
        after TEXT NOT NULL) STRICT""",
    # A lease, held while `expires` is ahead and given back by emptying `owner`. The row stays:
    # on `maintain`, `due` is when the next automatic pass may start and `error` what the last
    # pass could not do (NULL: nothing). Older releases replace or delete the row, which
    # loses both: one pass sooner than due, and an error no longer shown.
    """CREATE TABLE IF NOT EXISTS "_lease" (
        name TEXT PRIMARY KEY,
        owner TEXT NOT NULL,
        expires TEXT NOT NULL,
        due TEXT,
        error TEXT)""",
    # The store's own settings, by key: 'auto_maintain' ('on' or 'off'), 'maintain_every'
    # (seconds between automatic passes).
    """CREATE TABLE IF NOT EXISTS "_setting" (
        key TEXT PRIMARY KEY,
        value TEXT NOT NULL) STRICT""",
    # One row per write context holding a sealed chunk (its dirty count), with its owner,
    # so a repair can tell a claim left by a dead process from one still being written.
    """CREATE TABLE IF NOT EXISTS "_claim" (
        token TEXT PRIMARY KEY,
        tbl TEXT NOT NULL,
        chunk BLOB NOT NULL,
        host TEXT NOT NULL,
        pid INTEGER NOT NULL,
        started TEXT NOT NULL)""",
    # Backup bookkeeping (hypersqlite.backup): 'parent', the backup this site made, or was
    # restored from, last, by name and manifest id; 'offload', the address of the target that
    # holds the offloaded chunks, once there is one.
    """CREATE TABLE IF NOT EXISTS "_backup" (
        key TEXT PRIMARY KEY,
        value TEXT NOT NULL) STRICT""",
    # Who holds which of the application's roles: (issuer, subject, role). The roles themselves
    # are code; this is the membership the Server checks and the role command manages.
    """CREATE TABLE IF NOT EXISTS "_member" (
        iss TEXT NOT NULL,
        sub TEXT NOT NULL,
        role TEXT NOT NULL,
        added TEXT NOT NULL,
        PRIMARY KEY (iss, sub, role)) STRICT""",
    # The maps (hypersqlite.maps): a hyper table of the library's own for a mapped column of a
    # hyper table, and the column of the table's tracking rows that holds each chunk's mark.
    """CREATE TABLE IF NOT EXISTS "_map" (
        map TEXT PRIMARY KEY,
        tbl TEXT NOT NULL,
        col TEXT NOT NULL,
        mark TEXT NOT NULL,
        UNIQUE (tbl, col)) STRICT""",
    # The format stamp: one row, raised by a release that writes a newer format, never lowered.
    """CREATE TABLE IF NOT EXISTS "_format" (
        id INTEGER PRIMARY KEY CHECK (id = 1),
        format INTEGER NOT NULL,
        reads INTEGER NOT NULL,
        release TEXT NOT NULL,
        stamped TEXT NOT NULL) STRICT""",
)

# Declared type of a bound column, by the declared type of the STRICT source column.
# Matching the affinity makes `c_min < ?` convert its parameter exactly as `c < ?` does on rows.
BOUND_TYPES = {
    'INT': 'INTEGER',
    'INTEGER': 'INTEGER',
    'REAL': 'REAL',
    'TEXT': 'TEXT',
    'BLOB': '',
    'ANY': '',
}


COLLATE = re.compile(r'\bCOLLATE\b', re.IGNORECASE)  # a collation anywhere in DDL


def quote(name: str) -> str:
    """Quote an SQL identifier."""
    return '"' + name.replace('"', '""') + '"'


# ---------------------------------------------------------------- a store held alone

EXCLUSIVE_VFS = 'unix-excl'  # SQLite's: an exclusive lock on each file, its WAL index in memory
_HELD: dict[Path, int] = {}  # resolved site folders this process holds alone, and their opens
_OPEN: dict[Path, int] = {}  # resolved site folders this process has open the ordinary way
_HELD_LOCK = threading.Lock()


def _under(path: Path, roots: dict[Path, int]) -> bool:
    return any(root == path or root in path.parents for root in roots)


def held_alone(path: Path | str) -> bool:
    """Whether a file lies in a site folder this process holds alone (Store(exclusive=True))."""
    if not _HELD:
        return False
    return _under(Path(path).resolve(), _HELD)


def hold(folder: Path, exclusive: bool) -> None:
    """Count an open of a site folder in this process, in one mode or the other. The two never
    mix in one process: SQLite would keep a file's WAL index in shared memory for one
    connection and in this process's memory for another."""
    root = folder.resolve()
    with _HELD_LOCK:
        mine, other = (_HELD, _OPEN) if exclusive else (_OPEN, _HELD)
        if _under(root, other) or any(root in r.parents for r in other):
            mode = 'the ordinary way' if exclusive else 'with exclusive=True'
            raise ValueError(f'{folder} is open in this process {mode}: one mode per process')
        mine[root] = mine.get(root, 0) + 1


def release(folder: Path, exclusive: bool) -> bool:
    """The undoing of one `hold`: True when it was this process's last open of the folder."""
    root = folder.resolve()
    with _HELD_LOCK:
        mine = _HELD if exclusive else _OPEN
        if mine.get(root, 0) <= 1:
            mine.pop(root, None)
            return True
        mine[root] -= 1
        return False


def db_uri(path: Path | str, mode: str | None = None) -> str:
    """A SQLite URI for a file: its open mode, if given, and the VFS of a store held alone.

    In a store held alone a read opens the file read-write (and reads only): a read-only
    connection cannot take the exclusive lock, and the first one in the process to open a file
    in WAL mode would make and use a shared-memory file, the very thing the mode avoids.
    """
    alone = held_alone(path)
    if alone and mode == 'ro':
        mode = 'rw'
    params = []
    if mode is not None:
        params.append(f'mode={mode}')
    if alone:
        params.append(f'vfs={EXCLUSIVE_VFS}')
    uri = Path(path).resolve().as_uri()
    return f'{uri}?{"&".join(params)}' if params else uri


def connect(
    path: Path | str, *, busy_timeout: float = 30.0, uri: bool = False, wal: bool = True
) -> sqlite3.Connection:
    """Open a database in autocommit mode, WAL, with a busy timeout, and ts() registered."""
    if not uri and held_alone(path):
        path, uri = db_uri(path), True
    conn = sqlite3.connect(
        str(path), timeout=busy_timeout, isolation_level=None, uri=uri, check_same_thread=False
    )
    conn.execute(f'PRAGMA busy_timeout = {int(busy_timeout * 1000)}')
    if wal:
        conn.execute('PRAGMA journal_mode = WAL')
    register_functions(conn)
    return conn


@dataclass(frozen=True)
class Stamp:
    """index.db's format stamp: the highest format any writer has used, the lowest a reader
    must know, and the release that last raised it, and when."""

    format: int
    reads: int
    release: str
    stamped: str


def read_stamp(conn: sqlite3.Connection) -> Stamp | None:
    """The stamp in a connection's main database, or None if it has none (0.1.0a1, 0.1.0a2)."""
    try:
        row = conn.execute(
            'SELECT format, reads, release, stamped FROM main."_format" WHERE id = 1'
        ).fetchone()
    except sqlite3.OperationalError as error:
        if 'no such table' in str(error):
            return None
        raise
    return None if row is None else Stamp(*row)


def _release() -> str:
    from hypersqlite import __version__

    return __version__


def _refuse_open(path: Path | str, stamp: Stamp) -> None:
    """Raise if this release cannot read a store with this stamp."""
    if stamp.reads > KNOWN:
        raise FormatError(
            f'{path} is store format {stamp.format}, which a reader must know format '
            f'{stamp.reads} to read (stamped by hypersqlite {stamp.release}); hypersqlite '
            f'{_release()} knows store format {KNOWN} at most, and so does not open it: '
            f'use hypersqlite {stamp.release} or later'
        )


def write_refusal(path: Path | str, stamp: Stamp | None) -> str | None:
    """Why this release may not write a store with this stamp, or None if it may."""
    if stamp is None or stamp.format <= KNOWN:
        return None
    return (
        f'{path} is store format {stamp.format} (stamped by hypersqlite {stamp.release}); '
        f'hypersqlite {_release()} writes store format {KNOWN} at most, and so only reads this '
        f'store: write it with hypersqlite {stamp.release} or later'
    )


def raise_stamp(conn: sqlite3.Connection, fmt: int, reads: int, now: str) -> Stamp:
    """Raise the stamp to at least (fmt, reads) inside the caller's write transaction; never
    lower it. Returns the stamp as it stands after."""
    stamp = read_stamp(conn)
    if stamp is None:
        conn.execute(
            'INSERT INTO "_format" (id, format, reads, release, stamped) VALUES (1, ?, ?, ?, ?)',
            (fmt, reads, _release(), now),
        )
    elif stamp.format < fmt or stamp.reads < reads:
        conn.execute(
            'UPDATE "_format" SET format = max(format, ?), reads = max(reads, ?), release = ?, '
            'stamped = ? WHERE id = 1',
            (fmt, reads, _release(), now),
        )
    else:
        return stamp
    stamp = read_stamp(conn)
    assert stamp is not None
    return stamp


def open_index(path: Path, *, busy_timeout: float = 30.0, write: bool = True) -> sqlite3.Connection:
    """Open index.db, create the library tables if missing, and stamp it with this release's
    format if its stamp is lower (or missing), in one write transaction.

    A store this release cannot read is refused (FormatError). A store of a newer format
    that it can read is refused too when `write` is true; with `write` false, it is opened
    as it is, and nothing is written (the caller refuses writes: write_refusal).
    """
    conn = connect(path, busy_timeout=busy_timeout)
    try:
        stamp = read_stamp(conn)
        if stamp is not None:
            _refuse_open(path, stamp)
            refusal = write_refusal(path, stamp)
            if refusal is not None:
                if write:
                    raise FormatError(refusal)
                return conn
        with immediate(conn):
            stamp = read_stamp(conn)  # a newer release may have stamped it since the read
            if stamp is not None and (stamp.reads > KNOWN or stamp.format > KNOWN):
                conn.execute('ROLLBACK')
                _refuse_open(path, stamp)
                if write:
                    raise FormatError(write_refusal(path, stamp))
                return conn
            for statement in LIBRARY_TABLES:
                conn.execute(statement)
            _add_columns(conn, '_lease', (('due', 'TEXT'), ('error', 'TEXT')))
            _add_columns(conn, '_hyper', (('offload_after', 'TEXT'),))
            for (table,) in conn.execute('SELECT name FROM "_hyper"').fetchall():
                add_offloaded(conn, table)
            raise_stamp(conn, FORMAT, READS, _now())
    except BaseException:
        conn.close()
        raise
    return conn


def take_lease(conn: sqlite3.Connection, name: str, owner: str, expires: str) -> None:
    """Hold a lease (inside a transaction that found it free), keeping the row's other values."""
    conn.execute(
        'INSERT INTO "_lease" (name, owner, expires) VALUES (?, ?, ?) '
        'ON CONFLICT (name) DO UPDATE SET owner = excluded.owner, expires = excluded.expires',
        (name, owner, expires),
    )


GIVEN_BACK = '1970-01-01T00:00:00.000Z'  # a lease given back expired long ago, for any clock


def give_lease(conn: sqlite3.Connection, name: str, owner: str) -> None:
    """Give a lease back: free for every process whatever its clock, the row kept (inside a
    transaction)."""
    conn.execute(
        'UPDATE "_lease" SET owner = \'\', expires = ? WHERE name = ? AND owner = ?',
        (GIVEN_BACK, name, owner),
    )


def _add_columns(conn: sqlite3.Connection, table: str, columns: Sequence[tuple[str, str]]) -> None:
    """Add the columns a library table made by an older release lacks (inside a transaction).
    An added column is NULL on every row, and an older release passes over it."""
    have = {row[1] for row in conn.execute(f'PRAGMA table_info({quote(table)})')}
    for name, kind in columns:
        if name not in have:
            conn.execute(f'ALTER TABLE {quote(table)} ADD COLUMN {quote(name)} {kind}')


def add_offloaded(conn: sqlite3.Connection, table: str) -> None:
    """Give a tracking table made by an older release its `offloaded` column."""
    _add_columns(conn, table, (('offloaded', 'TEXT'),))


def guard_offloaded(conn: sqlite3.Connection, table: str) -> None:
    """Refuse, in index.db itself, a claim on an offloaded chunk and a change to its version.

    This library asks before it writes; an older release does not, and one with the chunk's
    file still open would write into a file that has lost its name, and be told it worked.
    Made with a table's first offloaded chunk (inside a transaction).
    """
    conn.execute(
        f'CREATE TRIGGER IF NOT EXISTS {quote(table + "_offloaded")} '
        f'BEFORE UPDATE OF dirty, version ON {quote(table)} '
        'WHEN OLD.offloaded IS NOT NULL AND NEW.offloaded IS NOT NULL '
        'AND (NEW.dirty > OLD.dirty OR NEW.version != OLD.version)\n'
        "BEGIN\n    SELECT RAISE(ABORT, 'the chunk is offloaded: it takes no write until it is "
        "restored (hypersqlite with offload, restore_chunk)');\nEND"
    )


def _now() -> str:
    return format_time(datetime.now(UTC))


@contextmanager
def immediate(conn: sqlite3.Connection) -> Iterator[sqlite3.Connection]:
    """A write transaction: BEGIN IMMEDIATE, COMMIT on exit, ROLLBACK on error.

    If the body ended the transaction itself (conn.commit(), a ROLLBACK), there is nothing
    left to end, and that is not an error.
    """
    conn.execute('BEGIN IMMEDIATE')
    try:
        yield conn
    except BaseException:
        if conn.in_transaction:
            conn.execute('ROLLBACK')
        raise
    if conn.in_transaction:
        conn.execute('COMMIT')


@dataclass(frozen=True)
class HyperInfo:
    """One row of _hyper."""

    name: str
    key: str
    rotation: Rotation
    stats: tuple[str, ...]  # the key first
    grace: float
    columnar_after: float | None  # build replicas ahead once the newest row is this old
    id_tolerance: float  # seconds a supplied id may lie from now when inserted
    schema_version: int
    ddl: tuple[str, ...]  # CREATE TABLE first, then CREATE INDEX
    created: str
    types: dict[str, str]  # declared type of each stats column
    offload_after: str | None = None  # which sealed chunks db.offload() takes (offload.Keep)


def load_hyper(conn: sqlite3.Connection, name: str) -> HyperInfo:
    """Read one hyper table's registration."""
    row = conn.execute(
        'SELECT name, key, rotation, stats, grace, columnar_after, schema_version, '
        'ddl, created, id_tolerance, offload_after FROM "_hyper" WHERE name = ?',
        (name,),
    ).fetchone()
    if row is None:
        raise KeyError(f'not a hyper table: {name!r}')
    stats = tuple(json.loads(row[3]))
    ddl = tuple(json.loads(row[7]))
    return HyperInfo(
        name=row[0],
        key=row[1],
        rotation=Rotation(row[2]),
        stats=stats,
        grace=row[4],
        columnar_after=row[5],
        id_tolerance=row[9],
        schema_version=row[6],
        ddl=ddl,
        created=row[8],
        types=declared_types(ddl[0], stats),
        offload_after=row[10],
    )


@lru_cache(maxsize=256)
def declared_types(create_table: str, columns: tuple[str, ...]) -> dict[str, str]:
    """Declared types of some columns, read by building the table in memory."""
    scratch = sqlite3.connect(':memory:')
    try:
        scratch.execute(create_table)
        name = scratch.execute("SELECT name FROM sqlite_schema WHERE type = 'table'").fetchone()[0]
        found = {
            row[1]: row[2].upper() for row in scratch.execute(f'PRAGMA table_info({quote(name)})')
        }
    finally:
        scratch.close()
    return {column: found[column] for column in columns}


@lru_cache(maxsize=256)
def key_index(create_table: str) -> str | None:
    """The name of the index SQLite makes for a table's primary key (None for a rowid alias,
    which is the table's own order), read by building the table in memory."""
    scratch = sqlite3.connect(':memory:')
    try:
        scratch.execute(create_table)
        name = scratch.execute("SELECT name FROM sqlite_schema WHERE type = 'table'").fetchone()[0]
        for row in scratch.execute(f'PRAGMA index_list({quote(name)})'):
            if row[3] == 'pk':
                return row[1]
    finally:
        scratch.close()
    return None


@dataclass(frozen=True)
class Column:
    """One column of a recorded CREATE TABLE."""

    name: str
    type: str  # declared type, upper case (STRICT: INT, INTEGER, REAL, TEXT, BLOB, ANY)
    notnull: bool  # declared NOT NULL (a STRICT primary key always is)


@lru_cache(maxsize=256)
def table_columns(create_table: str) -> tuple[Column, ...]:
    """Every column of a CREATE TABLE statement, in order, read by building it in memory."""
    scratch = sqlite3.connect(':memory:')
    try:
        scratch.execute(create_table)
        name = scratch.execute("SELECT name FROM sqlite_schema WHERE type = 'table'").fetchone()[0]
        return tuple(
            Column(row[1], row[2].upper(), bool(row[3]))
            for row in scratch.execute(f'PRAGMA table_info({quote(name)})')
        )
    finally:
        scratch.close()


def bound_columns(column: str) -> tuple[str, str, str]:
    """Names of the min, max, and null-count columns for a stats column."""
    return f'{column}_min', f'{column}_max', f'{column}_nulls'


REACH = 'reach'
ABOVE_EVERY_KEY = b'\xff' * 17  # sorts after every 16-byte key


def _reach_body(name: str, key: str) -> str:
    """Trigger body keeping `reach` after NEW's key bounds are written.

    `reach` is the largest key maximum of any chunk whose key minimum is at or before this
    one's: a running maximum in key-minimum order, so it never decreases along that order.
    Every chunk whose key range holds a key k then has reach >= k, and the first chunk with
    reach >= k (in reach order) starts the only stretch of key minimums that can hold k
    (Site._chunk_rows). Bounds that shrink leave reach too high, which keeps a chunk or two
    more and is never wrong.
    """
    table = quote(name)
    low, high = (quote(column) for column in bound_columns(key)[:2])
    return (
        f'UPDATE {table} SET {REACH} = max(NEW.{high}, coalesce(('
        f'SELECT p.{REACH} FROM {table} AS p WHERE p.{low} <= NEW.{low} AND p.id != NEW.id '
        f'AND p.{REACH} IS NOT NULL ORDER BY p.{low} DESC LIMIT 1), NEW.{high})) '
        f'WHERE id = NEW.id;\n'
        f'    UPDATE {table} SET {REACH} = NEW.{high} '
        f'WHERE {low} >= NEW.{low} AND id != NEW.id AND {REACH} < NEW.{high} '
        f'AND {low} < coalesce((SELECT s.{low} FROM {table} AS s WHERE s.{REACH} >= NEW.{high} '
        f'AND s.id != NEW.id ORDER BY s.{REACH}, s.{low} LIMIT 1), '
        f"X'{ABOVE_EVERY_KEY.hex()}');"
    )


def tracking_ddl(name: str, key: str, stats: Sequence[str], types: dict[str, str]) -> list[str]:
    """The CREATE statements for a tracking table, its indexes and its triggers.

    Besides the one-active index: the chunks every plan keeps (live or dirty) found by index,
    and a key lookup that stays logarithmic as chunks grow (an index on the key minimum, and
    `reach`, kept by triggers whenever key bounds are written).
    """
    columns = [
        'id BLOB PRIMARY KEY',
        "state TEXT NOT NULL CHECK (state IN ('active','closing','sealed'))",
        'version INTEGER NOT NULL DEFAULT 0',  # bumped by each write cycle on a sealed chunk
        'replica INTEGER',  # the version the kept Parquet replica was built from
        'dirty INTEGER NOT NULL DEFAULT 0',
        'rows INTEGER',
        'bytes INTEGER',
        'created TEXT NOT NULL',
        'closing TEXT',
        'sealed TEXT',
        'replicated TEXT',
        'offloaded TEXT',  # JSON: the objects that hold the chunk's rows, once they are only there
    ]
    for column in stats:
        low, high, nulls = bound_columns(column)
        kind = BOUND_TYPES.get(types[column], '')
        columns += [
            f'{quote(low)} {kind}'.rstrip(),
            f'{quote(high)} {kind}'.rstrip(),
            f'{quote(nulls)} INTEGER',
        ]
    columns.append(f'{REACH} {BOUND_TYPES.get(types[key], "")}'.rstrip())
    body = ',\n    '.join(columns)
    table = quote(name)
    low, high = (quote(column) for column in bound_columns(key)[:2])
    when = f'WHEN NEW.{low} IS NOT NULL AND NEW.{high} IS NOT NULL'
    reach = _reach_body(name, key)
    return [
        f'CREATE TABLE {table} (\n    {body})',
        f'CREATE UNIQUE INDEX {quote(name + "_one_active")} ON {table}(state) '
        "WHERE state = 'active'",
        f'CREATE INDEX {quote(name + "_live")} ON {table}(state) {LIVE_WHERE}',
        f'CREATE INDEX {quote(name + "_dirty")} ON {table}(dirty) {DIRTY_WHERE}',
        f'CREATE INDEX {quote(name + "_key")} ON {table}({low})',
        f'CREATE INDEX {quote(name + "_reach")} ON {table}({REACH}, {low}, id)',
        f'CREATE TRIGGER {quote(name + "_reach_insert")} AFTER INSERT ON {table} {when}\n'
        f'BEGIN\n    {reach}\nEND',
        f'CREATE TRIGGER {quote(name + "_reach_update")} AFTER UPDATE OF {low}, {high} '
        f'ON {table} {when}\nBEGIN\n    {reach}\nEND',
    ]


# The two kinds of chunk every plan keeps, each matched by its own partial index (the
# query's WHERE must repeat the index's for SQLite to use it).
LIVE_WHERE = "WHERE state IN ('active','closing')"
DIRTY_WHERE = 'WHERE dirty > 0'


def registration(info: HyperInfo) -> str:
    """A hyper table's registration as JSON, kept in every chunk's _meta for rebuild_index."""
    recorded = {
        'name': info.name,
        'key': info.key,
        'rotation': str(info.rotation),
        'stats': list(info.stats),
        'grace': info.grace,
        'columnar_after': info.columnar_after,
        'id_tolerance': info.id_tolerance,
        'schema_version': info.schema_version,
        'ddl': list(info.ddl),
        'created': info.created,
    }
    if info.offload_after is not None:
        recorded['offload_after'] = info.offload_after
    return json.dumps(recorded)
