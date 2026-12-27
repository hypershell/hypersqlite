# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0
# Provisional: the id guard and key uniqueness across chunks (a supplied id inserted again after
#   rotation), the update and write_chunk forms, and the maintenance pass and lease may change
#   with the interface rulings: supplied ids, update form, maintenance default (axes 4, 10, and
#   the supplied-id question). See interfaces/scenarios.md.

"""The engine facade: a site directory, its index, its hyper tables and their chunks."""

from __future__ import annotations

import json
import os
import re
import shutil
import socket
import sqlite3
import threading
import time
import uuid
import weakref
from bisect import bisect_left, bisect_right
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from contextlib import AbstractContextManager, closing, contextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import TracebackType
from typing import TYPE_CHECKING, Any, Self

import duckdb
from cmdkit.logging import Rotation
from cmdkit.types import TimeDelta

from hypersqlite.catalog import (
    ABOVE_EVERY_KEY,
    COLLATE,
    DIRTY_WHERE,
    KNOWN,
    LIVE_WHERE,
    OFFLOADED,
    REACH,
    SCHEMA_VERSION,
    HyperInfo,
    add_offloaded,
    bound_columns,
    connect,
    db_uri,
    declared_types,
    give_lease,
    guard_offloaded,
    held_alone,
    hold,
    immediate,
    load_hyper,
    open_index,
    quote,
    raise_stamp,
    read_stamp,
    registration,
    release,
    table_columns,
    take_lease,
    tracking_ddl,
    write_refusal,
)
from hypersqlite.chunk import (
    GUARD,
    Bounds,
    ChunkCache,
    ChunkConnection,
    chunk_path,
    chunk_uri,
    compute_bounds,
    creating,
    live_size,
    meta_state,
    open_chunk,
    read_bounds,
    reads_only,
    rebound,
    replica_path,
    replica_version,
    seal,
    second_names,
    update_refused,
)
from hypersqlite.errors import FormatError, HyperError, IdRangeError, OffloadError
from hypersqlite.guard import ReadConnection
from hypersqlite.ids import (
    MILLISECOND,
    IdMinter,
    KeyRun,
    as_blob,
    as_uuid,
    format_time,
    id_after,
    id_floor,
    id_time,
    new_id,
    parse_time,
    register_functions,
)
from hypersqlite.keep import Keep
from hypersqlite.maps import (
    MAP_GRACE,
    MAP_PREFIX,
    MAP_ROTATE,
    TOP,
    MapInfo,
    map_ddl,
    map_due,
    map_name,
    map_of,
    maps_of,
    mark_ddl,
    mark_name,
    report_name,
)
from hypersqlite.predicate import CANDIDATE, Col, Pred, bounds_sql, key_range, prune_sql, row_sql
from hypersqlite.remote import Offloaded, Remote, address_of_site, names
from hypersqlite.replica import convert, duckdb_connect, remove_database, snapshot
from hypersqlite.stub import (
    STATE,
    Stub,
    is_marker,
    is_stub,
    read_stub,
    replace_file,
    stub_of,
    write_marker,
    write_stub,
)

if TYPE_CHECKING:
    from hypersqlite.duck import DuckSession

__all__ = ['Site', 'Writer', 'ChunkRef', 'Plan', 'CheckReport', 'DropReport', 'Claim']

INDEX = 'index.db'
RETRIES = 10
ID_TOLERANCE = 300.0  # seconds: the default for how far from now an inserted id may lie
LEASE_TTL = 300.0  # seconds a maintenance lease lasts unless renewed
MAINTAIN_EVERY = 60.0  # seconds from the end of one pass to the next automatic one
STAGED = '.staged'  # the suffix of a file made whole before it takes a chunk's name
BACKUP_LEASE = 'backup'  # held by a running backup (hypersqlite.backup); gc waits
CACHE_SIZE = 32
# A connection whose commits are on disk when they return: the WAL synced at every commit, with
# F_FULLFSYNC on macOS (where a plain fsync leaves the drive's cache), checkpoints likewise.
DURABLE = (
    'PRAGMA synchronous = FULL',
    'PRAGMA fullfsync = ON',
    'PRAGMA checkpoint_fullfsync = ON',
)
HOST = socket.gethostname()

type Clock = Callable[[], datetime]
type Duration = str | float | timedelta
type Credentials = Callable[[], tuple[str, str]]  # an S3 target's access key and secret key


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
        f"INSERT OR IGNORE INTO {name} (id, state, created) VALUES (?, 'active', ?)",
        (new.bytes, stamp),
    )
    if added.rowcount != 1:
        raise HyperError(f'chunk {new} already exists in {table!r}')


def _size_successor(top: bytes, now: datetime) -> uuid.UUID:
    """The id for the chunk after a size-rotated one: fresh, and after every id it holds.

    Rows minted in the old chunk's last millisecond can sort after a fresh id at the same
    time; naming the new chunk after the largest keeps chunk ids in the order of their rows.
    """
    fresh = new_id(now)
    if fresh.bytes <= top:
        return id_after(top)
    return fresh


def _newest_key(conn: sqlite3.Connection, info: HyperInfo, chunk_id: uuid.UUID) -> bytes:
    """The floor of the keys a live chunk's next transaction mints: the newest key it holds,
    the floor its predecessor left it (`_set_floor`), or its own id, whichever is highest.

    Read under the chunk's write lock, it is at or above every key committed to the table
    before it (`_close`). A rotation names the next chunk above the old one's newest key
    where it can (a size rotation always, a schedule one when the keys kept to their time),
    and only otherwise records a floor in the new chunk's file.
    """
    (top,) = conn.execute(
        f'SELECT max(coalesce((SELECT max({quote(info.key)}) FROM main.{quote(info.name)}), '
        "x''), coalesce((SELECT value FROM main._meta WHERE key = 'floor'), x''), ?)",
        (chunk_id.bytes,),
    ).fetchone()
    return top


def _close(conn: sqlite3.Connection) -> None:
    """Inside the chunk's write transaction: close it to writers, step one of a rotation.

    A writer reads the chunk's own state under the same lock before it writes (Writer.insert),
    so once this commits no row lands in the chunk: its newest key is the floor of the next.
    """
    conn.execute("UPDATE _meta SET value = 'closing' WHERE key = 'state' AND value = 'active'")


def _reopen(conn: sqlite3.Connection) -> None:
    """Undo `_close` when the rotation it began is refused: index.db still names the chunk
    active (the caller holds index.db's lock), so writers may go on with it."""
    with immediate(conn):
        conn.execute("UPDATE _meta SET value = 'active' WHERE key = 'state' AND value = 'closing'")


def _closed_top(site: Site, info: HyperInfo, old: uuid.UUID) -> bytes | None:
    """Inside index.db's write transaction, which still names `old` active: the newest key of
    the old chunk once closed, or None if it is open again (a refused rotation reopened it,
    and only under this lock: `_register_next`). Read here, not where the chunk was closed: a
    chunk reopened and closed again in between may have taken rows since."""
    with site._chunk(info, old) as conn:
        if meta_state(conn) != 'closing':
            return None
        return _newest_key(conn, info, old)


def _register_next(
    site: Site,
    index: sqlite3.Connection,
    info: HyperInfo,
    old: uuid.UUID,
    new: uuid.UUID,
    top: bytes,
    stamp: str,
) -> None:
    """Step two of a rotation, inside index.db's write transaction on `index` (the caller's
    connection: another in this process would wait on it). The new chunk is refused if its id
    is registered (nothing is written into it), else made with `top` as its floor when its id
    is not above it, and swapped in. A refusal reopens the old chunk to writers, under this same
    lock, so a rotator waiting for the lock finds it open (`_closed_top`)."""
    try:
        (registered,) = index.execute(
            f'SELECT count(*) FROM {quote(info.name)} WHERE id = ?', (new.bytes,)
        )
        if registered[0]:
            raise HyperError(f'chunk {new} already exists in {info.name!r}')
        if top >= new.bytes:  # its id is not above every key: the floor goes in its file
            with site._chunk(info, new) as made:
                _set_floor(made, top)
        _swap_active(index, info.name, old.bytes, new, stamp)
    except BaseException:
        with site._chunk(info, old) as conn:
            _reopen(conn)
        raise


def _set_floor(conn: sqlite3.Connection, floor: bytes) -> None:
    """Record the floor of a new chunk's keys: its predecessor's newest key (never lowered)."""
    with immediate(conn):
        conn.execute(
            "INSERT INTO _meta (key, value) VALUES ('floor', ?) "
            'ON CONFLICT (key) DO UPDATE SET value = max(value, excluded.value)',
            (floor,),
        )


class _LeaseLost(Exception):  # noqa: N818 - internal signal, never escapes maintain()
    """The maintenance lease was taken over mid-pass."""


class _Stopped(Exception):  # noqa: N818 - internal signal, never escapes maintain()
    """A pass was asked to stop (its process is closing the store, or exiting)."""


class _Held:
    """A connection owned by one thread's locals: closed when they are collected (the thread
    ended), or by close(). sqlite3 connections cannot be weakly referenced; this can."""

    __slots__ = ('__weakref__', '_finalizer', 'conn')

    def __init__(self, conn: sqlite3.Connection) -> None:
        self.conn = conn
        self._finalizer = weakref.finalize(self, conn.close)

    def close(self) -> None:
        self._finalizer()


_INDEX_ON = re.compile(r'\bON\s+(?:"(?:[^"]|"")*"|\w+)\s*\(\s*("(?:[^"]|"")*"|\w+)', re.IGNORECASE)


def _leads(create_index: str, column: str) -> bool:
    """Whether a CREATE INDEX statement's first column is `column`."""
    found = _INDEX_ON.search(create_index)
    if found is None:
        return False
    name = found.group(1)
    if name.startswith('"'):
        name = name[1:-1].replace('""', '"')
    return name == column


def _belongs(meta: dict[str, Any], info: HyperInfo, chunk_id: uuid.UUID) -> bool:
    """Whether a chunk file's own metadata names this table, this chunk, and this registration.

    A file left by an earlier registration of the same name (make_hyper interrupted after its
    first chunk was renamed into place, then run again) names another `created`.
    """
    if meta.get('table') != info.name or meta.get('chunk') != str(chunk_id):
        return False
    try:
        return json.loads(meta['registration'])['created'] == info.created
    except KeyError, TypeError, ValueError:
        return False


def _refuse_chunk_format(path: Path, meta: dict[str, Any]) -> None:
    """Refuse a chunk file whose _meta says a newer release wrote it in a newer store format
    (a chunk with no `format`, as 0.1.0a1 and 0.1.0a2 make them, is format 1)."""
    found = meta.get('format', 1)
    if isinstance(found, int) and found > KNOWN:
        from hypersqlite import __version__

        raise FormatError(
            f'{path} is a chunk of store format {found}; hypersqlite {__version__} writes '
            f'store format {KNOWN} at most, and so does not register it: rebuild with a release '
            f'that knows format {found}'
        )


def _count(conn: sqlite3.Connection, info: HyperInfo) -> int:
    """A chunk's rows, counted (after a delete, for its tracking row)."""
    return conn.execute(f'SELECT count(*) FROM {quote(info.name)}').fetchone()[0]


def _arm(
    conn: sqlite3.Connection,
    info: HyperInfo,
    *,
    window: tuple[bytes, Callable[[], bytes]] | None = None,
    refuse: bool = False,
) -> None:
    """Arm the write guard on a chunk connection, inside the caller's transaction.

    Two TEMP triggers check every inserted key, and every changed key, in C: it must be a
    16-byte UUIDv7 blob, and either inside the window (at or after `low`, before what `high()`
    returns at that moment) or, with `refuse`, nothing is allowed at all (an update context:
    rows are changed in place, never added or re-keyed). Arming inside the transaction means a
    ROLLBACK also undoes it; after a COMMIT, `_disarm`.
    """
    key, name = quote(info.key), quote(info.name)
    low, high = window if window is not None else (None, lambda: None)
    conn.create_function('_hsq_high', 0, high)
    conn.execute(
        'CREATE TEMP TABLE IF NOT EXISTS _hsq_guard (armed INTEGER, refuse INTEGER, low BLOB)'
    )
    refused = (
        '(SELECT armed FROM temp._hsq_guard) AND ((SELECT refuse FROM temp._hsq_guard) '
        f"OR typeof(NEW.{key}) != 'blob' OR length(NEW.{key}) != 16 "
        f"OR substr(hex(NEW.{key}), 13, 1) != '7' "
        f'OR NEW.{key} < (SELECT low FROM temp._hsq_guard) OR NEW.{key} >= _hsq_high())'
    )
    conn.execute(
        f'CREATE TEMP TRIGGER IF NOT EXISTS _hsq_insert BEFORE INSERT ON main.{name} '
        f"WHEN {refused} BEGIN SELECT RAISE(ABORT, '{GUARD}'); END"
    )
    conn.execute(
        f'CREATE TEMP TRIGGER IF NOT EXISTS _hsq_rekey BEFORE UPDATE OF {key} ON main.{name} '
        f"WHEN NEW.{key} IS NOT OLD.{key} AND {refused} BEGIN SELECT RAISE(ABORT, '{GUARD}'); END"
    )
    row = (1, int(refuse), low)
    if conn.execute('UPDATE temp._hsq_guard SET armed = ?, refuse = ?, low = ?', row).rowcount == 0:
        conn.execute('INSERT INTO temp._hsq_guard VALUES (?, ?, ?)', row)


def _disarm(conn: sqlite3.Connection) -> None:
    """Take the write guard off (outside a transaction, after a COMMIT): its triggers go, as a
    trigger that never fires still costs every insert a statement journal (E35)."""
    try:
        conn.execute('UPDATE temp._hsq_guard SET armed = 0')
    except sqlite3.OperationalError:  # never armed on this connection, or the arming rolled back
        pass
    conn.execute('DROP TRIGGER IF EXISTS temp._hsq_insert')
    conn.execute('DROP TRIGGER IF EXISTS temp._hsq_rekey')


def _alive(host: str, pid: int) -> bool:
    """Whether a claim's owner may still be running. Another host's process: assume so."""
    if host != HOST:
        return True
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:  # exists, owned by someone else
        return True
    return True


@dataclass
class _Found:
    """A chunk file rebuild_index will register."""

    id: uuid.UUID
    state: str
    bounds: Bounds
    rows: int
    size: int
    top: bytes  # its newest key, floor or id: what a new active chunk's keys go above
    stub: Stub | None = None  # the file is a stub: the chunk is offloaded


@dataclass
class ChunkRef:
    """One chunk of a hyper table, as a plan returns it.

    `key_min` and `key_max` are the recorded bounds of the key (None while the chunk is live
    or dirty: its rows may lie anywhere). `version` counts write cycles on the sealed chunk;
    `replica` is the version its kept Parquet replica was built from, if any.
    """

    site: Site
    table: str
    id: uuid.UUID
    state: str
    dirty: int
    version: int
    replica: int | None
    key_min: bytes | None
    key_max: bytes | None
    reach: bytes | None = None  # set by walk() on sealed chunks: see Site.walk
    rows: int | None = None  # recorded when the chunk seals (None while live)
    offloaded: Offloaded | None = None  # the objects that hold its rows, once only they do

    @property
    def remote(self) -> bool:
        """Whether the chunk's rows are only in the backup target."""
        return self.offloaded is not None

    @property
    def path(self) -> Path:
        return chunk_path(self.site.path, self.table, self.id)

    @property
    def fresh(self) -> bool:
        """Whether the kept replica matches the chunk as it stands (sealed and clean)."""
        return (
            self.state == 'sealed'
            and not self.dirty
            and self.replica == self.version
            and self.offloaded is None  # its row keeps the version, and its file is a marker
        )

    def read(self) -> sqlite3.Connection:
        """A read-only SQLite connection to this chunk's .db; the caller closes it.

        index.db is attached read-only as idx, and ts() is registered, so the same query runs
        on any chunk. An offloaded chunk has no SQLite file here to read: OffloadError.
        """
        if self.remote:
            raise offloaded_error(self.table, [self.id], "SQLite's SQL cannot read it")
        self.site._ensure_file(self.table, self.id)
        conn = sqlite3.connect(
            chunk_uri(self.path, 'ro'),
            uri=True,
            timeout=self.site.busy_timeout,
            isolation_level=None,
            check_same_thread=False,
            factory=ReadConnection,
        )
        try:
            reads_only(conn, self.path)
            register_functions(conn)
            conn.execute('ATTACH DATABASE ? AS idx', (chunk_uri(self.site.path / INDEX, 'ro'),))
        except BaseException:
            conn.close()
            raise
        return conn


def offloaded_error(table: str, chunks: Sequence[uuid.UUID], why: str) -> OffloadError:
    """The refusal of a call that needs a chunk's own file, for chunks that are offloaded."""
    one = len(chunks) == 1
    return OffloadError(
        f'{table!r}: chunk{"" if one else "s"} {names(chunks)} {"is" if one else "are"} offloaded '
        f'to the backup target, and {why}: bring {"it" if one else "them"} back with '
        f'restore_chunk({table!r}, chunk), or `db restore-chunk {table} CHUNK`'
    )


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
    _considered: int | None = field(default=None, repr=False)

    @property
    def considered(self) -> int:
        """Every chunk of the table, counted when first asked: a count reads the whole
        tracking table, which a plan that keeps one chunk of 10^5 must not do (E20)."""
        found = self._considered
        if found is None:
            found = self._considered = self.site.index.execute(
                f'SELECT count(*) FROM {quote(self.table)}'
            ).fetchone()[0]
        return found

    @property
    def pruned(self) -> int:
        return self.considered - len(self.chunks)

    def where(self, dialect: str = 'sqlite') -> tuple[str, list[Any]]:
        """The predicate for the rows of each chunk, to AND the application's own onto."""
        return row_sql(self.predicate, dialect, key=self.key)

    def explain(self) -> str:
        """The predicate, the pruning SQL, and every chunk kept, as the plan saw them."""
        lines = [
            f'table: {self.table}',
            f'predicate: {self.predicate if self.predicate is not None else "(none)"}',
            f'prune: {"on" if self.prune else "off (test mode)"}',
            f'sql: {self.sql}',
            f'params: {self.params!r}',
            f'chunks: {self.considered} considered, {len(self.chunks)} kept, {self.pruned} pruned',
        ]
        for ref in self.chunks:
            if ref.offloaded is not None:
                copy = f'offloaded ({ref.offloaded.bytes:,} bytes in the target)'
            elif ref.replica is None:
                copy = 'no replica'
            elif ref.fresh:
                copy = f'replica v{ref.replica}'
            else:
                copy = f'replica v{ref.replica} (stale)'
            lines.append(f'  {ref.id} {ref.state:<8} v{ref.version} dirty={ref.dirty} {copy}')
        return '\n'.join(lines)


@dataclass
class DropReport:
    """What drop_before() did."""

    table: str
    dropped: list[uuid.UUID] = field(default_factory=list)  # unregistered whole
    trimmed: dict[uuid.UUID, int] = field(default_factory=dict)  # rows deleted, by chunk
    kept: list[uuid.UUID] = field(default_factory=list)  # offloaded, and holding newer rows too


@dataclass(frozen=True)
class Claim:
    """A write context holding a sealed chunk: one unit of its dirty count."""

    token: str
    chunk: uuid.UUID
    host: str
    pid: int
    started: str


@dataclass
class CheckReport:
    """What check() found."""

    table: str
    bad_bounds: list[tuple[uuid.UUID, str, str]] = field(default_factory=list)
    orphans: list[Path] = field(default_factory=list)
    dirty: list[uuid.UUID] = field(default_factory=list)  # dirty after any repair
    stale_claims: list[Claim] = field(default_factory=list)  # owners no longer running
    unclaimed: list[uuid.UUID] = field(default_factory=list)  # dirty beyond their claims
    missing: list[uuid.UUID] = field(default_factory=list)
    repaired: list[uuid.UUID] = field(default_factory=list)
    removed: list[Path] = field(default_factory=list)  # second names, under repair (_create)
    offloaded: int = 0  # chunks whose rows are only in the backup target
    unswapped: list[uuid.UUID] = field(default_factory=list)  # of those, waiting for gc's stub
    unstubbed: list[uuid.UUID] = field(default_factory=list)  # and with neither stub nor turn
    stubs: list[uuid.UUID] = field(default_factory=list)  # recorded local, their file a stub

    @property
    def ok(self) -> bool:
        return not (
            self.bad_bounds
            or self.orphans
            or self.dirty
            or self.stale_claims
            or self.unclaimed
            or self.missing
            or self.unstubbed
            or self.stubs
        )


class Writer:
    """Inserts into one hyper table's active chunk, rotating it by the table's policy.

    The chunk connection is borrowed from the site's per-thread cache on each use.
    """

    def __init__(self, site: Site, table: str) -> None:
        self.site = site
        self.table = table
        self.index = site.connect_index()
        self._finalizer = weakref.finalize(self, self.index.close)
        self.info: HyperInfo | None = None
        self.active: uuid.UUID | None = None
        self.created: datetime | None = None
        self.deadline: datetime | None = None
        self._version: int | None = None
        self._admit: tuple[tuple[bytes, Callable[[], bytes]], datetime]  # set by insert()
        # Every commit synced to the platform's storage before it returns (a map's pairs, which
        # must be safe on disk before the mark that vouches for them is set).
        self.durable = False

    def close(self) -> None:
        self._finalizer()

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

    def _rotate(self, *, force: bool = False) -> None:
        """Close the active chunk to writers, then register a new one: if still due (or, with
        `force`, at once), and unless another process got there first.

        Two steps, never one lock inside the other. Under the chunk's own write lock its state
        becomes closing, so no writer commits to it after (Writer.insert reads that state under
        the same lock). Then under index.db's lock, if the chunk is still closed, its newest key
        is read and the new chunk is made with that key as the floor of its own, and becomes
        active. A writer that finds the chunk closed while index.db still names it active (a
        rotation between its two steps, or one that died there) finishes the rotation itself
        (`force`). One that finds it open again (a refused rotation) leaves it to the caller.
        """
        now = self.site.clock()
        seen = self.active
        assert self.info is not None and seen is not None
        with self._chunk() as conn, immediate(conn):
            state = meta_state(conn)
            if state == 'sealed':  # sealed under us: index.db has moved on
                self._version = None
                return
            if state == 'active':
                if not force and not self._due(now):
                    return
                _close(conn)
        with immediate(self.index):
            info = load_hyper(self.index, self.table)
            row = self._active_row()
            version = self._data_version()
            if as_uuid(row[0]) != seen:  # another process registered the next chunk
                self._version = version
                self._adopt(info, row)
                return
            top = _closed_top(self.site, info, seen)
            if top is None:  # reopened by a refused rotation: write to it as before
                self._version = None
                return
            if info.rotation.schedule is not None:
                due = self.deadline is not None and now >= self.deadline
                new = id_floor(self._boundary(now) if due else now)  # not due: as rotate() does
            else:
                new = _size_successor(top, now)
            stamp = format_time(now)
            _register_next(self.site, self.index, info, seen, new, top, stamp)
        self._version = version
        self._adopt(info, (new.bytes, stamp))

    def rotate_due(self) -> bool:
        """Rotate the active chunk if its policy says so; True if this call rotated it."""
        self._refresh(force=True)
        if not self._due(self.site.clock()):
            return False
        seen = self.active
        self._rotate()
        return self.active != seen

    def _window(self, mint: KeyRun) -> tuple[bytes, Callable[[], bytes]]:
        """The id window for a batch starting now: from now - tolerance (fixed at the start)
        to the clock's now + tolerance (read each time a key is checked, so a long batch, or
        ids minted late in it, are never refused for being new). A key the batch minted is
        always inside: with the clock behind the table's newest key by more than the
        tolerance, keys are minted above that key, and the window reaches the last of them."""
        assert self.info is not None
        tolerance = timedelta(seconds=self.info.id_tolerance)
        clock = self.site.clock

        def high() -> bytes:
            bound = id_floor(clock() + tolerance + MILLISECOND).bytes
            last = mint.last
            return bound if last is None else max(bound, id_after(last).bytes)

        return id_floor(clock() - tolerance).bytes, high

    @contextmanager
    def insert(self, *, guard: bool = True) -> Iterator[sqlite3.Connection]:
        """The active chunk's connection inside BEGIN IMMEDIATE; commits on exit.

        Rows are routed by arrival: they land in the active chunk whatever their id. Every
        inserted or re-keyed id must be a UUIDv7 no further from now than the table's
        id_tolerance; one that is not raises IdRangeError, and nothing of the transaction is
        kept. `new_id()` is an SQL function on the connection, minting at the site's clock.

        With `guard` (raw SQL), a trigger checks every key the statements write. Without it the
        caller passes every key it writes to `admit` first, and the table has no trigger: a
        trigger makes SQLite journal each statement's pages to a temporary file, which costs a
        table with several indexes most of its insert rate (E35).
        """
        closed: uuid.UUID | None = None
        stuck = 0  # tries that found no new chunk: a chunk another writer closed is progress
        while stuck < RETRIES:
            self._refresh()
            if closed is not None and closed == self.active:  # a rotation did not finish
                self._rotate(force=True)
            elif self._due(self.site.clock()):
                self._rotate()
            assert self.info is not None
            with self._chunk() as conn:
                if self.durable:  # set outside a transaction, as SQLite requires
                    for pragma in DURABLE:
                        conn.execute(pragma)
                conn.execute('BEGIN IMMEDIATE')
                state = meta_state(conn)
                if state != 'active':  # closed or sealed under us since we last looked
                    conn.execute('ROLLBACK')
                    self._version = None
                    if state != 'closing' or self.active == closed:
                        stuck += 1
                    closed = self.active if state == 'closing' else None
                    continue
                started = self.site.clock()
                assert isinstance(conn, ChunkConnection) and self.active is not None
                mint = KeyRun(self.site.clock, _newest_key(conn, self.info, self.active))
                conn.mint = mint
                conn.create_function('new_id', 0, lambda mint=mint: mint().bytes)
                window = self._window(mint)
                self._admit = window, started
                if guard:
                    _arm(conn, self.info, window=window)
                try:
                    yield conn
                except sqlite3.IntegrityError as error:
                    if conn.in_transaction:
                        conn.execute('ROLLBACK')
                    if GUARD in str(error):
                        raise self._out_of_range(started) from error
                    raise
                except BaseException:
                    if conn.in_transaction:
                        conn.execute('ROLLBACK')
                    raise
                if conn.in_transaction:
                    conn.execute('COMMIT')
                if guard:
                    _disarm(conn)
                return
        raise HyperError(f'could not find a writable active chunk for {self.table!r}')

    def admit(self, keys: Iterable[uuid.UUID]) -> None:
        """Inside insert(guard=False): refuse, as the guard would, a key that is not a UUIDv7
        within the table's id tolerance of now (IdRangeError, and the caller writes nothing)."""
        (low, high), started = self._admit
        top = high()
        for key in keys:
            raw = key.bytes
            if (key.int >> 76) & 0xF != 7 or raw < low or raw >= top:
                raise self._out_of_range(started)

    def _out_of_range(self, started: datetime) -> IdRangeError:
        assert self.info is not None
        return IdRangeError(
            f'an id inserted into {self.table!r} is not a UUIDv7 within '
            f'{timedelta(seconds=self.info.id_tolerance)} of {format_time(started)} (rows are '
            f'routed by arrival: let the library mint ids)'
        )


def unregistered(
    path: Path, table: str, *, busy_timeout: float = 30.0, index: Path | None = None
) -> Path | None:
    """A chunk file in the site's `table` folder that names `table` in its _meta and holds a
    row, or None: a sign that index.db was lost, or a restore did not finish, since
    registering the table afresh would leave every such chunk out of it (`_belongs`). A file
    that holds no row, such as the first chunk of an earlier make_hyper of the same name that
    did not commit, loses nothing, as today; with `index` (an index.db holding `table` as an
    ordinary table), neither does one whose every key that table holds. Hidden names (a
    chunk being made) are passed over. Files are read newest first, and the first that holds
    a row the search counts ends it."""
    folder = path / table
    try:
        names = [
            entry.name
            for entry in os.scandir(folder)
            if entry.name.endswith('.db') and not entry.name.startswith('.')
        ]
    except FileNotFoundError, NotADirectoryError:
        return None
    for name in sorted(names, reverse=True):
        found = folder / name
        try:
            with closing(
                sqlite3.connect(chunk_uri(found, 'ro'), uri=True, timeout=busy_timeout)
            ) as conn:
                meta = dict(conn.execute('SELECT key, value FROM _meta').fetchall())
                if meta.get('table') != table:
                    continue
                if meta.get('state') == STATE:  # a stub: its rows are in the backup target
                    if meta.get('rows'):
                        return found
                    continue
                if index is None:
                    if conn.execute(f'SELECT 1 FROM {quote(table)} LIMIT 1').fetchone():
                        return found
                    continue
                if not conn.execute(f'SELECT 1 FROM {quote(table)} LIMIT 1').fetchone():
                    continue
                try:  # a row the ordinary table lacks, or no way to tell: counted
                    (key,) = conn.execute(
                        'SELECT name FROM pragma_table_info(?) WHERE pk > 0', (table,)
                    ).fetchone()
                    conn.execute('ATTACH DATABASE ? AS idx', (chunk_uri(index, 'ro'),))
                    extra = conn.execute(
                        f'SELECT 1 FROM main.{quote(table)} AS c WHERE NOT EXISTS (SELECT 1 '
                        f'FROM idx.{quote(table)} AS i WHERE i.{quote(key)} = c.{quote(key)}) '
                        f'LIMIT 1'
                    ).fetchone()
                except sqlite3.DatabaseError, TypeError, ValueError:
                    return found
                if extra:
                    return found
        except sqlite3.DatabaseError:
            continue
    return None


def unregistered_error(table: str, found: Path) -> HyperError:
    """The refusal for a table whose folder holds chunks index.db does not register."""
    return HyperError(
        f'{table!r}: {found.parent} holds chunks with rows, and index.db registers no '
        f'such table (index.db was lost, or a restore did not finish). Nothing was '
        f'registered. After a restore that did not finish, restore again into an empty '
        f'folder. Otherwise run `db rebuild {table}`, or rebuild_index({table!r}) on a '
        f'store opened with no models, for each hyper table, then open it as before.'
    )


OWNER = '.held'  # a site held alone: which process holds it, for the refusal's message


def _held_message(site: Path) -> str:
    """Why an open was refused: the holder its record names, or, with no record of a live one,
    a process that has the site open the ordinary way (it refuses a holder too)."""
    who = None
    try:
        owner = json.loads((site / OWNER).read_text())
        if _alive(owner['host'], int(owner['pid'])):
            who = f'process {owner["pid"]} on {owner["host"]}, since {owner["since"]}'
    except OSError, ValueError, KeyError, TypeError:
        pass
    if who is None:
        return (
            f'{site} is open in another process: exclusive=True needs every other process '
            'to close it first'
        )
    return (
        f'{site} is held by {who}: a site opened with exclusive=True admits one process, and '
        'any other is refused at once (close it there first)'
    )


def _claim(site: Path, busy_timeout: float) -> sqlite3.Connection:
    """Take index.db's exclusive lock for this process, or refuse at once; record the owner.

    A write takes the lock (unix-excl holds it from the first write until the last connection
    to the file in this process closes), so it is tried with no wait: a process that has the
    site open either way holds a lock that refuses it.
    """
    conn = sqlite3.connect(
        db_uri(site / INDEX), uri=True, timeout=0, isolation_level=None, check_same_thread=False
    )
    try:
        conn.execute('PRAGMA journal_mode = WAL')
        conn.execute('BEGIN IMMEDIATE')
        conn.execute('COMMIT')
    except sqlite3.OperationalError as error:
        conn.close()
        if 'locked' in str(error) or 'busy' in str(error):
            raise HyperError(_held_message(site)) from error
        raise
    try:
        conn.execute(f'PRAGMA busy_timeout = {int(busy_timeout * 1000)}')
        record = {'host': HOST, 'pid': os.getpid(), 'since': format_time(datetime.now(UTC))}
        staged = site / f'{OWNER}.{os.getpid()}'
        staged.write_text(json.dumps(record))
        staged.replace(site / OWNER)
    except BaseException:
        conn.close()
        raise
    return conn


def _refuse_if_held(site: Path) -> None:
    """Refuse at once a site another process holds alone. Its record says one may; a read with
    no wait says whether that process still holds the lock. A record left by one that was
    killed is passed by, never removed here: a new holder may have written it since the read,
    and replaces it in any case. With no record, the site is opened as always."""
    if not (site / OWNER).exists() or not (site / INDEX).exists():
        return
    try:
        with closing(sqlite3.connect(site / INDEX, timeout=0, isolation_level=None)) as conn:
            conn.execute('PRAGMA schema_version').fetchone()
    except sqlite3.OperationalError as error:
        if 'locked' in str(error) or 'busy' in str(error):
            raise HyperError(_held_message(site)) from error
        raise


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
        use_extension: bool = True,
        exclusive: bool = False,
        holder: sqlite3.Connection | None = None,
        refusal: str | None = None,
        credentials: Credentials | None = None,
    ) -> None:
        self.path = path
        self.credentials = credentials  # the reader's keys for an S3 target (hypersqlite.remote)
        self.remote = Remote(self)  # the way to offloaded chunks
        self.refusal = refusal  # why this release may not write the site, if it may not
        if refusal is not None:
            index.execute('PRAGMA query_only = ON')
        self.exclusive = exclusive
        self._holder = holder  # held alone: the connection that keeps index.db's lock
        self._released = False
        self.busy_timeout = busy_timeout
        self.extension_directory = extension_directory
        self.use_extension = use_extension
        self.clock = clock
        self._writers: weakref.WeakSet[Writer] = weakref.WeakSet()
        self._chunks = ChunkCache(cache_size, busy_timeout=busy_timeout)
        self._duck: duckdb.DuckDBPyConnection | None = None
        self._duck_lock = threading.Lock()
        self.duckdb_threads: int | None = None  # a typed store sets its `workers` here
        self._duck_temp = path / f'.duckdb-{os.getpid()}-{uuid.uuid4().hex[:8]}'
        # One index.db connection per thread: SQLite connections are not safe to share for
        # transactions, and refreshes and parallel reads run in threads.
        self._local = threading.local()
        self._indexes: weakref.WeakSet[_Held] = weakref.WeakSet()
        self._indexes_lock = threading.Lock()
        self._local.index = self._hold(index)
        self.routes: dict[uuid.UUID, str] = {}  # the conversion route of each replica built
        self.new_id = IdMinter(clock)  # keys for new rows, at the site's clock
        self._owner = f'{HOST}:{os.getpid()}:{uuid.uuid4().hex[:12]}'  # for leases
        self._heartbeat: tuple[str, float, datetime] | None = None  # (lease, ttl s, renewed)
        self.stop: threading.Event | None = None  # set: a pass stops at its next beat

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
        use_extension: bool = True,
        exclusive: bool = False,
        credentials: Credentials | None = None,
    ) -> Self:
        """Open a site directory, creating it if allowed.

        `cache_size` bounds the open chunk write connections kept per thread.
        `extension_directory` is where DuckDB finds its sqlite extension, which converts
        snapshots to Parquet; without it (or with `use_extension=False`) rows stream through
        Python instead (E10). Nothing is ever installed. `credentials` returns the keys an
        offloaded chunk's S3 target is read with (hypersqlite.remote), asked for when one is.

        `exclusive` holds the site for this process alone until it closes: every file is
        opened with SQLite's unix-excl VFS, which takes an exclusive lock on it and keeps its
        WAL index in this process's memory, so no shared memory is used. Another process that
        opens the site, either way, is refused at once (HyperError) and never waits.
        """
        site = Path(path)
        if create:
            site.mkdir(parents=True, exist_ok=True)
        elif not (site / INDEX).exists():
            raise FileNotFoundError(f'no site at {site}')
        hold(site, exclusive)
        holder = None
        try:
            if exclusive:
                holder = _claim(site, busy_timeout)
            else:
                _refuse_if_held(site)
            index = open_index(site / INDEX, busy_timeout=busy_timeout, write=False)
            refusal = write_refusal(site, read_stamp(index))
        except BaseException:
            if holder is not None:
                holder.close()
                (site / OWNER).unlink(missing_ok=True)
            release(site, exclusive)
            raise
        return cls(
            site,
            index,
            busy_timeout=busy_timeout,
            extension_directory=None if extension_directory is None else Path(extension_directory),
            clock=clock or _utc_now,
            cache_size=cache_size,
            use_extension=use_extension,
            exclusive=exclusive,
            holder=holder,
            refusal=refusal,
            credentials=credentials,
        )

    def writes(self) -> None:
        """Raise FormatError if this release may not write the site: its format stamp is
        newer than the format this release writes (it still reads it)."""
        if self.refusal is not None:
            raise FormatError(self.refusal)

    def connect_index(self) -> sqlite3.Connection:
        """A new connection to index.db; one that cannot write if the site's format refuses
        this release's writes (a backstop for a write path that does not ask first)."""
        conn = connect(self.path / INDEX, busy_timeout=self.busy_timeout)
        if self.refusal is not None:
            conn.execute('PRAGMA query_only = ON')
        return conn

    def _hold(self, conn: sqlite3.Connection) -> _Held:
        held = _Held(conn)
        with self._indexes_lock:
            self._indexes.add(held)
        return held

    @property
    def index(self) -> sqlite3.Connection:
        """This thread's connection to index.db (closed when the thread's locals go)."""
        held = getattr(self._local, 'index', None)
        if held is None:
            held = self._local.index = self._hold(self.connect_index())
        return held.conn

    def close(self) -> None:
        for writer in list(self._writers):
            writer.close()
        self._writers.clear()
        self._chunks.close()
        self.remote.close()
        with self._duck_lock:
            if self._duck is not None:
                self._duck.close()
                self._duck = None
        shutil.rmtree(self._duck_temp, ignore_errors=True)
        with self._indexes_lock:
            indexes, self._indexes = list(self._indexes), weakref.WeakSet()
        for held in indexes:
            held.close()
        self._local = threading.local()
        if not self._released:
            self._released = True
            last = release(self.path, self.exclusive)
            if self._holder is not None:
                if last:  # another open of the site in this process still holds it
                    (self.path / OWNER).unlink(missing_ok=True)
                self._holder.close()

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

    def adopt(self, table: str) -> None:
        """Give a hyper table its `offloaded` column where it has none: one made by an older
        release after this site was opened (open_index gives every other its own)."""
        columns = {row[1] for row in self.index.execute(f'PRAGMA table_info({quote(table)})')}
        if 'dirty' not in columns or 'offloaded' in columns or self.refusal is not None:
            return
        with immediate(self.index):
            if self.index.execute('SELECT 1 FROM "_hyper" WHERE name = ?', (table,)).fetchone():
                add_offloaded(self.index, table)

    def info(self, table: str) -> HyperInfo:
        """A hyper table's registration."""
        return load_hyper(self.index, table)

    def _duckdb(self) -> duckdb.DuckDBPyConnection:
        """A DuckDB cursor: the one way this library reaches DuckDB.

        All cursors share one in-memory connection, made offline (no extension installs or
        autoloads), with a private spill directory. DuckDB opens Parquet files, its own
        temporary files, and private snapshots no stdlib connection holds; never a chunk's
        .db (E2). The caller closes the cursor.
        """
        with self._duck_lock:
            if self._duck is None:
                self._duck = duckdb_connect(
                    self.extension_directory, self._duck_temp, threads=self.duckdb_threads
                )
            return self._duck.cursor()

    def _chunk(
        self, info: HyperInfo, chunk_id: uuid.UUID, *, sealed: bool = False
    ) -> AbstractContextManager[sqlite3.Connection]:
        """Borrow this thread's cached write connection to a chunk. `sealed`: one whose file may
        have been replaced since (offloaded, then brought back), so the connection is checked."""
        path = chunk_path(self.path, info.name, chunk_id)
        return self._chunks.use(path, info, chunk_id, check=sealed)

    def _open_chunk(self, info: HyperInfo, chunk_id: uuid.UUID) -> sqlite3.Connection:
        return open_chunk(
            chunk_path(self.path, info.name, chunk_id),
            info,
            chunk_id,
            busy_timeout=self.busy_timeout,
        )

    def _ensure_file(self, table: str, chunk_id: uuid.UUID) -> None:
        """Create an empty chunk's file (a catalog row with no file yet is an empty chunk). A
        sealed chunk recorded with rows is not empty: with no file, its read raises."""
        if not chunk_path(self.path, table, chunk_id).exists():
            row = self.index.execute(
                f'SELECT state, rows, offloaded FROM {quote(table)} WHERE id = ?', (chunk_id.bytes,)
            ).fetchone()
            if row is None:
                raise KeyError(f'no chunk {chunk_id} in {table!r}')
            if row[2] is not None:
                raise offloaded_error(table, [chunk_id], 'this call reads its file')
            if row[0] == 'sealed' and row[1]:
                raise HyperError(
                    f'{table!r}: the file of chunk {chunk_id} is gone, and it held {row[1]:,} rows '
                    '(`db check` lists such chunks; a backup holds them)'
                )
            self._open_chunk(self.info(table), chunk_id).close()

    def _chunk_row(self, table: str, chunk_id: uuid.UUID) -> tuple[str, int, int, int | None]:
        """A chunk's state, dirty count, version and replica version."""
        row = self.index.execute(
            f'SELECT state, dirty, version, replica FROM {quote(table)} WHERE id = ?',
            (chunk_id.bytes,),
        ).fetchone()
        if row is None:
            raise KeyError(f'no chunk {chunk_id} in {table!r}')
        return row

    def _defer(self, relative: str, now: datetime, grace: float) -> None:
        """Inside an index transaction: queue a file for deletion once grace has passed."""
        self.index.execute(
            'INSERT OR REPLACE INTO "_deferred" (path, after) VALUES (?, ?)',
            (relative, format_time(now + timedelta(seconds=grace))),
        )

    # ---------------------------------------------------------------- make_hyper

    def unregistered(self, table: str) -> Path | None:
        """A chunk file in `table`'s folder whose rows index.db does not hold (`unregistered`),
        or None. Asked only where index.db registers no hyper table of that name. Where
        index.db holds `table` as an ordinary table, a file whose every row it holds too is the
        copy of an earlier make_hyper that did not commit, and loses nothing, as today."""
        ordinary = self.index.execute(
            "SELECT 1 FROM pragma_table_list WHERE schema = 'main' AND type = 'table' AND name = ?",
            (table,),
        ).fetchone()
        return unregistered(
            self.path, table, busy_timeout=self.busy_timeout,
            index=self.path / INDEX if ordinary else None,
        )  # fmt: skip

    def refuse_unregistered(self, table: str) -> None:
        """Raise HyperError, naming `db rebuild`, if `table`'s folder holds chunks with rows
        that index.db does not register (`unregistered`)."""
        found = self.unregistered(table)
        if found is not None:
            raise unregistered_error(table, found)

    def make_hyper(
        self,
        table: str,
        *,
        rotation: Rotation | str | int,
        stats: Iterable[str] = (),
        key: str = 'id',
        grace: Duration = '60s',
        columnar_after: Duration | None = None,
        offload_after: Duration | None = None,
        id_tolerance: Duration = ID_TOLERANCE,
        maps: Mapping[str, Rotation | str | int] | None = None,
    ) -> HyperInfo:
        """Turn an ordinary STRICT table in index.db into a hyper table.

        Stats are opt-in: the key always carries them, other columns only when named.
        `columnar_after` builds a sealed chunk's replica ahead of time once its newest row is
        that old (None: replicas are built only when a session needs them). `offload_after` says
        which sealed chunks `offload` may move to the backup target (hypersqlite.offload): those
        whose newest row is that old, or with '24 chunks' all but the newest 24. It moves nothing
        by itself, and needs `columnar_after`. `id_tolerance` is
        how far from now an inserted id may lie (default five minutes). `maps` names columns to
        keep a map for (hypersqlite.maps), each with its map's rotation: each column needs an
        index of its own, and the maps are made in the same transaction as the table.
        """
        self.writes()
        if not re.fullmatch(r'[A-Za-z][A-Za-z0-9_]*', table):
            raise ValueError(f'hyper table names are letters, digits and _: {table!r}')
        self.refuse_unregistered(table)
        made: list[Path] = []
        try:
            with immediate(self.index):
                info = self._make_hyper(
                    table,
                    rotation=rotation,
                    stats=stats,
                    key=key,
                    grace=grace,
                    columnar_after=columnar_after,
                    offload_after=offload_after,
                    id_tolerance=id_tolerance,
                    made=made,
                )
                for column, map_rotation in (maps or {}).items():
                    self._make_map(info, column, map_rotation, made)
        except BaseException:  # nothing registered: leave no chunk file behind
            for path in made:
                remove_database(path)
            raise
        return info

    def _make_hyper(
        self,
        table: str,
        *,
        rotation: Rotation | str | int,
        stats: Iterable[str],
        key: str,
        grace: Duration,
        columnar_after: Duration | None,
        id_tolerance: Duration,
        made: list[Path],
        offload_after: Duration | None = None,
        copy: bool = True,
    ) -> HyperInfo:
        """make_hyper's work, inside the caller's index transaction; the files it makes go in
        `made`, for the caller to remove if the transaction does not commit. `copy=False`: a
        table made in this transaction, so empty, and not yet visible to another connection."""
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
        if COLLATE.search(create) and any(types[column] == 'TEXT' for column in chosen):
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
        warm = None if columnar_after is None else _seconds(columnar_after)
        info = HyperInfo(
            name=table,
            key=key,
            rotation=rotation,
            stats=tuple(chosen),
            grace=_seconds(grace),
            columnar_after=warm,
            offload_after=Keep.checked(offload_after, warm, table),
            id_tolerance=_seconds(id_tolerance),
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
        # The index write lock is held from the copy to the swap, so no row lands in between.
        made += [temp, final]
        with closing(open_chunk(temp, info, chunk_id, busy_timeout=self.busy_timeout)) as conn:
            if copy:
                source = self.path / INDEX
                conn.execute(
                    'ATTACH DATABASE ? AS src',
                    (db_uri(source) if held_alone(source) else str(source),),
                )
                # Plain BEGIN: IMMEDIATE would also lock src, which idx already holds.
                conn.execute('BEGIN')
                conn.execute(f'INSERT INTO main.{name} SELECT * FROM src.{name}')
                conn.execute('COMMIT')
                conn.execute('DETACH DATABASE src')
        os.replace(temp, final)
        idx.execute(
            'INSERT INTO "_hyper" (name, key, rotation, stats, grace, columnar_after, '
            'id_tolerance, schema_version, ddl, created, offload_after) '
            'VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)',
            (
                table,
                key,
                str(rotation),
                json.dumps(list(chosen)),
                info.grace,
                info.columnar_after,
                info.id_tolerance,
                SCHEMA_VERSION,
                json.dumps(list(info.ddl)),
                info.created,
                info.offload_after,
            ),
        )
        idx.execute(f'DROP TABLE {name}')
        for statement in tracking_ddl(table, key, chosen, types):
            idx.execute(statement)
        idx.execute(
            f"INSERT INTO {name} (id, state, created) VALUES (?, 'active', ?)",
            (chunk_id.bytes, info.created),
        )
        return info

    def _make_map(
        self, info: HyperInfo, column: str, rotation: Rotation | str | int, made: list[Path]
    ) -> MapInfo:
        """Inside the caller's index transaction: a map of one column of a hyper table (its own
        hyper table, a row of _map, and the mark's column on the table's tracking rows)."""
        found = {c.name: c for c in table_columns(info.ddl[0])}
        if column not in found:
            raise ValueError(f'no such column in {info.name!r}: {column!r}')
        if column == info.key:
            raise ValueError(f'the key of {info.name!r} is not mapped: its bounds prune')
        if found[column].type not in ('BLOB', 'TEXT', 'INTEGER', 'INT'):
            raise ValueError(f'{info.name}.{column} is {found[column].type}: not mapped')
        if found[column].type == 'TEXT' and COLLATE.search(info.ddl[0]):
            raise ValueError(f'{info.name}.{column}: TEXT with a collation is not mapped yet')
        if not any(_leads(statement, column) for statement in info.ddl[1:]):
            raise ValueError(f'{info.name}.{column} needs an index of its own to be mapped')
        m = MapInfo(map_name(info.name, column), info.name, column, mark_name(column))
        taken = self.index.execute('SELECT tbl, col FROM "_map" WHERE map = ?', (m.map,))
        if (row := taken.fetchone()) is not None or self.index.execute(
            'SELECT 1 FROM "_hyper" WHERE name = ?', (m.map,)
        ).fetchone():
            owner = f'the map of {row[0]}.{row[1]}' if row else 'a hyper table'
            raise HyperError(f"{info.name}.{column}: its map's name {m.map!r} is {owner}'s")
        for statement in map_ddl(m.map, found[column].type):
            self.index.execute(statement)
        self._make_hyper(
            m.map,
            rotation=rotation,
            stats=[TOP],
            key='id',
            grace=MAP_GRACE,
            columnar_after=None,
            id_tolerance=ID_TOLERANCE,
            made=made,
            copy=False,
        )
        for statement in mark_ddl(self.index, info.name, m.mark):
            self.index.execute(statement)
        self.index.execute(
            'INSERT INTO "_map" (map, tbl, col, mark) VALUES (?, ?, ?, ?)',
            (m.map, m.table, m.column, m.mark),
        )
        return m

    def set_rotation(self, table: str, rotation: Rotation | str | int) -> None:
        """Change a hyper table's policy; it governs only when the next rotation happens."""
        self.writes()
        rotation = rotation if isinstance(rotation, Rotation) else Rotation(rotation)
        with immediate(self.index):
            self.index.execute(
                'UPDATE "_hyper" SET rotation = ? WHERE name = ?', (str(rotation), table)
            )

    def set_columnar_after(self, table: str, age: Duration | None) -> None:
        """Change when replicas are built ahead of time (None: only on demand). Refused where it
        would leave `offload_after` with no replicas to offload by."""
        self.writes()
        warm = None if age is None else _seconds(age)
        with immediate(self.index):
            Keep.checked(load_hyper(self.index, table).offload_after, warm, table)
            self.index.execute(
                'UPDATE "_hyper" SET columnar_after = ? WHERE name = ?', (warm, table)
            )

    def set_offload_after(self, table: str, keep: Duration | None) -> None:
        """Change which sealed chunks `offload` may move to the backup target (None: none). It
        moves nothing, and brings nothing back."""
        self.writes()
        with immediate(self.index):
            info = load_hyper(self.index, table)
            if table.startswith(MAP_PREFIX):
                raise ValueError(f'{table!r} is a map, and is never offloaded')
            self.index.execute(
                'UPDATE "_hyper" SET offload_after = ? WHERE name = ?',
                (Keep.checked(keep, info.columnar_after, table), table),
            )

    def set_id_tolerance(self, table: str, tolerance: Duration) -> None:
        """Change how far from now an inserted id may lie."""
        self.writes()
        with immediate(self.index):
            self.index.execute(
                'UPDATE "_hyper" SET id_tolerance = ? WHERE name = ?', (_seconds(tolerance), table)
            )

    # ---------------------------------------------------------------- writing

    def writer(self, table: str) -> Writer:
        """A writer for a hyper table (meant to be one per process and table)."""
        self.writes()
        self.info(table)
        writer = Writer(self, table)
        self._writers.add(writer)  # closed with the site, or when no one holds it
        return writer

    def rotate(self, table: str) -> uuid.UUID:
        """Rotate the active chunk now, whatever the policy; returns the new chunk's id.

        Same transaction as a policy rotation: the active chunk becomes closing (sealed once
        grace has passed) and a new one becomes active. A size-rotated table gets a fresh id.
        A schedule-rotated table names the new chunk id_floor(now): an off-schedule boundary,
        after which the schedule carries on from the next scheduled time.

        The old chunk is closed to writers under its own lock first, as a policy rotation
        does (Writer._rotate), so every key the new chunk takes is above every key the old one
        holds. If another process registers a new chunk in between, that one is returned.
        """
        self.writes()
        for _ in range(RETRIES):
            now = self.clock()
            stamp = format_time(now)
            info = self.info(table)
            (old,) = self._active(table)
            with self._chunk(info, as_uuid(old)) as conn, immediate(conn):
                _close(conn)
            with immediate(self.index):
                info = load_hyper(self.index, table)
                (active,) = self._active(table)
                if active != old:
                    return as_uuid(active)
                top = _closed_top(self, info, as_uuid(old))
                if top is None:  # reopened by another's refused rotation: close it again
                    continue
                if info.rotation.schedule is not None:
                    new = id_floor(now)
                else:
                    new = _size_successor(top, now)
                _register_next(self, self.index, info, as_uuid(old), new, top, stamp)
            return new
        raise HyperError(f'could not rotate {table!r}: its active chunk kept being reopened')

    def _active(self, table: str) -> tuple[bytes]:
        row = self.index.execute(f"SELECT id FROM {quote(table)} WHERE state = 'active'").fetchone()
        if row is None:
            raise HyperError(f'hyper table {table!r} has no active chunk')
        return row

    def rotate_due(self, table: str) -> bool:
        """Rotate the active chunk if its policy says it is due, with or without a writer.

        A schedule table that receives no inserts never rotates on the insert path; this is
        how maintenance moves it on. True if this call rotated.
        """
        writer = Writer(self, table)
        try:
            return writer.rotate_due()
        finally:
            writer.close()

    @contextmanager
    def update(self, table: str, row_id: uuid.UUID | bytes | str) -> Iterator[sqlite3.Connection]:
        """A write connection on the chunk holding a row, inside a transaction."""
        self.writes()
        info = self.info(table)
        key = as_blob(row_id)
        columns = self._ref_columns(info)
        candidates = [
            self._ref(table, row)
            for row in self._chunk_rows(info, Col(info.key) == key, columns)[2][::-1]
        ]  # newest first
        for ref in candidates:
            chunk_id = ref.id
            if ref.remote or not ref.path.exists():
                continue
            with self._chunk(info, chunk_id, sealed=True) as conn:
                hit = conn.execute(
                    f'SELECT 1 FROM {quote(table)} WHERE {quote(info.key)} = ?', (key,)
                ).fetchone()
            if hit:
                break
        else:
            away = [ref for ref in candidates if ref.remote]
            if held := self.remote.holding(info, away, [key]):
                raise offloaded_error(table, held, 'its rows cannot be changed there')
            raise KeyError(f'no row {as_uuid(key)} in {table!r}')
        try:
            with self.write_chunk(table, chunk_id, guard=True) as conn:
                yield conn
        except sqlite3.IntegrityError as error:  # a cursor the caller made itself
            if GUARD in str(error):
                raise update_refused(table) from error
            raise

    @contextmanager
    def write_chunk(
        self,
        table: str,
        chunk_id: uuid.UUID | bytes | str,
        *,
        guard: bool = False,
        recount: bool = False,
    ) -> Iterator[sqlite3.Connection]:
        """A write connection on one chunk inside a transaction, under one dirty cycle.

        The raw path: rows inserted here land in this chunk, whatever it is (tests and repair
        tools use it). With `guard`, inserts and key changes are refused, as in update(). With
        `recount` (a delete), a closing or sealed chunk's recorded rows are counted again when
        its claim is released, so routing and budgets read the rows that are left.
        """
        self.writes()
        info = self.info(table)
        chunk_id = as_uuid(chunk_id)
        for _ in range(RETRIES):
            state, *_ = self._chunk_row(table, chunk_id)
            if state != 'active':
                break
            with self._chunk(info, chunk_id) as conn:
                conn.execute('BEGIN IMMEDIATE')
                if meta_state(conn) == 'sealed':  # sealed since we read the catalog: again
                    conn.execute('ROLLBACK')
                    continue
                if guard:
                    _arm(conn, info, refuse=True)
                try:  # the active chunk: no bounds to keep yet
                    yield conn
                except BaseException:
                    if conn.in_transaction:
                        conn.execute('ROLLBACK')
                    raise
                if conn.in_transaction:
                    conn.execute('COMMIT')
                if guard:
                    _disarm(conn)
                return
        yield from self._dirty_cycle(info, chunk_id, guard=guard, recount=recount)

    def _dirty_cycle(
        self, info: HyperInfo, chunk_id: uuid.UUID, *, guard: bool = False, recount: bool = False
    ) -> Iterator[sqlite3.Connection]:
        """Write to a closing or sealed chunk under a claim.

        Claim (dirty + 1, a _claim row with this process as owner), write, then release: copy
        the chunk's _bounds into the tracking row, dirty - 1, drop the claim, version + 1. The
        version is bumped whether or not the write committed (the body may have committed on
        its own, with conn.commit()): a needless replica rebuild is cheap, a stale replica
        read as fresh is wrong. If the release fails (index.db busy, an interrupt), it is tried
        once more with the bounds read afresh from the file; if that fails too, the claim and
        the dirty count stay (every plan keeps the chunk) until check(repair=True) finds this
        process gone.
        """
        name = quote(info.name)
        token = uuid.uuid4().hex
        with immediate(self.index):
            marked = self.index.execute(
                f'UPDATE {name} SET dirty = dirty + 1 WHERE id = ? AND offloaded IS NULL',
                (chunk_id.bytes,),
            )
            if marked.rowcount != 1:
                if self.index.execute(
                    f'SELECT 1 FROM {name} WHERE id = ?', (chunk_id.bytes,)
                ).fetchone():
                    raise offloaded_error(info.name, [chunk_id], 'its rows cannot be changed there')
                raise KeyError(f'chunk {chunk_id} is no longer registered in {info.name!r}')
            self.index.execute(
                'INSERT INTO "_claim" (token, tbl, chunk, host, pid, started) '
                'VALUES (?, ?, ?, ?, ?, ?)',
                (token, info.name, chunk_id.bytes, HOST, os.getpid(), format_time(self.clock())),
            )
        released = written = False
        try:
            with self._chunk(info, chunk_id, sealed=True) as conn:
                try:
                    with immediate(conn):
                        if guard:
                            _arm(conn, info, refuse=True)
                        yield conn
                    written = True
                    if guard:
                        _disarm(conn)
                finally:
                    with immediate(self.index):
                        # Read _bounds (and the rows) under the index lock, so the last writer
                        # copies the widest bounds and the latest count.
                        rows = _count(conn, info) if recount else None
                        self._release(info, chunk_id, token, read_bounds(conn), rows=rows)
                    released = True
        except Exception:
            # A failed release after a good write: report nothing if the second try lands.
            if (
                released
                or not self._release_again(info, chunk_id, token, recount=recount)
                or not written
            ):
                raise
        except BaseException:
            if not released:
                self._release_again(info, chunk_id, token, recount=recount)
            raise

    def _release_again(
        self, info: HyperInfo, chunk_id: uuid.UUID, token: str, *, recount: bool = False
    ) -> bool:
        """Release a claim whose first release failed, with bounds read from the file."""
        try:
            path = chunk_path(self.path, info.name, chunk_id)
            with closing(
                sqlite3.connect(chunk_uri(path, 'ro'), uri=True, timeout=self.busy_timeout)
            ) as conn:
                bounds = read_bounds(conn)
                rows = _count(conn, info) if recount else None
            with immediate(self.index):
                self._release(info, chunk_id, token, bounds, rows=rows)
            return True
        except Exception:  # leave the claim: plans keep the chunk; repair clears it later
            return False

    def _release(
        self,
        info: HyperInfo,
        chunk_id: uuid.UUID,
        token: str,
        bounds: Bounds | None,
        *,
        rows: int | None = None,
    ) -> None:
        """Inside an index transaction: copy bounds, dirty - 1, version + 1, drop the claim;
        with `rows`, record the chunk's rows counted afresh (after a delete) if it is sealed: an
        open chunk's count is read live, and its seal records it."""
        if self.index.execute('DELETE FROM "_claim" WHERE token = ?', (token,)).rowcount != 1:
            return  # released already (a repair cleared it): never count it down twice
        sets, params = _bounds_update(info, bounds or {})
        tail = 'dirty = max(dirty - 1, 0), version = version + 1'
        if rows is not None:
            tail = f"rows = CASE WHEN state = 'sealed' THEN ? ELSE rows END, {tail}"
            params = [*params, rows]
        sets = f'{sets}, {tail}' if sets else tail
        self.index.execute(
            f'UPDATE {quote(info.name)} SET {sets} WHERE id = ?', [*params, chunk_id.bytes]
        )

    def claims(self, table: str) -> list[Claim]:
        """Every write context holding a chunk of `table`, with its owner."""
        return [
            Claim(row[0], as_uuid(row[1]), row[2], row[3], row[4])
            for row in self.index.execute(
                'SELECT token, chunk, host, pid, started FROM "_claim" WHERE tbl = ? '
                'ORDER BY started',
                (table,),
            )
        ]

    # ---------------------------------------------------------------- reading

    def _chunk_query(
        self, info: HyperInfo, predicate: Pred | None, columns: str, *, prune: bool = True
    ) -> tuple[str, list[Any]]:
        """SQL on index.db selecting the chunks a predicate may match (see _chunk_rows).

        When the predicate confines the key to a range, the search stays logarithmic in the
        number of chunks: the live and dirty chunks come from their partial indexes, and the
        sealed ones from a stretch of the key-minimum index that starts at the first chunk
        whose `reach` (catalog._reach_body) arrives at the range. Otherwise every tracking row
        is read, as any condition on the stats needs.
        """
        name = quote(info.name)
        if not prune or predicate is None:
            return f'SELECT {columns} FROM {name} ORDER BY id', []
        bounds, params = bounds_sql(predicate, info.stats)
        span = key_range(predicate, info.key)
        if span is None:
            where = f'{CANDIDATE} OR {bounds}'
            return f'SELECT {columns} FROM {name} WHERE ({where}) ORDER BY id', params
        low_key, high_key = span
        low = quote(bound_columns(info.key)[0])
        terms: list[str] = []
        values: list[Any] = []
        if low_key is not None:
            terms.append(
                f'{low} >= coalesce((SELECT {low} FROM {name} WHERE {REACH} >= ? '
                f'ORDER BY {REACH}, {low} LIMIT 1), ?)'
            )
            values += [low_key, ABOVE_EVERY_KEY]
        if high_key is not None:
            terms.append(f'{low} <= ?')
            values.append(high_key)
        # UNION ALL, unordered: asked to merge in id order, SQLite scans the primary key for
        # the dirty branch instead of its index. _chunk_rows sorts and drops repeats.
        sql = (
            f'SELECT {columns} FROM {name} {LIVE_WHERE} '
            f'UNION ALL SELECT {columns} FROM {name} {DIRTY_WHERE} '
            f'UNION ALL SELECT {columns} FROM {name} WHERE {" AND ".join(terms)} AND ({bounds})'
        )
        return sql, [*values, *params]

    def _chunk_rows(
        self, info: HyperInfo, predicate: Pred | None, columns: str, *, prune: bool = True
    ) -> tuple[str, list[Any], list[tuple[Any, ...]]]:
        """The query of _chunk_query, its parameters, and its rows by chunk id (id first),
        each chunk once."""
        sql, params = self._chunk_query(info, predicate, columns, prune=prune)
        rows = {row[0]: row for row in self.index.execute(sql, params)}
        return sql, params, [rows[key] for key in sorted(rows)]

    def _ref(self, table: str, row: tuple[Any, ...]) -> ChunkRef:
        chunk_id, state, dirty, version, replica, key_min, key_max, rows, offloaded = row
        known = state == 'sealed' and not dirty
        return ChunkRef(
            self,
            table,
            as_uuid(chunk_id),
            state,
            dirty,
            version,
            replica,
            key_min if known else None,
            key_max if known else None,
            rows=rows if state == 'sealed' else None,
            offloaded=None if offloaded is None else Offloaded.parse(offloaded),
        )

    def _ref_columns(self, info: HyperInfo) -> str:
        low, high = (quote(column) for column in bound_columns(info.key)[:2])
        return f'id, state, dirty, version, replica, {low}, {high}, rows, offloaded'

    def plan(self, table: str, predicate: Pred | None = None, *, prune: bool = True) -> Plan:
        """The chunks that may hold rows matching a predicate, ordered by chunk id."""
        info = self.info(table)
        index = self.index
        index.execute('BEGIN')
        try:
            sql, params, rows = self._chunk_rows(
                info, predicate, self._ref_columns(info), prune=prune
            )
        finally:
            index.execute('COMMIT')
        chunks = [self._ref(table, row) for row in rows]
        return Plan(self, table, info.key, predicate, prune, sql, params, chunks)

    def unless_column(self, info: HyperInfo, column: str) -> None:
        """Refuse a column that cannot say whether a row is present without reading every chunk:
        it must keep bounds (a stats column), have an index of its own, and never be NULL."""
        found = {c.name: c for c in table_columns(info.ddl[0])}
        where = f'{info.name}.{column}'
        if column not in found:
            raise ValueError(f'no such column in {info.name!r}: {column!r}')
        if column == info.key:
            raise ValueError(f'{where} is the key: the library mints it, so no row has it yet')
        if column not in info.stats:
            raise ValueError(f'{where} keeps no bounds: finding a value would read every chunk')
        if not any(_leads(statement, column) for statement in info.ddl[1:]):
            raise ValueError(f'{where} needs an index of its own to find a value in a chunk')
        if not found[column].notnull:
            raise ValueError(f'{where} may be NULL, and a NULL is never present')
        if found[column].type == 'TEXT' and COLLATE.search(info.ddl[0]):
            raise ValueError(f'{where}: TEXT with a collation is not looked up yet')

    def present(
        self,
        info: HyperInfo,
        column: str,
        values: Sequence[Any],
        conn: sqlite3.Connection,
        active: uuid.UUID,
    ) -> set[Any]:
        """Of these values (as stored), those a row of the table already holds in `column`.

        The active chunk is read through `conn`, the writer's connection inside its write
        transaction, so a row another writer committed before the lock was taken is seen. Every
        other chunk is closed to writers, and is read if its bounds on the column may hold one
        of the values: a plan by the values' range, then each sealed chunk only for the values
        inside its own bounds. Values arriving near the order they were made (uuid7) keep a
        chunk or two.
        """
        ordered = sorted(set(values))
        if not ordered:
            return set()
        found: set[Any] = set()
        name, col = quote(info.name), quote(column)

        def probe(reader: sqlite3.Connection, wanted: list[Any]) -> None:
            for start in range(0, len(wanted), 500):
                part = wanted[start : start + 500]
                marks = ', '.join('?' * len(part))
                rows = reader.execute(
                    f'SELECT {col} FROM main.{name} WHERE {col} IN ({marks})', part
                )
                found.update(value for (value,) in rows)

        probe(conn, ordered)
        plan = self.plan(info.name, Col(column).between(ordered[0], ordered[-1]))
        sealed = [c.id for c in plan.chunks if c.state == 'sealed' and not c.dirty]
        bounds = self._column_bounds(info, column, sealed)
        for chunk in plan.chunks:
            if chunk.id == active:
                continue
            wanted = ordered
            if chunk.id in bounds:
                low, high = bounds[chunk.id]
                wanted = ordered[bisect_left(ordered, low) : bisect_right(ordered, high)]
            wanted = [value for value in wanted if value not in found]
            if wanted and chunk.remote:  # no request to a target under the writer's lock
                raise offloaded_error(
                    info.name,
                    [chunk.id],
                    f'its {column} values may be among these: whether a row is present cannot be '
                    'told here',
                )
            if wanted and chunk.path.exists():
                with closing(chunk.read()) as reader:
                    probe(reader, wanted)
        return found

    def _column_bounds(
        self, info: HyperInfo, column: str, ids: Sequence[uuid.UUID]
    ) -> dict[uuid.UUID, tuple[Any, Any]]:
        """The recorded bounds of a stats column on these sealed chunks (none if no row)."""
        low, high, _ = (quote(n) for n in bound_columns(column))
        out: dict[uuid.UUID, tuple[Any, Any]] = {}
        for start in range(0, len(ids), 500):
            part = ids[start : start + 500]
            marks = ', '.join('?' * len(part))
            for chunk_id, lo, hi in self.index.execute(
                f'SELECT id, {low}, {high} FROM {quote(info.name)} WHERE id IN ({marks})',
                [i.bytes for i in part],
            ):
                if lo is not None and hi is not None:
                    out[as_uuid(chunk_id)] = (lo, hi)
        return out

    def recorded(
        self, table: str, predicate: Pred | None, ids: Sequence[uuid.UUID]
    ) -> set[uuid.UUID]:
        """Of these sealed chunks, those whose recorded bounds on the key a predicate's
        conditions on the key may match, as a clean chunk's are judged. A chunk under a write
        still holds the bounds its last write cycle recorded, and the guarded writes of the
        typed surface never add a row or change a key, so they still cover its keys."""
        if not ids:
            return set()
        info = self.info(table)
        where, params = bounds_sql(predicate, [info.key]) if predicate is not None else ('1', [])
        marks = ', '.join('?' * len(ids))
        found = self.index.execute(
            f'SELECT id FROM {quote(info.name)} WHERE id IN ({marks}) AND ({where})',
            [*(i.bytes for i in ids), *params],
        )
        return {as_uuid(row[0]) for row in found}

    def walk(
        self, table: str, predicate: Pred | None = None, *, prune: bool = True
    ) -> Iterator[ChunkRef]:
        """The chunks plan() would keep, in the order newest N reads them, a page at a time.

        First every live or dirty chunk (its rows may lie anywhere), then the sealed ones by
        `reach` descending, each carrying its reach: once a reader holds N rows whose oldest key
        is at or after a chunk's reach, no chunk still to come holds a newer key (reach is a
        running maximum of key maximums), so it stops and the rest of the tracking table is
        never read. Without pruning (test mode) every chunk comes by id descending, with no
        reach, so nothing stops early. The live list and every page are read in one read
        transaction of index.db, on a connection of the walk's own (`_walk_reader`), so
        another connection's seal, claim or release between two pages changes nothing the walk
        sees: a seal can raise the reach of chunks not yet read (where key ranges overlap), and
        a page read afresh would pass them over. The pages
        take sealed chunks that are dirty too, as a plan does, and a chunk already given is
        skipped. A chunk rotated in after the walk starts is not seen, and one dropped during
        it comes back with no file (no rows).
        """
        info = self.info(table)
        name = quote(table)
        columns = self._ref_columns(info)
        if not prune:
            listed = self.index.execute(f'SELECT {columns} FROM {name} ORDER BY id DESC')
            for row in listed.fetchall():  # read at once: nothing held between chunks
                yield self._ref(table, row)
            return
        with self._walk_reader() as index:
            yield from self._walk_pages(index, table, info, predicate, columns)

    @contextmanager
    def _walk_reader(self) -> Iterator[sqlite3.Connection]:
        """A connection to index.db of the walk's own, in a read transaction until the walk
        ends, is dropped or raises. Taken from this thread's spares, or opened, and given back:
        so this thread's own connection stays free for every other call while a walk is open,
        and a walk that is never closed holds only its own snapshot."""
        spares = getattr(self._local, 'walkers', None)
        if spares is None:
            spares = self._local.walkers = []
        held = spares.pop() if spares else self._hold(self.connect_index())
        conn = held.conn
        conn.execute('BEGIN')
        try:
            yield conn
        finally:
            try:
                if conn.in_transaction:
                    conn.execute('COMMIT')
            except sqlite3.ProgrammingError:  # the site was closed first: so is this
                pass
            else:
                spares.append(held)

    def _walk_pages(
        self,
        index: sqlite3.Connection,
        table: str,
        info: HyperInfo,
        predicate: Pred | None,
        columns: str,
    ) -> Iterator[ChunkRef]:
        """walk's live list, then its pages, all read in `index`'s one read transaction."""
        name = quote(table)
        live = index.execute(
            f'SELECT {columns} FROM {name} {LIVE_WHERE} '
            f'UNION ALL SELECT {columns} FROM {name} {DIRTY_WHERE}'
        ).fetchall()
        seen = set()
        for row in sorted(live, key=lambda r: r[0], reverse=True):
            if row[0] not in seen:
                seen.add(row[0])
                yield self._ref(table, row)
        bounds, params = (
            bounds_sql(predicate, info.stats) if predicate is not None else ('TRUE', [])
        )
        low = quote(bound_columns(info.key)[0])
        query = (
            f'SELECT {columns}, {REACH} FROM {name} '
            f"WHERE state = 'sealed' AND ({REACH}, {low}, id) < (?, ?, ?) "
            f'AND (dirty > 0 OR ({bounds})) ORDER BY {REACH} DESC, {low} DESC, id DESC LIMIT ?'
        )
        last: tuple[Any, ...] = (ABOVE_EVERY_KEY, ABOVE_EVERY_KEY, ABOVE_EVERY_KEY)
        page = 8
        while True:
            rows = index.execute(query, [*last, *params, page]).fetchall()
            for row in rows:
                if row[0] in seen:
                    continue
                seen.add(row[0])
                ref = self._ref(table, row[:-1])
                ref.reach = row[-1]
                yield ref
            if len(rows) < page:
                return
            final = rows[-1]
            last, page = (final[-1], final[5], final[0]), min(page * 2, 512)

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
            self._beat()
            with self._chunk(info, chunk_id) as conn:
                seal(conn, info)  # bounds computed outside the index lock
                size = live_size(conn)
                with immediate(self.index):
                    # Count under the index lock, as a delete's release does: the last of the
                    # two to take it records the count that is current.
                    rows = _count(conn, info)
                    sets, params = _bounds_update(info, read_bounds(conn) or {})
                    self.index.execute(
                        f"UPDATE {name} SET state = 'sealed', sealed = ?, rows = ?, bytes = ?, "
                        f"{sets} WHERE id = ? AND state = 'closing'",
                        [format_time(now), rows, size, *params, chunk_id.bytes],
                    )
        return due

    # ---------------------------------------------------------------- replicas

    def refresh(self, table: str, chunk_id: uuid.UUID | bytes | str) -> Path | None:
        """The kept Parquet replica of a sealed, clean chunk, built if missing or stale.

        Returns None when the chunk is not sealed and clean, or was written while the replica
        was built (a write cycle bumps its version): the caller snapshots it instead. A
        replica is recorded only if the chunk's version is unchanged, and the one it
        supersedes is queued for deletion after grace.
        """
        info = self.info(table)
        chunk_id = as_uuid(chunk_id)
        state, dirty, version, replica = self._chunk_row(table, chunk_id)
        if state != 'sealed' or dirty or self._is_offloaded(table, chunk_id):
            return None
        target = replica_path(self.path, table, chunk_id, version)
        if replica == version and target.exists():
            return target
        if self.refusal is not None:  # read only: the caller snapshots the chunk instead
            return None
        copy = target.with_name(f'.{target.stem}.{uuid.uuid4().hex[:8]}.snap')
        try:
            snapshot(chunk_path(self.path, table, chunk_id), copy, busy_timeout=self.busy_timeout)
            # Any write cycle that overlapped the copy is still claimed (dirty) or has bumped
            # the version: either way the copy may not be version `version`.
            state, dirty, now_version, _ = self._chunk_row(table, chunk_id)
            if state != 'sealed' or dirty or now_version != version:
                return None
            exact = None
            if version > 0:  # written since the seal: bounds only widened; recompute them
                with closing(sqlite3.connect(chunk_uri(copy, 'ro'), uri=True)) as conn:
                    exact, _ = compute_bounds(conn, info)
            metadata = {
                'table': table,
                'chunk': str(chunk_id),
                'version': version,
                'schema_version': info.schema_version,
                'registration': registration(info),
            }
            with closing(self._duckdb()) as duck:
                replica_rows, route = convert(
                    duck, copy, info, target, metadata, extension=self.use_extension
                )
        finally:
            remove_database(copy)
        now = self.clock()
        with immediate(self.index):
            name = quote(table)
            (previous,) = self.index.execute(
                f'SELECT replica FROM {name} WHERE id = ?', (chunk_id.bytes,)
            ).fetchone() or (None,)
            sets, params = _bounds_update(info, exact or {})
            recorded = self.index.execute(
                f'UPDATE {name} SET replica = ?, replicated = ?, rows = ?'
                f'{", " + sets if sets else ""} '
                "WHERE id = ? AND version = ? AND state = 'sealed' AND dirty = 0 "
                'AND offloaded IS NULL',
                (version, format_time(now), replica_rows, *params, chunk_id.bytes, version),
            )
            if recorded.rowcount == 1 and previous is not None and previous != version:
                old = replica_path(self.path, table, chunk_id, previous)
                self._defer(f'{table}/{old.name}', now, info.grace)
        if recorded.rowcount != 1:
            target.unlink(missing_ok=True)
            return None
        self.routes[chunk_id] = route
        return target

    def duckdb(self, *plans: Plan, live: bool = True, tables: Iterable[str] = ()) -> DuckSession:
        """A DuckDB session with one view per plan, holding exactly that plan's rows.

        See hypersqlite.duck: replicas are refreshed (or, with live=False, used as they are),
        live chunks snapshotted for the session, and an inexact predicate refused.
        """
        from hypersqlite.duck import DuckSession

        return DuckSession(self, plans, live=live, tables=tables)

    def _is_offloaded(self, table: str, chunk_id: uuid.UUID) -> bool:
        row = self.index.execute(
            f'SELECT offloaded IS NOT NULL FROM {quote(table)} WHERE id = ?', (chunk_id.bytes,)
        ).fetchone()
        return row is not None and bool(row[0])

    def snapshot_replica(
        self, table: str, chunk_id: uuid.UUID | bytes | str, folder: Path
    ) -> tuple[Path, str]:
        """A Parquet snapshot of any chunk (live ones included) in a private folder.

        The chunk is copied in one backup step, so the snapshot is one point in time; nothing
        is recorded in the index. Returns the file and the conversion route.
        """
        info = self.info(table)
        chunk_id = as_uuid(chunk_id)
        if self._is_offloaded(table, chunk_id):
            raise offloaded_error(table, [chunk_id], 'it was offloaded while this query ran')
        self._ensure_file(table, chunk_id)
        folder.mkdir(parents=True, exist_ok=True)
        target = folder / f'{table}.{chunk_id}.pq'
        copy = folder / f'{table}.{chunk_id}.snap'
        try:
            snapshot(chunk_path(self.path, table, chunk_id), copy, busy_timeout=self.busy_timeout)
            metadata = {'table': table, 'chunk': str(chunk_id), 'snapshot': 'session'}
            with closing(self._duckdb()) as duck:
                _rows, route = convert(
                    duck, copy, info, target, metadata, extension=self.use_extension
                )
        finally:
            remove_database(copy)
        return target, route

    def warm_due(self, table: str) -> list[uuid.UUID]:
        """Build the replicas columnar_after makes due: sealed, clean chunks without a fresh
        replica whose newest row (the key's recorded maximum) is older than the age."""
        info = self.info(table)
        if info.columnar_after is None:
            return []
        cutoff = id_floor(self.clock() - timedelta(seconds=info.columnar_after))
        high = quote(bound_columns(info.key)[1])
        due = [
            as_uuid(row[0])
            for row in self.index.execute(
                f"SELECT id FROM {quote(table)} WHERE state = 'sealed' AND dirty = 0 "
                f'AND offloaded IS NULL AND (replica IS NULL OR replica != version) '
                f'AND {high} < ? ORDER BY id',
                (cutoff.bytes,),
            )
        ]
        built = []
        for chunk_id in due:
            self._beat()
            if self.refresh(table, chunk_id) is not None:
                built.append(chunk_id)
        return built

    # ---------------------------------------------------------------- maintenance

    @contextmanager
    def lease(
        self, name: str = 'maintain', *, ttl: Duration = LEASE_TTL, keep: bool = False
    ) -> Iterator[bool]:
        """Try to hold a named lease in index.db; yields whether this site object holds it.

        A lease is free when no one holds it, when this site object does, or when the holder's
        expiry has passed (a process that died holding it). Unless `keep`, it is given back on
        exit; a kept lease is renewed by the next call and lapses `ttl` after it.
        """
        self.writes()
        now = self.clock()
        expires = format_time(now + timedelta(seconds=_seconds(ttl)))
        query = 'SELECT owner, expires FROM "_lease" WHERE name = ?'

        def free(row: tuple[str, str] | None) -> bool:
            return row is None or row[0] == self._owner or parse_time(row[1]) <= now

        # Read first, outside any transaction: a process that would skip takes no write lock.
        held = free(self.index.execute(query, (name,)).fetchone())
        if held:
            with immediate(self.index):
                held = free(self.index.execute(query, (name,)).fetchone())  # still free?
                if held:
                    take_lease(self.index, name, self._owner, expires)
        try:
            yield held
        finally:
            if held and not keep:
                with immediate(self.index):
                    give_lease(self.index, name, self._owner)

    def renew(self, name: str = 'maintain', *, ttl: Duration = LEASE_TTL) -> bool:
        """Push a lease this site object holds `ttl` past now; whether it still held it."""
        self.writes()
        expires = format_time(self.clock() + timedelta(seconds=_seconds(ttl)))
        with immediate(self.index):
            return (
                self.index.execute(
                    'UPDATE "_lease" SET expires = ? WHERE name = ? AND owner = ?',
                    (expires, name, self._owner),
                ).rowcount
                == 1
            )

    def _beat(self, *, force: bool = False) -> None:
        """Inside a maintenance pass: renew its lease once a fifth of the expiry has gone by,
        so no step outlives the lease. Raises _LeaseLost if another process took it over, and
        _Stopped if the pass was asked to stop (between chunks, never inside one's step)."""
        beat = self._heartbeat
        if beat is None:
            return
        if self.stop is not None and self.stop.is_set():
            raise _Stopped()
        name, ttl, last = beat
        now = self.clock()
        if not force and (now - last).total_seconds() < ttl / 5:
            return
        if not self.renew(name, ttl=timedelta(seconds=ttl)):
            raise _LeaseLost(name)
        self._heartbeat = (name, ttl, now)

    def hyper_tables(self) -> list[str]:
        """The names of every hyper table, sorted."""
        return [row[0] for row in self.index.execute('SELECT name FROM "_hyper" ORDER BY name')]

    def setting(self, key: str) -> str | None:
        """One of the store's settings (`_setting`), or None where it was never set."""
        row = self.index.execute('SELECT value FROM "_setting" WHERE key = ?', (key,)).fetchone()
        return None if row is None else row[0]

    def set_setting(self, key: str, value: str) -> None:
        """Record one of the store's settings, for every process that opens it."""
        self.writes()
        with immediate(self.index):
            self.index.execute(
                'INSERT INTO "_setting" (key, value) VALUES (?, ?) '
                'ON CONFLICT (key) DO UPDATE SET value = excluded.value',
                (key, value),
            )

    def maintain_every(self) -> float:
        """Seconds from the end of one pass to when the next automatic pass may start."""
        found = self.setting('maintain_every')
        try:
            every = MAINTAIN_EVERY if found is None else float(found)
        except ValueError:
            return MAINTAIN_EVERY
        return every if 0 < every < float('inf') else MAINTAIN_EVERY

    def maintain(
        self, tables: Iterable[str] | None = None, *, keep_lease: bool = False, warm: bool = True
    ) -> dict[str, Any] | None:
        """One maintenance pass, under the `maintain` lease; None if another process holds it.

        Per hyper table: rotate what is due (an idle schedule table never rotates on the
        insert path), seal what grace allows, write the pairs of a table's maps for the chunks
        sealed since (map_due), and warm the replicas columnar_after makes due.
        Then collect deferred files. Returns what it did per table (a map's under its table
        and column, `task (map of thing)`: `maps.report_name`), plus 'gc'. A step that
        fails (a chunk busy past the timeout, a file gone) is recorded under the table's
        'errors' and the pass goes on; the next pass tries again. The lease is renewed
        between chunks within a step once a fifth of its expiry has passed, and after each
        table, so no step outlives it; if another process took it over, the pass stops and
        reports 'lease_lost'. Set `stop` stops it the same way between chunks ('stopped').

        When the pass ends, the `maintain` lease row records the next due time (now plus
        `maintain_every()`) and what the pass could not do (`error`, NULL when nothing): an
        automatic pass starts no sooner than that time, in any process. `warm=False` leaves the
        replicas for a later pass (a pass without DuckDB's sqlite extension, in a thread).
        """
        self.writes()
        warming = ('warmed', self.warm_due) if warm else ('warmed', lambda table: [])
        steps = (('rotated', self.rotate_due), ('sealed', self.seal_due), warming)
        mapped = (('mapped', self.map_due),)  # after the seal, for a table with maps
        with self.lease('maintain', keep=keep_lease) as held:
            if not held:
                return None
            report: dict[str, Any] = {}
            self._heartbeat = ('maintain', _seconds(LEASE_TTL), self.clock())
            try:
                for table in self.hyper_tables() if tables is None else list(tables):
                    self.adopt(table)
                    done: dict[str, Any] = {}
                    has_maps = bool(maps_of(self.index, table))
                    for label, step in (*steps[:2], *mapped, *steps[2:]) if has_maps else steps:
                        try:
                            done[label] = step(table)
                        except (sqlite3.Error, duckdb.Error, OSError, HyperError, KeyError) as e:
                            done[label] = []
                            done.setdefault('errors', []).append(f'{label}: {e}')
                    report[report_name(self.index, table)] = done
                    self._beat(force=True)
                try:
                    report['gc'] = self.gc()
                except (sqlite3.Error, OSError) as error:
                    report['gc'] = []
                    report['gc_error'] = str(error)
            except _LeaseLost:  # another process took the lease over: stop, it carries on
                report['lease_lost'] = True
            except _Stopped:  # this process is closing the store or exiting: the next pass
                report['stopped'] = True  # carries on where this one stopped
            finally:
                self._heartbeat = None
            if not report.get('lease_lost'):
                self._record_pass(report)
            return report

    def _record_pass(self, report: dict[str, Any]) -> None:
        """When the next automatic pass is due, and what this one could not do."""
        errors = [
            f'{table}: {error}'
            for table, done in report.items()
            if isinstance(done, dict)
            for error in done.get('errors', [])
        ]
        if 'gc_error' in report:
            errors.append(f'gc: {report["gc_error"]}')
        due = format_time(self.clock() + timedelta(seconds=self.maintain_every()))
        with immediate(self.index):
            self.index.execute(
                'UPDATE "_lease" SET due = ?, error = ? WHERE name = ? AND owner = ?',
                (due, '; '.join(errors) or None, 'maintain', self._owner),
            )

    def map_due(self, table: str, *, limit: int | None = None) -> list[uuid.UUID]:
        """Write the pairs of every sealed, clean chunk of `table` its maps do not hold yet,
        then mark it (hypersqlite.maps); returns the chunks marked. `limit`: at most that many
        chunks a map, oldest first."""
        return map_due(self, table, limit=limit)

    def maps(self, table: str | None = None) -> list[MapInfo]:
        """The maps of a hyper table (or of every table)."""
        return maps_of(self.index, table)

    # ---------------------------------------------------------------- retention

    def drop_before(self, table: str, when: datetime) -> DropReport:
        """Remove every row whose key is older than id_floor(when).

        Sealed, clean chunks wholly before the cutoff (id_max below it, or empty and named
        before it) are unregistered in one index transaction; their .db and any replica are
        queued for deletion after grace. Every other chunk that may hold older rows (active,
        closing, dirty, or straddling the cutoff) has them deleted through write_chunk.

        An offloaded chunk wholly before the cutoff is unregistered the same way, with its stub;
        its objects stay in the target, which is never deleted from. One that straddles it keeps
        every row, and is listed in the report's `kept`: it goes once its newest row is past.
        """
        self.writes()
        info = self.info(table)
        name = quote(table)
        cutoff = id_floor(when)
        high = quote(bound_columns(info.key)[1])
        report = DropReport(table)
        now = self.clock()
        with immediate(self.index):
            whole = self.index.execute(
                f"SELECT id, replica FROM {name} WHERE state = 'sealed' AND dirty = 0 "
                f'AND ({high} < ? OR ({high} IS NULL AND id < ?)) ORDER BY id',
                (cutoff.bytes, cutoff.bytes),
            ).fetchall()
            for chunk_bytes, replica in whole:
                chunk_id = as_uuid(chunk_bytes)
                self.index.execute(f'DELETE FROM {name} WHERE id = ?', (chunk_bytes,))
                self.index.execute(
                    'DELETE FROM "_stub" WHERE path = ?', (f'{table}/{chunk_id}.db',)
                )
                self._defer(f'{table}/{chunk_id}.db', now, info.grace)
                if replica is not None:
                    old = replica_path(self.path, table, chunk_id, replica)
                    self._defer(f'{table}/{old.name}', now, info.grace)
                report.dropped.append(chunk_id)
        for chunk_id in report.dropped:
            self._chunks.discard(chunk_path(self.path, table, chunk_id))
        sql, params = prune_sql(Col(info.key) < cutoff, info.stats)
        straddlers = self.index.execute(
            f'SELECT id, offloaded IS NOT NULL FROM {name} WHERE {sql} ORDER BY id', params
        ).fetchall()
        delete = f'DELETE FROM {name} WHERE {quote(info.key)} < ?'
        for chunk_bytes, away in straddlers:
            chunk_id = as_uuid(chunk_bytes)
            if away:
                report.kept.append(chunk_id)
                continue
            try:
                with self.write_chunk(table, chunk_id) as conn:
                    count = conn.execute(delete, (cutoff.bytes,)).rowcount
            except KeyError:  # dropped since we looked
                continue
            if count:
                report.trimmed[chunk_id] = count
        return report

    # ---------------------------------------------------------------- recovery

    def _registration_from_chunks(self, table: str) -> None:
        """Re-register a hyper table from its chunks' _meta (index.db lost its _hyper row)."""
        folder = self.path / table
        newest = None
        for path in sorted(folder.glob('*.db'), reverse=True) if folder.exists() else []:
            with closing(
                sqlite3.connect(chunk_uri(path, 'ro'), uri=True, timeout=self.busy_timeout)
            ) as conn:
                try:
                    meta = dict(conn.execute('SELECT key, value FROM _meta').fetchall())
                except sqlite3.DatabaseError:
                    continue
            if meta.get('table') == table and 'registration' in meta:
                _refuse_chunk_format(path, meta)
                newest = json.loads(meta['registration'])
                break
        if newest is None:
            raise KeyError(f'not a hyper table, and no chunk records one: {table!r}')
        with immediate(self.index):
            self.index.execute(
                'INSERT OR IGNORE INTO "_hyper" (name, key, rotation, stats, grace, '
                'columnar_after, id_tolerance, schema_version, ddl, created, offload_after) '
                'VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)',
                (
                    table,
                    newest['key'],
                    newest['rotation'],
                    json.dumps(newest['stats']),
                    newest['grace'],
                    newest['columnar_after'],
                    newest.get('id_tolerance', ID_TOLERANCE),
                    newest['schema_version'],
                    json.dumps(newest['ddl']),
                    newest['created'],
                    newest.get('offload_after'),
                ),
            )

    def rebuild_index(self, table: str) -> list[uuid.UUID]:
        """Register chunk files the tracking table has lost; returns the chunks added.

        Walks {site}/{table}/ for .db chunks, read through their _meta (that they belong to
        this table, and their state) and, if sealed, their _bounds. Rows already in the
        tracking table are left alone (it is created if missing, and the _hyper row is
        restored from the newest chunk's _meta if index.db lost it). The newest unsealed chunk
        becomes active if no chunk is, the others closing as of now, so they seal after grace.
        If no chunk is active at the end, a new one is registered. A re-registered chunk has
        no replica, and a version past any replica file found for it (those are queued for
        deletion). A file whose _meta names another registration of the table is left out.
        A re-registered chunk has no mark, so its maps read it until their next pass writes its
        pairs again. The table's maps are rebuilt with it, and a map whose folder is on disk
        but which index.db does not register (index.db was lost, and every mark with it) starts
        again (_restart_maps). A map is rebuilt through the table it maps.
        When any chunk is added, the store forgets its last backup, so the next backup names
        no object by version and copies every sealed chunk. Times the files do not record
        (closing, sealed) are set to now; created comes from the chunk id.

        An offloaded chunk comes back from its stub: sealed and offloaded still, with the bounds,
        rows, version and objects the stub records, and nothing asked of the target. If index.db
        lost the target's address too, the one the newest stub names is recorded again. Its maps
        have no mark for it, so a read by a mapped column always reads it, until it is brought
        back. One whose stub was not yet in place comes back as the local chunk its file still is.
        A chunk index.db records as local while its file is a stub (index.db was put back from a
        copy taken before the chunk was offloaded) is registered from the stub in the same way.
        """
        self.writes()
        if table.startswith(MAP_PREFIX) and map_of(self.index, table) is None:
            raise KeyError(f'{table!r} is a map no table registers: rebuild the table it maps')
        added = self._rebuild(table)
        if not table.startswith(MAP_PREFIX):
            for found in maps_of(self.index, table):
                self._rebuild(found.map)
            self._restart_maps(table)
        return added

    def _restart_maps(self, table: str) -> None:
        """Start again each map of `table` whose folder is on disk but which index.db does
        not register (index.db was lost): its marks went with it, so no pair in its files is
        vouched for. Its files are queued for deletion, every mark is cleared, and the map is
        made afresh; the next passes write each sealed chunk's pairs once. A folder whose name
        another table's folder could also have made (table `a` column `b_c`, table `a_b`
        column `c`) is left alone, as no file says whose it is: that table reads as without the
        map, the same rows."""
        info = self.info(table)
        others = [
            path.name
            for path in self.path.iterdir()
            if path.is_dir() and path.name != table and not path.name.startswith(MAP_PREFIX)
        ]
        for column in table_columns(info.ddl[0]):
            name = map_name(table, column.name)
            folder = self.path / name
            if not folder.is_dir() or map_of(self.index, name) is not None:
                continue
            if any(name.startswith(f'{MAP_PREFIX}{other}_') for other in others):
                continue
            rotation = self._map_rotation(folder)
            now = self.clock()
            made: list[Path] = []
            try:
                with immediate(self.index):
                    if self.index.execute(
                        'SELECT 1 FROM "_hyper" WHERE name = ?', (name,)
                    ).fetchone():
                        raise HyperError(f'{name!r} is registered with no map: not restarted')
                    for path in sorted(folder.iterdir()):
                        if path.suffix in ('.db', '.parquet'):
                            self._defer(f'{name}/{path.name}', now, 0.0)
                    self._make_map(info, column.name, rotation, made)
            except BaseException:
                for path in made:
                    remove_database(path)
                raise

    def _map_rotation(self, folder: Path) -> str:
        """The rotation the newest chunk in a map's folder records, else the default."""
        for path in sorted(folder.glob('*.db'), reverse=True):
            try:
                with closing(
                    sqlite3.connect(chunk_uri(path, 'ro'), uri=True, timeout=self.busy_timeout)
                ) as conn:
                    meta = dict(conn.execute('SELECT key, value FROM _meta').fetchall())
            except sqlite3.DatabaseError:
                continue
            if 'registration' in meta:
                return json.loads(meta['registration'])['rotation']
        return MAP_ROTATE

    def _rebuild(self, table: str) -> list[uuid.UUID]:
        """rebuild_index for one hyper table."""
        try:
            info = self.info(table)
        except KeyError:
            self._registration_from_chunks(table)
            info = self.info(table)
        name = quote(table)
        folder = self.path / table
        deferred = {row[0] for row in self.index.execute('SELECT path FROM "_deferred"')}
        databases: dict[uuid.UUID, Path] = {}
        replicas: dict[uuid.UUID, list[Path]] = {}
        for path in sorted(folder.iterdir()) if folder.exists() else []:
            if f'{table}/{path.name}' in deferred:
                continue  # queued for deletion: not part of the table any more
            if (found := replica_version(path)) is not None:
                replicas.setdefault(found[0], []).append(path)
                continue
            if path.suffix != '.db':
                continue
            try:
                databases[uuid.UUID(path.stem)] = path
            except ValueError:
                continue
        exists = self.index.execute(
            "SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = ?", (table,)
        ).fetchone()
        known = (
            {as_uuid(row[0]) for row in self.index.execute(f'SELECT id FROM {name}')}
            if exists
            else set()
        )
        found_chunks: list[_Found] = []
        for chunk_id, path in sorted(databases.items()):
            if chunk_id in known and (
                self._is_offloaded(table, chunk_id)
                or not is_stub(path, busy_timeout=self.busy_timeout)
            ):
                continue
            with closing(
                sqlite3.connect(chunk_uri(path, 'ro'), uri=True, timeout=self.busy_timeout)
            ) as conn:
                meta = dict(conn.execute('SELECT key, value FROM _meta').fetchall())
                if not _belongs(meta, info, chunk_id):
                    continue
                _refuse_chunk_format(path, meta)
                if (stub := read_stub(conn)) is not None:
                    found_chunks.append(
                        _Found(
                            chunk_id,
                            'sealed',
                            stub.bounds,
                            stub.rows,
                            stub.bytes or 0,
                            max(
                                chunk_id.bytes, (stub.bounds.get(info.key) or (None, b''))[1] or b''
                            ),
                            stub,
                        )  # fmt: skip
                    )
                    continue
                state = 'sealed' if meta.get('state') == 'sealed' else 'closing'
                bounds = (read_bounds(conn) or {}) if state == 'sealed' else {}
                rows = conn.execute(f'SELECT count(*) FROM {name}').fetchone()[0]
                size = live_size(conn)
                top = _newest_key(conn, info, chunk_id)
            found_chunks.append(_Found(chunk_id, state, bounds, rows, size, top))
        added: list[uuid.UUID] = []
        now = self.clock()
        stamp = format_time(now)
        with immediate(self.index):
            if not exists:
                for statement in tracking_ddl(table, info.key, info.stats, info.types):
                    self.index.execute(statement)
            for item in found_chunks:  # recorded local by an index.db older than its stub
                if item.id in known:
                    self.index.execute(
                        f'DELETE FROM {name} WHERE id = ? AND offloaded IS NULL', (item.id.bytes,)
                    )
            has_active = self.index.execute(
                f"SELECT 1 FROM {name} WHERE state = 'active'"
            ).fetchone()
            unsealed = [item for item in found_chunks if item.state == 'closing']
            if unsealed and not has_active:
                unsealed[-1].state = 'active'
                has_active = True
            for item in found_chunks:
                sealed = item.state == 'sealed'
                # Past any replica left on disk, so a refresh never writes over a file in grace.
                versions = [replica_version(path)[1] for path in replicas.get(item.id, [])]
                columns = ['id', 'state', 'version', 'rows', 'bytes', 'created', 'closing']
                columns.append('sealed')
                values = [
                    item.id.bytes,
                    item.state,
                    max(versions, default=-1) + 1,
                    item.rows if sealed else None,
                    item.size if sealed else None,
                    format_time(id_time(item.id)),
                    stamp if item.state == 'closing' else None,
                    stamp if sealed else None,
                ]
                for column in info.stats:
                    if (value := item.bounds.get(column)) is not None:
                        columns += list(bound_columns(column))
                        values += list(value)
                if item.stub is not None:
                    columns += ['offloaded', 'replica']
                    values += [item.stub.record, item.stub.version]
                    values[2] = item.stub.version  # the version its objects are named by
                marks = ', '.join('?' * len(values))
                inserted = self.index.execute(
                    f'INSERT OR IGNORE INTO {name} ({", ".join(quote(c) for c in columns)}) '
                    f'VALUES ({marks})',
                    values,
                )
                if inserted.rowcount != 1:  # registered meanwhile
                    continue
                for path in replicas.get(item.id, []):
                    if item.stub is None or replica_version(path)[1] != item.stub.version:
                        self._defer(f'{table}/{path.name}', now, info.grace)
                if item.stub is not None:  # gc sees to its marker
                    self._queue_stub(table, item.id, now, 0.0)
                added.append(item.id)
            stubs = [item.stub for item in found_chunks if item.stub is not None]
            if any(item.id in added for item in found_chunks if item.stub is not None):
                raise_stamp(self.index, OFFLOADED, OFFLOADED, stamp)
                guard_offloaded(self.index, table)
                self.index.execute(  # as recorded, if index.db kept it
                    'INSERT OR IGNORE INTO "_backup" (key, value) VALUES (\'offload\', ?)',
                    (max(stubs, key=lambda stub: Offloaded.parse(stub.record).when).target,),
                )
            if added:  # versions restarted: the last backup's names no longer follow from them
                self.index.execute('DELETE FROM "_backup" WHERE key = \'parent\'')
            if not has_active:  # its keys go above every key the table holds, as after a rotation
                high = quote(bound_columns(info.key)[1])
                tops = [item.top for item in found_chunks]
                tops += [v for v in self.index.execute(f'SELECT max(id), max({high}) FROM {name}')
                         .fetchone() if v is not None]  # fmt: skip
                top = max(tops, default=b'')
                if info.rotation.schedule is not None:
                    new = id_floor(now)
                else:
                    new = _size_successor(top, now) if top else new_id(now)
                inserted = self.index.execute(
                    f"INSERT OR IGNORE INTO {name} (id, state, created) VALUES (?, 'active', ?)",
                    (new.bytes, stamp),
                )
                if inserted.rowcount != 1:
                    raise HyperError(f'chunk {new} already exists in {table!r}')
                if top >= new.bytes:
                    with self._chunk(info, new) as made:
                        _set_floor(made, top)
                added.append(new)
        return sorted(added)

    def gc(self, table: str | None = None) -> list[Path]:
        """Delete deferred files whose time has passed; none while a backup runs.

        A running backup holds the `backup` lease, and its copy of index.db may still name a
        file deferred after that copy was taken, so gc holds off until the lease is given back
        or lapses. The lease and the list are read in one transaction: a list read before the
        lease was taken holds only files unregistered before any index copy under it.

        A chunk offloaded longer ago than its grace has its file replaced by its stub here
        (hypersqlite.stub), in one step, and is listed too.
        """
        self.writes()
        clock = self.clock()
        now = format_time(clock)
        query = 'SELECT path FROM "_deferred" WHERE after <= ?'
        params: list[Any] = [now]
        if table is not None:
            prefix = f'{table}/'
            query += ' AND substr(path, 1, ?) = ?'
            params += [len(prefix), prefix]
        self.index.execute('BEGIN')
        try:
            lease = self.index.execute(
                'SELECT expires FROM "_lease" WHERE name = ?', (BACKUP_LEASE,)
            ).fetchone()
            due = (
                []
                if lease is not None and parse_time(lease[0]) > clock
                else self.index.execute(query, params).fetchall()
            )
            swaps = (
                []
                if lease is not None and parse_time(lease[0]) > clock
                else self.index.execute(
                    'SELECT tbl, chunk FROM "_stub" WHERE after <= ? AND tbl = coalesce(?, tbl) '
                    'ORDER BY path',
                    (now, table),
                ).fetchall()
            )
        finally:
            self.index.execute('COMMIT')
        # A second name left on a chunk's file would keep its rows on disk (chunk._create):
        # found before any file goes, one listing of each folder.
        chunks: dict[Path, list[str]] = {}
        for (relative,) in due:
            if relative.endswith('.db'):
                path = self.path / relative
                chunks.setdefault(path.parent, []).append(path.name)
        seconds: dict[Path, list[Path]] = {}
        for folder, files in chunks.items():
            for hidden in second_names(folder, files):
                seconds.setdefault(folder / hidden.name[1:].rsplit('.', 2)[0], []).append(hidden)
        removed = []
        for (relative,) in due:
            self._beat()
            path = self.path / relative
            self._chunks.discard(path)
            with immediate(self.index):  # still queued: a chunk brought back takes its replica off
                gone = self.index.execute('DELETE FROM "_deferred" WHERE path = ?', (relative,))
                if gone.rowcount != 1:
                    continue
                for found in (*seconds.get(path, ()), path):
                    for suffix in ('', '-wal', '-shm'):
                        Path(f'{found}{suffix}').unlink(missing_ok=True)
            removed.append(path)
        for owner, chunk in swaps:
            self._beat()
            if self._swap_stub(owner, as_uuid(chunk)):
                removed.append(chunk_path(self.path, owner, as_uuid(chunk)))
        return removed

    def _swap_stub(self, table: str, chunk_id: uuid.UUID) -> bool:
        """Put an offloaded chunk's stub in the place of its file and a marker in its replica's,
        and take it off the queue.

        Under index.db's write lock, so nothing brings the chunk back, drops it or queues it
        meanwhile. The file's WAL is emptied into it first: a connection that opened the file
        before now, and reads it later, then finds every row in the file itself. A reader still
        at work on it keeps the WAL from being emptied, and the chunk waits for the next pass.
        """
        path = chunk_path(self.path, table, chunk_id)
        relative = f'{table}/{path.name}'
        self._chunks.discard(path)
        staged = path.with_name(f'.{path.name}.{uuid.uuid4().hex[:12]}{STAGED}')
        swapped = True
        try:
            with immediate(self.index):
                # Stubs are staged under this lock alone: one here is a dead process's.
                for left in path.parent.glob(f'.{chunk_id}.*{STAGED}*'):
                    left.unlink(missing_ok=True)
                stub = stub_of(self.index, self.info(table), chunk_id, address_of_site(self) or {})
                if stub is not None and not self._stubbed(path, stub):
                    write_stub(staged, self.info(table), stub)
                    swapped = not path.exists() or self._emptied(path)
                    if swapped:
                        for hidden in second_names(path.parent, [path.name]):
                            hidden.unlink(missing_ok=True)
                        replace_file(staged, path)
                if swapped and stub is not None:
                    replica = replica_path(self.path, table, chunk_id, stub.version)
                    if not is_marker(replica):
                        write_marker(replica, chunk_id)
                if swapped:
                    self.index.execute('DELETE FROM "_stub" WHERE path = ?', (relative,))
        finally:
            for suffix in ('', '-journal'):
                Path(f'{staged}{suffix}').unlink(missing_ok=True)
        return swapped and stub is not None

    def _stubbed(self, path: Path, stub: Stub) -> bool:
        """Whether the file under a chunk's name is this very stub."""
        if not is_stub(path, busy_timeout=self.busy_timeout):
            return False
        with closing(sqlite3.connect(chunk_uri(path, 'ro'), uri=True)) as conn:
            return read_stub(conn) == stub

    def _emptied(self, path: Path) -> bool:
        """Move a chunk file's WAL into the file; False where a reader still needs the WAL."""
        with closing(connect(path, busy_timeout=0.1, wal=False)) as conn:
            try:
                busy, _, _ = conn.execute('PRAGMA wal_checkpoint(TRUNCATE)').fetchone()
            except sqlite3.OperationalError:
                return False
            return not busy

    def check(self, table: str, *, repair: bool = False) -> CheckReport:
        """Verify sealed bounds, and report orphan files, chunks left dirty, and stale claims.

        With `repair`, only claims it can tell are stale are cleared: those whose owner is a
        process on this host that has exited, and any dirty count beyond the chunk's claims
        (a write cycle takes its count and its claim in one transaction, so such a count has
        no live owner). In the same index transaction each such chunk gets the bounds its file
        records and a new version (the dead writer may have committed), so no reader sees it
        clean with old bounds. A sealed chunk whose bounds are still wrong is recomputed
        exactly. Claims by live owners, or by another host's processes, are left alone.
        """
        if repair:
            self.writes()
        info = self.info(table)
        name = quote(table)
        report = CheckReport(table)
        stale = [claim for claim in self.claims(table) if not _alive(claim.host, claim.pid)]
        unclaimed_sql = (
            f'SELECT id, dirty - (SELECT count(*) FROM "_claim" c '
            f'WHERE c.tbl = ? AND c.chunk = t.id) FROM {name} t WHERE dirty > 0'
        )
        repaired: set[uuid.UUID] = set()
        if repair:
            # One index transaction: drop the stale claims, lower each dirty count by its
            # excess, and give each chunk it touched the bounds its file records (_bounds widens
            # with every committed write, the dead writer's included) and a new version.
            with immediate(self.index):
                touched: dict[bytes, int] = {}
                for claim in stale:
                    gone = self.index.execute(
                        'DELETE FROM "_claim" WHERE token = ?', (claim.token,)
                    )
                    if gone.rowcount == 1:
                        touched[claim.chunk.bytes] = touched.get(claim.chunk.bytes, 0) + 1
                for chunk_bytes, excess in self.index.execute(unclaimed_sql, (table,)).fetchall():
                    if excess > 0:
                        touched[chunk_bytes] = touched.get(chunk_bytes, 0) + excess
                for chunk_bytes, count in touched.items():
                    chunk_id = as_uuid(chunk_bytes)
                    path = chunk_path(self.path, table, chunk_id)
                    bounds: Bounds = {}
                    if path.exists():
                        with closing(
                            sqlite3.connect(
                                chunk_uri(path, 'ro'), uri=True, timeout=self.busy_timeout
                            )
                        ) as conn:
                            bounds = read_bounds(conn) or {}
                    sets, params = _bounds_update(info, bounds)
                    tail = 'dirty = max(dirty - ?, 0), version = version + 1'
                    sets = f'{sets}, {tail}' if sets else tail
                    self.index.execute(
                        f'UPDATE {name} SET {sets} WHERE id = ?', [*params, count, chunk_bytes]
                    )
                    repaired.add(chunk_id)
        else:
            report.stale_claims = stale
            report.unclaimed = [
                as_uuid(chunk_bytes)
                for chunk_bytes, excess in self.index.execute(unclaimed_sql, (table,))
                if excess > 0
            ]
        labels = [label for column in info.stats for label in bound_columns(column)]
        select = ', '.join(quote(label) for label in labels)
        rows = self.index.execute(
            f'SELECT id, state, dirty, replica, offloaded IS NOT NULL, {select} FROM {name} '
            'ORDER BY id'
        ).fetchall()
        known_files = {f'{as_uuid(row[0])}.db' for row in rows}
        known_files |= {
            replica_path(self.path, table, as_uuid(row[0]), row[3]).name
            for row in rows
            if row[3] is not None
        }
        deferred = {row[0] for row in self.index.execute('SELECT path FROM "_deferred"')}
        folder = self.path / table
        if repair:  # a second name of a chunk's file, left by a maker that died after the link
            for path in second_names(folder, known_files):
                path.unlink(missing_ok=True)
                report.removed.append(path)
        for path in sorted(folder.iterdir()) if folder.exists() else []:
            if path.name.endswith(('-wal', '-shm', '-journal')) or creating(path):
                continue  # a chunk being made: it appears under its own name when whole
            if path.name.startswith('.') and path.name.endswith(STAGED):
                if repair and self._stale(path):  # its maker died before it was in place
                    path.unlink(missing_ok=True)
                    report.removed.append(path)
                continue
            if path.name in known_files or f'{table}/{path.name}' in deferred:
                continue
            report.orphans.append(path)
        report.repaired.extend(sorted(repaired))
        waiting = {row[0] for row in self.index.execute('SELECT path FROM "_stub"')}
        for chunk_bytes, state, dirty, replica, away, *stored in rows:
            chunk_id = as_uuid(chunk_bytes)
            broken = False
            if away:  # its rows are in the target, which `verify` checks
                marked = replica is not None and is_marker(
                    replica_path(self.path, table, chunk_id, replica)
                )
                self._check_offloaded(table, chunk_id, marked, waiting, report, repair)
                continue
            if dirty:
                report.dirty.append(chunk_id)
            if state != 'sealed' or dirty:  # a live writer's bounds reach the row at release
                continue
            path = chunk_path(self.path, table, chunk_id)
            if not path.exists():
                report.missing.append(chunk_id)
                continue
            if is_stub(path, busy_timeout=self.busy_timeout):
                report.stubs.append(chunk_id)
                continue
            with closing(
                sqlite3.connect(chunk_uri(path, 'ro'), uri=True, timeout=self.busy_timeout)
            ) as conn:
                actual, _ = compute_bounds(conn, info)
            problems = self._bound_problems(info, actual, stored)
            if problems:  # look again: a writer may have released since the first read
                again = self.index.execute(
                    f'SELECT state, dirty, {select} FROM {name} WHERE id = ?', (chunk_bytes,)
                ).fetchone()
                if again is None or again[0] != 'sealed' or again[1]:
                    problems = []
                elif list(again[2:]) != stored:
                    problems = self._bound_problems(info, actual, list(again[2:]))
            for column, problem in problems:
                broken = True
                report.bad_bounds.append((chunk_id, column, problem))
            if repair and broken:
                with closing(self._open_chunk(info, chunk_id)) as conn:
                    rebound(conn, info)
                    with immediate(self.index):
                        sets, params = _bounds_update(info, read_bounds(conn) or {})
                        self.index.execute(
                            f'UPDATE {name} SET {sets}, version = version + 1 WHERE id = ?',
                            [*params, chunk_bytes],
                        )
                if chunk_id not in repaired:
                    report.repaired.append(chunk_id)
                report.bad_bounds = [item for item in report.bad_bounds if item[0] != chunk_id]
        return report

    def _check_offloaded(
        self,
        table: str,
        chunk_id: uuid.UUID,
        marked: bool,
        waiting: set[str],
        report: CheckReport,
        repair: bool,
    ) -> None:
        """check() for one offloaded chunk: whether its stub and its marker are in place, or
        wait for gc."""
        report.offloaded += 1
        path = chunk_path(self.path, table, chunk_id)
        if is_stub(path, busy_timeout=self.busy_timeout) and marked:
            return
        if f'{table}/{path.name}' in waiting:
            report.unswapped.append(chunk_id)
        elif repair:
            self._queue_stub(table, chunk_id, self.clock(), 0.0)
            report.repaired.append(chunk_id)
            report.unswapped.append(chunk_id)
        else:
            report.unstubbed.append(chunk_id)

    def _queue_stub(self, table: str, chunk_id: uuid.UUID, now: datetime, grace: float) -> None:
        """Queue an offloaded chunk's file for gc to replace by its stub once grace has passed."""
        self.index.execute(
            'INSERT OR REPLACE INTO "_stub" (path, tbl, chunk, after) VALUES (?, ?, ?, ?)',
            (
                f'{table}/{chunk_id}.db',
                table,
                chunk_id.bytes,
                format_time(now + timedelta(seconds=grace)),
            ),
        )

    def _stale(self, path: Path) -> bool:
        """Whether a file staged for a chunk's name is an hour old: its maker is gone."""
        try:
            return time.time() - path.stat().st_mtime > 3600
        except FileNotFoundError:
            return False

    def _bound_problems(
        self, info: HyperInfo, actual: dict[str, Any], stored: list[Any]
    ) -> list[tuple[str, str]]:
        """Each stats column whose stored bounds fail to cover the actual ones, and why."""
        found = []
        for position, column in enumerate(info.stats):
            low, high, nulls = stored[3 * position : 3 * position + 3]
            if problem := self._outside(actual[column], (low, high, nulls)):
                found.append((column, problem))
        return found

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
