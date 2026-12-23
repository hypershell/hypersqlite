# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""Automatic maintenance: one pass, started by an insert, under the `maintain` lease.

A store maintains itself by default. After an insert into a hyper table commits, the insert
looks at when the next pass is due. Most inserts look at a time this process keeps and read
nothing. Once that time has passed, the insert reads the `maintain` lease row in index.db: the
store's switch, its interval, the due time the last pass recorded, and whether a pass holds
the lease. When a pass is due and the lease is free, the insert takes the lease itself (one
short write to index.db), starts a thread for the pass and returns. The thread runs one pass,
`Site.maintain`, the same as `db.maintain()`, renewing the lease as it goes, gives the lease
back, records the next due time (its end plus the interval) and exits. No other pass starts
in any process before that time, and a flag keeps this process from starting a second thread
while one runs. The library keeps no standing thread.

Where the pass runs:

- in the thread, when DuckDB's sqlite extension builds replicas, or when the store is held by
  this process alone (`exclusive=True`: another process cannot open it);
- in a Python subprocess (`main` below) otherwise, as streaming rows through Python
  in a thread stalls the inserts (E12); the thread waits for it and records what it did;
- in the thread without warming replicas when no subprocess can start, or when an exclusive
  store has no extension: the replicas wait for `db.maintain()` or `db maintain`.

The thread is a daemon. When the process exits, or the store closes, the pass stops between
chunks, gives the lease back and records the next due time; at exit the process waits for that
up to EXIT_WAIT seconds. A pass that is killed (the process ends harder, or the wait runs out)
leaves its lease to lapse and its work where a crash would: the next pass finishes it, and no
reader sees a wrong row meanwhile (each step is a transaction).

A pass never raises into an insert. What a pass could not do is in its report (as for
`maintain()`), on the lease row's `error` (`db info` and `auto_maintain()` show it), and on the
`hypersqlite.maintain` logger; a pass that fails outright is recorded the same way.

It is off, in a process, where the environment says so (`HYPERSQLITE_AUTO_MAINTAIN=0`), where
the store is on a network filesystem and not held by this process alone (the lease relies on
SQLite's file locking across processes), and where this release may not write the store (a
newer format). It is off for every process when the store's switch is off
(`set_auto_maintain(False)`): then `db maintain` from cron, or `maintain()`, takes it over.
Rotation stays on the insert path either way.
"""

from __future__ import annotations

import atexit
import ctypes
import json
import logging
import os
import platform
import sqlite3
import subprocess
import sys
import threading
import uuid
import weakref
from contextlib import closing
from datetime import datetime, timedelta
from pathlib import Path
from typing import TYPE_CHECKING, Any

from hypersqlite.catalog import connect, give_lease, held_alone, immediate, take_lease
from hypersqlite.errors import FormatError
from hypersqlite.ids import format_time, parse_time

if TYPE_CHECKING:
    from hypersqlite.tables import Store

__all__ = ['Auto', 'network_filesystem', 'ENV', 'EXIT_WAIT']

ENV = 'HYPERSQLITE_AUTO_MAINTAIN'  # '0', 'off', 'false' or 'no': no automatic pass here
MAINTAIN_EVERY = 60.0  # seconds, as Site.maintain_every()
EXIT_WAIT = 5.0  # seconds an exiting process waits for its pass to stop between chunks
RETRY = 1.0  # seconds before an insert looks again when index.db's write lock was taken
LEASE = 'maintain'
INDEX = 'index.db'

log = logging.getLogger('hypersqlite.maintain')

# Filesystems whose locks SQLite cannot rely on across hosts (Linux /proc/mounts types).
NETWORK = frozenset({
    'nfs', 'nfs4', 'cifs', 'smb3', 'smbfs', 'lustre', 'gpfs', 'beegfs', 'ceph', 'glusterfs',
    'fuse.glusterfs', 'fuse.sshfs', 'fuse.s3fs', 'fuse.gcsfuse', 'fuse.rclone', 'fuse.juicefs',
    '9p', 'afs', 'panfs', 'pvfs2', 'orangefs', 'wekafs', 'davfs', 'fuse.davfs2',
})  # fmt: skip


def network_filesystem(path: Path) -> str | None:
    """The type of a network filesystem `path` lies on, or None (local, or not known)."""
    try:
        if sys.platform.startswith('linux'):
            return _linux_network(path.resolve())
        if sys.platform == 'darwin':
            return _darwin_network(path.resolve())
    except OSError, ValueError, AttributeError:
        return None
    return None


def _linux_network(path: Path) -> str | None:
    best, kind = '', ''
    with open('/proc/self/mounts', encoding='utf-8') as mounts:
        for line in mounts:
            fields = line.split()
            if len(fields) < 3:
                continue
            point = fields[1].replace('\\040', ' ')
            if (str(path) == point or str(path).startswith(point.rstrip('/') + '/')) and len(
                point
            ) >= len(best):
                best, kind = point, fields[2]
    return kind if kind in NETWORK else None


class _Statfs(ctypes.Structure):  # macOS struct statfs (64-bit inodes)
    _fields_ = [
        ('f_bsize', ctypes.c_uint32), ('f_iosize', ctypes.c_int32),
        ('f_blocks', ctypes.c_uint64), ('f_bfree', ctypes.c_uint64),
        ('f_bavail', ctypes.c_uint64), ('f_files', ctypes.c_uint64),
        ('f_ffree', ctypes.c_uint64), ('f_fsid', ctypes.c_int32 * 2),
        ('f_owner', ctypes.c_uint32), ('f_type', ctypes.c_uint32),
        ('f_flags', ctypes.c_uint32), ('f_fssubtype', ctypes.c_uint32),
        ('f_fstypename', ctypes.c_char * 16), ('f_mntonname', ctypes.c_char * 1024),
        ('f_mntfromname', ctypes.c_char * 1024), ('f_flags_ext', ctypes.c_uint32),
        ('f_reserved', ctypes.c_uint32 * 7),
    ]  # fmt: skip


_MNT_LOCAL = 0x00001000


def _darwin_network(path: Path) -> str | None:
    libc = ctypes.CDLL(None, use_errno=True)
    found = _Statfs()
    # this layout is statfs on arm64, and statfs$INODE64 on x86_64 (plain statfs is the old one)
    call = getattr(libc, 'statfs$INODE64') if platform.machine() == 'x86_64' else libc.statfs
    if call(os.fsencode(path), ctypes.byref(found)) != 0:
        return None
    if found.f_flags & _MNT_LOCAL:
        return None
    return found.f_fstypename.decode(errors='replace') or 'network'


_AUTOS: weakref.WeakSet[Auto] = weakref.WeakSet()  # every store's, for exit and fork


def _at_exit() -> None:
    for auto in list(_AUTOS):
        auto.stop(EXIT_WAIT)


def _after_fork() -> None:
    """In a forked child: no pass of the parent's runs here, and its connection is not ours."""
    for auto in list(_AUTOS):
        auto._reset()


atexit.register(_at_exit)
if hasattr(os, 'register_at_fork'):
    os.register_at_fork(after_in_child=_after_fork)


def _every(found: str | None) -> float:
    """The interval a store records, in seconds; the default for none or a bad one."""
    try:
        every = MAINTAIN_EVERY if found is None else float(found)
    except ValueError:
        return MAINTAIN_EVERY
    return every if 0 < every < float('inf') else MAINTAIN_EVERY


def _off_by_environment() -> bool:
    return os.environ.get(ENV, '').strip().lower() in ('0', 'off', 'false', 'no')


class Auto:
    """A store's automatic maintenance in this process (see the module's notes)."""

    def __init__(self, store: Store) -> None:
        self.store = store
        self.path = Path(store.path)
        self.exclusive = held_alone(self.path)
        self.off: str | None = None  # why this process starts no pass, or None
        if _off_by_environment():
            self.off = f'{ENV} is off in this process'
        elif not self.exclusive and (kind := network_filesystem(self.path)) is not None:
            self.off = f'the store is on a network filesystem ({kind})'
        self.last: dict[str, Any] | None = None  # the report of the last pass this process ran
        self.error: str | None = None  # the last failure this process saw, if any
        self.started = 0  # passes this process has started
        self._next: datetime | None = None  # no need to read index.db before this
        self._busy = threading.Lock()  # held from the insert that takes the lease to pass end
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self._away = False  # the pass runs in a subprocess: close() does not wait for it
        self._conn: sqlite3.Connection | None = None
        self._extension: bool | None = None
        _AUTOS.add(self)

    def _reset(self) -> None:
        self._busy = threading.Lock()
        self._stop = threading.Event()
        self._thread = None
        self._away = False
        self._conn = None  # the parent's: dropped, never used or closed here
        self._next = None

    # -- the insert's side

    def poke(self) -> None:
        """After an insert into a hyper table commits: start a pass if one is due. Never raises,
        and never waits for a pass."""
        if self.off is not None:
            return
        try:
            self._poke()
        except Exception as error:  # noqa: BLE001 - never into the insert; recorded, logged
            self._next = self.store.site.clock() + timedelta(seconds=MAINTAIN_EVERY)
            self._failed('checking for a pass', error)  # on the logger and here: no write

    def _poke(self) -> None:
        now = self.store.site.clock()
        if self._next is not None and now < self._next:
            return
        if not self._busy.acquire(blocking=False):
            return  # a pass this process started is running, or another insert is checking
        started = False
        try:
            token = self._take(now)
            if token is not None:
                self._start(token)
                started = True
        finally:
            if not started:
                self._busy.release()

    def _connection(self) -> sqlite3.Connection:
        """index.db with no busy wait: an insert never waits for another writer's lock."""
        if self._conn is None:
            self._conn = connect(self.path / INDEX, busy_timeout=0)
        return self._conn

    def _state(self, conn: sqlite3.Connection) -> tuple[bool, float, Any]:
        """The switch, the interval, and the lease row (owner, expires, due) or None."""
        settings = dict(
            conn.execute(
                'SELECT key, value FROM "_setting" '
                "WHERE key IN ('auto_maintain', 'maintain_every')"
            ).fetchall()
        )
        on = settings.get('auto_maintain', 'on') == 'on'
        every = _every(settings.get('maintain_every'))
        row = conn.execute(
            'SELECT owner, expires, due FROM "_lease" WHERE name = ?', (LEASE,)
        ).fetchone()
        return on, every, row

    def _due(self, now: datetime, on: bool, every: float, row: Any) -> bool:
        """Whether a pass may start now; if not, when to look again."""
        if not on:
            self._next = now + timedelta(seconds=every)  # the switch may be turned on again
            return False
        if row is not None:
            owner, expires, due = row
            if due is not None and parse_time(due) > now:
                self._next = parse_time(due)
                return False
            if owner and parse_time(expires) > now:  # a pass runs elsewhere
                self._next = now + timedelta(seconds=every)
                return False
        return True

    def _take(self, now: datetime) -> str | None:
        """The lease, taken for a new pass, or None when no pass is due or it is held."""
        site = self.store.site
        try:
            site.writes()
        except FormatError as error:
            self.off = str(error)
            return None
        conn = self._connection()
        if not self._due(now, *self._state(conn)):  # read first: most looks take no lock
            return None
        token = f'{os.uname().nodename}:{os.getpid()}:{uuid.uuid4().hex[:12]}'
        expires = format_time(now + timedelta(seconds=_lease_ttl()))
        try:
            with immediate(conn):
                on, every, row = self._state(conn)
                if not self._due(now, on, every, row):
                    return None
                take_lease(conn, LEASE, token, expires)
        except sqlite3.OperationalError as error:
            if 'locked' not in str(error) and 'busy' not in str(error):
                raise
            self._next = now + timedelta(seconds=RETRY)  # another writer holds index.db: later
            return None
        self._next = now + timedelta(seconds=every)
        return token

    def _start(self, token: str) -> None:
        self._stop.clear()
        thread = threading.Thread(target=self._run, args=(token,), name='hsq-maintain', daemon=True)
        self._thread = thread  # before start: the thread clears it as it ends
        try:
            thread.start()
        except BaseException:
            self._thread = None
            try:
                self._give_back(token, wait=0)
            except sqlite3.Error:
                pass  # the lease lapses on its own
            raise
        self.started += 1

    # -- the pass

    def _run(self, token: str) -> None:
        try:
            report = self._pass(token)
            self.last = report
            if report is not None:
                errors = [
                    f'{table}: {error}'
                    for table, done in report.items()
                    if isinstance(done, dict)
                    for error in done.get('errors', [])
                ]
                if errors:
                    log.warning('maintenance of %s: %s', self.path, '; '.join(errors))
        except Exception as error:  # noqa: BLE001 - a failed pass is recorded, never raised
            self._failed('a maintenance pass', error, token)
        finally:
            self._thread = None
            self._away = False
            self._busy.release()

    def _pass(self, token: str) -> dict[str, Any] | None:
        extension = self._has_extension()
        site = self.store.site
        here = (
            self.exclusive
            or extension
            # no interpreter to start (a frozen or embedded program), or a clock the child
            # would not share: the pass runs here, and the replicas wait for maintain()
            or getattr(sys, 'frozen', False)
            or not sys.executable
            or self.store.clock_given
        )
        if not here:
            self._away = True  # stop() no longer waits; then look: one of the two sees the other
        if self._stop.is_set():  # the store closed before the pass began: none runs
            self._give_back(token)
            return None
        if here:
            return self._in_thread(token, warm=extension)
        options = {
            'busy_timeout': site.busy_timeout,
            'extension_directory': None
            if site.extension_directory is None
            else str(site.extension_directory),
            'use_extension': site.use_extension,
            'duckdb_threads': site.duckdb_threads,
        }
        try:
            process = subprocess.Popen(
                [sys.executable, '-c', CHILD, str(self.path), token, json.dumps(options)],
                stdin=subprocess.DEVNULL,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
            )
        except OSError as error:
            log.warning('maintenance of %s runs without replicas here: %s', self.path, error)
            self._away = False
            return self._in_thread(token, warm=False)
        out, err = process.communicate()
        if process.returncode != 0:
            tail = err.decode(errors='replace').strip().splitlines()[-1:] or ['']
            raise RuntimeError(f'the maintenance subprocess exited {process.returncode}: {tail[0]}')
        return json.loads(out) if out.strip() else None

    def _in_thread(self, token: str, *, warm: bool) -> dict[str, Any] | None:
        from hypersqlite.site import Site

        site = self.store.site
        other = Site.open(
            self.path,
            create=False,
            busy_timeout=site.busy_timeout,
            extension_directory=site.extension_directory,
            clock=site.clock,
            use_extension=site.use_extension,
            exclusive=self.exclusive,
        )
        try:
            other._owner = token  # the lease the insert took for this pass
            other.duckdb_threads = site.duckdb_threads
            other.stop = self._stop
            return other.maintain(warm=warm)
        finally:
            other.close()

    def _has_extension(self) -> bool:
        if self._extension is None:
            from hypersqlite.replica import _has_extension, duckdb_connect

            site = self.store.site
            if not site.use_extension:
                self._extension = False
            else:  # a connection of its own: the store's may close while this runs
                with closing(duckdb_connect(site.extension_directory, threads=1)) as duck:
                    self._extension = _has_extension(duck)
        return self._extension

    def _give_back(self, token: str, *, wait: float = 5.0) -> None:
        with closing(connect(self.path / INDEX, busy_timeout=wait)) as conn, immediate(conn):
            give_lease(conn, LEASE, token)

    def _failed(self, what: str, error: BaseException, token: str | None = None) -> None:
        """Record a failure on this object and the logger. A failed pass (`token`, in its
        thread) also records it on the lease row, where every process sees it, with the next
        due time, so a pass that keeps failing runs once an interval, not once per process;
        then it gives the lease back."""
        self.error = f'{what}: {type(error).__name__}: {error}'
        log.error('maintenance of %s: %s', self.path, self.error, exc_info=error)
        if token is None:
            return  # the insert's side: no write, no wait
        try:
            site = self.store.site
            due = format_time(site.clock() + timedelta(seconds=site.maintain_every()))
            with closing(connect(self.path / INDEX, busy_timeout=5.0)) as conn:
                with immediate(conn):
                    conn.execute(
                        'UPDATE "_lease" SET error = ?, due = ? WHERE name = ? AND owner = ?',
                        (self.error, due, LEASE, token),
                    )
                    give_lease(conn, LEASE, token)
        except sqlite3.Error:
            pass  # on the logger and this object: the lease lapses on its own

    # -- the store's side

    def stop(self, wait: float | None = None) -> None:
        """Ask a pass this process runs to stop between chunks, and wait for it (a pass in a
        subprocess carries on)."""
        thread = self._thread
        if thread is None:
            return
        self._stop.set()
        if not self._away:
            thread.join(wait)

    def close(self) -> None:
        self.stop()
        if self._conn is not None:
            self._conn.close()
            self._conn = None

    def state(self) -> dict[str, Any]:
        """The switch, the interval, the next due time, the last pass's error, and why this
        process starts no pass (None: it starts them)."""
        site = self.store.site
        row = site.index.execute(
            'SELECT due, error FROM "_lease" WHERE name = ?', (LEASE,)
        ).fetchone()
        return {
            'on': (site.setting('auto_maintain') or 'on') == 'on',
            'every': site.maintain_every(),
            'due': None if row is None or row[0] is None else parse_time(row[0]),
            'error': None if row is None else row[1],
            'off_here': self.off,
            'running': self._thread is not None,
        }


def _lease_ttl() -> float:
    from hypersqlite.site import LEASE_TTL

    return LEASE_TTL


# The subprocess's program: `-c`, not `-m hypersqlite.auto`, which the package has imported.
CHILD = 'import sys; from hypersqlite.auto import main; sys.exit(main(sys.argv[1:]))'


def main(argv: list[str]) -> int:
    """A pass in a subprocess: SITE OWNER OPTIONS (JSON: the store's busy timeout, extension
    directory, use_extension and DuckDB threads), the lease already taken for OWNER. Prints
    its report as JSON."""
    from hypersqlite.site import Site

    path, token, given = argv[0], argv[1], json.loads(argv[2])
    site = Site.open(
        path,
        create=False,
        busy_timeout=given['busy_timeout'],
        extension_directory=given['extension_directory'],
        use_extension=given['use_extension'],
    )
    try:
        site._owner = token
        site.duckdb_threads = given['duckdb_threads']
        report = site.maintain()
    finally:
        site.close()
    print(json.dumps(report, default=str))
    return 0
