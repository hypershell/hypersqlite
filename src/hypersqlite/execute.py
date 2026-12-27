# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""The executor: runs a plan's per-chunk fragments, in the calling thread or on a small pool.

The thread rule: the store declares the largest pool it may use, and the pool runs only the
per-chunk partials of an aggregate, only when the plan keeps more than `parallel_after` chunks.
Rows, newest N, `get` and every write run in the calling thread. On a build with the GIL, threads
fetching rows hand it back and forth once per row, so rows never gain from threads; partial
aggregates do (E15, E20).

Each thread keeps its own read-only connections to chunk files, at most `connections` of them
(least recently used closed first), and they close when the thread ends (E15 found the
prototype holding one per chunk per thread, forever).
"""

from __future__ import annotations

import heapq
import sqlite3
import threading
import uuid
import weakref
from collections import OrderedDict
from collections.abc import Callable, Iterable, Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from operator import itemgetter
from pathlib import Path
from typing import Any

from hypersqlite.chunk import chunk_uri, inode, reads_only
from hypersqlite.errors import OffloadError
from hypersqlite.guard import ReadConnection, View, library, private, set_view
from hypersqlite.ids import register_functions
from hypersqlite.remote import RemoteRead

__all__ = [
    'Fragment', 'StandIn', 'Executor', 'WORKERS', 'PARALLEL_ROWS', 'CONNECTIONS', 'WALK_ROWS',
]  # fmt: skip

type Decode = Callable[[list[tuple]], list[Any]]

WORKERS = 4  # the largest pool a store may use: partial aggregates, and DuckDB's threads
PARALLEL_ROWS = 10_000  # the pool runs when 2+ chunks average at least this many rows (E20)
CONNECTIONS = 64  # read connections kept open per thread
# A read by key with a bound and a limit walks the key in a chunk where fewer rows than this lie
# past the bound; elsewhere SQLite picks its index (E38).
WALK_ROWS = 4096


@dataclass(frozen=True, slots=True)
class Fragment:
    """One chunk's part of a query: plain data, runnable in any thread."""

    chunk: uuid.UUID | None  # None: an ordinary table, read from index.db itself
    path: Path  # the chunk's .db (or index.db)
    sql: str
    params: tuple[Any, ...] = ()
    upper: bytes | None = None  # the chunk's recorded newest key, when sealed and clean
    index: Path | None = None  # index.db, attached read-only as idx (joins to ordinary tables)
    reach: bytes | None = None  # from Site.walk: no fragment after this one holds a newer key
    rows: int | None = None  # the chunk's recorded rows, when sealed (None while live)
    decode: Decode | None = field(default=None, compare=False)  # rows to values; None: tuples
    # (sql walking the key, a count of the rows past the bound up to WALK_ROWS, its parameters):
    # run instead of `sql` when the count is below WALK_ROWS
    walk: tuple[str, str, tuple[Any, ...]] | None = None
    # under a scope: the view of the table the connection carries, and its guard (guard.py)
    view: View | None = None
    # offloaded chunks: their rows come from this read of the backup target, not from `path`
    remote: RemoteRead | None = field(default=None, compare=False)


@dataclass(frozen=True, slots=True)
class StandIn:
    """A part with no chunk and no file: a reach and nothing else. A map's read puts one before
    each map chunk, with that map chunk's bound, so newest N stops on it without asking a map
    chunk that can name nothing newer than the rows it holds. It opens no connection."""

    reach: bytes


def _close_all(entries: OrderedDict[Any, sqlite3.Connection]) -> None:
    while entries:
        entries.popitem()[1].close()


class _Readers:
    """One thread's read connections: closed when the thread's locals are collected."""

    __slots__ = ('__weakref__', '_finalizer', 'entries', 'files')

    def __init__(self) -> None:
        self.entries: OrderedDict[tuple[Path, Path | None, bool], sqlite3.Connection] = (
            OrderedDict()
        )
        self.files: dict[tuple[Path, Path | None, bool], tuple[int, int] | None] = {}
        self._finalizer = weakref.finalize(self, _close_all, self.entries)

    def close(self) -> None:
        self._finalizer()


class Executor:
    """Runs fragments: in the calling thread, or (partial aggregates past a threshold) a pool."""

    def __init__(
        self,
        workers: int = WORKERS,
        *,
        parallel_rows: int = PARALLEL_ROWS,
        connections: int = CONNECTIONS,
    ) -> None:
        if workers < 1:
            raise ValueError(f'workers must be at least 1, not {workers}')
        if connections < 1:
            raise ValueError(f'connections must be at least 1, not {connections}')
        self.workers = workers
        self.parallel_rows = parallel_rows
        self.connections = connections
        self._pool: ThreadPoolExecutor | None = None
        self._local = threading.local()
        self._readers: weakref.WeakSet[_Readers] = weakref.WeakSet()
        self._lock = threading.Lock()
        self.fragments_run = 0  # for tests and explain

    # -- connections

    def _entries(self) -> OrderedDict[tuple[Path, Path | None, bool], sqlite3.Connection]:
        held = getattr(self._local, 'readers', None)
        if held is None:
            held = self._local.readers = _Readers()
            with self._lock:
                self._readers.add(held)
        return held.entries

    def open_connections(self) -> int:
        """Read connections this thread holds (for tests)."""
        return len(self._entries())

    def connection(self, path: Path, index: Path | None = None) -> sqlite3.Connection | None:
        """This thread's read-only connection to a chunk file (index.db attached when asked).

        None when the file does not exist: a chunk the catalog holds before its first row has
        no file yet, and no rows. A missing file is not remembered, as it may appear.
        """
        return self._connect(path, index, keep=True)[0]

    def _connect(
        self,
        path: Path,
        index: Path | None,
        *,
        keep: bool,
        guarded: bool = False,
        sealed: bool = False,
    ) -> tuple[sqlite3.Connection | None, bool]:
        """A held connection, or a new one: held when `keep` (the least recently used one past
        the bound closes), else transient (True: the caller closes it). `guarded`: one that
        carries a scope's guard, never shared with a read under no scope. `sealed`: a held one
        is used only while its file is still the one under the name, since a sealed chunk's is
        replaced when it is offloaded, and again when it is brought back."""
        entries = self._entries()
        files = self._local.readers.files
        key = (path, index, guarded)
        conn = entries.get(key)
        file = inode(path) if sealed or conn is None else None
        if conn is not None and sealed and files.get(key) != file:
            entries.pop(key).close()
            conn = None
        if conn is not None:
            entries.move_to_end(key)
            return conn, False
        if file is None:
            return None, False
        conn = sqlite3.connect(
            chunk_uri(path, 'ro'),
            uri=True,
            isolation_level=None,
            check_same_thread=False,
            factory=ReadConnection if guarded else sqlite3.Connection,
        )
        try:
            reads_only(conn, path)
            register_functions(conn)
            if index is not None and index != path:
                attach = 'ATTACH DATABASE ? AS idx'
                conn.execute(private(attach) if guarded else attach, (chunk_uri(index, 'ro'),))
            if isinstance(conn, ReadConnection):
                conn.install_guard()  # in place of reads_only's: it refuses every change too
        except BaseException:
            conn.close()
            raise
        if not keep:
            return conn, True
        entries[key], files[key] = conn, file
        while len(entries) > self.connections:
            gone, old = entries.popitem(last=False)
            files.pop(gone, None)
            old.close()
        return conn, False

    def fetch(self, fragment: Fragment, *, keep: bool = True) -> list[Any]:
        """Run one fragment in the calling thread. `keep=False`: a connection not already held
        is opened for this fragment only, and the held ones are left as they are."""
        if fragment.remote is not None:
            rows = fragment.remote.rows()
            with self._lock:
                self.fragments_run += 1
            return fragment.decode(rows) if fragment.decode is not None else rows
        view = fragment.view
        guarded = view is not None and view.guard
        conn, transient = self._connect(
            fragment.path,
            fragment.index,
            keep=keep,
            guarded=guarded,
            sealed=fragment.rows is not None,
        )
        try:
            sql = fragment.sql
            if conn is not None and view is not None:
                set_view(conn, view)  # type: ignore[arg-type]
            if conn is not None and fragment.walk is not None:
                walked, probe, bound = fragment.walk
                with library(conn):  # a count, never returned: the library's own statement
                    (past,) = conn.execute(probe, bound).fetchone()
                if past < WALK_ROWS:
                    sql = walked
            rows = [] if conn is None else conn.execute(sql, fragment.params).fetchall()
        except sqlite3.OperationalError as error:
            if 'is offloaded' not in str(error):
                raise
            raise OffloadError(  # its stub took the file's place since the plan
                'the file of a chunk gave way to its stub while this query ran, its grace shorter '
                'than the query: run it again. If it fails again, index.db is older than the '
                'files (put back from a copy?): `db rebuild TABLE` sets it right'
            ) from None
        finally:
            if transient and conn is not None:
                conn.close()
        with self._lock:
            self.fragments_run += 1
        return fragment.decode(rows) if fragment.decode is not None else rows

    # -- schedules
    #
    # A schedule holds connections for its first `connections` fragments only, and reads the
    # rest through transient ones. Holding them all would evict, in a plan larger than the
    # bound, every connection just before its next use: each run would reopen every chunk
    # (E21: 5 times slower at 64 chunks of 1,000 rows).

    def _keep(self, i: int) -> bool:
        return i < self.connections

    def each(self, fragments: Iterable[Fragment]) -> list[list[Any]]:
        """Every fragment in the calling thread, in order."""
        return [self.fetch(f, keep=self._keep(i)) for i, f in enumerate(fragments)]

    def until(self, fragments: Iterable[Fragment], limit: int) -> list[Any]:
        """Rows from fragments in order, in the calling thread, until `limit` rows are held."""
        out: list[Any] = []
        for i, fragment in enumerate(fragments):
            if len(out) >= limit:
                break
            out += self.fetch(fragment, keep=self._keep(i))
        return out[:limit]

    def parallel(self, fragments: Sequence[Fragment]) -> bool:
        """Whether partials over these fragments run on the pool (the thread rule).

        Two or more fragments whose chunks average `parallel_rows` rows or more. The average is
        over chunks with recorded rows (sealed ones); a plan of live chunks alone stays in order.
        """
        if self.workers < 2 or len(fragments) < 2:
            return False
        known = [f.rows for f in fragments if f.rows is not None]
        return bool(known) and sum(known) >= self.parallel_rows * len(known)

    def partials(self, fragments: Sequence[Fragment]) -> list[list[Any]]:
        """Every fragment of an aggregate; on the pool past the threshold. In fragment order."""
        if not self.parallel(fragments):
            return self.each(fragments)
        with self._lock:
            if self._pool is None:
                self._pool = ThreadPoolExecutor(self.workers, thread_name_prefix='hsq-partial')
            pool = self._pool
        keep = [self._keep(i) for i in range(len(fragments))]
        return list(pool.map(lambda f, k: self.fetch(f, keep=k), fragments, keep))

    def first(self, fragments: Iterable[Fragment]) -> Any | None:
        """The first row found, reading fragments in the order given."""
        for i, fragment in enumerate(fragments):
            rows = self.fetch(fragment, keep=self._keep(i))
            if rows:
                return rows[0]
        return None

    def newest(
        self,
        fragments: Iterable[Fragment | StandIn],
        n: int,
        *,
        key: Callable[[Any], bytes] = itemgetter(0),
    ) -> list[Any]:
        """The n rows with the newest keys; each fragment returns its rows key-descending.

        `fragments` come in Site.walk order (live and dirty chunks, then sealed ones by reach
        descending), lazily: reading stops at the first fragment whose reach is at or before the
        n-th key held, so the rest of the walk is never planned. A stand-in is a reach alone:
        reading may stop on it, and it is never fetched, nor counted among the parts whose
        connections are kept.
        """
        if n <= 0:
            return []
        best: list[tuple[bytes, int, Any]] = []
        i = -1
        for fragment in fragments:
            if len(best) >= n and fragment.reach is not None and fragment.reach <= best[0][0]:
                break  # no chunk from here on holds a key newer than the n-th row held
            if isinstance(fragment, StandIn):
                continue
            i += 1
            if len(best) >= n and fragment.upper is not None and fragment.upper < best[0][0]:
                continue  # nothing in this chunk is newer than the n-th row held
            for row in self.fetch(fragment, keep=self._keep(i)):
                found = key(row)
                if len(best) < n:
                    heapq.heappush(best, (found, len(best), row))
                elif found > best[0][0]:
                    heapq.heapreplace(best, (found, best[0][1], row))
                else:
                    break
        return [row for _, _, row in sorted(best, key=itemgetter(0), reverse=True)]

    # -- lifetime

    def close(self) -> None:
        with self._lock:
            pool, self._pool = self._pool, None
            readers, self._readers = list(self._readers), weakref.WeakSet()
        if pool is not None:
            pool.shutdown(wait=True)
        for held in readers:
            held.close()
        self._local = threading.local()

    def __enter__(self) -> Executor:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()
