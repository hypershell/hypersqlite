# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

# Prototype, not the API: the ORM exploration round (interfaces/orm/README.md).

"""Fragments and the chunk executor.

A fragment is one chunk's share of a query, as plain data: the chunk, its SQL and parameters, and
how its rows become values. The executor runs fragments on a thread pool, each worker thread
keeping its own read-only connection per chunk file, and is the bridge to asyncio: a plan runs
in the pool and an event loop awaits it.

Schedules:

- `each`: every fragment in the calling thread, in order (fragments that return rows).
- `all`: every fragment, in parallel; results in fragment order (fragments that return few
  rows: partial aggregates, E15).
- `first`: newest chunk first, one at a time, stopping at the first fragment with a row (`get`).
- `newest`: the n rows with the newest keys. Sequential mode reads chunks newest first and skips
  a chunk whose recorded newest key is older than the n-th row found (as `Plan.latest`);
  parallel mode reads every chunk at once and merges.
"""

from __future__ import annotations

import asyncio
import heapq
import sqlite3
import threading
import uuid
from collections.abc import Callable, Iterable, Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from operator import itemgetter
from pathlib import Path
from typing import Any

from hypersqlite.chunk import chunk_uri
from hypersqlite.ids import register_functions

__all__ = ['Fragment', 'Executor']

type Decode = Callable[[list[tuple]], list[Any]]


@dataclass(frozen=True, slots=True)
class Fragment:
    """One chunk's part of a query: plain data, runnable in any thread or process."""

    chunk: uuid.UUID | None  # None: an ordinary table, read from index.db itself
    path: Path  # the chunk's .db (or index.db)
    sql: str
    params: tuple[Any, ...] = ()
    upper: bytes | None = None  # the chunk's recorded newest key, when sealed and clean
    index: Path | None = None  # index.db, attached read-only as idx (joins to ordinary tables)
    decode: Decode | None = field(default=None, compare=False)  # rows to values; None: tuples
    reach: bytes | None = None  # sealed chunks from Site.walk: no later fragment holds a newer key


class _Connections(threading.local):
    def __init__(self) -> None:
        self.open: dict[tuple[Path, Path | None], sqlite3.Connection] = {}


class Executor:
    """Runs fragments on a thread pool with per-thread, per-chunk read connections."""

    def __init__(self, workers: int = 4) -> None:
        self.workers = workers
        self.pool = ThreadPoolExecutor(workers, thread_name_prefix='hsq-chunk')
        self._local = _Connections()
        self._all: list[sqlite3.Connection] = []
        self._lock = threading.Lock()
        self.fragments_run = 0  # for tests and experiments

    # -- connections

    def connection(self, path: Path, index: Path | None = None) -> sqlite3.Connection | None:
        """This thread's read-only connection to a chunk file (index.db attached when asked).

        None when the file does not exist: a chunk the catalog holds before its first row (a
        new active chunk) has no file yet, and has no rows. Not cached, as the file may appear.
        """
        key = (path, index)
        conn = self._local.open.get(key)
        if conn is None:
            if not path.exists():
                return None
            conn = sqlite3.connect(
                chunk_uri(path, 'ro'), uri=True, isolation_level=None, check_same_thread=False
            )
            register_functions(conn)
            if index is not None and index != path:
                conn.execute('ATTACH DATABASE ? AS idx', (chunk_uri(index, 'ro'),))
            self._local.open[key] = conn
            with self._lock:
                self._all.append(conn)
        return conn

    def fetch(self, fragment: Fragment) -> list[Any]:
        """Run one fragment in the calling thread."""
        conn = self.connection(fragment.path, fragment.index)
        rows = [] if conn is None else conn.execute(fragment.sql, fragment.params).fetchall()
        with self._lock:  # += on an attribute is not atomic across threads (free-threaded)
            self.fragments_run += 1
        return fragment.decode(rows) if fragment.decode is not None else rows

    # -- schedules

    def each(self, fragments: Sequence[Fragment]) -> list[list[Any]]:
        """Every fragment in the calling thread, in order: for fragments that return rows. On a
        build with the GIL, threads fetching rows hand it back and forth once per row (E15)."""
        return [self.fetch(f) for f in fragments]

    def all(self, fragments: Sequence[Fragment]) -> list[list[Any]]:
        """Every fragment in parallel; one result list per fragment, in fragment order."""
        if len(fragments) <= 1 or self.workers == 1:
            return [self.fetch(f) for f in fragments]
        return list(self.pool.map(self.fetch, fragments))

    def first(self, fragments: Sequence[Fragment]) -> Any | None:
        """The first row found, reading fragments in the order given (newest chunk first)."""
        for fragment in fragments:
            rows = self.fetch(fragment)
            if rows:
                return rows[0]
        return None

    def newest(
        self,
        fragments: Iterable[Fragment],
        n: int,
        *,
        key: Callable[[Any], bytes] = itemgetter(0),
        parallel: bool = False,
    ) -> list[Any]:
        """The n rows with the newest keys; each fragment must return its rows key-descending.

        `fragments` come in Site.walk order (live and dirty chunks, then sealed ones by reach
        descending), lazily: the walk stops at the first fragment whose reach is at or before
        the n-th key held, so the rest are never planned. `key` gives a row's key as 16 bytes.
        """
        if n <= 0:
            return []
        if parallel:
            runs = self.all(list(fragments))
            merged = heapq.merge(*runs, key=key, reverse=True)
            return [row for _, row in zip(range(n), merged, strict=False)]
        best: list[tuple[bytes, int, Any]] = []
        for fragment in fragments:
            if len(best) >= n and fragment.reach is not None and fragment.reach <= best[0][0]:
                break  # no chunk from here on holds a key newer than the n-th row found
            if len(best) >= n and fragment.upper is not None and fragment.upper < best[0][0]:
                continue  # nothing in this chunk is newer than the n-th row found
            for row in self.fetch(fragment):
                found = key(row)
                if len(best) < n:
                    heapq.heappush(best, (found, len(best), row))
                elif found > best[0][0]:
                    heapq.heapreplace(best, (found, best[0][1], row))
                else:
                    break
        return [row for _, _, row in sorted(best, key=itemgetter(0), reverse=True)]

    # -- the asyncio bridge

    async def run(self, fn: Callable[..., Any], *args: Any, **kwargs: Any) -> Any:
        """Run a schedule (or any plan step) in the pool and await it from an event loop.

        The schedule runs in the loop's default executor and fans out on the chunk pool, so it
        never waits on a worker of its own pool (which could deadlock a small pool).
        """
        loop = asyncio.get_running_loop()
        return await loop.run_in_executor(None, lambda: fn(*args, **kwargs))

    # -- lifetime

    def close(self) -> None:
        self.pool.shutdown(wait=True)
        with self._lock:
            for conn in self._all:
                conn.close()
            self._all.clear()

    def __enter__(self) -> Executor:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()


def fragments_newest_first(fragments: Iterable[Fragment]) -> list[Fragment]:
    """Fragments ordered by chunk id, newest first (uuid7 ids sort by creation time)."""
    return sorted(fragments, key=lambda f: f.chunk or uuid.UUID(int=0), reverse=True)
