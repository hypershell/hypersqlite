# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""A transaction over ordinary tables: `with db.transaction() as tx:`.

Ordinary tables all live in index.db, so one SQLite transaction covers them. The block holds
one connection of its own from open to close, with index.db's write lock taken when it opens
(BEGIN IMMEDIATE), so a block that reads and then writes cannot fail halfway. Every call on an
ordinary model runs on that connection, each in a savepoint, under one lock: a read sees the
block's own writes, and two calls (from threads, or gathered awaits) never use the connection at
once. A hyper table cannot join: each chunk is its own file, and SQLite does not commit across
files atomically in WAL mode. Its reads stand outside the block, on committed data; its writes
are refused.

The thread or task that opened a block is marked (a context variable): a write through the
store itself from there would wait on the block's own lock, so it raises at once instead.
"""

from __future__ import annotations

import itertools
import sqlite3
import threading
from collections.abc import Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from pathlib import Path
from typing import Any

from hypersqlite.catalog import connect
from hypersqlite.errors import TransactionError
from hypersqlite.execute import Executor, Fragment

__all__ = ['Block', 'BlockExecutor', 'held', 'hold']

# the index.db paths on which this thread or task holds an open block
_HELD: ContextVar[frozenset[str]] = ContextVar('hypersqlite_blocks', default=frozenset())
_NAMES = itertools.count()


def held(path: Path) -> bool:
    """Whether this thread or task holds an open block on the site at `path` (index.db)."""
    return str(path) in _HELD.get()


@contextmanager
def hold(path: Path) -> Iterator[None]:
    """Mark this thread or task as holding a block on `path` for the body."""
    token = _HELD.set(_HELD.get() | {str(path)})
    try:
        yield
    finally:
        _HELD.reset(token)


class Block:
    """One open transaction on index.db: its connection, its lock, and whether it is open."""

    def __init__(self, path: Path, *, busy_timeout: float, authorizer: Any) -> None:
        self.path = path
        self.lock = threading.RLock()
        self.open = False
        self.conn = connect(path, busy_timeout=busy_timeout)
        try:
            self.conn.set_authorizer(authorizer)
            self.conn.execute('BEGIN IMMEDIATE')  # the write lock, now: others wait as for any
        except BaseException:
            self.conn.close()
            raise
        self.open = True

    def check(self) -> None:
        if not self.open:
            raise TransactionError('the transaction is closed: use the store, or a new block')

    @contextmanager
    def savepoint(self) -> Iterator[sqlite3.Connection]:
        """One call inside the block: all of it lands, or none of it (the block goes on)."""
        with self.lock:
            self.check()
            name = f'hsq_{next(_NAMES)}'
            self.conn.execute(f'SAVEPOINT {name}')
            try:
                yield self.conn
            except BaseException:
                self.conn.execute(f'ROLLBACK TO {name}')
                self.conn.execute(f'RELEASE {name}')
                raise
            self.conn.execute(f'RELEASE {name}')

    def read(self, sql: str, params: Any) -> list[Any]:
        with self.lock:
            self.check()
            return self.conn.execute(sql, params).fetchall()

    def end(self, commit: bool) -> None:
        """Commit (or roll back) and close; the block is closed either way."""
        with self.lock:
            if not self.open:
                return
            self.open = False
            try:
                if self.conn.in_transaction:
                    self.conn.execute('COMMIT' if commit else 'ROLLBACK')
            except BaseException:
                if self.conn.in_transaction:
                    self.conn.execute('ROLLBACK')
                raise
            finally:
                self.conn.close()


class BlockExecutor(Executor):
    """The store's executor, with ordinary-table fragments read on the block's connection."""

    def __init__(self, base: Executor, block: Block) -> None:  # noqa: D107 - shares base's state
        self.__dict__.update(base.__dict__)  # the same settings and read connections
        self._base, self._block = base, block

    def _ours(self, fragment: Fragment) -> bool:
        return fragment.chunk is None and fragment.path == self._block.path

    def fetch(self, fragment: Fragment, *, keep: bool = True) -> list[Any]:
        if not self._ours(fragment):
            return self._base.fetch(fragment, keep=keep)  # a chunk: committed data
        rows = self._block.read(fragment.sql, fragment.params)
        return fragment.decode(rows) if fragment.decode is not None else rows

    def partials(self, fragments: Any) -> list[list[Any]]:
        if any(self._ours(f) for f in fragments):
            return self.each(fragments)
        return self._base.partials(fragments)  # the base's pool, if any
