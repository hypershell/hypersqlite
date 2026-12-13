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

The thread or task that opened a block is marked: a write through the store itself from there
would wait on the block's own lock, so it raises at once instead. The mark is a context
variable naming its owner (the task, else the thread), so a task or thread started inside the
block, which copies the context, is not the owner: it waits for the lock as any other does.
The awaitable store names the calling task as the owner of the thread that carries its call.

SQLite can end a whole transaction on its own (a trigger's RAISE(ROLLBACK), a full disk, an
interrupt). The block then is lost: every write in it is gone, every later call raises, and a
clean exit raises too, so nothing after the loss can land by itself.
"""

from __future__ import annotations

import asyncio
import itertools
import os
import sqlite3
import threading
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from pathlib import Path
from typing import Any

from hypersqlite.catalog import connect
from hypersqlite.errors import TransactionError
from hypersqlite.execute import Executor, Fragment

__all__ = ['Block', 'BlockExecutor', 'as_caller', 'held', 'hold', 'owner']

# the open blocks this context holds: (index.db path, owner, block)
_HELD: ContextVar[tuple[tuple[str, object, Block], ...]] = ContextVar(
    'hypersqlite_blocks', default=()
)
# the task an awaited call was made from, in the thread that carries it
_CALLER: ContextVar[object | None] = ContextVar('hypersqlite_caller', default=None)
_NAMES = itertools.count()


def owner() -> object:
    """Who is calling: the awaiting task that sent this call to a thread, else the running
    task, else the thread."""
    caller = _CALLER.get()
    if caller is not None:
        return caller
    try:
        task = asyncio.current_task()
    except RuntimeError:  # no event loop in this thread
        task = None
    return task if task is not None else threading.current_thread()


def as_caller[T](caller: object, fn: Callable[..., T], /, *args: Any, **kwargs: Any) -> T:
    """Run `fn` with `caller` as its owner (in a copied context: nothing leaks back)."""
    _CALLER.set(caller)
    return fn(*args, **kwargs)


def _key(path: Path) -> str:
    return os.path.realpath(path)


def held(path: Path) -> bool:
    """Whether this thread or task holds an open block on the site at `path` (index.db)."""
    key, me = _key(path), owner()
    return any(p == key and o is me and b.open for p, o, b in _HELD.get())


@contextmanager
def hold(path: Path, block: Block) -> Iterator[None]:
    """Mark this thread or task as holding `block` on `path` for the body."""
    token = _HELD.set((*_HELD.get(), (_key(path), owner(), block)))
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
        self.lost = False  # SQLite ended the transaction itself: nothing in it lands
        self.conn = connect(path, busy_timeout=busy_timeout)
        try:
            self.conn.set_authorizer(authorizer)
            self.conn.execute('BEGIN IMMEDIATE')  # the write lock, now: others wait as for any
        except BaseException:
            self.conn.close()
            raise
        self.open = True

    def check(self) -> None:
        if self.lost:
            raise TransactionError(_LOST)
        if not self.open:
            raise TransactionError('the transaction is closed: use the store, or a new block')

    def _undo(self, name: str) -> None:
        """After a failed call: roll back to its savepoint, or, when SQLite has ended the
        whole transaction, mark the block lost (the caller re-raises the call's own error)."""
        if self.conn.in_transaction:
            try:
                self.conn.execute(f'ROLLBACK TO {name}')
                self.conn.execute(f'RELEASE {name}')
                return
            except sqlite3.Error:
                pass
        self.lost = True
        try:
            if self.conn.in_transaction:
                self.conn.execute('ROLLBACK')
        except sqlite3.Error:
            pass

    @contextmanager
    def savepoint(self) -> Iterator[sqlite3.Connection]:
        """One call inside the block: all of it lands, or none of it (the block goes on)."""
        with self.lock:
            self.check()
            name = f'hsq_{next(_NAMES)}'
            self.conn.execute(f'SAVEPOINT {name}')
            try:
                yield self.conn
                self.conn.execute(f'RELEASE {name}')
            except BaseException:
                self._undo(name)
                raise
            if not self.conn.in_transaction:  # ended by SQLite without an error reaching us
                self.lost = True
                raise TransactionError(_LOST)

    def read(self, sql: str, params: Any) -> list[Any]:
        with self.lock:
            self.check()
            try:
                return self.conn.execute(sql, params).fetchall()
            except BaseException:
                if not self.conn.in_transaction:
                    self.lost = True
                raise

    def end(self, commit: bool) -> None:
        """Commit (or roll back) and close; the block is closed either way. A lost block
        cannot commit: asked to, it raises TransactionError."""
        with self.lock:
            if not self.open:
                return
            self.open = False
            if self.lost:
                self.conn.close()
                if commit:
                    raise TransactionError(_LOST)
                return
            try:
                if self.conn.in_transaction:
                    self.conn.execute('COMMIT' if commit else 'ROLLBACK')
            except BaseException:
                if self.conn.in_transaction:
                    self.conn.execute('ROLLBACK')
                raise
            finally:
                self.conn.close()


_LOST = (
    'SQLite ended the transaction (an error that rolls back the whole transaction): every '
    'write in the block is gone, and nothing more can land in it'
)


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
