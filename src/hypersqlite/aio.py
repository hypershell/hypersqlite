# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""The awaitable face: `hypersqlite.aio.Store` has the sync store's names and arguments, awaited.

    from hypersqlite.aio import Store

    db = Store('data/site', Task)                    # or hypersqlite.Store(...).aio
    async def search(db: Store, owner: str) -> list[Task]:
        return await db.all(Task.where(Task.owner == owner).newest(50))

One spelling serves both faces: which one a function holds is in its annotation and its import,
not in the call. Each awaited call makes one hop off the event loop, to a thread, and runs
there exactly as the sync call does: rows in that thread, partial aggregates on the store's
pool when the thread rule says so.
"""

from __future__ import annotations

import asyncio
import contextvars
import functools
import os
import uuid
from collections.abc import AsyncIterator, Callable, Iterable, Mapping, Sequence
from contextlib import asynccontextmanager
from pathlib import Path
from string.templatelib import Template
from typing import TYPE_CHECKING, Any, overload

import msgspec

from hypersqlite.block import as_caller, hold, owner
from hypersqlite.expr import Assign, Column, Where
from hypersqlite.hatch import run
from hypersqlite.planner import Planned
from hypersqlite.query import Query
from hypersqlite.store import Store as SyncStore
from hypersqlite.store import WriteReport

if TYPE_CHECKING:
    from hypersqlite.backup import BackupReport, Target
    from hypersqlite.offload import OffloadReport, RetargetReport

__all__ = ['Store']


class Store:
    """A store, awaitable: `Store(path, *models, **options)`, or `Store(sync_store)`."""

    sync: SyncStore

    def __init__(self, store: SyncStore | str | Path, *models: type, **options: Any) -> None:
        if isinstance(store, SyncStore):
            if models or options:
                raise TypeError('Store(sync_store) takes no models or options')
            self.sync = store
        else:
            self.sync = SyncStore(store, *models, **options)

    async def _run(self, fn: Callable[..., Any], *args: Any, **kwargs: Any) -> Any:
        """One hop to a thread, as asyncio.to_thread, with this task named as the caller (so a
        block this task holds is known in that thread, and no other task's is)."""
        loop = asyncio.get_running_loop()
        call = functools.partial(
            contextvars.copy_context().run, as_caller, owner(), fn, *args, **kwargs
        )
        return await loop.run_in_executor(None, call)

    # -- scope

    def scoped(self, *conditions: Where) -> Store:
        """The same store narrowed (see hypersqlite.Store.scoped); no I/O, so not awaited."""
        return Store(self.sync.scoped(*conditions))

    # -- transactions

    @asynccontextmanager
    async def transaction(self) -> AsyncIterator[Store]:
        """`async with db.transaction() as tx:` (see hypersqlite.Store.transaction), every call
        inside it awaited.

        The block holds one connection from open to close, and every statement inside runs on
        it, whichever thread carries the call; two calls in one block (gathered, say) take
        turns on it. The task that opened it is marked, so a write through the store itself
        from that task raises instead of waiting on the block's own lock; other tasks, those
        started inside the block too, wait for the lock as for any.

        A thread cannot be stopped, so cancelling is settled at the edges. A cancel while the
        block waits for its lock rolls back the block that opens later. A cancel while it
        commits lets the commit finish: the block has landed, and the CancelledError rises
        with a note saying so.
        """
        opening = asyncio.ensure_future(self._run(self.sync._begin))  # BEGIN may wait: off-loop
        try:
            view = await asyncio.shield(opening)
        except asyncio.CancelledError:
            opening.add_done_callback(_abandon)
            raise
        block = view._block
        assert block is not None
        with hold(view._index_path(), block):
            try:
                yield Store(view)
            except BaseException:
                await _settle(asyncio.ensure_future(self._run(block.end, False)))
                raise
            try:
                await _settle(asyncio.ensure_future(self._run(block.end, True)))
            except asyncio.CancelledError as error:
                error.add_note('the transaction committed before the cancel took effect')
                raise

    # -- reads

    async def plan(self, query: Query[Any], *, engine: str | None = None) -> Planned:
        return await self._run(self.sync.plan, query, engine=engine)

    async def all[R](self, query: Query[R], *, engine: str | None = None) -> list[R]:
        return await self._run(self.sync.all, query, engine=engine)

    async def first[R](self, query: Query[R]) -> R | None:
        return await self._run(self.sync.first, query)

    async def explain(self, query: Query[Any]) -> str:
        return await self._run(self.sync.explain, query)

    async def get[M](self, model: type[M], key: Any) -> M | None:
        return await self._run(self.sync.get, model, key)

    # -- writes

    @overload
    async def insert[M](self, model: type[M], data: Mapping[str, Any] | msgspec.Struct, /) -> M: ...
    @overload
    async def insert[M](self, row: M, /) -> M: ...
    async def insert(self, row: Any, data: Any = None, /) -> Any:
        if data is None:
            return await self._run(self.sync.insert, row)
        return await self._run(self.sync.insert, row, data)

    @overload
    async def insert_many[M](
        self,
        model: type[M],
        data: Sequence[Mapping[str, Any] | msgspec.Struct],
        /,
        *,
        unless: Column[Any] | None = None,
    ) -> list[M]: ...
    @overload
    async def insert_many[M](
        self, rows: Sequence[M], /, *, unless: Column[Any] | None = None
    ) -> list[M]: ...
    async def insert_many(
        self, rows: Any, data: Any = None, /, *, unless: Column[Any] | None = None
    ) -> list[Any]:
        if data is None:
            return await self._run(self.sync.insert_many, rows, unless=unless)
        return await self._run(self.sync.insert_many, rows, data, unless=unless)

    async def set[M](self, model: type[M], key: Any, *assigns: Assign, **values: Any) -> M | None:
        return await self._run(self.sync.set, model, key, *assigns, **values)

    async def set_where(self, query: Query[Any], *assigns: Assign, **values: Any) -> WriteReport:
        return await self._run(self.sync.set_where, query, *assigns, **values)

    async def set_many(
        self, model: type, changes: Mapping[Any, Mapping[str, Any] | Sequence[Assign]]
    ) -> WriteReport:
        return await self._run(self.sync.set_many, model, changes)

    async def delete(self, model: type, key: Any) -> bool:
        return await self._run(self.sync.delete, model, key)

    async def delete_many(self, model: type, keys: Iterable[Any]) -> WriteReport:
        return await self._run(self.sync.delete_many, model, list(keys))

    async def delete_where(self, query: Query[Any], *, all: bool = False) -> WriteReport:
        return await self._run(self.sync.delete_where, query, all=all)

    # -- the hatch

    @overload
    async def duck(self, template: Template) -> list[tuple[Any, ...]]: ...
    @overload
    async def duck[R](self, template: Template, *, into: type[R]) -> list[R]: ...
    async def duck(self, template: Template, *, into: type | None = None) -> list[Any]:
        self.sync._not_a_block('duck()')
        return await self._run(run, self.sync, template, into)

    # -- upkeep and lifetime

    async def maintain(self, *, keep_lease: bool = False) -> dict[str, Any] | None:
        return await self._run(self.sync.maintain, keep_lease=keep_lease)

    async def set_auto_maintain(self, on: bool, *, every: Any = None) -> None:
        return await self._run(self.sync.set_auto_maintain, on, every=every)

    async def auto_maintain(self) -> dict[str, Any]:
        return await self._run(self.sync.auto_maintain)

    async def backup(
        self, target: Target | str | os.PathLike[str], *, replicas: bool = True
    ) -> BackupReport | None:
        return await self._run(self.sync.backup, target, replicas=replicas)

    async def offload(
        self, target: Target | str | os.PathLike[str], model: type | None = None
    ) -> OffloadReport | None:
        return await self._run(self.sync.offload, target, model)

    async def restore_chunk(
        self,
        model: type,
        chunk: uuid.UUID | str,
        target: Target | str | os.PathLike[str] | None = None,
    ) -> bool | None:
        return await self._run(self.sync.restore_chunk, model, chunk, target)

    async def retarget(
        self, target: Target | str | os.PathLike[str], *, full: bool = False
    ) -> RetargetReport | None:
        return await self._run(self.sync.retarget, target, full=full)

    async def close(self) -> None:
        await self._run(self.sync.close)

    async def __aenter__(self) -> Store:
        return self

    async def __aexit__(self, *exc: object) -> None:
        await self.close()


def _abandon(opening: asyncio.Future[Any]) -> None:
    """A block opened for a caller that was cancelled while it waited: roll it back."""
    if not opening.cancelled() and opening.exception() is None:
        opening.result()._block.end(False)  # a rollback under a lock it holds: no wait


async def _settle(ending: asyncio.Future[Any]) -> None:
    """Wait for a block's end to finish, even through a cancel, then raise what it raised (or
    the cancel)."""
    cancelled: asyncio.CancelledError | None = None
    while not ending.done():
        try:
            await asyncio.shield(ending)
        except asyncio.CancelledError as error:
            cancelled = error
    ending.result()
    if cancelled is not None:
        raise cancelled
