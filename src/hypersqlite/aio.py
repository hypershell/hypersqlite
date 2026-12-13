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
from collections.abc import AsyncIterator, Callable, Iterable, Mapping, Sequence
from contextlib import asynccontextmanager
from pathlib import Path
from string.templatelib import Template
from typing import Any, overload

import msgspec

from hypersqlite.block import hold
from hypersqlite.expr import Assign, Where
from hypersqlite.hatch import run
from hypersqlite.planner import Planned
from hypersqlite.query import Query
from hypersqlite.store import Store as SyncStore
from hypersqlite.store import WriteReport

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
        return await asyncio.to_thread(fn, *args, **kwargs)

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
        from that task raises instead of waiting on the block's own lock; other tasks wait for
        the lock as for any.
        """
        view = await self._run(self.sync._begin)  # BEGIN IMMEDIATE may wait: off the loop
        block = view._block
        assert block is not None
        with hold(view._index_path()):
            try:
                yield Store(view)
            except BaseException:
                await asyncio.shield(self._run(block.end, False))
                raise
            await self._run(block.end, True)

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
        self, model: type[M], data: Sequence[Mapping[str, Any] | msgspec.Struct], /
    ) -> list[M]: ...
    @overload
    async def insert_many[M](self, rows: Sequence[M], /) -> list[M]: ...
    async def insert_many(self, rows: Any, data: Any = None, /) -> list[Any]:
        if data is None:
            return await self._run(self.sync.insert_many, rows)
        return await self._run(self.sync.insert_many, rows, data)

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

    async def close(self) -> None:
        await self._run(self.sync.close)

    async def __aenter__(self) -> Store:
        return self

    async def __aexit__(self, *exc: object) -> None:
        await self.close()
