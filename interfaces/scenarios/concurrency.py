# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""Axis 7, async: sync calls in a worker thread (A: what Litestar's sync_to_thread does) or a
hypersqlite.aio wrapper (B, prototype). Scenarios 2, 4 and 8 from an event loop.
"""

from __future__ import annotations

import asyncio

from _fixture import World, build, scratch
from _proto import AsyncTable, get, set_row


async def a_sync_in_thread(world: World) -> tuple:
    task = world.store.table('task')
    [key] = await asyncio.to_thread(task.insert, [{'status': 'queued', 'args': '--seed 9'}])
    await asyncio.to_thread(set_row, task, key, status='running', host='n02')
    return await asyncio.to_thread(get, task, key)


async def b_aio(world: World) -> tuple:
    task = AsyncTable(world.store.table('task'))
    [key] = await task.insert([{'status': 'queued', 'args': '--seed 10'}])
    await task.set(key, status='running', host='n02')
    return await task.get(key)


def main() -> None:
    world = build(scratch())
    for variant in (a_sync_in_thread, b_aio):
        row = asyncio.run(variant(world))
        assert row[1:3] == ('running', 'n02'), row
        print(f'{variant.__name__}: {row[1:]}')
    world.close()


if __name__ == '__main__':
    main()
