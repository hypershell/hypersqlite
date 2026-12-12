# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""SKETCH, not run: the same five routes on the alternatives, every name provisional.

Composition B: TEMP-view scoping (no {where}), rows into a msgspec Struct, get, set by
mapping, aggregates in DuckDB, a hypersqlite.aio wrapper, and a maintenance thread started
with the app (the E12 extension route; a subprocess where the extension is missing).
"""

from __future__ import annotations

import uuid
from datetime import UTC, datetime

import msgspec
from litestar import Litestar, get, patch, post
from litestar.exceptions import NotFoundException

from hypersqlite import aio


class Task(msgspec.Struct):
    id: uuid.UUID
    status: str
    host: str | None
    exit_code: int | None
    duration: float | None
    args: str


class Finish(msgspec.Struct):
    status: str
    exit_code: int | None = None


store = aio.Store('/var/lib/tasks', maintain='thread')  # or 'process', or None for cron
task = store.table('task', into=Task)  # every read of this table returns Task


@post('/tasks')
async def create(data: dict) -> dict:
    [key] = await task.insert([{'status': 'queued', 'args': data['args']}])
    return {'id': key}


@get('/tasks/{task_id:uuid}')
async def read(task_id: uuid.UUID) -> Task:
    if (row := await task.get(task_id)) is None:
        raise NotFoundException()
    return row


@patch('/tasks/{task_id:uuid}')
async def finish(task_id: uuid.UUID, data: Finish) -> None:
    if not await task.set(task_id, status=data.status, exit_code=data.exit_code):
        raise NotFoundException()


@get('/tasks')
async def search(status: str | None = None, since: datetime | None = None) -> list[Task]:
    scope = task.where(status=status) if status else task.where()
    if since is not None:
        scope = scope.between(since, datetime.now(UTC))  # on the key's time
    return await scope.newest(100, 'SELECT * FROM task ORDER BY id DESC LIMIT 100')


@get('/stats')
async def stats() -> list[dict]:
    return await task.where().duckdb(
        'SELECT status, count(*) AS count, avg(duration) AS mean_duration FROM task GROUP BY status'
    )


app = Litestar(
    [create, read, finish, search, stats], on_startup=[store.start], on_shutdown=[store.close]
)
