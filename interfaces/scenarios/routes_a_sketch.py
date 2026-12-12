# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""SKETCH, not run (Litestar is not a dependency): the five routes on today's surface.

Composition A: {where} templates, tuples, plans for lookups, the write context, aggregates in
DuckDB, sync handlers in a worker thread, maintenance from cron (`db maintain`).
"""

from __future__ import annotations

import uuid
from datetime import UTC, datetime

from litestar import Litestar, get, patch, post
from litestar.exceptions import NotFoundException

import hypersqlite

store = hypersqlite.Store('/var/lib/tasks')  # one per process; maintenance runs from cron
task = store.table('task')
COLUMNS = ('id', 'status', 'host', 'exit_code', 'duration', 'args')


def as_json(row: tuple) -> dict:
    record = dict(zip(COLUMNS, row, strict=True))
    record['id'] = str(uuid.UUID(bytes=record['id']))  # keys come back as 16-byte blobs
    return record


@post('/tasks', sync_to_thread=True)
def create(data: dict) -> dict:
    [key] = task.insert([{'status': 'queued', 'args': data['args']}])
    return {'id': str(key)}


@get('/tasks/{task_id:uuid}', sync_to_thread=True)
def read(task_id: uuid.UUID) -> dict:
    plan = task.plan(task.c.id == task_id)
    row = next(plan.query('SELECT * FROM task WHERE {where}'), None)
    if row is None:
        raise NotFoundException()
    return as_json(row)


@patch('/tasks/{task_id:uuid}', sync_to_thread=True)
def finish(task_id: uuid.UUID, data: dict) -> None:
    try:
        with task.update(task_id) as conn:
            conn.execute(
                'UPDATE task SET status = ?, exit_code = ? WHERE id = ?',
                (data['status'], data.get('exit_code'), task_id.bytes),
            )
    except KeyError:
        raise NotFoundException() from None


@get('/tasks', sync_to_thread=True)
def search(status: str | None = None, since: datetime | None = None) -> list[dict]:
    predicate = None
    if status is not None:
        predicate = task.c.status == status
    if since is not None:
        window = task.c.id.time_between(since, datetime.now(UTC))
        predicate = window if predicate is None else predicate & window
    plan = task.plan(predicate)
    rows = plan.latest(100, 'SELECT * FROM task WHERE {where} ORDER BY id DESC LIMIT 100')
    return [as_json(row) for row in rows]


@get('/stats', sync_to_thread=True)
def stats() -> list[dict]:
    with task.plan().duckdb() as session:
        rows = session.execute(
            'SELECT status, count(*), avg(duration) FROM task GROUP BY status'
        ).fetchall()
    return [{'status': s, 'count': n, 'mean_duration': m} for s, n, m in rows]


app = Litestar([create, read, finish, search, stats], on_shutdown=[store.close])
