# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""Axis 2, rows: tuples (A, today), sqlite3.Row (B), or into= a dataclass (C, prototype).

Scenarios 4 (lookup by key, hyper) and 5 (filter without the key). A msgspec Struct reads the
same as the dataclass here (msgspec is not a dependency, so only the dataclass runs).
"""

from __future__ import annotations

import sqlite3
import uuid
from dataclasses import dataclass

from _fixture import World, build, scratch
from _proto import into, query


@dataclass
class Task:
    id: uuid.UUID
    status: str
    host: str | None
    exit_code: int | None
    duration: float | None
    args: str


TEMPLATE = 'SELECT * FROM task WHERE {where} ORDER BY id'


def s5_tuples(world: World) -> list[tuple]:
    task = world.store.table('task')
    plan = task.plan((task.c.status == 'failed') & (task.c.host == 'n03'))
    return list(plan.query(TEMPLATE))  # (b'\x01\x9c...', 'failed', 'n03', 4, 312.5, '--seed 77')


def s5_row(world: World) -> list[sqlite3.Row]:
    task = world.store.table('task')
    plan = task.plan((task.c.status == 'failed') & (task.c.host == 'n03'))
    return query(plan, TEMPLATE, rows=sqlite3.Row)  # row['status'], row[0], dict(row)


def s5_into(world: World) -> list[Task]:
    task = world.store.table('task')
    plan = task.plan((task.c.status == 'failed') & (task.c.host == 'n03'))
    return query(plan, TEMPLATE, rows=into(Task))  # Task(id=UUID('019c...'), status='failed', ...)


def main() -> None:
    world = build(scratch())
    want = world.oracle.execute(
        "SELECT * FROM task WHERE status = 'failed' AND host = 'n03' ORDER BY id"
    ).fetchall()
    assert s5_tuples(world) == want
    assert [tuple(row) for row in s5_row(world)] == want
    got = s5_into(world)
    assert [(t.id.bytes, t.status, t.host, t.exit_code, t.duration, t.args) for t in got] == want
    print(f'tuples, sqlite3.Row and into=Task: {len(want)} rows each, same as the oracle')
    print(f'  first as Task: {got[0]}')
    world.close()


if __name__ == '__main__':
    main()
