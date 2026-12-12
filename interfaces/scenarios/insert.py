# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""Axis 9 (added), the insert form: mappings (A, today), SQL in a batch (B, today), or objects
(C, prototype; the gate ruled out db.write(record), revisited only if rows come back as
objects). Scenarios 1 (ordinary table) and 2 (hyper table).
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass

from _fixture import World, build, scratch
from _proto import insert_objects

# ---------------------------------------------------------------- 1. ordinary


def s1_mappings(world: World) -> None:
    world.store.table('host').insert([{'name': 'n07', 'rack': 'r2', 'cores': 64}])


def s1_sql(world: World) -> None:
    with world.store.table('host').batch() as conn:  # a transaction on index.db
        conn.execute('INSERT INTO host VALUES (?, ?, ?)', ('n08', 'r1', 32))


# ---------------------------------------------------------------- 2. hyper


def s2_mappings(world: World) -> list[uuid.UUID]:
    task = world.store.table('task')
    return task.insert([{'status': 'queued', 'args': '--seed 1'}])  # the key is minted


def s2_sql(world: World) -> list[bytes]:
    with world.store.table('task').batch() as conn:  # the active chunk
        rows = conn.execute(
            "INSERT INTO task (id, status, args) VALUES (new_id(), 'queued', '--seed 2') "
            'RETURNING id'
        ).fetchall()
    return [row[0] for row in rows]


@dataclass
class NewTask:
    status: str
    args: str
    id: uuid.UUID | None = None
    host: str | None = None
    exit_code: int | None = None
    duration: float | None = None


def s2_objects(world: World) -> list[uuid.UUID]:
    return insert_objects(world.store.table('task'), [NewTask('queued', '--seed 3')])


def main() -> None:
    world = build(scratch())
    s1_mappings(world)
    s1_sql(world)
    assert world.store.index.execute('SELECT count(*) FROM host').fetchone() == (8,)
    keys = [*s2_mappings(world), *(uuid.UUID(bytes=k) for k in s2_sql(world)), *s2_objects(world)]
    task = world.store.table('task')
    got = list(
        task.plan(task.c.id.isin(keys)).query('SELECT args FROM task WHERE {where} ORDER BY id')
    )
    assert got == [('--seed 1',), ('--seed 2',), ('--seed 3',)]
    print(f'three insert forms; keys {[str(k)[:13] for k in keys]}')
    world.close()


if __name__ == '__main__':
    main()
