# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""Axis 3, lookup by key: a plan on the key (A, today) or table.get / get_many (B, prototype).

Scenarios 3 (ordinary table) and 4 (hyper table). For an ordinary table the application can
also just use store.index, as it does for any SQL on index.db.
"""

from __future__ import annotations

from _fixture import World, build, scratch
from _proto import get, get_many

# ---------------------------------------------------------------- 3. ordinary


def s3_sql(world: World, name: str) -> tuple | None:
    return world.store.index.execute('SELECT * FROM host WHERE name = ?', (name,)).fetchone()


def s3_plan(world: World, name: str) -> tuple | None:
    host = world.store.table('host')
    return next(host.plan(host.c.name == name).query('SELECT * FROM host WHERE {where}'), None)


def s3_get(world: World, name: str) -> tuple | None:
    return get(world.store.table('host'), name)


# ---------------------------------------------------------------- 4. hyper


def s4_plan(world: World, key: bytes) -> tuple | None:
    task = world.store.table('task')
    return next(task.plan(task.c.id == key).query('SELECT * FROM task WHERE {where}'), None)


def s4_get(world: World, key: bytes) -> tuple | None:
    return get(world.store.table('task'), key)


def s4_get_many(world: World, keys: list[bytes]) -> list[tuple]:
    return get_many(world.store.table('task'), keys)


def main() -> None:
    world = build(scratch())
    want_host = world.oracle.execute("SELECT * FROM host WHERE name = 'n04'").fetchone()
    assert s3_sql(world, 'n04') == s3_plan(world, 'n04') == s3_get(world, 'n04') == want_host
    assert s3_get(world, 'nope') is None
    rows = world.oracle.execute('SELECT * FROM task ORDER BY id').fetchall()
    some = [rows[3], rows[70], rows[-1]]  # a sealed chunk, another, the active chunk
    for row in some:
        assert s4_plan(world, row[0]) == s4_get(world, row[0]) == row
    assert s4_get_many(world, [r[0] for r in reversed(some)]) == some
    task = world.store.table('task')
    plan = task.plan(task.c.id == some[1][0])
    print(
        f'lookups agree with the oracle; a key plan reads {len(plan)} of {plan.considered} chunks'
    )
    world.close()


if __name__ == '__main__':
    main()
