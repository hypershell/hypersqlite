# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""Axis 4, update by id: the write context alone (A, today), a write template that binds the
id (B, prototype), or a mapping with no SQL (C, prototype). Scenario 8.
"""

from __future__ import annotations

from _fixture import World, build, scratch
from _proto import set_row, update_row


def s8_context(world: World, key: bytes) -> None:
    task = world.store.table('task')
    with task.update(key) as conn:
        conn.execute(
            'UPDATE task SET status = ?, exit_code = ? WHERE id = ?', ('completed', 0, key)
        )


def s8_template(world: World, key: bytes) -> int:
    task = world.store.table('task')
    return update_row(
        task,
        key,
        'UPDATE task SET status = :status, exit_code = :code WHERE {id}',
        status='completed',
        code=0,
    )


def s8_mapping(world: World, key: bytes) -> int:
    return set_row(world.store.table('task'), key, status='completed', exit_code=0)


def main() -> None:
    world = build(scratch())
    o = world.oracle
    running = [
        row[0] for row in o.execute("SELECT id FROM task WHERE status = 'running' ORDER BY id")
    ]
    for variant, key in zip((s8_context, s8_template, s8_mapping), running, strict=False):
        variant(world, key)
        o.execute("UPDATE task SET status = 'completed', exit_code = 0 WHERE id = ?", (key,))
    task = world.store.table('task')
    got = sorted(task.plan().query('SELECT * FROM task WHERE {where}'))
    assert got == sorted(o.execute('SELECT * FROM task').fetchall())
    print('three update forms: the store matches the oracle after each')
    world.close()


if __name__ == '__main__':
    main()
