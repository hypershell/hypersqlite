# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""Axis 1, scoping a chunk query: a {where} template (A, today) or a TEMP view (B, prototype).

Scenarios 5 (filter without the key), 6 (join to an ordinary table), 7 (aggregate, SQLite per
chunk) and 9 (newest N), each both ways, checked against the oracle.
"""

from __future__ import annotations

from collections import Counter
from datetime import timedelta

from _fixture import World, build, scratch
from _proto import ViewPlan

from hypersqlite.ids import id_floor

# ---------------------------------------------------------------- 5. filter without the key


def s5_where(world: World) -> list[tuple]:
    task = world.store.table('task')
    plan = task.plan((task.c.status == 'failed') & (task.c.host == 'n03'))
    return list(plan.query('SELECT id, exit_code FROM task WHERE {where} ORDER BY id'))


def s5_view(world: World) -> list[tuple]:
    task = world.store.table('task')
    plan = ViewPlan(task, (task.c.status == 'failed') & (task.c.host == 'n03'))
    return list(plan.query('SELECT id, exit_code FROM task ORDER BY id'))


# ---------------------------------------------------------------- 6. join hyper to ordinary


def s6_where(world: World) -> list[tuple]:
    task = world.store.table('task')
    plan = task.plan(task.c.status == 'failed')
    return list(
        plan.merge(
            'SELECT t.id, h.rack FROM task AS t JOIN idx.host AS h ON h.name = t.host '
            'WHERE {where:t} ORDER BY t.id'
        )
    )


def s6_view(world: World) -> list[tuple]:
    task = world.store.table('task')
    plan = ViewPlan(task, task.c.status == 'failed')
    return list(
        plan.merge(
            'SELECT t.id, h.rack FROM task AS t JOIN idx.host AS h ON h.name = t.host ORDER BY t.id'
        )
    )


# ---------------------------------------------------------------- 7. aggregate, per chunk


def _combine(parts: list[list[tuple]]) -> dict[str, tuple[int, float | None]]:
    count, total = Counter(), Counter()
    for rows in parts:
        for status, n, s in rows:
            count[status] += n
            total[status] += s or 0.0
    return {k: (count[k], total[k] / count[k] if total[k] else None) for k in count}


def s7_where(world: World) -> dict[str, tuple[int, float | None]]:
    task = world.store.table('task')
    now = world.clock()
    plan = task.plan(task.c.id.time_between(now - timedelta(hours=2), now))
    template = (
        'SELECT status, count(*), sum(duration) FROM task WHERE {where} AND status != :q '
        'GROUP BY status'
    )
    return _combine(
        plan.map(
            lambda conn, chunk: conn.execute(*chunk.render(template, {'q': 'queued'})).fetchall()
        )
    )


def s7_view(world: World) -> dict[str, tuple[int, float | None]]:
    task = world.store.table('task')
    now = world.clock()
    plan = ViewPlan(task, task.c.id.time_between(now - timedelta(hours=2), now))
    sql = 'SELECT status, count(*), sum(duration) FROM task WHERE status != ? GROUP BY status'
    return _combine(plan.map(lambda conn, chunk: conn.execute(sql, ('queued',)).fetchall()))


# ---------------------------------------------------------------- 9. newest N


def s9_where(world: World) -> list[tuple]:
    task = world.store.table('task')
    return task.plan().latest(
        5, 'SELECT id, status FROM task WHERE {where} ORDER BY id DESC LIMIT :n', {'n': 5}
    )


def s9_view(world: World) -> list[tuple]:
    task = world.store.table('task')
    return ViewPlan(task).latest(5, 'SELECT id, status FROM task ORDER BY id DESC LIMIT 5')


# ---------------------------------------------------------------- check


def main() -> None:
    world = build(scratch())
    o = world.oracle
    now = world.clock()
    low, high = id_floor(now - timedelta(hours=2)).bytes, id_floor(now).bytes
    expect = {
        5: o.execute(
            "SELECT id, exit_code FROM task WHERE status = 'failed' AND host = 'n03' ORDER BY id"
        ).fetchall(),
        6: o.execute(
            'SELECT t.id, h.rack FROM task AS t JOIN host AS h ON h.name = t.host '
            "WHERE t.status = 'failed' ORDER BY t.id"
        ).fetchall(),
        7: {
            s: (n, a)
            for s, n, a in o.execute(
                'SELECT status, count(*), avg(duration) FROM task WHERE id >= ? AND id < ? '
                "AND status != 'queued' GROUP BY status",
                (low, high),
            )
        },
        9: o.execute('SELECT id, status FROM task ORDER BY id DESC LIMIT 5').fetchall(),
    }
    for number, (a, b) in {
        5: (s5_where, s5_view),
        6: (s6_where, s6_view),
        7: (s7_where, s7_view),
        9: (s9_where, s9_view),
    }.items():
        for variant in (a, b):
            got = variant(world)
            if number == 7:
                got = {k: (n, round(m, 6) if m else m) for k, (n, m) in got.items()}
                want = {k: (n, round(m, 6) if m else m) for k, (n, m) in expect[7].items()}
            else:
                want = expect[number]
            assert got == want, (variant.__name__, got, want)
            print(f'{variant.__name__}: {len(got)} rows, same as the oracle')
    world.close()


if __name__ == '__main__':
    main()
