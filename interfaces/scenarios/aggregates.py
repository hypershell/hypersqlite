# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""Axis 5, aggregates: combined per chunk in Python (A) or the rule "aggregates go to
.duckdb()" (B). Scenario 7: count and mean duration by status over the last two hours.
"""

from __future__ import annotations

from collections import Counter
from datetime import timedelta

from _fixture import World, build, scratch

from hypersqlite.ids import id_floor


def s7_python(world: World) -> dict[str, tuple[int, float | None]]:
    task = world.store.table('task')
    now = world.clock()
    plan = task.plan(task.c.id.time_between(now - timedelta(hours=2), now))
    template = 'SELECT status, count(*), sum(duration) FROM task WHERE {where} GROUP BY status'
    count, total = Counter(), Counter()
    for status, n, s in plan.query(template):  # one partial row per status per chunk
        count[status] += n
        total[status] += s or 0.0
    return {k: (count[k], total[k] / count[k] if total[k] else None) for k in count}


def s7_duckdb(world: World) -> dict[str, tuple[int, float | None]]:
    task = world.store.table('task')
    now = world.clock()
    plan = task.plan(task.c.id.time_between(now - timedelta(hours=2), now))
    with plan.duckdb() as session:  # one view, `task`, holding exactly the plan's rows
        rows = session.execute(
            'SELECT status, count(*), avg(duration) FROM task GROUP BY status'
        ).fetchall()
    return {status: (n, mean) for status, n, mean in rows}


def s7_duckdb_join(world: World) -> list[tuple]:
    """The same rule with an ordinary table copied in: median duration by rack."""
    task = world.store.table('task')
    with task.plan(task.c.status == 'completed').duckdb(tables=['host']) as session:
        return session.execute(
            'SELECT h.rack, count(*), median(t.duration) FROM task t JOIN host h '
            'ON h.name = t.host GROUP BY h.rack ORDER BY h.rack'
        ).fetchall()


def main() -> None:
    world = build(scratch())
    now = world.clock()
    low, high = id_floor(now - timedelta(hours=2)).bytes, id_floor(now).bytes
    want = {
        s: (n, round(a, 6) if a else a)
        for s, n, a in world.oracle.execute(
            'SELECT status, count(*), avg(duration) FROM task WHERE id >= ? AND id < ? '
            'GROUP BY status',
            (low, high),
        )
    }
    for variant in (s7_python, s7_duckdb):
        got = {k: (n, round(m, 6) if m else m) for k, (n, m) in variant(world).items()}
        assert got == want, (variant.__name__, got, want)
    racks = s7_duckdb_join(world)
    assert [r[:2] for r in racks] == world.oracle.execute(
        'SELECT h.rack, count(*) FROM task t JOIN host h ON h.name = t.host '
        "WHERE t.status = 'completed' GROUP BY h.rack ORDER BY h.rack"
    ).fetchall()
    print(f'per-chunk Python and DuckDB agree with the oracle; medians by rack: {racks}')
    world.close()


if __name__ == '__main__':
    main()
