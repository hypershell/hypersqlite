# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

# Prototype, not the API: the ORM exploration round (interfaces/orm/README.md).

"""The scenario sheet's nine scenarios on the ORM prototype, in the target spelling.

Each scenario is one function, written as an application would write it, then checked against
the fixture's oracle (a plain SQLite file that received the same writes). The five server routes
are in `../routes.py`, checked by E18. Run from the repository root:

    uv run --group orm python interfaces/orm/examples/scenarios.py
"""

import asyncio
import sys
import uuid
from datetime import timedelta
from pathlib import Path

import msgspec

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from orm_proto import aio, avg, count  # noqa: E402
from orm_proto.fixture import Host, StatusStats, Task, World, build, oracle_insert  # noqa: E402

from hypersqlite.ids import id_floor  # noqa: E402

# ---------------------------------------------------------------- 1, 2. insert


def s1_insert_ordinary(world: World) -> Host:
    return world.db.insert(Host(name='n07', rack='r1', cores=64))


def s2_insert_hyper(world: World) -> list[Task]:
    one = world.db.insert(Task(owner='ada', status='queued', args='--seed 7'))
    more = world.db.insert([Task(owner='grace', status='queued') for _ in range(3)])
    return [one, *more]  # each with its minted uuid7 id


# ---------------------------------------------------------------- 3, 4. lookup by key


def s3_lookup_ordinary(world: World, name: str) -> Host | None:
    return world.db.get(Host, name)


def s4_lookup_hyper(world: World, key: uuid.UUID) -> Task | None:
    return world.db.get(Task, key)


# ---------------------------------------------------------------- 5, 6. filter, join


def s5_filter(world: World) -> list[Task]:
    return world.db.all(Task.where((Task.status == 'failed') & (Task.host == 'n03')).order(Task.id))


class FailedOn(msgspec.Struct, kw_only=True):
    id: uuid.UUID
    host: str | None
    rack: str


def s6_join(world: World) -> list[FailedOn]:
    return world.db.all(
        Task.where(Task.status == 'failed').join(Host).order(Task.id).into(FailedOn)
    )


# ---------------------------------------------------------------- 7. aggregate


def s7_aggregate(world: World) -> list[StatusStats]:
    return world.db.all(
        Task.where(Task.id.since('2h'))
        .group(Task.status)
        .agg(n=count(), mean=avg(Task.duration))
        .order(Task.status)
        .into(StatusStats)
    )


# ---------------------------------------------------------------- 8. update by id


def s8_update(world: World, key: uuid.UUID) -> Task | None:
    return world.db.set(Task, key, status='completed', exit_code=0)


def s8_update_typed(world: World, key: uuid.UUID) -> Task | None:
    return world.db.set(Task, key, Task.status.to('completed'), Task.exit_code.to(0))


# ---------------------------------------------------------------- 9. newest N


def s9_newest(world: World) -> list[Task]:
    return world.db.all(Task.where(Task.status == 'failed').newest(100))


# ---------------------------------------------------------------- the same, awaited


async def s4_s9_async(db: aio.Store, key: uuid.UUID) -> tuple[Task | None, list[Task]]:
    return await db.get(Task, key), await db.all(Task.where(Task.status == 'failed').newest(100))


# ---------------------------------------------------------------- checks


def ids(rows: list[tuple]) -> list[uuid.UUID]:
    return [uuid.UUID(bytes=row[0]) for row in rows]


def main() -> None:
    world = build()
    oracle = world.oracle
    host = s1_insert_ordinary(world)
    oracle.execute('INSERT INTO host VALUES (?, ?, ?)', (host.name, host.rack, host.cores))
    new = s2_insert_hyper(world)
    oracle_insert(oracle, new)
    assert all(t.id.version == 7 for t in new) and len({t.id for t in new}) == 4

    assert s3_lookup_ordinary(world, 'n07') == host
    assert s3_lookup_ordinary(world, 'nope') is None
    sealed = oracle.execute('SELECT id FROM task ORDER BY id LIMIT 1 OFFSET 3').fetchone()[0]
    for key in (uuid.UUID(bytes=sealed), new[0].id):
        found = s4_lookup_hyper(world, key)
        assert found is not None and found.id == key  # both checkers insist on the None test
    assert s4_lookup_hyper(world, uuid.UUID(int=5)) is None

    want5 = oracle.execute(
        "SELECT id FROM task WHERE status = 'failed' AND host = 'n03' ORDER BY id"
    ).fetchall()
    assert [t.id for t in s5_filter(world)] == ids(want5)
    want6 = oracle.execute(
        'SELECT t.id, t.host, h.rack FROM task t JOIN host h ON h.name = t.host '
        "WHERE t.status = 'failed' ORDER BY t.id"
    ).fetchall()
    assert [(r.id, r.host, r.rack) for r in s6_join(world)] == [
        (uuid.UUID(bytes=i), h, r) for i, h, r in want6
    ]
    got7 = s7_aggregate(world)
    floor = id_floor(world.clock.now - timedelta(hours=2)).bytes
    want7 = oracle.execute(
        'SELECT status, count(*), avg(duration) FROM task WHERE id >= ? GROUP BY status '
        'ORDER BY status',
        (floor,),
    ).fetchall()
    assert len(got7) == len(want7)
    for r, (status, n, mean) in zip(got7, want7, strict=True):
        assert (r.status, r.n) == (status, n)
        assert (r.mean is None) == (mean is None) and abs((r.mean or 0) - (mean or 0)) < 1e-9

    key = uuid.UUID(bytes=sealed)
    row = s8_update(world, key)
    oracle.execute("UPDATE task SET status = 'completed', exit_code = 0 WHERE id = ?", (sealed,))
    assert row is not None and row.status == 'completed' and row.exit_code == 0
    assert s8_update_typed(world, key) == row
    assert s8_update(world, uuid.UUID(int=5)) is None  # no such key: None, nothing written

    want9 = oracle.execute(
        "SELECT id FROM task WHERE status = 'failed' ORDER BY id DESC LIMIT 100"
    ).fetchall()
    assert [t.id for t in s9_newest(world)] == ids(want9)

    got, newest = asyncio.run(s4_s9_async(world.db.aio, key))
    assert got == row and [t.id for t in newest] == ids(want9)

    print('nine scenarios agree with the oracle (sync and awaited)')
    print(world.db.explain(Task.where(Task.status == 'failed').newest(100)))
    world.close()


if __name__ == '__main__':
    main()
