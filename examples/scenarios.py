# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""Nine scenarios, written as an application writes them, each checked against an oracle.

A host table (ordinary, in index.db) and a task table (hyper, rotated hourly: four sealed
chunks and an active one), with invented data and an injected clock. A plain SQLite file, the
oracle, receives the same writes; every answer is compared with it. Two of them are run again
on the awaitable store, `hypersqlite.aio.Store`, which has the same names.

    uv run python examples/scenarios.py
"""

import asyncio
import random
import sqlite3
import tempfile
import uuid
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path

import msgspec

from hypersqlite import (
    NULL,
    Col,
    Hyper,
    Indexed,
    Key,
    Ref,
    Stat,
    Store,
    Table,
    aio,
    avg,
    count,
    default,
    id_floor,
)
from hypersqlite.model import info_of

# ---------------------------------------------------------------- models and data


class Host(Table):
    name: Key[str]
    rack: Col[str]
    cores: Col[int]


class Task(Hyper, rotate='@hourly', grace='0s'):
    owner: Stat[str]
    status: Stat[str, Indexed]
    host: Ref[Host | None] = NULL
    exit_code: Col[int | None] = NULL
    duration: Col[float | None] = NULL
    args: Col[str] = default('')


class StatusStats(msgspec.Struct):
    status: str
    n: int
    mean: float | None


HOSTS = [Host(name=f'n{i:02d}', rack=f'r{1 + i % 2}', cores=32 * (1 + i % 3)) for i in range(1, 7)]
OWNERS = ['ada', 'grace', 'alan']
START = datetime(2026, 3, 2, 8, 0, tzinfo=UTC)


class Clock:
    def __init__(self) -> None:
        self.now = START

    def __call__(self) -> datetime:
        return self.now

    def advance(self, **delta: float) -> None:
        self.now += timedelta(**delta)


@dataclass
class World:
    db: Store
    oracle: sqlite3.Connection
    clock: Clock
    folder: Path

    def close(self) -> None:
        self.db.close()
        self.oracle.close()


def task_row(rng: random.Random) -> Task:
    status = rng.choices(['completed', 'failed', 'running', 'queued'], [80, 10, 6, 4])[0]
    done = status in ('completed', 'failed')
    return Task(
        owner=rng.choice(OWNERS),
        status=status,
        host=None if status == 'queued' else rng.choice(HOSTS).name,
        exit_code=(0 if status == 'completed' else rng.randint(1, 9)) if done else None,
        duration=round(rng.uniform(1, 600), 1) if done else None,
        args=f'--seed {rng.randrange(1000)}',
    )


def oracle_insert(oracle: sqlite3.Connection, rows: list[Task]) -> None:
    oracle.executemany(
        'INSERT INTO task VALUES (?, ?, ?, ?, ?, ?, ?)',
        [(t.id.bytes, t.owner, t.status, t.host, t.exit_code, t.duration, t.args) for t in rows],
    )


def build(
    folder: Path | None = None, *, hours: int = 4, per_hour: int = 40, seed: int = 5
) -> World:
    folder = folder or Path(tempfile.mkdtemp(prefix='hsq-orm-'))
    clock = Clock()
    rng = random.Random(seed)
    db = Store(folder / 'site', Host, Task, clock=clock)
    db.insert_many(HOSTS)
    oracle = sqlite3.connect(folder / 'oracle.db', isolation_level=None)
    for model in (Host, Task):
        for statement in info_of(model).ddl():
            oracle.execute(statement)
    oracle.executemany(
        'INSERT INTO host VALUES (?, ?, ?)', [(h.name, h.rack, h.cores) for h in HOSTS]
    )
    step = 3600 / per_hour
    for _ in range(hours * per_hour):
        oracle_insert(oracle, [db.insert(task_row(rng))])
        clock.advance(seconds=step)
    db.engine.maintain()  # rotate and seal what is due
    return World(db, oracle, clock, folder)


# ---------------------------------------------------------------- 1, 2. insert


def s1_insert_ordinary(world: World) -> Host:
    return world.db.insert(Host(name='n07', rack='r1', cores=64))


def s2_insert_hyper(world: World) -> list[Task]:
    one = world.db.insert(Task(owner='ada', status='queued', args='--seed 7'))
    more = world.db.insert_many([Task(owner='grace', status='queued') for _ in range(3)])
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


async def s4_s9_awaited(db: aio.Store, key: uuid.UUID) -> tuple[Task | None, list[Task]]:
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

    got, newest = asyncio.run(s4_s9_awaited(world.db.aio, key))
    assert got == row and [t.id for t in newest] == ids(want9)

    print('nine scenarios agree with the oracle (sync and awaited)')
    print(world.db.explain(Task.where(Task.status == 'failed').newest(100)))
    world.close()


if __name__ == '__main__':
    main()
