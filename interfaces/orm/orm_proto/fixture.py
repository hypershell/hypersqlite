# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

# Prototype, not the API: the ORM exploration round (interfaces/orm/README.md).

"""The models and store every ORM example, scenario and experiment runs on.

The same task data as the scenario sheet's fixture, with an `owner` column for scoping: `host`
is an ordinary table in index.db, `task` a hyper table rotated hourly (four sealed chunks and an
active one). Data is invented; the clock is injected so runs repeat. A plain SQLite file, the
oracle, receives the same rows.
"""

from __future__ import annotations

import random
import sqlite3
import tempfile
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import UUID

import msgspec

from orm_proto import NULL, Col, Hyper, Indexed, Key, Ref, Stat, Store, Table, default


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
    db.insert(HOSTS)
    oracle = sqlite3.connect(folder / 'oracle.db', isolation_level=None)
    from orm_proto.model import info_of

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


__all__ = ['Host', 'Task', 'StatusStats', 'HOSTS', 'OWNERS', 'Clock', 'World', 'build', 'UUID']
