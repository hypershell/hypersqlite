# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""The store every scenario runs on, and a plain SQLite oracle holding the same rows.

`host` is an ordinary table in index.db; `task` is a hyper table rotated hourly, with four
sealed chunks and an active one. Data is invented. The clock is injected so runs repeat.
"""

from __future__ import annotations

import random
import sqlite3
import tempfile
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path

import hypersqlite.tables

SCHEMA = """
CREATE TABLE host (name TEXT PRIMARY KEY, rack TEXT NOT NULL, cores INTEGER NOT NULL) STRICT;
CREATE TABLE task (
    id BLOB PRIMARY KEY,
    status TEXT NOT NULL,
    host TEXT,
    exit_code INTEGER,
    duration REAL,
    args TEXT NOT NULL
) STRICT;
CREATE INDEX task_status ON task (status);
"""
HOSTS = [(f'n{i:02d}', f'r{1 + i % 2}', 32 * (1 + i % 3)) for i in range(1, 7)]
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
    store: hypersqlite.tables.Store
    oracle: sqlite3.Connection
    clock: Clock

    def close(self) -> None:
        self.store.close()
        self.oracle.close()


def build(folder: Path) -> World:
    clock = Clock()
    rng = random.Random(5)
    store = hypersqlite.tables.Store(folder / 'site', clock=clock)
    store.index.executescript(SCHEMA)
    oracle = sqlite3.connect(folder / 'oracle.db', isolation_level=None)
    oracle.executescript(SCHEMA)
    for db in (store.index, oracle):
        db.executemany('INSERT INTO host VALUES (?, ?, ?)', HOSTS)
    task = store.table('task')
    task.make_hyper('@hourly', stats=['status', 'host'], grace='0s')
    for _ in range(4 * 40):  # four hours, one task every 90 seconds
        status = rng.choices(['completed', 'failed', 'running', 'queued'], [80, 10, 6, 4])[0]
        done = status in ('completed', 'failed')
        row = {
            'id': store.new_id().bytes,
            'status': status,
            'host': None if status == 'queued' else rng.choice(HOSTS)[0],
            'exit_code': (0 if status == 'completed' else rng.randint(1, 9)) if done else None,
            'duration': round(rng.uniform(1, 600), 1) if done else None,
            'args': f'--seed {rng.randrange(1000)}',
        }
        task.insert([row])
        oracle.execute(
            'INSERT INTO task VALUES (:id, :status, :host, :exit_code, :duration, :args)', row
        )
        clock.advance(seconds=90)
    store.maintain()  # rotate and seal what is due
    return World(store, oracle, clock)


def scratch() -> Path:
    return Path(tempfile.mkdtemp(prefix='hsq-scenarios-'))
