# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""Worked example 1: a task queue. Runs against the prototype (proto.py).

Every result is checked against a plain single-file SQLite database given the same rows.
"""

from __future__ import annotations

import sqlite3
import sys
import tempfile
import time
import uuid
from collections import Counter
from datetime import UTC, datetime, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import proto as hypersqlite  # noqa: E402 -- the prototype stands in for the package

SCHEMA = (
    'CREATE TABLE client (name TEXT PRIMARY KEY, host TEXT NOT NULL, registered TEXT NOT NULL) '
    'STRICT',
    """CREATE TABLE task (
        id BLOB PRIMARY KEY,
        command TEXT NOT NULL,
        client TEXT NOT NULL,
        status TEXT NOT NULL,
        submitted TEXT NOT NULL,
        finished TEXT,
        exit_code INTEGER
    ) STRICT""",
)
CLIENTS = [
    ('alpha', 'node-a.example.org', '2026-03-01T08:00:00Z'),
    ('beta', 'node-b.example.org', '2026-03-01T08:05:00Z'),
    ('gamma', 'node-c.example.org', '2026-03-01T08:10:00Z'),
]
INSERT = (
    'INSERT INTO task (id, command, client, status, submitted, finished, exit_code) '
    'VALUES (:id, :command, :client, :status, :submitted, :finished, :exit_code)'
)


class Task(hypersqlite.Record, table='task'):
    id: uuid.UUID | None = None  # minted by the store on first write
    command: str
    client: str
    status: str = 'queued'
    submitted: str
    finished: str | None = None
    exit_code: int | None = None


class Clock:
    """An injected clock, so times and windows are the same on every run."""

    def __init__(self, now: datetime) -> None:
        self.now = now

    def __call__(self) -> datetime:
        return self.now

    def advance(self, **delta: float) -> datetime:
        self.now += timedelta(**delta)
        return self.now


def stamp(when: datetime) -> str:
    return when.strftime('%Y-%m-%dT%H:%M:%SZ')


def main() -> None:
    clock = Clock(datetime(2026, 3, 2, 9, 0, tzinfo=UTC))
    oracle = sqlite3.connect(':memory:')  # the same rows in one plain SQLite table
    for statement in SCHEMA:
        oracle.execute(statement)
    oracle.executemany('INSERT INTO client VALUES (?, ?, ?)', CLIENTS)

    with tempfile.TemporaryDirectory() as tmp, hypersqlite.open(Path(tmp), clock=clock) as db:
        # 1. Create both tables, insert the clients, mark task hyper (stats are opt-in).
        with db.index() as conn:
            for statement in SCHEMA:
                conn.execute(statement)
            conn.executemany('INSERT INTO client VALUES (?, ?, ?)', CLIENTS)
        db.make_hyper(Task, rotation='64K', stats=[Task.exit_code])

        # 2. 3,000 tasks in batches of 100; the store mints each id as the batch is written.
        tasks: list[Task] = []
        for start in range(0, 3000, 100):
            now = stamp(clock.advance(seconds=100))
            batch = [
                Task(command=f'run.sh {i}', client=CLIENTS[i % 3][0], submitted=now)
                for i in range(start, start + 100)
            ]
            with db.insert(batch) as conn:
                conn.executemany(INSERT, [hypersqlite.values(task) for task in batch])
            oracle.executemany(INSERT, [hypersqlite.values(task) for task in batch])
            tasks += batch
        print(f'inserted {len(tasks)} tasks into {len(db.plan(Task))} chunks')

        # 3a. Round 1, one record at a time: queued -> running.
        began = time.perf_counter()
        for task in tasks:
            task.status = 'running'
            with db.write(task) as conn:
                conn.execute(
                    'UPDATE task SET status = :status WHERE id = :id', hypersqlite.values(task)
                )
        print(f'round 1: 3000 single-record writes in {time.perf_counter() - began:.2f} s')

        # 3b. Round 2, batched by chunk: running -> done (0) or failed (1). A bad stretch of
        # 150 tasks fails, one in twenty.
        clock.advance(minutes=5)
        for i, task in enumerate(tasks):
            task.status, task.exit_code = ('failed', 1) if 2000 <= i < 2150 else ('done', 0)
        set_status = 'UPDATE task SET status = :status, exit_code = :exit_code WHERE id = :id'
        began = time.perf_counter()
        batches = db.update(tasks)
        for batch in batches:
            with batch as conn:
                conn.executemany(set_status, [hypersqlite.values(t) for t in batch.records])
        print(f'round 2: {len(batches)} chunk batches in {time.perf_counter() - began:.2f} s')

        # Seal the closed chunks (their grace has passed), so round 3 lands in sealed chunks.
        clock.advance(minutes=2)
        sealed = db.seal(Task)['task']
        print(f'sealed {len(sealed)} chunks')

        # 3c. Round 3, batched: record when each task finished.
        finished = stamp(clock.advance(minutes=1))
        for task in tasks:
            task.finished = finished
        for batch in db.update(tasks):
            with batch as conn:
                conn.executemany(
                    'UPDATE task SET finished = :finished WHERE id = :id',
                    [hypersqlite.values(t) for t in batch.records],
                )
        oracle.executemany(
            'UPDATE task SET status = :status, exit_code = :exit_code, finished = :finished '
            'WHERE id = :id',
            [hypersqlite.values(task) for task in tasks],
        )

        # 4a. Count by status: every chunk, the application's SQL, partial counts added up.
        counts: Counter[str] = Counter()
        for chunk in db.plan(Task):
            with chunk as conn:
                sql = f'SELECT status, count(*) FROM task WHERE {chunk.where} GROUP BY status'
                counts.update(dict(conn.execute(sql, chunk.params).fetchall()))
        expected = dict(oracle.execute('SELECT status, count(*) FROM task GROUP BY status'))
        assert counts == expected, (counts, expected)
        print(f'count by status: {dict(sorted(counts.items()))}')

        # 4b. Tasks submitted in a ten-minute window: a time range on the id, merged in id order
        # (chunk id ranges may overlap, so plan order is not id order).
        start = datetime(2026, 3, 2, 9, 20, tzinfo=UTC)
        window = db.plan(Task, Task.id.time_between(start, start + timedelta(minutes=10)))
        rows = list(
            window.merged(
                lambda conn, chunk: conn.execute(
                    f'SELECT id, submitted FROM task WHERE {chunk.where} ORDER BY id', chunk.params
                )
            )
        )
        expected_n = oracle.execute(
            'SELECT count(*) FROM task WHERE submitted >= ? AND submitted < ?',
            (stamp(start), stamp(start + timedelta(minutes=10))),
        ).fetchone()[0]
        assert len(rows) == expected_n and rows == sorted(rows)
        print(
            f'submitted {stamp(start)} + 10m: {len(rows)} tasks '
            f'({rows[0][1]} .. {rows[-1][1]}), {len(window)} of '
            f'{window.raw.considered} chunks read'
        )

        # 4c. Failed tasks joined to their client's host. The plan predicate prunes on
        # exit_code (it has stats); status has none, so it only filters rows.
        failed = db.plan(Task, (Task.status == 'failed') & (Task.exit_code == 1))

        def failed_hosts(plan: hypersqlite.Plan) -> list[tuple[bytes, str, str]]:
            found = []
            for chunk in plan:
                with chunk as conn:
                    found += conn.execute(
                        'SELECT t.id, t.command, c.host '
                        f'FROM (SELECT * FROM task WHERE {chunk.where}) AS t '
                        'JOIN idx.client AS c ON c.name = t.client',
                        chunk.params,
                    ).fetchall()
            return sorted(found)

        hosts = failed_hosts(failed)
        expected_rows = oracle.execute(
            'SELECT t.id, t.command, c.host FROM task AS t JOIN client AS c ON c.name = t.client '
            "WHERE t.status = 'failed' AND t.exit_code = 1 ORDER BY t.id"
        ).fetchall()
        assert hosts == expected_rows
        with db.test_mode():  # no pruning: the same answer, or the SQL does not imply the plan
            assert failed_hosts(db.plan(Task, failed.raw.predicate)) == hosts
        print(f'failed tasks: {len(hosts)}, by host {dict(Counter(row[2] for row in hosts))}')

        # 5. Explain the failed-task read.
        print(failed.explain())


if __name__ == '__main__':
    main()
