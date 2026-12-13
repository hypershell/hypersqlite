# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0
# Written against the engine, hypersqlite.tables, beneath the typed surface (examples/scenarios.py
#   is the typed surface). Whether the engine is public is not ruled.

"""Worked example 1: a task queue.

Every result is checked against a plain single-file SQLite database that
receives the same writes. Data is invented.
"""

import random
import sqlite3
import tempfile
from collections import Counter
from datetime import UTC, datetime, timedelta
from pathlib import Path

import hypersqlite.tables

SCHEMA = """
CREATE TABLE client (name TEXT PRIMARY KEY, host TEXT NOT NULL, registered TEXT NOT NULL) STRICT;
CREATE TABLE task (
    id BLOB PRIMARY KEY,
    command TEXT NOT NULL,
    client TEXT NOT NULL,
    status TEXT NOT NULL,
    submitted TEXT NOT NULL,
    finished TEXT,
    exit_code INTEGER
) STRICT;
"""


class Clock:
    """An injected clock, so the run is repeatable."""

    def __init__(self) -> None:
        self.now = datetime(2026, 1, 5, 8, 0, tzinfo=UTC)

    def __call__(self) -> datetime:
        return self.now

    def advance(self, **delta: float) -> None:
        self.now += timedelta(**delta)


def stamp(when: datetime) -> str:
    return when.strftime('%Y-%m-%dT%H:%M:%S.%f')[:-3] + 'Z'


def main(folder: Path) -> None:
    clock = Clock()
    rng = random.Random(7)
    oracle = sqlite3.connect(folder / 'oracle.db', isolation_level=None)
    oracle.executescript(SCHEMA)

    # 1. A new site, both tables, three clients, task made hyper with stats on the columns
    #    reads filter by. Nothing runs in the background: maintenance is called below.
    store = hypersqlite.tables.Store(folder / 'site', clock=clock)
    store.index.executescript(SCHEMA)
    clients = store.table('client')
    rows = [
        {'name': f'c{n}', 'host': f'node{n:02d}.example.org', 'registered': stamp(clock())}
        for n in (1, 2, 3)
    ]
    clients.insert(rows)
    oracle.executemany('INSERT INTO client VALUES (:name, :host, :registered)', rows)
    tasks = store.table('task')
    policy = tasks.make_hyper('64K', stats=['client', 'status', 'submitted', 'exit_code'])
    print(f'task is hyper: rotation {policy.rotation}, stats on {", ".join(policy.stats)}')

    # 2. 3,000 tasks in batches of 100; the library mints the ids.
    ids: list = []
    for batch in range(30):
        new = [
            {
                'command': f'simulate --seed {batch * 100 + n}',
                'client': f'c{1 + (batch * 100 + n) % 3}',
                'status': 'queued',
                'submitted': stamp(clock()),
            }
            for n in range(100)
        ]
        minted = tasks.insert(new)
        oracle.executemany(
            'INSERT INTO task (id, command, client, status, submitted) VALUES (?, ?, ?, ?, ?)',
            [
                (i.bytes, r['command'], r['client'], r['status'], r['submitted'])
                for i, r in zip(minted, new, strict=True)
            ],
        )
        ids += minted
        clock.advance(minutes=1)
    print(f'inserted {len(ids)} tasks into {tasks.info()["chunks"]}')

    # 3. Every task: running, then a finish time, then done or failed. Failures cluster in
    #    batches 12 to 17 (a bad stretch on the cluster), about one task in twenty overall.
    for row_id in ids:
        with tasks.update(row_id) as conn:
            conn.execute("UPDATE task SET status = 'running' WHERE id = ?", (row_id.bytes,))
    oracle.execute("UPDATE task SET status = 'running'")
    clock.advance(minutes=5)
    finished = {}
    for row_id in ids:
        finished[row_id] = stamp(clock())
        with tasks.update(row_id) as conn:
            conn.execute(
                'UPDATE task SET finished = ? WHERE id = ?', (finished[row_id], row_id.bytes)
            )
    oracle.executemany(
        'UPDATE task SET finished = ? WHERE id = ?', [(f, i.bytes) for i, f in finished.items()]
    )

    clock.advance(minutes=2)  # past the grace period: seal every closed chunk
    store.maintain()
    print(f'before the last round: {tasks.info()["chunks"]}')
    outcome = {
        row_id.bytes: (1 if 1200 <= n < 1800 and rng.random() < 0.25 else 0)
        for n, row_id in enumerate(ids)
    }
    for conn, hits in tasks.update_many(ids):  # one write transaction per chunk
        conn.executemany(
            'UPDATE task SET status = ?, exit_code = ? WHERE id = ?',
            [('failed' if outcome[h] else 'done', outcome[h], h) for h in hits],
        )
    oracle.executemany(
        'UPDATE task SET status = ?, exit_code = ? WHERE id = ?',
        [('failed' if code else 'done', code, key) for key, code in outcome.items()],
    )
    print(f'failed: {sum(outcome.values())} of {len(ids)}')

    # 4a. Count by status: one GROUP BY per chunk, summed here.
    counts: Counter = Counter()
    for status, count in tasks.plan().query(
        'SELECT status, count(*) FROM task WHERE {where} GROUP BY status'
    ):
        counts[status] += count
    expected = dict(oracle.execute('SELECT status, count(*) FROM task GROUP BY status'))
    assert dict(counts) == expected, (counts, expected)
    print(f'count by status: {dict(sorted(counts.items()))}')

    # 4b. Tasks submitted in a ten-minute window: a time range on the id, merged in id order.
    start = datetime(2026, 1, 5, 8, 5, tzinfo=UTC)
    window = tasks.plan(tasks.c.id.time_between(start, start + timedelta(minutes=10)))
    found = list(window.merge('SELECT id, submitted FROM task WHERE {where} ORDER BY id'))
    low, high = (
        hypersqlite.predicate.Col('id').time_between(start, start + timedelta(minutes=10)).items
    )
    expected = oracle.execute(
        'SELECT id, submitted FROM task WHERE id >= ? AND id < ? ORDER BY id',
        (low.values[0].bytes, high.values[0].bytes),
    ).fetchall()
    assert found == expected
    print(
        f'submitted {stamp(start)} + 10 min: {len(found)} tasks '
        f'({found[0][1]} .. {found[-1][1]}); chunks kept {len(window)} of {window.considered}'
    )

    # 4c. Failed tasks joined to their client's host (client stays in index.db, as idx).
    failed = tasks.plan(tasks.c.exit_code > 0)
    template = (
        'SELECT t.id, t.command, c.host FROM task AS t JOIN idx.client AS c ON c.name = t.client '
        'WHERE {where:t} ORDER BY t.id'
    )
    found = sorted(failed.query(template))
    expected = oracle.execute(
        'SELECT t.id, t.command, c.host FROM task AS t JOIN client AS c ON c.name = t.client '
        'WHERE t.exit_code > 0 ORDER BY t.id'
    ).fetchall()
    assert found == expected
    assert failed.verify(template) == len(expected)  # the same rows with pruning off
    hosts = Counter(row[2] for row in found)
    print(f'failed tasks by host: {dict(sorted(hosts.items()))}')

    # 5. Explain the failed-task read.
    print(failed.explain())
    assert failed.pruned > 0, 'clustered failures should let some sealed chunks go'
    store.close()
    oracle.close()


if __name__ == '__main__':
    with tempfile.TemporaryDirectory() as scratch:
        main(Path(scratch))
