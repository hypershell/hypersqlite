# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""Worked example 1: a task queue. Runs against the prototype (proto.py); nothing is a sketch.

Every result is checked against a plain single-file SQLite database given the same rows. At the
end, one late task with a supplied id older than the active chunk goes to the sealed chunk its
id names (route by id).
"""

from __future__ import annotations

import sqlite3
import sys
import tempfile
import time
from collections import Counter
from datetime import UTC, datetime, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import proto as hypersqlite  # noqa: E402 -- the prototype stands in for the package
from proto import col  # noqa: E402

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
    'INSERT INTO task (id, command, client, status, submitted) '
    "VALUES (:id, :command, :client, 'queued', :submitted)"
)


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

    tmp = tempfile.TemporaryDirectory()
    conn = hypersqlite.connect(Path(tmp.name) / 'queue', clock=clock)

    # 1. Both tables are ordinary SQL on the connection; then task becomes hyper.
    with conn:  # stdlib: commits on a clean exit
        for statement in SCHEMA:
            conn.execute(statement)
        conn.executemany('INSERT INTO client VALUES (?, ?, ?)', CLIENTS)
    hypersqlite.make_hyper(conn, 'task', rotation='64K', stats=['exit_code'])

    # 2. 3,000 tasks in batches of 100; the library mints each id at the connection's clock.
    ids = []
    for start in range(0, 3000, 100):
        now = stamp(clock.advance(seconds=100))
        batch = [
            {'id': hypersqlite.new_id(conn).bytes, 'command': f'run.sh {i}',
             'client': CLIENTS[i % 3][0], 'submitted': now}
            for i in range(start, start + 100)
        ]  # fmt: skip
        with hypersqlite.inserting(conn, 'task') as chunk:
            chunk.executemany(INSERT, batch)
        oracle.executemany(INSERT, batch)
        ids += [row['id'] for row in batch]
    print(f'inserted {len(ids)} tasks into {len(hypersqlite.plan(conn, "task"))} chunks')

    # 3a. Round 1, one row at a time: queued -> running.
    began = time.perf_counter()
    for task_id in ids:
        with hypersqlite.updating(conn, 'task', task_id) as chunk:
            chunk.execute("UPDATE task SET status = 'running' WHERE id = ?", (task_id,))
    print(f'round 1: 3000 single-row updates in {time.perf_counter() - began:.2f} s')

    # 3b. Round 2, grouped by chunk: running -> done (0) or failed (1). A bad stretch of 150
    # tasks fails, one in twenty.
    clock.advance(minutes=5)
    outcome = {
        task_id: ('failed', 1) if 2000 <= i < 2150 else ('done', 0) for i, task_id in enumerate(ids)
    }
    set_status = 'UPDATE task SET status = ?, exit_code = ? WHERE id = ?'
    began = time.perf_counter()
    groups = hypersqlite.route(conn, 'task', ids)
    for chunk_id, group in groups.items():
        with hypersqlite.writing(conn, 'task', chunk_id) as chunk:
            chunk.executemany(set_status, [(*outcome[task_id], task_id) for task_id in group])
    print(f'round 2: {len(groups)} chunk batches in {time.perf_counter() - began:.2f} s')

    # Seal the closed chunks (their grace has passed), so round 3 lands in sealed chunks.
    clock.advance(minutes=2)
    sealed = hypersqlite.seal(conn, 'task')['task']
    print(f'sealed {len(sealed)} chunks')

    # 3c. Round 3, grouped: record when each task finished.
    finished = stamp(clock.advance(minutes=1))
    for chunk_id, group in hypersqlite.route(conn, 'task', ids).items():
        with hypersqlite.writing(conn, 'task', chunk_id) as chunk:
            chunk.executemany(
                'UPDATE task SET finished = ? WHERE id = ?', [(finished, i) for i in group]
            )
    oracle.executemany(
        'UPDATE task SET status = ?, exit_code = ?, finished = ? WHERE id = ?',
        [(*outcome[task_id], finished, task_id) for task_id in ids],
    )

    # 4a. Count by status: every chunk, the application's SQL, partial counts added up.
    counts: Counter[str] = Counter()
    for chunk in hypersqlite.plan(conn, 'task'):
        with chunk as c:
            sql = f'SELECT status, count(*) FROM task WHERE {chunk.where} GROUP BY status'
            counts.update(dict(c.execute(sql, chunk.params).fetchall()))
    expected = dict(oracle.execute('SELECT status, count(*) FROM task GROUP BY status'))
    assert counts == expected, (counts, expected)
    print(f'count by status: {dict(sorted(counts.items()))}')

    # 4b. Tasks submitted in a ten-minute window: a time range on the id. Route by id keeps
    # chunk ranges apart, so chunks read in plan order give rows in id order.
    start = datetime(2026, 3, 2, 9, 20, tzinfo=UTC)
    window = hypersqlite.plan(
        conn, 'task', col('id').time_between(start, start + timedelta(minutes=10))
    )
    rows = []
    for chunk in window:
        with chunk as c:
            sql = f'SELECT id, submitted FROM task WHERE {chunk.where} ORDER BY id'
            rows += c.execute(sql, chunk.params).fetchall()
    expected_n = oracle.execute(
        'SELECT count(*) FROM task WHERE submitted >= ? AND submitted < ?',
        (stamp(start), stamp(start + timedelta(minutes=10))),
    ).fetchone()[0]
    assert len(rows) == expected_n and rows == sorted(rows)
    print(
        f'submitted {stamp(start)} + 10m: {len(rows)} tasks ({rows[0][1]} .. {rows[-1][1]}), '
        f'{len(window)} of {window.considered} chunks read'
    )

    # 4c. Failed tasks joined to their client's host. The plan prunes on exit_code (it has
    # stats); status has none, so it only filters rows.
    failed = (col('status') == 'failed') & (col('exit_code') == 1)

    def failed_hosts(prune: bool | None = None) -> list[tuple[bytes, str, str]]:
        found = []
        for chunk in hypersqlite.plan(conn, 'task', failed, prune=prune):
            with chunk as c:
                found += c.execute(
                    'SELECT t.id, t.command, h.host '
                    f'FROM (SELECT * FROM task WHERE {chunk.where}) AS t '
                    'JOIN idx.client AS h ON h.name = t.client',
                    chunk.params,
                ).fetchall()
        return sorted(found)

    hosts = failed_hosts()
    expected_rows = oracle.execute(
        'SELECT t.id, t.command, c.host FROM task AS t JOIN client AS c ON c.name = t.client '
        "WHERE t.status = 'failed' AND t.exit_code = 1 ORDER BY t.id"
    ).fetchall()
    assert hosts == expected_rows
    assert failed_hosts(prune=False) == hosts  # test mode: the same answer without pruning
    print(f'failed tasks: {len(hosts)}, by host {dict(Counter(row[2] for row in hosts))}')

    # 5. Explain the failed-task read.
    print(hypersqlite.explain(conn, 'task', failed))

    # A late task: its id was minted at 09:05 by a producer that was offline. It is older than
    # the active chunk, so it goes to the sealed chunk whose range names it.
    late = hypersqlite.new_id(conn, datetime(2026, 3, 2, 9, 5, tzinfo=UTC))
    owner = hypersqlite.chunk_of(conn, 'task', late)
    row = {
        'id': late.bytes,
        'command': 'run.sh late',
        'client': 'beta',
        'submitted': stamp(clock()),
    }
    with hypersqlite.inserting(conn, 'task') as chunk:
        chunk.execute(INSERT, row)
    oracle.execute(INSERT, row)
    holders = []
    for chunk in hypersqlite.plan(conn, 'task', col('id') == late):
        with chunk as c:
            if c.execute('SELECT 1 FROM task WHERE id = ?', (late.bytes,)).fetchone():
                holders.append(chunk)
    assert [chunk.id for chunk in holders] == [owner.id] and owner.state == 'sealed'
    active = hypersqlite.chunk_of(conn, 'task', hypersqlite.new_id(conn))
    print(
        f'late task {late}: stored in {holders[0].state} chunk {owner.id} '
        f'(the active chunk is {active.id})'
    )
    assert hypersqlite.check(conn, 'task')['task'].ok  # the dirty cycle released, bounds cover it
    print(hypersqlite.info(conn))
    conn.close()
    tmp.cleanup()


if __name__ == '__main__':
    main()
