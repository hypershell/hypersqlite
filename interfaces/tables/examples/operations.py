# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""Worked example 3: operations, from code and from the `db` commands.

Runs against the prototype (interfaces/tables/proto.py). The `db` commands part runs too:
interfaces/tables/commands.py is the command group written on CmdKit v3 over the prototype,
mounted here in a small application. Data is invented.
"""

import os
import sqlite3
import subprocess
import sys
import tempfile
import time
import warnings
from datetime import UTC, datetime, timedelta
from pathlib import Path

HERE = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(HERE))
import proto as hypersqlite  # noqa: E402 - the prototype stands in for the package
from cmdkit.app import ApplicationGroup  # noqa: E402
from commands import Database, DbCommand  # noqa: E402

SCHEMA = """
CREATE TABLE client (name TEXT PRIMARY KEY, host TEXT NOT NULL, registered TEXT NOT NULL) STRICT;
CREATE TABLE task (
    id BLOB PRIMARY KEY, command TEXT NOT NULL, client TEXT NOT NULL, status TEXT NOT NULL,
    submitted TEXT NOT NULL, finished TEXT, exit_code INTEGER
) STRICT;
CREATE TABLE alert (
    id BLOB PRIMARY KEY, source TEXT NOT NULL, ra REAL NOT NULL, dec REAL NOT NULL,
    mag REAL NOT NULL, score REAL
) STRICT;
"""
START = datetime(2026, 3, 1, 0, 0, tzinfo=UTC)
CRASH = """
import os, sys
sys.path.insert(0, {here!r})
import proto as hypersqlite
store = hypersqlite.Store({site!r}, maintain=False)
with store.table('task').update(bytes.fromhex({row!r})) as conn:
    conn.execute("UPDATE task SET exit_code = 99 WHERE id = ?", (bytes.fromhex({row!r}),))
    os._exit(1)  # killed inside the write: the chunk stays dirty, the claim stays behind
"""


class Clock:
    def __init__(self) -> None:
        self.now = START

    def __call__(self) -> datetime:
        return self.now


class Pipeline(ApplicationGroup):
    """An application that lists the db commands among its own."""

    name = 'pipeline'
    config_files = ()
    commands = (DbCommand,)


def fill(store: hypersqlite.Store, clock: Clock, oracle: sqlite3.Connection) -> None:
    """Six hours of tasks and alerts, a maintenance pass each hour."""
    store.index.executescript(SCHEMA)
    oracle.executescript(SCHEMA)
    store.table('task').make_hyper('64K', no_stats=['command'])
    store.table('alert').make_hyper('@hourly', columnar_after='2h')
    for minute in range(0, 360, 6):
        clock.now = START + timedelta(minutes=minute)
        store.table('task').insert(
            {
                'command': f'run {minute}-{n}',
                'client': 'c1',
                'status': 'queued',
                'submitted': f'{clock.now:%H:%M}',
            }
            for n in range(40)
        )
        rows = [
            {'source': 'survey-a', 'ra': n * 1.0, 'dec': 0.0, 'mag': 15 + n % 5, 'score': 0.5}
            for n in range(100)
        ]
        ids = store.table('alert').insert(rows)
        oracle.executemany(
            'INSERT INTO alert VALUES (?, ?, ?, ?, ?, ?)',
            [(i.bytes, *r.values()) for i, r in zip(ids, rows, strict=True)],
        )
        if minute % 60 == 54:
            store.maintain()


def main(folder: Path) -> None:
    clock = Clock()
    oracle = sqlite3.connect(':memory:', isolation_level=None)
    store = hypersqlite.Store(folder / 'site', clock=clock, maintain=False)
    fill(store, clock, oracle)
    tasks, alerts = store.table('task'), store.table('alert')
    clock.now = START + timedelta(hours=6, minutes=1)

    # 1. Rotate now; seal what is due; warm the replicas that are due; collect deferred files.
    print(f'rotated task: new active chunk {tasks.rotate()}')
    print(f'rotated alert when due: {alerts.rotate_due()}')
    clock.now += timedelta(minutes=2)
    print(f'sealed: task {len(tasks.seal_due())}, alert {len(alerts.seal_due())}')
    print(f'warmed alert: {len(alerts.warm_due())} (task has no columnar_after)')
    clock.now += timedelta(minutes=2)
    print(f'collected {len(store.gc())} deferred files')
    # The same work as a long-running process does it: a background thread, under the lease.
    tasks.rotate()
    clock.now += timedelta(minutes=2)
    store.start_maintenance(interval=0.05)
    time.sleep(0.3)
    store.stop_maintenance()
    holder = store.site.index.execute('SELECT owner FROM "_lease"').fetchall()
    closing = tasks.info()['chunks'].get('closing', 0)
    print(
        f'background thread sealed the new closing chunk: {closing == 0}; lease free: {not holder}'
    )
    assert closing == 0 and not holder

    # 2. check, a broken bound, repair; then a crashed writer and a live one.
    assert all(report.ok for report in store.check().values())
    sealed = next(chunk for chunk in tasks.plan() if chunk.state == 'sealed')
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter('always')
        store.index.execute(
            "UPDATE task SET submitted_max = '00:00' WHERE id = ?",
            (sealed.id.bytes,),
        )
    print(f'warned: {caught[0].category.__name__}: {caught[0].message}')
    report = tasks.check()
    print(f'check: {report.bad_bounds[0][1]}: {report.bad_bounds[0][2]}')
    print(f'repaired {len(tasks.check(repair=True).repaired)}; ok now: {tasks.check().ok}')

    with sealed as conn:
        (row,) = conn.execute('SELECT id FROM task LIMIT 1').fetchone()
    code = CRASH.format(here=str(HERE), site=str(store.path), row=row.hex())
    killed = subprocess.run([sys.executable, '-c', code], env={**os.environ}, check=False)
    report = tasks.check()
    print(
        f'after a writer died (exit {killed.returncode}): dirty {len(report.dirty)}, '
        f'stale claims {len(report.stale_claims)}'
    )
    with tasks.update(row) as conn:  # a live writer in this process holds the same chunk
        tasks.check(repair=True)
        held = store.site.claims('task')
        print(f'repair with a live writer: the dead claim cleared, {len(held)} live claim kept')
        assert len(held) == 1 and held[0].pid == os.getpid()
    print(f'after the live writer released the chunk: ok {tasks.check().ok}')
    assert tasks.check().ok

    # 3. Drop alerts before 02:30: whole chunks before it go, the straddler is trimmed.
    cutoff = START + timedelta(hours=2, minutes=30)
    report = alerts.drop_before(cutoff)
    oracle.execute('DELETE FROM alert WHERE id < ?', (hypersqlite.id_floor(cutoff).bytes,))
    print(
        f'drop before 02:30: {len(report.dropped)} chunks dropped, '
        f'{sum(report.trimmed.values())} rows trimmed from {len(report.trimmed)}'
    )

    # 4. Lose the tracking rows and rebuild them from the chunk files.
    def count() -> int:
        return sum(n for (n,) in alerts.plan().query('SELECT count(*) FROM alert WHERE {where}'))

    before = count()
    assert before == oracle.execute('SELECT count(*) FROM alert').fetchone()[0]
    with warnings.catch_warnings():
        warnings.simplefilter('ignore', hypersqlite.TrackingTableWarning)
        store.index.execute('DELETE FROM alert')
    print(f'tracking rows deleted: plan sees {len(alerts.plan())} chunks')
    print(f'rebuilt {len(alerts.rebuild_index())} chunks; rows {count()} (was {before})')
    assert count() == before

    # 5. info for the site.
    print(hypersqlite.describe(store.info()))
    store.close()

    # The same operations from the db commands an application mounts.
    Database.database_clock = clock
    environ = {'PIPELINE_DATABASE_PATH': str(folder / 'site')}
    clock.now += timedelta(hours=1)
    for argv in (
        ['db', 'rotate', 'task'],
        ['db', 'maintain'],
        ['db', 'warm', 'alert'],
        ['db', 'check'],
        ['db', 'drop', 'alert', '--before', '2026-03-01T04:00:00'],
        ['db', 'drop', 'alert', '--before', '2026-03-01T04:00:00', '--yes'],
        ['db', 'rebuild', 'alert'],
        ['db', 'info'],
    ):
        print(f'$ pipeline {" ".join(argv)}')
        status = Pipeline.main(argv, environ=environ)
        assert status == 0, status


if __name__ == '__main__':
    with tempfile.TemporaryDirectory() as scratch:
        main(Path(scratch))
