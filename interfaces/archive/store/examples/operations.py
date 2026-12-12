# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""Worked example 3: operations, from code and from the `db` commands.

Both parts run against the prototype: the from-code part on proto.py, the commands part on
commands.py (CmdKit v3) through a small application that mounts the `db` group. The commands
open the site with the real clock, which is later than every injected time here.
"""

from __future__ import annotations

import random
import sqlite3
import sys
import tempfile
import uuid
from datetime import UTC, datetime, timedelta
from pathlib import Path

from cmdkit import ApplicationGroup

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import proto as hypersqlite  # noqa: E402 -- the prototype stands in for the package
from commands import DBCommand  # noqa: E402 -- stands in for hypersqlite.commands

SCHEMA = """CREATE TABLE alert (
    id BLOB PRIMARY KEY,
    source TEXT NOT NULL,
    ra REAL NOT NULL,
    dec REAL NOT NULL,
    mag REAL NOT NULL,
    score REAL
) STRICT"""
INSERT = 'INSERT INTO alert VALUES (:id, :source, :ra, :dec, :mag, :score)'
START = datetime(2026, 3, 2, 0, 0, tzinfo=UTC)


class Alert(hypersqlite.Record, table='alert'):
    id: uuid.UUID | None = None
    source: str
    ra: float
    dec: float
    mag: float
    score: float | None = None


class Clock:
    def __init__(self, now: datetime) -> None:
        self.now = now

    def __call__(self) -> datetime:
        return self.now


class Demo(ApplicationGroup):
    """An application that mounts the db commands."""

    name = 'demo'
    config_files = ()  # read no configuration files: the site comes from DEMO_DATABASE_PATH
    commands = (DBCommand,)


def count(db: hypersqlite.Store) -> int:
    total = 0
    for chunk in db.plan(Alert):
        with chunk as conn:
            total += conn.execute('SELECT count(*) FROM alert').fetchone()[0]
    return total


def main() -> None:
    rng = random.Random(7)
    clock = Clock(START)
    oracle = sqlite3.connect(':memory:')
    oracle.execute(SCHEMA)
    tmp = tempfile.TemporaryDirectory()
    site = Path(tmp.name)
    with hypersqlite.open(site, clock=clock) as db:
        with db.index() as conn:
            conn.execute(SCHEMA)
        db.make_hyper(Alert, rotation='@hourly', stats=[Alert.mag], archive_after='2h')
        for step in range(30):  # five hours of alerts, 200 every 10 minutes
            clock.now = START + timedelta(minutes=10 * step, seconds=1)
            batch = [
                Alert(source='survey', ra=rng.uniform(0, 360), dec=rng.uniform(-90, 90),
                      mag=rng.uniform(13, 21))
                for _ in range(200)
            ]  # fmt: skip
            with db.insert(batch) as conn:
                conn.executemany(INSERT, [hypersqlite.values(alert) for alert in batch])
            oracle.executemany(INSERT, [hypersqlite.values(alert) for alert in batch])
            db.seal()  # as cron would, every few minutes

        # 1. Rotate now; seal what is due; archive what is due; collect deferred files.
        clock.now = START + timedelta(hours=5)
        print(f'rotated: new active chunk {db.rotate(Alert)}')
        clock.now += timedelta(minutes=2)  # past grace (60 s)
        print(f'sealed: {len(db.seal()["alert"])} chunks')
        clock.now = START + timedelta(hours=5, minutes=10)  # chunks sealed before 03:10
        print(f'archived: {len(db.archive()["alert"])} chunks')
        clock.now += timedelta(minutes=2)
        print(f'gc: removed {len(db.gc())} files')

        # 2. Check; break a bound; check reports it; repair it.
        assert all(report.ok for report in db.check().values())
        sealed = next(chunk.id for chunk in db.plan(Alert) if chunk.state == 'sealed')
        try:
            with db.index() as conn:  # the handed-out connection refuses tracking-table writes
                conn.execute('UPDATE alert SET mag_min = 20.5 WHERE id = ?', (sealed.bytes,))
        except sqlite3.DatabaseError as error:
            print(f'index connection: UPDATE alert (tracking table) refused: {error}')
        break_bound(site, sealed)  # an outside program does it anyway
        report = db.check()['alert']
        print(f'check: ok={report.ok} bad_bounds={report.bad_bounds}')
        report = db.check(repair=True)['alert']
        assert db.check()['alert'].ok
        print(f'check --repair: repaired {report.repaired}; now ok')

        # 3. Drop data before 01:30: whole chunks before it go, the 01:00 chunk is trimmed.
        cutoff = START + timedelta(hours=1, minutes=30)
        report = db.drop_before(Alert, cutoff)
        oracle.execute('DELETE FROM alert WHERE id < ?', (hypersqlite.id_floor(cutoff).bytes,))
        expected = oracle.execute('SELECT count(*) FROM alert').fetchone()[0]
        assert count(db) == expected
        print(
            f'drop before {cutoff:%H:%M}: {len(report.dropped)} chunks dropped, '
            f'{sum(report.trimmed.values())} rows trimmed from {len(report.trimmed)}; '
            f'{expected} rows left'
        )

        # 4. Lose the tracking rows and rebuild them from the chunk files.
        lose_tracking(site)
        print(f'tracking rows deleted: plan sees {len(db.plan(Alert))} chunks')
        added = db.rebuild(Alert)
        assert count(db) == expected
        print(f'rebuild: registered {len(added)} chunks; {count(db)} rows readable again')

        # 5. Info for the site.
        print(db.info())
        sealed = next(chunk.id for chunk in db.plan(Alert) if chunk.state == 'sealed')

    # The same steps from the db commands, as cron or an operator would run them. Each entry:
    # what to do first (if anything), the command line, and the exit status it should give.
    before = '2026-03-02T03:00:00+00:00'
    steps = [
        (None, 'db rotate alert', 0),
        (None, 'db check', 0),
        (lambda: break_bound(site, sealed), 'db check', 1),
        (None, 'db check --repair', 0),
        (None, 'db maintain -v', 0),  # the real clock is hours past every chunk: all due
        (None, 'db seal', 0),
        (None, 'db archive alert', 0),
        (None, 'db gc', 0),
        (None, f'db drop alert --before {before}', 2),  # refused without --yes
        (None, f'db drop alert --before {before} --yes', 0),
        (lambda: lose_tracking(site), 'db rebuild alert', 0),
        (None, 'db info', 0),
    ]
    environ = {'DEMO_DATABASE_PATH': str(site)}
    for first, line, expected_status in steps:
        if first is not None:
            first()
        print(f'$ demo {line}', flush=True)
        status = Demo.main(line.split(), environ=environ)
        sys.stderr.flush()
        print(f'(exit {status})', flush=True)
        assert status == expected_status, (line, status)
    tmp.cleanup()


def break_bound(site: Path, chunk: uuid.UUID) -> None:
    """Narrow a sealed chunk's recorded mag range, as a careless outside program might."""
    with sqlite3.connect(site / 'index.db') as raw:
        raw.execute('UPDATE alert SET mag_min = 20.5 WHERE id = ?', (chunk.bytes,))
    raw.close()


def lose_tracking(site: Path) -> None:
    """Delete every tracking row of alert from outside the library."""
    with sqlite3.connect(site / 'index.db') as raw:
        raw.execute('DELETE FROM alert')
    raw.close()


if __name__ == '__main__':
    main()
