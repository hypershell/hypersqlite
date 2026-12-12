# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""Worked example 3: operations, from code and from the `db` commands.

Both parts run against the prototype: the from-code part on proto.py, the commands part on
commands.py (CmdKit v3) through a small application that mounts the `db` group. Nothing here
is a sketch. The commands open the site with the real clock, which is later than every
injected time here, so everything is due for them.

The bound is broken, and the tracking rows deleted, with raw SQL on the library's own
connection: it is the application's sqlite3 connection, and nothing stops it.
"""

from __future__ import annotations

import random
import sqlite3
import sys
import tempfile
import uuid
from collections.abc import Callable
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


def count(conn: hypersqlite.Connection) -> int:
    total = 0
    for chunk in hypersqlite.plan(conn, 'alert'):
        with chunk as c:
            total += c.execute('SELECT count(*) FROM alert').fetchone()[0]
    return total


def main() -> None:
    rng = random.Random(7)
    clock = Clock(START)
    oracle = sqlite3.connect(':memory:')
    oracle.execute(SCHEMA)
    tmp = tempfile.TemporaryDirectory()
    site = Path(tmp.name) / 'alerts'
    conn = hypersqlite.connect(site, clock=clock)
    conn.execute(SCHEMA)
    hypersqlite.make_hyper(conn, 'alert', rotation='@hourly', stats=['mag'], archive_after='2h')
    for step in range(30):  # five hours of alerts, 200 every 10 minutes
        clock.now = START + timedelta(minutes=10 * step, seconds=1)
        batch = [
            {'id': hypersqlite.new_id(conn).bytes, 'source': 'survey', 'ra': rng.uniform(0, 360),
             'dec': rng.uniform(-90, 90), 'mag': rng.uniform(13, 21), 'score': None}
            for _ in range(200)
        ]  # fmt: skip
        with hypersqlite.inserting(conn, 'alert') as chunk:
            chunk.executemany(INSERT, batch)
        oracle.executemany(INSERT, batch)
        hypersqlite.seal(conn)  # as the application's scheduler would, every few minutes

    # 1. Rotate now; seal what is due; archive what is due; collect deferred files.
    clock.now = START + timedelta(hours=5)
    print(f'rotated: new active chunk {hypersqlite.rotate(conn, "alert")}')
    clock.now += timedelta(minutes=2)  # past grace (60 s)
    print(f'sealed: {len(hypersqlite.seal(conn)["alert"])} chunks')
    clock.now = START + timedelta(hours=5, minutes=10)  # ids before 03:10 are 2 hours old
    print(f'archived: {len(hypersqlite.archive(conn)["alert"])} chunks')
    clock.now += timedelta(minutes=2)
    print(f'gc: removed {len(hypersqlite.gc(conn))} files')

    # 2. Check; break a bound; check reports it; repair it (no writer is live here).
    assert all(report.ok for report in hypersqlite.check(conn).values())
    sealed = next(c.id for c in hypersqlite.plan(conn, 'alert') if c.state == 'sealed')
    break_bound(conn, sealed)
    report = hypersqlite.check(conn)['alert']
    print(f'check: ok={report.ok} bad_bounds={report.bad_bounds}')
    report = hypersqlite.check(conn, repair=True)['alert']
    assert hypersqlite.check(conn)['alert'].ok
    print(f'check(repair=True): repaired {report.repaired}; now ok')

    # 3. Drop data before 01:30: whole chunks before it go, the 01:00 chunk is trimmed.
    cutoff = START + timedelta(hours=1, minutes=30)
    report = hypersqlite.drop_before(conn, 'alert', cutoff)
    oracle.execute('DELETE FROM alert WHERE id < ?', (hypersqlite.id_floor(cutoff).bytes,))
    expected = oracle.execute('SELECT count(*) FROM alert').fetchone()[0]
    assert count(conn) == expected
    print(
        f'drop before {cutoff:%H:%M}: {len(report.dropped)} chunks dropped, '
        f'{sum(report.trimmed.values())} rows trimmed from {len(report.trimmed)}; '
        f'{expected} rows left'
    )

    # 4. Lose the tracking rows and rebuild them from the chunk files.
    lose_tracking(conn)
    print(f'tracking rows deleted: plan sees {len(hypersqlite.plan(conn, "alert"))} chunks')
    added = hypersqlite.rebuild(conn, 'alert')
    assert count(conn) == expected
    print(f'rebuild: registered {len(added)} chunks; {count(conn)} rows readable again')

    # 5. Info for the site.
    print(hypersqlite.info(conn))
    sealed = next(c.id for c in hypersqlite.plan(conn, 'alert') if c.state == 'sealed')
    conn.close()

    # The same steps from the db commands, as cron or an operator would run them. Each entry:
    # what to do first (if anything), the command line, and the exit status it should give.
    before = '2026-03-02T03:00:00+00:00'
    steps = [
        (None, 'db rotate alert', 0),
        (None, 'db check', 0),
        (lambda: with_conn(site, break_bound, sealed), 'db check', 1),
        (None, 'db check --repair', 2),  # refused: the operator must confirm no writer is live
        (None, 'db check --repair --yes', 0),
        (None, 'db maintain -v', 0),  # the real clock is hours past every chunk: all due
        (None, 'db seal', 0),
        (None, 'db archive alert', 0),
        (None, 'db gc', 0),
        (None, f'db drop alert --before {before}', 2),  # refused without --yes
        (None, f'db drop alert --before {before} --yes', 0),
        (lambda: with_conn(site, lose_tracking), 'db rebuild alert', 0),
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


def break_bound(conn: hypersqlite.Connection, chunk: uuid.UUID) -> None:
    """Narrow a sealed chunk's recorded mag range: raw SQL on the tracking table."""
    with conn:
        conn.execute('UPDATE alert SET mag_min = 20.5 WHERE id = ?', (chunk.bytes,))


def lose_tracking(conn: hypersqlite.Connection) -> None:
    """Delete every tracking row of alert: raw SQL on the tracking table."""
    with conn:
        conn.execute('DELETE FROM alert')


def with_conn(site: Path, action: Callable[..., None], *args: object) -> None:
    """Run an action on a fresh connection, as a separate program would."""
    conn = hypersqlite.connect(site, create=False)
    action(conn, *args)
    conn.close()


if __name__ == '__main__':
    main()
