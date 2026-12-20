# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""A store opened by one process alone: `Store(path, ..., exclusive=True)`. Every file is opened
with SQLite's unix-excl VFS (an exclusive lock, the WAL index in this process's memory, no
shared memory), so another process that opens the store is refused at once, and everything one
process does still works."""

import asyncio
import os
import signal
import sqlite3
import subprocess
import sys
import threading
import time
from contextlib import closing
from datetime import timedelta
from pathlib import Path

import pytest
from conftest import START, Clock

from hypersqlite import Col, Hyper, Indexed, Key, Stat, Store, Table, count
from hypersqlite.backup import restore
from hypersqlite.errors import HyperError


class Job(Hyper, rotate='* * * * *', grace='0s', id_tolerance='2h'):
    n: Stat[int, Indexed]
    note: Col[str]


class Peer(Table):
    name: Key[str]
    seen: int


OPEN = """
import sys, time
from hypersqlite import Col, Hyper, Indexed, Key, Stat, Store, Table
from hypersqlite.errors import HyperError

class Job(Hyper, rotate='* * * * *', grace='0s', id_tolerance='2h'):
    n: Stat[int, Indexed]
    note: Col[str]

start = time.monotonic()
try:
    with Store(sys.argv[1], Job, exclusive=sys.argv[2] == 'exclusive') as db:
        if len(sys.argv) > 3:
            print('opened', flush=True)
            time.sleep(float(sys.argv[3]))
        print('opened', len(db.all(Job.where())))
except HyperError as error:
    print(f'refused {time.monotonic() - start:.2f} {error}')
"""


def other(site: Path, mode: str, *hold: str) -> str:
    done = subprocess.run(
        [sys.executable, '-c', OPEN, str(site), mode, *hold], capture_output=True, text=True
    )
    assert done.returncode == 0, done.stderr
    return done.stdout.strip()


def test_another_process_is_refused_at_once_either_way(tmp_path: Path) -> None:
    site = tmp_path / 'site'
    with Store(site, Job, exclusive=True) as db:
        db.insert(Job(n=1, note='a'))
        for mode in ('ordinary', 'exclusive'):
            said = other(site, mode)
            assert said.startswith('refused'), said
            assert float(said.split()[1]) < 5  # its busy timeout is 30 s: it did not wait
            assert f'process {os.getpid()}' in said and 'exclusive=True' in said
    assert other(site, 'ordinary') == 'opened 1'  # closed: the store is anyone's again
    assert not (site / '.held').exists()


def test_a_store_another_process_has_open_cannot_be_held(tmp_path: Path) -> None:
    site = tmp_path / 'site'
    Store(site, Job).close()
    proc = subprocess.Popen(
        [sys.executable, '-c', OPEN, str(site), 'ordinary', '30'], stdout=subprocess.PIPE, text=True
    )
    try:
        assert proc.stdout is not None and proc.stdout.readline().strip() == 'opened'
        with pytest.raises(HyperError, match='is open in another process'):
            Store(site, Job, exclusive=True)
    finally:
        proc.kill()
        proc.wait()
    with Store(site, Job, exclusive=True) as db:  # once it is gone
        assert db.all(Job.where()) == []


def test_one_process_uses_one_mode(tmp_path: Path) -> None:
    site = tmp_path / 'site'
    with Store(site, Job, exclusive=True) as db:
        with Store(site, Job, exclusive=True) as again:
            db.insert(Job(n=1, note='a'))
            assert len(again.all(Job.where())) == 1
            with pytest.raises(ValueError, match='one mode per process'):
                Store(site, Job)
        assert (site / '.held').exists()  # the first open still holds it, and names this process
        said = other(site, 'ordinary')
        assert said.startswith('refused') and f'process {os.getpid()}' in said, said
    assert not (site / '.held').exists()
    with Store(site, Job) as db:
        with pytest.raises(ValueError, match='one mode per process'):
            Store(site, Job, exclusive=True)


def test_everything_one_process_does_still_works(tmp_path: Path, clock: Clock) -> None:
    site = tmp_path / 'site'
    with Store(site, Job, Peer, clock=clock, exclusive=True) as db:
        for minute in range(4):
            clock.set(START + timedelta(minutes=minute, seconds=1))
            threads = [
                threading.Thread(
                    target=lambda m=minute, t=t: db.insert_many(
                        [Job(n=m * 100 + t * 10 + i, note='x') for i in range(10)]
                    )
                )
                for t in range(4)
            ]
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join()
        db.insert(Peer(name='up', seen=1))
        with db.transaction() as tx:
            tx.set(Peer, 'up', seen=2)

        async def awaited() -> int:
            adb = db.aio
            await adb.insert(Job(n=999, note='awaited'))
            return len(await adb.all(Job.where()))

        assert asyncio.run(awaited()) == 161
        clock.set(START + timedelta(minutes=10))
        db.maintain()  # rotation, sealing, bounds, replicas
        plan = db.engine.site.plan('job')
        assert sum(1 for c in plan.chunks if c.state == 'sealed') == 4
        query = Job.where(Job.n >= 300).agg(n=count())
        assert db.all(query, engine='duckdb') == db.all(query, engine='sqlite') == [{'n': 41}]
        report = db.backup(tmp_path / 'copies')
        assert report is not None
        assert all(r.ok for r in db.engine.check().values())
    assert not list(site.rglob('*-shm'))  # no shared memory was made
    restored = tmp_path / 'restored'
    restore(tmp_path / 'copies', restored)
    with Store(restored, Job, Peer, exclusive=True) as db:
        assert len(db.all(Job.where())) == 161
        assert db.get(Peer, 'up') == Peer(name='up', seen=2)


KILLED = """
import sys
from hypersqlite import Col, Hyper, Indexed, Stat, Store

class Job(Hyper, rotate='* * * * *', grace='0s', id_tolerance='2h'):
    n: Stat[int, Indexed]
    note: Col[str]

db = Store(sys.argv[1], Job, exclusive=True)
for n in range(10_000):
    db.insert(Job(n=n, note='k'))
    print(n, flush=True)
"""


def test_a_killed_holder_leaves_a_store_the_next_process_opens(tmp_path: Path) -> None:
    site = tmp_path / 'site'
    proc = subprocess.Popen(
        [sys.executable, '-c', KILLED, str(site)], stdout=subprocess.PIPE, text=True
    )
    assert proc.stdout is not None
    for line in proc.stdout:
        if int(line) >= 200:
            break
    proc.send_signal(signal.SIGKILL)
    proc.wait()
    committed = int(line)
    assert (site / '.held').exists()  # its record stays; its lock went with it
    started = time.monotonic()
    with Store(site, Job, exclusive=True) as db:
        assert time.monotonic() - started < 5
        rows = db.all(Job.where())
        assert all(r.ok for r in db.engine.check().values())
    assert len(rows) >= committed + 1
    assert other(site, 'ordinary').startswith('opened')


def test_a_reader_in_a_store_held_alone_still_only_reads(tmp_path: Path) -> None:
    """Held alone, a reader opens its file read-write (one lock for the process): it refuses
    changes to the store's files as a read-only open would, and still makes TEMP objects."""
    with Store(tmp_path / 'site', Job, exclusive=True) as db:
        db.insert(Job(n=1, note='a'))
        with closing(db.engine.site.plan('job').chunks[0].read()) as conn:
            for sql in ('DELETE FROM job', 'CREATE TABLE more (x)', 'DELETE FROM idx."job"'):
                with pytest.raises(sqlite3.DatabaseError, match='not authorized'):
                    conn.execute(sql)
            conn.execute('CREATE TEMP VIEW mine AS SELECT n FROM job')
            assert conn.execute('SELECT n FROM mine').fetchall() == [(1,)]
        assert len(db.all(Job.where())) == 1
