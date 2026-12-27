# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""Automatic maintenance: a pass started by an insert, in a thread, under the `maintain` lease,
at most once an interval across every process, never in the insert's way."""

import asyncio
import json
import logging
import os
import sqlite3
import subprocess
import sys
import textwrap
import threading
import time
import warnings
from datetime import timedelta
from pathlib import Path

import pytest
from conftest import Clock

from hypersqlite import Col, Hyper, Store
from hypersqlite import auto as auto_module
from hypersqlite.auto import Auto
from hypersqlite.site import Site


class Ev(Hyper, rotate='16K', grace='0s'):
    n: Col[int]


@pytest.fixture(autouse=True)
def auto_on(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv('HYPERSQLITE_AUTO_MAINTAIN', raising=False)
    monkeypatch.setattr(Auto, '_has_extension', lambda self: True)  # the thread route


def fill(db: Store, batches: int = 10, size: int = 200) -> None:
    for b in range(batches):
        db.insert_many([Ev(n=b * size + i) for i in range(size)])


def settle(db: Store, timeout: float = 10.0) -> None:
    """Wait for a pass this process started to end."""
    deadline = time.monotonic() + timeout
    while db.engine.auto._thread is not None and time.monotonic() < deadline:
        time.sleep(0.01)
    assert db.engine.auto._thread is None


def maintain_threads() -> list[threading.Thread]:
    return [t for t in threading.enumerate() if t.name == 'hsq-maintain']


def test_an_insert_starts_a_pass_and_the_next_waits_for_its_interval(tmp_path: Path) -> None:
    clock = Clock()
    with Store(tmp_path / 'site', Ev, clock=clock) as db:
        fill(db)
        settle(db)
        assert db.engine.auto.started == 1
        first = db.engine.auto.last
        assert first is not None and first['ev']['sealed']
        state = db.auto_maintain()
        assert state['on'] and state['every'] == 60.0 and state['error'] is None
        assert state['due'] == clock() + timedelta(seconds=60) or state['due'] > clock()
        fill(db, 3)  # before the interval: no pass
        settle(db)
        assert db.engine.auto.started == 1
        clock.advance(seconds=61)
        fill(db, 1)
        settle(db)
        assert db.engine.auto.started == 2
        assert maintain_threads() == []  # no library thread while no pass runs


def test_insert_many_looks_once_per_call(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    calls = []
    monkeypatch.setattr(Auto, 'poke', lambda self: calls.append(1))
    with Store(tmp_path / 'site', Ev) as db:
        db.insert_many([Ev(n=i) for i in range(500)])
        db.insert(Ev(n=1))
        with db.engine.table('ev').batch() as conn:
            conn.execute('INSERT INTO ev (id, n) VALUES (new_id(), 1)')
    assert len(calls) == 3


def test_an_insert_never_waits_for_a_pass(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    inside, release = threading.Event(), threading.Event()
    real = Site.seal_due

    def slow(self, table, **kwargs):
        inside.set()
        release.wait(10)
        return real(self, table, **kwargs)

    monkeypatch.setattr(Site, 'seal_due', slow)
    with Store(tmp_path / 'site', Ev) as db:
        fill(db, 1)
        assert inside.wait(5)  # a pass holds the lease, stuck in its seal step
        worst = 0.0
        for i in range(50):
            started = time.perf_counter()
            db.insert_many([Ev(n=i) for _ in range(100)])
            worst = max(worst, time.perf_counter() - started)
        assert worst < 0.5
        assert db.engine.auto.started == 1  # one thread: the flag held the others back
        assert db.engine.maintain() is None  # the same lease: no second pass
        release.set()
        settle(db)


def test_awaited_inserts_do_not_hold_the_loop(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    inside, release = threading.Event(), threading.Event()
    real = Site.seal_due

    def slow(self, table, **kwargs):
        inside.set()
        release.wait(10)
        return real(self, table, **kwargs)

    monkeypatch.setattr(Site, 'seal_due', slow)

    async def run() -> float:
        from hypersqlite.aio import Store as AsyncStore

        async with AsyncStore(tmp_path / 'site', Ev) as db:
            await db.insert_many([Ev(n=i) for i in range(200)])
            assert await asyncio.to_thread(inside.wait, 5)
            ticks = 0

            async def tick() -> None:
                nonlocal ticks
                while True:
                    ticks += 1
                    await asyncio.sleep(0.001)

            ticker = asyncio.create_task(tick())
            started = time.perf_counter()
            for i in range(20):
                await db.insert_many([Ev(n=i) for _ in range(50)])
            took = time.perf_counter() - started
            ticker.cancel()
            assert ticks > 5
            release.set()
            await asyncio.to_thread(settle, db.sync)
            return took

    assert asyncio.run(run()) < 2.0


def test_the_switch_turns_it_off_and_rotation_stays(tmp_path: Path) -> None:
    with Store(tmp_path / 'site', Ev) as db:
        db.set_auto_maintain(False)
        fill(db, 20)
        settle(db)
        assert db.engine.auto.started == 0
        states = [r[0] for r in db.engine.site.index.execute('SELECT state FROM ev')]
        assert states.count('active') == 1 and 'closing' in states  # rotated, never sealed
    with Store(tmp_path / 'site', Ev) as db:  # the switch is the store's, for every process
        assert db.auto_maintain()['on'] is False
        db.set_auto_maintain(True, every='2s')
        assert db.auto_maintain()['every'] == 2.0
        fill(db, 1)
        settle(db)
        assert db.engine.auto.started == 1
        states = [r[0] for r in db.engine.site.index.execute('SELECT state FROM ev')]
        assert 'closing' not in states


def test_off_in_a_process_by_the_environment_or_a_network_filesystem(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv('HYPERSQLITE_AUTO_MAINTAIN', 'off')
    with Store(tmp_path / 'a', Ev) as db:
        fill(db, 2)
        assert (
            db.engine.auto.started == 0
            and 'HYPERSQLITE_AUTO_MAINTAIN' in db.auto_maintain()['off_here']
        )
    monkeypatch.delenv('HYPERSQLITE_AUTO_MAINTAIN')
    monkeypatch.setattr(auto_module, 'network_filesystem', lambda path: 'nfs')
    with Store(tmp_path / 'b', Ev) as db:
        fill(db, 2)
        assert db.engine.auto.started == 0 and 'nfs' in db.auto_maintain()['off_here']
    with Store(tmp_path / 'c', Ev, exclusive=True) as db:  # one process: its locks hold
        fill(db, 2)
        settle(db)
        assert db.engine.auto.started == 1 and db.auto_maintain()['off_here'] is None


def test_the_same_work_as_maintain(tmp_path: Path) -> None:
    """Every full chunk sealed and every row kept, as a pass by hand leaves them. Where the chunks
    are cut may differ: a pass beside the inserts can rotate between two of them."""

    def build(folder: Path, auto: bool) -> tuple[list[str], int, int]:
        clock = Clock()
        with Store(folder, Ev, clock=clock) as db:
            db.set_auto_maintain(auto)
            fill(db, 10)
            settle(db)
            clock.advance(seconds=61)
            fill(db, 1)  # the second pass (or none)
            settle(db)
            if not auto:
                db.maintain()
            chunks = db.engine.site.index.execute('SELECT state, dirty FROM ev ORDER BY id')
            states, dirty = zip(*chunks.fetchall(), strict=True)
            return list(states), sum(dirty), len(db.all(Ev.where()))

    for auto in (True, False):
        states, dirty, rows = build(tmp_path / str(auto), auto)
        assert len(states) > 5 and set(states[:-1]) == {'sealed'} and states[-1] == 'active'
        assert (dirty, rows) == (0, 2200)


def test_close_stops_a_pass_between_chunks(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    inside = threading.Event()
    real = Site.seal_due

    def slow(self, table, **kwargs):
        inside.set()
        while True:  # a long step that beats between its chunks
            time.sleep(0.01)
            self._beat()

    monkeypatch.setattr(Site, 'seal_due', slow)
    db = Store(tmp_path / 'site', Ev)
    fill(db, 3)
    assert inside.wait(5)
    started = time.perf_counter()
    db.close()
    assert time.perf_counter() - started < 2.0
    assert maintain_threads() == []
    monkeypatch.setattr(Site, 'seal_due', real)
    with Store(tmp_path / 'site', Ev) as db:
        owner, due = db.engine.site.index.execute(
            "SELECT owner, due FROM _lease WHERE name = 'maintain'"
        ).fetchone()
        assert owner == '' and due is not None  # given back, the next due time recorded
        assert db.engine.auto.last is None
        assert db.maintain() is not None


@pytest.mark.parametrize('extension', [True, False])
def test_a_store_closed_before_its_pass_begins_starts_none(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, extension: bool
) -> None:
    deciding = threading.Event()
    popened = []

    def slow(self):  # the route is still being chosen when the store closes
        deciding.set()
        time.sleep(0.3)
        return extension

    monkeypatch.setattr(Auto, '_has_extension', slow)
    monkeypatch.setattr(subprocess, 'Popen', lambda *a, **k: popened.append(a))
    db = Store(tmp_path / 'site', Ev)
    auto = db.engine.auto
    fill(db, 1)
    assert deciding.wait(5)
    db.close()
    deadline = time.monotonic() + 5
    while auto._thread is not None and time.monotonic() < deadline:
        time.sleep(0.01)
    assert maintain_threads() == [] and popened == [] and auto.last is None
    with Store(tmp_path / 'site', Ev) as db:
        owner, due = db.engine.site.index.execute(
            "SELECT owner, due FROM _lease WHERE name = 'maintain'"
        ).fetchone()
        assert owner == '' and due is None  # given back; no pass ran, so none is recorded


def test_a_store_closed_at_once_after_an_insert(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.undo()  # the route as found: DuckDB's extension, where it loads
    monkeypatch.delenv('HYPERSQLITE_AUTO_MAINTAIN', raising=False)
    for i in range(10):
        with Store(tmp_path / f'site{i}', Ev) as db:
            db.insert(Ev(n=i))
    deadline = time.monotonic() + 30  # a pass in a subprocess carries on after the close
    while maintain_threads() and time.monotonic() < deadline:
        time.sleep(0.05)
    assert maintain_threads() == []


def test_errors_never_reach_the_insert_and_are_kept(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    clock = Clock()

    def broken_step(self, table, **kwargs):
        raise OSError('a chunk went missing')

    monkeypatch.setattr(Site, 'seal_due', broken_step)
    with caplog.at_level(logging.WARNING, logger='hypersqlite.maintain'):
        with Store(tmp_path / 'site', Ev, clock=clock) as db:
            fill(db, 3)
            settle(db)
            assert 'a chunk went missing' in db.auto_maintain()['error']

            def broken_pass(self, *args, **kwargs):
                raise RuntimeError('the pass fell over')

            monkeypatch.setattr(Site, 'maintain', broken_pass)
            clock.advance(seconds=61)
            fill(db, 1)  # the insert is untouched
            settle(db)
            state = db.auto_maintain()
            assert 'the pass fell over' in state['error']
            assert 'the pass fell over' in db.engine.auto.error
            owner, due = db.engine.site.index.execute(
                "SELECT owner, due FROM _lease WHERE name = 'maintain'"
            ).fetchone()
            assert owner == ''  # the lease given back
            assert due is not None and state['due'] > clock()  # the next try waits its interval
    assert 'a chunk went missing' in caplog.text and 'the pass fell over' in caplog.text


def test_a_pass_in_a_subprocess_without_the_extension(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(Auto, '_has_extension', lambda self: False)
    monkeypatch.setenv('PYTHONWARNINGS', 'error')  # the child starts with no warning
    launched = []
    real = subprocess.Popen

    def popen(args, **kwargs):
        launched.append(args)
        return real(args, **kwargs)

    monkeypatch.setattr(subprocess, 'Popen', popen)
    with Store(tmp_path / 'site', Ev) as db:
        fill(db, 5)
        settle(db, 60)
        assert db.engine.auto.started == 1 and len(launched) == 1
        assert db.engine.auto.last is not None and db.engine.auto.last['ev']['sealed']
        assert db.engine.auto.error is None


WRITER = textwrap.dedent("""
    import json, os, sys, time, threading
    from hypersqlite import Col, Hyper, Store
    from hypersqlite.auto import Auto
    from hypersqlite.site import Site

    Auto._has_extension = lambda self: True
    passes, real = [], Site.maintain

    def timed(self, *args, **kwargs):
        started = time.time()
        report = real(self, *args, **kwargs)
        passes.append((started, time.time()))
        return report

    Site.maintain = timed

    class Ev(Hyper, rotate='16K', grace='0s'):
        n: Col[int]

    site, me, seconds = sys.argv[1], int(sys.argv[2]), float(sys.argv[3])
    with Store(site, Ev) as db:
        end = time.time() + seconds
        while time.time() < end:
            db.insert_many([Ev(n=me) for _ in range(50)])
        while db.engine.auto._thread is not None:
            time.sleep(0.01)
    print(json.dumps(passes))
""")


def test_at_most_one_pass_an_interval_across_processes(tmp_path: Path) -> None:
    every = 0.3
    with Store(tmp_path / 'site', Ev) as db:
        db.set_auto_maintain(True, every=every)
    script = tmp_path / 'writer.py'
    script.write_text(WRITER)
    env = {k: v for k, v in os.environ.items() if k != 'HYPERSQLITE_AUTO_MAINTAIN'}
    procs = [
        subprocess.Popen(
            [sys.executable, str(script), str(tmp_path / 'site'), str(me), '4'],
            stdout=subprocess.PIPE,
            env=env,
        )
        for me in range(4)
    ]
    passes = []
    for proc in procs:
        out, _ = proc.communicate(timeout=120)
        assert proc.returncode == 0
        passes += [tuple(p) for p in json.loads(out)]
    passes.sort()
    assert len(passes) >= 2
    for (_, ended), (started, _) in zip(passes, passes[1:], strict=False):
        assert started >= ended + every - 0.05  # never two at once, and the interval between


KILLED = textwrap.dedent("""
    import os, sys, time
    from hypersqlite import Col, Hyper, Store
    from hypersqlite.auto import Auto
    from hypersqlite.site import Site

    Auto._has_extension = lambda self: True
    real = Site.seal_due

    def seal_then_die(self, table, **kwargs):
        real(self, table, **kwargs)
        os._exit(0)  # killed mid-pass (sealed, nothing warmed or recorded), the lease held

    Site.seal_due = seal_then_die

    class Ev(Hyper, rotate='16K', grace='0s'):
        n: Col[int]

    db = Store(sys.argv[1], Ev)
    for b in range(10):
        db.insert_many([Ev(n=b * 200 + i) for i in range(200)])
    time.sleep(30)
""")


def test_a_killed_pass_leaves_a_store_the_next_pass_finishes(tmp_path: Path) -> None:
    script = tmp_path / 'killed.py'
    script.write_text(KILLED)
    env = {k: v for k, v in os.environ.items() if k != 'HYPERSQLITE_AUTO_MAINTAIN'}
    proc = subprocess.run(
        [sys.executable, str(script), str(tmp_path / 'site')], env=env, timeout=60, check=False
    )
    assert proc.returncode == 0
    clock = Clock()
    with Store(tmp_path / 'site', Ev, clock=clock) as db:
        rows = db.all(Ev.where().oldest(10**6))
        written = len(rows)  # the batches that committed before the process died
        assert written and written % 200 == 0
        assert [r.n for r in rows] == list(range(written))  # each committed row, once
        report = db.engine.check()
        assert all(not (r.orphans or r.missing or r.bad_bounds) for r in report.values())
    # the dead process's lease lapses; the next pass, a while later, finishes the work
    with Store(tmp_path / 'site', Ev, clock=lambda: Clock()() + timedelta(days=3650)) as db:
        db.set_auto_maintain(False)
        assert db.maintain() is not None
        states = [r[0] for r in db.engine.site.index.execute('SELECT state FROM ev')]
        assert 'closing' not in states
        assert [r.n for r in db.all(Ev.where().oldest(10**6))] == list(range(written))


def test_an_insert_never_waits_for_index_db_s_write_lock(tmp_path: Path) -> None:
    class Big(Hyper, rotate='256M'):  # no rotation: the insert itself needs no index.db lock
        n: Col[int]

    clock = Clock()
    with Store(tmp_path / 'site', Big, clock=clock) as db:
        db.set_auto_maintain(True, every=0.5)
        db.insert(Big(n=0))  # the store is made; then its first pass
        settle(db)
        clock.advance(seconds=1)
        other = sqlite3.connect(tmp_path / 'site' / 'index.db', isolation_level=None)
        other.execute('BEGIN IMMEDIATE')  # another writer holds index.db
        started = time.perf_counter()
        db.insert(Big(n=1))
        assert time.perf_counter() - started < 0.5
        assert db.engine.auto.started == 1  # not now
        other.execute('COMMIT')
        other.close()
        clock.advance(seconds=2)  # past the retry
        db.insert(Big(n=2))
        settle(db)
        assert db.engine.auto.started == 2


def test_a_thread_that_cannot_start_gives_the_lease_back(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def refuse(self):
        raise RuntimeError("can't start new thread")

    with Store(tmp_path / 'site', Ev) as db:
        monkeypatch.setattr(threading.Thread, 'start', refuse)
        db.insert(Ev(n=0))  # the insert is untouched
        monkeypatch.undo()
        auto = db.engine.auto
        assert auto.started == 0 and auto._thread is None and not auto._busy.locked()
        assert "can't start new thread" in (auto.error or '')
        owner = db.engine.site.index.execute(
            "SELECT owner FROM _lease WHERE name = 'maintain'"
        ).fetchone()[0]
        assert owner == ''


@pytest.mark.skipif(not hasattr(os, 'fork'), reason='no fork here')
def test_a_child_forked_during_a_pass_starts_its_own(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    inside, done = threading.Event(), threading.Event()
    real = Site.seal_due

    def slow(self, table, **kwargs):
        inside.set()
        done.wait(5)
        return real(self, table, **kwargs)

    monkeypatch.setattr(Site, 'seal_due', slow)
    with Store(tmp_path / 'site', Ev) as db:
        fill(db, 1)
        assert inside.wait(5)
        with warnings.catch_warnings():
            warnings.simplefilter('ignore', DeprecationWarning)  # fork with a thread running
            pid = os.fork()
        if pid == 0:
            auto = db.engine.auto
            ok = auto._thread is None and not auto._busy.locked() and auto._conn is None
            os._exit(0 if ok else 1)
        _, status = os.waitpid(pid, 0)
        done.set()
        settle(db)
        assert os.waitstatus_to_exitcode(status) == 0


@pytest.mark.parametrize('every', [0, -1, float('nan'), float('inf')])
def test_an_interval_must_be_a_time_more_than_zero(tmp_path: Path, every: float) -> None:
    with Store(tmp_path / 'site', Ev) as db, pytest.raises(ValueError):
        db.set_auto_maintain(True, every=every)
