# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""Keys in commit order. A key the library mints is minted inside the write transaction, above
every key the table holds, and a rotation closes the old chunk to writers before the next one
takes a key: so once a read has returned a row with key K, no row commits later with a key at
or below K, for every process and thread. A reader that follows a table by key ("the rows after
this one") then reads every row exactly once."""

import subprocess
import sys
import threading
import time
from datetime import timedelta
from pathlib import Path

import pytest
from conftest import START, Clock

from hypersqlite import Col, Hyper, Store
from hypersqlite import site as site_module
from hypersqlite.chunk import meta_state
from hypersqlite.ids import as_uuid
from hypersqlite.site import _close

WRITER = """
import random, sys, time
from hypersqlite import Col, Hyper, Store

class Ev(Hyper, rotate='16K'):
    writer: Col[int]
    n: Col[int]

site, me, rows = sys.argv[1], int(sys.argv[2]), int(sys.argv[3])
rng = random.Random(me)
with Store(site, Ev) as db:
    n = 0
    while n < rows:
        size = rng.choice((1, 1, 3, 10))
        batch = [Ev(writer=me, n=n + i) for i in range(min(size, rows - n))]
        if len(batch) == 1:
            db.insert(batch[0])
        else:
            db.insert_many(batch)
        n += len(batch)
        if rng.random() < 0.1:
            time.sleep(0.001)
"""


class Ev(Hyper, rotate='16K'):
    writer: Col[int]
    n: Col[int]


def follow(db: Store, done: threading.Event | None, procs: list[subprocess.Popen] | None) -> list:
    """A reader that follows a cursor: the rows after it, a thousand at a time, until the
    writers are done and a read finds nothing."""
    cursor = None
    seen = []
    while True:
        query = Ev.where() if cursor is None else Ev.where(Ev.id > cursor)
        rows = db.all(query.oldest(1000))
        if rows:
            seen += rows
            cursor = rows[-1].id
            continue
        finished = done.is_set() if done is not None else all(p.poll() is not None for p in procs)
        if finished:
            rows = db.all((Ev.where() if cursor is None else Ev.where(Ev.id > cursor)).oldest(1000))
            if not rows:
                return seen
            seen += rows
            cursor = rows[-1].id


def test_processes_writing_while_a_reader_follows_by_key_lose_no_row(tmp_path: Path) -> None:
    site = tmp_path / 'site'
    Store(site, Ev).close()
    writers, rows = 4, 1500
    procs = [
        subprocess.Popen([sys.executable, '-c', WRITER, str(site), str(me), str(rows)])
        for me in range(writers)
    ]
    with Store(site, Ev) as db:
        seen = follow(db, None, procs)
        for proc in procs:
            assert proc.wait() == 0
        every = db.all(Ev.where())
        chunks = len(db.engine.site.plan('ev').chunks)
    assert len(every) == writers * rows
    assert chunks > 3  # across rotations
    ids = [row.id for row in seen]
    assert len(ids) == len(set(ids))  # none twice
    assert set(ids) == {row.id for row in every}  # none passed over
    assert ids == sorted(ids)


def test_threads_writing_while_a_reader_follows_by_key_lose_no_row(tmp_path: Path) -> None:
    done = threading.Event()
    with Store(tmp_path / 'site', Ev) as db:

        def write(me: int) -> None:
            for n in range(0, 600, 3):
                db.insert_many([Ev(writer=me, n=n + i) for i in range(3)])

        threads = [threading.Thread(target=write, args=(me,)) for me in range(4)]
        for thread in threads:
            thread.start()
        seen: list = []
        reader = threading.Thread(target=lambda: seen.extend(follow(db, done, None)))
        reader.start()
        for thread in threads:
            thread.join()
        done.set()
        reader.join()
        every = db.all(Ev.where())
    ids = [row.id for row in seen]
    assert len(every) == 2400
    assert len(ids) == len(set(ids)) == 2400


class Minute(Hyper, rotate='* * * * *', id_tolerance='1h'):
    n: Col[int]


def test_a_clock_behind_the_newest_key_mints_above_it(tmp_path: Path, clock: Clock) -> None:
    with Store(tmp_path / 'site', Minute, clock=clock) as db:
        clock.set(START + timedelta(seconds=40))
        ahead = db.insert(Minute(n=1))
        clock.set(START + timedelta(seconds=10))  # behind the key just minted
        behind = db.insert_many([Minute(n=2), Minute(n=3)])
    assert ahead.id < behind[0].id < behind[1].id


def test_the_next_chunk_mints_above_the_last_one_with_the_clock_behind(
    tmp_path: Path, clock: Clock
) -> None:
    with Store(tmp_path / 'site', Minute, clock=clock) as db:
        clock.set(START + timedelta(minutes=3, seconds=50))
        last = db.insert(Minute(n=1))
        clock.set(START + timedelta(minutes=3, seconds=55))
        db.engine.site.rotate('minute')
        clock.set(START + timedelta(minutes=3, seconds=20))  # behind the old chunk's newest key
        first = db.insert(Minute(n=2))
    assert first.id > last.id


def test_a_writer_that_chose_the_chunk_before_a_rotation_writes_to_the_next(
    tmp_path: Path, clock: Clock
) -> None:
    """Its view of index.db is stale: it opens the old chunk's transaction, finds the chunk
    closed, and goes on to the one the rotation made, above every key there."""
    path = tmp_path / 'site'
    with Store(path, Minute, clock=clock) as stale, Store(path, Minute, clock=clock) as other:
        clock.set(START + timedelta(seconds=5))
        stale.insert(Minute(n=0))
        writer = stale.engine.table('minute')._writer_for()
        old = writer.active
        other.engine.site.rotate('minute')
        moved = other.insert(Minute(n=1))
        refresh = type(writer)._refresh
        calls = []

        def once(force: bool = False) -> None:  # the first look at index.db misses the rotation
            calls.append(force)
            if len(calls) > 1:
                refresh(writer, force)

        writer._refresh = once
        late = stale.insert(Minute(n=2))
        assert writer.active != old
        assert late.id > moved.id
        rows = {row.n: row for row in stale.all(Minute.where())}
    assert set(rows) == {0, 1, 2}


def test_a_rotation_that_stopped_between_its_two_steps_is_finished_by_the_next_writer(
    tmp_path: Path, clock: Clock
) -> None:
    with Store(tmp_path / 'site', Minute, clock=clock) as db:
        clock.set(START + timedelta(seconds=5))
        before = db.insert_many([Minute(n=i) for i in range(3)])
        site = db.engine.site
        info = site.info('minute')
        (old,) = site._active('minute')
        with site._chunk(info, as_uuid(old)) as conn:
            conn.execute('BEGIN IMMEDIATE')
            _close(conn)  # the first step, then nothing: as if the process died here
            conn.execute('COMMIT')
            assert meta_state(conn) == 'closing'
        after = db.insert(Minute(n=3))
        (active,) = site._active('minute')
    assert active != old
    assert after.id > max(row.id for row in before)


def test_a_key_given_by_new_id_in_a_batch_is_above_the_table(tmp_path: Path, clock: Clock) -> None:
    with Store(tmp_path / 'site', Minute, clock=clock) as db:
        clock.set(START + timedelta(seconds=40))
        first = db.insert(Minute(n=1))
        clock.set(START + timedelta(seconds=10))
        with db.engine.table('minute').batch() as conn:
            conn.execute('INSERT INTO minute (id, n) VALUES (new_id(), 2)')
        rows = db.all(Minute.where().oldest(2))
    assert [row.n for row in rows] == [1, 2]
    assert rows[1].id > first.id


def test_rows_wait_for_the_write_lock_without_losing_order(tmp_path: Path) -> None:
    """One writer holds the chunk while another waits: the waiting rows get keys when they
    take the lock, so they sort after the rows of the writer that held it."""
    path = tmp_path / 'site'
    with Store(path, Ev) as first, Store(path, Ev) as second:
        first.insert(Ev(writer=0, n=0))
        held = threading.Event()
        release = threading.Event()
        out: dict = {}

        def hold() -> None:
            with first.engine.table('ev').batch() as conn:
                held.set()
                release.wait()
                conn.execute('INSERT INTO ev (id, writer, n) VALUES (new_id(), 1, 1)')

        holder = threading.Thread(target=hold)
        holder.start()
        held.wait()
        waiter = threading.Thread(target=lambda: out.update(row=second.insert(Ev(writer=2, n=2))))
        waiter.start()
        time.sleep(0.2)
        release.set()
        holder.join()
        waiter.join()
        rows = first.all(Ev.where().oldest(3))
    assert [row.writer for row in rows] == [0, 1, 2]


def test_a_refused_rotation_leaves_the_chunk_open_and_a_waiting_rotator_does_not_register(
    tmp_path: Path, clock: Clock, monkeypatch: pytest.MonkeyPatch
) -> None:
    """One rotator closes the chunk and is refused in its second step; another, which saw the
    chunk closed, reaches its second step after: it finds the chunk open again and registers
    nothing, so the chunk index.db names active is the one writers write to."""
    with Store(tmp_path / 'site', Minute, clock=clock) as db:
        clock.set(START + timedelta(seconds=5))
        db.insert_many([Minute(n=i) for i in range(3)])
        site = db.engine.site
        info = site.info('minute')
        (old,) = site._active('minute')
        real = site_module._swap_active

        def refused(*args: object) -> None:
            raise OSError('disk full')

        monkeypatch.setattr(site_module, '_swap_active', refused)
        with pytest.raises(OSError):
            site.rotate('minute')
        monkeypatch.setattr(site_module, '_swap_active', real)
        with site._chunk(info, as_uuid(old)) as conn:
            assert meta_state(conn) == 'active'
        with site_module.immediate(site.index):  # the waiting rotator's second step
            assert site_module._closed_top(site, info, as_uuid(old)) is None
        after = db.insert(Minute(n=3))
        assert site._active('minute') == (old,)
        rows = db.all(Minute.where().oldest(10))
    assert [r.n for r in rows] == [0, 1, 2, 3] and rows[-1] == after


def test_a_clock_behind_by_more_than_the_tolerance_still_writes_in_order(
    tmp_path: Path, clock: Clock
) -> None:
    """Keys minted above a newest key far ahead of the clock are the library's own: never
    refused for lying beyond the tolerance, on the typed path and through new_id() in a batch."""

    class Tight(Hyper, rotate='@daily', id_tolerance='5m'):
        n: Col[int]

    with Store(tmp_path / 'site', Tight, clock=clock) as db:
        clock.set(START + timedelta(hours=1))
        first = db.insert_many([Tight(n=i) for i in range(3)])
        clock.set(START + timedelta(minutes=30))  # stepped back 30 minutes
        later = db.insert_many([Tight(n=i) for i in range(3, 6)])
        with db.engine.table('tight').batch() as conn:
            conn.execute('INSERT INTO tight (id, n) VALUES (new_id(), 6)')
        rows = db.all(Tight.where().oldest(10))
    assert [r.n for r in rows] == list(range(7))
    assert min(r.id for r in later) > max(r.id for r in first)
