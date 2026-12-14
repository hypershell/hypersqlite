# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""Ids minted in order, the id tolerance, size-rotation naming, the lease, the maintenance pass,
and bounds tightened when a rewritten chunk's replica is built."""

import threading
import uuid
from datetime import UTC, datetime, timedelta

import pytest
from conftest import START, Clock, insert, tracking

from hypersqlite.errors import IdRangeError
from hypersqlite.ids import STEP_BITS, IdMinter, id_after, id_floor, id_step, id_time, new_id
from hypersqlite.site import Site

# ---------------------------------------------------------------- ids


def test_id_after_counts_through_the_random_bits() -> None:
    base = new_id()
    after = id_after(base)
    assert after > base and id_time(after) == id_time(base) and after.version == 7
    full = uuid.UUID(int=id_floor(id_time(base)).int | (0xFFF << 64) | ((1 << 62) - 1))
    carried = id_after(full)
    assert carried == id_floor(id_time(base) + timedelta(milliseconds=1))


def test_minter_is_monotonic_within_a_millisecond(clock: Clock) -> None:
    mint = IdMinter(clock)
    ids = [mint() for _ in range(2000)]  # all in one millisecond of the stopped clock
    assert ids == sorted(ids) and len(set(ids)) == len(ids)
    assert id_time(ids[0]) == clock()  # the clock stands on a whole millisecond


def test_id_step_is_a_random_step_carrying_into_the_time() -> None:
    base = new_id()
    steps = {id_step(base).int - base.int for _ in range(64)}
    assert len(steps) == 64 and all(1 <= step <= 1 << STEP_BITS for step in steps)
    assert STEP_BITS >= 32
    after = id_step(base)
    assert after.version == 7 and after.variant == uuid.RFC_4122
    full = uuid.UUID(int=id_floor(id_time(base)).int | (0xFFF << 64) | ((1 << 62) - 1))
    carried = id_step(full)
    assert carried > full and id_time(carried) == id_time(base) + timedelta(milliseconds=1)


def test_minted_neighbours_are_a_random_step_apart(clock: Clock) -> None:
    """Ids minted in one millisecond: none is the very next id of the one before it, so a
    caller holding one cannot name its neighbour."""
    mint = IdMinter(clock)
    ids = [mint() for _ in range(2000)]  # all in one millisecond of the stopped clock
    gaps = [b.int - a.int for a, b in zip(ids, ids[1:], strict=False)]
    assert min(gaps) > 1 << 16
    assert id_after(ids[0]) not in ids


def test_minter_stays_in_order_after_a_carry(clock: Clock) -> None:
    mint = IdMinter(clock)
    mint()
    full = uuid.UUID(int=id_floor(clock()).int | (0xFFF << 64) | ((1 << 62) - 1))
    mint._last = full  # the last id took every random bit of the clock's millisecond
    a, b = mint(), mint()
    assert full < a < b


def test_minter_steps_past_a_carried_id_at_the_next_millisecond(clock: Clock) -> None:
    mint = IdMinter(clock)
    mint()
    clock.now += timedelta(milliseconds=1)
    top = uuid.UUID(int=id_floor(clock()).int | (0xFFF << 64) | ((1 << 62) - 1))
    mint._last = top  # carried into the clock's next millisecond, every random bit taken
    assert mint() > top


def test_minter_reads_the_clock_under_its_lock() -> None:
    """A draw read before the lock could land after an id minted at a later millisecond, and
    reset the millisecond the next draw is compared with."""
    held: list[bool] = []

    def clock() -> datetime:
        held.append(mint._lock.locked())
        return datetime(2026, 3, 2, 8, 0, tzinfo=UTC)

    mint = IdMinter(clock)
    mint(), mint()
    assert held == [True, True]


def test_minter_is_monotonic_across_threads(clock: Clock) -> None:
    mint = IdMinter(clock)
    found: list[list[uuid.UUID]] = [[] for _ in range(4)]

    def work(mine: list[uuid.UUID]) -> None:
        mine.extend(mint() for _ in range(500))

    threads = [threading.Thread(target=work, args=(part,)) for part in found]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    everything = [i for part in found for i in part]
    assert len(set(everything)) == len(everything) and all(p == sorted(p) for p in found)


def test_minter_follows_a_clock_that_moves_back(clock: Clock) -> None:
    mint = IdMinter(clock)
    first = mint()
    clock.advance(hours=-1)
    assert id_time(mint()) < id_time(first)


# ---------------------------------------------------------------- id tolerance


def test_ids_near_now_are_accepted(site: Site, events, clock: Clock) -> None:
    events(id_tolerance='5m')
    writer = site.writer('events')
    for offset in (-299, 0, 299):
        with writer.insert() as conn:
            key = new_id(clock() + timedelta(seconds=offset)).bytes
            conn.execute('INSERT INTO events (id, x) VALUES (?, 1)', (key,))
    assert len(list(site.plan('events').chunks)) == 1


@pytest.mark.parametrize('offset', [-301, 301, -86400 * 365])
def test_an_id_outside_the_tolerance_is_refused(site: Site, events, clock: Clock, offset) -> None:
    events(id_tolerance='5m')
    writer = site.writer('events')
    [kept] = insert(site, writer, [(1, 'a', 0.0)])
    with pytest.raises(IdRangeError, match='0:05:00'), writer.insert() as conn:
        conn.execute('INSERT INTO events (id, x) VALUES (?, 2)', (new_id(clock()).bytes,))
        conn.execute(
            'INSERT INTO events (id, x) VALUES (?, 3)',
            (new_id(clock() + timedelta(seconds=offset)).bytes,),
        )
    ref = site.plan('events').chunks[0]
    with ref.read() as conn:  # the whole transaction was rolled back
        assert conn.execute('SELECT id FROM events').fetchall() == [(kept,)]


def test_the_guard_is_off_after_an_insert(site: Site, events, clock: Clock) -> None:
    events(id_tolerance='1s')
    writer = site.writer('events')
    [key] = insert(site, writer, [(1, 'a', 0.0)])
    clock.advance(hours=2)  # the guard's window from the insert above is long past
    with site.write_chunk('events', writer.active) as conn:  # same cached connection
        conn.execute('INSERT INTO events (id, x) VALUES (?, 2)', (new_id(START).bytes,))
    with site.update('events', key) as conn:  # an update changes rows in place, any time
        conn.execute('UPDATE events SET x = 5 WHERE id = ?', (key,))
    site.set_id_tolerance('events', '3h')
    assert site.info('events').id_tolerance == 3 * 3600


# ---------------------------------------------------------------- size rotation


def test_a_size_rotation_names_the_next_chunk_after_its_rows(
    site: Site, events, clock: Clock
) -> None:
    events(rotation='1G', id_tolerance='1d')
    writer = site.writer('events')
    late = new_id(clock() + timedelta(hours=1)).bytes  # an id ahead of the clock
    with writer.insert() as conn:
        conn.execute('INSERT INTO events (id, x) VALUES (?, 1)', (late,))
    first = writer.active
    second = site.rotate('events')
    assert second.bytes > late and first != second
    with writer.insert() as conn:
        conn.execute('INSERT INTO events (id, x) VALUES (?, 2)', (new_id(clock()).bytes,))
    assert writer.active == second


# ---------------------------------------------------------------- lease and maintenance


def test_one_holder_at_a_time(tmp_path, clock: Clock) -> None:
    with (
        Site.open(tmp_path / 's', clock=clock) as one,
        Site.open(tmp_path / 's', clock=clock) as two,
    ):
        with one.lease() as held:
            assert held
            with two.lease() as other:
                assert not other
            with one.lease() as again:  # the holder may take it again
                assert again
        with two.lease() as other:  # given back on exit
            assert other


def test_a_kept_lease_lapses(tmp_path, clock: Clock) -> None:
    with (
        Site.open(tmp_path / 's', clock=clock) as one,
        Site.open(tmp_path / 's', clock=clock) as two,
    ):
        with one.lease(keep=True, ttl='1m') as held:
            assert held
        with two.lease() as other:
            assert not other
        clock.advance(minutes=2)
        with two.lease() as other:
            assert other


def test_maintain_rotates_seals_warms_and_collects(site: Site, events, clock: Clock) -> None:
    events(rotation='@hourly', grace='0s', columnar_after='1h')
    insert(site, site.writer('events'), [(1, 'a', 0.0)])
    clock.advance(hours=3)
    report = site.maintain()
    assert report['events']['rotated'] is True
    assert len(report['events']['sealed']) == 1 and len(report['events']['warmed']) == 1
    assert report['gc'] == []
    with site.lease('maintain', keep=True):
        other = Site.open(site.path, clock=clock)
        try:
            assert other.maintain() is None
        finally:
            other.close()


# ---------------------------------------------------------------- bounds at refresh


def test_refresh_tightens_bounds_widened_by_writes(site: Site, events, clock: Clock) -> None:
    events(rotation='@hourly', grace='0s')
    writer = site.writer('events')
    keys = insert(site, writer, [(1, 'a', 0.0), (2, 'b', 0.0)])
    chunk = writer.active
    clock.advance(hours=1)
    insert(site, writer, [(3, 'c', 0.0)])
    site.seal_due('events')
    for value in (100, 2):  # widen to 100, then back: the bound stays at 100 until a refresh
        with site.update('events', keys[1]) as conn:
            conn.execute('UPDATE events SET x = ? WHERE id = ?', (value, keys[1]))
    row = next(r for r in tracking(site) if r['id'] == chunk.bytes)
    assert (row['x_max'], row['version']) == (100, 2)
    site.refresh('events', chunk)
    row = next(r for r in tracking(site) if r['id'] == chunk.bytes)
    assert (row['x_min'], row['x_max'], row['replica']) == (1, 2, 2)
    assert site.check('events').ok
