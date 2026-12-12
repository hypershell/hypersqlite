# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""Tests for rotation by size and by schedule."""

import uuid
from contextlib import closing
from datetime import UTC, datetime

from conftest import Clock, insert, tracking

from hypersqlite.ids import id_floor, parse_time
from hypersqlite.site import Site


def states(site: Site) -> list[str]:
    return [row['state'] for row in tracking(site)]


def active_id(site: Site) -> uuid.UUID:
    row = site.index.execute("SELECT id FROM events WHERE state = 'active'").fetchone()
    return uuid.UUID(bytes=row[0])


def test_rotation_by_size(site: Site, events) -> None:
    events(rotation='16K')
    writer = site.writer('events')
    for batch in range(20):
        insert(site, writer, [(batch, 'v' * 400, 0.0) for _ in range(10)])
    rows = tracking(site)
    assert len(rows) > 2
    assert states(site).count('active') == 1
    assert set(states(site)) == {'active', 'closing'}
    assert all(row['closing'] is not None for row in rows if row['state'] == 'closing')
    # Every batch landed whole in one chunk (a chunk may overshoot the size).
    total = 0
    for row in rows:
        ref = site.plan('events').chunks[[r['id'] for r in rows].index(row['id'])]
        with closing(ref.read_sqlite()) as conn:
            counts = conn.execute('SELECT x, count(*) FROM events GROUP BY x').fetchall()
        assert all(count == 10 for _, count in counts)
        total += sum(count for _, count in counts)
    assert total == 200


def test_rotation_by_schedule(site: Site, events, clock: Clock) -> None:
    events(rotation='@hourly')
    writer = site.writer('events')
    first = active_id(site)
    insert(site, writer, [(1, 'a', 0.0)])
    assert writer.deadline == datetime(2026, 1, 1, 1, 0, tzinfo=UTC)
    clock.set(datetime(2026, 1, 1, 0, 59, 59, tzinfo=UTC))
    insert(site, writer, [(2, 'b', 0.0)])
    assert active_id(site) == first
    clock.set(datetime(2026, 1, 1, 1, 0, tzinfo=UTC))
    insert(site, writer, [(3, 'c', 0.0)])
    second = active_id(site)
    assert second == id_floor(datetime(2026, 1, 1, 1, 0, tzinfo=UTC))
    assert states(site) == ['closing', 'active']
    assert writer.deadline == datetime(2026, 1, 1, 2, 0, tzinfo=UTC)


def test_schedule_idle_across_periods(site: Site, events, clock: Clock) -> None:
    events(rotation='@hourly')
    writer = site.writer('events')
    insert(site, writer, [(1, 'a', 0.0)])
    clock.set(datetime(2026, 1, 1, 5, 30, tzinfo=UTC))
    insert(site, writer, [(2, 'b', 0.0)])
    rows = tracking(site)
    assert len(rows) == 2  # no chunks for the idle hours
    assert active_id(site) == id_floor(datetime(2026, 1, 1, 5, 0, tzinfo=UTC))
    assert writer.deadline == datetime(2026, 1, 1, 6, 0, tzinfo=UTC)
    closed = [row for row in rows if row['state'] == 'closing']
    assert parse_time(closed[0]['closing']) == clock.now


def test_two_writers_adopt_one_chunk(site: Site, events, clock: Clock) -> None:
    events(rotation='@hourly')
    one, two = site.writer('events'), site.writer('events')
    insert(site, one, [(1, 'a', 0.0)])
    insert(site, two, [(2, 'b', 0.0)])
    assert one.active == two.active
    clock.set(datetime(2026, 1, 1, 1, 0, 30, tzinfo=UTC))
    insert(site, one, [(3, 'c', 0.0)])
    insert(site, two, [(4, 'd', 0.0)])
    assert one.active == two.active == active_id(site)
    assert len(tracking(site)) == 2


def test_rotation_rechecks_under_the_lock(site: Site, events, clock: Clock) -> None:
    events(rotation='@hourly')
    one, two = site.writer('events'), site.writer('events')
    insert(site, one, [(1, 'a', 0.0)])
    insert(site, two, [(2, 'b', 0.0)])
    clock.set(datetime(2026, 1, 1, 1, 0, 30, tzinfo=UTC))
    insert(site, one, [(3, 'c', 0.0)])
    two._rotate()  # stale cache, still due by its own deadline: must adopt, not rotate
    assert two.active == one.active
    assert len(tracking(site)) == 2


def test_two_sites_size_rotation(tmp_path, clock: Clock) -> None:
    from conftest import create_events

    with Site.open(tmp_path / 's', clock=clock) as first:
        create_events(first)
        first.make_hyper('events', rotation='8K')
        with Site.open(tmp_path / 's', clock=clock) as second:
            a, b = first.writer('events'), second.writer('events')
            for batch in range(10):
                insert(first, a, [(batch, 'v' * 300, 0.0)] * 5)
                insert(second, b, [(batch, 'w' * 300, 0.0)] * 5)
            assert states(first).count('active') == 1
            assert len(states(first)) > 2
            total = 0
            for ref in first.plan('events').chunks:
                with closing(ref.read_sqlite()) as conn:
                    total += conn.execute('SELECT count(*) FROM events').fetchone()[0]
            assert total == 100


def test_data_version_skips_queries(site: Site, events) -> None:
    events(rotation='@hourly')
    writer = site.writer('events')
    insert(site, writer, [(1, 'a', 0.0)])
    seen: list[str] = []
    writer.index.set_trace_callback(seen.append)
    insert(site, writer, [(2, 'b', 0.0)])
    assert seen == ['PRAGMA data_version']
    site.index.execute('CREATE TABLE other (v INTEGER)')  # any commit by another connection
    seen.clear()
    insert(site, writer, [(3, 'c', 0.0)])
    assert len(seen) > 1


def test_policy_change_applies_to_next_rotation(site: Site, events, clock: Clock) -> None:
    events(rotation='@daily')
    writer = site.writer('events')
    insert(site, writer, [(1, 'a', 0.0)])
    assert writer.deadline == datetime(2026, 1, 2, tzinfo=UTC)
    site.set_rotation('events', '@hourly')
    insert(site, writer, [(2, 'b', 0.0)])
    assert writer.deadline == datetime(2026, 1, 1, 1, 0, tzinfo=UTC)
    assert len(tracking(site)) == 1
    site.set_rotation('events', '4K')
    for batch in range(5):
        insert(site, writer, [(batch, 'v' * 500, 0.0)] * 5)
    assert writer.deadline is None
    assert len(tracking(site)) > 1
