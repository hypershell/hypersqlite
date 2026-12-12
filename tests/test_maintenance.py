# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""Tests for rotate, drop_before, rebuild_index, and the chunk connection cache."""

import sqlite3
import uuid
from contextlib import closing
from datetime import UTC, datetime
from typing import Any

import pytest
from conftest import START, Clock, create_events, insert, tracking

from hypersqlite.chunk import chunk_path
from hypersqlite.errors import HyperError
from hypersqlite.ids import id_floor, new_id
from hypersqlite.site import Site, Writer


def states(site: Site) -> dict[uuid.UUID, str]:
    return {uuid.UUID(bytes=row['id']): row['state'] for row in tracking(site)}


def every_key(site: Site) -> list[bytes]:
    found: list[bytes] = []
    for ref in site.plan('events').chunks:
        with closing(ref.read()) as conn:
            found += [row[0] for row in conn.execute('SELECT id FROM events')]
    return sorted(found)


def put(writer: Writer, *times: datetime) -> list[bytes]:
    """Insert one row per time, keyed at that time, through the writer."""
    keys = [new_id(when).bytes for when in times]
    with writer.insert() as conn:
        conn.executemany(
            "INSERT INTO events (id, x, y, z) VALUES (?, 1, 'a', 0.0)", [(k,) for k in keys]
        )
    return keys


def at(hour: int, minute: int = 0) -> datetime:
    return datetime(2026, 1, 1, hour, minute, tzinfo=UTC)


# ---------------------------------------------------------------- rotate


def test_rotate_size_table(site: Site, events) -> None:
    events(rotation='1G')
    writer = site.writer('events')
    insert(site, writer, [(1, 'a', 0.0)])
    old = writer.active
    new = site.rotate('events')
    assert new != old and states(site) == {old: 'closing', new: 'active'}
    insert(site, writer, [(2, 'b', 0.0)])  # the writer notices and follows
    assert writer.active == new


def test_rotate_schedule_table_off_boundary(site: Site, events, clock: Clock) -> None:
    events(rotation='@hourly', grace='0s')
    writer = site.writer('events')
    insert(site, writer, [(1, 'a', 0.0)])
    first = writer.active
    clock.set(at(0, 30))
    new = site.rotate('events')
    assert new == id_floor(at(0, 30))
    with pytest.raises(HyperError, match='already exists'):
        site.rotate('events')  # the same instant names the same chunk: refused, unchanged
    assert states(site) == {first: 'closing', new: 'active'}
    clock.set(at(0, 50))
    insert(site, writer, [(2, 'b', 0.0)])
    assert writer.active == new  # the schedule carries on: next boundary is 01:00
    clock.set(at(1, 5))
    insert(site, writer, [(3, 'c', 0.0)])
    assert writer.active == id_floor(at(1))
    assert site.seal_due('events') == [first, new]


# ---------------------------------------------------------------- drop_before


@pytest.fixture
def history(site: Site, events, clock: Clock) -> dict[str, Any]:
    """Hourly chunks A..D with rows keyed in their hour, A and D with replicas, E active.

    A 00:10-00:20 (replica), B 01:10-01:20 (sealed), C 02:10 and 02:50 (sealed),
    D 03:10 and 03:50 (replica), E 04:10 plus a late row keyed 00:30 (active).
    """
    events(rotation='@hourly', grace='10m', id_tolerance='1d')  # rows keyed off the clock
    writer = site.writer('events')
    chunks, keys = {}, {}
    plan = {
        'A': [at(0, 10), at(0, 20)],
        'B': [at(1, 10), at(1, 20)],
        'C': [at(2, 10), at(2, 50)],
        'D': [at(3, 10), at(3, 50)],
    }
    for name, times in plan.items():
        clock.set(times[0])
        keys[name] = put(writer, *times)
        chunks[name] = writer.active
    clock.set(at(4, 10))
    keys['E'] = put(writer, at(4, 10), at(0, 30))
    chunks['E'] = writer.active
    clock.set(at(4, 30))
    assert site.seal_due('events') == [chunks[name] for name in 'ABCD']
    assert site.refresh('events', chunks['A']) is not None
    assert site.refresh('events', chunks['D']) is not None
    return {'chunks': chunks, 'keys': keys}


def test_drop_before(site: Site, history, clock: Clock) -> None:
    chunks, keys = history['chunks'], history['keys']
    report = site.drop_before('events', at(2, 30))
    assert report.dropped == [chunks['A'], chunks['B']]
    assert report.trimmed == {chunks['C']: 1, chunks['E']: 1}
    assert set(states(site)) == {chunks[name] for name in 'CDE'}
    cutoff = id_floor(at(2, 30)).bytes
    assert every_key(site) == sorted(k for name in 'CDE' for k in keys[name] if k >= cutoff)
    deferred = {row[0] for row in site.index.execute('SELECT path FROM "_deferred"')}
    assert {
        f'events/{chunks["A"]}.db',
        f'events/{chunks["A"]}.v0.pq',
        f'events/{chunks["B"]}.db',
    } <= deferred
    assert site.check('events').ok
    # The replicated straddler is trimmed through the dirty cycle, which stales its replica;
    # C is now wholly before the cutoff.
    report = site.drop_before('events', at(3, 30))
    assert report.dropped == [chunks['C']]
    assert report.trimmed == {chunks['D']: 1}
    assert every_key(site) == sorted([keys['D'][1], keys['E'][0]])
    row = next(row for row in tracking(site) if row['id'] == chunks['D'].bytes)
    assert (row['id_max'], row['dirty'], row['version'], row['replica']) == (
        keys['D'][1],
        0,
        1,
        0,
    )
    clock.advance(minutes=10)
    removed = site.gc('events')
    assert chunk_path(site.path, 'events', chunks['B']) in removed
    assert not (site.path / 'events' / f'{chunks["A"]}.v0.pq').exists()
    assert site.check('events').ok


def test_drop_before_trims_a_dirty_chunk_instead_of_dropping(site: Site, history) -> None:
    chunks = history['chunks']
    site.index.execute('UPDATE events SET dirty = 1 WHERE id = ?', (chunks['B'].bytes,))
    report = site.drop_before('events', at(2, 30))
    assert chunks['B'] not in report.dropped and report.trimmed[chunks['B']] == 2
    assert chunks['B'] in states(site)


def test_drop_before_nothing_old(site: Site, history) -> None:
    report = site.drop_before('events', at(0))
    assert (report.dropped, report.trimmed) == ([], {})


# ---------------------------------------------------------------- rebuild_index


def test_rebuild_index_after_losing_the_tracking_table(site: Site, history, clock) -> None:
    chunks = history['chunks']
    clock.set(at(5, 5))
    closing_chunk = chunks['E']
    insert(site, site.writer('events'), [(7, 'q', 0.0)])  # rotates: E closing, F active
    before = {uuid.UUID(bytes=row['id']): row for row in tracking(site)}
    keys = every_key(site)
    site.index.execute('DROP TABLE events')
    site.index.execute('DELETE FROM "_deferred"')
    added = site.rebuild_index('events')
    assert added == sorted(before)
    after = {uuid.UUID(bytes=row['id']): row for row in tracking(site)}
    assert {k: r['state'] for k, r in after.items()} == {k: r['state'] for k, r in before.items()}
    assert after[closing_chunk]['state'] == 'closing'
    bounds = [name for name in before[chunks['A']] if name.endswith(('_min', '_max', '_nulls'))]
    for name in ('A', 'B', 'C', 'D'):  # sealed, bounds from _bounds
        chunk_id = chunks[name]
        assert {b: after[chunk_id][b] for b in bounds} == {b: before[chunk_id][b] for b in bounds}
        assert after[chunk_id]['rows'] == before[chunk_id]['rows'] == 2
        assert after[chunk_id]['replica'] is None
        # A version past any replica file left behind, so a refresh never reuses its name.
        assert after[chunk_id]['version'] == (1 if name in 'AD' else 0)
    assert every_key(site) == keys
    # Replicas of re-registered chunks are not trusted: they are queued for deletion.
    deferred = {row[0] for row in site.index.execute('SELECT path FROM "_deferred"')}
    assert deferred == {f'events/{chunks["A"]}.v0.pq', f'events/{chunks["D"]}.v0.pq'}
    assert site.check('events').ok
    assert site.rebuild_index('events') == []  # nothing left to add


def test_rebuild_index_leaves_dropped_chunks_dropped(site: Site, history) -> None:
    chunks = history['chunks']
    report = site.drop_before('events', at(2, 30))
    site.index.execute('DELETE FROM events')  # files of A and B wait in _deferred
    site.rebuild_index('events')
    assert set(states(site)) == {chunks[name] for name in 'CDE'}
    assert not set(report.dropped) & set(states(site))


def test_rebuild_index_registers_an_active_chunk(site: Site, events, clock: Clock) -> None:
    events(rotation='@hourly')
    [original] = states(site)
    site.index.execute('DELETE FROM events')
    assert site.rebuild_index('events') == [original]  # its file is there: active again
    assert states(site) == {original: 'active'}
    site.index.execute('DELETE FROM events')
    chunk_path(site.path, 'events', original).unlink()  # and now no file either
    [new] = site.rebuild_index('events')
    assert new == id_floor(START) and states(site) == {new: 'active'}
    insert(site, site.writer('events'), [(1, 'a', 0.0)])


def test_rebuild_index_restores_the_registration_from_a_chunk(site: Site, events) -> None:
    events(rotation='@hourly', columnar_after='1d')
    insert(site, site.writer('events'), [(1, 'a', 0.0)])
    before = site.info('events')
    site.index.execute('DELETE FROM "_hyper"')
    site.index.execute('DELETE FROM events')
    assert len(site.rebuild_index('events')) == 1
    after = site.info('events')
    assert (after.key, str(after.rotation), after.stats, after.columnar_after) == (
        before.key,
        str(before.rotation),
        before.stats,
        before.columnar_after,
    )


def test_rebuild_index_needs_a_registration(site: Site, events) -> None:
    events()
    site.index.execute('DELETE FROM "_hyper"')
    for path in (site.path / 'events').glob('*.db'):
        path.unlink()
    with pytest.raises(KeyError):
        site.rebuild_index('events')


def test_rebuild_index_ignores_other_tables_files(tmp_path, clock: Clock) -> None:
    with Site.open(tmp_path / 'one', clock=clock) as one, Site.open(tmp_path / 'two') as two:
        for site in (one, two):
            create_events(site)
            site.make_hyper('events', rotation='1G')
            insert(site, site.writer('events'), [(1, 'a', 0.0)])
        [stray] = list((two.path / 'events').glob('*.db'))
        target = one.path / 'events' / f'{uuid.uuid7()}.db'
        target.write_bytes(stray.read_bytes())  # right table, but _meta names another chunk
        one.index.execute('DELETE FROM events WHERE state != ?', ('active',))
        assert one.rebuild_index('events') == []


# ---------------------------------------------------------------- connection cache


@pytest.fixture
def sealed_chunks(tmp_path, clock: Clock) -> Any:
    """Four sealed chunks on a site with room for two cached connections."""
    with Site.open(tmp_path / 'site', clock=clock, cache_size=2) as site:
        create_events(site)
        site.make_hyper('events', rotation='@hourly', grace='0s')
        writer = site.writer('events')
        made = []
        for _ in range(4):
            insert(site, writer, [(1, 'a', 0.0)])
            made.append(writer.active)
            clock.advance(hours=1)
            with writer.insert():
                pass
        site.seal_due('events')
        yield site, made


def test_cache_reuses_and_bounds_connections(sealed_chunks) -> None:
    site, made = sealed_chunks
    seen = []
    for chunk_id in made + made[-1:]:
        with site.write_chunk('events', chunk_id) as conn:
            seen.append(conn)
    assert seen[-1] is seen[-2]  # the same chunk again: the same connection
    assert len(site._chunks) == 2
    with pytest.raises(sqlite3.ProgrammingError):  # evicted, least recently used first
        seen[0].execute('SELECT 1')
    site.close()
    with pytest.raises(sqlite3.ProgrammingError):
        seen[-1].execute('SELECT 1')


def test_cache_never_closes_a_connection_in_use(sealed_chunks) -> None:
    site, made = sealed_chunks
    with site.write_chunk('events', made[0]) as one:
        with site.write_chunk('events', made[1]) as two:
            with site.write_chunk('events', made[2]) as three:
                for conn in (one, two, three):
                    conn.execute("INSERT INTO events VALUES (?, 5, 'b', 0.0)", (new_id().bytes,))
    assert len(site._chunks) == 2
    assert site.check('events').ok


def test_cache_drops_a_connection_after_an_error(sealed_chunks) -> None:
    site, made = sealed_chunks
    with pytest.raises(RuntimeError):
        with site.write_chunk('events', made[0]) as conn:
            raise RuntimeError('boom')
    with pytest.raises(sqlite3.ProgrammingError):
        conn.execute('SELECT 1')
    with site.write_chunk('events', made[0]) as again:
        assert again is not conn


def test_update_reuses_the_connection(site: Site, events, clock: Clock) -> None:
    events(rotation='@hourly', grace='0s')
    writer = site.writer('events')
    [key] = insert(site, writer, [(1, 'a', 0.0)])
    clock.advance(hours=1)
    with writer.insert():
        pass
    site.seal_due('events')
    opened = []
    for value in range(3):
        with site.update('events', key) as conn:
            conn.execute('UPDATE events SET x = ? WHERE id = ?', (value, key))
            opened.append(conn)
    assert opened[0] is opened[1] is opened[2]
