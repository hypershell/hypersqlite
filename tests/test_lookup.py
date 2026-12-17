# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""Key lookups and newest-first walks: logarithmic in the chunks, and the same chunks (E20)."""

import uuid

import pytest
from conftest import Clock, insert

from hypersqlite.ids import as_uuid, id_floor
from hypersqlite.predicate import Col, key_range, prune_sql
from hypersqlite.site import Site


def full_scan(site: Site, pred) -> list[uuid.UUID]:
    """The chunks the generic pruning condition keeps, read from every tracking row."""
    info = site.info('events')
    sql, params = prune_sql(pred, info.stats)
    rows = site.index.execute(f'SELECT id FROM "events" WHERE {sql} ORDER BY id', params)
    return [as_uuid(row[0]) for row in rows]


def kept(site: Site, pred) -> list[uuid.UUID]:
    return [ref.id for ref in site.plan('events', pred).chunks]


def reach_holds(site: Site) -> bool:
    """reach never decreases in key-minimum order, and covers every key maximum before it."""
    rows = site.index.execute(
        'SELECT id_min, id_max, reach FROM "events" WHERE id_min IS NOT NULL ORDER BY id_min, reach'
    ).fetchall()
    ordered = all(a[2] <= b[2] for a, b in zip(rows, rows[1:], strict=False))
    covered = all(row[2] >= max(o[1] for o in rows if o[0] <= row[0]) for row in rows)
    return ordered and covered


@pytest.fixture
def many(site: Site, events, clock: Clock) -> list[list[bytes]]:
    """Forty hourly chunks of five rows, sealed, and an empty active chunk; each chunk's keys."""
    events(rotation='@hourly', grace='0s')
    writer = site.writer('events')
    keys = []
    for block in range(40):
        keys.append(insert(site, writer, [(block, str(block), 0.0)] * 5))
        clock.advance(hours=1)
    with writer.insert():
        pass
    site.seal_due('events')
    return keys


def test_key_range_reads_top_level_conditions() -> None:
    a, b = uuid.uuid4(), uuid.uuid4()
    low, high = sorted([a.bytes, b.bytes])
    key = Col('id')
    assert key_range(key == a, 'id') == (a.bytes, a.bytes)
    assert key_range((key >= low) & (key < high) & (Col('x') == 1), 'id') == (low, high)
    assert key_range(key.isin([a, b]), 'id') == (low, high)
    assert key_range(key.between(low, high), 'id') == (low, high)
    assert key_range(key > low, 'id') == (low, None)
    assert key_range(~(key >= high), 'id') == (None, high)  # NOT pushed down to <
    assert key_range((key == a) | (key == b), 'id') is None  # under OR
    assert key_range(key != a, 'id') is None
    assert key_range(key.isin([]), 'id') is None
    assert key_range(Col('x') == 1, 'id') is None
    assert key_range(key == 5, 'id') is None  # not a key value: the predicate still decides
    assert key_range(None, 'id') is None


def test_every_key_keeps_what_a_full_scan_keeps(site: Site, many: list[list[bytes]]) -> None:
    for keys in many:
        for key in keys:
            pred = Col('id') == key
            assert kept(site, pred) == full_scan(site, pred)
            assert len(kept(site, pred)) == 2  # its chunk and the active one
    for first, last in [(0, 39), (5, 9), (39, 39), (0, 0)]:
        pred = (Col('id') >= min(many[first])) & (Col('id') <= max(many[last]))
        assert kept(site, pred) == full_scan(site, pred)
    since = Col('id') >= id_floor(site.clock())
    assert kept(site, since) == full_scan(site, since)


def test_a_key_lookup_searches_and_never_scans(site: Site, many: list[list[bytes]]) -> None:
    info = site.info('events')
    for pred in (Col('id') == many[20][0], Col('id') >= many[30][0], Col('id') < many[3][0]):
        sql, params = site._chunk_query(info, pred, 'id')
        steps = [row[-1] for row in site.index.execute(f'EXPLAIN QUERY PLAN {sql}', params)]
        assert not [step for step in steps if step.startswith('SCAN')], steps
        assert sum(step.startswith('SEARCH') for step in steps) >= 3, steps


def test_overlapping_ranges_are_found(site: Site, many: list[list[bytes]]) -> None:
    # A raw write puts an old key into a newer sealed chunk: their key ranges now overlap. The
    # stray key lies just above the old chunk's least key, so inside its range (a chunk's five
    # keys share a millisecond, in random order: any one of them may be its greatest).
    newer = kept(site, Col('id') == many[30][0])[0]
    old_key = uuid.UUID(bytes=min(many[2]))
    stray = uuid.UUID(int=old_key.int + 1).bytes
    assert stray < max(many[2])
    with site.write_chunk('events', newer) as conn:
        conn.execute('INSERT INTO events (id, x, y, z) VALUES (?, 2, ?, 0.0)', (stray, '2'))
    assert reach_holds(site)
    found = kept(site, Col('id') == stray)
    assert newer in found and kept(site, Col('id') == many[2][0])[0] in found
    for keys in many:
        for key in keys:
            assert kept(site, Col('id') == key) == full_scan(site, Col('id') == key)


def test_reach_holds_through_dirty_cycles_and_rebuilds(site: Site, many: list[list[bytes]]) -> None:
    assert reach_holds(site)
    for block in (3, 17, 38):
        with site.update('events', many[block][1]) as conn:
            conn.execute('UPDATE events SET x = -1 WHERE id = ?', (many[block][1],))
            dirty = kept(site, Col('id') == many[0][0])  # any key: the dirty chunk is kept
            assert len(dirty) == 3
    assert reach_holds(site)
    site.rebuild_index('events')
    assert reach_holds(site)
    for keys in many:
        pred = Col('id') == keys[0]
        assert kept(site, pred) == full_scan(site, pred)


def test_walk_reads_live_chunks_then_sealed_by_reach(site: Site, many: list[list[bytes]]) -> None:
    walked = list(site.walk('events'))
    assert walked[0].state == 'active' and walked[0].reach is None
    sealed = walked[1:]
    assert all(ref.state == 'sealed' and ref.reach is not None for ref in sealed)
    assert all(a.reach >= b.reach for a, b in zip(sealed, sealed[1:], strict=False))
    assert sorted(ref.id for ref in walked) == [ref.id for ref in site.plan('events').chunks]
    everything = list(site.walk('events', Col('x') == 3, prune=False))
    assert [ref.id for ref in everything] == sorted((ref.id for ref in walked), reverse=True)
    assert all(ref.reach is None for ref in everything)
    narrowed = list(site.walk('events', Col('x') == 3))
    assert [ref.state for ref in narrowed] == ['active', 'sealed']
    assert narrowed[1].id == kept(site, Col('id') == many[3][0])[0]


def test_walk_stops_reading_when_its_reader_stops(site: Site, many: list[list[bytes]]) -> None:
    statements: list[str] = []
    list(site.walk('events'))  # a walk reads on a connection of its own, kept for the next
    (reader,) = site._local.walkers
    reader.conn.set_trace_callback(statements.append)
    try:
        walk = site.walk('events')
        [next(walk) for _ in range(3)]
        walk.close()
    finally:
        reader.conn.set_trace_callback(None)
    pages = [sql for sql in statements if 'ORDER BY reach DESC' in sql]
    assert len(pages) == 1  # the first page of eight; the other 33 sealed chunks never read
