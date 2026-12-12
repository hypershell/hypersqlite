# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""Tests for sealing, trigger widening, NULL counts, and the dirty count."""

import uuid
from datetime import UTC, datetime
from typing import Any

import pytest
from conftest import Clock, connect, insert, tracking

from hypersqlite.chunk import chunk_path
from hypersqlite.predicate import Col
from hypersqlite.site import Site, Writer


def rotate(site: Site, writer: Writer, clock: Clock) -> uuid.UUID:
    """Move to the next hour and insert nothing, rotating the active chunk."""
    old = writer.active
    clock.advance(hours=1)
    with writer.insert():
        pass
    assert old is not None and writer.active != old
    return old


def row_of(site: Site, chunk_id: uuid.UUID) -> dict[str, Any]:
    return next(row for row in tracking(site) if row['id'] == chunk_id.bytes)


def bounds_table(site: Site, chunk_id: uuid.UUID) -> dict[str, tuple[Any, Any, int]]:
    conn = connect(chunk_path(site.path, 'events', chunk_id))
    return {row[0]: row[1:] for row in conn.execute('SELECT col, lo, hi, nulls FROM _bounds')}


@pytest.fixture
def sealed(site: Site, events, clock: Clock) -> tuple[Writer, uuid.UUID, list[bytes]]:
    """A sealed chunk holding x in 1..3 (one NULL), y in 'b'..'d'."""
    events(rotation='@hourly', grace='5m')
    writer = site.writer('events')
    keys = insert(site, writer, [(1, 'b', 0.0), (3, 'd', 1.0), (None, 'c', 2.0), (2, None, 3.0)])
    chunk_id = rotate(site, writer, clock)
    clock.advance(minutes=4)
    assert site.seal_due('events') == []  # grace has not passed
    clock.advance(minutes=1)
    assert site.seal_due('events') == [chunk_id]
    return writer, chunk_id, keys


def test_seal_records_bounds(site: Site, sealed) -> None:
    _, chunk_id, keys = sealed
    row = row_of(site, chunk_id)
    assert row['state'] == 'sealed' and row['sealed'] is not None
    assert row['rows'] == 4 and row['bytes'] > 0 and row['dirty'] == 0
    assert (row['x_min'], row['x_max'], row['x_nulls']) == (1, 3, 1)
    assert (row['y_min'], row['y_max'], row['y_nulls']) == ('b', 'd', 1)
    assert (row['id_min'], row['id_max'], row['id_nulls']) == (min(keys), max(keys), 0)
    assert bounds_table(site, chunk_id)['x'] == (1, 3, 1)
    conn = connect(chunk_path(site.path, 'events', chunk_id))
    assert conn.execute("SELECT value FROM _meta WHERE key = 'state'").fetchone() == ('sealed',)


def test_insert_after_seal_widens(site: Site, sealed) -> None:
    _, chunk_id, _ = sealed
    with site.write_chunk('events', chunk_id) as conn:
        conn.execute('INSERT INTO events VALUES (?, 10, ?, 0.0)', (uuid.uuid7().bytes, 'a'))
        conn.execute('INSERT INTO events VALUES (?, NULL, NULL, 0.0)', (uuid.uuid7().bytes,))
    assert bounds_table(site, chunk_id)['x'] == (1, 10, 2)
    row = row_of(site, chunk_id)
    assert (row['x_min'], row['x_max'], row['x_nulls']) == (1, 10, 2)
    assert (row['y_min'], row['y_max'], row['y_nulls']) == ('a', 'd', 2)
    assert row['dirty'] == 0
    assert site.check('events').ok


def test_update_after_seal_widens_and_counts_nulls(site: Site, sealed) -> None:
    _, chunk_id, keys = sealed
    with site.update('events', keys[0]) as conn:  # x 1 -> -5
        conn.execute('UPDATE events SET x = -5 WHERE id = ?', (keys[0],))
    with site.update('events', keys[1]) as conn:  # x 3 -> NULL: nulls + 1, hi stays
        conn.execute('UPDATE events SET x = NULL WHERE id = ?', (keys[1],))
    with site.update('events', keys[2]) as conn:  # x NULL -> 2: never decrement
        conn.execute('UPDATE events SET x = 2 WHERE id = ?', (keys[2],))
    with site.update('events', keys[3]) as conn:  # y NULL -> NULL is not a new NULL
        conn.execute('UPDATE events SET y = NULL, z = 9.0 WHERE id = ?', (keys[3],))
    row = row_of(site, chunk_id)
    assert (row['x_min'], row['x_max'], row['x_nulls']) == (-5, 3, 2)
    assert row['y_nulls'] == 1
    with site.write_chunk('events', chunk_id) as conn:  # deletes never touch stats
        conn.execute('DELETE FROM events')
    row = row_of(site, chunk_id)
    assert (row['x_min'], row['x_max'], row['x_nulls']) == (-5, 3, 2)
    assert site.check('events').ok


def test_update_finds_rows_in_active_and_sealed(site: Site, sealed) -> None:
    writer, chunk_id, keys = sealed
    [fresh] = insert(site, writer, [(7, 'q', 0.0)])
    with site.update('events', fresh) as conn:
        conn.execute('UPDATE events SET x = 8 WHERE id = ?', (fresh,))
    with site.update('events', keys[0]) as conn:
        assert conn.execute('SELECT x FROM events WHERE id = ?', (keys[0],)).fetchone() == (1,)
    with pytest.raises(KeyError):
        with site.update('events', uuid.uuid7()):
            pass


def test_dirty_is_a_count(site: Site, sealed) -> None:
    _, chunk_id, _ = sealed
    with site.write_chunk('events', chunk_id) as conn:
        assert row_of(site, chunk_id)['dirty'] == 1
        conn.execute('INSERT INTO events VALUES (?, 50, NULL, 0.0)', (uuid.uuid7().bytes,))
    assert row_of(site, chunk_id)['dirty'] == 0
    # Another writer is mid-cycle (dirty = 1): finishing ours must not clear theirs.
    site.index.execute('UPDATE events SET dirty = 1 WHERE id = ?', (chunk_id.bytes,))
    with site.write_chunk('events', chunk_id) as conn:
        assert row_of(site, chunk_id)['dirty'] == 2
        conn.execute('INSERT INTO events VALUES (?, 60, NULL, 0.0)', (uuid.uuid7().bytes,))
    row = row_of(site, chunk_id)
    assert row['dirty'] == 1 and row['x_max'] == 60


def test_error_rolls_back_and_releases_dirty(site: Site, sealed) -> None:
    _, chunk_id, _ = sealed
    with pytest.raises(RuntimeError):
        with site.write_chunk('events', chunk_id) as conn:
            conn.execute('INSERT INTO events VALUES (?, 99, NULL, 0.0)', (uuid.uuid7().bytes,))
            raise RuntimeError('boom')
    row = row_of(site, chunk_id)
    assert row['dirty'] == 0 and row['x_max'] == 3


def test_crash_leaves_dirty_and_chunk_is_scanned(site: Site, sealed) -> None:
    _, chunk_id, _ = sealed
    site.index.execute('UPDATE events SET dirty = 1 WHERE id = ?', (chunk_id.bytes,))
    plan = site.plan('events', Col('x') > 100)
    assert chunk_id in [ref.id for ref in plan.chunks]
    report = site.check('events')
    assert report.dirty == [chunk_id] and not report.ok
    assert site.check('events', repair=True).repaired == [chunk_id]
    assert site.check('events').ok
    assert chunk_id not in [ref.id for ref in site.plan('events', Col('x') > 100).chunks]


def test_writer_detects_seal_it_missed(site: Site, events, clock: Clock) -> None:
    events(rotation='@hourly', grace='0s')
    one, two = site.writer('events'), site.writer('events')
    insert(site, one, [(1, 'a', 0.0)])
    stale = one.active
    clock.set(datetime(2026, 1, 1, 1, 0, tzinfo=UTC))
    insert(site, two, [(2, 'b', 0.0)])
    assert site.seal_due('events') == [stale]
    one._version = one._data_version()  # pretend the change went unnoticed
    clock.set(datetime(2026, 1, 1, 0, 30, tzinfo=UTC))  # and that its deadline is not due
    [key] = insert(site, one, [(3, 'c', 0.0)])
    assert one.active == two.active != stale
    conn = connect(chunk_path(site.path, 'events', stale))
    assert conn.execute('SELECT count(*) FROM events WHERE id = ?', (key,)).fetchone() == (0,)


def test_write_to_closing_chunk_keeps_bounds(site: Site, events, clock: Clock) -> None:
    events(rotation='@hourly', grace='0s')
    writer = site.writer('events')
    insert(site, writer, [(1, 'a', 0.0)])
    chunk_id = rotate(site, writer, clock)
    with site.write_chunk('events', chunk_id) as conn:  # closing: a dirty cycle, no _bounds yet
        conn.execute('INSERT INTO events VALUES (?, 40, NULL, 0.0)', (uuid.uuid7().bytes,))
    assert row_of(site, chunk_id)['dirty'] == 0
    site.seal_due('events')
    assert row_of(site, chunk_id)['x_max'] == 40
