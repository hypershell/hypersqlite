# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""Tests for archiving to Parquet, reading through DuckDB, gc, and check."""

import uuid
from datetime import UTC, datetime, timedelta

import duckdb
import pytest
from conftest import Clock, insert, needs_duckdb, tracking

from hypersqlite.chunk import chunk_path
from hypersqlite.errors import ArchivedChunkError, HyperError
from hypersqlite.predicate import Col, row_sql
from hypersqlite.site import Site


@pytest.fixture
def two_chunks(site: Site, events, clock: Clock) -> tuple[uuid.UUID, list[bytes]]:
    """A sealed chunk with x 1..5 (keys returned), and an active one with x 100."""
    events(rotation='@hourly', grace='10m')
    writer = site.writer('events')
    keys = insert(site, writer, [(i, f'v{i}', i / 2) for i in (5, 3, 1, 4, 2)])
    sealed = writer.active
    clock.advance(hours=1)
    insert(site, writer, [(100, 'w', 0.0)])
    clock.advance(minutes=10)
    assert site.seal_due('events') == [sealed]
    return sealed, keys


@needs_duckdb
def test_archive_and_read(site: Site, two_chunks, clock: Clock) -> None:
    chunk_id, keys = two_chunks
    target = site.archive('events', chunk_id)
    assert target == chunk_path(site.path, 'events', chunk_id, 'parquet') and target.exists()
    row = next(row for row in tracking(site) if row['id'] == chunk_id.bytes)
    assert (row['state'], row['format']) == ('archived', 'parquet')
    assert row['archived'] is not None
    deferred = site.index.execute('SELECT path FROM "_deferred"').fetchall()
    assert deferred == [(f'events/{chunk_id}.db',)]
    assert not list((site.path / 'events').glob('*.tmp')) and not list(
        (site.path / 'events').glob('*.copy')
    )
    ref = next(ref for ref in site.plan('events').chunks if ref.id == chunk_id)
    assert ref.format == 'parquet'
    with ref.read_duckdb() as conn:
        ids = [r[0] for r in conn.execute('SELECT id FROM events').fetchall()]
        assert ids == sorted(keys)  # sorted by key
        sql, params = site.plan('events', Col('x') >= 3).where('duckdb')
        found = conn.execute(f'SELECT x FROM events WHERE {sql} ORDER BY x', params).fetchall()
        assert found == [(3,), (4,), (5,)]
        assert conn.execute('SELECT count(*) FROM idx."_hyper"').fetchone() == (1,)
    with pytest.raises(HyperError):
        ref.read_sqlite()
    # gc waits for grace, then removes the old .db
    assert site.gc() == []
    assert chunk_path(site.path, 'events', chunk_id).exists()
    clock.advance(minutes=10)
    assert site.gc('events') == [chunk_path(site.path, 'events', chunk_id)]
    assert not chunk_path(site.path, 'events', chunk_id).exists()
    assert site.index.execute('SELECT count(*) FROM "_deferred"').fetchone() == (0,)
    assert site.check('events').ok


@needs_duckdb
def test_duckdb_key_seam(site: Site, two_chunks) -> None:
    chunk_id, keys = two_chunks
    site.archive('events', chunk_id)
    refs = {ref.state: ref for ref in site.plan('events').chunks}
    by_key = Col('id') == keys[0]
    now = datetime.now(UTC)  # row keys come from real time, not the test clock
    recent = Col('id').time_between(now - timedelta(days=1), now + timedelta(days=1))
    # Parquet: the key is BLOB. DuckDB accepts a UUID parameter for = but not for ranges.
    with refs['archived'].read_duckdb() as conn:
        sql, params = row_sql(by_key, 'duckdb', key='id')
        assert conn.execute(f'SELECT x FROM events WHERE {sql}', params).fetchall() == [(5,)]
        sql, params = row_sql(recent, 'duckdb', key='id')
        with pytest.raises(duckdb.BinderException):
            conn.execute(f'SELECT count(*) FROM events WHERE {sql}', params)
        sql, params = row_sql(recent, 'duckdb', key='id', key_value=bytes)
        assert conn.execute(f'SELECT count(*) FROM events WHERE {sql}', params).fetchone() == (5,)
    # sqlite_scan behaves the same way.
    [fresh] = insert(site, site.writer('events'), [(7, 'n', 0.0)])
    with refs['active'].read_duckdb() as conn:
        sql, params = row_sql(Col('id') == fresh, 'duckdb', key='id')
        assert conn.execute(f'SELECT x FROM events WHERE {sql}', params).fetchall() == [(7,)]
        sql, params = row_sql(recent, 'duckdb', key='id')
        with pytest.raises(duckdb.BinderException):
            conn.execute(f'SELECT x FROM events WHERE {sql}', params)
        sql, params = row_sql(recent, 'duckdb', key='id', key_value=bytes)
        found = conn.execute(f'SELECT x FROM events WHERE {sql} ORDER BY x', params).fetchall()
        assert found == [(7,), (100,)]


@needs_duckdb
def test_read_duckdb_over_sqlite_chunk(site: Site, two_chunks) -> None:
    active = next(ref for ref in site.plan('events').chunks if ref.state == 'active')
    with active.read_duckdb() as conn:
        assert conn.execute('SELECT x FROM events').fetchall() == [(100,)]


@needs_duckdb
def test_archived_chunks_are_read_only(site: Site, two_chunks) -> None:
    chunk_id, keys = two_chunks
    site.archive('events', chunk_id)
    with pytest.raises(ArchivedChunkError):
        with site.write_chunk('events', chunk_id):
            pass
    with pytest.raises(ArchivedChunkError):
        with site.update('events', keys[0]):
            pass
    with pytest.raises(ArchivedChunkError):
        site.archive('events', chunk_id)
    with pytest.raises(NotImplementedError):
        site.rewrite('events', chunk_id)


def test_archive_refuses_unsealed_or_dirty(site: Site, two_chunks) -> None:
    chunk_id, _ = two_chunks
    active = next(ref for ref in site.plan('events').chunks if ref.state == 'active')
    with pytest.raises(HyperError, match='sealed'):
        site.archive('events', active.id)
    site.index.execute('UPDATE events SET dirty = 1 WHERE id = ?', (chunk_id.bytes,))
    with pytest.raises(HyperError, match='dirty'):
        site.archive('events', chunk_id)


@needs_duckdb
def test_archive_due(site: Site, events, clock: Clock) -> None:
    events(rotation='@hourly', grace='0s', archive_after='1d')
    writer = site.writer('events')
    insert(site, writer, [(1, 'a', 0.0)])
    clock.advance(hours=1)
    insert(site, writer, [(2, 'b', 0.0)])
    [sealed] = site.seal_due('events')
    assert site.archive_due('events') == []
    clock.advance(days=1)
    assert site.archive_due('events') == [sealed]


def test_check_finds_broken_bound(site: Site, two_chunks) -> None:
    chunk_id, _ = two_chunks
    assert site.check('events').ok
    site.index.execute(
        'UPDATE events SET x_max = 2, y_nulls = NULL WHERE id = ?', (chunk_id.bytes,)
    )
    report = site.check('events')
    assert [(item[0], item[1]) for item in report.bad_bounds] == [(chunk_id, 'x')]
    assert 'outside' in report.bad_bounds[0][2]
    # The broken bound would prune a chunk that has a match: exactly what check guards.
    assert chunk_id not in [ref.id for ref in site.plan('events', Col('x') == 5).chunks]
    assert site.check('events', repair=True).repaired == [chunk_id]
    assert site.check('events').ok
    assert chunk_id in [ref.id for ref in site.plan('events', Col('x') == 5).chunks]


def test_check_reports_orphans(site: Site, two_chunks) -> None:
    stray = site.path / 'events' / f'{uuid.uuid7()}.db'
    stray.write_bytes(b'')
    leftover = site.path / 'events' / 'something.db.tmp'
    leftover.write_bytes(b'')
    report = site.check('events')
    assert sorted(report.orphans) == sorted([stray, leftover])
