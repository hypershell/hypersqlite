# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""Parquet replicas: built from a version, staled by a write cycle, rebuilt, warmed, collected."""

import json
import os
import threading
import uuid
from contextlib import closing

import duckdb
import pytest
from conftest import Clock, extension_directory, insert, tracking

from hypersqlite.chunk import chunk_path, replica_path
from hypersqlite.site import Site


@pytest.fixture
def sealed(site: Site, events, clock: Clock) -> tuple[uuid.UUID, list[bytes]]:
    """A sealed chunk with x 1..5 (keys returned), and an active one with x 100."""
    events(rotation='@hourly', grace='10m')
    writer = site.writer('events')
    keys = insert(site, writer, [(i, f'v{i}', i / 2) for i in (5, 3, 1, 4, 2)])
    chunk = writer.active
    clock.advance(hours=1)
    insert(site, writer, [(100, 'w', 0.0)])
    clock.advance(minutes=10)
    assert site.seal_due('events') == [chunk]
    return chunk, keys


def row_of(site: Site, chunk_id: uuid.UUID) -> dict:
    return next(row for row in tracking(site) if row['id'] == chunk_id.bytes)


def parquet_rows(path) -> list[tuple]:
    with closing(duckdb.connect()) as duck:
        return duck.execute(
            f"SELECT id::BLOB, x, y, z FROM read_parquet('{path}') ORDER BY id"
        ).fetchall()


def chunk_rows(site: Site, chunk_id: uuid.UUID) -> list[tuple]:
    ref = next(ref for ref in site.plan('events').chunks if ref.id == chunk_id)
    with closing(ref.read()) as conn:
        return conn.execute('SELECT id, x, y, z FROM events ORDER BY id').fetchall()


def test_refresh_builds_a_replica_of_the_version(site: Site, sealed) -> None:
    chunk_id, keys = sealed
    path = site.refresh('events', chunk_id)
    assert path == replica_path(site.path, 'events', chunk_id, 0) and path.exists()
    assert parquet_rows(path) == chunk_rows(site, chunk_id)
    row = row_of(site, chunk_id)
    assert (row['version'], row['replica']) == (0, 0) and row['replicated'] is not None
    assert chunk_path(site.path, 'events', chunk_id).exists()  # the .db stays
    with closing(duckdb.connect()) as duck:
        meta = dict(
            duck.execute(
                'SELECT decode(key), decode(value) FROM parquet_kv_metadata(?)', [str(path)]
            ).fetchall()
        )
    assert json.loads(meta.pop('registration'))['stats'] == ['id', 'x', 'y']
    assert meta == {
        'table': 'events',
        'chunk': str(chunk_id),
        'version': '0',
        'schema_version': '1',
    }
    assert site.refresh('events', chunk_id) == path  # fresh: reused, not rebuilt
    assert not [p for p in path.parent.iterdir() if p.name.startswith('.')]


def test_a_write_cycle_stales_the_replica(site: Site, sealed, clock: Clock) -> None:
    chunk_id, keys = sealed
    first = site.refresh('events', chunk_id)
    with site.update('events', keys[0]) as conn:
        conn.execute('UPDATE events SET x = 50 WHERE id = ?', (keys[0],))
    row = row_of(site, chunk_id)
    assert (row['version'], row['replica'], row['x_max']) == (1, 0, 50)
    plan = site.plan('events')
    ref = next(ref for ref in plan.chunks if ref.id == chunk_id)
    assert not ref.fresh and '(stale)' in plan.explain()
    second = site.refresh('events', chunk_id)
    assert second == replica_path(site.path, 'events', chunk_id, 1)
    assert parquet_rows(second) == chunk_rows(site, chunk_id)
    assert row_of(site, chunk_id)['replica'] == 1
    deferred = {row[0] for row in site.index.execute('SELECT path FROM "_deferred"')}
    assert deferred == {f'events/{first.name}'}
    assert first.exists()  # a session may still be reading it, until grace has passed
    clock.advance(minutes=10)
    assert site.gc('events') == [first] and not first.exists()
    assert site.check('events').ok


def test_a_failed_write_still_stales_the_replica(site: Site, sealed) -> None:
    chunk_id, keys = sealed
    site.refresh('events', chunk_id)
    with pytest.raises(RuntimeError), site.update('events', keys[0]) as conn:
        conn.execute('UPDATE events SET x = 50 WHERE id = ?', (keys[0],))
        raise RuntimeError('rolled back')
    row = row_of(site, chunk_id)  # stale by one version: a rebuild is cheap, a wrong read is not
    assert (row['version'], row['replica'], row['dirty']) == (1, 0, 0)


def test_refresh_refuses_live_and_dirty_chunks(site: Site, sealed) -> None:
    chunk_id, keys = sealed
    active = next(row for row in tracking(site) if row['state'] == 'active')
    assert site.refresh('events', uuid.UUID(bytes=active['id'])) is None
    site.index.execute('UPDATE events SET dirty = 1 WHERE id = ?', (chunk_id.bytes,))
    assert site.refresh('events', chunk_id) is None


def test_a_write_during_the_build_is_never_recorded(site: Site, sealed, monkeypatch) -> None:
    chunk_id, keys = sealed
    import hypersqlite.site as module

    real = module.snapshot

    def snapshot_then_write(source, target, **options):
        real(source, target, **options)
        with site.update('events', keys[1]) as conn:  # lands after the copy was taken
            conn.execute('UPDATE events SET x = -1 WHERE id = ?', (keys[1],))

    monkeypatch.setattr(module, 'snapshot', snapshot_then_write)
    assert site.refresh('events', chunk_id) is None
    row = row_of(site, chunk_id)
    assert (row['version'], row['replica']) == (1, None)
    assert not list((site.path / 'events').glob('*.pq'))
    monkeypatch.setattr(module, 'snapshot', real)
    path = site.refresh('events', chunk_id)
    assert path is not None and parquet_rows(path) == chunk_rows(site, chunk_id)


def test_two_refreshers_agree(site: Site, sealed) -> None:
    chunk_id, _ = sealed
    results: list = []

    def refresh() -> None:
        results.append(site.refresh('events', chunk_id))

    threads = [threading.Thread(target=refresh) for _ in range(4)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    target = replica_path(site.path, 'events', chunk_id, 0)
    assert set(results) == {target} and target.exists()
    assert row_of(site, chunk_id)['replica'] == 0
    assert sorted(p.name for p in (site.path / 'events').iterdir() if p.suffix == '.pq') == [
        target.name
    ]
    assert not [p for p in (site.path / 'events').iterdir() if p.name.startswith('.')]


def test_stream_route_without_the_extension(tmp_path, clock: Clock) -> None:
    with Site.open(tmp_path / 'site', clock=clock, use_extension=False) as site:
        site.index.execute(
            'CREATE TABLE events (id BLOB PRIMARY KEY, x INTEGER, y TEXT, z REAL) STRICT'
        )
        site.make_hyper('events', rotation='@hourly', stats=['x'], grace='0s')
        writer = site.writer('events')
        insert(site, writer, [(1, 'a', 0.5), (None, None, None)])
        chunk = writer.active
        clock.advance(hours=1)
        insert(site, writer, [(2, 'b', 1.0)])
        site.seal_due('events')
        path = site.refresh('events', chunk)
        assert site.routes[chunk] == 'stream'
        assert parquet_rows(path) == chunk_rows(site, chunk)


@pytest.mark.skipif(extension_directory() is None, reason='no DuckDB extension directory set')
def test_extension_route(site: Site, sealed) -> None:
    chunk_id, _ = sealed
    path = site.refresh('events', chunk_id)
    assert site.routes[chunk_id] == 'extension'
    assert parquet_rows(path) == chunk_rows(site, chunk_id)


def test_warm_due_by_the_newest_row(site: Site, events, clock: Clock) -> None:
    events(rotation='@hourly', grace='0s', columnar_after='2h')
    writer = site.writer('events')
    chunks = []
    for hour in range(4):
        insert(site, writer, [(hour, 'v', 0.0)])
        chunks.append(writer.active)
        clock.advance(hours=1)
    insert(site, writer, [(9, 'v', 0.0)])  # rotates the last one to closing
    site.seal_due('events')
    # Now 04:10. Newest rows: 00:10, 01:10, 02:10, 03:10. Two hours ago: 02:10.
    assert site.warm_due('events') == chunks[:2]
    assert site.warm_due('events') == []  # fresh now
    clock.advance(hours=1)
    assert site.warm_due('events') == [chunks[2]]
    site.set_columnar_after('events', None)
    clock.advance(hours=5)
    assert site.warm_due('events') == []


def test_rotate_due_moves_an_idle_schedule_table_on(site: Site, events, clock: Clock) -> None:
    events(rotation='@hourly')
    assert site.rotate_due('events') is False
    clock.advance(hours=1)
    assert site.rotate_due('events') is True
    assert site.rotate_due('events') is False
    states = sorted(row['state'] for row in tracking(site))
    assert states == ['active', 'closing']


def test_per_thread_index_connections(site: Site, sealed) -> None:
    seen = set()

    def look() -> None:
        seen.add(id(site.index))
        site.plan('events')

    threads = [threading.Thread(target=look) for _ in range(3)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert len(seen) == 3 and id(site.index) not in seen


def test_make_hyper_leaves_no_file_when_it_fails(site: Site, monkeypatch) -> None:
    import hypersqlite.site as module

    site.index.execute('CREATE TABLE events (id BLOB PRIMARY KEY, x INTEGER) STRICT')

    def broken(*args, **kwargs):
        raise RuntimeError('index write failed')

    monkeypatch.setattr(module, 'tracking_ddl', broken)
    with pytest.raises(RuntimeError):
        site.make_hyper('events', rotation='@hourly')
    assert not [p for p in (site.path / 'events').iterdir()]
    assert site.index.execute('SELECT count(*) FROM "_hyper"').fetchone()[0] == 0
    assert site.index.execute("SELECT 1 FROM sqlite_schema WHERE name = 'events'").fetchone()
    assert os.path.isdir(site.path / 'events')
