# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""Tests for archiving to Parquet, reading archived chunks, gc, and check."""

import sqlite3
import uuid
from contextlib import closing
from datetime import UTC, datetime, timedelta

import duckdb
import pytest
from conftest import Clock, insert, tracking

from hypersqlite.chunk import chunk_path
from hypersqlite.errors import ArchivedChunkError, HyperError
from hypersqlite.predicate import Col, Pred
from hypersqlite.site import ChunkRef, Site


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


def ref_of(site: Site, chunk_id: uuid.UUID) -> ChunkRef:
    return next(ref for ref in site.plan('events').chunks if ref.id == chunk_id)


def matching(ref: ChunkRef, pred: Pred, column: str = 'id') -> list:
    """The rows of one chunk a predicate matches, read with the predicate pushed down."""
    sql, params = ref.site.plan('events', pred, prune=False).where()
    with closing(ref.read(pred)) as conn:
        found = conn.execute(f'SELECT {column} FROM events WHERE {sql}', params).fetchall()
    return sorted(row[0] for row in found)


def test_archive_and_read(site: Site, two_chunks, clock: Clock) -> None:
    chunk_id, keys = two_chunks
    target = site.archive('events', chunk_id)
    assert target == chunk_path(site.path, 'events', chunk_id, 'parquet') and target.exists()
    row = next(row for row in tracking(site) if row['id'] == chunk_id.bytes)
    assert (row['state'], row['format']) == ('archived', 'parquet')
    assert row['archived'] is not None
    deferred = site.index.execute('SELECT path FROM "_deferred"').fetchall()
    assert deferred == [(f'events/{chunk_id}.db',)]
    assert not [path for path in (site.path / 'events').iterdir() if path.suffix in ('.tmp',)]
    ref = ref_of(site, chunk_id)
    assert ref.format == 'parquet'
    with closing(ref.read()) as conn:
        ids = [r[0] for r in conn.execute('SELECT id FROM events').fetchall()]
        assert ids == sorted(keys)  # sorted by key, and keys are 16-byte blobs again
        sql, params = site.plan('events', Col('x') >= 3).where()
        found = conn.execute(f'SELECT x FROM events WHERE {sql} ORDER BY x', params).fetchall()
        assert found == [(3,), (4,), (5,)]
        assert conn.execute('SELECT count(*) FROM idx."_hyper"').fetchone() == (1,)
        assert conn.execute('SELECT ts(id) FROM events LIMIT 1').fetchone()[0].endswith('Z')
        assert conn.execute("SELECT strict FROM pragma_table_list WHERE name = 'events'").fetchone()
        with pytest.raises(sqlite3.OperationalError):
            conn.execute('DELETE FROM events')
    # gc waits for grace, then removes the old .db
    assert site.gc() == []
    assert chunk_path(site.path, 'events', chunk_id).exists()
    clock.advance(minutes=10)
    assert site.gc('events') == [chunk_path(site.path, 'events', chunk_id)]
    assert not chunk_path(site.path, 'events', chunk_id).exists()
    assert site.index.execute('SELECT count(*) FROM "_deferred"').fetchone() == (0,)
    assert site.check('events').ok


def test_parquet_file_layout(site: Site, two_chunks) -> None:
    chunk_id, keys = two_chunks
    target = site.archive('events', chunk_id)
    conn = duckdb.connect()
    try:
        path = str(target)
        described = conn.execute('DESCRIBE SELECT * FROM read_parquet(?)', [path]).fetchall()
        types = {row[0]: row[1] for row in described}
        assert types == {'id': 'UUID', 'x': 'BIGINT', 'y': 'VARCHAR', 'z': 'DOUBLE'}
        codecs = conn.execute(
            'SELECT DISTINCT compression FROM parquet_metadata(?)', [path]
        ).fetchall()
        assert codecs == [('ZSTD',)]
        ids = [row[0] for row in conn.execute('SELECT id FROM read_parquet(?)', [path]).fetchall()]
        assert ids == sorted(uuid.UUID(bytes=key) for key in keys)
        meta = dict(
            conn.execute(
                'SELECT key::VARCHAR, value::VARCHAR FROM parquet_kv_metadata(?)', [path]
            ).fetchall()
        )
        assert meta == {'table': 'events', 'chunk': str(chunk_id), 'schema_version': '1'}
    finally:
        conn.close()


def test_read_archived_matches_live(site: Site, two_chunks) -> None:
    chunk_id, keys = two_chunks
    now = datetime.now(UTC)  # row keys come from real time, not the test clock
    x, y, z, key = Col('x'), Col('y'), Col('z'), Col('id')
    predicates = [
        key == keys[2],
        key.isin([keys[0], keys[4], uuid.uuid7().bytes]),
        key.time_between(now - timedelta(days=1), now + timedelta(days=1)),
        key >= sorted(keys)[2],
        ~(key < sorted(keys)[1]) & (x <= 4),
        x.between(2, 4) | y.is_null(),
        x == '3',  # TEXT against INTEGER: SQLite affinity, not pushed to DuckDB
        y < 5,  # INTEGER against TEXT: compares as text in SQLite
        (z > 1) & ~y.isin(['v4', 'v5']),
        z == 1,  # an INTEGER value on a REAL column
        y.not_null() & (x != 3),
    ]
    live = ref_of(site, chunk_id)
    before = {str(pred): matching(live, pred) for pred in predicates}
    site.archive('events', chunk_id)
    archived = ref_of(site, chunk_id)
    for pred in predicates:
        assert matching(archived, pred) == before[str(pred)], str(pred)
    assert before[str(key == keys[2])] == [keys[2]]


def test_pushdown_loads_only_what_may_match(site: Site, two_chunks) -> None:
    chunk_id, keys = two_chunks
    site.archive('events', chunk_id)
    ref = ref_of(site, chunk_id)

    def loaded(pred: Pred | None) -> int:
        with closing(ref.read(pred)) as conn:
            return conn.execute('SELECT count(*) FROM events').fetchone()[0]

    assert loaded(None) == 5
    assert loaded(Col('id') == keys[0]) == 1
    assert loaded(Col('x') >= 4) == 2
    assert loaded(Col('x') == '4') == 5  # not pushed down: the SQLite predicate decides
    assert loaded((Col('x') == '4') & (Col('y') == 'v1')) == 1  # the pushed half still filters
    assert loaded(Col('x').isin([])) == 0


def test_read_older_parquet_schema(site: Site, two_chunks) -> None:
    chunk_id, _ = two_chunks
    target = site.archive('events', chunk_id)
    older = target.with_name('older.pq')
    conn = duckdb.connect()
    try:  # the same chunk as an older schema without z would have written it
        conn.execute(
            f"COPY (SELECT id, x, y FROM read_parquet('{target}')) TO '{older}' (FORMAT parquet)"
        )
    finally:
        conn.close()
    older.replace(target)
    with closing(ref_of(site, chunk_id).read(Col('z').is_null())) as conn:
        rows = conn.execute('SELECT x, z FROM events ORDER BY x').fetchall()
    assert rows == [(1, None), (2, None), (3, None), (4, None), (5, None)]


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


def test_archive_refuses_unsealed_or_dirty(site: Site, two_chunks) -> None:
    chunk_id, _ = two_chunks
    active = next(ref for ref in site.plan('events').chunks if ref.state == 'active')
    with pytest.raises(HyperError, match='sealed'):
        site.archive('events', active.id)
    site.index.execute('UPDATE events SET dirty = 1 WHERE id = ?', (chunk_id.bytes,))
    with pytest.raises(HyperError, match='dirty'):
        site.archive('events', chunk_id)


def test_archive_refuses_any_column(site: Site, clock: Clock) -> None:
    site.index.execute('CREATE TABLE loose (id BLOB PRIMARY KEY, a ANY) STRICT')
    site.make_hyper('loose', rotation='@hourly', grace='0s')
    writer = site.writer('loose')
    with writer.insert() as conn:
        conn.execute('INSERT INTO loose VALUES (?, 7)', (uuid.uuid7().bytes,))
    chunk_id = writer.active
    clock.advance(hours=1)
    with writer.insert():
        pass
    assert site.seal_due('loose') == [chunk_id]
    with pytest.raises(HyperError, match='concrete type'):
        site.archive('loose', chunk_id)
    row = site.index.execute('SELECT state, format FROM loose WHERE id = ?', (chunk_id.bytes,))
    assert row.fetchone() == ('sealed', 'sqlite')
    assert not list((site.path / 'loose').glob('*.pq*'))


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


def test_stale_plan_never_recreates_a_collected_chunk(site: Site, two_chunks, clock) -> None:
    chunk_id, _ = two_chunks
    stale = ref_of(site, chunk_id)
    site.archive('events', chunk_id)
    clock.advance(minutes=10)
    site.gc()
    with pytest.raises(HyperError, match='plan again'):
        stale.read()
    assert not chunk_path(site.path, 'events', chunk_id).exists()


def test_second_archiver_never_removes_the_first_ones_file(
    site: Site, two_chunks, clock: Clock, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Two archivers race on one chunk: the loser raises, and the winner's file survives."""
    chunk_id, keys = two_chunks
    other = Site.open(site.path, clock=clock)
    try:
        real = other._chunk_row
        calls = iter([('sealed', 'sqlite', 0)])  # the loser's check before the lock is stale

        def stale_then_real(table: str, chunk: uuid.UUID) -> tuple[str, str, int]:
            return next(calls, None) or real(table, chunk)

        monkeypatch.setattr(other, '_chunk_row', stale_then_real)
        target = site.archive('events', chunk_id)  # the winner flips first
        with pytest.raises(HyperError, match='changed before archive'):
            other.archive('events', chunk_id)
        assert target.exists()
        with closing(ref_of(site, chunk_id).read()) as conn:
            ids = sorted(r[0] for r in conn.execute('SELECT id FROM events').fetchall())
        assert ids == sorted(keys)
        assert not [p for p in (site.path / 'events').iterdir() if p.suffix == '.tmp']
    finally:
        other.close()
