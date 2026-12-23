# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""Tests for marking a table as hyper, and for chunk files."""

import json
import sqlite3
import threading
import uuid

import pytest
from conftest import Clock, connect, create_events, tracking

from hypersqlite.chunk import chunk_path, live_size, open_chunk
from hypersqlite.site import Site


def chunk_conn(site: Site, chunk_id: uuid.UUID) -> sqlite3.Connection:
    return connect(chunk_path(site.path, 'events', chunk_id))


def test_moves_rows_and_indexes(site: Site) -> None:
    create_events(site, [(1, 'a', 0.5), (2, None, 1.5), (3, 'c', None)])
    info = site.make_hyper('events', rotation='1G', stats=['x'])
    assert info.stats == ('id', 'x')
    rows = tracking(site)
    assert len(rows) == 1
    assert rows[0]['state'] == 'active'
    assert (rows[0]['version'], rows[0]['replica']) == (0, None)
    assert rows[0]['dirty'] == 0
    assert {'id_min', 'id_max', 'id_nulls', 'x_min', 'x_max', 'x_nulls'} <= rows[0].keys()
    assert 'y_min' not in rows[0]
    chunk_id = uuid.UUID(bytes=rows[0]['id'])
    assert chunk_id.version == 7
    # The table in index.db is now the tracking table, with its one-active index.
    indexes = {
        row[0]
        for row in site.index.execute(
            "SELECT name FROM sqlite_schema WHERE type = 'index' AND tbl_name = 'events'"
        )
    }
    assert 'events_one_active' in indexes and 'events_x' not in indexes
    folder = site.path / 'events'
    assert sorted(path.name for path in folder.iterdir()) == [f'{chunk_id}.db']
    conn = chunk_conn(site, chunk_id)
    assert conn.execute('SELECT x, y, z FROM events ORDER BY x').fetchall() == [
        (1, 'a', 0.5),
        (2, None, 1.5),
        (3, 'c', None),
    ]
    assert conn.execute(
        "SELECT name FROM sqlite_schema WHERE type = 'index' AND name = 'events_x'"
    ).fetchone() == ('events_x',)
    assert conn.execute('PRAGMA auto_vacuum').fetchone()[0] == 2
    assert conn.execute('PRAGMA journal_mode').fetchone()[0] == 'wal'
    meta = dict(conn.execute('SELECT key, value FROM _meta'))
    assert json.loads(meta.pop('registration'))['name'] == 'events'
    assert meta == {
        'table': 'events',
        'chunk': str(chunk_id),
        'schema_version': 1,
        'state': 'active',
        'format': 1,
    }
    stored = site.index.execute('SELECT key, rotation, stats, grace, ddl FROM "_hyper"').fetchone()
    assert stored[:4] == ('id', '1G', '["id", "x"]', 60.0)
    ddl = json.loads(stored[4])
    assert ddl[0].startswith('CREATE TABLE events') and 'CREATE INDEX events_x' in ddl[1]


def test_new_chunk_file_settings(site: Site, events, clock: Clock) -> None:
    events(rotation='@hourly')
    writer = site.writer('events')
    first = writer_chunk = None
    for _ in range(2):  # the moved first chunk, then one created in place by rotation
        with writer.insert() as conn:
            assert conn.execute('PRAGMA auto_vacuum').fetchone()[0] == 2
            assert conn.execute('PRAGMA journal_mode').fetchone()[0] == 'wal'
            assert live_size(conn) > 0
            writer_chunk = writer.active
        first = first or writer_chunk
        clock.advance(hours=1)
    assert writer_chunk != first


def test_racing_chunk_creation(site: Site, events) -> None:
    events()
    info = site.info('events')
    chunk_id = uuid.uuid7()
    path = chunk_path(site.path, 'events', chunk_id)
    barrier = threading.Barrier(8)
    errors: list[BaseException] = []

    def create() -> None:
        try:
            barrier.wait()
            open_chunk(path, info, chunk_id).close()
        except BaseException as error:
            errors.append(error)

    threads = [threading.Thread(target=create) for _ in range(8)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert errors == []
    conn = connect(path)
    assert conn.execute('PRAGMA auto_vacuum').fetchone()[0] == 2
    assert conn.execute("SELECT count(*) FROM _meta WHERE key = 'chunk'").fetchone() == (1,)


@pytest.mark.parametrize(
    'ddl, message',
    [
        ('CREATE TABLE t (id BLOB PRIMARY KEY, x INTEGER)', 'STRICT'),
        ('CREATE TABLE t (id INTEGER PRIMARY KEY, x INTEGER) STRICT', 'BLOB primary key'),
        ('CREATE TABLE t (id BLOB, x INTEGER, PRIMARY KEY (id, x)) STRICT', 'BLOB primary key'),
        ('CREATE TABLE t (id BLOB, x INTEGER) STRICT', 'BLOB primary key'),
        ('CREATE TABLE t (uid BLOB PRIMARY KEY, x INTEGER) STRICT', "not 'id'"),
    ],
)
def test_refusals(site: Site, ddl: str, message: str) -> None:
    site.index.execute(ddl)
    with pytest.raises(ValueError, match=message):
        site.make_hyper('t', rotation='1G')
    assert site.index.execute('SELECT count(*) FROM "_hyper"').fetchone()[0] == 0


def test_custom_key_and_unknown_stats(site: Site) -> None:
    site.index.execute('CREATE TABLE t (uid BLOB PRIMARY KEY, x INTEGER) STRICT')
    with pytest.raises(ValueError, match='no such columns'):
        site.make_hyper('t', rotation='1G', key='uid', stats=['nope'])
    info = site.make_hyper('t', rotation='@daily', key='uid', stats=['x'])
    assert info.key == 'uid' and info.stats == ('uid', 'x')
    assert info.rotation.schedule is not None


def test_refuses_twice_and_missing(site: Site, events) -> None:
    events()
    with pytest.raises(ValueError):
        site.make_hyper('events', rotation='1G')
    with pytest.raises(ValueError, match='no table'):
        site.make_hyper('absent', rotation='1G')


def test_bound_columns_take_the_column_affinity(site: Site, events) -> None:
    events()
    declared = {row[1]: row[2] for row in site.index.execute('PRAGMA table_info(events)')}
    assert declared['id_min'] == '' and declared['x_min'] == 'INTEGER'
    assert declared['y_max'] == 'TEXT' and declared['y_nulls'] == 'INTEGER'
