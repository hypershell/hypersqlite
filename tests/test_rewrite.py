# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""Tests for rewrite (thaw, edit, freeze) and for keeping DuckDB away from SQLite files."""

import hashlib
import uuid
from contextlib import closing
from typing import Any

import duckdb
import pytest
from conftest import Clock, insert, tracking

from hypersqlite.chunk import chunk_path
from hypersqlite.errors import ChunkBusyError
from hypersqlite.predicate import Col
from hypersqlite.site import Site


@pytest.fixture
def archived(site: Site, events, clock: Clock) -> tuple[uuid.UUID, list[bytes]]:
    """An archived chunk with x 1..5 (keys returned), and an active one with x 100."""
    events(rotation='@hourly', grace='10m')
    writer = site.writer('events')
    keys = insert(site, writer, [(i, f'v{i}', i / 2) for i in (5, 3, 1, 4, 2)])
    chunk_id = writer.active
    clock.advance(hours=1)
    insert(site, writer, [(100, 'w', 0.0)])
    clock.advance(minutes=10)
    assert site.seal_due('events') == [chunk_id]
    site.archive('events', chunk_id)
    return chunk_id, keys


def row_of(site: Site, chunk_id: uuid.UUID) -> dict[str, Any]:
    return next(row for row in tracking(site) if row['id'] == chunk_id.bytes)


def contents(site: Site, chunk_id: uuid.UUID) -> list[tuple]:
    ref = next(ref for ref in site.plan('events').chunks if ref.id == chunk_id)
    with closing(ref.read()) as conn:
        return conn.execute('SELECT id, x, y, z FROM events ORDER BY id').fetchall()


def digest(site: Site, chunk_id: uuid.UUID) -> str:
    path = chunk_path(site.path, 'events', chunk_id, 'parquet')
    return hashlib.sha256(path.read_bytes()).hexdigest()


def leftovers(site: Site) -> list[str]:
    return sorted(
        path.name
        for path in (site.path / 'events').iterdir()
        if path.suffix not in ('.db', '.pq') and not path.name.endswith(('-wal', '-shm'))
    )


def test_rewrite_edits_and_refreshes_bounds(site: Site, archived) -> None:
    chunk_id, keys = archived
    fresh = uuid.uuid7().bytes
    with site.rewrite('events', chunk_id) as conn:
        assert row_of(site, chunk_id)['dirty'] == 1
        assert conn.execute('SELECT count(*) FROM events').fetchone() == (5,)
        assert conn.execute('SELECT ts(id) FROM events LIMIT 1').fetchone()[0].endswith('Z')
        conn.execute('UPDATE events SET x = 50, y = NULL WHERE id = ?', (keys[0],))  # x 5
        conn.execute('DELETE FROM events WHERE id = ?', (keys[2],))  # x 1
        conn.execute("INSERT INTO events VALUES (?, -7, 'a', 0.0)", (fresh,))
    row = row_of(site, chunk_id)
    assert (row['state'], row['format'], row['dirty'], row['rows']) == (
        'archived',
        'parquet',
        0,
        5,
    )
    assert (row['x_min'], row['x_max'], row['x_nulls']) == (-7, 50, 0)  # exact, not widened
    assert (row['y_min'], row['y_max'], row['y_nulls']) == ('a', 'v4', 1)
    assert (row['id_min'], row['id_max']) == (min(keys + [fresh]), max(keys + [fresh]))
    rows = contents(site, chunk_id)
    assert [r[0] for r in rows] == sorted(set(keys + [fresh]) - {keys[2]})
    assert dict((r[0], r[1]) for r in rows)[keys[0]] == 50
    assert leftovers(site) == []
    assert site.check('events').ok
    assert chunk_id in [ref.id for ref in site.plan('events', Col('x') == 50).chunks]
    assert chunk_id not in [ref.id for ref in site.plan('events', Col('x') == 60).chunks]


def test_rewrite_refuses_a_claimed_chunk(site: Site, archived) -> None:
    chunk_id, _ = archived
    with site.rewrite('events', chunk_id):
        with pytest.raises(ChunkBusyError):
            with site.rewrite('events', chunk_id):
                pass
        # While claimed, plans keep the chunk whatever its bounds say.
        assert chunk_id in [ref.id for ref in site.plan('events', Col('x') > 1000).chunks]
    site.index.execute('UPDATE events SET dirty = 1 WHERE id = ?', (chunk_id.bytes,))
    with pytest.raises(ChunkBusyError):
        with site.rewrite('events', chunk_id):
            pass
    assert row_of(site, chunk_id)['dirty'] == 1  # a refused claim changes nothing


def test_rewrite_refuses_live_chunks(site: Site, archived) -> None:
    active = next(ref for ref in site.plan('events').chunks if ref.state == 'active')
    with pytest.raises(ChunkBusyError):
        with site.rewrite('events', active.id):
            pass
    assert row_of(site, active.id)['dirty'] == 0


def test_rewrite_error_keeps_old_file(site: Site, archived) -> None:
    chunk_id, keys = archived
    before, rows, bounds = digest(site, chunk_id), contents(site, chunk_id), row_of(site, chunk_id)
    with pytest.raises(RuntimeError):
        with site.rewrite('events', chunk_id) as conn:
            conn.execute('DELETE FROM events')
            raise RuntimeError('boom')
    assert digest(site, chunk_id) == before
    assert contents(site, chunk_id) == rows
    assert row_of(site, chunk_id) == bounds  # dirty back to 0, nothing else changed
    assert leftovers(site) == []
    with site.rewrite('events', chunk_id) as conn:  # and it can be claimed again
        conn.execute('DELETE FROM events WHERE id = ?', (keys[0],))
    assert row_of(site, chunk_id)['rows'] == 4


def test_check_repairs_an_abandoned_rewrite(site: Site, archived) -> None:
    chunk_id, _ = archived
    site.index.execute(
        'UPDATE events SET dirty = 1, x_max = 0, rows = NULL WHERE id = ?', (chunk_id.bytes,)
    )
    report = site.check('events')
    assert report.dirty == [chunk_id] and not report.ok
    assert site.check('events', repair=True).repaired == [chunk_id]
    row = row_of(site, chunk_id)
    assert (row['dirty'], row['x_max'], row['rows']) == (0, 5, 5)
    assert site.check('events').ok


class Recording:
    """A DuckDB cursor that writes down every statement it runs."""

    def __init__(self, cursor: duckdb.DuckDBPyConnection, log: list[str]) -> None:
        self.cursor = cursor
        self.log = log

    def execute(self, sql: str, params: Any = None) -> Recording:
        self.log.append(sql + ' ' + repr(params))
        self.cursor.execute(sql, params)
        return self

    def __getattr__(self, name: str) -> Any:
        return getattr(self.cursor, name)


def test_duckdb_never_opens_a_sqlite_file(
    site: Site, events, clock: Clock, monkeypatch: pytest.MonkeyPatch
) -> None:
    connects: list[Any] = []
    real_connect = duckdb.connect

    def counting_connect(*args: Any, **kwargs: Any) -> duckdb.DuckDBPyConnection:
        connects.append((args, kwargs))
        return real_connect(*args, **kwargs)

    monkeypatch.setattr(duckdb, 'connect', counting_connect)
    log: list[str] = []
    helper = site._duckdb
    monkeypatch.setattr(site, '_duckdb', lambda: Recording(helper(), log))
    # Every DuckDB path: archive, read with and without a predicate, rewrite, drop_before
    # (which rewrites), rebuild_index and check (bounds from Parquet).
    events(rotation='@hourly', grace='0s')
    writer = site.writer('events')
    keys = []
    for _ in range(3):
        keys += insert(site, writer, [(1, 'a', 0.0), (2, None, 1.0)])
        clock.advance(hours=1)
        with writer.insert():
            pass
    sealed = site.seal_due('events')
    for chunk_id in sealed:
        site.archive('events', chunk_id)
    for ref in site.plan('events').chunks:
        with closing(ref.read(Col('id') == keys[0])), closing(ref.read()):
            pass
    with site.rewrite('events', sealed[0]) as conn:
        conn.execute('UPDATE events SET x = 9')
    site.drop_before('events', clock())
    site.index.execute('DELETE FROM events')
    site.rebuild_index('events')
    site.index.execute('UPDATE events SET dirty = 1 WHERE state = ?', ('archived',))
    site.check('events', repair=True)
    assert len(connects) == 1  # the helper's one connection; cursors come from it
    assert log
    text = '\n'.join(log)
    assert '.db' not in text
    assert 'sqlite' not in text.lower() and 'attach' not in text.lower()
    paths = [part for part in text.replace("'", ' ').split() if str(site.path) in part]
    assert paths and all(
        path.endswith('.pq') or (path.endswith('.tmp') and '.pq.' in path) for path in paths
    )
