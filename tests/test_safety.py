# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""The engine's safety rules: what a write context, the id guard, repair and rebuild keep true
when the caller, the clock or the process does something unexpected."""

from __future__ import annotations

import gc
import sqlite3
import threading
import uuid
from contextlib import closing
from datetime import timedelta

import pytest
from conftest import Clock, insert, tracking
from test_claims import dead_pid, leave_claim

from hypersqlite.catalog import immediate
from hypersqlite.chunk import replica_path
from hypersqlite.errors import HyperError, IdRangeError
from hypersqlite.ids import new_id, parse_time
from hypersqlite.predicate import Col
from hypersqlite.site import Site


def row(site: Site, chunk_id: uuid.UUID) -> dict:
    return next(r for r in tracking(site) if r['id'] == chunk_id.bytes)


@pytest.fixture
def sealed(site: Site, events, clock: Clock) -> tuple[uuid.UUID, list[bytes]]:
    """One sealed chunk with a fresh replica, and its keys."""
    events(rotation='@hourly', grace='0s')
    writer = site.writer('events')
    keys = insert(site, writer, [(1, 'a', 0.0), (2, 'b', 0.0)])
    chunk = writer.active
    clock.advance(hours=1)
    insert(site, writer, [(3, 'c', 0.0)])
    site.seal_due('events')
    site.refresh('events', chunk)
    assert site.plan('events').chunks[0].fresh
    return chunk, keys


# ---------------------------------------------------------------- the dirty cycle


def test_a_commit_inside_a_write_context_still_stales_the_replica(site: Site, sealed) -> None:
    chunk, keys = sealed
    with site.update('events', keys[0]) as conn:
        conn.execute('UPDATE events SET x = 99 WHERE id = ?', (keys[0],))
        conn.commit()  # the caller ends the transaction itself
    [ref] = [r for r in site.plan('events').chunks if r.id == chunk]
    assert not ref.fresh and ref.version == 1 and row(site, chunk)['x_max'] == 99


def test_a_failed_release_is_retried_from_the_file(site: Site, sealed, monkeypatch) -> None:
    chunk, keys = sealed
    real = Site._release
    calls = []

    def flaky(self, *args, **kwargs):
        calls.append(args)
        if len(calls) == 1:
            raise sqlite3.OperationalError('database is locked')
        return real(self, *args, **kwargs)

    monkeypatch.setattr(Site, '_release', flaky)
    with site.update('events', keys[0]) as conn:  # the write commits; the release fails once
        conn.execute('UPDATE events SET x = 50 WHERE id = ?', (keys[0],))
    after = row(site, chunk)
    assert (after['dirty'], after['x_max'], after['version']) == (0, 50, 1)
    assert site.claims('events') == [] and len(calls) == 2


def test_a_release_that_cannot_land_leaves_the_claim(site: Site, sealed, monkeypatch) -> None:
    chunk, keys = sealed

    def broken(self, *args, **kwargs):
        raise sqlite3.OperationalError('database is locked')

    monkeypatch.setattr(Site, '_release', broken)
    with pytest.raises(sqlite3.OperationalError):
        with site.update('events', keys[0]) as conn:
            conn.execute('UPDATE events SET x = 50 WHERE id = ?', (keys[0],))
    assert row(site, chunk)['dirty'] == 1 and len(site.claims('events')) == 1
    assert chunk in [ref.id for ref in site.plan('events', Col('x') == 50).chunks]


def test_repair_gives_bounds_and_version_with_the_claim(site: Site, sealed) -> None:
    chunk, keys = sealed
    pid = dead_pid()
    with immediate(site.index):
        leave_claim(site, chunk, pid)
    with closing(site._open_chunk(site.info('events'), chunk)) as conn:  # the dead writer
        conn.execute('UPDATE events SET x = 70 WHERE id = ?', (keys[0],))
        if conn.in_transaction:
            conn.commit()
    report = site.check('events', repair=True)
    after = row(site, chunk)
    assert (after['dirty'], after['x_max'], after['version']) == (0, 70, 1)
    assert chunk in report.repaired and site.check('events').ok


# ---------------------------------------------------------------- the id guard


@pytest.mark.parametrize(
    'statement',
    [
        'INSERT INTO events (id, x) VALUES (?, 1)',
        'INSERT INTO events (id, x) VALUES (?, 1) ON CONFLICT (id) DO NOTHING',
    ],
)
def test_an_update_context_refuses_new_rows(site: Site, sealed, statement: str) -> None:
    _, keys = sealed
    with pytest.raises(HyperError, match='in place'):
        with site.update('events', keys[0]) as conn:
            conn.execute(statement, (new_id(site.clock()).bytes,))


def test_an_update_context_refuses_a_new_key(site: Site, sealed) -> None:
    _, keys = sealed
    with pytest.raises(HyperError, match='in place'):
        with site.update('events', keys[0]) as conn:
            conn.execute(
                'UPDATE events SET id = ? WHERE id = ?', (new_id(site.clock()).bytes, keys[0])
            )


@pytest.mark.parametrize(
    'bad',
    [
        lambda now: new_id(now - timedelta(days=1)).bytes,  # far behind
        lambda now: new_id(now + timedelta(days=1)).bytes,  # far ahead
        lambda now: uuid.uuid4().bytes,  # not a UUIDv7
        lambda now: new_id(now).bytes[:15],  # wrong length
    ],
)
def test_the_guard_checks_the_shape_and_age_of_a_key(site: Site, events, clock, bad) -> None:
    events()
    with pytest.raises(IdRangeError):
        with site.writer('events').insert() as conn:
            conn.execute('INSERT INTO events (id, x) VALUES (?, 1)', (bad(clock()),))
    assert site.claims('events') == []


def test_the_guard_checks_a_key_changed_in_an_insert(site: Site, events, clock) -> None:
    events()
    writer = site.writer('events')
    [key] = insert(site, writer, [(1, 'a', 0.0)])
    late = new_id(clock() - timedelta(days=1)).bytes
    with pytest.raises(IdRangeError):
        with writer.insert() as conn:
            conn.execute('UPDATE events SET id = ? WHERE id = ?', (late, key))
    with pytest.raises(IdRangeError):
        with writer.insert() as conn:
            conn.execute(
                'INSERT INTO events (id, x) VALUES (?, 2) ON CONFLICT (id) DO UPDATE SET id = ?',
                (key, late),
            )


def test_a_long_batch_keeps_its_minted_ids(site: Site, events, clock: Clock) -> None:
    events(id_tolerance='1s')
    with site.writer('events').insert() as conn:
        for x in range(5):
            clock.advance(seconds=2)  # each id is newer than the window at the batch's start
            conn.execute('INSERT INTO events (id, x) VALUES (new_id(), ?)', (x,))
    counted = 0
    for ref in site.plan('events').chunks:
        with closing(ref.read()) as conn:
            counted += conn.execute('SELECT count(*) FROM events').fetchone()[0]
    assert counted == 5


# ---------------------------------------------------------------- connections


def test_a_finished_thread_gives_back_its_connections(site: Site, sealed) -> None:
    _, keys = sealed

    def work() -> None:
        with site.update('events', keys[0]) as conn:
            conn.execute('UPDATE events SET x = 3 WHERE id = ?', (keys[0],))

    for _ in range(4):
        thread = threading.Thread(target=work)
        thread.start()
        thread.join()
    gc.collect()
    assert len(site._indexes) == 1 and len(site._chunks._caches) <= 1


# ---------------------------------------------------------------- maintenance


def test_one_failing_table_does_not_stop_a_pass(site: Site, events, monkeypatch) -> None:
    events(rotation='@hourly')
    site.index.execute('CREATE TABLE other (id BLOB PRIMARY KEY, v INTEGER) STRICT')
    site.make_hyper('other', rotation='@hourly')
    real = Site.seal_due

    def seal_due(self, table):
        if table == 'events':
            raise sqlite3.OperationalError('database is locked')
        return real(self, table)

    monkeypatch.setattr(Site, 'seal_due', seal_due)
    report = site.maintain()
    assert report is not None and 'locked' in report['events']['errors'][0]
    assert 'errors' not in report['other'] and 'gc' in report


def test_a_pass_renews_its_lease(site: Site, events, clock: Clock) -> None:
    events()
    with site.lease('maintain', ttl='1m', keep=True):
        pass
    clock.advance(seconds=50)
    assert site.renew('maintain', ttl='1m')
    (expires,) = site.index.execute('SELECT expires FROM "_lease"').fetchone()
    assert expires > (clock() + timedelta(seconds=59)).isoformat()[:19]


# ---------------------------------------------------------------- rebuild


def test_rebuild_skips_a_file_from_an_earlier_registration(site: Site, events, clock) -> None:
    events(rotation='@hourly')
    insert(site, site.writer('events'), [(1, 'a', 0.0)])
    [old] = (site.path / 'events').glob('*.db')
    stray = old.read_bytes()
    site.close()
    reopened = Site.open(site.path, clock=clock)
    try:
        reopened.index.execute('DROP TABLE events')
        reopened.index.execute('DELETE FROM "_hyper"')
        reopened.index.execute(
            'CREATE TABLE events (id BLOB PRIMARY KEY, x INTEGER, y TEXT, z REAL) STRICT'
        )
        old.unlink()
        clock.advance(seconds=1)
        reopened.make_hyper('events', rotation='@hourly', stats=['x', 'y'])
        (site.path / 'events' / f'{uuid.uuid7()}.db').write_bytes(stray)  # left by the crash
        reopened.index.execute('DELETE FROM events WHERE state != ?', ('active',))
        assert reopened.rebuild_index('events') == []
    finally:
        reopened.close()


def test_a_rebuilt_chunk_refreshes_past_its_old_replica(site: Site, sealed, clock) -> None:
    chunk, _ = sealed
    site.index.execute('DELETE FROM events WHERE id = ?', (chunk.bytes,))
    site.rebuild_index('events')
    site.seal_due('events')
    clock.advance(minutes=5)
    path = site.refresh('events', chunk)
    assert path == replica_path(site.path, 'events', chunk, 1)
    site.gc()
    assert path.exists() and not replica_path(site.path, 'events', chunk, 0).exists()


# ---------------------------------------------------------------- odds and ends


def test_a_column_named_like_collate_is_not_a_collation(site: Site, clock) -> None:
    site.index.execute('CREATE TABLE loans (id BLOB PRIMARY KEY, collateral TEXT) STRICT')
    info = site.make_hyper('loans', rotation='1G', stats=['collateral'])
    assert 'collateral' in info.stats


def test_explain_describes_the_plan_it_belongs_to(site: Site, sealed) -> None:
    plan = site.plan('events', Col('x') == 3)
    insert(site, site.writer('events'), [(3, 'z', 0.0)])  # the catalog moves on
    text = plan.explain()
    assert f'{plan.considered} considered, {len(plan.chunks)} kept' in text
    assert sum(str(ref.id) in text for ref in plan.chunks) == len(plan.chunks)


def test_an_ordinary_table_keeps_its_types_in_duckdb(site: Site, events) -> None:
    events()
    site.index.execute(
        'CREATE TABLE hosts (name VARCHAR(20), seen DATETIME, cores NUMERIC, up BOOLEAN, '
        'load DOUBLE PRECISION, blob)'
    )
    site.index.execute("INSERT INTO hosts VALUES ('a', '2026-01-01 00:00:00', 8, 1, 0.5, x'00')")
    with site.duckdb(site.plan('events'), tables=['hosts']) as session:
        kinds = dict(
            session.execute(
                'SELECT column_name, data_type FROM information_schema.columns '
                'WHERE table_name = ?',
                ['hosts'],
            ).fetchall()
        )
        assert kinds == {
            'name': 'VARCHAR',
            'seen': 'VARCHAR',
            'cores': 'BIGINT',
            'up': 'BIGINT',
            'load': 'DOUBLE',
            'blob': 'BLOB',
        }
        assert session.execute('SELECT cores + 1 FROM hosts').fetchone() == (9,)


# ---------------------------------------------------------------- the maintenance lease


@pytest.fixture
def warmable(site: Site, events, clock: Clock) -> list[uuid.UUID]:
    """Three sealed chunks whose replicas columnar_after makes due."""
    events(rotation='@hourly', grace='0s', columnar_after='1m')
    writer = site.writer('events')
    chunks = []
    for _ in range(3):
        insert(site, writer, [(1, 'a', 0.0)])
        chunks.append(writer.active)
        clock.advance(hours=1)
    insert(site, writer, [(2, 'b', 0.0)])
    site.seal_due('events')
    return chunks


def expiry(site: Site) -> str:
    return site.index.execute(
        'SELECT expires FROM "_lease" WHERE name = ?', ('maintain',)
    ).fetchone()[0]


def test_a_long_step_keeps_its_lease(site: Site, warmable, clock: Clock, monkeypatch) -> None:
    real = Site.refresh
    seen = []

    def slow_refresh(self, table, chunk_id):
        clock.advance(minutes=2)  # each chunk's replica takes two minutes
        seen.append(parse_time(expiry(site)) > clock())  # the lease has not lapsed
        return real(self, table, chunk_id)

    monkeypatch.setattr(Site, 'refresh', slow_refresh)
    report = site.maintain(['events'])
    assert report is not None and len(report['events']['warmed']) == 3
    assert seen == [True, True, True] and 'lease_lost' not in report


def test_a_pass_stops_when_its_lease_is_taken(site: Site, warmable, clock, monkeypatch) -> None:
    real = Site.refresh

    def taken_over(self, table, chunk_id):
        clock.advance(minutes=6)  # past the expiry; another process takes the lease
        site.index.execute('UPDATE "_lease" SET owner = ? WHERE name = ?', ('other', 'maintain'))
        return real(self, table, chunk_id)

    monkeypatch.setattr(Site, 'refresh', taken_over)
    report = site.maintain(['events'])
    assert report is not None and report.get('lease_lost') is True
    owner = site.index.execute('SELECT owner FROM "_lease" WHERE name = ?', ('maintain',))
    assert owner.fetchone() == ('other',)  # the new holder's lease is left alone


def test_a_process_that_would_skip_takes_no_write_lock(site: Site, events, tmp_path) -> None:
    events()
    with site.lease('maintain', keep=True) as held:
        assert held
    other = Site.open(site.path, busy_timeout=0.2, clock=site.clock)
    blocker = sqlite3.connect(site.path / 'index.db', isolation_level=None)
    try:
        blocker.execute('BEGIN IMMEDIATE')  # someone holds index.db's write lock
        with other.lease('maintain') as held:  # held elsewhere: no lock needed to say so
            assert held is False
        blocker.execute('ROLLBACK')
    finally:
        blocker.close()
        other.close()
