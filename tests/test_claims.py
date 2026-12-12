# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""Dirty claims record their owner; repair clears only claims whose owner has exited."""

import subprocess
import sys
import uuid

import pytest
from conftest import Clock, insert, tracking

from hypersqlite.site import HOST, Site


@pytest.fixture
def sealed(site: Site, events, clock: Clock) -> tuple[uuid.UUID, list[bytes]]:
    events(rotation='@hourly', grace='0s')
    writer = site.writer('events')
    keys = insert(site, writer, [(1, 'a', 0.0), (2, 'b', 0.0)])
    chunk = writer.active
    clock.advance(hours=1)
    insert(site, writer, [(3, 'c', 0.0)])
    site.seal_due('events')
    return chunk, keys


def dead_pid() -> int:
    """The pid of a process that has exited."""
    done = subprocess.run(
        [sys.executable, '-c', 'import os; print(os.getpid())'],
        check=True,
        capture_output=True,
        text=True,
    )
    return int(done.stdout)


def leave_claim(site: Site, chunk_id: uuid.UUID, pid: int, host: str = HOST) -> None:
    """What a writer that died inside a write context leaves behind."""
    site.index.execute('UPDATE events SET dirty = dirty + 1 WHERE id = ?', (chunk_id.bytes,))
    site.index.execute(
        'INSERT INTO "_claim" VALUES (?, ?, ?, ?, ?, ?)',
        (uuid.uuid4().hex, 'events', chunk_id.bytes, host, pid, '2026-01-01T00:00:00.000Z'),
    )


def dirty(site: Site, chunk_id: uuid.UUID) -> int:
    return next(r['dirty'] for r in tracking(site) if r['id'] == chunk_id.bytes)


def test_a_write_context_holds_a_claim(site: Site, sealed) -> None:
    chunk_id, keys = sealed
    with site.update('events', keys[0]) as conn:
        [claim] = site.claims('events')
        assert (claim.chunk, claim.host) == (chunk_id, HOST)
        conn.execute('UPDATE events SET x = 9 WHERE id = ?', (keys[0],))
    assert site.claims('events') == [] and dirty(site, chunk_id) == 0


def test_repair_clears_a_dead_owners_claim_and_recomputes(site: Site, sealed) -> None:
    chunk_id, keys = sealed
    leave_claim(site, chunk_id, dead_pid())
    # The dead writer's row change reached the chunk, but its bounds never reached the index.
    with site._chunk(site.info('events'), chunk_id) as conn:
        conn.execute('UPDATE events SET x = 99 WHERE id = ?', (keys[0],))
    report = site.check('events')
    assert len(report.stale_claims) == 1 and report.dirty == [chunk_id] and not report.ok
    report = site.check('events', repair=True)
    assert report.repaired == [chunk_id] and report.ok
    row = next(r for r in tracking(site) if r['id'] == chunk_id.bytes)
    assert (row['dirty'], row['x_max'], row['version']) == (0, 99, 1)
    assert site.claims('events') == []


def test_repair_leaves_a_live_owners_claim(site: Site, sealed) -> None:
    chunk_id, keys = sealed
    with site.update('events', keys[0]):
        report = site.check('events', repair=True)
        assert report.dirty == [chunk_id] and report.stale_claims == []
        assert report.repaired == [] and len(site.claims('events')) == 1
    assert dirty(site, chunk_id) == 0


def test_repair_leaves_another_hosts_claim(site: Site, sealed) -> None:
    chunk_id, _ = sealed
    leave_claim(site, chunk_id, dead_pid(), host='elsewhere')
    report = site.check('events', repair=True)
    assert report.dirty == [chunk_id] and report.repaired == []
    assert dirty(site, chunk_id) == 1
