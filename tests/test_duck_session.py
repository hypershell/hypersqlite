# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""The shared `.duckdb()` prototype (interfaces/duck_session.py): a view holds a plan's rows."""

import sys
from contextlib import closing
from pathlib import Path

import pytest
from conftest import Clock, insert

from hypersqlite.predicate import Col, Pred
from hypersqlite.site import Site

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'interfaces'))
from duck_session import DuckSession, NotExactError  # noqa: E402

ROWS = [(i, None if i % 4 == 0 else f'v{i % 3}', None if i % 5 == 0 else i / 3) for i in range(60)]


@pytest.fixture
def three_states(site: Site, events, clock: Clock) -> None:
    """Rows in an archived chunk, a sealed chunk and the active chunk, some values NULL."""
    events(rotation='@hourly', grace='10m', stats=('x', 'y', 'z'))
    writer = site.writer('events')
    for part in (ROWS[:20], ROWS[20:40], ROWS[40:]):
        insert(site, writer, part)
        clock.advance(hours=1)
    clock.advance(minutes=10)
    sealed = site.seal_due('events')
    assert len(sealed) == 2
    site.archive('events', sealed[0])


def plan_rows(site: Site, pred: Pred | None) -> list[tuple]:
    """What the plan path returns: each chunk read through sqlite3 with the SQLite predicate."""
    plan = site.plan('events', pred)
    sql, params = plan.where()
    found = []
    for ref in plan.chunks:
        with closing(ref.read(pred)) as conn:
            found += conn.execute(f'SELECT x, y, z FROM events WHERE {sql}', params).fetchall()
    return sorted(found, key=repr)


def session_rows(site: Site, pred: Pred | None, live: bool = True) -> list[tuple]:
    plan = site.plan('events', pred)
    with DuckSession(site, [('events', pred, plan.chunks)], live=live) as duck:
        found = duck.execute('SELECT x, y, z FROM events').fetchall()
    return sorted(found, key=repr)


@pytest.mark.parametrize(
    'pred',
    [
        None,
        Col('x') < 25,
        Col('x').between(10, 45) & ~Col('y').isin(['v1']),
        Col('y').is_null() | (Col('z') > 15.0),
        ~(Col('z') <= 5.5),
        Col('y') == 'v2',
    ],
    ids=['all', 'lt', 'between-not-in', 'null-or', 'not-le', 'eq-text'],
)
def test_view_is_exactly_the_plan_rows(site: Site, three_states, pred: Pred | None) -> None:
    assert session_rows(site, pred) == plan_rows(site, pred)


def test_live_false_leaves_out_chunks_without_a_replica(site: Site, three_states) -> None:
    archived = [ref for ref in site.plan('events').chunks if ref.format == 'parquet']
    assert len(archived) == 1
    with closing(archived[0].read()) as conn:
        expected = conn.execute('SELECT count(*) FROM events').fetchone()[0]
    assert len(session_rows(site, None, live=False)) == expected == 20


def test_session_cleans_up_its_snapshots(site: Site, three_states) -> None:
    plan = site.plan('events')
    with DuckSession(site, [('events', None, plan.chunks)]) as duck:
        snapshots = sorted(duck.tmp.iterdir())
        assert len(snapshots) == 2  # the sealed and the active chunk; the archived one is reused
        lines = duck.explain().splitlines()
    assert not duck.tmp.exists()
    assert '1 from a replica, 2 refreshed, 0 left out' in lines[0]


@pytest.mark.parametrize(
    'pred',
    [Col('y') == 5, Col('x') == 2.5, Col('x') == True],  # noqa: E712
    ids=['int-on-text', 'float-on-int', 'bool'],
)
def test_inexact_predicate_is_refused(site: Site, three_states, pred: Pred) -> None:
    plan = site.plan('events', pred, prune=False)
    with pytest.raises(NotExactError):
        DuckSession(site, [('events', pred, plan.chunks)])
    assert not list(site.path.glob('.tmp-*'))
