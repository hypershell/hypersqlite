# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""`.duckdb()`: a view holds exactly a plan's rows, from replicas and session snapshots."""

from contextlib import closing

import pytest
from conftest import Clock, insert

from hypersqlite import Hyper, Stat, Store
from hypersqlite.errors import NotExactError
from hypersqlite.predicate import Col, Pred
from hypersqlite.site import Site

ROWS = [(i, None if i % 4 == 0 else f'v{i % 3}', None if i % 5 == 0 else i / 3) for i in range(60)]


@pytest.fixture
def three_states(site: Site, events, clock: Clock) -> list:
    """Rows in a replicated sealed chunk, a sealed chunk and the active chunk, some NULL."""
    events(rotation='@hourly', grace='10m', stats=('x', 'y', 'z'))
    writer = site.writer('events')
    for part in (ROWS[:20], ROWS[20:40], ROWS[40:]):
        insert(site, writer, part)
        clock.advance(hours=1)
    clock.advance(minutes=10)
    sealed = site.seal_due('events')
    assert len(sealed) == 2
    site.refresh('events', sealed[0])
    return sealed


def plan_rows(site: Site, pred: Pred | None) -> list[tuple]:
    """What the plan path returns: each chunk read through sqlite3 with the SQLite predicate."""
    plan = site.plan('events', pred)
    sql, params = plan.where()
    found = []
    for ref in plan.chunks:
        with closing(ref.read()) as conn:
            found += conn.execute(f'SELECT x, y, z FROM events WHERE {sql}', params).fetchall()
    return sorted(found, key=repr)


def session_rows(site: Site, pred: Pred | None, live: bool = True) -> list[tuple]:
    with site.duckdb(site.plan('events', pred), live=live) as duck:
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


def test_live_session_refreshes_and_snapshots(site: Site, three_states) -> None:
    with site.duckdb(site.plan('events')) as duck:
        assert len(sorted(duck.tmp.iterdir())) == 1  # the active chunk only
        lines = duck.explain().splitlines()
    assert not duck.tmp.exists()
    assert '3 chunks (1 replica, 1 refreshed, 1 snapshot)' in lines[0]
    # the refreshed chunk kept its replica: the next session reuses both
    with site.duckdb(site.plan('events')) as duck:
        assert '(2 replica, 1 snapshot)' in duck.explain().splitlines()[0]


def test_live_false_uses_what_is_there(site: Site, three_states) -> None:
    first, _ = three_states
    assert len(session_rows(site, None, live=False)) == 20
    ref = next(ref for ref in site.plan('events').chunks if ref.id == first)
    with closing(ref.read()) as conn:
        key = conn.execute('SELECT id FROM events WHERE x = 3').fetchone()[0]
    with site.update('events', key) as conn:
        conn.execute('UPDATE events SET x = 1000 WHERE id = ?', (key,))
    with site.duckdb(site.plan('events'), live=False) as duck:
        assert duck.execute('SELECT max(x) FROM events').fetchone() == (19,)  # stale, as said
        assert '1 stale replica, 2 left out' in duck.explain()
    with site.duckdb(site.plan('events')) as duck:
        assert duck.execute('SELECT max(x) FROM events').fetchone() == (1000,)


def test_pruned_chunks_are_not_in_the_session(site: Site, three_states) -> None:
    with site.duckdb(site.plan('events', Col('x') >= 40)) as duck:
        assert '1 chunks (1 snapshot)' in duck.explain()
        assert duck.execute('SELECT count(*) FROM events').fetchone() == (20,)


def test_ordinary_tables_are_copied(site: Site, three_states) -> None:
    site.index.execute('CREATE TABLE labels (y TEXT PRIMARY KEY, name TEXT)')
    site.index.executemany('INSERT INTO labels VALUES (?, ?)', [('v0', 'zero'), ('v1', 'one')])
    with site.duckdb(site.plan('events'), tables=['labels']) as duck:
        found = duck.execute(
            'SELECT name, count(*) FROM events JOIN labels USING (y) GROUP BY name ORDER BY name'
        ).fetchall()
        assert 'labels: ordinary table, 2 rows copied' in duck.explain()
    expected = {'one': sum(1 for row in ROWS if row[1] == 'v1')}
    expected['zero'] = sum(1 for row in ROWS if row[1] == 'v0')
    assert found == sorted(expected.items())


def test_an_empty_plan_is_an_empty_view(site: Site, three_states) -> None:
    with site.duckdb(site.plan('events', Col('x') > 10_000)) as duck:
        assert duck.execute('SELECT count(*), sum(x) FROM events').fetchone() == (0, None)


@pytest.mark.parametrize(
    'pred',
    [Col('y') == 5, Col('x') == 2.5, Col('y') == True, Col('w') == 1],  # noqa: E712
    ids=['int-on-text', 'float-on-int', 'bool-on-text', 'undeclared'],
)
def test_inexact_predicate_is_refused(site: Site, three_states, pred: Pred) -> None:
    plan = site.plan('events', pred, prune=False)
    with pytest.raises(NotExactError):
        site.duckdb(plan)
    assert not list(site.path.glob('.tmp-*'))
    assert len(list((site.path / 'events').glob('*.pq'))) == 1  # nothing built


def test_a_folder_named_like_a_partition_is_no_column(tmp_path, clock: Clock) -> None:
    """A site under a folder named `x=5` or `run=5`: DuckDB would read the name as a column."""

    class Event(Hyper, rotate='@hourly', grace='0s', columnar_after='1m'):
        x: Stat[int]
        y: Stat[str]

    for folder in ('x=5', 'run=5', 'y=zed'):
        with Store(tmp_path / folder / 'site', Event, clock=clock) as db:
            db.set_auto_maintain(False)
            db.insert_many([Event(x=i, y='a') for i in range(10)])
            clock.advance(hours=2)
            db.maintain()
            clock.advance(minutes=5)
            db.maintain()
            assert [ref.fresh for ref in db.engine.site.plan('event').chunks][0]
            found = db.duck(t'SELECT * FROM {Event} ORDER BY x')
            assert [row[1:] for row in found] == [(i, 'a') for i in range(10)]
