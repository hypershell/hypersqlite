# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""Property: pruned chunk scans and DuckDB sessions return exactly what one plain table returns.

The scenario seals, writes late, builds replicas of some chunks and then writes to some of
them again (their replicas go stale). Every predicate is checked three ways against the plain
table: plans with pruning, plans without (test mode), and a `.duckdb()` session over the plan,
whose view must hold exactly the matching rows (or refuse a predicate DuckDB would not
evaluate as SQLite does).
"""

import uuid
from contextlib import closing
from typing import Any

import pytest
from conftest import EVENTS, Clock, connect, create_events, insert, tracking
from hypothesis import HealthCheck, event, given, settings
from hypothesis import strategies as st

from hypersqlite.duck import DuckSession
from hypersqlite.errors import NotExactError
from hypersqlite.predicate import Atom, Col, Pred, row_sql
from hypersqlite.site import Site

TEXTS = ['', 'a', 'ab', 'b', '1', '10', '2', '9']

xs = st.one_of(st.none(), st.integers(-3, 12))
ys = st.one_of(st.none(), st.sampled_from(TEXTS))
zs = st.one_of(st.none(), st.floats(-5, 5, allow_nan=False))
rows = st.tuples(xs, ys, zs)

# Values to compare with, including other storage classes, to exercise affinity.
x_values = st.one_of(
    st.integers(-4, 13), st.floats(-4, 13, allow_nan=False), st.sampled_from(['3', '7', 'a'])
)
y_values = st.one_of(st.sampled_from([*TEXTS, 'c']), st.integers(-1, 12))
z_values = st.floats(-6, 6, allow_nan=False)
OPS = ['=', '!=', '<', '<=', '>', '>=']


def atoms(column: str, values: st.SearchStrategy[Any]) -> st.SearchStrategy[Pred]:
    col = Col(column)
    return st.one_of(
        st.tuples(st.sampled_from(OPS), values).map(lambda t: Atom(column, t[0], (t[1],))),
        st.tuples(values, values).map(lambda t: col.between(*t)),
        st.lists(values, max_size=3).map(col.isin),
        st.just(col.is_null()),
        st.just(col.not_null()),
    )


def predicates(keys: list[bytes]) -> st.SearchStrategy[Pred]:
    key_values = st.one_of(
        st.binary(min_size=16, max_size=16), *([st.sampled_from(keys)] if keys else [])
    )
    base = st.one_of(
        atoms('x', x_values), atoms('y', y_values), atoms('z', z_values), atoms('id', key_values)
    )
    return st.recursive(
        base,
        lambda inner: st.one_of(
            st.tuples(inner, inner).map(lambda t: t[0] & t[1]),
            st.tuples(inner, inner).map(lambda t: t[0] | t[1]),
            inner.map(lambda p: ~p),
        ),
        max_leaves=6,
    )


def scan(site: Site, pred: Pred, prune: bool) -> list[bytes]:
    plan = site.plan('events', pred, prune=prune)
    sql, params = plan.where()
    found: list[bytes] = []
    for ref in plan.chunks:
        with closing(ref.read()) as conn:
            found += [r[0] for r in conn.execute(f'SELECT id FROM events WHERE {sql}', params)]
    return sorted(found)


def session_scan(site: Site, pred: Pred) -> list[bytes] | None:
    """The ids a .duckdb() session over the plan holds, or None if it refused the predicate."""
    try:
        with DuckSession(site, [site.plan('events', pred)]) as duck:
            return sorted(row[0] for row in duck.execute('SELECT id::BLOB FROM events').fetchall())
    except NotExactError:
        return None


@settings(max_examples=40, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(data=st.data())
def test_pruned_scans_match_plain_table(
    tmp_path_factory: pytest.TempPathFactory, data: st.DataObject
) -> None:
    clock = Clock()
    plain = connect(':memory:')
    plain.execute(EVENTS[0])
    mirror = 'INSERT INTO events (id, x, y, z) VALUES (?, ?, ?, ?)'
    with Site.open(tmp_path_factory.mktemp('property') / 'site', clock=clock) as site:
        create_events(site)
        site.make_hyper('events', rotation='@hourly', stats=['x', 'y'], grace='0s')
        writer = site.writer('events')
        keys: list[bytes] = []
        for batch in data.draw(st.lists(st.lists(rows, max_size=6), min_size=1, max_size=5)):
            added = insert(site, writer, batch)
            plain.executemany(mirror, [(k, *row) for k, row in zip(added, batch, strict=True)])
            keys += added
            clock.advance(hours=1)
            with writer.insert():  # rotate
                pass
            if data.draw(st.booleans()):
                site.seal_due('events')
        if keys:  # updates after seal, made in whichever chunk holds the row
            for key, x, y in data.draw(
                st.lists(st.tuples(st.sampled_from(keys), xs, ys), max_size=6)
            ):
                with site.update('events', key) as conn:
                    conn.execute('UPDATE events SET x = ?, y = ? WHERE id = ?', (x, y, key))
                plain.execute('UPDATE events SET x = ?, y = ? WHERE id = ?', (x, y, key))
        sealed = [uuid.UUID(bytes=r['id']) for r in tracking(site) if r['state'] == 'sealed']
        if sealed:  # late inserts straight into sealed chunks
            for row in data.draw(st.lists(rows, max_size=3)):
                chunk_id = data.draw(st.sampled_from(sealed))
                key = uuid.uuid7().bytes
                with site.write_chunk('events', chunk_id) as conn:
                    conn.execute(mirror, (key, *row))
                plain.execute(mirror, (key, *row))
        if data.draw(st.integers(0, 3)):  # mostly seal the rest, so there is more to replicate
            site.seal_due('events')
        clean = [
            uuid.UUID(bytes=r['id'])
            for r in tracking(site)
            if r['state'] == 'sealed' and r['dirty'] == 0
        ]
        replicated = [chunk_id for chunk_id in clean if data.draw(st.booleans())]
        for chunk_id in replicated:
            assert site.refresh('events', chunk_id) is not None
        event('replicated' if replicated else 'no replicas')
        if replicated:  # write to a replicated chunk again: its replica goes stale
            chunk_id = data.draw(st.sampled_from(replicated))
            with site.write_chunk('events', chunk_id) as conn:
                held = [r[0] for r in conn.execute('SELECT id FROM events ORDER BY id')]
                for key, x, y in data.draw(
                    st.lists(st.tuples(st.sampled_from(held), xs, ys), max_size=3)
                    if held
                    else st.just([])
                ):
                    conn.execute('UPDATE events SET x = ?, y = ? WHERE id = ?', (x, y, key))
                    plain.execute('UPDATE events SET x = ?, y = ? WHERE id = ?', (x, y, key))
                if held and data.draw(st.booleans()):
                    gone = data.draw(st.sampled_from(held))
                    conn.execute('DELETE FROM events WHERE id = ?', (gone,))
                    plain.execute('DELETE FROM events WHERE id = ?', (gone,))
                for row in data.draw(st.lists(rows, max_size=2)):
                    key = uuid.uuid7().bytes
                    conn.execute(mirror, (key, *row))
                    plain.execute(mirror, (key, *row))
                    keys.append(key)
            stale = next(r for r in tracking(site) if r['id'] == chunk_id.bytes)
            assert stale['replica'] is not None and stale['version'] > stale['replica']
        for pred in data.draw(st.lists(predicates(keys), min_size=1, max_size=8)):
            sql, params = row_sql(pred)
            expected = sorted(
                r[0] for r in plain.execute(f'SELECT id FROM events WHERE {sql}', params)
            )
            assert scan(site, pred, prune=True) == expected, str(pred)
            assert scan(site, pred, prune=False) == expected, str(pred)
            found = session_scan(site, pred)
            event('session refused' if found is None else 'session checked')
            assert found is None or found == expected, str(pred)
        assert site.check('events').ok
