# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""Property (design §13), through the public API: every read a Store offers returns what one
plain SQLite table returns.

Hypothesis drives a Store through batches of inserts (ids minted, and some supplied a little
before now: late arrivals routed by arrival), rotation by size or by schedule, maintenance
passes (seal, warm replicas), updates and deletes in sealed chunks (replicas go stale),
update_many, and retention. Then each predicate from the pruning grammar is read every way:
`plan.query` with pruning and in test mode, an application condition ANDed onto `{where}`,
`plan.verify`, `plan.latest`, `plan.merge`, and a `.duckdb()` session, against the oracle.
"""

from collections import Counter
from datetime import timedelta
from typing import Any

import pytest
from conftest import Clock
from hypothesis import HealthCheck, event, given, settings
from hypothesis import strategies as st
from test_property import predicates, rows

from hypersqlite import NotExactError
from hypersqlite.catalog import connect
from hypersqlite.ids import id_floor, new_id
from hypersqlite.predicate import Pred, row_sql
from hypersqlite.tables import Store

SCHEMA = 'CREATE TABLE events (id BLOB PRIMARY KEY, x INTEGER, y TEXT, z REAL) STRICT'
MIRROR = 'INSERT INTO events (id, x, y, z) VALUES (?, ?, ?, ?)'

# The scenario is drawn in rounds: a batch of inserts, a few changes, time passing, and
# usually a maintenance pass (rotate, seal, warm replicas, collect files).
changes = st.one_of(
    st.tuples(st.just('late'), st.lists(rows, min_size=1, max_size=3), st.integers(1, 240)),
    st.tuples(st.just('update'), st.integers(0, 10_000), rows),
    st.tuples(st.just('update'), st.integers(0, 10_000), rows),
    st.tuples(st.just('delete'), st.integers(0, 10_000)),
    st.tuples(st.just('update_many'), st.lists(st.integers(0, 10_000), max_size=4), rows),
    st.tuples(st.just('drop'), st.integers(0, 10_000)),
)
rounds = st.tuples(
    st.lists(rows, min_size=1, max_size=10).map(lambda batch: ('insert', batch)),
    st.lists(changes, max_size=3),
    st.integers(10, 150).map(lambda minutes: ('advance', minutes)),
    st.booleans(),
).map(lambda r: [r[0], *r[1], r[2], *([('maintain',)] if r[3] else [])])
steps = st.lists(rounds, min_size=2, max_size=7).map(lambda rs: [s for r in rs for s in r])


def oracle_ids(plain: Any, pred: Pred, extra: str = 'TRUE') -> list[bytes]:
    sql, params = row_sql(pred)
    query = f'SELECT id FROM events WHERE ({sql}) AND {extra}'
    return sorted(r[0] for r in plain.execute(query, params))


@settings(max_examples=60, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(data=st.data())
def test_store_reads_match_one_plain_table(
    tmp_path_factory: pytest.TempPathFactory, data: st.DataObject
) -> None:
    clock = Clock()
    plain = connect(':memory:')
    plain.execute(SCHEMA)
    rotation = data.draw(st.sampled_from(['@hourly', '12K']), label='rotation')
    folder = tmp_path_factory.mktemp('store-property')
    with Store(folder / 'site', clock=clock, test_mode=False) as store:
        store.index.execute(SCHEMA)
        events = store.table('events')
        events.make_hyper(rotation, stats=['x', 'y'], grace='0s', columnar_after='2h')
        keys: list[bytes] = []

        def pick(n: int) -> bytes | None:
            return keys[n % len(keys)] if keys else None

        for step in data.draw(steps, label='steps'):
            match step:
                case ('insert', batch):
                    given = [dict(zip('xyz', row, strict=True)) for row in batch]
                    minted = events.insert(given)
                    plain.executemany(
                        MIRROR, [(i.bytes, *r) for i, r in zip(minted, batch, strict=True)]
                    )
                    keys += [i.bytes for i in minted]
                case ('late', batch, seconds):  # ids a little before now, within the tolerance
                    given = [
                        {
                            'id': new_id(clock() - timedelta(seconds=seconds)),
                            **dict(zip('xyz', r, strict=True)),
                        }
                        for r in batch
                    ]
                    minted = events.insert(given)
                    plain.executemany(
                        MIRROR, [(i.bytes, *r) for i, r in zip(minted, batch, strict=True)]
                    )
                    keys += [i.bytes for i in minted]
                case ('advance', minutes):
                    clock.advance(minutes=minutes)
                case ('maintain',):
                    store.maintain()
                case ('update', n, (x, y, z)) if (key := pick(n)) is not None:
                    with events.update(key) as conn:
                        conn.execute(
                            'UPDATE events SET x = ?, y = ?, z = ? WHERE id = ?', (x, y, z, key)
                        )
                    plain.execute(
                        'UPDATE events SET x = ?, y = ?, z = ? WHERE id = ?', (x, y, z, key)
                    )
                case ('delete', n) if (key := pick(n)) is not None:
                    with events.update(key) as conn:
                        conn.execute('DELETE FROM events WHERE id = ?', (key,))
                    plain.execute('DELETE FROM events WHERE id = ?', (key,))
                    keys.remove(key)
                case ('update_many', ns, (x, _y, _z)) if keys and ns:
                    chosen = sorted({pick(n) for n in ns})
                    for conn, hits in events.update_many(chosen):
                        conn.executemany(
                            'UPDATE events SET x = ? WHERE id = ?', [(x, h) for h in hits]
                        )
                    plain.executemany(
                        'UPDATE events SET x = ? WHERE id = ?', [(x, k) for k in chosen]
                    )
                case ('drop', n) if keys:
                    cutoff = clock() - timedelta(minutes=n % 1200)
                    events.drop_before(cutoff)
                    floor = id_floor(cutoff).bytes
                    plain.execute('DELETE FROM events WHERE id < ?', (floor,))
                    keys = [k for k in keys if k >= floor]
                case _:
                    pass
        info = events.info()
        event(f'rotation {rotation}: {sum(info["chunks"].values())} chunks')
        event('fresh replicas' if info['fresh_replicas'] else 'no fresh replicas')

        for pred in data.draw(st.lists(predicates(keys), min_size=1, max_size=6), label='preds'):
            expected = oracle_ids(plain, pred)
            template = 'SELECT id FROM events WHERE {where}'
            plan = events.plan(pred)
            assert sorted(r[0] for r in plan.query(template)) == expected, str(pred)
            full = events.plan(pred, prune=False)
            assert sorted(r[0] for r in full.query(template)) == expected, str(pred)
            assert plan.verify(template) == len(expected)
            # The application's own condition, ANDed onto the plan's.
            narrowed = sorted(
                r[0] for r in plan.query('SELECT id FROM events WHERE {where} AND x IS NOT NULL')
            )
            assert narrowed == oracle_ids(plain, pred, 'x IS NOT NULL'), str(pred)
            # Newest first, and in key order across chunks.
            n = data.draw(st.integers(1, 5), label='n')
            newest = plan.latest(n, 'SELECT id FROM events WHERE {where} ORDER BY id DESC')
            assert [r[0] for r in newest] == expected[::-1][:n], str(pred)
            merged = [r[0] for r in plan.merge('SELECT id FROM events WHERE {where} ORDER BY id')]
            assert merged == expected, str(pred)
            try:
                with plan.duckdb() as duck:
                    found = sorted(
                        r[0] for r in duck.execute('SELECT id::BLOB FROM events').fetchall()
                    )
                event('session checked')
                assert found == expected, str(pred)
            except NotExactError:
                event('session refused')
        totals = Counter(r[0] for r in events.plan().query('SELECT y FROM events WHERE {where}'))
        assert totals == Counter(r[0] for r in plain.execute('SELECT y FROM events'))
        assert all(report.ok for report in store.check().values())
