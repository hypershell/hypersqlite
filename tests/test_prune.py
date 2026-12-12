# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""Tests for the predicate grammar and pruning."""

import sqlite3
import uuid
from contextlib import closing
from datetime import UTC, datetime, timedelta

import pytest
from conftest import Clock, connect, insert, tracking

from hypersqlite.ids import id_floor
from hypersqlite.predicate import Atom, Col, normalize, parquet_sql, prune_sql, row_sql
from hypersqlite.site import Site

STATS = ('id', 'x', 'y')


def test_normalize_pushes_not_to_atoms() -> None:
    x = Col('x')
    assert str(normalize(~(x < 5))) == 'x >= 5'
    assert str(normalize(~(x == 5))) == 'x != 5'
    assert str(normalize(~x.between(1, 2))) == 'x NOT BETWEEN 1 AND 2'
    assert str(normalize(~x.is_null())) == 'x IS NOT NULL'
    assert str(normalize(~x.isin([1, 2]))) == 'x NOT IN (1, 2)'
    assert str(normalize(~((x > 1) & ~(x < 0)))) == '(x <= 1 OR x < 0)'
    assert str(normalize(~~(x <= 3))) == 'x <= 3'


def test_none_is_refused() -> None:
    with pytest.raises(ValueError, match='is_null'):
        Col('x') == None  # noqa: B015, E711


def test_prune_sql_shapes() -> None:
    sql, params = prune_sql(Col('x') < 5, STATS)
    assert sql == """(state IN ('active','closing') OR dirty > 0 OR "x_min" < ?)"""
    assert params == [5]
    assert prune_sql(None, STATS) == ('TRUE', [])
    assert prune_sql(Col('z') == 1, STATS)[0].endswith('OR TRUE)')  # no stats on z
    sql, params = prune_sql(~(Col('x') == 2), STATS)
    assert 'NOT ("x_min" = ? AND "x_max" = ?)' in sql and params == [2, 2]
    assert '"x_nulls" > 0' in prune_sql(Col('x').is_null(), STATS)[0]
    assert '"x_min" IS NOT NULL' in prune_sql(Col('x').not_null(), STATS)[0]
    assert 'FALSE' in prune_sql(Col('x').isin([]), STATS)[0]
    value = uuid.uuid7()
    assert prune_sql(Col('id') == value, STATS)[1] == [value.bytes, value.bytes]


def test_time_between() -> None:
    t0 = datetime(2026, 1, 1, tzinfo=UTC)
    t1 = t0 + timedelta(hours=1)
    pred = Col('id').time_between(t0, t1)
    sql, params = row_sql(pred)
    assert sql == '("id" >= ? AND "id" < ?)'
    assert params == [id_floor(t0).bytes, id_floor(t1).bytes]
    sql, params = row_sql(pred, 'duckdb', key='id')
    assert params == [id_floor(t0), id_floor(t1)]
    sql, params = row_sql(pred, 'duckdb', key='id', key_value=lambda value: value)
    assert params == [id_floor(t0).bytes, id_floor(t1).bytes]


def test_parquet_sql_pushes_only_exact_atoms() -> None:
    types = {'id': 'BLOB', 'x': 'INTEGER', 'y': 'TEXT', 'z': 'REAL', 'a': 'ANY'}
    key = uuid.uuid7()

    def render(pred, collated: bool = False):
        return parquet_sql(pred, key='id', types=types, collated=collated)

    assert render(None) == ('TRUE', [])
    assert render(Col('id') == key.bytes) == ('"id" = ?', [key])  # UUID in Parquet
    assert render(Col('id') == b'short') == ('TRUE', [])
    assert render(Col('id') == str(key)) == ('TRUE', [])  # text never equals a BLOB key
    assert render(Col('x') < 5) == ('"x" < ?', [5])
    assert render(Col('x') < 5.5) == ('TRUE', [])  # DuckDB would round large integers
    assert render(Col('x') == '5') == ('TRUE', [])  # SQLite affinity, not DuckDB casting
    assert render(Col('x') == True) == ('TRUE', [])  # noqa: E712
    assert render(Col('z') >= 2) == ('"z" >= ?', [2.0])
    assert render(Col('z') == float('nan')) == ('TRUE', [])
    assert render(Col('y') == 'a') == ('"y" = ?', ['a'])
    assert render(Col('y') == 'a', collated=True) == ('TRUE', [])
    assert render(Col('a') == 1) == ('TRUE', [])
    assert render(Col('missing') == 1) == ('TRUE', [])  # a column the file lacks
    assert render(Col('y').is_null()) == ('"y" IS NULL', [])
    assert render(Col('x').isin([1, 'a'])) == ('TRUE', [])
    # NOT is pushed to the atoms first, so TRUE only ever widens the result.
    sql, params = render(~((Col('x') == '5') & (Col('y') == 'b')))
    assert sql == '(TRUE OR "y" != ?)' and params == ['b']


def test_row_sql_matches_sqlite_semantics() -> None:
    conn = connect(':memory:')
    conn.execute('CREATE TABLE t (x INTEGER, y TEXT) STRICT')
    conn.executemany('INSERT INTO t VALUES (?, ?)', [(1, 'a'), (None, 'b'), (3, None)])
    x, y = Col('x'), Col('y')
    cases = {
        x.isin([]): [],
        ~x.isin([]): [1, None, 3],  # NOT IN () is true even for NULL
        ~(x < 2): [3],
        x.between(1, 2) | y.is_null(): [1, 3],
        ~x.is_null() & (y != 'a'): [],
    }
    for pred, expected in cases.items():
        sql, params = row_sql(pred)
        found = [row[0] for row in conn.execute(f'SELECT x FROM t WHERE {sql}', params)]
        assert sorted(found, key=str) == sorted(expected, key=str), str(pred)


@pytest.fixture
def chunks(site: Site, events, clock: Clock) -> list[uuid.UUID]:
    """Three sealed chunks: x in 0..9, 10..19, 20..29; y 'a'.., with x NULL only in the middle."""
    events(rotation='@hourly', grace='0s')
    writer = site.writer('events')
    for block in range(3):
        rows = [(10 * block + i, str(10 * block + i), 0.0) for i in range(10)]
        if block == 1:
            rows.append((None, None, 0.0))
        insert(site, writer, rows)
        clock.advance(hours=1)
    with writer.insert():
        pass
    site.seal_due('events')
    return [uuid.UUID(bytes=row['id']) for row in tracking(site) if row['state'] == 'sealed']


@pytest.mark.parametrize(
    'pred, kept',
    [
        (Col('x') < 5, [0]),
        (Col('x') <= 10, [0, 1]),
        (Col('x') > 25, [2]),
        (Col('x') == 15, [1]),
        (Col('x').between(9, 10), [0, 1]),
        (~Col('x').between(0, 19), [2]),
        (Col('x').isin([3, 27]), [0, 2]),
        (Col('x').is_null(), [1]),
        (Col('x').not_null(), [0, 1, 2]),
        (Col('x') > 100, []),
        (Col('z') > 100, [0, 1, 2]),  # z has no stats
        ((Col('x') < 3) | (Col('x') > 28), [0, 2]),
        (~((Col('x') >= 3) & (Col('x') <= 28)), [0, 2]),
        (Col('y') == '15', [0, 1]),  # text order: '0' <= '15' <= '9'
    ],
)
def test_pruning(site: Site, chunks: list[uuid.UUID], pred, kept: list[int]) -> None:
    plan = site.plan('events', pred)
    sealed = [ref.id for ref in plan.chunks if ref.state == 'sealed']
    assert sealed == [chunks[i] for i in kept]
    assert plan.considered == 4  # three sealed and the active one
    assert any(ref.state == 'active' for ref in plan.chunks)
    assert plan.pruned == 3 - len(kept)


def test_not_equal_prunes_constant_chunk(site: Site, events, clock: Clock) -> None:
    events(rotation='@hourly', grace='0s')
    writer = site.writer('events')
    insert(site, writer, [(7, 'k', 0.0), (7, 'k', 0.0), (None, 'k', 0.0)])
    clock.advance(hours=1)
    with writer.insert():
        pass
    site.seal_due('events')
    assert [ref.state for ref in site.plan('events', Col('x') != 7).chunks] == ['active']
    assert len(site.plan('events', Col('x') != 8).chunks) == 2
    pred = ~Col('x').isin([]) & (Col('y') != 'k')
    assert [ref.state for ref in site.plan('events', pred).chunks] == ['active']


def test_text_affinity_is_respected(site: Site, chunks: list[uuid.UUID]) -> None:
    # y is TEXT holding '0'..'29'. On rows, y < 5 compares as text ('15' < '5').
    # An untyped bound column would compare '0' < 5 as TEXT > INTEGER (false) and prune wrongly.
    plan = site.plan('events', Col('y') < 5)
    assert len([ref for ref in plan.chunks if ref.state == 'sealed']) == 3
    untyped = connect(':memory:')
    assert untyped.execute("SELECT '0' < 5").fetchone() == (0,)
    untyped.execute('CREATE TABLE t (y TEXT) STRICT')
    untyped.execute("INSERT INTO t VALUES ('0')")
    assert untyped.execute('SELECT y < 5 FROM t').fetchone() == (1,)


def test_test_mode_keeps_every_chunk(site: Site, chunks: list[uuid.UUID]) -> None:
    pred = Col('x') < 5
    pruned, full = site.plan('events', pred), site.plan('events', pred, prune=False)
    assert len(full.chunks) == full.considered == 4 and full.pruned == 0
    assert pruned.pruned == 2

    def rows(plan) -> list[int]:
        sql, params = plan.where()
        found = []
        for ref in plan.chunks:
            with closing(ref.read()) as conn:
                found += [r[0] for r in conn.execute(f'SELECT x FROM events WHERE {sql}', params)]
        return sorted(found)

    assert rows(pruned) == rows(full) == [0, 1, 2, 3, 4]
    text = pruned.explain()
    assert 'x < 5' in text and '"x_min" < ?' in text
    lines = [line for line in text.splitlines() if line.startswith('  ')]
    assert sum(line.endswith(' pruned') for line in lines) == 2
    assert sum(line.endswith(' kept') for line in lines) == 2
    assert 'off (test mode)' in full.explain()


def test_read_attaches_index(site: Site, chunks: list[uuid.UUID]) -> None:
    ref = site.plan('events').chunks[0]
    with closing(ref.read()) as conn:
        assert conn.execute('SELECT count(*) FROM idx."_hyper"').fetchone() == (1,)
        assert conn.execute('SELECT ts(id) FROM events LIMIT 1').fetchone()[0].endswith('Z')
        with pytest.raises(sqlite3.OperationalError):
            conn.execute('DELETE FROM events')


def test_atom_rejects_unknown_operator() -> None:
    with pytest.raises(ValueError):
        Atom('x', '~', (1,))
