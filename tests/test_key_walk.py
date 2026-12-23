# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""A read after a key with another condition. A reader that follows a table by key and asks for
one value of an indexed column walks the key's own index in a chunk where few rows lie past its
bound, and leaves the choice to SQLite elsewhere (E38). The rows are the same either way."""

import random
from collections.abc import Iterator

import pytest

from hypersqlite import Col, Hyper, Indexed, Page, Store
from hypersqlite import execute as execute_module
from hypersqlite import planner as planner_module

KINDS = ('a', 'b', 'c', 'rare')


class Ev(Hyper, rotate='16K'):
    kind: Indexed[str]
    n: Col[int]


@pytest.fixture
def db(tmp_path) -> Iterator[Store]:
    rng = random.Random(38)
    with Store(tmp_path / 'site', Ev) as store:
        n = 0
        for _ in range(30):
            batch = []
            for _ in range(100):
                kind = rng.choices(KINDS, (10, 5, 5, 1))[0]
                batch.append(Ev(kind=kind, n=n))
                n += 1
            store.insert_many(batch)
        assert store.engine.site.index.execute('SELECT count(*) FROM ev').fetchone()[0] > 3
        yield store


def reads(rows: list[Ev]) -> list[tuple]:
    """Reads after (and before) keys across the table with a second condition, each with the
    rows it should return, worked out in Python."""
    ids = [row.id for row in rows]
    cursors = [ids[0], ids[1], ids[len(ids) // 3], ids[len(ids) // 2], ids[-50], ids[-2], ids[-1]]
    out = []
    for c in cursors:
        for kind in ('a', 'rare'):
            out += [
                (
                    Ev.where((Ev.id > c) & (Ev.kind == kind)).oldest(40),
                    [r for r in rows if r.id > c and r.kind == kind][:40],
                ),
                (
                    Ev.where((Ev.id >= c) & (Ev.kind == kind)).oldest(40),
                    [r for r in rows if r.id >= c and r.kind == kind][:40],
                ),
                (
                    Ev.where((Ev.id < c) & (Ev.kind == kind)).newest(40),
                    [r for r in reversed(rows) if r.id < c and r.kind == kind][:40],
                ),
                (
                    Ev.where((Ev.id <= c) & (Ev.kind == kind) & (Ev.n > 5)).newest(7),
                    [r for r in reversed(rows) if r.id <= c and r.kind == kind and r.n > 5][:7],
                ),
            ]
    return out


def run_all(db: Store, queries: list) -> list[list]:
    return [db.all(query) for query in queries]


def test_same_rows_on_every_route(db: Store, monkeypatch: pytest.MonkeyPatch) -> None:
    rows = db.all(Ev.where().oldest(10**6))
    assert [row.n for row in rows] == list(range(len(rows)))
    cases = reads(rows)
    queries = [query for query, _ in cases]
    walked = run_all(db, queries)  # the walk where few rows pass the bound
    with monkeypatch.context() as patch:
        patch.setattr(execute_module, 'WALK_ROWS', 10**9)  # every chunk walks the key
        always = run_all(db, queries)
    with monkeypatch.context() as patch:
        patch.setattr(execute_module, 'WALK_ROWS', 0)  # no chunk does
        never = run_all(db, queries)
    with monkeypatch.context() as patch:
        patch.setattr(planner_module, '_key_walk', lambda *args, **kwargs: None)
        planned = run_all(db, queries)  # as 0.1.0a2 planned it
    duck = [db.all(query, engine='duckdb') for query in queries]
    assert walked == always == never == planned == duck
    assert any(walked) and not all(walked)
    assert walked == [expected for _, expected in cases]


def test_the_probe_counts_rows_past_the_bound(db: Store) -> None:
    rows = db.all(Ev.where().oldest(10**6))
    cursor = rows[len(rows) // 2].id
    plan = db.plan(Ev.where((Ev.id > cursor) & (Ev.kind == 'a')).oldest(10))
    assert plan.fragments
    for fragment in plan.fragments:
        walked, probe, bound = fragment.walk
        assert 'INDEXED BY "sqlite_autoindex_ev_1"' in walked
        assert f'LIMIT {execute_module.WALK_ROWS}' in probe
        conn = db.executor.connection(fragment.path, fragment.index)
        if conn is None:
            continue
        (past,) = conn.execute('SELECT count(*) FROM ev WHERE id >= ?', bound).fetchone()
        assert conn.execute(probe, bound).fetchone()[0] == min(past, execute_module.WALK_ROWS)
        steps = ' '.join(
            row[-1] for row in conn.execute(f'EXPLAIN QUERY PLAN {walked}', fragment.params)
        )
        assert 'sqlite_autoindex_ev_1' in steps
        assert 'TEMP B-TREE' not in steps


def test_explain_says_so(db: Store) -> None:
    cursor = db.all(Ev.where().oldest(1))[0].id
    walks = 'the key walked where under 4,096 rows pass its bound'
    assert walks in db.plan(Ev.where((Ev.id > cursor) & (Ev.kind == 'a')).oldest(10)).explain()
    assert walks in db.plan(Ev.where((Ev.id < cursor) & (Ev.kind == 'a')).newest(10)).explain()
    page = Ev.where(Ev.kind == 'a').page(Page(after=cursor, size=10))  # the library's paging
    assert walks in db.plan(page).explain()


@pytest.mark.parametrize(
    'make',
    [
        lambda c: Ev.where(Ev.kind == 'a').oldest(10),  # no bound on the key
        lambda c: Ev.where(Ev.id > c).oldest(10),  # the key alone: SQLite walks it already
        lambda c: Ev.where((Ev.id > c) & (Ev.kind == 'a')).newest(10),  # the bound at the far end
        lambda c: Ev.where((Ev.id < c) & (Ev.kind == 'a')).oldest(10),  # the bound at the far end
        lambda c: Ev.where((Ev.id > c) | (Ev.kind == 'a')).oldest(10),  # no bound at the top
    ],
)
def test_no_walk(db: Store, make) -> None:
    cursor = db.all(Ev.where().oldest(1))[0].id
    plan = db.plan(make(cursor))
    assert 'the key walked' not in plan.explain()
    assert all(fragment.walk is None for fragment in plan.fragments)
