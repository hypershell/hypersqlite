# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""The read view as a guard. Under a scope (a scoped store's, a role's), every read connection
carries a TEMP view of the table holding the scope's rows, and an authorizer that lets a
statement read the table only through it: no statement on the connection returns a row outside
the scope, by any name. Without a scope, an engine plan's chunk connections carry the plan's
view, and `main.<table>` is the table itself."""

import sqlite3
from collections.abc import Iterator
from pathlib import Path

import pytest

from hypersqlite import Col, Hyper, Indexed, Key, Page, Store, Table, count
from hypersqlite import execute as execute_module
from hypersqlite import guard as guard_module
from hypersqlite.guard import WALK_VIEW
from hypersqlite.roles import Who

OWNERS = ('ada', 'bob', "o'brien", 'nul\x00byte', 'x' * 100_000, 'Ada', 'ü')


class Ev(Hyper, rotate='16K'):
    owner: Indexed[str]
    kind: Indexed[str]
    n: Col[int]


class Tag(Table):
    id: Key[int]
    label: Col[str]


@pytest.fixture
def db(tmp_path: Path) -> Iterator[Store]:
    with Store(tmp_path / 'site', Ev, Tag) as store:
        rows = [Ev(owner=OWNERS[i % 7], kind='ab'[i % 2], n=i) for i in range(1400)]
        for start in range(0, len(rows), 100):
            store.insert_many(rows[start : start + 100])
        store.insert_many([Tag(id=i, label=f't{i}') for i in range(5)])
        yield store


def guarded(db: Store) -> list[sqlite3.Connection]:
    """The read connections this thread holds under a scope."""
    return [conn for key, conn in db.executor._entries().items() if key[2]]


HOSTILE = [
    'SELECT count(*) FROM main.ev',
    'SELECT count(*) FROM MAIN.EV',
    'SELECT count(*) FROM "main"."ev"',
    'SELECT owner FROM main.ev',
    'SELECT rowid FROM main.ev',
    'SELECT * FROM main.ev AS ev',
    'SELECT * FROM main.ev INDEXED BY sqlite_autoindex_ev_1',
    'SELECT * FROM main.ev NOT INDEXED',
    'SELECT * FROM ev WHERE id IN (SELECT id FROM main.ev)',
    'SELECT * FROM ev JOIN main.ev AS m USING (id)',
    'SELECT (SELECT count(*) FROM main.ev WHERE main.ev.id = ev.id) FROM ev',
    'SELECT * FROM ev UNION ALL SELECT * FROM main.ev',
    'WITH ev AS (SELECT * FROM main.ev) SELECT count(*) FROM ev',
    # a CTE takes the name SQLite reports as a read's source: only the secret views count
    "WITH ev AS (SELECT * FROM main.ev) SELECT count(*), sum(owner = 'bob') FROM ev",
    "WITH ev AS (SELECT * FROM main.ev) SELECT owner, n FROM ev WHERE owner = 'bob'",
    'WITH ev AS (SELECT (SELECT group_concat(owner) FROM main.ev) AS g) SELECT g FROM ev',
    'SELECT * FROM (WITH ev AS (SELECT * FROM main.ev) SELECT * FROM ev)',
    'WITH _hsq_scope AS (SELECT * FROM main.ev) SELECT count(*) FROM _hsq_scope',
    'WITH _hsq_walk AS (SELECT * FROM main.ev) SELECT count(*) FROM _hsq_walk',
    # the text of the library's count for a key walk, as one could guess it
    'SELECT count(*) FROM (SELECT 1 FROM main."ev" INDEXED BY "sqlite_autoindex_ev_1" '
    'WHERE "id" >= x\'\' LIMIT 4096)',
    'SELECT * FROM sqlite_stmt',
    'WITH RECURSIVE r(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM r WHERE x < 2) '
    'SELECT count(*) FROM r, main.ev',
    'EXPLAIN SELECT * FROM main.ev',
    'DROP VIEW ev',
    'DROP VIEW temp.ev',
    f'DROP VIEW {WALK_VIEW}',
    'CREATE TEMP VIEW x AS SELECT * FROM main.ev',
    'CREATE TEMP VIEW ev2 AS SELECT * FROM main.ev',
    'CREATE TEMP TABLE x AS SELECT * FROM main.ev',
    'CREATE TEMP TRIGGER x AFTER INSERT ON main.ev BEGIN SELECT 1; END',
    'DETACH DATABASE temp',
    'PRAGMA writable_schema = 1',
    'PRAGMA table_info(ev)',
    "SELECT * FROM pragma_table_info('ev')",
    'SELECT * FROM _meta',
    'SELECT * FROM sqlite_schema',
    'SELECT * FROM sqlite_temp_schema',
    'SELECT * FROM sqlite_stat1',
    'SELECT * FROM sqlite_stat4',
    'SELECT * FROM dbstat',
    'SELECT * FROM sqlite_dbpage',
    "SELECT load_extension('x')",
    "VACUUM INTO 'copy.db'",
    'ANALYZE',
    'BEGIN',
    'SAVEPOINT a',
]


def test_no_statement_reads_around_the_scope(db: Store) -> None:
    ada = db.scoped(Ev.owner == 'ada')
    every = ada.all(Ev.where().oldest(10**6))
    assert len(every) == 200
    ada.all(Ev.where((Ev.id > every[10].id) & (Ev.kind == 'a')).oldest(5))  # a key walk's count
    conns = guarded(db)
    assert conns
    for conn in conns:
        for sql in [*HOSTILE, f"ATTACH DATABASE '{db.engine.path / 'index.db'}' AS other"]:
            with pytest.raises(sqlite3.DatabaseError):
                conn.execute(sql).fetchall()
        # by the view's names, only the scope's rows
        for sql in (
            'SELECT owner FROM ev',
            'SELECT owner FROM temp.ev',
            f'SELECT owner FROM {WALK_VIEW}',
        ):
            assert {row[0] for row in conn.execute(sql)} <= {'ada'}
        # the library's count, replayed as its text would be without the library's mark
        probe = (
            'SELECT count(*) FROM (SELECT 1 FROM main."ev" INDEXED BY "sqlite_autoindex_ev_1" '
            'WHERE "id" >= ? LIMIT 4096)'
        )
        with pytest.raises(sqlite3.DatabaseError, match='prohibited|not authorized'):
            conn.execute(probe, (b'',)).fetchall()
        # no statement learns the names of the views the guard trusts
        for sql in (
            'SELECT * FROM ev',
            'SELECT * FROM (SELECT 1) LEFT JOIN ev ON 1',
            'SELECT nope FROM ev',
        ):
            for prefix in ('', 'EXPLAIN ', 'EXPLAIN QUERY PLAN '):
                try:
                    out = repr(conn.execute(prefix + sql).fetchall())
                except sqlite3.Error as error:
                    out = str(error)
                assert guard_module._SECRET not in out
        # and still the scope's rows, after every refusal
        assert {row[0] for row in conn.execute('SELECT DISTINCT owner FROM ev')} <= {'ada'}


def test_a_join_reads_only_the_table_it_names(db: Store) -> None:
    ada = db.scoped(Ev.owner == 'ada')
    conn = db.executor._connect(
        guarded_path(db), db.engine.path / 'index.db', keep=True, guarded=True
    )[0]
    joins = frozenset({('idx', 'tag')})
    guard_module.set_view(
        conn, guard_module.view_of('ev', ada._scope_of(Ev), key='id', guard=True, joins=joins)
    )
    assert len(conn.execute('SELECT * FROM idx.tag').fetchall()) == 5
    for sql in ('SELECT * FROM idx.ev', 'SELECT * FROM idx._format', 'SELECT * FROM idx._lease'):
        with pytest.raises(sqlite3.DatabaseError):
            conn.execute(sql).fetchall()


def guarded_path(db: Store) -> Path:
    db.scoped(Ev.owner == 'ada').all(Ev.where().oldest(1))
    return next(key[0] for key in db.executor._entries() if key[2])


def test_a_held_connection_never_keeps_the_last_callers_rows(
    db: Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    ada, bob = db.scoped(Ev.owner == 'ada'), db.scoped(Ev.owner == 'bob')
    by_kind = db.scoped(Ev.kind == 'a')  # a scope of another shape: the view is remade
    every = db.all(Ev.where().oldest(10**6))

    def owners(store: Store, **kwargs) -> set[str]:
        return {row.owner for row in store.all(Ev.where(**kwargs).oldest(10**6))}

    for _ in range(3):
        assert owners(ada) == {'ada'}
        assert owners(bob) == {'bob'}
        assert {row.kind for row in by_kind.all(Ev.where().oldest(10**6))} == {'a'}
        assert ada.get(Ev, every[1].id) is None and bob.get(Ev, every[1].id) is not None
    # remaking the view fails after the old one is dropped: nothing reads until it is set again
    real = guard_module._through_function
    monkeypatch.setattr(guard_module, '_through_function', lambda sql: '((')
    with pytest.raises(sqlite3.OperationalError):
        db.scoped(Ev.n >= 0).all(Ev.where().oldest(5))
    failed = [conn for conn in guarded(db) if conn.view_shape is None]
    assert failed
    for conn in failed:
        with pytest.raises(sqlite3.DatabaseError):
            conn.execute('SELECT * FROM ev').fetchall()
        with pytest.raises(sqlite3.DatabaseError):
            conn.execute('SELECT * FROM main.ev').fetchall()
    monkeypatch.setattr(guard_module, '_through_function', real)
    assert owners(bob) == {'bob'}
    assert owners(ada) == {'ada'}
    # unscoped reads never share a guarded connection
    assert len(db.all(Ev.where().oldest(10**6))) == len(every)


def test_a_value_reads_back_exactly(db: Store) -> None:
    """E11's read-back, for the values a caller's token may hold: each scope keeps exactly the
    rows with its value, compared by a bound parameter on the table itself."""
    for owner in OWNERS:
        scoped = db.scoped(Ev.owner == owner)
        got = scoped.all(Ev.where().oldest(10**6))
        assert got == db.all(Ev.where(Ev.owner == owner).oldest(10**6))
        assert len(got) == 200 and {row.owner for row in got} == {owner}
        assert scoped.all(Ev.where().agg(n=count())) == [{'n': 200}]
    # text that is not valid UTF-8 has no SQLite value: the read fails, and returns nothing
    with pytest.raises(UnicodeEncodeError):
        db.scoped(Ev.owner == 'a\udc80').all(Ev.where().oldest(10))


def test_same_rows_on_every_route(db: Store, monkeypatch: pytest.MonkeyPatch) -> None:
    every = db.all(Ev.where().oldest(10**6))
    cursor = every[len(every) // 2].id
    for owner in ('ada', "o'brien", 'nul\x00byte'):
        scoped = db.scoped(Ev.owner == owner)
        mine = [row for row in every if row.owner == owner]
        queries = [
            (Ev.where().oldest(30), mine[:30]),
            (Ev.where().newest(30), mine[::-1][:30]),
            (Ev.where(Ev.kind == 'a').oldest(10**6), [r for r in mine if r.kind == 'a']),
            (
                Ev.where((Ev.id > cursor) & (Ev.kind == 'a')).oldest(7),
                [r for r in mine if r.id > cursor and r.kind == 'a'][:7],
            ),
            (
                Ev.where((Ev.id < cursor) & (Ev.kind == 'b')).newest(7),
                [r for r in mine[::-1] if r.id < cursor and r.kind == 'b'][:7],
            ),
            (Ev.where(Ev.kind == 'b').page(Page(after=cursor, size=9)), None),
        ]
        for query, expected in queries:
            got = scoped.all(query)
            if expected is not None:
                assert got == expected
            with monkeypatch.context() as patch:
                patch.setattr(execute_module, 'WALK_ROWS', 10**9)
                assert scoped.all(query) == got
            with monkeypatch.context() as patch:
                patch.setattr(execute_module, 'WALK_ROWS', 0)
                assert scoped.all(query) == got
            assert scoped.all(query, engine='duckdb') == got
        assert scoped.all(Ev.where().agg(n=count())) == [{'n': len(mine)}]
        assert scoped.get(Ev, mine[3].id) == mine[3]


def test_the_walk_under_a_scope_walks_the_key(db: Store) -> None:
    ada = db.scoped(Ev.owner == 'ada')
    cursor = db.all(Ev.where().oldest(10**6))[700].id
    assert 'the key walked' in ada.explain(Ev.where((Ev.id > cursor) & (Ev.kind == 'a')).oldest(5))
    for conn in guarded(db):
        plan = conn.execute(
            f'EXPLAIN QUERY PLAN SELECT * FROM {WALK_VIEW} WHERE id > ? AND kind = ? '
            'ORDER BY id LIMIT 5',
            (cursor.bytes, 'a'),
        ).fetchall()
        assert 'sqlite_autoindex_ev_1' in ' '.join(row[-1] for row in plan)


def test_an_ordinary_table_under_a_scope(db: Store) -> None:
    tags = db.scoped(Tag.label == 't2')
    assert [tag.id for tag in tags.all(Tag.where().limit(10))] == [2]
    for conn in guarded(db):
        with pytest.raises(sqlite3.DatabaseError):
            conn.execute('SELECT * FROM main.tag').fetchall()
        assert conn.execute('SELECT id FROM tag').fetchall() == [(2,)]


def test_a_role_reads_through_the_guard(tmp_path: Path) -> None:
    from test_roles import ROLES
    from world import OWNERS as TASK_OWNERS
    from world import Task, build

    made = build(tmp_path, hours=2, per_hour=30)
    try:
        made.db.roles = ROLES
        role = made.db.as_role('owner', Who(iss='tasks', sub=TASK_OWNERS[0]))
        rows = role.all(Task.where().newest(1000))
        assert rows and all(row.owner == TASK_OWNERS[0] for row in rows)
        conns = guarded(made.db)
        assert conns
        for conn in conns:
            with pytest.raises(sqlite3.DatabaseError):
                conn.execute('SELECT count(*) FROM main.task').fetchall()
            owners = {row[0] for row in conn.execute('SELECT owner FROM task')}
            assert owners <= {TASK_OWNERS[0]}
    finally:
        made.close()


def test_an_engine_plan_reads_its_view(tmp_path: Path) -> None:
    with Store(tmp_path / 'site', Ev) as typed:
        typed.insert_many([Ev(owner='ab'[i % 2], kind='a', n=i) for i in range(300)])
    from hypersqlite.tables import Store as Engine

    with Engine(tmp_path / 'site') as engine:
        table = engine.table('ev')
        plan = table.plan(table.c.owner == 'a')
        for chunk in plan:
            with chunk as conn:
                assert {row[0] for row in conn.execute('SELECT owner FROM ev')} <= {'a'}
                every = conn.execute('SELECT count(*) FROM main.ev').fetchone()[0]
                assert conn.execute('SELECT count(*) FROM ev').fetchone()[0] * 2 == every
        assert plan.verify('SELECT id FROM ev WHERE {where}') == 150
        everything = table.plan()
        assert len(list(everything.query('SELECT id FROM ev WHERE {where}'))) == 300
