# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""The tables interface: handles, plans and their templates, refusals, and test mode."""

import sqlite3
import threading
from datetime import timedelta
from typing import Any

import pytest
from conftest import Clock

from hypersqlite import IdRangeError, PlanMismatchError
from hypersqlite.errors import HyperError
from hypersqlite.ids import new_id
from hypersqlite.predicate import Col
from hypersqlite.tables import Store, describe

SCHEMA = """
CREATE TABLE label (name TEXT PRIMARY KEY, note TEXT) STRICT;
CREATE TABLE task (
    id BLOB PRIMARY KEY, label TEXT NOT NULL, status TEXT NOT NULL, exit_code INTEGER
) STRICT;
"""


@pytest.fixture
def store(tmp_path, clock: Clock):
    with Store(tmp_path / 'site', clock=clock, test_mode=False) as store:
        store.index.executescript(SCHEMA)
        store.table('label').insert([{'name': 'a', 'note': 'first'}, {'name': 'b', 'note': None}])
        store.table('task').make_hyper('@hourly', stats=['exit_code'], grace='0s')
        yield store


def fill(store: Store, clock: Clock, hours: int = 3) -> list:
    """Ten tasks an hour; failures (exit 1) only in the second hour."""
    tasks, ids = store.table('task'), []
    for hour in range(hours):
        rows = [
            {'label': 'ab'[n % 2], 'status': 'done', 'exit_code': int(hour == 1 and n < 3)}
            for n in range(10)
        ]
        ids += tasks.insert(rows)
        clock.advance(hours=1)
    store.maintain()
    return ids


def test_stats_are_opt_in(store: Store) -> None:
    tasks = store.table('task')
    assert tasks.policy.stats == ('id', 'exit_code')
    assert tasks.c.exit_code.stats and not tasks.c.status.stats
    assert (
        'columns without stats (prune nothing): status'
        in tasks.plan(tasks.c.status == 'done').explain()
    )


def test_insert_mints_increasing_ids(store: Store, clock: Clock) -> None:
    ids = store.table('task').insert({'label': 'a', 'status': 'q'} for _ in range(100))
    assert ids == sorted(ids) and len(set(ids)) == 100  # one millisecond of the stopped clock


def test_a_supplied_id_must_be_near_now(store: Store, clock: Clock) -> None:
    tasks = store.table('task')
    near = new_id(clock() - timedelta(minutes=4))
    assert tasks.insert([{'id': near, 'label': 'a', 'status': 'q'}]) == [near]
    far = new_id(clock() - timedelta(minutes=6))
    with pytest.raises(IdRangeError):
        tasks.insert([{'label': 'a', 'status': 'q'}, {'id': far, 'label': 'a', 'status': 'q'}])
    assert sum(n for (n,) in tasks.plan().query('SELECT count(*) FROM task WHERE {where}')) == 1
    tasks.set_policy(id_tolerance='1h')
    tasks.insert([{'id': far, 'label': 'a', 'status': 'q'}])


def test_templates_need_where_and_named_parameters(store: Store, clock: Clock) -> None:
    fill(store, clock)
    plan = store.table('task').plan(Col('exit_code') > 0)
    with pytest.raises(ValueError, match='must contain'):
        list(plan.query('SELECT * FROM task'))
    with pytest.raises(ValueError, match='named parameters'):
        list(plan.query('SELECT * FROM task WHERE {where} AND status = ?'))
    rows = list(plan.query('SELECT id FROM task WHERE {where} AND status = :s', {'s': 'done'}))
    assert len(rows) == 3


def test_pruning_and_verify(store: Store, clock: Clock) -> None:
    fill(store, clock)
    tasks = store.table('task')
    failed = tasks.plan(tasks.c.exit_code > 0)
    assert failed.pruned == 2  # the first and third hour hold no failures
    assert failed.verify('SELECT id FROM task WHERE {where}') == 3
    # The table's bare name is the plan's view: a template that ORs its own condition still
    # reads only the plan's rows. Named in main, the table is every row: verify catches that.
    assert failed.verify("SELECT id FROM task WHERE {where} OR status = 'done'") == 3
    with pytest.raises(PlanMismatchError):
        failed.verify("SELECT id FROM main.task WHERE {where} OR status = 'done'")


def test_test_mode_reads_every_chunk(tmp_path, clock: Clock, monkeypatch) -> None:
    monkeypatch.setenv('HYPERSQLITE_TEST_MODE', '1')
    with Store(tmp_path / 'site', clock=clock) as store:
        store.index.executescript(SCHEMA)
        store.table('task').make_hyper('@hourly', stats=['exit_code'], grace='0s')
        fill(store, clock)
        tasks = store.table('task')
        assert store.test_mode and tasks.plan(tasks.c.exit_code > 0).pruned == 0


def test_latest_with_overlapping_chunks(store: Store, clock: Clock) -> None:
    ids = fill(store, clock)
    tasks = store.table('task')
    late = new_id(clock() - timedelta(minutes=2))  # routed by arrival into the active chunk
    tasks.insert([{'id': late, 'label': 'a', 'status': 'late'}])
    newest = tasks.plan().latest(3, 'SELECT id FROM task WHERE {where} ORDER BY id DESC')
    assert [row[0] for row in newest] == sorted([*(i.bytes for i in ids), late.bytes])[:-4:-1]


def test_update_many_finds_every_id_first(store: Store, clock: Clock) -> None:
    ids = fill(store, clock)
    tasks = store.table('task')
    with pytest.raises(KeyError):
        for conn, _hits in tasks.update_many([ids[0], new_id(clock())]):
            conn.execute("UPDATE task SET status = 'x'")
    for conn, hits in tasks.update_many(ids[::7]):
        conn.executemany("UPDATE task SET status = 'x' WHERE id = ?", [(h,) for h in hits])
    found = tasks.plan().query("SELECT count(*) FROM task WHERE {where} AND status = 'x'")
    assert sum(n for (n,) in found) == len(ids[::7])


def test_update_many_refuses_an_insert_and_a_key_change_as_update_does(
    store: Store, clock: Clock
) -> None:
    """update_many changes rows in place, as update() does: on an active chunk and on a sealed
    one, an insert and a key change raise update's own error, and the chunk keeps its rows."""
    ids = fill(store, clock)
    tasks = store.table('task')
    (late,) = tasks.insert([{'label': 'a', 'status': 'done', 'exit_code': 0}])

    def state(row_id: Any) -> str:  # the state of the chunk that holds the row
        for ref in tasks.plan(Col('id') == row_id):
            with ref as conn:
                if conn.execute('SELECT 1 FROM task WHERE id = ?', (row_id.bytes,)).fetchone():
                    return ref.state
        raise KeyError(row_id)

    assert (state(ids[0]), state(late)) == ('sealed', 'active')
    moved = new_id(clock())
    statements = {
        'key': ('UPDATE task SET id = ? WHERE id = ?', lambda row: (moved.bytes, row)),
        'insert': (
            'INSERT INTO task SELECT ?, label, status, exit_code FROM task WHERE id = ?',
            lambda row: (moved.bytes, row),
        ),
    }
    before = sorted(tasks.plan().query('SELECT id FROM task WHERE {where}'))
    for row_id in (ids[0], late):  # a sealed chunk's row, the active chunk's row
        for sql, params in statements.values():
            with pytest.raises(HyperError) as by_update, tasks.update(row_id) as conn:
                conn.execute(sql, params(row_id.bytes))
            with pytest.raises(HyperError) as by_many:
                for conn, hits in tasks.update_many([row_id]):
                    conn.execute(sql, params(hits[0]))
            assert str(by_many.value) == str(by_update.value)
            assert 'cannot insert rows or change a key' in str(by_many.value)
            with pytest.raises(HyperError) as by_cursor:  # a cursor the caller makes
                for conn, hits in tasks.update_many([row_id]):
                    conn.cursor().execute(sql, params(hits[0]))
            assert str(by_cursor.value) == str(by_update.value)
    assert sorted(tasks.plan().query('SELECT id FROM task WHERE {where}')) == before


def test_ordinary_tables_are_plain(store: Store) -> None:
    labels = store.table('label')
    assert not labels.is_hyper and labels.key == 'name' and len(labels.plan()) == 1
    with labels.update('a') as conn:
        conn.execute("UPDATE label SET note = 'changed' WHERE name = 'a'")
    assert list(labels.plan().query("SELECT note FROM label WHERE {where} AND name = 'a'")) == [
        ('changed',)
    ]


@pytest.mark.parametrize(
    'sql',
    [
        "UPDATE task SET status = 'x'",
        'DELETE FROM task',
        "INSERT INTO task (id, state, created) VALUES (x'00', 'active', '')",
        'DROP TABLE task',
        'ALTER TABLE task RENAME TO other',
        'CREATE INDEX t_state ON task (state)',
        'CREATE TRIGGER t AFTER UPDATE ON task BEGIN SELECT 1; END',
        'DELETE FROM _hyper',
        'UPDATE _claim SET pid = 0',
        'DROP TABLE _deferred',
        'DELETE FROM _member',
        'PRAGMA writable_schema = ON',  # would let SQL rename a library table away
        'PRAGMA writable_schema',
    ],
)
def test_writes_to_bookkeeping_are_refused(store: Store, sql: str) -> None:
    with pytest.raises(sqlite3.DatabaseError, match='not authorized'):
        store.index.execute(sql)


def test_reads_of_bookkeeping_and_ordinary_writes_are_allowed(store: Store) -> None:
    assert store.index.execute("SELECT count(*) FROM task WHERE state = 'active'").fetchone() == (
        1,
    )
    assert store.index.execute('SELECT name FROM _hyper').fetchall() == [('task',)]
    store.index.execute("UPDATE label SET note = 'n' WHERE name = 'b'")
    store.index.execute('CREATE TABLE extra (x INTEGER) STRICT')
    store.index.execute('DROP TABLE extra')


def test_duckdb_over_a_plan_and_an_ordinary_table(store: Store, clock: Clock) -> None:
    fill(store, clock)
    tasks = store.table('task')
    with store.duckdb(tasks.plan(tasks.c.exit_code > 0), store.table('label')) as duck:
        found = duck.execute(
            'SELECT note, count(*) FROM task JOIN label ON label.name = task.label '
            'GROUP BY note ORDER BY note NULLS LAST'
        ).fetchall()
    assert found == [('first', 2), (None, 1)]


def test_describe(store: Store, clock: Clock) -> None:
    fill(store, clock)
    text = describe(store.info())
    assert 'label: ordinary, 2 rows' in text and 'stats on id, exit_code' in text


# ---------------------------------------------------------------- review fixes


def test_latest_of_none_is_empty(store: Store) -> None:
    task = store.table('task')
    task.insert([{'label': 'a', 'status': 'queued'}])
    template = 'SELECT id FROM task WHERE {where} ORDER BY id DESC LIMIT :n'
    assert task.plan().latest(0, template, {'n': 0}) == []
    with pytest.raises(ValueError):
        task.plan().latest(-1, template, {'n': 1})


def test_an_attached_copy_of_the_index_is_guarded_too(store: Store, tmp_path) -> None:
    store.index.execute('ATTACH DATABASE ? AS copy', (str(store.path / 'index.db'),))
    for sql in ('DELETE FROM copy.task', 'DELETE FROM copy."_claim"', 'DROP TABLE copy."_hyper"'):
        with pytest.raises(sqlite3.DatabaseError):
            store.index.execute(sql)
    store.index.execute('DETACH DATABASE copy')
    store.index.execute('ATTACH DATABASE ? AS other', (str(tmp_path / 'other.db'),))
    store.index.execute('CREATE TABLE other.notes (x)')
    store.index.execute('INSERT INTO other.notes VALUES (1)')
    store.index.execute('DETACH DATABASE other')


def test_each_thread_writes_through_its_own_writer(store: Store) -> None:
    task = store.table('task')
    writers, errors = [], []

    def work() -> None:
        try:
            writers.append(task._writer_for())
            for _ in range(20):
                task.insert([{'label': 'a', 'status': 'queued'}])
        except Exception as error:  # noqa: BLE001 - collected for the assertion
            errors.append(error)

    threads = [threading.Thread(target=work) for _ in range(4)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert errors == [] and len({id(w) for w in writers}) == 4
    counted = list(task.plan().query('SELECT count(*) FROM task WHERE {where}'))
    assert sum(n for (n,) in counted) == 80
