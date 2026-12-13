# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""The typed surface: reads and writes against an oracle, the thread rule, routing by rows,
DuckDB's thread cap, connections, the integer-overflow rerun, bulk sets that stop and resume,
and startswith."""

import gc
import random
import threading
import uuid
from collections.abc import Iterator
from dataclasses import replace
from datetime import UTC, datetime, timedelta, timezone
from pathlib import Path

import pytest
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st
from world import Clock, Host, StatusStats, Task, World, build, oracle_insert, task_row

from hypersqlite import (
    Col,
    Hyper,
    Key,
    Stat,
    Store,
    Table,
    avg,
    count,
    id_floor,
    max,
    min,
    planner,
    sum,
)
from hypersqlite.duck import DuckSession
from hypersqlite.execute import Executor, Fragment
from hypersqlite.expr import after_prefix
from hypersqlite.replica import duckdb_connect


@pytest.fixture
def world(tmp_path: Path) -> Iterator[World]:
    made = build(tmp_path, hours=4, per_hour=40)
    yield made
    made.close()


def oracle_ids(world: World, sql: str, params: tuple = ()) -> list[uuid.UUID]:
    return [uuid.UUID(bytes=row[0]) for row in world.oracle.execute(sql, params)]


# ---------------------------------------------------------------- reads against the oracle


def test_rows_ordered_newest_and_first_agree(world: World) -> None:
    db = world.db
    failed = Task.where(Task.status == 'failed')
    want = oracle_ids(world, "SELECT id FROM task WHERE status = 'failed' ORDER BY id")
    assert [t.id for t in db.all(failed.order(Task.id))] == want
    assert sorted(t.id for t in db.all(failed)) == want
    assert [t.id for t in db.all(failed.newest(7))] == want[::-1][:7]
    assert [t.id for t in db.all(failed.oldest(3))] == want[:3]
    first = db.first(failed.order(Task.id))
    assert first is not None and first.id == want[0]
    assert db.first(Task.where(Task.status == 'no such status')) is None
    assert db.get(Task, want[0]) == first
    assert db.get(Task, uuid.UUID(int=5)) is None
    assert db.get(Host, 'n01') == Host(name='n01', rack='r2', cores=64)


def test_aggregates_agree_on_both_routes(world: World) -> None:
    db = world.db
    query = (
        Task.where(Task.id.since('2h'))
        .group(Task.status)
        .agg(n=count(), mean=avg(Task.duration))
        .into(StatusStats)
    )
    floor = id_floor(world.clock.now - timedelta(hours=2)).bytes
    want = world.oracle.execute(
        'SELECT status, count(*), avg(duration) FROM task WHERE id >= ? GROUP BY status '
        'ORDER BY status',
        (floor,),
    ).fetchall()
    for engine in ('sqlite', 'duckdb'):
        got = db.all(query, engine=engine)
        assert [(r.status, r.n) for r in got] == [(s, n) for s, n, _ in want]
        assert all(
            abs((r.mean or 0) - (m or 0)) < 1e-9 for r, (_, _, m) in zip(got, want, strict=True)
        )
    whole = db.all(Task.where().agg(n=count(), low=min(Task.duration), high=max(Task.duration)))
    assert whole == [
        dict(zip(('n', 'low', 'high'), world.oracle.execute(
            'SELECT count(*), min(duration), max(duration) FROM task'
        ).fetchone(), strict=True))
    ]  # fmt: skip


def test_first_stops_at_the_first_chunk_with_a_row(world: World) -> None:
    db = world.db
    before = db.executor.fragments_run
    assert db.first(Task.where()) is not None
    assert db.executor.fragments_run - before == 1


# ---------------------------------------------------------------- the thread rule


def test_only_partial_aggregates_use_the_pool(world: World) -> None:
    db = world.db
    seen: set[str] = set()
    fetch = db.executor.fetch

    def recording(fragment, **kwargs):  # type: ignore[no-untyped-def]
        seen.add(threading.current_thread().name)
        return fetch(fragment, **kwargs)

    db.executor.fetch = recording  # type: ignore[method-assign]
    db.executor.parallel_rows = 10  # the world's chunks hold 40 rows each
    db.all(Task.where(Task.status == 'failed').order(Task.id))
    db.all(Task.where(Task.status == 'failed').newest(5))
    db.get(Task, db.all(Task.where().oldest(1))[0].id)
    assert seen == {threading.current_thread().name}
    assert db.executor._pool is None
    planned = db.plan(Task.where().agg(n=count()))
    assert len(planned.fragments) >= 2
    assert planned.schedule == f'pool of {db.executor.workers}'
    db.all(Task.where().agg(n=count()))
    assert any(name.startswith('hsq-partial') for name in seen)


def test_small_chunks_stay_in_the_calling_thread(tmp_path: Path) -> None:
    made = build(tmp_path, hours=2, per_hour=10)
    try:
        assert made.db.executor.parallel_rows == 10_000
        assert made.db.plan(Task.where().agg(n=count())).schedule == 'in order'
        made.db.all(Task.where().agg(n=count()))
        assert made.db.executor._pool is None
    finally:
        made.close()


def test_the_pool_triggers_on_rows_per_chunk() -> None:
    ex = Executor(4, parallel_rows=10_000)

    def frags(*rows: int | None) -> list[Fragment]:
        return [Fragment(None, Path('x'), '', rows=n) for n in rows]

    assert not ex.parallel(frags(50_000))  # one chunk
    assert ex.parallel(frags(10_000, 10_000))
    assert not ex.parallel(frags(10_000, 9_998))  # averaging under the trigger
    assert ex.parallel(frags(15_000, 5_000, None))  # a live chunk does not count in the average
    assert not ex.parallel(frags(None, None))  # live chunks alone: unknown, in order
    assert not Executor(1, parallel_rows=1).parallel(frags(10, 10))


# ---------------------------------------------------------------- routing and DuckDB's threads


def _sealed_only(world: World, monkeypatch: pytest.MonkeyPatch) -> None:
    """Plans keep sealed chunks only (a window that ends before the live chunk), with fresh
    replicas: the case the routing rule names."""
    site = world.db.engine.site
    for ref in site.plan('task').chunks:
        if ref.state == 'sealed':
            site.refresh('task', ref.id)
    plan = site.plan

    def sealed(*args, **kwargs):  # type: ignore[no-untyped-def]
        found = plan(*args, **kwargs)
        return replace(found, chunks=[c for c in found.chunks if c.state == 'sealed'])

    monkeypatch.setattr(site, 'plan', sealed)


def test_a_large_aggregate_over_fresh_replicas_routes_to_duckdb(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    db = world.db
    query = Task.where().group(Task.status).agg(n=count(), mean=avg(Task.duration))
    _sealed_only(world, monkeypatch)
    want = db.all(query, engine='sqlite')
    assert db.plan(query).route == 'sqlite'  # 160 rows: under the defaults
    db.duck_rows, db.duck_rows_per_chunk = 100, 10  # 160 rows in 4 chunks: over 140
    planned = db.plan(query)
    assert planned.route == 'duckdb'
    assert planned.routed == '160 rows in 4 fresh replicas, over 140'
    assert 'routed: 160 rows' in planned.explain()
    got = planned.run()
    assert [(r['status'], r['n']) for r in got] == [(r['status'], r['n']) for r in want]
    db.duck_rows_per_chunk = 15  # over 160: SQLite
    assert db.plan(query).route == 'sqlite'
    db.duck_rows_per_chunk = 10
    assert db.plan(query, engine='sqlite').route == 'sqlite'  # forced
    db.duck_rows = None  # off
    assert db.plan(query).route == 'sqlite'


def _rows(found: list[dict]) -> list[tuple]:
    return [(r['status'], r['n'], r['lo'], r['hi'], r['total']) for r in found]


SPLIT = (
    Task.where()
    .group(Task.status)
    .agg(
        n=count(),
        mean=avg(Task.duration),
        total=sum(Task.exit_code),
        lo=min(Task.duration),
        hi=max(Task.exit_code),
    )
)


def _oracle(world: World, where: str = '1', params: tuple = ()) -> list[tuple]:
    return world.oracle.execute(
        f'SELECT status, count(*), min(duration), max(exit_code), sum(exit_code) FROM task '
        f'WHERE {where} GROUP BY status ORDER BY status',
        params,
    ).fetchall()


@pytest.fixture
def split_world(world: World) -> World:
    """Fresh replicas on every sealed chunk, rows in the live chunk, and a store that routes
    any fresh rows (duck_rows 0)."""
    site = world.db.engine.site
    for ref in site.plan('task').chunks:
        if ref.state == 'sealed':
            site.refresh('task', ref.id)
    rng = random.Random(9)
    for _ in range(6):
        oracle_insert(world.oracle, [world.db.insert(task_row(rng))])
    world.db.duck_rows, world.db.duck_rows_per_chunk = 0, 0
    return world


def test_a_split_plan_equals_the_sqlite_plan_and_the_oracle(split_world: World) -> None:
    db = split_world.db
    planned = db.plan(SPLIT)
    assert planned.route == 'split' and planned.duck_chunks == 4 and len(planned.fragments) == 1
    assert planned.routed == '160 rows in 4 fresh replicas, over 0; 1 chunks on SQLite'
    shown = planned.explain()
    assert 'route: split' in shown and '4 fresh replicas in DuckDB, 1 on SQLite' in shown
    assert f'({db.executor.workers} threads)' in planned.schedule
    want = db.all(SPLIT, engine='sqlite')
    got = planned.run()
    assert _rows(got) == _rows(want) == _oracle(split_world)
    for g, w in zip(got, want, strict=True):
        assert g['mean'] == (None if w['mean'] is None else pytest.approx(w['mean'], rel=1e-12))
    assert db.all(Task.where().agg(n=count())) == [{'n': 166}]
    assert db.plan(SPLIT, engine='sqlite').route == 'sqlite'
    assert db.plan(Task.where().join(Host).agg(n=count())).route == 'sqlite'  # a join stays
    db.duck_rows = None
    assert db.plan(SPLIT).route == 'sqlite'
    db.duck_rows, db.duck_rows_per_chunk = 100, 20  # 160 rows in 4: under 180
    assert db.plan(SPLIT).route == 'sqlite'


def test_a_split_plan_with_a_stale_replica_and_a_dirty_chunk(split_world: World) -> None:
    db, site = split_world.db, split_world.db.engine.site
    sealed = [ref for ref in site.plan('task').chunks if ref.state == 'sealed']
    oldest = db.all(Task.where(Task.id < uuid.UUID(bytes=sealed[1].key_min)).oldest(1))[0]
    db.set(Task, oldest.id, exit_code=7)  # a write cycle: the oldest chunk's replica is stale
    split_world.oracle.execute('UPDATE task SET exit_code = 7 WHERE id = ?', (oldest.id.bytes,))
    planned = db.plan(SPLIT)
    assert (planned.route, planned.duck_chunks, len(planned.fragments)) == ('split', 3, 2)
    assert _rows(planned.run()) == _rows(db.all(SPLIT, engine='sqlite')) == _oracle(split_world)
    inside = db.all(Task.where(Task.id >= uuid.UUID(bytes=sealed[2].key_min)).oldest(1))[0]
    with site.update('task', inside.id) as conn:  # held open: that chunk is dirty
        conn.execute('UPDATE task SET exit_code = 99 WHERE id = ?', (inside.id.bytes,))
        planned = db.plan(SPLIT)
        assert (planned.route, planned.duck_chunks, len(planned.fragments)) == ('split', 2, 3)
        got = planned.run()  # the uncommitted change is not read, on either part
        assert _rows(got) == _rows(db.all(SPLIT, engine='sqlite')) == _oracle(split_world)


def test_a_split_plan_carries_the_scope_and_the_role(split_world: World) -> None:
    from hypersqlite.roles import Budget, BudgetError, Role, Roles, See, Who

    db = split_world.db
    me = 'ada'
    mine = db.scoped(Task.owner == me)
    assert mine.plan(SPLIT).route == 'split'
    assert _rows(mine.all(SPLIT)) == _oracle(split_world, 'owner = ?', (me,))
    failed = SPLIT.where(Task.status == 'failed')
    assert _rows(mine.all(failed)) == _oracle(split_world, "owner = ? AND status = 'failed'", (me,))
    db.roles = Roles(
        owner=Role({Task: See(where=lambda who: Task.owner == who.sub)}),
        tight=Role({Task: See()}, budget=Budget(chunks=4)),
    )
    view = db.as_role('owner', Who(iss='tasks', sub=me))
    assert not hasattr(view.plan(SPLIT), 'route')  # its scope hides rows: no route shown
    assert _rows(view.all(SPLIT)) == _oracle(split_world, 'owner = ?', (me,))
    with pytest.raises(BudgetError, match='keeps 5 chunks'):  # both parts are counted
        db.as_role('tight', Who(iss='tasks', sub=me)).all(SPLIT)


def test_a_split_plan_without_an_exact_duckdb_filter_reads_all_on_sqlite(
    split_world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    from hypersqlite.errors import NotExactError

    class Refusing:
        def __init__(self, *args, **kwargs):  # type: ignore[no-untyped-def]
            raise NotExactError('no exact filter')

    want = split_world.db.all(SPLIT, engine='sqlite')
    monkeypatch.setattr(planner, 'DuckSession', Refusing)
    planned = split_world.db.plan(SPLIT)
    assert planned.route == 'split' and _rows(planned.run()) == _rows(want)


def test_an_infinite_condition_keeps_a_split_plan_on_sqlite(split_world: World) -> None:
    db = split_world.db
    for bound in (float('inf'), float('-inf')):
        query = SPLIT.where(Task.duration < bound)
        planned = db.plan(query)  # no exact DuckDB form for an infinite bound
        assert planned.route == 'sqlite' and 'split' not in planned.explain()
        assert _rows(planned.run()) == _oracle(split_world, 'duration < ?', (bound,))


def test_a_chunk_dropped_after_the_plan_reads_the_rest_on_sqlite(split_world: World) -> None:
    from hypersqlite.ids import id_floor, id_time

    db, site, clock = split_world.db, split_world.db.engine.site, split_world.clock
    planned = db.plan(SPLIT)
    assert planned.route == 'split'
    sealed = [ref for ref in site.plan('task').chunks if ref.state == 'sealed']
    assert sealed[1].key_min is not None
    when = id_time(sealed[1].key_min)
    site.drop_before('task', when)  # the oldest chunk leaves the index; its files wait out grace
    split_world.oracle.execute('DELETE FROM task WHERE id < ?', (id_floor(when).bytes,))
    assert _rows(planned.run()) == _oracle(split_world)  # re-planned: the chunks kept now
    clock.advance(hours=2)
    site.maintain('task')  # grace has passed: the files are gone
    assert _rows(planned.run()) == _oracle(split_world)


def test_float_sums_with_infinities_agree_across_the_split(split_world: World) -> None:
    db, site = split_world.db, split_world.db.engine.site
    query = Task.where().group(Task.status).agg(total=sum(Task.duration), mean=avg(Task.duration))
    sealed = [ref for ref in site.plan('task').chunks if ref.state == 'sealed']
    rows = {
        ref.id: db.all(Task.where(Task.id >= uuid.UUID(bytes=ref.key_min)).oldest(2))
        for ref in sealed[:2]
    }
    live = db.all(Task.where().newest(1))[0]
    marks = [  # inf and -inf in one replica, inf in another, -inf in the live chunk
        (rows[sealed[0].id][0], float('inf')),
        (rows[sealed[0].id][1], float('-inf')),
        (rows[sealed[1].id][0], float('inf')),
        (live, float('-inf')),
    ]
    for task, value in marks:
        db.set(Task, task.id, duration=value)
        split_world.oracle.execute(
            'UPDATE task SET duration = ? WHERE id = ?', (value, task.id.bytes)
        )
    for ref in sealed[:2]:
        site.refresh('task', ref.id)
    planned = db.plan(query)
    assert planned.route == 'split'
    want = split_world.oracle.execute(
        'SELECT status, sum(duration), avg(duration) FROM task GROUP BY status ORDER BY status'
    ).fetchall()
    for found in (planned.run(), db.all(query, engine='sqlite')):
        got = [(r['status'], r['total'], r['mean']) for r in found]
        assert len(got) == len(want)
        for g, w in zip(got, want, strict=True):
            assert g[0] == w[0] and (g[1] is None) == (w[1] is None)
            assert (g[2] is None) == (w[2] is None)
            if w[1] is not None:
                assert g[1] == pytest.approx(w[1], rel=1e-12)


def test_min_max_and_groups_of_a_uuid_key_come_back_as_uuids(split_world: World) -> None:
    db = split_world.db
    query = Task.where().agg(lo=min(Task.id), hi=max(Task.id))
    first, last = db.all(Task.where().oldest(1))[0].id, db.all(Task.where().newest(1))[0].id
    for engine in ('auto', 'sqlite', 'duckdb'):
        found = db.all(query) if engine == 'auto' else db.all(query, engine=engine)
        assert found == [{'lo': first, 'hi': last}], engine
    assert db.plan(query).route == 'split'


def test_replica_builds_run_under_the_store_thread_maximum(world: World) -> None:
    site = world.db.engine.site
    assert site.duckdb_threads == world.db.executor.workers
    row = site._duckdb().execute("SELECT current_setting('threads')").fetchone()
    assert row == (world.db.executor.workers,)


def test_duckdb_runs_under_the_store_thread_maximum(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    with duckdb_connect(threads=2) as conn:
        assert conn.execute("SELECT current_setting('threads')").fetchone() == (2,)
    with pytest.raises(ValueError):
        duckdb_connect(threads=0)
    seen: list[int] = []

    class Recording(DuckSession):
        def __init__(self, *args, **kwargs):  # type: ignore[no-untyped-def]
            super().__init__(*args, **kwargs)
            row = self.connection.execute("SELECT current_setting('threads')").fetchone()
            assert row is not None
            seen.append(row[0])

    monkeypatch.setattr(planner, 'DuckSession', Recording)
    world.db.executor.workers = 3
    planned = world.db.plan(Task.where().agg(n=count()), engine='duckdb')
    assert planned.schedule == 'one statement, 3 threads'
    planned.run()
    assert seen == [3]


def test_read_connections_are_bounded_and_close_with_their_thread(tmp_path: Path) -> None:
    clock = Clock()
    with Store(tmp_path / 'site', Task, clock=clock, connections=2) as db:
        for _ in range(5):
            db.insert(Task(owner='ada', status='queued'))
            clock.advance(hours=1)
        db.engine.maintain()
        assert len(db.all(Task.where())) == 5
        assert db.executor.open_connections() == 2
        held = list(db.executor._entries().values())
        assert len(db.all(Task.where())) == 5  # a plan past the bound reopens nothing held
        assert list(db.executor._entries().values()) == held

        def read() -> None:
            db.all(Task.where())

        before = len(db.executor._readers)
        worker = threading.Thread(target=read)
        worker.start()
        worker.join()
        del worker
        gc.collect()
        assert len(db.executor._readers) == before


# ---------------------------------------------------------------- writes


def test_set_by_key_both_forms(world: World) -> None:
    db = world.db
    key = db.all(Task.where().oldest(1))[0].id
    row = db.set(Task, key, status='completed', exit_code=0)
    assert row is not None and (row.status, row.exit_code) == ('completed', 0)
    assert db.set(Task, key, Task.status.to('completed'), Task.exit_code.to(0)) == row
    assert db.get(Task, key) == row
    assert db.set(Task, uuid.UUID(int=5), status='x') is None
    with pytest.raises(TypeError, match='key'):
        db.set(Task, key, id=uuid.uuid4())
    with pytest.raises(TypeError, match='no column'):
        db.set(Task, key, colour='red')
    with pytest.raises(TypeError, match='INTEGER'):
        db.set(Task, key, exit_code='0')


def test_set_where_stops_at_the_first_failure_and_resumes(world: World, monkeypatch) -> None:
    db = world.db
    query = Task.where(Task.status == 'queued')
    want = len(db.all(query))
    write_chunk = db.engine.site.write_chunk
    calls = {'n': 0}

    def failing(*args, **kwargs):  # type: ignore[no-untyped-def]
        calls['n'] += 1
        if calls['n'] == 2:
            raise OSError('disk full (injected)')
        return write_chunk(*args, **kwargs)

    monkeypatch.setattr(db.engine.site, 'write_chunk', failing)
    report = db.set_where(query, status='cancelled')
    assert not report.complete and len(report.chunks) == 1
    assert 'disk full' in next(iter(report.failed.values()))
    assert 0 < len(db.all(query)) < want
    monkeypatch.setattr(db.engine.site, 'write_chunk', write_chunk)
    again = db.set_where(query, status='cancelled')
    assert again.complete and again.rows == want - report.rows
    assert db.all(query) == []
    assert len(db.all(Task.where(Task.status == 'cancelled'))) == want


class Big(Hyper, rotate='@hourly', grace='0s'):
    n: Stat[int]
    label: Col[str]


def test_an_integer_sum_that_overflows_reruns_in_duckdb(tmp_path: Path) -> None:
    with Store(tmp_path / 'site', Big, clock=Clock()) as db:
        db.insert_many([Big(n=2**62, label='a'), Big(n=2**62, label='a'), Big(n=5, label='b')])
        rows = db.all(Big.where().group(Big.label).agg(total=sum(Big.n)))
        assert rows == [{'label': 'a', 'total': 2**63}, {'label': 'b', 'total': 5}]


# ---------------------------------------------------------------- startswith


def test_after_prefix() -> None:
    assert after_prefix('ab') == 'ac'
    assert after_prefix('a\U0010ffff') == 'b'
    assert after_prefix('\U0010ffff\U0010ffff') is None
    assert after_prefix('퟿') == ''  # past the surrogates
    assert after_prefix('é') == 'ê'


def test_startswith_is_a_range_and_refuses_other_columns() -> None:
    assert str(Task.args.startswith('--').pred) == "(args >= '--' AND args < '-.')"
    assert str(Task.args.startswith('').pred) == 'args IS NOT NULL'
    with pytest.raises(TypeError, match='not text'):
        Task.exit_code.startswith('1')  # type: ignore[misc]


class Note(Hyper, rotate='@hourly', grace='0s'):
    text: Stat[str]


TEXT = st.text(alphabet=['a', 'b', 'z', 'é', '￿', '\U0010ffff', '0', ' '], max_size=4)


@pytest.fixture(scope='module')
def notes(tmp_path_factory: pytest.TempPathFactory) -> Iterator[tuple[Store, list[str]]]:
    rng = random.Random(7)
    alphabet = ['a', 'b', 'z', 'é', '￿', '\U0010ffff', '0', ' ']
    values = [''.join(rng.choices(alphabet, k=rng.randint(0, 4))) for _ in range(240)]
    clock = Clock()
    db = Store(tmp_path_factory.mktemp('notes') / 'site', Note, clock=clock)
    for hour in range(4):
        db.insert_many([Note(text=v) for v in values[hour * 60 : (hour + 1) * 60]])
        clock.advance(hours=1)
    db.engine.maintain()
    yield db, values
    db.close()


@given(prefix=TEXT)
@settings(
    max_examples=60, deadline=None, suppress_health_check=[HealthCheck.function_scoped_fixture]
)
def test_startswith_agrees_on_both_routes(notes: tuple[Store, list[str]], prefix: str) -> None:
    db, values = notes
    want = sorted(v for v in values if v.startswith(prefix))
    query = Note.where(Note.text.startswith(prefix))
    assert sorted(n.text for n in db.all(query)) == want
    assert sorted(n.text for n in db.all(query, engine='duckdb')) == want
    negated = Note.where(~Note.text.startswith(prefix))
    assert sorted(n.text for n in db.all(negated)) == sorted(
        v for v in values if not v.startswith(prefix)
    )


class Event(Table):
    name: Key[str]
    at: Stat[datetime]


def test_datetime_conditions_match_the_stored_text(tmp_path: Path) -> None:
    eight = datetime(2026, 3, 2, 8, 0, tzinfo=UTC)
    with Store(tmp_path / 'site', Event) as db:
        db.insert_many([Event(name='a', at=eight), Event(name='b', at=eight + timedelta(hours=1))])
        same_instant = eight.astimezone(timezone(timedelta(hours=-5)))  # 03:00-05:00
        for when in (eight, same_instant):
            assert [e.name for e in db.all(Event.where(Event.at == when))] == ['a']
            assert [e.name for e in db.all(Event.where(Event.at <= when))] == ['a']
            assert [e.name for e in db.all(Event.where(Event.at > when))] == ['b']
        mine = db.scoped(Event.at <= eight)
        made = mine.insert(Event(name='c', at=same_instant))  # in scope, so readable
        assert mine.get(Event, made.name) is not None


def test_ordinary_table_writes_from_many_threads(world: World) -> None:
    errors: list[BaseException] = []

    def work(n: int) -> None:
        try:
            for i in range(40):
                world.db.insert(Host(name=f't{n}-{i}', rack='r9', cores=1))
                world.db.set(Host, f't{n}-{i}', cores=2)
        except BaseException as error:  # noqa: BLE001 - collected for the assert
            errors.append(error)

    threads = [threading.Thread(target=work, args=(n,)) for n in range(6)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=60)
    assert not errors
    found = world.db.all(Host.where(Host.rack == 'r9'))
    assert len(found) == 240 and {h.cores for h in found} == {2}
