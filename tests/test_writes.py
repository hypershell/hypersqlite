# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""The write grid: a bare name acts on one row, `_many` on a collection handed over, `_where` on
the rows a condition matches. Each is checked against the oracle on hyper and ordinary tables."""

import asyncio
import sqlite3
import uuid
from collections.abc import Iterator
from contextlib import closing
from pathlib import Path
from typing import Any

import pytest
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st
from world import HOSTS, Host, Task, World, build, oracle_insert

from hypersqlite import MINT, count
from hypersqlite import sum as total_of
from hypersqlite.chunk import chunk_uri
from hypersqlite.errors import ScopeError
from hypersqlite.ids import new_id
from hypersqlite.roles import Role, Roles, See, Who


@pytest.fixture
def world(tmp_path: Path) -> Iterator[World]:
    made = build(tmp_path, hours=4, per_hour=20)
    yield made
    made.close()


def _count(world: World, table: str) -> int:
    return world.oracle.execute(f'SELECT count(*) FROM {table}').fetchone()[0]


# ---------------------------------------------------------------- insert and insert_many


def test_insert_takes_one_row(world: World) -> None:
    db = world.db
    one = db.insert(Task(owner='ada', status='queued'))
    assert one.id != MINT and db.get(Task, one.id) == one
    built = db.insert(Task, {'owner': 'ada', 'status': 'queued'})
    assert built.owner == 'ada' and built.id != MINT
    host = db.insert(Host(name='n99', rack='r9', cores=2))
    assert db.get(Host, 'n99') == host
    for wrong in (
        lambda: db.insert([Task(owner='ada', status='queued')]),  # type: ignore[call-overload]
        lambda: db.insert(Task, [{'owner': 'ada', 'status': 'queued'}]),  # type: ignore[call-overload]
        lambda: db.insert((Task(owner='ada', status='queued'),)),  # type: ignore[call-overload]
    ):
        with pytest.raises(TypeError, match='use insert_many'):
            wrong()


def test_insert_many_is_one_transaction_and_keeps_order(world: World) -> None:
    db = world.db
    before = len(db.all(Task.where()))
    assert db.insert_many([]) == [] and db.insert_many(Task, []) == []
    rows = [Task(owner='ada', status=s) for s in ('queued', 'running', 'failed')]
    made = db.insert_many(rows)
    assert [m.status for m in made] == ['queued', 'running', 'failed']
    assert len({m.id for m in made}) == 3 and all(m.id != MINT for m in made)
    oracle_insert(world.oracle, made)
    built = db.insert_many(
        Task, [{'owner': 'grace', 'status': 'queued'}, {'owner': 'alan', 'status': 'queued'}]
    )
    assert [b.owner for b in built] == ['grace', 'alan']
    oracle_insert(world.oracle, built)
    with pytest.raises(TypeError, match='its id is always minted'):
        db.insert_many(
            [Task(owner='ada', status='queued'), Task(id=new_id(), owner='ada', status='x')]
        )
    assert len(db.all(Task.where())) == before + 5 == _count(world, 'task')  # nothing kept
    with pytest.raises(TypeError, match='one row: insert'):
        db.insert_many(Task(owner='ada', status='queued'))  # type: ignore[call-overload]
    with pytest.raises(TypeError, match='one model per call'):
        db.insert_many([Task(owner='ada', status='queued'), Host(name='x', rack='r', cores=1)])


def test_insert_many_on_a_scoped_store_a_role_and_awaited(world: World) -> None:
    db = world.db
    mine = db.scoped(Task.owner == 'ada')
    stamped = mine.insert_many(Task, [{'status': 'queued'}, {'status': 'running'}])
    assert [s.owner for s in stamped] == ['ada', 'ada']
    with pytest.raises(ScopeError):
        mine.insert_many([Task(owner='ada', status='q'), Task(owner='grace', status='q')])
    db.roles = Roles(
        owner=Role({Task: See(where=lambda who: Task.owner == who.sub, insert={Task.status})})
    )
    view = db.as_role('owner', Who(iss='tasks', sub='grace'))
    assert view.insert(Task, {'status': 'queued'}).owner == 'grace'
    assert [r.owner for r in view.insert_many(Task, [{'status': 'a'}, {'status': 'b'}])] == [
        'grace',
        'grace',
    ]
    assert view.insert_many(Task, []) == []
    with pytest.raises(TypeError, match='use insert_many'):
        view.insert(Task, [{'status': 'queued'}])
    with pytest.raises(ScopeError, match='may not give Task.owner'):
        view.insert_many(Task, [{'status': 'a'}, {'status': 'b', 'owner': 'ada'}])

    async def awaited() -> None:
        adb = db.aio
        one = await adb.insert(Task, {'owner': 'alan', 'status': 'queued'})
        many = await adb.insert_many([Task(owner='alan', status='queued') for _ in range(2)])
        assert one.owner == 'alan' and len(many) == 2

    asyncio.run(awaited())


def test_a_hyper_row_never_gives_its_id(world: World) -> None:
    """The store, a scoped store, a role and the awaitable store refuse a given id on a hyper
    row before anything is written, and a batch with one whole; the engine keeps its tolerance."""
    db = world.db
    db.roles = Roles(
        owner=Role({Task: See(where=lambda who: Task.owner == who.sub, insert={Task.status})}),
        # a scope on the key alone may be granted the key: the store refuses it all the same
        recent=Role(
            {Task: See(where=Task.id.since('3h'), insert={Task.id, Task.owner, Task.status})}
        ),
    )
    taken = db.all(Task.where().limit(1))[0].id
    offered = [new_id(world.clock()), taken]  # a fresh id, and one a row already holds
    before = _count(world, 'task')
    stores: list[Any] = [db, db.scoped(Task.owner == 'ada')]
    for store in stores:
        for key in offered:
            with pytest.raises(TypeError, match='its id is always minted'):
                store.insert(Task(id=key, owner='ada', status='queued'))
            with pytest.raises(TypeError, match='its id is always minted'):
                store.insert(Task, {'id': key, 'owner': 'ada', 'status': 'queued'})
            with pytest.raises(TypeError, match='its id is always minted'):
                store.insert_many(
                    Task,
                    [{'owner': 'ada', 'status': 'q'}, {'id': key, 'owner': 'ada', 'status': 'q'}],
                )
    view = db.as_role('owner', Who(iss='tasks', sub='ada'))
    for key in offered:
        with pytest.raises(ScopeError, match='may not give Task.id'):
            view.insert(Task, {'id': key, 'status': 'queued'})
    granted = db.as_role('recent', Who(iss='tasks', sub='ada'))
    for key in offered:
        with pytest.raises(TypeError, match='its id is always minted'):
            granted.insert(Task, {'id': key, 'owner': 'ada', 'status': 'queued'})
        with pytest.raises(TypeError, match='its id is always minted'):
            granted.insert_many(
                Task,
                [{'owner': 'ada', 'status': 'q'}, {'id': key, 'owner': 'ada', 'status': 'q'}],
            )

    async def awaited() -> None:
        for key in offered:
            with pytest.raises(TypeError, match='its id is always minted'):
                await db.aio.insert(Task(id=key, owner='ada', status='queued'))
            with pytest.raises(TypeError, match='its id is always minted'):
                await db.aio.insert_many(
                    [Task(owner='ada', status='q'), Task(id=key, owner='ada', status='q')]
                )

    asyncio.run(awaited())
    assert _count(world, 'task') == before and len(db.all(Task.where())) == before  # nothing kept
    assert [t.id for t in db.all(Task.where(Task.id == taken))] == [taken]  # still one row
    # the engine below keeps its tolerance: the store hands it ids it minted itself
    near = new_id(world.clock())
    assert db.engine.table('task').insert(
        [{'id': near, 'owner': 'ada', 'status': 'q', 'args': ''}]
    ) == [near]


def test_a_scope_on_the_key_mints_through_the_minter(world: World) -> None:
    """A store or role whose scope reads the key mints a row's id before the scope is checked:
    through the engine's minter, so ids minted in one millisecond still come out in order."""
    db = world.db
    db.roles = Roles(
        recent=Role({Task: See(where=Task.id.since('3h'), insert={Task.owner, Task.status})})
    )
    stores: list[Any] = [
        db.scoped(Task.id.since('3h')),
        db.as_role('recent', Who(iss='tasks', sub='ada')),
    ]
    for store in stores:  # the clock stands still: every id in one millisecond
        made = [store.insert(Task, {'owner': 'ada', 'status': 'q'}).id for _ in range(50)]
        assert made == sorted(made)


# ---------------------------------------------------------------- set_many and the deletes


def _rows(world: World) -> list[tuple]:
    """Every task row, as the store reads it; checked against the oracle."""
    found = sorted(
        (t.id.bytes, t.owner, t.status, t.exit_code, t.duration) for t in world.db.all(Task.where())
    )
    want = world.oracle.execute(
        'SELECT id, owner, status, exit_code, duration FROM task ORDER BY id'
    ).fetchall()
    assert found == want
    return found


@pytest.fixture
def mixed(world: World) -> World:
    """Sealed chunks, a closing one (rotated, not yet sealed), and a live chunk with rows."""
    db = world.db
    first = db.insert_many([Task(owner='ada', status='queued') for _ in range(5)])
    oracle_insert(world.oracle, first)
    world.clock.advance(minutes=1)
    db.engine.site.rotate('task')  # the active chunk becomes closing
    oracle_insert(
        world.oracle, db.insert_many([Task(owner='ada', status='queued') for _ in range(5)])
    )
    assert {ref.state for ref in db.engine.site.plan('task').chunks} == {
        'sealed',
        'closing',
        'active',
    }
    return world


def _keys(world: World) -> dict[uuid.UUID, list[uuid.UUID]]:
    """Each chunk's keys, read from its file: {chunk: keys}, chunks in order."""
    site = world.db.engine.site
    out: dict[uuid.UUID, list[uuid.UUID]] = {}
    for ref in site.plan('task').chunks:
        with closing(sqlite3.connect(chunk_uri(ref.path, 'ro'), uri=True)) as conn:
            out[ref.id] = [uuid.UUID(bytes=r[0]) for r in conn.execute('SELECT id FROM task')]
    return out


def _states(world: World) -> dict[uuid.UUID, str]:
    return {ref.id: ref.state for ref in world.db.engine.site.plan('task').chunks}


def test_set_many_writes_each_row_its_own_values(mixed: World) -> None:
    db, keys, states = mixed.db, _keys(mixed), _states(mixed)
    chosen = {
        state: next(c for c, s in states.items() if s == state) for state in set(states.values())
    }
    a, b = keys[chosen['sealed']][:2]
    c = keys[chosen['closing']][0]
    d = keys[chosen['active']][0]
    absent = (
        uuid.UUID(int=a.int + 1)
        if uuid.UUID(int=a.int + 1) not in keys[chosen['sealed']]
        else uuid.uuid4()
    )
    report = db.set_many(
        Task,
        {
            d: {'status': 'done', 'exit_code': 0},
            a: {'status': 'failed', 'exit_code': 2},
            absent: {'status': 'x'},
            b: [Task.duration.to(9.5)],  # assignments, as set() takes them
            c: {'status': 'done', 'duration': 1.0},
        },
    )
    for key, sql, params in [
        (d, 'status = ?, exit_code = ?', ('done', 0)),
        (a, 'status = ?, exit_code = ?', ('failed', 2)),
        (b, 'duration = ?', (9.5,)),
        (c, 'status = ?, duration = ?', ('done', 1.0)),
    ]:
        mixed.oracle.execute(f'UPDATE task SET {sql} WHERE id = ?', (*params, key.bytes))
    assert report.rows == 4 and report.complete and report.missing == [absent]
    assert report.chunks == sorted({chosen['sealed'], chosen['closing'], chosen['active']})
    _rows(mixed)
    assert db.engine.site.plan('task').chunks[0].dirty == 0  # every claim released


def test_set_many_checks_every_row_before_writing(mixed: World) -> None:
    db = mixed.db
    some = db.all(Task.where().oldest(2))
    before = _rows(mixed)
    for bad in (
        {some[0].id: {'status': 'x'}, some[1].id: {'colour': 'red'}},  # an unknown column
        {some[0].id: {'status': 'x'}, some[1].id: {'id': uuid.uuid4()}},  # a key change
        {some[0].id: {'status': 'x'}, some[1].id: {}},  # nothing to set
        {some[0].id: 'done'},  # not a mapping or assignments
    ):
        with pytest.raises(TypeError):
            db.set_many(Task, bad)  # type: ignore[arg-type]
    assert _rows(mixed) == before
    assert db.set_many(Task, {}).rows == 0


def test_set_many_on_an_ordinary_table_is_one_transaction(world: World) -> None:
    db = world.db
    report = db.set_many(Host, {'n01': {'cores': 1}, 'n02': {'cores': 2}, 'zz': {'cores': 3}})
    assert (report.rows, report.chunks, report.missing) == (2, [None], ['zz'])
    assert [db.get(Host, n).cores for n in ('n01', 'n02')] == [1, 2]  # type: ignore[union-attr]
    with pytest.raises(TypeError):
        db.set_many(Host, {'n01': {'cores': 5}, 'n02': {'rack': 7, 'bogus': 1}})
    assert db.get(Host, 'n01').cores == 1  # type: ignore[union-attr]


def test_a_failed_chunk_stops_set_many_and_a_rerun_finishes(
    mixed: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    db, keys = mixed.db, _keys(mixed)
    chunks = list(keys)
    wanted = {keys[chunks[0]][0]: {'status': 'r1'}, keys[chunks[1]][0]: {'status': 'r1'}}
    real = type(db.engine.site).write_chunk

    def failing(self, table, chunk_id, **kwargs):  # type: ignore[no-untyped-def]
        if chunk_id == chunks[1]:
            raise sqlite3.OperationalError('database is locked')
        return real(self, table, chunk_id, **kwargs)

    monkeypatch.setattr(type(db.engine.site), 'write_chunk', failing)
    report = db.set_many(Task, wanted)
    assert not report.complete and report.chunks == [chunks[0]] and report.rows == 1
    assert list(report.failed) == [chunks[1]] and report.missing == []
    monkeypatch.undo()
    again = db.set_many(Task, wanted)
    assert again.complete and again.rows == 2
    assert {t.status for t in (db.get(Task, k) for k in wanted) if t} == {'r1'}


def test_scoped_set_many_treats_a_hidden_key_as_missing(world: World) -> None:
    db = world.db
    mine = db.scoped(Task.owner == 'ada')
    ada = db.first(Task.where(Task.owner == 'ada'))
    other = db.first(Task.where(Task.owner != 'ada'))
    assert ada is not None and other is not None
    report = mine.set_many(Task, {ada.id: {'status': 'x'}, other.id: {'status': 'x'}})
    assert report.rows == 1 and report.missing == [other.id]
    assert db.get(Task, other.id) == other
    with pytest.raises(ScopeError, match='scoped column'):
        mine.set_many(Task, {ada.id: {'owner': 'grace'}})


def test_delete_says_whether_a_row_went(mixed: World) -> None:
    db, keys, states = mixed.db, _keys(mixed), _states(mixed)
    for chunk, state in states.items():
        key = keys[chunk][0]
        assert db.delete(Task, key) is True, state
        assert db.delete(Task, key) is False
        mixed.oracle.execute('DELETE FROM task WHERE id = ?', (key.bytes,))
    assert db.delete(Task, uuid.uuid4()) is False
    _rows(mixed)
    assert db.delete(Host, 'n01') is True and db.get(Host, 'n01') is None
    assert db.delete(Host, 'n01') is False
    mine = db.scoped(Task.owner == 'ada')
    other = db.first(Task.where(Task.owner != 'ada'))
    assert other is not None
    assert mine.delete(Task, other.id) is False and db.get(Task, other.id) == other


def test_a_delete_in_a_sealed_chunk_keeps_its_tracking_row_right(mixed: World) -> None:
    db, site = mixed.db, mixed.db.engine.site
    sealed = [ref for ref in site.plan('task').chunks if ref.state == 'sealed']
    target = sealed[0]
    site.refresh('task', target.id)
    before = next(r for r in site.plan('task').chunks if r.id == target.id)
    assert before.fresh and before.rows is not None
    keys = _keys(mixed)[target.id]
    report = db.delete_many(Task, keys[:3])
    assert report.rows == 3 and report.chunks == [target.id]
    mixed.oracle.executemany('DELETE FROM task WHERE id = ?', [(k.bytes,) for k in keys[:3]])
    after = next(r for r in site.plan('task').chunks if r.id == target.id)
    assert after.rows == before.rows - 3 and not after.fresh and after.dirty == 0
    total = Task.where().agg(n=count())
    want = mixed.oracle.execute('SELECT count(*) FROM task').fetchone()[0]
    assert db.all(total, engine='duckdb') == [{'n': want}]  # no deleted row back via a replica
    assert db.all(total, engine='sqlite') == [{'n': want}]
    _rows(mixed)


def test_a_chunk_emptied_by_deletes_plans_reads_and_drops(mixed: World) -> None:
    from hypersqlite.ids import id_time

    db, site = mixed.db, mixed.db.engine.site
    sealed = [ref for ref in site.plan('task').chunks if ref.state == 'sealed']
    target = sealed[0]
    keys = _keys(mixed)[target.id]
    assert db.delete_many(Task, keys).rows == len(keys)
    mixed.oracle.executemany('DELETE FROM task WHERE id = ?', [(k.bytes,) for k in keys])
    emptied = next(r for r in site.plan('task').chunks if r.id == target.id)
    assert emptied.rows == 0
    _rows(mixed)
    assert db.all(Task.where(Task.id <= keys[-1])) == []
    assert sealed[1].key_min is not None
    report = site.drop_before('task', id_time(sealed[1].key_min))
    assert target.id in report.dropped
    _rows(mixed)


def test_delete_many_reports_what_it_did_not_find(mixed: World) -> None:
    db, keys = mixed.db, _keys(mixed)
    chunks = list(keys)
    given = [keys[chunks[0]][0], uuid.uuid4(), keys[chunks[-1]][0], keys[chunks[0]][0]]
    report = db.delete_many(Task, given)
    assert report.rows == 2 and report.missing == [given[1]] and report.complete
    assert report.chunks == [chunks[0], chunks[-1]]
    mixed.oracle.executemany(
        'DELETE FROM task WHERE id = ?', [(given[0].bytes,), (given[2].bytes,)]
    )
    _rows(mixed)
    assert db.delete_many(Task, []).rows == 0
    hosts = db.delete_many(Host, ['n01', 'n02', 'zz'])
    assert (hosts.rows, hosts.missing) == (2, ['zz'])
    mine = db.scoped(Task.owner == 'ada')
    ada = db.first(Task.where(Task.owner == 'ada'))
    other = db.first(Task.where(Task.owner != 'ada'))
    assert ada is not None and other is not None
    hidden = mine.delete_many(Task, [ada.id, other.id])
    assert hidden.rows == 1 and hidden.missing == [other.id]


def test_delete_where_deletes_what_the_query_matches(mixed: World) -> None:
    db, site = mixed.db, mixed.db.engine.site
    versions = {ref.id: ref.version for ref in site.plan('task').chunks}
    with pytest.raises(TypeError, match='all=True'):
        db.delete_where(Task.where())
    with pytest.raises(TypeError, match='plain where'):
        db.delete_where(Task.where().newest(3))
    report = db.delete_where(Task.where(Task.status == 'queued'))
    gone = mixed.oracle.execute("DELETE FROM task WHERE status = 'queued'").rowcount
    assert report.rows == gone and report.complete
    _rows(mixed)
    untouched = [c for c in versions if c not in report.chunks]
    now = {ref.id: ref.version for ref in site.plan('task').chunks}
    assert all(now[c] == versions[c] for c in untouched)  # a chunk with no such row is left
    mine = db.scoped(Task.owner == 'ada')
    mine.delete_where(Task.where(), all=True)
    mixed.oracle.execute("DELETE FROM task WHERE owner = 'ada'")
    _rows(mixed)
    assert db.all(Task.where(Task.owner == 'ada')) == []
    assert db.delete_where(Host.where(Host.rack == 'r1')).rows == len(
        [h for h in HOSTS if h.rack == 'r1']
    )
    assert all(h.rack != 'r1' for h in db.all(Host.where()))


def test_the_awaitable_store_has_the_grid(world: World) -> None:
    db = world.db

    async def run() -> None:
        adb = db.aio
        one = await adb.insert(Task(owner='ada', status='queued'))
        assert (await adb.set_many(Task, {one.id: {'status': 'done'}})).rows == 1
        assert await adb.delete(Task, one.id) is True
        many = await adb.insert_many([Task(owner='ada', status='queued') for _ in range(2)])
        assert (await adb.delete_many(Task, [m.id for m in many])).rows == 2
        assert (await adb.delete_where(Host.where(Host.rack == 'r2'))).rows > 0

    asyncio.run(run())


STATUSES = st.sampled_from(['queued', 'running', 'done', 'failed'])
STEPS = st.lists(
    st.one_of(
        st.tuples(st.just('insert_many'), st.lists(STATUSES, min_size=1, max_size=6)),
        st.tuples(st.just('set_many'), st.lists(st.integers(0, 999), max_size=6), STATUSES),
        st.tuples(st.just('delete'), st.integers(0, 999)),
        st.tuples(st.just('delete_many'), st.lists(st.integers(0, 999), max_size=6)),
        st.tuples(st.just('delete_where'), STATUSES),
        st.tuples(st.just('rotate')),
        st.tuples(st.just('maintain')),
        st.tuples(st.just('refresh')),
    ),
    min_size=1,
    max_size=14,
)


@settings(
    max_examples=25, deadline=None, suppress_health_check=[HealthCheck.function_scoped_fixture]
)
@given(steps=STEPS)
def test_the_grid_agrees_with_the_oracle(
    tmp_path_factory: pytest.TempPathFactory, steps: list
) -> None:
    world = build(tmp_path_factory.mktemp('grid'), hours=2, per_hour=12)
    db, oracle, site = world.db, world.oracle, world.db.engine.site
    try:
        for step in steps:
            ids = [uuid.UUID(bytes=r[0]) for r in oracle.execute('SELECT id FROM task ORDER BY id')]

            def pick(i: int, ids: list[uuid.UUID] = ids) -> uuid.UUID:
                return ids[i % len(ids)] if ids else uuid.uuid4()

            match step:
                case ('insert_many', statuses):
                    oracle_insert(
                        oracle, db.insert_many([Task(owner='ada', status=s) for s in statuses])
                    )
                case ('set_many', picks, status):
                    keys = [pick(i) for i in picks]
                    report = db.set_many(Task, {k: {'status': status} for k in keys})
                    assert report.complete and not report.missing
                    oracle.executemany(
                        'UPDATE task SET status = ? WHERE id = ?', [(status, k.bytes) for k in keys]
                    )
                case ('delete', i):
                    key = pick(i)
                    went = db.delete(Task, key)
                    assert went == bool(
                        oracle.execute('DELETE FROM task WHERE id = ?', (key.bytes,)).rowcount
                    )
                case ('delete_many', picks):
                    keys = list(dict.fromkeys(pick(i) for i in picks))
                    report = db.delete_many(Task, keys)
                    gone = sum(
                        oracle.execute('DELETE FROM task WHERE id = ?', (k.bytes,)).rowcount
                        for k in keys
                    )
                    assert report.rows == gone and report.complete
                case ('delete_where', status):
                    report = db.delete_where(Task.where(Task.status == status))
                    assert (
                        report.rows
                        == oracle.execute('DELETE FROM task WHERE status = ?', (status,)).rowcount
                    )
                case ('rotate',):
                    world.clock.advance(minutes=7)
                    site.rotate('task')
                case ('maintain',):
                    world.clock.advance(minutes=30)
                    db.engine.maintain()
                case ('refresh',):
                    for ref in site.plan('task').chunks:
                        if ref.state == 'sealed' and not ref.dirty:
                            site.refresh('task', ref.id)
            _rows(world)
        for ref in site.plan('task').chunks:  # the recorded rows match the file
            if ref.state == 'sealed' and ref.rows is not None:
                with closing(sqlite3.connect(chunk_uri(ref.path, 'ro'), uri=True)) as conn:
                    assert ref.rows == conn.execute('SELECT count(*) FROM task').fetchone()[0]
        want = oracle.execute('SELECT count(*), total(exit_code) FROM task').fetchone()
        for engine in ('sqlite', 'duckdb'):
            got = db.all(
                Task.where().agg(n=count(), total=total_of(Task.exit_code)), engine=engine
            )[0]
            assert got['n'] == want[0] and (got['total'] or 0) == want[1]
    finally:
        world.close()


def test_a_delete_in_an_open_chunk_leaves_its_count_to_the_seal(
    mixed: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    import threading

    import hypersqlite.site as site_module

    db, site = mixed.db, mixed.db.engine.site
    keys, states = _keys(mixed), _states(mixed)
    for chunk, state in states.items():
        if state in ('active', 'closing'):
            assert db.delete(Task, keys[chunk][0]) is True
            ref = next(r for r in site.plan('task').chunks if r.id == chunk)
            assert ref.rows is None, state  # an open chunk's count is read live
    closing_id = next(c for c, s in states.items() if s == 'closing')
    victims = keys[closing_id][1:3]
    real = site_module.live_size

    def racing(conn: sqlite3.Connection) -> int:  # a delete lands while the seal is under way
        monkeypatch.setattr(site_module, 'live_size', real)
        other = threading.Thread(target=lambda: db.delete_many(Task, victims))
        other.start()
        other.join()
        return real(conn)

    monkeypatch.setattr(site_module, 'live_size', racing)
    mixed.clock.advance(minutes=1)
    assert closing_id in site.seal_due('task')
    ref = next(r for r in site.plan('task').chunks if r.id == closing_id)
    with closing(sqlite3.connect(chunk_uri(ref.path, 'ro'), uri=True)) as conn:
        actual = conn.execute('SELECT count(*) FROM task').fetchone()[0]
    assert ref.state == 'sealed' and ref.rows == actual == len(keys[closing_id]) - 3
