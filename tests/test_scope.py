# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""The scope, stamped inserts, the hatch (and its scoped refusals), and the awaitable store."""

import asyncio
import uuid
from collections.abc import Iterator
from pathlib import Path
from string.templatelib import Template

import msgspec
import pytest
from world import OWNERS, Host, StatusStats, Task, World, build

from hypersqlite import ScopeError, Store, avg, count
from hypersqlite import aio as hsq_aio

ME = OWNERS[0]


@pytest.fixture
def world(tmp_path: Path) -> Iterator[World]:
    made = build(tmp_path, hours=4, per_hour=40)
    yield made
    made.close()


def oracle_ids(world: World, sql: str, params: tuple = ()) -> list[uuid.UUID]:
    return [uuid.UUID(bytes=row[0]) for row in world.oracle.execute(sql, params)]


def mine(world: World) -> list[uuid.UUID]:
    return oracle_ids(world, 'SELECT id FROM task WHERE owner = ? ORDER BY id', (ME,))


class NewTask(msgspec.Struct):
    """A request body: no owner, which the scope supplies."""

    status: str
    duration: float | None = None


# ---------------------------------------------------------------- reads


def test_a_scoped_store_reads_only_its_rows(world: World) -> None:
    db = world.db
    scoped = db.scoped(Task.owner == ME)
    want = mine(world)
    assert [t.id for t in scoped.all(Task.where().order(Task.id))] == want
    assert [t.id for t in scoped.all(Task.where().newest(5))] == want[::-1][:5]
    assert scoped.all(Task.where().agg(n=count())) == [{'n': len(want)}]
    assert scoped.all(Task.where().agg(n=count()), engine='duckdb') == [{'n': len(want)}]
    theirs = oracle_ids(world, 'SELECT id FROM task WHERE owner != ? LIMIT 1', (ME,))[0]
    assert scoped.get(Task, theirs) is None
    assert db.get(Task, theirs) is not None
    assert scoped.get(Task, want[0]) is not None
    assert 'owner' in scoped.explain(Task.where())
    grouped = scoped.all(
        Task.where().group(Task.status).agg(n=count(), mean=avg(Task.duration)).into(StatusStats)
    )
    assert sum(r.n for r in grouped) == len(want)


def test_scopes_add_up_and_narrow_one_model_each(world: World) -> None:
    db = world.db
    both = db.scoped(Task.owner == ME).scoped(Task.status == 'failed', Host.rack == 'r1')
    want = oracle_ids(
        world, "SELECT id FROM task WHERE owner = ? AND status = 'failed' ORDER BY id", (ME,)
    )
    assert [t.id for t in both.all(Task.where().order(Task.id))] == want
    assert {h.rack for h in both.all(Host.where())} == {'r1'}
    with pytest.raises(TypeError):
        db.scoped((Task.owner == ME) & (Host.rack == 'r1'))
    with pytest.raises(ScopeError):
        both.all(Task.where().join(Host))  # Host is scoped: its rows would come through
    assert db.scoped(Task.owner == ME).all(Task.where().join(Host).limit(1))


def test_closing_a_scoped_store_leaves_the_store_open(world: World) -> None:
    with world.db.scoped(Task.owner == ME) as scoped:
        scoped.all(Task.where().limit(1))
    assert world.db.all(Task.where().limit(1))


# ---------------------------------------------------------------- inserts


def test_a_scoped_insert_is_stamped_and_checked(world: World) -> None:
    db = world.db
    scoped = db.scoped(Task.owner == ME)
    made = scoped.insert(Task, {'status': 'queued'})  # owner has no default: stamped
    assert made.owner == ME and db.get(Task, made.id) == made
    body = scoped.insert(Task, NewTask(status='running', duration=1.5))
    assert (body.owner, body.status, body.duration) == (ME, 'running', 1.5)
    many = scoped.insert_many(Task, [{'status': 'queued'}, NewTask(status='failed')])
    assert [t.owner for t in many] == [ME, ME]
    assert scoped.insert(Task(owner=ME, status='queued')).owner == ME
    with pytest.raises(ScopeError):
        scoped.insert(Task(owner='grace', status='queued'))
    with pytest.raises(ScopeError):
        scoped.insert(Task, {'owner': 'grace', 'status': 'queued'})
    with pytest.raises(TypeError):
        db.insert(Task, {'status': 'queued'})  # unscoped: nothing to stamp
    with pytest.raises(TypeError):
        scoped.insert(Task, {'status': 'queued', 'colour': 'red'})


def test_only_an_equality_scope_stamps(world: World) -> None:
    db = world.db
    either = db.scoped(Task.owner.isin(['ada', 'grace']))
    with pytest.raises(ScopeError, match='not an equality'):
        either.insert(Task, {'status': 'queued'})
    assert either.insert(Task, {'owner': 'grace', 'status': 'queued'}).owner == 'grace'
    with pytest.raises(ScopeError):
        either.insert(Task, {'owner': 'alan', 'status': 'queued'})


def test_a_defaulted_column_left_at_its_default_is_stamped(world: World) -> None:
    tagged = world.db.scoped(Task.args == '--fast')
    assert tagged.insert(Task(owner=ME, status='queued')).args == '--fast'
    with pytest.raises(ScopeError):
        tagged.insert(Task(owner=ME, status='queued', args='--slow'))


def test_a_window_scope_checks_the_minted_key(world: World) -> None:
    recent = world.db.scoped(Task.id.since('1h'))
    made = recent.insert(Task(owner=ME, status='queued'))
    assert world.db.get(Task, made.id) == made
    old = world.db.scoped(Task.id.window('10h', '1h'))
    with pytest.raises(ScopeError):
        old.insert(Task(owner=ME, status='queued'))


# ---------------------------------------------------------------- sets


def test_a_scoped_set_hides_rows_and_keeps_rows_in(world: World) -> None:
    db = world.db
    scoped = db.scoped(Task.owner == ME)
    theirs = oracle_ids(world, 'SELECT id FROM task WHERE owner != ? LIMIT 1', (ME,))[0]
    before = db.get(Task, theirs)
    assert scoped.set(Task, theirs, status='hidden') is None
    assert db.get(Task, theirs) == before
    key = mine(world)[0]
    assert scoped.set(Task, key, status='done') is not None
    with pytest.raises(ScopeError):
        scoped.set(Task, key, owner='grace')
    row = db.get(Task, key)
    assert row is not None and (row.owner, row.status) == (ME, 'done')  # nothing changed


def test_a_scoped_set_where_changes_only_rows_in_scope(world: World) -> None:
    db = world.db
    scoped = db.scoped(Task.owner == ME)
    queued = oracle_ids(world, "SELECT id FROM task WHERE status = 'queued' AND owner = ?", (ME,))
    report = scoped.set_where(Task.where(Task.status == 'queued'), status='cancelled')
    assert report.complete and report.rows == len(queued)
    left = db.all(Task.where(Task.status == 'queued'))
    assert left and all(t.owner != ME for t in left)
    with pytest.raises(ScopeError):
        scoped.set_where(Task.where(), owner='grace')


# ---------------------------------------------------------------- the hatch


class Count(msgspec.Struct):
    status: str
    n: int


def test_the_hatch_binds_values_and_types_rows(world: World) -> None:
    db = world.db
    status = 'failed'
    got = db.duck(
        t'SELECT status, count(*) AS n FROM {Task.where(Task.status == status)} GROUP BY status',
        into=Count,
    )
    want = world.oracle.execute("SELECT count(*) FROM task WHERE status = 'failed'").fetchone()
    assert got == [Count(status='failed', n=want[0])]
    threads = db.duck(t"SELECT current_setting('threads')")
    assert threads == [(db.executor.workers,)]
    with pytest.raises(TypeError):
        db.duck('SELECT 1')  # type: ignore[call-overload]


def test_a_scoped_store_refuses_the_hatch_unless_the_store_opts_in(world: World) -> None:
    db = world.db
    with pytest.raises(ScopeError, match='scoped_duck_rows'):
        db.scoped(Task.owner == ME).duck(t'SELECT count(*) FROM {Task}')
    db.scoped_duck_rows = len(mine(world))
    assert db.scoped(Task.owner == ME).duck(t'SELECT count(*) FROM {Task}') == [(len(mine(world)),)]
    db.scoped_duck_rows = len(mine(world)) - 1
    with pytest.raises(ScopeError, match='more than'):  # never cut short
        db.scoped(Task.owner == ME).duck(t'SELECT count(*) FROM {Task}')


def test_the_scoped_hatch_cannot_reach_around_the_scope(world: World) -> None:
    db = world.db
    db.scoped_duck_rows = 100_000
    db.duck(t'SELECT count(*) FROM {Task}')  # builds the replicas
    scoped = db.scoped(Task.owner == ME, Host.rack == 'r1')
    replica = str(next(world.folder.rglob('*.pq')))
    probe = world.folder / 'probe.duckdb'
    hosts = world.oracle.execute("SELECT count(*) FROM host WHERE rack = 'r1'").fetchone()[0]
    assert scoped.duck(t'SELECT count(*) FROM {Task}') == [(len(mine(world)),)]
    assert scoped.duck(t'SELECT count(*) FROM {Host}') == [(hosts,)]
    attempts = [
        t'SELECT count(*) FROM task',
        t'SELECT count(*) FROM host',
        t'SELECT count(*) FROM read_parquet({replica})',
        Template(f"SELECT count(*) FROM read_parquet('{replica}')"),
        Template(f"ATTACH '{probe}' AS x"),
        Template(f"COPY (SELECT 1) TO '{probe}.csv'"),
        t'INSTALL httpfs',
        t'SET enable_external_access = true',
        t'SET lock_configuration = false',
        t'SELECT 1; SELECT count(*) FROM task',
        t"SELECT * FROM glob('/*')",
    ]
    for template in attempts:
        with pytest.raises(Exception):  # noqa: B017, PT011 - DuckDB raises several kinds
            scoped.duck(template)
    assert not probe.exists() and not Path(f'{probe}.csv').exists()


# ---------------------------------------------------------------- the awaitable store


def test_the_awaitable_store_has_the_same_names(world: World, tmp_path: Path) -> None:
    db = world.db
    adb = db.aio
    want = mine(world)

    async def run() -> None:
        scoped = adb.scoped(Task.owner == ME)
        rows = await scoped.all(Task.where().order(Task.id))
        assert [t.id for t in rows] == want
        assert await scoped.first(Task.where().order(Task.id)) == rows[0]
        assert await scoped.get(Task, want[0]) == rows[0]
        made = await scoped.insert(Task, {'status': 'queued'})
        assert made.owner == ME
        assert (await adb.insert(Task(owner='grace', status='queued'))).owner == 'grace'
        assert (await scoped.set(Task, made.id, status='done')) is not None
        report = await scoped.set_where(Task.where(Task.status == 'done'), duration=1.0)
        assert report.complete
        assert await adb.duck(t'SELECT count(*) FROM {Task.where(Task.id == made.id)}') == [(1,)]
        assert (await adb.plan(Task.where())).route == 'sqlite'
        assert 'route' in await adb.explain(Task.where())
        both = await asyncio.gather(adb.all(Task.where().limit(3)), adb.get(Host, 'n01'))
        assert len(both[0]) == 3 and both[1] is not None

    asyncio.run(run())

    async def standalone() -> None:
        async with hsq_aio.Store(tmp_path / 'other', Task) as other:
            made = await other.insert(Task(owner=ME, status='queued'))
            assert await other.get(Task, made.id) == made

    asyncio.run(standalone())
    with pytest.raises(TypeError):
        hsq_aio.Store(db, Task)
    assert isinstance(hsq_aio.Store(db).sync, Store)
