# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""Roles in-process (`db.as_role`): a role's view equals the oracle's filtered projection, and
every way around it (hidden columns, other rows, writes, budgets, joins, the hatch) refuses."""

import uuid
from collections.abc import Iterator
from datetime import timedelta
from pathlib import Path

import msgspec
import pytest
from world import OWNERS, Host, Task, World, build

from hypersqlite import ScopeError, avg, count, count_distinct, median
from hypersqlite.expr import Since, Where
from hypersqlite.ids import id_floor
from hypersqlite.roles import Budget, BudgetError, Role, Roles, RoleStore, See, Who, projection

ME = OWNERS[0]
ISSUER = 'tasks'

ROLES = Roles(
    owner=Role(
        {
            Task: See(
                where=lambda who: Task.owner == who.sub,
                update={Task.status, Task.duration},
                insert={Task.status, Task.duration},
            ),
            Host: See(),
        }
    ),
    analyst=Role(
        {Task: See(columns={Task.id, Task.status, Task.duration}, where=Task.id.since('2h'))}
    ),
    default='owner',
)


@pytest.fixture
def world(tmp_path: Path) -> Iterator[World]:
    made = build(tmp_path, hours=4, per_hour=40)
    made.db.roles = ROLES
    yield made
    made.close()


def owner(world: World, sub: str = ME) -> RoleStore:
    return world.db.as_role('owner', Who(iss=ISSUER, sub=sub))


def analyst(world: World) -> RoleStore:
    return world.db.as_role('analyst', Who(iss=ISSUER, sub='someone'))


def recent_floor(world: World) -> bytes:
    return id_floor(world.clock() - timedelta(hours=2)).bytes


def must[T](value: T | None) -> T:
    """A value a test knows is there."""
    assert value is not None
    return value


# ---------------------------------------------------------------- reads equal the oracle


def test_an_owner_reads_exactly_their_rows(world: World) -> None:
    view = owner(world)
    want = [
        uuid.UUID(bytes=r[0])
        for r in world.oracle.execute('SELECT id FROM task WHERE owner = ? ORDER BY id', (ME,))
    ]
    assert [t.id for t in view.all(Task.where().order(Task.id))] == want
    assert [t.id for t in view.all(Task.newest(7))] == want[::-1][:7]
    assert view.all(Task.where().agg(n=count())) == [{'n': len(want)}]
    assert all(type(t) is Task for t in view.all(Task.newest(3)))  # every column: the model
    failed = view.all(Task.where(Task.status == 'failed'))
    assert {t.owner for t in failed} <= {ME}
    assert len(view.all(Host.where())) == 6


def test_an_analyst_reads_the_oracles_filtered_projection(world: World) -> None:
    view = analyst(world)
    floor = recent_floor(world)
    want = [
        (uuid.UUID(bytes=r[0]), r[1], r[2])
        for r in world.oracle.execute(
            'SELECT id, status, duration FROM task WHERE id >= ? ORDER BY id', (floor,)
        )
    ]
    rows = view.all(Task.where().order(Task.id))
    View = projection(Task, ['id', 'status', 'duration'])
    assert all(type(r) is View for r in rows)
    assert [(r.id, r.status, r.duration) for r in rows] == want
    assert not hasattr(rows[0], 'owner')
    assert msgspec.json.decode(msgspec.json.encode(rows[0])).keys() == {'id', 'status', 'duration'}
    grouped = view.all(Task.where().group(Task.status).agg(n=count(), mean=avg(Task.duration)))
    oracle = world.oracle.execute(
        'SELECT status, count(*) FROM task WHERE id >= ? GROUP BY status ORDER BY status', (floor,)
    ).fetchall()
    assert [(g['status'], g['n']) for g in grouped] == oracle
    assert must(view.get(Task, want[-1][0])).status == want[-1][1]
    older = world.oracle.execute('SELECT id FROM task WHERE id < ? LIMIT 1', (floor,)).fetchone()
    assert view.get(Task, uuid.UUID(bytes=older[0])) is None  # outside its window
    assert view.row_type(Task) is View


def test_hidden_columns_leave_the_grammar(world: World) -> None:
    view = analyst(world)
    attempts = [
        Task.where(Task.owner == ME),  # filter
        Task.where(Task.status == 'failed').order(Task.args.asc()),  # sort
        Task.where().group(Task.host).agg(n=count()),  # group
        Task.where().agg(mean=avg(Task.exit_code)),  # aggregate
        Task.where().into(projection(Task, ['id', 'owner'])),  # read through into()
        Task.where(Task.owner.startswith('a')),  # a prefix
        Task.where(~(Task.exit_code == 0)),  # under a NOT
    ]
    for query in attempts:
        with pytest.raises(ScopeError, match='no column'):
            view.all(query)
        with pytest.raises(ScopeError):
            view.explain(query)
    with pytest.raises(ScopeError, match='does not see Host'):
        view.all(Host.where())
    with pytest.raises(ScopeError, match='no joins'):
        owner(world).all(Task.where().join(Host).limit(1))
    with pytest.raises(ScopeError, match='no hatch'):
        view.duck()


def test_the_schema_is_the_roles_projection(world: World) -> None:
    schema = analyst(world).schema()
    assert list(schema) == ['task']
    assert [c['name'] for c in schema['task']['columns']] == ['id', 'status', 'duration']
    assert schema['task']['update'] == [] and schema['task']['insert'] == []
    mine = owner(world).schema()
    assert set(mine) == {'task', 'host'}
    assert mine['task']['update'] == ['duration', 'status']
    assert len(mine['task']['columns']) == len(Task.__struct_fields__)


# ---------------------------------------------------------------- writes


def test_writes_hold_the_scope_and_the_column_sets(world: World) -> None:
    view = owner(world)
    made = view.insert(Task, {'status': 'queued'})
    assert made.owner == ME and made.status == 'queued'  # stamped from the scope
    assert must(world.db.get(Task, made.id)).owner == ME
    batch = view.insert_many(Task, [{'status': 'queued'}, {'status': 'running', 'duration': 1.0}])
    assert [t.owner for t in batch] == [ME, ME]
    with pytest.raises(ScopeError, match='may not give Task.owner'):
        view.insert(Task, {'status': 'queued', 'owner': ME})
    with pytest.raises(ScopeError, match='may not give Task.exit_code'):
        view.insert(Task, {'status': 'queued', 'exit_code': 0})
    with pytest.raises(ScopeError, match='may not insert'):
        analyst(world).insert(Task, {'status': 'queued'})
    with pytest.raises(ScopeError, match='may not insert'):
        view.insert(Host, {'name': 'n99', 'rack': 'r1', 'cores': 1})

    assert must(view.set(Task, made.id, status='running')).status == 'running'
    assert must(view.set(Task, made.id, Task.duration.to(2.5))).duration == 2.5
    with pytest.raises(ScopeError, match='may not set Task.exit_code'):
        view.set(Task, made.id, exit_code=1)
    with pytest.raises(ScopeError, match='may not set Task.owner'):
        view.set(Task, made.id, owner='grace')
    theirs = owner(world, 'grace').insert(Task, {'status': 'queued'})
    assert view.set(Task, theirs.id, status='failed') is None  # hidden: as if missing
    assert must(world.db.get(Task, theirs.id)).status == 'queued'
    with pytest.raises(ScopeError, match='may not set'):
        analyst(world).set(Task, made.id, status='failed')

    report = view.set_where(Task.where(Task.status == 'running'), status='completed')
    assert report.complete
    assert not view.all(Task.where(Task.status == 'running'))
    assert owner(world, 'grace').all(Task.where(Task.id == theirs.id))[0].status == 'queued'
    with pytest.raises(ScopeError, match='may not set'):
        analyst(world).set_where(Task.where(Task.status == 'queued'), status='failed')
    world.db.roles = Roles(clerk=Role({Task: See(columns={Task.status}, update={Task.status})}))
    clerk = world.db.as_role('clerk', Who(iss=ISSUER, sub=ME))
    with pytest.raises(ScopeError, match='no column'):
        clerk.set_where(Task.where(Task.owner == ME), status='failed')  # filters on a hidden one


def test_roles_are_checked_when_declared() -> None:
    with pytest.raises(TypeError, match='only columns it reads'):
        Role({Task: See(columns={Task.id, Task.status}, update={Task.duration})})
    with pytest.raises(TypeError, match='no role updates the key'):
        Role({Task: See(update={Task.id})})
    with pytest.raises(TypeError):
        Role({Task: See(columns={Host.rack})})
    with pytest.raises(ValueError, match='default role'):
        Roles(a=Role({}), default='b')
    with pytest.raises(TypeError):
        Roles(a='owner')  # type: ignore[arg-type]


def test_a_role_scope_holds_its_own_model(world: World) -> None:
    roles = Roles(odd=Role({Task: See(where=lambda who: Host.rack == who.sub)}))
    world.db.roles = roles
    with pytest.raises(TypeError, match='its own columns'):
        world.db.as_role('odd', Who(iss=ISSUER, sub='r1'))
    with pytest.raises(ScopeError, match='no role'):
        world.db.as_role('owner', Who(iss=ISSUER, sub=ME))


# ---------------------------------------------------------------- budgets


def test_budgets_refuse_before_the_plan_runs(world: World) -> None:
    if world.db.engine.test_mode:
        pytest.skip('test mode keeps every chunk: a narrowed query is over the budget too')
    sealed = world.db.engine.site.plan('task', None).chunks
    total = world.oracle.execute('SELECT count(*) FROM task').fetchone()[0]
    roles = Roles(
        chunks=Role({Task: See(), Host: See()}, budget=Budget(chunks=2)),
        rows=Role({Task: See()}, budget=Budget(rows=total - 1)),
        size=Role({Task: See()}, budget=Budget(bytes=1)),
    )
    world.db.roles = roles
    who = Who(iss=ISSUER, sub=ME)
    view = world.db.as_role('chunks', who)
    assert len(sealed) > 2
    for query in (
        Task.where(),
        Task.newest(1),  # a newest-first walk counts what it may walk
        Task.where().agg(n=count()),
    ):
        with pytest.raises(BudgetError, match=r'keeps \d+ chunks'):
            view.all(query)
    with pytest.raises(BudgetError):
        view.all(Task.where().agg(n=count()), engine='duckdb')
    assert view.all(Task.where(Task.id.since('30m')).agg(n=count()))[0]['n'] > 0
    assert len(view.all(Host.where())) == 6  # an ordinary table is one chunk
    assert isinstance(BudgetError('x'), ScopeError)

    rows = world.db.as_role('rows', who)
    with pytest.raises(BudgetError, match='rows'):
        rows.all(Task.where().agg(n=count()))
    assert rows.all(Task.where(Task.id.since('1h')).agg(n=count()))
    with pytest.raises(BudgetError, match='bytes'):
        world.db.as_role('size', who).all(Task.newest(1))
    some = uuid.UUID(bytes=world.oracle.execute('SELECT id FROM task LIMIT 1').fetchone()[0])
    assert must(world.db.as_role('size', who).get(Task, some)).id == some  # a key reads one chunk


# ---------------------------------------------------------------- membership


def test_membership_is_data_in_the_index(world: World) -> None:
    members = world.db.members
    assert members.add(ISSUER, ME, 'owner')
    assert not members.add(ISSUER, ME, 'owner')  # held already
    assert members.add(ISSUER, ME, 'analyst')
    assert members.add('elsewhere', ME, 'analyst')
    assert members.of(ISSUER, ME) == ['analyst', 'owner']
    assert members.of('elsewhere', ME) == ['analyst']  # keyed by issuer and subject
    assert members.all() == [
        ('elsewhere', ME, 'analyst'),
        (ISSUER, ME, 'analyst'),
        (ISSUER, ME, 'owner'),
    ]
    assert members.drop(ISSUER, ME, 'analyst') == 1
    assert members.drop(ISSUER, ME) == 1
    assert members.of(ISSUER, ME) == []
    with pytest.raises(Exception, match='not authorized|prohibited'):
        world.db.engine.index.execute('DELETE FROM "_member"')  # a library table


def test_the_duckdb_route_keeps_the_scope_on_an_ordinary_table(world: World) -> None:
    world.db.roles = Roles(rack=Role({Host: See(where=Host.rack == 'r1')}))
    view = world.db.as_role('rack', Who(iss=ISSUER, sub=ME))
    want = sorted(r[0] for r in world.oracle.execute("SELECT name FROM host WHERE rack = 'r1'"))
    assert sorted(h.name for h in view.all(Host.where(), engine='duckdb')) == want
    assert view.all(Host.where().agg(n=count_distinct(Host.name))) == [{'n': len(want)}]
    cores = sorted(r[0] for r in world.oracle.execute("SELECT cores FROM host WHERE rack = 'r1'"))
    assert view.all(Host.where().agg(m=median(Host.cores))) == [
        {'m': float(cores[len(cores) // 2])}
    ]
    two = world.oracle.execute('SELECT count(*) FROM host WHERE cores = 32').fetchone()[0]
    found = world.db.all(Host.where(Host.cores == 32).agg(n=count_distinct(Host.name)))
    assert found == [{'n': two}]  # the condition too, not only a scope


def test_a_window_on_a_hidden_column_is_refused(world: World) -> None:
    view = analyst(world)
    window = Where(Since('owner', world.clock() - timedelta(hours=1)), frozenset({Task}))
    with pytest.raises(ScopeError, match='no column'):
        view.all(Task.where(window))
    assert not hasattr(view, 'store')  # the unprojected store is not part of a RoleStore


def test_set_where_keeps_the_budget(world: World) -> None:
    world.db.roles = Roles(tight=Role({Task: See(update={Task.args})}, budget=Budget(chunks=1)))
    view = world.db.as_role('tight', Who(iss=ISSUER, sub=ME))
    with pytest.raises(BudgetError):
        view.set_where(Task.where(Task.status == 'failed'), args='x')
    assert not world.db.all(Task.where(Task.args == 'x'))
