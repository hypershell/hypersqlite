# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""The write grid: a bare name acts on one row, `_many` on a collection handed over, `_where` on
the rows a condition matches. Each is checked against the oracle on hyper and ordinary tables."""

import asyncio
from collections.abc import Iterator
from datetime import UTC, datetime
from pathlib import Path

import pytest
from world import Host, Task, World, build, oracle_insert

from hypersqlite import MINT
from hypersqlite.errors import IdRangeError, ScopeError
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
    far = new_id(datetime(2001, 1, 1, tzinfo=UTC))  # far outside the id tolerance: refused
    with pytest.raises(IdRangeError):
        db.insert_many([Task(owner='ada', status='queued'), Task(id=far, owner='ada', status='x')])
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
