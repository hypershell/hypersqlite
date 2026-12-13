# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""A role's bulk writes and deletes: the delete grant, keys the scope hides, budgets, the route."""

from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import jwt
import pytest
from litestar import Litestar
from litestar.testing import TestClient
from world import Task, World, build

from hypersqlite.errors import ScopeError
from hypersqlite.roles import Budget, BudgetError, Role, Roles, RoleStore, See, Who
from hypersqlite.server import Auth, router

ISSUER, AUDIENCE, ME = 'tasks', 'tasks-api', 'ada'
SECRET = 'a-test-secret-long-enough-for-hs256-0123456789'  # tests only


def mine(who: Who) -> Any:
    return Task.owner == who.sub


ROLES = Roles(
    keeper=Role({Task: See(where=mine, update={Task.duration}, delete=True)}),
    reader=Role({Task: See(where=mine, update={Task.duration})}),
    tight=Role(
        {Task: See(where=mine, update={Task.duration}, delete=True)}, budget=Budget(chunks=2)
    ),
)


@pytest.fixture
def world(tmp_path: Path) -> Iterator[World]:
    made = build(tmp_path, hours=6, per_hour=20)
    made.db.roles = ROLES
    for name in ROLES:
        made.db.members.add(ISSUER, ME, name)
    yield made
    made.close()


def view(world: World, name: str) -> RoleStore:
    return world.db.as_role(name, Who(iss=ISSUER, sub=ME))


def keys(world: World, *, own: bool) -> list[Any]:
    found = world.db.all(Task.where(Task.owner == ME if own else Task.owner != ME))
    return [t.id for t in found]


def test_delete_needs_the_grant_and_a_row_in_scope(world: World) -> None:
    own, hidden = keys(world, own=True)[0], keys(world, own=False)[0]
    with pytest.raises(ScopeError, match='may not delete'):
        view(world, 'reader').delete(Task, own)
    for call in (
        lambda r: r.delete_many(Task, [own]),
        lambda r: r.delete_where(Task.where(Task.status == 'failed')),
    ):
        with pytest.raises(ScopeError, match='may not delete'):
            call(view(world, 'reader'))
    role = view(world, 'keeper')
    assert role.delete(Task, hidden) is False  # as a key with no row
    assert world.db.get(Task, hidden) is not None
    assert role.delete(Task, own) is True
    assert role.delete(Task, own) is False
    assert world.db.get(Task, own) is None


def test_bulk_calls_treat_a_hidden_key_as_missing(world: World) -> None:
    role = view(world, 'keeper')
    own, hidden = keys(world, own=True)[:3], keys(world, own=False)[:2]
    gone = own[0]
    role.delete(Task, gone)
    report = role.set_many(Task, {k: {'duration': 9.5} for k in [*own, *hidden]})
    assert report.rows == 2 and report.missing == [gone, *hidden]
    assert all(world.db.get(Task, k).duration != 9.5 for k in hidden)  # type: ignore[union-attr]
    with pytest.raises(ScopeError, match='may not set'):
        role.set_many(Task, {own[1]: {'status': 'lost'}})
    report = role.delete_many(Task, [*own, *hidden])
    assert report.rows == 2 and report.missing == [gone, *hidden]
    assert all(world.db.get(Task, k) is not None for k in hidden)
    theirs = world.db.all(Task.where((Task.owner != ME) & (Task.status == 'failed')))
    report = role.delete_where(Task.where(Task.status == 'failed'))
    assert (
        report.rows
        == world.oracle.execute(
            "SELECT count(*) FROM task WHERE owner = ? AND status = 'failed'", (ME,)
        ).fetchone()[0]
    )
    assert len(world.db.all(Task.where((Task.owner != ME) & (Task.status == 'failed')))) == len(
        theirs
    )
    with pytest.raises(TypeError, match='all=True'):
        role.delete_where(Task.where())


def test_bulk_calls_keep_the_budget(world: World) -> None:
    if world.db.engine.test_mode:
        pytest.skip('test mode keeps every chunk')
    role = view(world, 'tight')
    own = keys(world, own=True)
    wide, narrow = [own[0], own[-1]], [own[-1]]
    for call in (
        lambda ks: role.set_many(Task, {k: {'duration': 1.0} for k in ks}),
        lambda ks: role.delete_many(Task, ks),
    ):
        with pytest.raises(BudgetError):
            call(wide)
        call(narrow)
    with pytest.raises(BudgetError):
        role.delete_where(Task.where(Task.status == 'failed'))
    assert role.delete(Task, own[0]) is True  # one key: not counted, as a get is not


def _token(role: str) -> dict[str, str]:
    body = {
        'sub': ME,
        'iss': ISSUER,
        'aud': AUDIENCE,
        'exp': datetime.now(UTC) + timedelta(minutes=5),
    }
    signed = jwt.encode(body, SECRET, algorithm='HS256')
    return {'Authorization': f'Bearer {signed}', 'X-Role': role}


def test_delete_over_http(world: World) -> None:
    own, hidden = keys(world, own=True)[0], keys(world, own=False)[0]
    auth = Auth(audience=AUDIENCE, issuer=ISSUER, secret=SECRET)
    app = Litestar(route_handlers=[router(world.db, ROLES, auth=auth)])
    with TestClient(app) as client:
        reader, keeper = _token('reader'), _token('keeper')
        assert client.delete(f'/task/{own}', headers=reader).status_code == 403
        assert client.delete('/task/not-a-key', headers=reader).status_code == 403
        assert client.delete(f'/task/{hidden}', headers=keeper).status_code == 404
        assert client.delete('/task/not-a-key', headers=keeper).status_code == 404
        found = client.delete(f'/task/{own}', headers=keeper)
        assert found.status_code == 204 and not found.content
        assert client.delete(f'/task/{own}', headers=keeper).status_code == 404
        assert world.db.get(Task, hidden) is not None
        for head, may in ((reader, False), (keeper, True)):
            assert client.get('/_schema', headers=head).json()['models']['task']['delete'] is may
