# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""What a budget's count lets a role learn: a refusal names no count to a role with a row scope,
a chunk under a write is counted by the bounds on the key it recorded, and an ordinary table
counts no bytes."""

import dataclasses
import re
import uuid
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import jwt
import pytest
from litestar import Litestar
from litestar.testing import TestClient
from world import Host, Task, World, build

from hypersqlite.roles import Budget, BudgetError, Role, RolePlan, Roles, RoleStore, See, Who
from hypersqlite.server import Auth, router

ISSUER, AUDIENCE, ME = 'tasks', 'tasks-api', 'ada'
SECRET = 'a-test-secret-long-enough-for-hs256-0123456789'  # tests only
KINDS = ('chunks', 'rows', 'bytes')


def mine(who: Who) -> Any:
    return Task.owner == who.sub


ROLES = Roles(
    chunks=Role({Task: See(where=mine)}, budget=Budget(chunks=1)),
    rows=Role({Task: See(where=mine)}, budget=Budget(rows=1)),
    bytes=Role({Task: See(where=mine)}, budget=Budget(bytes=1)),
    recent=Role({Task: See(where=Task.id.since('3h'))}, budget=Budget(rows=1)),
    open=Role({Task: See(), Host: See()}, budget=Budget(rows=1)),
    owner=Role({Task: See(where=mine)}),
    since=Role({Task: See(where=Task.id.since('3h'))}),
    hosts=Role({Host: See()}, budget=Budget(bytes=0)),
    rack=Role({Host: See(where=Host.rack == 'r1')}, budget=Budget(bytes=0)),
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


def _token(role: str) -> dict[str, str]:
    body = {
        'sub': ME,
        'iss': ISSUER,
        'aud': AUDIENCE,
        'exp': datetime.now(UTC) + timedelta(minutes=5),
    }
    signed = jwt.encode(body, SECRET, algorithm='HS256')
    return {'Authorization': f'Bearer {signed}', 'X-Role': role}


# -- a refusal names the limit, not the count


def test_a_scoped_refusal_names_the_budget_and_no_count(world: World) -> None:
    for name in (*KINDS, 'recent'):
        role = view(world, name)
        with pytest.raises(BudgetError) as refused:
            role.all(Task.where())
        kind = next(k for k in KINDS if getattr(ROLES[name].budget, k) is not None)
        assert str(refused.value) == f'the query is over the {kind} budget of role {name!r} (1)'
    with pytest.raises(BudgetError, match=r'keeps [\d,]+ rows; role .open. allows 1'):
        view(world, 'open').all(Task.where())  # no row scope: the count, as before


def test_a_scoped_refusal_over_http_names_no_count(world: World) -> None:
    auth = Auth(audience=AUDIENCE, issuer=ISSUER, secret=SECRET)
    app = Litestar(route_handlers=[router(world.db, ROLES, auth=auth)])
    with TestClient(app) as client:
        for name in KINDS:
            found = client.get('/task', headers=_token(name))
            assert found.status_code == 403
            assert f'over the {name} budget' in found.text
            assert 'keeps' not in found.text
            assert set(re.findall(r'\d+', found.text)) <= {'403', '1'}, found.text


def test_a_role_plan_carries_no_row_or_byte_count(world: World) -> None:
    fields = {f.name for f in dataclasses.fields(RolePlan)}
    assert fields == {'query', 'operator', 'predicate', 'chunks', 'run', 'windowed'}
    planned = view(world, 'owner').plan(Task.where(Task.id.since('2h')))
    assert isinstance(planned, RolePlan) and isinstance(planned.chunks, int)
    shown = planned.explain().splitlines()[-1]  # the line that counts
    assert shown.startswith('window: ') and not re.search(r'rows|bytes', shown)


# -- a chunk under a write is counted by its recorded bounds on the key


def _count(role: RoleStore, query: Any, kind: str = 'chunks') -> int:
    return role._counted(role._check(query)).value(kind)


@pytest.mark.parametrize('name', ['owner', 'since'])
def test_a_chunk_under_a_write_is_counted_by_its_recorded_bounds(world: World, name: str) -> None:
    if world.db.engine.test_mode:
        pytest.skip('test mode keeps every chunk')
    site = world.db.engine.site
    sealed = [ref for ref in site.plan('task', None).chunks if ref.state == 'sealed']
    old, new = sealed[0], sealed[-1]
    assert old.key_max is not None and new.key_min is not None
    role = view(world, name)
    # a window after the oldest chunk, and one over it alone
    after = Task.where(Task.id >= uuid.UUID(bytes=new.key_min))
    over = Task.where(Task.id <= uuid.UUID(bytes=old.key_max))
    clean = (_count(role, after), _count(role, over))
    with site.write_chunk('task', old.id, guard=True) as conn:
        conn.execute("UPDATE task SET args = 'x' WHERE 0")  # held under a write, nothing set
        assert any(r.id == old.id and r.dirty for r in site.plan('task', None).chunks)
        assert (_count(role, after), _count(role, over)) == clean
        # the plan that runs still keeps it: the rows come back whole
        whole = {t.id for t in role.all(Task.where())}
    assert whole == {t.id for t in role.all(Task.where())}


@pytest.mark.parametrize('name', ['owner', 'since'])
def test_a_chunk_under_a_write_keeps_its_route(world: World, name: str) -> None:
    """A role's route is picked from the counted chunks: one under a write outside the window
    does not move it."""
    from hypersqlite.planner import counted_refs
    from hypersqlite.store import info_of

    if world.db.engine.test_mode:
        pytest.skip('test mode keeps every chunk')
    site = world.db.engine.site
    sealed = [ref for ref in site.plan('task', None).chunks if ref.state == 'sealed']
    role = view(world, name)
    store = role._store
    query = Task.where(Task.id >= uuid.UUID(bytes=sealed[-1].key_min or b''))
    pred = store.plan(role._check(query)).predicate

    def refs() -> list[uuid.UUID]:
        return [r.id for r in counted_refs(store, Task, info_of(Task), pred)]

    before = refs()
    with site.write_chunk('task', sealed[0].id, guard=True):
        assert refs() == before


# -- an ordinary table counts no bytes


def test_an_ordinary_table_counts_one_chunk_its_rows_and_no_bytes(world: World) -> None:
    for name in ('hosts', 'rack'):
        role = view(world, name)
        assert role.all(Host.where())  # bytes=0 never refuses a query on an ordinary table
        counted = role._counted(role._check(Host.where()))
        assert (counted.chunks, counted.value('bytes')) == (1, 0)
    assert view(world, 'hosts')._counted(Host.where()).value('rows') == 6
