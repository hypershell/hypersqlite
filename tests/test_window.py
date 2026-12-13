# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""A role whose scope hides rows: its budget counts the time window, and its plan is narrowed.

A sealed chunk records its first and last key, and the bounds of its Stat columns, over every
row it holds, the hidden ones included. A count that followed those bounds would move at a
hidden row's key or value. The window count follows only the bounds on the key, widened to whole
milliseconds: a caller learns at most the millisecond of a chunk's first or last row.
"""

import random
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
from world import Task, World, build

from hypersqlite.roles import (
    Budget,
    BudgetError,
    Role,
    RolePlan,
    Roles,
    RoleStore,
    See,
    Who,
    window,
)
from hypersqlite.server import Auth, router

ISSUER, AUDIENCE, ME = 'tasks', 'tasks-api', 'ada'
SECRET = 'a-test-secret-long-enough-for-hs256-0123456789'  # tests only
LOW = (1 << 80) - 1  # a UUIDv7's bits below its milliseconds
KINDS = ('chunks', 'rows', 'bytes')


def mine(who: Who) -> Any:
    return Task.owner == who.sub


ROLES = Roles(
    chunks=Role({Task: See(where=mine)}, budget=Budget(chunks=0)),  # every refusal: the count
    rows=Role({Task: See(where=mine)}, budget=Budget(rows=0)),
    bytes=Role({Task: See(where=mine)}, budget=Budget(bytes=0)),
    recent=Role({Task: See(where=Task.id.since('3h'))}, budget=Budget(chunks=0)),
    owner=Role({Task: See(where=mine)}),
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


def kept(view: RoleStore, query: Any) -> int:
    """What the budget counts for a query (every refusal names it; 0 when nothing is kept)."""
    try:
        view.all(query)
    except BudgetError as error:
        return int(re.search(r'keeps ([\d,]+)', str(error)).group(1).replace(',', ''))  # type: ignore[union-attr]
    return 0


def hidden_edges(world: World) -> list[uuid.UUID]:
    """The recorded first and last keys of sealed chunks that are rows the role cannot see."""
    edges = []
    for ref in world.db.engine.site.plan('task').chunks:
        if ref.key_min is not None:
            edges += [uuid.UUID(bytes=ref.key_min), uuid.UUID(bytes=ref.key_max)]
    found = [e for e in edges if world.db.get(Task, e).owner != ME]
    assert found
    return found


def same_millisecond(edge: uuid.UUID, rng: random.Random) -> list[uuid.UUID]:
    floor = edge.int & ~LOW
    keys = [edge.int - 1, edge.int, edge.int + 1, floor, floor | LOW]
    return [uuid.UUID(int=k) for k in keys + [floor | rng.getrandbits(80) for _ in range(6)]]


def test_the_window_is_the_key_bounds_to_the_millisecond() -> None:
    k = uuid.UUID('019cadc6-9a80-76ce-a637-cbc53e7a9146')
    floor = uuid.UUID('019cadc6-9a80-0000-0000-000000000000')
    ceiling = uuid.UUID('019cadc6-9a80-ffff-ffff-ffffffffffff')
    assert str(window((Task.id > k).pred, 'id')) == f"id >= '{floor}'"
    assert str(window((Task.id <= k).pred, 'id')) == f"id <= '{ceiling}'"
    both = window(((Task.id == k) & (Task.status == 'failed')).pred, 'id')
    assert str(both) == f"(id >= '{floor}' AND id <= '{ceiling}')"  # the status is not counted
    assert window((Task.status == 'failed').pred, 'id') is None  # no bound: every chunk
    assert window(((Task.id > k) | (Task.owner == 'x')).pred, 'id') is None  # under OR: none


def test_a_key_condition_moves_the_count_only_at_a_millisecond(world: World) -> None:
    rng = random.Random(7)
    conditions = [
        lambda k: Task.id > k,
        lambda k: Task.id >= k,
        lambda k: Task.id < k,
        lambda k: Task.id <= k,
        lambda k: Task.id == k,
        lambda k: Task.id.between(k, k),
        lambda k: Task.id.isin([k]),
    ]
    for kind in KINDS:
        role = view(world, kind)
        for edge in hidden_edges(world):
            for make in conditions:
                counts = {kept(role, Task.where(make(k))) for k in same_millisecond(edge, rng)}
                assert len(counts) == 1, (kind, edge)


def test_a_stat_condition_never_moves_the_count(world: World) -> None:
    values = ['', 'a', 'completed', 'failed', 'm', 'queued', 'running', 'zzzz']
    edge = hidden_edges(world)[0]
    for kind in KINDS:
        role = view(world, kind)
        whole = kept(role, Task.where())
        bounded = kept(role, Task.where(Task.id > edge))
        for v in values:
            for condition in (
                Task.status == v,
                Task.status > v,
                Task.status < v,
                Task.status.isin([v, 'zzzz']),
                Task.owner == v,
                Task.owner < v,
                ~(Task.status == v),
                (Task.status == v) | (Task.owner > v),
            ):
                assert kept(role, Task.where(condition)) == whole, (kind, condition)
            assert kept(role, Task.where((Task.id > edge) & (Task.status == v))) == bounded


def test_a_key_only_scope_keeps_the_exact_count(world: World) -> None:
    if world.db.engine.test_mode:
        pytest.skip('test mode keeps every chunk')
    role = view(world, 'recent')
    assert not role._windowed(Task)  # the scope reads only the key
    refs = [r for r in world.db.engine.site.plan('task').chunks if r.key_max is not None]
    edge = uuid.UUID(bytes=refs[-1].key_max)  # a key in its window
    assert (
        kept(role, Task.where(Task.id > uuid.UUID(int=edge.int - 1)))
        == kept(role, Task.where(Task.id > edge)) + 1
    )  # the exact key, as before: any row at that key is one it can see


def test_the_plan_and_explain_show_only_the_window(world: World) -> None:
    role = view(world, 'owner')
    edge = hidden_edges(world)[0]
    planned = role.plan(Task.where(Task.id > edge))
    assert isinstance(planned, RolePlan)
    assert not any(hasattr(planned, name) for name in ('fragments', 'route', 'duck_sql'))
    before = role.explain(Task.where(Task.id > uuid.UUID(int=edge.int - 1)))
    assert before == role.explain(Task.where(Task.id > edge)).replace(
        str(edge), str(uuid.UUID(int=edge.int - 1))
    )
    assert 'window:' in before and 'chunks:' not in before and 'route' not in before
    want = world.oracle.execute(
        'SELECT count(*) FROM task WHERE owner = ? AND id > ?', (ME, edge.bytes)
    ).fetchone()[0]
    assert len(planned.run()) == want


def _token(role: str) -> dict[str, str]:
    body = {
        'sub': ME,
        'iss': ISSUER,
        'aud': AUDIENCE,
        'exp': datetime.now(UTC) + timedelta(minutes=5),
    }
    signed = jwt.encode(body, SECRET, algorithm='HS256')
    return {'Authorization': f'Bearer {signed}', 'X-Role': role}


def test_over_http_after_and_a_stat_column_answer_alike(world: World) -> None:
    rng = random.Random(11)
    auth = Auth(audience=AUDIENCE, issuer=ISSUER, secret=SECRET)
    app = Litestar(route_handlers=[router(world.db, ROLES, auth=auth)])
    with TestClient(app) as client:
        for kind in KINDS:
            head = _token(kind)
            for edge in hidden_edges(world):
                answers = {
                    (found.status_code, found.text)
                    for k in same_millisecond(edge, rng)
                    for found in [client.get('/task', params={'after': str(k)}, headers=head)]
                }
                assert len(answers) == 1, (kind, edge)
            whole = client.get('/task', headers=head)
            for v in ('', 'a', 'failed', 'queued', 'zzzz'):
                found = client.get('/task', params={'status': v}, headers=head)
                assert (found.status_code, found.text) == (whole.status_code, whole.text)
