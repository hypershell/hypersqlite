# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""A role whose scope hides rows: its budget counts the time window, and its plan is narrowed.

A sealed chunk records its first and last key, and the bounds of its Stat columns, over every
row it holds, the hidden ones included. A count that followed those bounds would move at a
hidden row's key or value. The window count follows only the bounds on the key, widened to whole
milliseconds: a caller learns at most the millisecond of a chunk's first or last row. The route
an aggregate takes comes from the same window, since DuckDB's float sums round unlike SQLite's.
"""

import math
import random
import re
import uuid
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import duckdb
import jwt
import pytest
from litestar import Litestar
from litestar.testing import TestClient
from world import HOSTS, Clock, Host, Task, World, build

from hypersqlite.expr import count
from hypersqlite.expr import sum as total
from hypersqlite.predicate import keeps_all, window
from hypersqlite.roles import (
    Budget,
    BudgetError,
    Role,
    RolePlan,
    Roles,
    RoleStore,
    See,
    Who,
)
from hypersqlite.server import Auth, router
from hypersqlite.store import Store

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


def _owner(world: World, key: uuid.UUID) -> str:
    row = world.db.get(Task, key)
    assert row is not None
    return row.owner


def hidden_edges(world: World) -> list[uuid.UUID]:
    """The recorded first and last keys of sealed chunks that are rows the role cannot see."""
    edges = []
    for ref in world.db.engine.site.plan('task').chunks:
        if ref.key_min is not None:
            edges += [uuid.UUID(bytes=ref.key_min), uuid.UUID(bytes=ref.key_max)]
    found = [e for e in edges if _owner(world, e) != ME]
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


def _planted(world: World) -> uuid.UUID:
    """One row of the role's in each sealed chunk, with a duration a DuckDB float sum rounds
    unlike an exact one; the role's other rows given away. The first chunk's last key, hidden."""
    db = world.db
    sealed = [r for r in db.engine.site.plan('task').chunks if r.key_min is not None]
    found = []
    for ref in sealed:
        low, high = uuid.UUID(bytes=ref.key_min), uuid.UUID(bytes=ref.key_max)
        found.append(db.all(Task.where((Task.id >= low) & (Task.id <= high) & (Task.owner == ME))))
    duck = duckdb.connect()
    duck.execute('SET threads = 1')
    rng = random.Random(1)
    choices = [1.0, -1.0, 1e100, -1e100, 1e16, -1e16, 0.1, 3.3, 2.0**53]
    while True:
        values = [rng.choice(choices) * rng.random() for _ in sealed]
        values[0] = 0.0
        summed = duck.execute('SELECT fsum(x) FROM (SELECT unnest(?) AS x)', [values[1:]])
        if summed.fetchone()[0] != math.fsum(values[1:]):  # type: ignore[index]
            break
    for rows, value in zip(found, values, strict=True):
        db.set(Task, rows[0].id, duration=value)
        for row in rows[1:]:
            db.set(Task, row.id, owner='zed')
    world.clock.advance(hours=1)
    db.engine.maintain()
    db.duck(t'SELECT count(*) FROM {Task}')  # the replicas, fresh again
    edge = uuid.UUID(bytes=sealed[0].key_max)
    assert _owner(world, edge) != ME
    return edge


def test_the_route_comes_from_the_window(tmp_path: Path) -> None:
    """On one worker, every key in a hidden edge's millisecond gives the same aggregate to the
    last bit, at every routing bar. From the plan's own chunks the route, and the sum, would
    move at the edge."""
    made = build(tmp_path, hours=8, per_hour=40)
    try:
        if made.db.engine.test_mode:
            pytest.skip('test mode keeps every chunk')
        made.db.executor.workers = 1
        made.db.roles = ROLES
        made.db.members.add(ISSUER, ME, 'owner')
        edge = _planted(made)
        role = view(made, 'owner')
        keys = same_millisecond(edge, random.Random(7))
        moved = []
        for bar in range(0, 400, 10):
            role._store.duck_rows, role._store.duck_rows_per_chunk = bar, 0
            for where in (lambda k: Task.id > k, lambda k: Task.id >= k):
                answers = {
                    tuple(
                        sorted(
                            role.all(Task.where(where(k)).agg(n=count(), s=total(Task.duration)))[
                                0
                            ].items()
                        )
                    )
                    for k in keys
                }
                assert len(answers) == 1, (bar, answers)
            role._store.windowed = frozenset()  # the plan's own chunks decide, as before
            before, at = uuid.UUID(int=edge.int - 1), edge
            plain = [
                role.all(Task.where(Task.id > k).agg(s=total(Task.duration))) for k in (before, at)
            ]
            moved.append(plain[0] != plain[1])
            role._store.windowed = frozenset({Task})
        assert any(moved)  # without the window the answer moves at the hidden key
    finally:
        made.close()


def test_a_key_only_scope_plan_shows_no_key(world: World) -> None:
    """A scope that ends inside a chunk: the chunk's last key is a row the role cannot see, and
    its plan carries no chunk id, file or bound."""
    refs = [r for r in world.db.engine.site.plan('task').chunks if r.key_min is not None]
    low, high = uuid.UUID(bytes=refs[2].key_min), uuid.UUID(bytes=refs[2].key_max)
    keys = sorted(t.id for t in world.db.all(Task.where((Task.id >= low) & (Task.id <= high))))
    upper = keys[len(keys) // 2]
    world.db.roles = Roles(upto=Role({Task: See(where=Task.id <= upper)}))
    role = world.db.as_role('upto', Who(iss=ISSUER, sub=ME))
    for query in (Task.where(Task.status == 'failed'), Task.where().agg(n=count())):
        planned = role.plan(query)
        assert isinstance(planned, RolePlan) and not planned.windowed
        assert not any(hasattr(planned, n) for n in ('fragments', 'route', 'duck_chunks'))
        shown = role.explain(query) + repr(planned)
        assert 'chunks:' in shown and 'route' not in shown
        for ref in refs:
            assert str(ref.id) not in shown
            assert str(uuid.UUID(bytes=ref.key_max)) not in shown
    assert role.all(Task.where().agg(n=count()))[0]['n'] == keys.index(upper) + 1 + sum(
        r.rows or 0 for r in refs[:2]
    )


# -- what a review found


def _two_worlds(tmp: Path, hidden: bool) -> Store:
    """Five hours of ada's rows; with `hidden`, one more row of grace's in the second hour."""
    clock = Clock()
    db = Store(tmp / ('hidden' if hidden else 'plain') / 'site', Host, Task, clock=clock)
    db.insert_many(HOSTS)
    for hour in range(5):
        for i in range(10):
            db.insert(Task(owner=ME, status='completed', duration=1.0))
            if hidden and hour == 1 and i == 3:
                db.insert(Task(owner='grace', status='zzz-secret', duration=9.0))
            clock.advance(minutes=6)
    db.engine.maintain()
    db.roles = Roles(owner=Role({Task: See(where=mine, update={Task.duration})}))
    return db


def test_set_where_reports_and_touches_only_chunks_with_its_rows(tmp_path: Path) -> None:
    reports, versions = [], []
    for hidden in (False, True):
        db = _two_worlds(tmp_path, hidden)
        try:
            site = db.engine.site
            before = {r.id: site._chunk_row('task', r.id) for r in site.plan('task').chunks}
            role = db.as_role('owner', Who(iss=ISSUER, sub=ME))
            found = role.set_where(Task.where(Task.status == 'zzz-secret'), duration=2.0)
            reports.append((found.rows, len(found.chunks), found.failed))
            after = {r.id: site._chunk_row('task', r.id) for r in site.plan('task').chunks}
            versions.append(before == after)
        finally:
            db.close()
    assert reports[0] == reports[1] == (0, 0, {})  # no row of its own: nothing, either way
    assert versions == [True, True]  # no chunk written, so no replica goes stale


def test_explain_shows_no_total(world: World) -> None:
    for name in ('owner', 'recent'):
        world.db.members.add(ISSUER, ME, name)
    for role in (
        view(world, 'owner'),
        RoleStore(
            world.db, 'r', Role({Task: See(where=Task.id.since('2h'))}), Who(iss=ISSUER, sub=ME)
        ),
    ):
        shown = role.explain(Task.where())
        assert ' of ' not in shown, shown


def test_a_body_names_only_columns_the_role_may_name(world: World) -> None:
    roles = Roles(
        clerk=Role(
            {Task: See(where=mine, columns={Task.status, Task.duration}, update={Task.duration})}
        )
    )
    world.db.members.add(ISSUER, ME, 'clerk')
    auth = Auth(audience=AUDIENCE, issuer=ISSUER, secret=SECRET)
    app = Litestar(route_handlers=[router(world.db, roles, auth=auth)])
    mine_key = world.db.all(Task.where(Task.owner == ME).limit(1))[0].id
    with TestClient(app) as client:
        head = _token('clerk')
        for hidden, unknown in (('owner', 'nosuch'), ('exit_code', 'nosuch')):
            for body in ({hidden: 'x'}, {hidden: 5}):
                a = client.patch(f'/task/{mine_key}', json=body, headers=head)
                b = client.patch(f'/task/{mine_key}', json={unknown: body[hidden]}, headers=head)
                assert a.status_code == b.status_code == 400
                assert a.text.replace(hidden, unknown) == b.text  # as if no such column
        assert (
            client.patch(f'/task/{mine_key}', json={'status': 'x'}, headers=head).status_code == 403
        )
        assert (
            client.patch(f'/task/{mine_key}', json={'duration': 3.0}, headers=head).status_code
            == 200
        )


def test_a_model_the_role_does_not_see_is_403_whatever_the_key(world: World) -> None:
    world.db.members.add(ISSUER, ME, 'hosts')
    roles = Roles(owner=ROLES['owner'], hosts=Role({Host: See()}))
    auth = Auth(audience=AUDIENCE, issuer=ISSUER, secret=SECRET)
    app = Litestar(route_handlers=[router(world.db, roles, auth=auth)])
    some = world.db.all(Task.where().limit(1))[0].id
    with TestClient(app) as client:
        head = _token('hosts')
        for key in (str(some), 'not-a-key'):
            assert client.get(f'/task/{key}', headers=head).status_code == 403


# -- a scope on the key alone: a chunk it cuts is judged by the key alone


def test_keeps_all_is_judged_on_the_chunk() -> None:
    a, b = uuid.UUID(int=10 << 80), uuid.UUID(int=20 << 80)
    low, high = uuid.UUID(int=12 << 80).bytes, uuid.UUID(int=18 << 80).bytes
    holds = {
        Task.id >= a: True,
        Task.id > uuid.UUID(bytes=low): False,  # the chunk's first key is not kept
        Task.id <= b: True,
        Task.id < uuid.UUID(bytes=high): False,
        (Task.id >= a) & (Task.id <= b): True,
        Task.id >= uuid.UUID(int=15 << 80): False,  # the scope cuts the chunk
        (Task.id < a) | (Task.id > b): False,  # not one interval: not judged
        ~(Task.id < a): True,  # a NOT that normalizes to a comparison
        Task.status == 'x': False,
    }
    for condition, want in holds.items():
        assert keeps_all(condition.pred, 'id', low, high) is want, condition
    assert keeps_all(None, 'id', low, high)


def _middle(world: World, ref: Any) -> uuid.UUID:
    low, high = uuid.UUID(bytes=ref.key_min), uuid.UUID(bytes=ref.key_max)
    keys = sorted(t.id for t in world.db.all(Task.where((Task.id >= low) & (Task.id <= high))))
    return keys[len(keys) // 2]


def test_a_cut_chunk_counts_no_stat_bound(world: World) -> None:
    """At every chunk a key-only scope cuts, no Stat condition moves the count or explain()."""
    if world.db.engine.test_mode:
        pytest.skip('test mode keeps every chunk')
    world.clock.advance(minutes=30)
    refs = [r for r in world.db.engine.site.plan('task').chunks if r.key_min is not None]
    a, b = _middle(world, refs[1]), _middle(world, refs[4])
    now = world.clock()
    scopes = [
        Task.id.since('3h'),
        Task.id <= a,
        Task.id > a,
        Task.id.window(now - timedelta(hours=5, minutes=50), now - timedelta(hours=2, minutes=10)),
        (Task.id < a) | (Task.id > b),
    ]
    cuts = 0
    for scope in scopes:
        counted = {
            kind: RoleStore(
                world.db,
                kind,
                Role({Task: See(where=scope)}, budget=Budget(**{kind: 0})),
                Who(iss=ISSUER, sub=ME),
            )
            for kind in KINDS
        }
        free = RoleStore(world.db, 'free', Role({Task: See(where=scope)}), Who(iss=ISSUER, sub=ME))
        pred = free._store._scope_of(Task)
        for ref in refs:
            if keeps_all(pred, 'id', ref.key_min or b'', ref.key_max or b''):
                continue
            low, high = uuid.UUID(bytes=ref.key_min), uuid.UUID(bytes=ref.key_max)
            rows = world.db.all(Task.where((Task.id >= low) & (Task.id <= high)))
            if len(free.all(Task.where((Task.id >= low) & (Task.id <= high)))) in (0, len(rows)):
                continue  # not cut: wholly hidden or wholly shown
            cuts += 1
            bound = (Task.id >= low) & (Task.id <= high)
            for column in (Task.status, Task.owner):
                values = sorted({getattr(r, column.info.name) for r in rows})
                sweep = sorted({v for x in values for v in (x, x[:-1], x + 'z')} | {'', '~'})
                for make in (
                    lambda v, c=column: c > v,
                    lambda v, c=column: c < v,
                    lambda v, c=column: c == v,
                ):
                    for role in counted.values():
                        assert len({kept(role, Task.where(make(v) & bound)) for v in sweep}) == 1
                    shown = {
                        free.explain(Task.where(make(v) & bound)).splitlines()[-1] for v in sweep
                    }
                    assert len(shown) == 1, shown
    assert cuts >= len(scopes)


def test_the_route_at_a_cut_chunk(tmp_path: Path) -> None:
    """One hidden row in a chunk the scope cuts holds a status no visible row has. Conditions
    either side of it keep the same visible rows, and on one worker give the same aggregate to
    the last bit at every routing bar; from the plan's own chunks they would not."""
    made = build(tmp_path, hours=8, per_hour=40, seed=6)
    try:
        if made.db.engine.test_mode:
            pytest.skip('test mode keeps every chunk')
        db = made.db
        db.executor.workers = 1
        refs = [r for r in db.engine.site.plan('task').chunks if r.key_min is not None]
        cut = refs[2]
        low, high = uuid.UUID(bytes=cut.key_min), uuid.UUID(bytes=cut.key_max)
        inside = sorted(t.id for t in db.all(Task.where((Task.id >= low) & (Task.id <= high))))
        start = inside[len(inside) // 2]  # the scope begins mid-chunk
        for k in inside:
            db.set(Task, k, status='completed', duration=0.0)
        db.set(Task, inside[0], status='pending')  # hidden, and no visible row has it
        later = [r for r in refs if (r.key_min or b'') > (cut.key_max or b'')]
        duck = duckdb.connect()
        duck.execute('SET threads = 1')
        rng = random.Random(1)
        choices = [1.0, -1.0, 1e100, -1e100, 1e16, -1e16, 0.1, 3.3, 2.0**53]
        while True:
            values = [rng.choice(choices) * rng.random() for _ in later]
            summed = duck.execute('SELECT fsum(x) FROM (SELECT unnest(?) AS x)', [values])
            if summed.fetchone()[0] != math.fsum(values):  # type: ignore[index]
                break
        for ref, value in zip(later, values, strict=True):
            span = (Task.id >= uuid.UUID(bytes=ref.key_min)) & (
                Task.id <= uuid.UUID(bytes=ref.key_max)
            )
            for i, row in enumerate(db.all(Task.where(span))):
                db.set(
                    Task,
                    row.id,
                    status='queued' if i == 0 else 'completed',
                    duration=value if i == 0 else 0.0,
                )
        made.clock.advance(hours=1)
        db.engine.maintain()
        db.duck(t'SELECT count(*) FROM {Task}')
        role = RoleStore(
            db, 'from', Role({Task: See(where=Task.id >= start)}), Who(iss=ISSUER, sub=ME)
        )
        moved = []
        for bar in range(0, 600, 10):
            role._store.duck_rows, role._store.duck_rows_per_chunk = bar, 0
            for edged in (True, False):
                role._store.edged = frozenset({Task}) if edged else frozenset()
                answers = {
                    tuple(
                        sorted(
                            role.all(
                                Task.where(Task.status > v).agg(n=count(), s=total(Task.duration))
                            )[0].items()
                        )
                    )
                    for v in ('o', 'pe', 'pending', 'pz')
                }
                if edged:
                    assert len(answers) == 1, (bar, answers)
                else:
                    moved.append(len(answers) > 1)
        assert any(moved)  # judged by its Stat bounds, the cut chunk moved the sum
    finally:
        made.close()
