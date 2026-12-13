# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""The Server over HTTP: tokens, membership, the active role, the generated routes, the
markers, and every attempt around a role refused with its status code."""

import stat
import uuid
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import jwt
import msgspec
import pytest
from litestar import Litestar, get
from litestar.testing import TestClient
from test_roles import ISSUER, ME, ROLES, must
from world import Host, Task, World, build

from hypersqlite import count, server
from hypersqlite.ids import id_floor
from hypersqlite.roles import Budget, Role, Roles, RoleStore, See, Who
from hypersqlite.server import Auth, Claims, Filter, Page, Scoped, make_key, router, sign

SECRET = 'a-test-secret-long-enough-for-hs256-0123456789'  # tests only
AUDIENCE = 'tasks-api'


@pytest.fixture
def world(tmp_path: Path) -> Iterator[World]:
    made = build(tmp_path, hours=4, per_hour=40)
    made.db.roles = ROLES
    made.db.members.add(ISSUER, ME, 'owner')
    made.db.members.add(ISSUER, ME, 'analyst')
    made.db.members.add(ISSUER, 'grace', 'owner')
    made.db.members.add(ISSUER, 'eve', 'analyst')
    yield made
    made.close()


def auth() -> Auth:
    return Auth(audience=AUDIENCE, issuer=ISSUER, secret=SECRET)


@pytest.fixture
def client(world: World) -> Iterator[TestClient[Litestar]]:
    app = Litestar(route_handlers=[router(world.db, ROLES, auth=auth())])
    with TestClient(app) as made:
        yield made


def token(sub: str | None = ME, **claims: Any) -> str:
    now = datetime.now(UTC)
    body = {'sub': sub, 'iss': ISSUER, 'aud': AUDIENCE, 'exp': now + timedelta(minutes=5)}
    body.update(claims)
    return jwt.encode({k: v for k, v in body.items() if v is not None}, SECRET, algorithm='HS256')


def headers(sub: str | None = ME, role: str | None = None, **claims: Any) -> dict[str, str]:
    out = {'Authorization': f'Bearer {token(sub, **claims)}'}
    if role:
        out['X-Role'] = role
    return out


def lines(body: bytes) -> list[dict[str, Any]]:
    return [msgspec.json.decode(line) for line in body.splitlines() if line]


def oracle_ids(world: World, sql: str, params: tuple = ()) -> list[str]:
    return [str(uuid.UUID(bytes=r[0])) for r in world.oracle.execute(sql, params)]


# ---------------------------------------------------------------- who, and which role


def test_tokens_are_verified(client: TestClient[Litestar]) -> None:
    assert client.get('/task').status_code == 401
    assert client.get('/task', headers={'Authorization': 'Basic x'}).status_code == 401
    refused = [
        headers(aud='another-api'),
        headers(iss='elsewhere'),
        headers(exp=datetime.now(UTC) - timedelta(minutes=1)),
        headers(sub=None),
        headers(aud=None),
        {'Authorization': f'Bearer {token()[:-4]}AAAA'},  # signature
        {
            'Authorization': 'Bearer '
            + jwt.encode(
                {'sub': ME, 'iss': ISSUER, 'aud': AUDIENCE, 'exp': 2**40},
                'x' * 40,
                algorithm='HS256',
            )
        },  # fmt: skip
    ]
    for given in refused:
        found = client.get('/task', headers=given)
        assert found.status_code == 401, given
    assert client.get('/task', headers=headers()).status_code == 200


def test_membership_and_the_active_role(client: TestClient[Litestar], world: World) -> None:
    assert client.get('/task', headers=headers('mallory')).status_code == 403  # no membership
    assert client.get('/task', headers=headers('eve', 'owner')).status_code == 403  # not held
    assert client.get('/task', headers=headers(ME, 'admin')).status_code == 400  # no such role
    assert client.get('/_schema', headers=headers()).json()['role'] == 'owner'  # the default
    assert client.get('/_schema', headers=headers(ME, 'analyst')).json()['role'] == 'analyst'
    assert client.get('/_schema', headers=headers('eve')).json()['role'] == 'analyst'  # the one
    world.db.members.add('elsewhere', 'mallory', 'owner')
    assert client.get('/task', headers=headers('mallory')).status_code == 403  # another issuer

    roles = Roles(owner=ROLES['owner'], analyst=ROLES['analyst'])  # no default
    app = Litestar(route_handlers=[router(world.db, roles, auth=auth())])
    with TestClient(app) as bare:
        found = bare.get('/task', headers=headers(ME))
        assert found.status_code == 400 and 'X-Role' in found.text
        assert bare.get('/task', headers=headers('eve')).status_code == 200


def test_the_schema_is_the_roles(client: TestClient[Litestar]) -> None:
    mine = client.get('/_schema', headers=headers()).json()
    assert set(mine['models']) == {'task', 'host'}
    theirs = client.get('/_schema', headers=headers('eve')).json()['models']
    assert list(theirs) == ['task']
    assert [c['name'] for c in theirs['task']['columns']] == ['id', 'status', 'duration']


# ---------------------------------------------------------------- reads


def test_search_equals_the_oracle(client: TestClient[Litestar], world: World) -> None:
    found = client.get('/task', params={'size': 1000}, headers=headers())
    assert found.headers['content-type'].startswith('application/x-ndjson')
    want = oracle_ids(world, 'SELECT id FROM task WHERE owner = ? ORDER BY id DESC', (ME,))
    assert [r['id'] for r in lines(found.content)] == want
    failed = client.get('/task', params={'status': 'failed', 'size': 1000}, headers=headers())
    want = oracle_ids(
        world, "SELECT id FROM task WHERE owner = ? AND status = 'failed' ORDER BY id DESC", (ME,)
    )
    assert [r['id'] for r in lines(failed.content)] == want
    both = client.get(
        '/task?status=failed&status=queued&size=1000', headers=headers()
    )  # repeated: IN
    want = oracle_ids(
        world,
        "SELECT id FROM task WHERE owner = ? AND status IN ('failed', 'queued') ORDER BY id DESC",
        (ME,),
    )
    assert [r['id'] for r in lines(both.content)] == want
    since = client.get('/task', params={'since': '1h', 'size': 1000}, headers=headers('eve'))
    floor = id_floor(world.clock() - timedelta(hours=1)).bytes
    want = oracle_ids(world, 'SELECT id FROM task WHERE id >= ? ORDER BY id DESC', (floor,))
    rows = lines(since.content)
    assert [r['id'] for r in rows] == want
    assert all(r.keys() == {'id', 'status', 'duration'} for r in rows)  # the projection


def test_search_pages_and_streams(
    client: TestClient[Litestar], world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(server, 'PAGE', 7)  # several reads per response
    want = oracle_ids(world, 'SELECT id FROM task WHERE owner = ? ORDER BY id DESC', (ME,))
    first = lines(client.get('/task', params={'size': 20}, headers=headers()).content)
    assert [r['id'] for r in first] == want[:20]
    after = first[-1]['id']
    second = lines(
        client.get('/task', params={'size': 20, 'after': after}, headers=headers()).content
    )
    assert [r['id'] for r in second] == want[20:40]
    packed = client.get(
        '/task', params={'size': 15}, headers={**headers(), 'Accept': 'application/msgpack'}
    )
    assert packed.headers['content-type'].startswith('application/msgpack')
    decoded = _unpack_all(packed.content)  # one MessagePack value per row, back to back
    assert [r['id'] for r in decoded] == want[:15]
    assert client.get('/task', params={'size': 0}, headers=headers()).status_code == 400
    assert client.get('/task', params={'after': 'nope'}, headers=headers()).status_code == 400


def _unpack_all(data: bytes) -> list[Any]:
    """A run of MessagePack values, one after another."""
    import io

    out, buffer = [], io.BytesIO(data)
    decoder = msgspec.msgpack.Decoder()
    while buffer.tell() < len(data):
        start = buffer.tell()
        for end in range(start + 1, len(data) + 1):
            try:
                out.append(decoder.decode(data[start:end]))
            except msgspec.DecodeError:
                continue
            buffer.seek(end)
            break
        else:
            raise AssertionError('trailing bytes')
    return out


def test_get_by_key(client: TestClient[Litestar], world: World) -> None:
    mine = oracle_ids(world, 'SELECT id FROM task WHERE owner = ? LIMIT 1', (ME,))[0]
    theirs = oracle_ids(world, 'SELECT id FROM task WHERE owner != ? LIMIT 1', (ME,))[0]
    found = client.get(f'/task/{mine}', headers=headers())
    assert found.status_code == 200 and found.json()['owner'] == ME
    assert client.get(f'/task/{theirs}', headers=headers()).status_code == 404  # hidden
    assert client.get(f'/task/{uuid.UUID(int=5)}', headers=headers()).status_code == 404
    assert client.get('/task/not-a-key', headers=headers()).status_code == 404
    recent = oracle_ids(world, 'SELECT id FROM task ORDER BY id DESC LIMIT 1')[0]
    projected = client.get(f'/task/{recent}', headers=headers('eve')).json()
    assert projected.keys() == {'id', 'status', 'duration'}
    assert client.get('/host/n01', headers=headers()).json()['rack'] == 'r2'
    assert client.get('/host/n01', headers=headers('eve')).status_code == 403  # not its model
    packed = client.get(f'/task/{mine}', headers={**headers(), 'Accept': 'application/msgpack'})
    assert msgspec.msgpack.decode(packed.content)['owner'] == ME


# ---------------------------------------------------------------- hidden columns, refused


def test_hidden_columns_cannot_be_named(client: TestClient[Litestar]) -> None:
    for params in ({'owner': ME}, {'exit_code': '0'}, {'args': 'x'}, {'nope': '1'}):
        found = client.get('/task', params=params, headers=headers('eve'))
        assert found.status_code == 400, params
        assert 'not a filter' in found.text
    assert client.get('/task', params={'owner': ME}, headers=headers()).status_code == 200
    assert client.get('/task', params={'host': 'n01'}, headers=headers()).status_code == 400
    assert client.get('/task', params={'since': 'soon'}, headers=headers()).status_code == 400
    assert client.get('/task', params={'since': '99999d'}, headers=headers()).status_code == 400


# ---------------------------------------------------------------- writes


def test_writes(client: TestClient[Litestar], world: World) -> None:
    made = client.post('/task', json={'status': 'queued'}, headers=headers())
    assert made.status_code == 201
    row = made.json()
    assert row['owner'] == ME  # stamped from the scope
    many = client.post(
        '/task', json=[{'status': 'queued'}, {'status': 'running'}], headers=headers()
    )
    assert many.status_code == 201 and [r['owner'] for r in many.json()] == [ME, ME]
    refused = [
        ({'status': 'queued', 'owner': 'grace'}, 403),  # not a column it may give
        ({'status': 'queued', 'exit_code': 1}, 403),
        ({'status': 3}, 400),  # the wrong type
        ({'status': 'queued', 'colour': 'red'}, 400),  # no such column
        ({}, 400),  # status has no default
    ]
    for body, code in refused:
        found = client.post('/task', json=body, headers=headers())
        assert found.status_code == code, (body, found.text)
    assert client.post('/task', content=b'{', headers=headers()).status_code == 400
    assert (
        client.post('/task', json={'status': 'queued'}, headers=headers('eve')).status_code == 403
    )

    key = row['id']
    changed = client.patch(f'/task/{key}', json={'status': 'running'}, headers=headers())
    assert changed.status_code == 200 and changed.json()['status'] == 'running'
    assert must(world.db.get(Task, uuid.UUID(key))).status == 'running'
    assert client.patch(f'/task/{key}', json={'exit_code': 1}, headers=headers()).status_code == 403
    assert client.patch(f'/task/{key}', json={}, headers=headers()).status_code == 400
    assert (
        client.patch(f'/task/{key}', json={'status': 'x'}, headers=headers('grace')).status_code
        == 404
    )
    assert must(world.db.get(Task, uuid.UUID(key))).status == 'running'
    assert (
        client.patch(f'/task/{key}', json={'status': 'x'}, headers=headers('eve')).status_code
        == 403
    )
    assert client.patch(f'/task/{key}', json={'id': key}, headers=headers()).status_code == 400


# ---------------------------------------------------------------- budgets


def test_budgets_answer_403(world: World) -> None:
    if world.db.engine.test_mode:
        pytest.skip('test mode keeps every chunk: a narrowed query is over the budget too')
    roles = Roles(tight=Role({Task: See()}, budget=Budget(chunks=2)))
    world.db.members.add(ISSUER, 'tess', 'tight')
    app = Litestar(route_handlers=[router(world.db, roles, auth=auth())])
    with TestClient(app) as made:
        found = made.get('/task', headers=headers('tess'))
        assert found.status_code == 403 and 'chunks' in found.text
        assert (
            made.get('/task', params={'since': '10m'}, headers=headers('tess')).status_code == 200
        )


# ---------------------------------------------------------------- own handlers, and keys


def test_own_handlers_get_the_narrowed_store(world: World) -> None:
    @get('/stats')
    async def stats(db: Scoped[RoleStore], where: Filter[Task], who: Claims) -> dict[str, Any]:
        rows = db.all(
            Task.where(where).agg(n=count()) if where is not None else Task.where().agg(n=count())
        )
        return {'n': rows[0]['n'], 'sub': who.sub, 'role': db.name}

    @get('/recent')
    async def recent(db: Scoped[RoleStore], page: Page) -> list[str]:
        return [str(t.id) for t in db.all(Task.where().page(page))]

    app = Litestar([stats, recent], plugins=[server.Server(world.db, ROLES, auth=auth())])
    with TestClient(app) as made:
        mine = world.oracle.execute('SELECT count(*) FROM task WHERE owner = ?', (ME,)).fetchone()
        found = made.get('/stats', headers=headers()).json()
        assert found == {'n': mine[0], 'sub': ME, 'role': 'owner'}
        failed = world.oracle.execute(
            "SELECT count(*) FROM task WHERE owner = ? AND status = 'failed'", (ME,)
        ).fetchone()
        assert made.get('/stats?status=failed', headers=headers()).json()['n'] == failed[0]
        assert made.get('/stats?owner=x', headers=headers('eve')).status_code == 400
        assert made.get('/stats').status_code == 401
        assert len(made.get('/recent?size=3', headers=headers()).json()) == 3
        assert made.get('/task', headers=headers()).status_code == 200  # the routes, too


def test_own_key_signs_and_verifies(tmp_path: Path) -> None:
    key = tmp_path / 'lib' / 'server-key.pem'
    assert make_key(key)
    assert not make_key(key)  # kept
    assert stat.S_IMODE(key.stat().st_mode) == 0o600
    signed = sign(key, sub=ME, issuer=ISSUER, audience=AUDIENCE)
    own = Auth.own(key, audience=AUDIENCE, issuer=ISSUER)
    assert own.verify(signed) == Who(iss=ISSUER, sub=ME, claims=own.verify(signed).claims)
    assert jwt.get_unverified_header(signed)['alg'] == 'EdDSA'
    other = tmp_path / 'other.pem'
    make_key(other)
    from litestar.exceptions import NotAuthorizedException

    with pytest.raises(NotAuthorizedException):
        Auth.own(other, audience=AUDIENCE, issuer=ISSUER).verify(signed)
    with pytest.raises(NotAuthorizedException):
        Auth.own(key, audience='else', issuer=ISSUER).verify(signed)
    stale = sign(key, sub=ME, issuer=ISSUER, audience=AUDIENCE, ttl=timedelta(seconds=-1))
    with pytest.raises(NotAuthorizedException):
        own.verify(stale)
    with pytest.raises(ValueError, match='exactly one'):
        Auth(audience='a', issuer='b')
    with pytest.raises(ValueError, match='exactly one'):
        Auth(audience='a', issuer='b', secret='x', jwks='https://example.org/jwks')


def test_auth_from_the_environment(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    key = tmp_path / 'key.pem'
    make_key(key)
    from cryptography.hazmat.primitives import serialization

    private = serialization.load_pem_private_key(key.read_bytes(), password=None)
    public = private.public_key().public_bytes(
        serialization.Encoding.PEM, serialization.PublicFormat.SubjectPublicKeyInfo
    )
    (tmp_path / 'public.pem').write_bytes(public)
    monkeypatch.delenv('HYPERSQLITE_SERVER_AUDIENCE', raising=False)
    with pytest.raises(ValueError, match='AUDIENCE'):
        Auth.from_environ()
    monkeypatch.setenv('HYPERSQLITE_SERVER_AUDIENCE', AUDIENCE)
    monkeypatch.setenv('HYPERSQLITE_SERVER_ISSUER', ISSUER)
    monkeypatch.setenv('HYPERSQLITE_SERVER_PUBLIC_KEY', str(tmp_path / 'public.pem'))
    found = Auth.from_environ().verify(sign(key, sub=ME, issuer=ISSUER, audience=AUDIENCE))
    assert found.sub == ME
    monkeypatch.setenv('HYPERSQLITE_SERVER_PUBLIC_KEY', public.decode())
    assert (
        Auth.from_environ().verify(sign(key, sub='x', issuer=ISSUER, audience=AUDIENCE)).sub == 'x'
    )


def test_review_findings_over_http(world: World) -> None:
    from cryptography.hazmat.primitives.asymmetric import rsa

    roles = Roles(
        owner=ROLES['owner'],
        rack=Role({Host: See(insert={Host.name, Host.rack, Host.cores})}),  # no row scope
    )
    world.db.members.add(ISSUER, 'rhea', 'rack')

    @get('/whoami')
    async def whoami(who: Claims) -> dict[str, str]:
        return {'sub': who.sub}

    own = Path(world.folder) / 'own.pem'
    make_key(own)
    app = Litestar(
        [whoami],
        plugins=[
            server.Server(world.db, roles, auth=Auth.own(own, audience=AUDIENCE, issuer=ISSUER))
        ],
    )
    with TestClient(app) as made:
        rsa_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
        claims = {
            'sub': ME,
            'iss': ISSUER,
            'aud': AUDIENCE,
            'exp': datetime.now(UTC) + timedelta(minutes=5),
        }
        wrong = jwt.encode(claims, rsa_key, algorithm='RS256')  # an RSA token, an Ed25519 key
        assert made.get('/whoami', headers={'Authorization': f'Bearer {wrong}'}).status_code == 401

        def bearer(sub: str) -> dict[str, str]:
            return {
                'Authorization': f'Bearer {sign(own, sub=sub, issuer=ISSUER, audience=AUDIENCE)}'
            }

        assert made.get('/whoami', headers=bearer('mallory')).status_code == 403  # no role held
        assert made.get('/whoami', headers=bearer(ME)).json() == {'sub': ME}
        body = {'rack': 'r1', 'cores': 8}
        taken = made.post('/host', json={'name': 'n01', **body}, headers=bearer('rhea'))
        fresh = made.post('/host', json={'name': 'n77', **body}, headers=bearer('rhea'))
        assert (taken.status_code, fresh.status_code) == (409, 201)  # a taken key, not a 500
        assert taken.json()['detail'] == 'conflict: a row with this key exists'  # not SQLite's
        assert made.get('/task', params={'status': ''}, headers=bearer(ME)).status_code == 200
        assert made.get('/host', params={'cores': ''}, headers=bearer('rhea')).status_code == 400
        assert made.get('/task', params={'exit_code': ''}, headers=bearer(ME)).status_code == 400
        assert made.get('/task', params={'bogus': ''}, headers=bearer(ME)).status_code == 400
        assert made.get('/task', headers=bearer('rhea')).status_code == 403  # a model not seen
