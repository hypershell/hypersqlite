# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""What a role with a row scope can learn about rows it cannot see, through keys.

Each path answers the same for a key whose row the scope hides as for a key that does not
exist: an insert with a key of the role's choosing (refused when the role is made), a list
insert, a hidden column left out, get and set by key, in process and over HTTP.
"""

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

from hypersqlite import MINT, Col, Key, Store, Table
from hypersqlite.errors import ScopeError
from hypersqlite.roles import Role, Roles, See, Who
from hypersqlite.server import Auth, router

SECRET = 'a-test-secret-long-enough-for-hs256-0123456789'  # tests only
ISSUER, AUDIENCE = 'notes', 'notes-api'


class Note(Table):
    id: Key[uuid.UUID] = MINT  # minted by the library on insert
    owner: Col[str]
    text: Col[str]


class Secret(Table):
    id: Key[uuid.UUID] = MINT
    owner: Col[str]
    text: Col[str]
    code: Col[str]  # hidden from the role below, and with no default


OWNED = Roles(
    writer=Role(
        {
            Note: See(
                where=lambda who: Note.owner == who.sub, insert={Note.text}, update={Note.text}
            ),
            Secret: See(
                columns={Secret.id, Secret.owner, Secret.text},
                where=lambda who: Secret.owner == who.sub,
                insert={Secret.text},
            ),
        }
    ),
)


@pytest.fixture
def notes(tmp_path: Path) -> Iterator[Store]:
    with Store(tmp_path / 'site', Note, Secret, roles=OWNED) as db:
        db.insert(Note, {'owner': 'alan', 'text': 'hidden'})
        db.members.add(ISSUER, 'ada', 'writer')
        yield db


def test_a_role_with_a_row_scope_may_not_give_the_key() -> None:
    with pytest.raises(TypeError, match="scope reads 'rack'.*may not give the key"):
        Role({Host: See(where=Host.rack == 'r1', insert={Host.name, Host.cores})})
    with pytest.raises(TypeError, match="scope reads 'owner'.*may not give the key"):
        Role({Task: See(where=Task.owner == 'ada', insert={Task.id, Task.status})})
    with pytest.raises(TypeError, match='its inserts need a key the library mints'):
        Role({Host: See(where=Host.rack == 'r1', insert={Host.cores})})  # Host's key is chosen
    Role({Host: See(where=Host.rack == 'r1')})  # read only: nothing to insert
    Role({Host: See(insert={Host.name, Host.rack, Host.cores})})  # no row scope: no hidden row
    Role({Host: See(where=Host.name == 'n01', insert={Host.name, Host.rack, Host.cores})})
    Role({Task: See(where=Task.id.since('2h'), insert={Task.id, Task.status, Task.owner})})


def test_a_callable_scope_is_checked_when_the_role_is_taken(tmp_path: Path) -> None:
    roles = Roles(
        rack=Role({Host: See(where=lambda who: Host.rack == who.sub, insert={Host.name})})
    )
    with Store(tmp_path / 'site', Host, roles=roles) as db:
        with pytest.raises(TypeError, match="scope reads 'rack'.*may not give the key"):
            db.as_role('rack', Who(iss=ISSUER, sub='r1'))


def test_an_ordinary_table_mints_its_key(notes: Store) -> None:
    made = notes.insert_many([Note(owner='ada', text='a'), Note(owner='ada', text='b')])
    assert all(n.id != MINT and n.id.version == 7 for n in made)
    assert len({n.id for n in made}) == 2
    assert notes.get(Note, made[0].id) == made[0]
    given = uuid.uuid4()
    assert notes.insert(Note, {'id': given, 'owner': 'ada', 'text': 'c'}).id == given


def test_a_scoped_role_inserts_with_minted_keys(notes: Store) -> None:
    view = notes.as_role('writer', Who(iss=ISSUER, sub='ada'))
    one = view.insert(Note, {'text': 'mine'})
    many = view.insert_many(Note, [{'text': 'x'}, {'text': 'y'}])  # nothing it chose
    assert one.owner == 'ada' and one.id != MINT
    assert [n.owner for n in many] == ['ada', 'ada']
    hidden = notes.first(Note.where(Note.owner == 'alan'))
    assert hidden is not None
    for key in (hidden.id, uuid.uuid4()):  # a hidden key and an absent one: the same refusal
        with pytest.raises(ScopeError, match='may not give Note.id'):
            view.insert(Note, {'id': key, 'text': 'probe'})
        with pytest.raises(ScopeError, match='may not give Note.id'):
            view.insert_many(Note, [{'text': 'ok'}, {'id': key, 'text': 'probe'}])


def test_get_and_set_answer_alike_for_hidden_and_absent_keys(notes: Store) -> None:
    view = notes.as_role('writer', Who(iss=ISSUER, sub='ada'))
    hidden = notes.first(Note.where(Note.owner == 'alan'))
    assert hidden is not None
    for key in (hidden.id, uuid.uuid4()):
        assert view.get(Note, key) is None
        assert view.set(Note, key, text='x') is None
    assert notes.get(Note, hidden.id) == hidden  # untouched


def test_a_hidden_column_is_not_named_when_an_insert_lacks_it(notes: Store) -> None:
    view = notes.as_role('writer', Who(iss=ISSUER, sub='ada'))
    with pytest.raises(ScopeError) as refused:
        view.insert(Secret, {'text': 'x'})
    assert 'code' not in str(refused.value)
    assert 'a column it cannot give has no default' in str(refused.value)


def _bearer(sub: str) -> dict[str, str]:
    claims = {
        'sub': sub,
        'iss': ISSUER,
        'aud': AUDIENCE,
        'exp': datetime.now(UTC) + timedelta(minutes=5),
    }
    return {'Authorization': f'Bearer {jwt.encode(claims, SECRET, algorithm="HS256")}'}


def test_over_http_hidden_and_absent_keys_answer_alike(notes: Store) -> None:
    app = Litestar(
        [router(notes, OWNED, auth=Auth(audience=AUDIENCE, issuer=ISSUER, secret=SECRET))]
    )
    hidden = notes.first(Note.where(Note.owner == 'alan'))
    assert hidden is not None
    absent = uuid.uuid4()
    with TestClient(app) as client:
        me = _bearer('ada')
        made = client.post('/note', json={'text': 'mine'}, headers=me)
        assert made.status_code == 201 and made.json()['owner'] == 'ada'
        answers: list[list[Any]] = []
        for key in (hidden.id, absent):
            single = client.post('/note', json={'id': str(key), 'text': 'p'}, headers=me)
            listed = client.post(
                '/note', json=[{'text': 'p'}, {'id': str(key), 'text': 'p'}], headers=me
            )
            fetched = client.get(f'/note/{key}', headers=me)
            changed = client.patch(f'/note/{key}', json={'text': 'p'}, headers=me)
            answers.append(
                [
                    (r.status_code, r.json()['detail'].replace(str(key), 'KEY'))
                    for r in (single, listed, fetched, changed)
                ]
            )
        assert answers[0] == answers[1]
        assert [code for code, _ in answers[0]] == [403, 403, 404, 404]
        hidden_secret = client.post('/secret', json={'text': 'x'}, headers=me)
        assert hidden_secret.status_code == 403 and 'code' not in hidden_secret.json()['detail']
    assert notes.get(Note, hidden.id) == hidden


def test_a_store_with_no_role_is_unchanged(world: World) -> None:
    # the application narrowing its own store: it holds the whole store, so a scope alone is
    # not the boundary, and a taken key raises as it always has
    import sqlite3

    narrowed = world.db.scoped(Host.rack == 'r1')
    taken = world.db.first(Host.where(Host.rack == 'r2'))
    assert taken is not None
    with pytest.raises(sqlite3.IntegrityError):
        narrowed.insert(Host, {'name': taken.name, 'rack': 'r1', 'cores': 1})


@pytest.fixture
def world(tmp_path: Path) -> Iterator[World]:
    made = build(tmp_path, hours=1, per_hour=4)
    yield made
    made.close()
