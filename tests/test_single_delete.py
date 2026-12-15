# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""A single delete whose row's chunk `drop_before` removes while the call runs: no row went.

Between the key being found and the write, the chunk can leave the index in two places: before
`write_chunk` reads its tracking row, or before the claim on it. Either way `delete` answers
False, as `set` answers None, for every caller, and the route answers 404.
"""

import asyncio
import sqlite3
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from datetime import timedelta
from pathlib import Path
from typing import Any

import pytest
from litestar import Litestar
from litestar.testing import TestClient
from test_role_writes import AUDIENCE, ISSUER, ME, ROLES, SECRET, _token
from world import Task, World, build

from hypersqlite.errors import ScopeError
from hypersqlite.ids import as_uuid, id_time
from hypersqlite.roles import Who
from hypersqlite.server import Auth, router
from hypersqlite.site import Site

WHERE = ('lookup', 'claim')  # where the chunk leaves: before write_chunk reads it, or its claim


@pytest.fixture
def world(tmp_path: Path) -> Iterator[World]:
    made = build(tmp_path, hours=6, per_hour=20)
    made.db.roles = ROLES
    for name in ROLES:
        made.db.members.add(ISSUER, ME, name)
    yield made
    made.close()


def oldest(world: World) -> Any:
    """My oldest row's key: in a sealed chunk that drop_before can drop whole."""
    return min(t.id for t in world.db.all(Task.where(Task.owner == ME)))


def its_end(world: World, key: Any) -> Any:
    """A time just past the last key of the chunk holding `key`."""
    for ref in world.db.engine.site.plan('task', None, prune=False).chunks:
        if ref.key_min is not None and ref.key_max is not None:
            if ref.key_min <= key.bytes <= ref.key_max:
                assert ref.state == 'sealed' and not ref.dirty
                return id_time(as_uuid(ref.key_max)) + timedelta(milliseconds=1)
    raise AssertionError('no sealed chunk holds the key')


@contextmanager
def dropped_mid_call(
    world: World, key: Any, where: str, monkeypatch: pytest.MonkeyPatch
) -> Iterator[list[Any]]:
    """drop_before removes the key's chunk once the key is found, before the chunk is written."""
    when = its_end(world, key)
    fired: list[Any] = []
    with monkeypatch.context() as patch:
        if where == 'lookup':
            real = Site.write_chunk

            def write_chunk(self, table, chunk_id, **kwargs):  # type: ignore[no-untyped-def]
                if not fired:
                    fired.append(chunk_id)
                    self.drop_before(table, when)
                return real(self, table, chunk_id, **kwargs)

            patch.setattr(Site, 'write_chunk', write_chunk)
        else:
            cycle = Site._dirty_cycle

            def dirty_cycle(self, info, chunk_id, **kwargs):  # type: ignore[no-untyped-def]
                if not fired:
                    fired.append(chunk_id)
                    self.drop_before(info.name, when)
                yield from cycle(self, info, chunk_id, **kwargs)

            patch.setattr(Site, '_dirty_cycle', dirty_cycle)
        yield fired
    assert fired, 'the chunk was not dropped mid-call'


@pytest.mark.parametrize(
    ('where', 'raised'), [('lookup', 'no chunk'), ('claim', 'no longer registered')]
)
def test_the_two_errors_a_dropped_chunk_raises_under_delete(
    world: World, where: str, raised: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    db, key = world.db, oldest(world)
    with dropped_mid_call(world, key, where, monkeypatch), pytest.raises(KeyError, match=raised):
        db._keyed(Task, [key], db._deleter(Task), recount=True, raises=True)


CALLERS: dict[str, Callable[[World, Any], bool]] = {
    'store': lambda w, k: w.db.delete(Task, k),
    'scoped': lambda w, k: w.db.scoped(Task.owner == ME).delete(Task, k),
    'role': lambda w, k: w.db.as_role('keeper', Who(iss=ISSUER, sub=ME)).delete(Task, k),
    'aio': lambda w, k: asyncio.run(w.db.aio.delete(Task, k)),
}


@pytest.mark.parametrize('where', WHERE)
@pytest.mark.parametrize('caller', CALLERS)
def test_a_dropped_chunk_is_no_row(
    world: World, caller: str, where: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    key = oldest(world)
    with dropped_mid_call(world, key, where, monkeypatch):
        assert CALLERS[caller](world, key) is False
    assert world.db.get(Task, key) is None  # gone: False is true


@pytest.mark.parametrize('where', WHERE)
def test_the_route_answers_404_as_for_no_row(
    world: World, where: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    key = oldest(world)
    chunk_ids: list[Any] = []
    auth = Auth(audience=AUDIENCE, issuer=ISSUER, secret=SECRET)
    app = Litestar(route_handlers=[router(world.db, ROLES, auth=auth)])
    with TestClient(app) as client:
        with dropped_mid_call(world, key, where, monkeypatch) as fired:
            found = client.delete(f'/task/{key}', headers=_token('keeper'))
        chunk_ids += fired
        again = client.delete(f'/task/{key}', headers=_token('keeper'))  # no row, plainly
    assert found.status_code == again.status_code == 404
    assert found.json() == again.json() == {'status_code': 404, 'detail': f'no Task {key}'}
    assert not [c for c in chunk_ids if str(c) in found.text or c.hex in found.text]


def test_what_delete_raised_before_it_still_raises(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    db, key = world.db, oldest(world)
    real = Site.write_chunk
    for error in (sqlite3.OperationalError('database is locked'), KeyError('not a drop')):

        def failing(self, table, chunk_id, _error=error, **kwargs):  # type: ignore[no-untyped-def]
            raise _error

        monkeypatch.setattr(Site, 'write_chunk', failing)
        with pytest.raises(type(error)):  # the row is still there: raised as it was
            db.delete(Task, key)
    monkeypatch.setattr(Site, 'write_chunk', real)
    assert db.get(Task, key) is not None
    with pytest.raises(ScopeError, match='may not delete'):
        db.as_role('reader', Who(iss=ISSUER, sub=ME)).delete(Task, key)


@pytest.mark.parametrize('where', WHERE)
def test_a_bulk_delete_still_reports_the_failure(
    world: World, where: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    key = oldest(world)
    with dropped_mid_call(world, key, where, monkeypatch):
        report = world.db.delete_many(Task, [key])
    assert not report.complete and report.rows == 0 and report.missing == []
    assert [text.split(':')[0] for text in report.failed.values()] == ['KeyError']
