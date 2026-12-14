# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""A role with a row scope gets a bulk write's report with no chunk in it.

A size-rotated chunk is named after the largest key in the chunk before it, so a chunk's id can
tell a key the role cannot see; a failure's text can name a chunk or its file. The store, and a
role with no row scope on the model, keep `WriteReport` as it is.
"""

import sqlite3
import uuid
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any

import pytest
from world import Host, Task, World, build

from hypersqlite import RoleReport, WriteReport
from hypersqlite.roles import Role, Roles, RoleStore, See, Who
from hypersqlite.store import Store

ISSUER, ME = 'tasks', 'ada'


def mine(who: Who) -> Any:
    return Task.owner == who.sub


ROLES = Roles(
    keeper=Role(
        {
            Task: See(where=mine, update={Task.duration}, delete=True),
            Host: See(where=Host.rack == 'r1', update={Host.cores}, delete=True),
        }
    ),
    recent=Role({Task: See(where=Task.id.since('3h'), update={Task.duration}, delete=True)}),
    open=Role(
        {
            Task: See(update={Task.duration}, delete=True),
            Host: See(update={Host.cores}, delete=True),
        }
    ),
)

Call = Callable[[RoleStore | Store, list[Any]], Any]
CALLS: dict[str, Call] = {
    'set_where': lambda r, ks: r.set_where(Task.where(Task.status == 'completed'), duration=2.5),
    'set_many': lambda r, ks: r.set_many(Task, {k: {'duration': 2.5} for k in ks}),
    'delete_many': lambda r, ks: r.delete_many(Task, ks),
    'delete_where': lambda r, ks: r.delete_where(Task.where(Task.status == 'completed')),
}
RACK_ONE = {'n02', 'n04', 'n06'}  # the hosts the keeper's scope keeps
HOST_CALLS: dict[str, Call] = {
    'set_where': lambda r, ks: r.set_where(Host.where(Host.cores > 0), cores=7),
    'set_many': lambda r, ks: r.set_many(Host, {k: {'cores': 7} for k in ks}),
    'delete_many': lambda r, ks: r.delete_many(Host, ks),
    'delete_where': lambda r, ks: r.delete_where(Host.where(Host.cores > 0)),
}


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


def given(world: World) -> list[Any]:
    """My completed tasks' keys, then two keys the scope hides."""
    own = world.db.all(Task.where((Task.owner == ME) & (Task.status == 'completed')))
    theirs = world.db.all(Task.where(Task.owner != ME))
    return [t.id for t in own] + [t.id for t in theirs[:2]]


def chunk_ids(world: World) -> set[str]:
    """Every chunk id of the task table, as text and as hex."""
    refs = world.db.engine.site.plan('task', None, prune=False).chunks
    return {form for ref in refs for form in (str(ref.id), ref.id.hex)}


def names_no_chunk(world: World, report: Any) -> None:
    assert isinstance(report, RoleReport) and not hasattr(report, 'chunks')
    shown = repr(report)
    assert not [c for c in chunk_ids(world) if c in shown]
    assert all(isinstance(at, int) for at in report.failed)
    assert all('chunk' not in text and '/' not in text for text in report.failed.values())


@contextmanager
def second_chunk_fails(world: World, monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    """The second chunk a call writes raises as the engine's claim does when a chunk went."""
    site = type(world.db.engine.site)
    real = site.write_chunk
    calls: list[Any] = []

    def failing(self, table, chunk_id, **kwargs):  # type: ignore[no-untyped-def]
        calls.append(chunk_id)
        if len(calls) == 2:
            raise KeyError(f'chunk {chunk_id} is no longer registered in {world.folder}/index.db')
        return real(self, table, chunk_id, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(site, 'write_chunk', failing)
        yield
    assert len(calls) == 2  # the call wrote one chunk, then stopped at the second


@pytest.mark.parametrize('name', CALLS)
def test_a_row_scoped_role_gets_a_report_with_no_chunk(world: World, name: str) -> None:
    keys = given(world)
    report = CALLS[name](view(world, 'keeper'), keys)
    names_no_chunk(world, report)
    assert report.complete and report.rows == len(keys) - 2
    if name.endswith('_many'):
        assert report.missing == keys[-2:]  # hidden, as a key with no row


@pytest.mark.parametrize('name', CALLS)
def test_a_scope_on_the_key_alone_is_a_row_scope(world: World, name: str) -> None:
    report = CALLS[name](view(world, 'recent'), given(world))
    names_no_chunk(world, report)
    assert report.complete and report.rows > 0


@pytest.mark.parametrize('name', CALLS)
def test_a_role_made_from_a_scoped_store_has_its_row_scope(world: World, name: str) -> None:
    store = world.db.scoped(Task.owner == ME)
    report = CALLS[name](store.as_role('open', Who(iss=ISSUER, sub=ME)), given(world))
    names_no_chunk(world, report)
    assert type(CALLS[name](store, given(world))) is WriteReport  # the scoped store itself


@pytest.mark.parametrize('name', CALLS)
def test_a_failure_is_keyed_by_its_position_and_names_no_chunk(
    world: World, name: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    keys = given(world)
    with second_chunk_fails(world, monkeypatch):
        report = CALLS[name](view(world, 'keeper'), keys)
    names_no_chunk(world, report)
    assert not report.complete and report.failed == {1: 'KeyError'}  # one chunk committed first
    assert 0 < report.rows < len(keys) - 2
    with second_chunk_fails(world, monkeypatch):
        store = CALLS[name](view(world, 'open'), keys)  # no row scope: the store's report
    assert isinstance(store, WriteReport) and len(store.chunks) == 1
    assert [type(c) for c in store.failed] == [uuid.UUID]  # keyed by its chunk, as built


@pytest.mark.parametrize('name', CALLS)
def test_a_role_with_no_row_scope_keeps_the_store_report(world: World, name: str) -> None:
    report = CALLS[name](view(world, 'open'), given(world))
    assert type(report) is WriteReport and report.complete and report.chunks


@pytest.mark.parametrize('name', HOST_CALLS)
def test_an_ordinary_table_inside_a_transaction(world: World, name: str) -> None:
    keys = [h.name for h in world.db.all(Host.where())]
    with view(world, 'keeper').transaction() as tx:
        report = HOST_CALLS[name](tx, keys)
    names_no_chunk(world, report)
    assert report.complete and report.rows == len(RACK_ONE)
    if name.endswith('_many'):
        assert report.missing == [k for k in keys if k not in RACK_ONE]  # hidden
    with view(world, 'open').transaction() as tx:
        assert type(HOST_CALLS[name](tx, keys)) is WriteReport


@pytest.mark.parametrize('name', HOST_CALLS)
def test_an_ordinary_table_failure_is_at_position_zero(
    world: World, name: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    keys = [h.name for h in world.db.all(Host.where())]
    folder = world.folder

    @contextmanager
    def locked(self: Store) -> Iterator[sqlite3.Connection]:
        raise sqlite3.OperationalError(f'unable to open database file {folder}/index.db')
        yield  # pragma: no cover

    monkeypatch.setattr(Store, '_ordinary', locked)
    report = HOST_CALLS[name](view(world, 'keeper'), keys)
    names_no_chunk(world, report)
    assert report.failed == {0: 'OperationalError'} and report.rows == 0
    with view(world, 'keeper').transaction() as tx:  # inside a block, the same
        report = HOST_CALLS[name](tx, keys)
    names_no_chunk(world, report)
    assert report.failed == {0: 'OperationalError'} and report.rows == 0
