# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

# Prototype, not the API: the ORM exploration round (interfaces/orm/README.md).

"""The scenario sheet's five routes on the ORM prototype, scoped by the caller's JWT.

    POST  /tasks                    a task for the caller (owner: the token's sub)
    GET   /tasks/{id}               one task, 404 when absent or another owner's
    PATCH /tasks/{id}               set columns; 404 as above, 403 to move it out of scope
    GET   /tasks?status=&since=     newest first, a uuid7 cursor (?after=&size=)
    GET   /stats                    per status: count and mean duration (the DuckDB hatch)

Every route takes `db: Scoped[Store]`: what it reads and writes is the caller's rows only.
Run it on the fixture with E18 (experiments/e18_scope_service.py), or serve `app_for_fixture()`.
"""

from uuid import UUID

import msgspec
from litestar import Litestar, get, patch, post
from litestar.exceptions import NotFoundException, ValidationException
from msgspec import UNSET, UnsetType
from orm_proto import store as sync
from orm_proto.aio import Store
from orm_proto.fixture import Task
from orm_proto.service import Claims, Filter, Page, Scoped, Service

__all__ = ['NewTask', 'TaskPatch', 'StatusRow', 'ROUTES', 'create_app', 'app_for_fixture']


class NewTask(msgspec.Struct, kw_only=True, forbid_unknown_fields=True):
    """POST body. No id (the store mints it); owner defaults to the caller."""

    status: str = 'queued'
    host: str | None = None
    args: str = ''
    owner: str | UnsetType = UNSET  # another owner: the store refuses it (403)


class TaskPatch(msgspec.Struct, kw_only=True, forbid_unknown_fields=True):
    """PATCH body: the columns to set. The key is not among them."""

    status: str | UnsetType = UNSET
    exit_code: int | None | UnsetType = UNSET
    duration: float | None | UnsetType = UNSET
    host: str | None | UnsetType = UNSET
    owner: str | UnsetType = UNSET


class StatusRow(msgspec.Struct):
    status: str
    count: int
    mean_duration: float | None


@post('/tasks')
async def create(db: Scoped[Store], data: NewTask, claims: Claims) -> Task:
    owner = claims.sub if data.owner is UNSET else data.owner
    return await db.insert(Task(owner=owner, status=data.status, host=data.host, args=data.args))


@get('/tasks/{task_id:uuid}')
async def read(db: Scoped[Store], task_id: UUID) -> Task:
    if (row := await db.get(Task, task_id)) is None:
        raise NotFoundException()
    return row


@patch('/tasks/{task_id:uuid}')
async def update(db: Scoped[Store], task_id: UUID, data: TaskPatch) -> Task:
    values = {k: v for k, v in msgspec.structs.asdict(data).items() if v is not UNSET}
    if not values:
        raise ValidationException('nothing to set')
    if (row := await db.set(Task, task_id, **values)) is None:
        raise NotFoundException()
    return row


@get('/tasks')
async def search(db: Scoped[Store], f: Filter[Task], page: Page[Task]) -> list[Task]:
    return await db.all(Task.where(f).page(page))


@get('/stats')
async def stats(db: Scoped[Store]) -> list[StatusRow]:
    return await db.duck(
        t"""SELECT status, count(*) AS count, avg(duration) AS mean_duration
            FROM {Task} GROUP BY status ORDER BY status""",
        into=StatusRow,
    )


ROUTES = [create, read, update, search, stats]


def by_owner(claims: Claims) -> tuple:
    """The scope: the caller's own tasks."""
    return (Task.owner == claims.sub,)


def create_app(store: sync.Store, secret: str) -> tuple[Litestar, Service]:
    """The app over a store, and its Service (which also issues tokens, for tests)."""
    service = Service(store, secret=secret, scope=by_owner)
    return Litestar(ROUTES, plugins=[service], debug=False), service


def app_for_fixture() -> Litestar:
    """The app on fixture.build()'s invented data, with a throwaway signing key."""
    import secrets

    from orm_proto.fixture import build

    world = build()
    app, _ = create_app(world.db, secrets.token_urlsafe(32))
    app.on_shutdown.append(world.close)
    return app
