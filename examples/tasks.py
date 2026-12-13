# /// script
# requires-python = ">=3.14"
# dependencies = ["hypersqlite[server]"]
#
# [tool.uv.sources]
# hypersqlite = { path = "..", editable = true }
# ///
# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""A task service in one file: models, roles, commands and an HTTP API.

    uv run tasks.py seed 500            # invented tasks for ada, grace and alan
    uv run tasks.py role add ada owner
    uv run tasks.py role add grace analyst
    uv run tasks.py token ada           # an identity token, signed with the app's own key
    uv run tasks.py serve               # http://127.0.0.1:8000
    uv run tasks.py db chunks task
    uv run tasks.py config get server.port

    curl -H "Authorization: Bearer $TOKEN" 'http://127.0.0.1:8000/task?status=failed&size=5'
    curl -H "Authorization: Bearer $TOKEN" http://127.0.0.1:8000/summary?since=1d

The site lives in the program's lib directory unless `database.path` says otherwise
(TASKS_DATABASE_PATH in the environment); `config` shows and edits the settings.
"""

import asyncio
import random

import msgspec
from cmdkit.app import Application, ApplicationGroup
from cmdkit.commands import ConfigCommand
from cmdkit.options import argument
from litestar import get

from hypersqlite import NULL, Col, Hyper, Indexed, Stat, count, default
from hypersqlite.commands import (
    Database,
    DatabaseCommand,
    RoleCommand,
    ServeCommand,
    TokenCommand,
)
from hypersqlite.server import Budget, Filter, Role, Roles, RoleStore, Scoped, See


class Task(Hyper, rotate='@hourly'):
    owner: Stat[str]
    status: Stat[str, Indexed] = default('queued')
    duration: Col[float | None] = NULL
    command: Col[str] = default('')


ROLES = Roles(
    # Their own tasks: every column, and they may queue a command and move a task along.
    owner=Role(
        {
            Task: See(
                where=lambda who: Task.owner == who.sub,
                update={Task.status, Task.duration},
                insert={Task.command},
            )
        }
    ),
    # Everyone's last 90 days, without the owner or the command, and never too much at once.
    analyst=Role(
        {Task: See(columns={Task.id, Task.status, Task.duration}, where=Task.id.since('90d'))},
        budget=Budget(chunks=24 * 90),
    ),
    default='owner',
)


class StatusCount(msgspec.Struct):
    status: str
    n: int


@get('/summary')
async def summary(db: Scoped[RoleStore], where: Filter[Task]) -> list[StatusCount]:
    """Tasks by status, as the caller's role sees them (the same filters as /task)."""
    query = Task.where(where).group(Task.status).agg(n=count()).into(StatusCount)
    return await asyncio.to_thread(db.all, query)


class Seed(Application, Database):
    """Insert invented tasks."""

    name = 'seed'

    @argument
    def number(self, n: int = 200) -> int:
        """How many."""
        return n

    def run(self) -> None:
        rng = random.Random(1)
        statuses = ['completed', 'failed', 'running', 'queued']
        rows = [
            Task(
                owner=rng.choice(['ada', 'grace', 'alan']),
                status=(status := rng.choices(statuses, [80, 10, 6, 4])[0]),
                duration=round(rng.uniform(1, 600), 1) if status in statuses[:2] else None,
                command=f'run --seed {rng.randrange(1000)}',
            )
            for _ in range(self.number)
        ]
        self.db.insert_many(rows)
        print(f'inserted {len(rows)} tasks')


class Tasks(ApplicationGroup):
    """A task service."""

    name = 'tasks'
    models = (Task,)
    roles = ROLES
    routes = (summary,)  # served beside the generated routes
    commands = (ConfigCommand, DatabaseCommand, ServeCommand, RoleCommand, TokenCommand, Seed)


if __name__ == '__main__':
    raise SystemExit(Tasks.main())
