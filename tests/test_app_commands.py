# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""The commands of an application that declares models and roles: the model-driven `db`
group, `role`, `token` and `serve` (its app driven in-process, never on a port)."""

from pathlib import Path
from typing import Any

import pytest
import uvicorn
from cmdkit.app import ApplicationGroup
from litestar import get
from litestar.testing import TestClient
from test_roles import ROLES
from world import Host, Task, build

from hypersqlite import count
from hypersqlite.commands import (
    Database,
    DatabaseCommand,
    DbCommand,
    RoleCommand,
    ServeCommand,
    TokenCommand,
)
from hypersqlite.roles import RoleStore
from hypersqlite.server import Auth, Scoped


@get('/busy')
async def busy(db: Scoped[RoleStore]) -> dict[str, int]:
    return {'n': db.all(Task.where(Task.status == 'running').agg(n=count()))[0]['n']}


class App(ApplicationGroup):
    """A small task service."""

    name = 'app'
    config_files = ()
    models = (Host, Task)
    roles = ROLES
    routes = (busy,)
    commands = (DatabaseCommand, RoleCommand, TokenCommand, ServeCommand)


@pytest.fixture
def environ(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> dict[str, str]:
    world = build(tmp_path, hours=3, per_hour=20)
    monkeypatch.setattr(Database, 'database_clock', world.clock)
    world.close()
    return {
        'APP_DATABASE_PATH': str(tmp_path / 'site'),
        'APP_SERVER_KEY': str(tmp_path / 'lib' / 'server-key.pem'),
    }


def run(capsys: pytest.CaptureFixture[str], environ: dict[str, str], *argv: str) -> tuple[int, str]:
    status = App.main(list(argv), environ=environ)
    return status, capsys.readouterr().out


def test_db_names_tables_by_model(
    environ: dict[str, str], capsys: pytest.CaptureFixture[str]
) -> None:
    assert DbCommand is DatabaseCommand
    status, out = run(capsys, environ, 'db', 'chunks', 'task')
    assert status == 0
    lines = out.splitlines()
    assert lines[-1] == 'task: 4 chunks'
    assert sum(' sealed ' in line for line in lines) == 3
    assert sum(' live ' in line for line in lines) == 1
    assert run(capsys, environ, 'db', 'chunks', 'Task')[1] == out  # the model's name
    assert run(capsys, environ, 'db', 'chunks', 'host')[0] == 2  # not a hyper table
    status, out = run(capsys, environ, 'db', 'info')
    assert status == 0 and 'task' in out and 'host' in out


def test_roles_are_granted_shown_and_dropped(
    environ: dict[str, str], capsys: pytest.CaptureFixture[str]
) -> None:
    assert run(capsys, environ, 'role', 'add', 'ada', 'owner') == (0, 'ada (app): owner granted\n')
    assert run(capsys, environ, 'role', 'add', 'ada', 'owner')[1].endswith('held already\n')
    assert run(capsys, environ, 'role', 'add', 'ada', 'analyst', '--issuer', 'idp')[0] == 0
    assert run(capsys, environ, 'role', 'add', 'ada', 'admin')[0] == 2
    status, out = run(capsys, environ, 'role', 'list')
    assert status == 0
    assert 'owner (the default): 1 held' in out and 'ada (idp): analyst' in out
    status, out = run(capsys, environ, 'role', 'show', 'analyst')
    assert 'Task: reads id, status, duration' in out
    assert 'update: none' in out and 'held by: ada (idp)' in out
    status, out = run(capsys, environ, 'role', 'show', 'owner')
    assert 'rows: a function of the identity' in out and 'update: duration, status' in out
    assert run(capsys, environ, 'role', 'drop', 'ada')[1] == 'ada (app): 1 dropped\n'
    assert run(capsys, environ, 'role', 'drop', 'ada')[0] == 65  # nothing to drop
    assert run(capsys, environ, 'role', 'drop', 'ada', 'analyst', '--issuer', 'idp')[0] == 0


def test_token_and_serve(
    environ: dict[str, str], capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    run(capsys, environ, 'role', 'add', 'ada', 'owner')
    status, out = run(capsys, environ, 'token', 'ada', '--ttl', '10m')
    assert status == 0
    token = out.strip()
    key = Path(environ['APP_SERVER_KEY'])
    assert key.exists() and oct(key.stat().st_mode & 0o777) == '0o600'
    assert Auth.own(key, audience='app', issuer='app').verify(token).sub == 'ada'

    served: dict[str, Any] = {}

    def serve(app: Any, **options: Any) -> None:  # while the command runs, as uvicorn would
        served.update(options)
        with TestClient(app) as client:
            bearer = {'Authorization': f'Bearer {token}'}
            rows = client.get('/task', params={'size': 5}, headers=bearer)
            served['rows'] = rows.status_code, rows.text.count('"owner":"ada"')
            served['own'] = client.get('/busy', headers=bearer).status_code
            served['anonymous'] = client.get('/busy').status_code

    monkeypatch.setattr(uvicorn, 'run', serve)
    assert run(capsys, environ, 'serve')[0] == 0
    assert served['host'] == '127.0.0.1' and served['port'] == 8000 and served['workers'] == 1
    assert served['rows'] == (200, 5)
    assert served['own'] == 200  # the application's own route, with the narrowed store
    assert served['anonymous'] == 401
    assert run(capsys, {**environ, 'APP_SERVER_PORT': '8123'}, 'serve')[0] == 0
    assert served['port'] == 8123


def test_an_outside_issuer(environ: dict[str, str], capsys: pytest.CaptureFixture[str]) -> None:
    outside = {**environ, 'APP_SERVER_JWKS': 'https://idp.example.org/jwks'}
    assert run(capsys, outside, 'token', 'ada')[0] == 78
    both = {**outside, 'APP_SERVER_PUBLIC_KEY': 'key.pem'}
    assert App.main(['serve'], environ=both) == 78


def test_after_a_lost_index_db_db_refuses_until_rebuilt(
    environ: dict[str, str], capsys: pytest.CaptureFixture[str]
) -> None:
    """Opened with its models, the store refuses a table whose chunks index.db does not
    register; `db rebuild` opens it without them and restores the table from its folder."""
    site = Path(environ['APP_DATABASE_PATH'])
    for name in ('index.db', 'index.db-wal', 'index.db-shm'):
        (site / name).unlink(missing_ok=True)
    status, out = run(capsys, environ, 'db', 'chunks', 'task')
    assert status == 65
    status, out = run(capsys, environ, 'db', 'rebuild', 'Task')  # by the model's name
    assert status == 0 and out.strip() == 'task: registered 4 chunks'
    status, out = run(capsys, environ, 'db', 'chunks', 'task')
    assert status == 0 and out.splitlines()[-1] == 'task: 4 chunks'
