# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""The `db` command group mounted in an application, and the MaintainedDatabase mixin."""

from typing import Any

import pytest
from cmdkit.app import Application, ApplicationGroup
from conftest import Clock

from hypersqlite.commands import Database, DbCommand, MaintainedDatabase
from hypersqlite.tables import Store

SCHEMA = 'CREATE TABLE task (id BLOB PRIMARY KEY, status TEXT NOT NULL) STRICT'
PASSES: list[Any] = []


class Serve(Application, MaintainedDatabase):
    """Serve tasks, maintaining the site as it goes."""

    name = 'serve'

    def run(self) -> None:
        tasks = self.store.table('task')
        for _ in range(3):
            tasks.insert([{'status': 'queued'}])
            PASSES.append(self.maintain())


class App(ApplicationGroup):
    """A small application."""

    name = 'app'
    config_files = ()
    commands = (Serve, DbCommand)


@pytest.fixture
def site(tmp_path, clock: Clock, monkeypatch) -> dict[str, str]:
    with Store(tmp_path / 'site', clock=clock) as store:
        store.index.execute(SCHEMA)
        store.table('task').make_hyper('@hourly', grace='0s')
    monkeypatch.setattr(Database, 'database_clock', clock)
    PASSES.clear()
    return {'APP_DATABASE_PATH': str(tmp_path / 'site')}


def test_maintain_runs_at_most_once_an_interval(site: dict[str, str]) -> None:
    assert App.main(['serve'], environ=site) == 0
    assert PASSES[0] is not None and PASSES[1:] == [None, None]
    assert PASSES[0]['task']['rotated'] is False


def test_no_maintain_leaves_it_to_db_maintain(site: dict[str, str], capsys) -> None:
    assert App.main(['serve', '--no-maintain'], environ=site) == 0
    assert PASSES == [None, None, None]
    assert App.main(['db', 'maintain'], environ=site) == 0
    assert 'task: rotated 0, sealed 0, warmed 0' in capsys.readouterr().out


def test_the_lease_is_given_back(site: dict[str, str], clock: Clock, tmp_path) -> None:
    assert App.main(['serve'], environ=site) == 0
    with Store(tmp_path / 'site', clock=clock) as store, store.lease() as held:
        assert held


def test_check_and_warm(site: dict[str, str], clock: Clock, capsys) -> None:
    assert App.main(['serve', '--no-maintain'], environ=site) == 0
    clock.advance(hours=2)
    assert App.main(['db', 'maintain'], environ=site) == 0
    assert App.main(['db', 'check'], environ=site) == 0
    assert App.main(['db', 'warm', 'task'], environ=site) == 0
    out = capsys.readouterr().out
    assert 'task: ok' in out and 'task: warmed 0' in out  # no columnar_after
    assert App.main(['db', 'warm', 'nope'], environ=site) != 0


def test_a_plain_function_clock_is_not_bound(site: dict[str, str], clock: Clock, monkeypatch):
    def plain_clock():  # a function on the class would become a method if read from self
        return clock()

    monkeypatch.setattr(Database, 'database_clock', plain_clock)
    assert App.main(['serve'], environ=site) == 0
    assert PASSES[0] is not None


def test_the_group_help_names_the_commands_that_take_the_lease() -> None:
    assert '``maintain``, ``seal`` and ``warm``' in (DbCommand.__doc__ or '')
    assert 'background' not in (DbCommand.__doc__ or '')


def test_db_rebuild_restores_a_table_after_a_lost_index_db(
    site: dict[str, str], clock: Clock, tmp_path, capsys
) -> None:
    assert App.main(['serve'], environ=site) == 0
    clock.advance(hours=2)
    assert App.main(['db', 'maintain'], environ=site) == 0
    for name in ('index.db', 'index.db-wal', 'index.db-shm'):
        (tmp_path / 'site' / name).unlink(missing_ok=True)
    capsys.readouterr()
    assert App.main(['db', 'rebuild', 'nothing'], environ=site) == 2
    (tmp_path / 'site' / 'notes').mkdir()  # a folder that holds no chunk of that name
    assert App.main(['db', 'rebuild', 'notes'], environ=site) == 2
    assert 'not hyper tables: notes' in capsys.readouterr().err
    assert App.main(['db', 'rebuild', 'task'], environ=site) == 0
    assert 'task: registered 2 chunks' in capsys.readouterr().out
    with Store(tmp_path / 'site', clock=clock) as store:
        rows = store.table('task').plan().query('SELECT count(*) FROM task WHERE {where}')
        assert sum(n for (n,) in rows) == 3


def test_db_auto_shows_and_sets_the_switch(site: dict[str, str], tmp_path, capsys) -> None:
    assert App.main(['db', 'auto'], environ=site) == 0
    out = capsys.readouterr().out
    assert 'automatic maintenance: on, every 0:01:00, next pass due now' in out
    assert 'not in this process: HYPERSQLITE_AUTO_MAINTAIN is off' in out  # the suite's own
    assert App.main(['db', 'auto', 'on', '--every', '5m'], environ=site) == 0
    assert 'on, every 0:05:00' in capsys.readouterr().out
    assert App.main(['db', 'auto', 'off'], environ=site) == 0
    assert 'automatic maintenance: off (passes every 0:05:00 when on)' in capsys.readouterr().out
    with Store(tmp_path / 'site') as store:
        assert store.auto_maintain()['on'] is False
    assert App.main(['db', 'auto', 'maybe'], environ=site) != 0
    assert App.main(['db', 'auto', 'off', '--every', '1m'], environ=site) != 0
