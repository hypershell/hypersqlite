# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""A store whose index.db was lost: opened with its models it would register each hyper table
afresh, and `rebuild_index` would then leave every old chunk out as another registration's. So
the open refuses, and `rebuild_index` (`db rebuild`) restores the tables first."""

import shutil
import sqlite3
from contextlib import closing
from pathlib import Path

import pytest
from world import Host, Task, build

from hypersqlite import Store
from hypersqlite import store as store_module
from hypersqlite.errors import HyperError
from hypersqlite.site import Site


def lose_index(site: Path) -> None:
    for name in ('index.db', 'index.db-wal', 'index.db-shm'):
        (site / name).unlink(missing_ok=True)


def chunk_files(site: Path) -> list[str]:
    return sorted(p.name for p in (site / 'task').iterdir() if p.suffix == '.db')


def registered(site: Path) -> list[str]:
    with closing(sqlite3.connect(site / 'index.db')) as conn:
        tables = [
            row[0] for row in conn.execute("SELECT name FROM sqlite_schema WHERE type = 'table'")
        ]
        hyper = conn.execute('SELECT name FROM _hyper').fetchall() if '_hyper' in tables else []
    return sorted(
        [*(t for t in tables if not t.startswith(('_', 'sqlite'))), *(h[0] for h in hyper)]
    )


@pytest.fixture
def lost(tmp_path: Path) -> tuple[Path, list[Task], object]:
    """A store with tasks in sealed and open chunks, its index.db then lost."""
    world = build(tmp_path, hours=3, per_hour=20)
    tasks = world.db.all(Task.where())
    world.close()
    lose_index(tmp_path / 'site')
    return tmp_path / 'site', tasks, world.clock


def test_the_trap_registering_afresh_leaves_every_chunk_out(
    lost: tuple[Path, list[Task], object], monkeypatch: pytest.MonkeyPatch
) -> None:
    """What the refusal stops: opened with its models, the table is registered afresh (a new
    `created`), and rebuild_index then takes no old chunk, as each names another registration."""
    site, tasks, clock = lost
    monkeypatch.setattr(Site, 'refuse_unregistered', lambda self, table: None)
    monkeypatch.setattr(store_module, 'unregistered', lambda *args, **kwargs: None)
    with Store(site, Task, Host, clock=clock) as db:
        assert db.engine.site.rebuild_index('task') == []
        assert db.all(Task.where()) == []
    assert len(tasks) == 60


def test_the_open_refuses_and_registers_nothing(lost: tuple[Path, list[Task], object]) -> None:
    site, tasks, clock = lost
    files = chunk_files(site)
    for models in ((Task, Host), (Host, Task)):
        with pytest.raises(HyperError, match=r'db rebuild task') as raised:
            Store(site, *models, clock=clock)
        assert 'index.db was lost, or a restore did not finish' in str(raised.value)
        assert not (site / 'index.db').exists()  # refused before index.db is made
        assert chunk_files(site) == files
    with Store(site, clock=clock):  # no models: opens, and makes index.db
        pass
    for models in ((Task, Host), (Host, Task)):  # with index.db there, refused all the same
        with pytest.raises(HyperError, match=r'db rebuild task'):
            Store(site, *models, clock=clock)
        assert registered(site) == []  # neither model's table: refused before either
        assert chunk_files(site) == files
    with Store(site, clock=clock) as bare:  # and rebuild restores the table
        assert len(bare.engine.rebuild_index('task')) == len(files)
    with Store(site, Task, Host, clock=clock) as db:
        assert db.all(Task.where()) == tasks
        assert db.all(Host.where()) == []  # an ordinary table lived in index.db alone


def test_everything_else_opens_as_today(tmp_path: Path) -> None:
    """A new store, a store whose index.db is whole, a model added to a store that exists, and
    a folder holding only the empty first chunk of an earlier registration of the same name
    (a make_hyper that did not commit), each open as before."""
    world = build(tmp_path / 'one', hours=2, per_hour=10)
    clock = world.clock
    world.close()
    with Store(tmp_path / 'one' / 'site', Task, Host, clock=clock) as db:  # whole
        assert len(db.all(Task.where())) == 20
    with Store(tmp_path / 'two', Host, clock=clock) as db:  # new
        assert db.all(Host.where()) == []
    with Store(tmp_path / 'two', Host, Task, clock=clock) as db:  # a model added
        assert db.all(Task.where()) == []
    with Store(tmp_path / 'three', Task, clock=clock) as db:  # an empty first chunk, kept aside
        (leftover,) = (tmp_path / 'three' / 'task').glob('*.db')
    clock.advance(seconds=60)  # made again later: another `created`
    (tmp_path / 'four' / 'task').mkdir(parents=True)
    shutil.copy(leftover, tmp_path / 'four' / 'task' / leftover.name)
    with Store(tmp_path / 'four', Task, Host, clock=clock) as db:
        db.insert(Task(owner='ada', status='queued', host='h1'))
        assert db.engine.site.rebuild_index('task') == []  # another registration's: left out
        assert len(db.all(Task.where())) == 1


KILLED = """
import os, sys
from hypersqlite import site as site_module
from hypersqlite.ids import new_id
from hypersqlite.site import Site

site = Site.open(sys.argv[1])
site.index.execute('CREATE TABLE events (id BLOB PRIMARY KEY, x INTEGER) STRICT')
site.index.executemany('INSERT INTO events VALUES (?, ?)', [(new_id().bytes, i) for i in range(5)])
real = os.replace


def replace_then_die(a, b):
    real(a, b)
    os._exit(9)  # killed once the first chunk, a copy of the rows, is in place


site_module.os.replace = replace_then_die
site.make_hyper('events', rotation='1G')
"""


def test_make_hyper_again_after_one_killed_on_its_copy(tmp_path: Path) -> None:
    """make_hyper of an ordinary table that holds rows, killed once its first chunk (a copy of
    the rows) is in place and before index.db commits: the rows are still in index.db, so the
    leftover loses nothing, and make_hyper again goes ahead, as before the refusal."""
    import subprocess
    import sys

    site = tmp_path / 'site'
    killed = subprocess.run([sys.executable, '-c', KILLED, str(site)], capture_output=True)
    assert killed.returncode == 9, killed.stderr
    (leftover,) = (site / 'events').glob('*.db')
    shutil.copy(leftover, tmp_path / 'leftover.db')
    with Site.open(site) as again:
        info = again.make_hyper('events', rotation='1G')
        assert info.name == 'events'
    from hypersqlite.tables import Store as Bare

    with Bare(site) as bare:
        plan = bare.table('events').plan()
        assert sum(n for (n,) in plan.query('SELECT count(*) FROM events WHERE {where}')) == 5
    with Site.open(site) as other:  # a leftover with a row index.db does not hold: refused
        other.index.execute('CREATE TABLE more (id BLOB PRIMARY KEY, x INTEGER) STRICT')
        (site / 'more').mkdir()
    shutil.copy(tmp_path / 'leftover.db', site / 'more' / leftover.name)
    with closing(sqlite3.connect(site / 'more' / leftover.name)) as conn:
        conn.execute('ALTER TABLE events RENAME TO more')
        conn.execute("UPDATE _meta SET value = 'more' WHERE key = 'table'")
        conn.commit()
    with Site.open(site) as other, pytest.raises(HyperError, match=r'db rebuild more'):
        other.make_hyper('more', rotation='1G')
    with Site.open(site) as other:  # an ordinary table keyed otherwise: no way to compare
        other.index.execute('CREATE TABLE renamed (uid BLOB PRIMARY KEY, x INTEGER) STRICT')
        (site / 'renamed').mkdir()
    shutil.copy(tmp_path / 'leftover.db', site / 'renamed' / leftover.name)
    with closing(sqlite3.connect(site / 'renamed' / leftover.name)) as conn:
        conn.execute('ALTER TABLE events RENAME TO renamed')
        conn.execute("UPDATE _meta SET value = 'renamed' WHERE key = 'table'")
        conn.commit()
    with Site.open(site) as other, pytest.raises(HyperError, match=r'db rebuild renamed'):
        other.make_hyper('renamed', rotation='1G', key='uid')
