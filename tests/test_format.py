# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""The format stamp in index.db: what a release does with a store of its own format, of an
older one (no stamp: 0.1.0a1 and 0.1.0a2), and of a newer one, which it only reads, or, if a
reader must know the newer format, does not open."""

from __future__ import annotations

import sqlite3
import uuid
from contextlib import closing
from pathlib import Path

import pytest
from world import Host, Task, World, build

from hypersqlite import FormatError, Store, __version__
from hypersqlite import backup as backup_module
from hypersqlite.backup import restore
from hypersqlite.catalog import FORMAT, READS, raise_stamp, read_stamp
from hypersqlite.chunk import chunk_path


def stamp_of(site: Path) -> tuple[int, int, str] | None:
    with closing(sqlite3.connect(site / 'index.db')) as conn:
        found = read_stamp(conn)
    return None if found is None else (found.format, found.reads, found.release)


def set_stamp(site: Path, fmt: int, reads: int, release: str = '9.9.9') -> None:
    """Stamp the store as a newer release would."""
    with closing(sqlite3.connect(site / 'index.db', isolation_level=None)) as conn:
        conn.execute(
            'UPDATE "_format" SET format = ?, reads = ?, release = ? WHERE id = 1',
            (fmt, reads, release),
        )


def unstamp(site: Path) -> None:
    """Make the store as 0.1.0a2 leaves it: no stamp, and chunks with no `format`."""
    with closing(sqlite3.connect(site / 'index.db', isolation_level=None)) as conn:
        conn.execute('DROP TABLE "_format"')
    for path in (site / 'task').glob('*.db'):
        with closing(sqlite3.connect(path, isolation_level=None)) as conn:
            conn.execute("DELETE FROM _meta WHERE key = 'format'")


def snapshot(db: Store) -> list[Task]:
    return db.all(Task.where().oldest(100_000))


@pytest.fixture
def made(tmp_path: Path) -> World:
    world = build(tmp_path, hours=3, per_hour=10)
    yield world
    world.close()


def test_a_new_store_is_stamped_with_this_release(made: World) -> None:
    site = made.folder / 'site'
    assert stamp_of(site) == (FORMAT, READS, __version__)
    for path in (site / 'task').glob('*.db'):
        with closing(sqlite3.connect(path)) as conn:
            meta = dict(conn.execute('SELECT key, value FROM _meta').fetchall())
        assert meta['format'] == FORMAT


def test_a_store_with_no_stamp_opens_as_today_and_is_stamped(made: World) -> None:
    site = made.folder / 'site'
    rows = snapshot(made.db)
    made.close()
    unstamp(site)
    assert stamp_of(site) is None
    with Store(site, Host, Task, clock=made.clock) as db:
        assert snapshot(db) == rows
        assert stamp_of(site) == (FORMAT, READS, __version__)
        db.insert(Task(owner='ada', status='queued'))
        assert db.engine.maintain() is not None
        assert all(report.ok for report in db.engine.check().values())


def test_the_stamp_is_never_lowered(made: World) -> None:
    site = made.folder / 'site'
    made.close()
    set_stamp(site, FORMAT, READS, release='first')
    with closing(sqlite3.connect(site / 'index.db', isolation_level=None)) as conn:
        conn.execute('BEGIN IMMEDIATE')
        assert raise_stamp(conn, FORMAT - 1, 0, 'now').format == FORMAT
        conn.execute('COMMIT')
    assert stamp_of(site) == (FORMAT, READS, 'first')  # untouched, release included
    with Store(site, Host, Task, clock=made.clock):
        pass
    assert stamp_of(site) == (FORMAT, READS, 'first')  # an open of the same format: untouched


def test_a_newer_format_is_read_and_never_written(made: World) -> None:
    site = made.folder / 'site'
    rows = snapshot(made.db)
    hosts = made.db.all(Host.where())
    key = rows[-1].id
    made.close()
    set_stamp(site, FORMAT + 1, READS)
    files = {p: p.read_bytes() for p in sorted((site / 'task').glob('*.db'))}
    both = rf'store format {FORMAT + 1}\b.*writes store format {FORMAT}\b'
    with Store(site, Host, Task, clock=made.clock) as db:
        assert snapshot(db) == rows  # reads: every row
        assert db.all(Host.where()) == hosts
        assert db.get(Task, key) == rows[-1]
        assert len(db.all(Task.where(), engine='duckdb')) == len(rows)  # no replica is built
        writes = [
            lambda: db.insert(Task(owner='ada', status='queued')),
            lambda: db.insert(Host(name='n99', rack='r1', cores=1)),
            lambda: db.set(Task, key, status='done'),
            lambda: db.delete(Task, key),
            lambda: db.maintain(),
            lambda: db.backup(made.folder / 'target'),
            lambda: db.members.add('iss', 'sub', 'reader'),
            lambda: db.engine.site.rotate('task'),
            lambda: db.engine.site.rebuild_index('task'),
            lambda: db.engine.site.gc(),
            lambda: db.engine.site.check('task', repair=True),
        ]
        for write in writes:
            with pytest.raises(FormatError, match=both):
                write()
        assert db.engine.site.check('task').ok  # a check without repair only reads
        with pytest.raises(sqlite3.OperationalError, match='readonly'):
            db.engine.index.execute('CREATE TABLE mine (x)')  # the application's connection
    with Store(site, Host, Task, clock=made.clock, exclusive=True) as db:
        assert snapshot(db) == rows
        with pytest.raises(FormatError, match=both):
            db.insert(Task(owner='ada', status='queued'))
    assert stamp_of(site) == (FORMAT + 1, READS, '9.9.9')
    assert {p: p.read_bytes() for p in sorted((site / 'task').glob('*.db'))} == files
    assert not (made.folder / 'target').exists()


def test_a_format_a_reader_must_know_is_not_opened(made: World) -> None:
    site = made.folder / 'site'
    made.close()
    set_stamp(site, FORMAT + 1, FORMAT + 1)
    before = (site / 'index.db').read_bytes()
    for exclusive in (False, True):
        with pytest.raises(FormatError) as raised:
            Store(site, Host, Task, clock=made.clock, exclusive=exclusive)
        message = str(raised.value)
        assert f'store format {FORMAT + 1}' in message
        assert f'knows store format {FORMAT} at most' in message
        assert 'hypersqlite 9.9.9 or later' in message
    assert (site / 'index.db').read_bytes() == before
    assert not (site / '.held').exists()


def test_the_stamp_comes_through_a_backup_and_a_restore(made: World, tmp_path: Path) -> None:
    site, target = made.folder / 'site', tmp_path / 'target'
    assert made.db.backup(target) is not None
    restore(target, tmp_path / 'restored')
    assert stamp_of(tmp_path / 'restored') == stamp_of(site) == (FORMAT, READS, __version__)


def test_a_restore_of_a_newer_format_is_refused(
    made: World, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A backup whose index copy a newer release stamped (here: stamped as it is copied)."""
    original = backup_module.copy_database

    def stamped(source: Path, target: Path, **options: object) -> None:
        original(source, target, **options)
        if target.name == 'index.db':
            set_stamp(target.parent, FORMAT + 1, READS)

    monkeypatch.setattr(backup_module, 'copy_database', stamped)
    assert made.db.backup(tmp_path / 'target') is not None
    with pytest.raises(FormatError, match=rf'store format {FORMAT + 1}\b'):
        restore(tmp_path / 'target', tmp_path / 'restored')
    assert not (tmp_path / 'restored').exists()


def test_the_stamp_comes_through_a_rebuild(made: World) -> None:
    site = made.folder / 'site'
    rows = snapshot(made.db)
    with closing(sqlite3.connect(site / 'index.db', isolation_level=None)) as conn:
        conn.execute('UPDATE "_format" SET release = \'kept\' WHERE id = 1')
    made.db.engine.site.rebuild_index('task')  # index.db whole: the stamp stays as it was
    assert stamp_of(site) == (FORMAT, READS, 'kept')
    made.close()
    for name in ('index.db', 'index.db-wal', 'index.db-shm'):
        (site / name).unlink(missing_ok=True)
    with Store(site, clock=made.clock) as bare:  # index.db lost: made, and stamped, afresh
        bare.engine.rebuild_index('task')
    assert stamp_of(site) == (FORMAT, READS, __version__)
    with Store(site, Host, Task, clock=made.clock) as db:
        assert snapshot(db) == rows


def test_a_rebuild_refuses_a_chunk_of_a_newer_format(made: World) -> None:
    site = made.folder / 'site'
    newest = max(made.db.engine.site.index.execute('SELECT id FROM task').fetchall())[0]
    made.close()
    path = chunk_path(site, 'task', uuid.UUID(bytes=newest))
    with closing(sqlite3.connect(path, isolation_level=None)) as conn:
        conn.execute("UPDATE _meta SET value = ? WHERE key = 'format'", (FORMAT + 1,))
    for name in ('index.db', 'index.db-wal', 'index.db-shm'):
        (site / name).unlink(missing_ok=True)
    with Store(site, clock=made.clock) as bare:
        refused = rf'chunk of store format {FORMAT + 1}\b.*writes store format {FORMAT}\b'
        with pytest.raises(FormatError, match=refused):
            bare.engine.rebuild_index('task')
