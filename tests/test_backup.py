# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""Backup and restore to a directory target: a restore equals its source under the oracle and
works as a site; backups are incremental, passive and write-once; a run that fails at any step
leaves the target sound; restore repairs what a running site leaves behind."""

from __future__ import annotations

import asyncio
import json
import os
import sqlite3
import uuid
from collections.abc import Iterator
from datetime import timedelta
from pathlib import Path
from typing import Any

import pytest
from world import Host, Task, World, build

from hypersqlite import ScopeError, Store
from hypersqlite import backup as backup_module
from hypersqlite.backup import (
    BackupError,
    Directory,
    Target,
    backups,
    probe,
    restore,
    verify,
)
from hypersqlite.chunk import chunk_path, meta_state
from hypersqlite.site import Site

# ---------------------------------------------------------------- helpers


@pytest.fixture
def world(tmp_path: Path) -> Iterator[World]:
    made = build(tmp_path, hours=4, per_hour=30)
    yield made
    made.close()


def rows(db: Store) -> tuple[list[tuple[Any, ...]], list[tuple[Any, ...]]]:
    tasks = sorted(
        (t.id.bytes, t.owner, t.status, t.host, t.exit_code, t.duration, t.args)
        for t in db.all(Task.where())
    )
    hosts = sorted((h.name, h.rack, h.cores) for h in db.all(Host.where()))
    return tasks, hosts


def oracle_rows(oracle: sqlite3.Connection) -> tuple[list[tuple[Any, ...]], list[tuple[Any, ...]]]:
    return sorted(oracle.execute('SELECT * FROM task')), sorted(
        oracle.execute('SELECT * FROM host')
    )


def opened(path: Path, world: World) -> Store:
    return Store(path, Host, Task, clock=world.clock)


def manifest_of(target: Path, name: str) -> dict[str, Any]:
    return json.loads((target / 'backups' / name / 'manifest.json').read_text())


def sealed_ids(db: Store) -> list[uuid.UUID]:
    return [
        ref.id for ref in db.engine.site.plan('task', prune=False).chunks if ref.state == 'sealed'
    ]


def assert_works(db: Store, world: World) -> None:
    """Rule 11: a restored site is the engine's own."""
    site = db.engine.site
    for ref in site.plan('task', prune=False).chunks:
        path = chunk_path(site.path, 'task', ref.id)
        if not path.exists():
            continue
        with sqlite3.connect(path) as conn:
            assert conn.execute('PRAGMA journal_mode').fetchone()[0] == 'wal'
            assert conn.execute('PRAGMA auto_vacuum').fetchone()[0] == 2
            if ref.state == 'sealed':
                assert meta_state(conn) == 'sealed'
                triggers = conn.execute(
                    "SELECT count(*) FROM sqlite_schema WHERE type = 'trigger'"
                ).fetchone()[0]
                assert triggers > 0
        conn.close()
    assert all(report.ok for report in db.engine.check().values())
    task = db.insert(Task(owner='ada', status='queued'))
    first = sealed_ids(db)[0]
    db.set(Task, task.id, status='running')
    assert db.engine.table('task').refresh(first) is not None
    world.clock.advance(hours=1)
    db.engine.table('task').rotate()
    db.maintain()
    db.engine.table('task').drop_before(world.clock() - timedelta(hours=100))
    assert all(report.ok for report in db.engine.check().values())


# ---------------------------------------------------------------- the directory target


def test_directory_puts_whole_objects_and_lists_by_prefix(tmp_path: Path) -> None:
    target = Directory(tmp_path / 'target')
    source = tmp_path / 'source'
    source.write_bytes(b'x' * 1000)
    target.put('chunks/task/a.db.zst', source)
    target.put('chunks/taskx/b.db.zst', source)
    target.put('backups/n/manifest.json', source)
    (tmp_path / 'target' / 'chunks' / 'task' / '.a.db.zst.half.part').write_bytes(b'x')
    assert target.head('chunks/task/a.db.zst') == 1000
    assert target.head('chunks/task/nope') is None
    assert list(target.list('chunks/task/')) == [('chunks/task/a.db.zst', 1000)]
    assert [key for key, _ in target.list('chunks/task')] == [
        'chunks/task/a.db.zst',
        'chunks/taskx/b.db.zst',
    ]
    assert list(target.list('nothing/')) == []
    back = tmp_path / 'back'
    target.get('chunks/task/a.db.zst', back)
    assert back.read_bytes() == b'x' * 1000
    with pytest.raises(FileNotFoundError):
        target.get('chunks/task/nope', back)
    target.delete('chunks/task/a.db.zst')
    assert target.head('chunks/task/a.db.zst') is None
    for bad in ('', '/a', 'a//b', '../a', 'a/./b', 'a/.hidden'):
        with pytest.raises(ValueError):
            target.head(bad)
    assert isinstance(target, Target)


def test_probe_a_directory(tmp_path: Path) -> None:
    report = probe(tmp_path / 'target')
    assert report.ok and report.delete and not report.errors
    assert list(Directory(tmp_path / 'target').list('probe/')) == []


def test_a_string_s3_address_is_refused(world: World) -> None:
    with pytest.raises(ValueError, match='S3'):
        world.db.backup('s3://bucket/prefix')
    with pytest.raises(TypeError):
        world.db.backup(42)  # type: ignore[arg-type]


# ---------------------------------------------------------------- backup and restore


def test_a_restore_equals_its_source_and_works(world: World, tmp_path: Path) -> None:
    target = tmp_path / 'target'
    report = world.db.backup(target)
    assert report is not None and report.parent is None
    assert report.shared == len(sealed_ids(world.db)) == 4 and report.live == 1
    assert report.uploaded == report.shared + report.live + 1  # and the index copy
    assert [item.name for item in backups(target)] == [report.name]
    assert verify(target).ok and verify(target, full=True).ok
    restored = restore(target, tmp_path / 'restored')
    assert restored.name == report.name and restored.chunks == 5 and restored.live == 1
    with opened(tmp_path / 'restored', world) as db:
        assert rows(db) == oracle_rows(world.oracle)
        assert_works(db, world)


def test_backups_are_incremental(world: World, tmp_path: Path) -> None:
    target = tmp_path / 'target'
    first = world.db.backup(target)
    second = world.db.backup(target)
    assert first is not None and second is not None
    assert second.name > first.name and second.parent == first.name
    assert second.reused == second.shared == 4 and second.uploaded == 2  # live chunk, index
    assert second.written < first.written
    # a seal: one new sealed chunk is copied, the other four are named again
    world.clock.advance(hours=1)
    world.db.engine.table('task').rotate()
    world.db.maintain()
    third = world.db.backup(target)
    assert third is not None
    assert third.shared == 5 and third.reused == 4 and third.uploaded == 3
    shared = {
        chunk['object']['key']
        for chunk in manifest_of(target, third.name)['tables']['task']
        if chunk['shared']
    }
    assert len(shared) == 5 and all(key.startswith('chunks/task/') for key in shared)
    # every backup still restores, each as of its own index copy
    for item in backups(target):
        assert verify(target, item.name, full=True).ok
    with opened(_restored(target, tmp_path, first.name), world) as db:
        assert rows(db) == oracle_rows(world.oracle)


def _as_row(t: Task) -> tuple[Any, ...]:
    return (t.id.bytes, t.owner, t.status, t.host, t.exit_code, t.duration, t.args)


def _restored(target: Path, tmp_path: Path, name: str) -> Path:
    path = tmp_path / f'restored-{name}'
    restore(target, path, name)
    return path


def test_a_backup_never_rewrites_or_deletes(world: World, tmp_path: Path) -> None:
    target = tmp_path / 'target'
    assert world.db.backup(target) is not None
    before = {p: (p.stat().st_mtime_ns, p.stat().st_ino) for p in target.rglob('*') if p.is_file()}
    world.db.insert(Task(owner='ada', status='queued'))
    world.clock.advance(hours=1)
    world.db.engine.table('task').rotate()
    world.db.maintain()
    assert world.db.backup(target) is not None
    after = {p: (p.stat().st_mtime_ns, p.stat().st_ino) for p in target.rglob('*') if p.is_file()}
    assert all(after[p] == before[p] for p in before)


def test_a_written_sealed_chunk_is_stored_again_under_a_new_version(
    world: World, tmp_path: Path
) -> None:
    target = tmp_path / 'target'
    first = world.db.backup(target)
    chunk = sealed_ids(world.db)[0]
    with world.db.engine.site.write_chunk('task', chunk) as conn:
        conn.execute("UPDATE task SET status = 'failed' WHERE rowid = 1")
    world.oracle.execute(
        "UPDATE task SET status = 'failed' WHERE id = (SELECT id FROM task ORDER BY id LIMIT 1)"
    )
    second = world.db.backup(target)
    assert first is not None and second is not None
    assert second.reused == 3 and second.shared == 4
    keys = sorted(
        c['object']['key']
        for c in manifest_of(target, second.name)['tables']['task']
        if c['id'] == str(chunk)
    )
    assert keys[0].startswith(f'chunks/task/{chunk}.v1-')
    with opened(_restored(target, tmp_path, second.name), world) as db:
        assert rows(db) == oracle_rows(world.oracle)


def test_replicas_go_in_unchanged_or_not_at_all(world: World, tmp_path: Path) -> None:
    table = world.db.engine.table('task')
    for chunk in sealed_ids(world.db):
        assert table.refresh(chunk) is not None
    target = tmp_path / 'target'
    report = world.db.backup(target)
    assert report is not None and report.replicas == 4
    replicas = sorted((target / 'chunks' / 'task').glob('*.pq'))
    local = {p.name.split('.v')[0]: p for p in (world.db.engine.site.path / 'task').glob('*.pq')}
    for stored in replicas:
        assert stored.read_bytes() == local[stored.name.split('.v')[0]].read_bytes()
    with opened(_restored(target, tmp_path, report.name), world) as db:
        assert all(
            ref.fresh
            for ref in db.engine.site.plan('task', prune=False).chunks
            if ref.state == 'sealed'
        )
        assert rows(db) == oracle_rows(world.oracle)
        assert_works(db, world)
    plain = tmp_path / 'plain'
    without = world.db.backup(plain, replicas=False)
    assert without is not None and without.replicas == 0
    assert not list((plain / 'chunks' / 'task').glob('*.pq'))
    with opened(_restored(plain, tmp_path, without.name), world) as db:
        assert not any(
            ref.replica is not None for ref in db.engine.site.plan('task', prune=False).chunks
        )


def test_a_run_with_no_parent_uploads_nothing_already_there(world: World, tmp_path: Path) -> None:
    target = tmp_path / 'target'
    first = world.db.backup(target)
    world.db.engine.site.index.execute('DELETE FROM "_backup"')  # as if the parent were lost
    second = world.db.backup(target)
    assert first is not None and second is not None and second.parent is None
    assert second.reused == 0 and second.found == 4 and second.uploaded == 2


def test_a_parent_from_another_line_is_not_reused_by_version(world: World, tmp_path: Path) -> None:
    """After a restore from an older backup, the target holds another line's object for a chunk
    at the same version; the next backup's parent is the older one, and the hash tells the two
    objects apart."""
    target = tmp_path / 'target'
    older = world.db.backup(target)
    chunk = sealed_ids(world.db)[0]
    with world.db.engine.site.write_chunk('task', chunk) as conn:
        conn.execute("UPDATE task SET args = 'line one' WHERE rowid = 1")
    newer = world.db.backup(target)
    assert older is not None and newer is not None
    other = _restored(target, tmp_path, older.name)
    with opened(other, world) as db:
        with db.engine.site.write_chunk('task', chunk) as conn:
            conn.execute("UPDATE task SET args = 'line two' WHERE rowid = 1")
        third = db.backup(target)
        assert third is not None and third.parent == older.name
        assert third.reused == 3
        want = rows(db)
    one, two = (
        {c['id']: c for c in manifest_of(target, name)['tables']['task']}[str(chunk)]
        for name in (newer.name, third.name)
    )
    assert one['version'] == two['version'] == 1
    assert one['object']['key'] != two['object']['key']
    with opened(_restored(target, tmp_path, third.name), world) as db:
        assert rows(db) == want
    with opened(_restored(target, tmp_path, newer.name), world) as db:
        assert ('line one',) in {(t.args,) for t in db.all(Task.where())}


def test_a_dead_runs_staging_is_cleared(world: World, tmp_path: Path) -> None:
    left = world.db.engine.path / '.backup-deadbeef0000'
    (left / 'task').mkdir(parents=True)
    assert world.db.backup(tmp_path / 'target') is not None
    assert not list(world.db.engine.path.glob('.backup-*'))


def test_stamps_are_never_used_twice(world: World, tmp_path: Path) -> None:
    target = tmp_path / 'target'
    names = [world.db.backup(target) for _ in range(3)]  # the clock stands still
    assert len({report.name for report in names if report is not None}) == 3


def test_only_one_backup_runs_at_a_time(world: World, tmp_path: Path) -> None:
    with Site.open(world.db.engine.path) as other, other.lease('backup') as held:
        assert held
        assert world.db.backup(tmp_path / 'target') is None
    assert world.db.backup(tmp_path / 'target') is not None


def test_a_second_backup_on_the_same_store_answers_none(
    world: World, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The lease belongs to the site object, so two threads on one store would both hold it:
    the second call answers None instead, and the first finishes."""
    import threading

    inside, release = threading.Event(), threading.Event()
    copy = backup_module.copy_database

    def slow(*args: Any, **kwargs: Any) -> None:
        inside.set()
        release.wait(10)
        copy(*args, **kwargs)

    monkeypatch.setattr(backup_module, 'copy_database', slow)
    got: list[Any] = []
    first = threading.Thread(target=lambda: got.append(world.db.backup(tmp_path / 'target')))
    first.start()
    assert inside.wait(10)
    assert world.db.backup(tmp_path / 'other') is None
    release.set()
    first.join(10)
    assert got and got[0] is not None and verify(tmp_path / 'target').ok


def test_the_lease_is_renewed_through_a_long_step(world: World) -> None:
    site = world.db.engine.site
    with site.lease('backup', ttl=900) as held:
        assert held
        beat = backup_module._Heartbeat(site)
        backup_module.LEASE_TTL, saved = 0.25, backup_module.LEASE_TTL
        try:
            with beat:
                world.clock.advance(hours=1)
                expires = site.index.execute(
                    'SELECT expires FROM "_lease" WHERE name = \'backup\''
                ).fetchone()[0]
                for _ in range(100):
                    now = site.index.execute(
                        'SELECT expires FROM "_lease" WHERE name = \'backup\''
                    ).fetchone()[0]
                    if now != expires:
                        break
                    beat._stop.wait(0.02)
                assert now != expires and not beat.lost.is_set()
                site.index.execute('UPDATE "_lease" SET owner = \'someone else\'')
                assert beat.lost.wait(2)
        finally:
            backup_module.LEASE_TTL = saved


def test_backup_from_every_layer(world: World, tmp_path: Path) -> None:
    assert world.db.engine.backup(tmp_path / 'one') is not None
    assert asyncio.run(world.db.aio.backup(tmp_path / 'two')) is not None
    with pytest.raises(ScopeError):
        world.db.scoped(Task.owner == 'ada').backup(tmp_path / 'three')


# ---------------------------------------------------------------- a run that dies


class Failing(Directory):
    """A directory that fails one call: the `at`-th call of `kind`."""

    def __init__(self, path: Path, kind: str, at: int) -> None:
        super().__init__(path)
        self.kind, self.at, self.calls = kind, at, 0

    def _tick(self, kind: str) -> None:
        if kind == self.kind:
            self.calls += 1
            if self.calls == self.at:
                raise OSError(f'{kind} failed')

    def put(self, key: str, source: Path) -> None:
        self._tick('put')
        super().put(key, source)

    def get(self, key: str, into: Path) -> None:
        self._tick('get')
        super().get(key, into)

    def head(self, key: str) -> int | None:
        self._tick('head')
        return super().head(key)

    def list(self, prefix: str) -> Iterator[tuple[str, int]]:
        self._tick('list')
        return super().list(prefix)


@pytest.mark.parametrize('kind', ['put', 'head', 'list', 'get'])
def test_a_run_that_fails_at_any_step_leaves_the_target_sound(
    world: World, tmp_path: Path, kind: str
) -> None:
    target = tmp_path / 'target'
    first = world.db.backup(target)
    assert first is not None
    as_first = oracle_rows(world.oracle)
    world.clock.advance(hours=1)
    world.oracle.execute(  # the insert rotates the hourly chunk; maintain seals the last one
        'INSERT INTO task VALUES (?, ?, ?, ?, ?, ?, ?)',
        _as_row(world.db.insert(Task(owner='ada', status='queued'))),
    )
    world.db.maintain()
    failures = 0
    for at in range(1, 20):
        world.clock.advance(seconds=1)  # a dead run's stamp stays taken: the next takes another
        try:
            report = world.db.backup(Failing(target, kind, at))
        except OSError:
            failures += 1
            names = [item.name for item in backups(target)]
            assert names == [first.name]  # no manifest, no backup
            assert verify(target, first.name, full=True).ok
            continue
        assert report is not None
        assert report.parent == first.name
        assert report.uploaded <= 3  # nothing already there went up again
        break
    else:
        pytest.fail('never completed')
    assert failures >= 1 or kind == 'get'
    with opened(_restored(target, tmp_path, first.name), world) as db:
        assert rows(db) == as_first
    with opened(_restored(target, tmp_path, report.name), world) as db:
        assert rows(db) == oracle_rows(world.oracle)
        assert_works(db, world)


def test_the_manifest_is_written_last(world: World, tmp_path: Path) -> None:
    keys: list[str] = []

    class Watching(Directory):
        def put(self, key: str, source: Path) -> None:
            keys.append(key)
            super().put(key, source)

    report = world.db.backup(Watching(tmp_path / 'target'))
    assert report is not None and keys[-1] == f'backups/{report.name}/manifest.json'
    assert keys[-2] == f'backups/{report.name}/index.db.zst'


def test_an_object_gone_before_the_manifest_stops_the_run(world: World, tmp_path: Path) -> None:
    target = tmp_path / 'target'

    class Losing(Directory):
        def list(self, prefix: str) -> Iterator[tuple[str, int]]:
            for key, size in super().list(prefix):
                if not key.endswith('index.db.zst'):
                    yield key, size

    with pytest.raises(BackupError, match='no manifest was written'):
        world.db.backup(Losing(target))
    assert backups(target) == []


def test_a_shared_object_lost_from_the_target_is_put_again(world: World, tmp_path: Path) -> None:
    """The parent's manifest is trusted only for what the target still holds."""
    target = tmp_path / 'target'
    first = world.db.backup(target)
    assert first is not None
    lost = sorted((target / 'chunks' / 'task').glob('*.db.zst'))[0]
    lost.unlink()
    second = world.db.backup(target)
    assert second is not None and second.reused == second.shared - 1 and lost.exists()
    assert verify(target, full=True).ok
    restore(target, tmp_path / 'restored')
    with opened(tmp_path / 'restored', world) as db:
        assert rows(db) == oracle_rows(world.oracle)


def test_a_rebuilt_index_forgets_its_last_backup(world: World, tmp_path: Path) -> None:
    """Rebuilding restarts versions, so object names by version no longer follow from them."""
    target = tmp_path / 'target'
    assert world.db.backup(target) is not None
    site = world.db.engine.site
    lost = sealed_ids(world.db)[0]
    site.index.execute('DELETE FROM "task" WHERE id = ?', (lost.bytes,))
    assert lost in site.rebuild_index('task')
    assert backup_module._parent(site) is None
    again = world.db.backup(target)
    assert again is not None and again.parent is None and again.reused == 0


def test_a_manifest_naming_paths_is_refused(world: World, tmp_path: Path) -> None:
    target = tmp_path / 'target'
    report = world.db.backup(target)
    assert report is not None
    path = target / 'backups' / report.name / 'manifest.json'
    manifest = json.loads(path.read_text())
    manifest['tables']['../escape'] = manifest['tables'].pop('task')
    path.write_text(json.dumps(manifest))
    with pytest.raises(BackupError, match='not sound'):
        restore(target, tmp_path / 'restored')
    assert not (tmp_path / 'escape').exists() and not (tmp_path / 'restored').exists()
    path.write_text('not json')
    with pytest.raises(BackupError, match='not JSON'):
        restore(target, tmp_path / 'restored')


def test_a_restore_killed_outright_does_not_block_the_next(world: World, tmp_path: Path) -> None:
    target = tmp_path / 'target'
    assert world.db.backup(target) is not None
    left = tmp_path / 'restored' / '.restore-0123456789ab'
    (left / 'task').mkdir(parents=True)
    restore(target, tmp_path / 'restored')
    assert not left.exists() and (tmp_path / 'restored' / 'index.db').exists()


# ---------------------------------------------------------------- a site under way


def test_gc_holds_off_while_a_backup_runs(world: World, tmp_path: Path) -> None:
    """A chunk dropped after the index copy is still copied: gc waits for the lease."""
    target = tmp_path / 'target'
    site = world.db.engine.site
    dropped: list[Any] = []

    class Dropping(Directory):
        def put(self, key: str, source: Path) -> None:
            if not dropped:
                dropped.append(site.drop_before('task', world.clock() + timedelta(days=1)))
                world.clock.advance(seconds=1)  # past the grace (0s here), not the lease
                dropped.append(site.gc())  # held off: the backup's lease is live
            super().put(key, source)

    report = world.db.backup(Dropping(target))
    assert report is not None
    assert len(dropped[0].dropped) == 4 and dropped[1] == []
    assert len(site.gc()) >= 4  # the lease is given back
    with opened(_restored(target, tmp_path, report.name), world) as db:
        assert rows(db) == oracle_rows(world.oracle)
        assert_works(db, world)


def test_a_write_under_way_is_left_out_and_its_claim_dropped(world: World, tmp_path: Path) -> None:
    target = tmp_path / 'target'
    chunk = sealed_ids(world.db)[1]
    site = world.db.engine.site
    with site.write_chunk('task', chunk) as conn:
        conn.execute("UPDATE task SET status = 'changed'")
        report = world.db.engine.backup(target)
    assert report is not None and report.shared == 3 and report.live == 2
    with sqlite3.connect(tmp_path / 'probe.db') as scratch:  # the index copy held the claim
        del scratch
    with opened(_restored(target, tmp_path, report.name), world) as db:
        assert rows(db) == oracle_rows(world.oracle)  # the write had not committed
        info = db.engine.site.index.execute(
            'SELECT dirty, version, replica FROM task WHERE id = ?', (chunk.bytes,)
        ).fetchone()
        assert info == (0, 1, None)  # a new version: one past the index copy's (0)
        assert db.engine.site.index.execute('SELECT count(*) FROM _claim').fetchone()[0] == 0
        assert_works(db, world)


def test_claims_and_leases_of_another_host_are_dropped(world: World, tmp_path: Path) -> None:
    site = world.db.engine.site
    chunk = sealed_ids(world.db)[2]
    with site.index:
        site.index.execute('UPDATE task SET dirty = dirty + 1 WHERE id = ?', (chunk.bytes,))
        site.index.execute(
            "INSERT INTO _claim VALUES ('t', 'task', ?, 'elsewhere', 1, '2026-01-01')",
            (chunk.bytes,),
        )
        site.index.execute(
            'INSERT OR REPLACE INTO _lease (name, owner, expires) '
            "VALUES ('maintain', 'elsewhere:1:x', '2999-01-01')"
        )
        site.index.execute("INSERT INTO _deferred VALUES ('task/gone.db', '2026-01-01')")
    report = world.db.backup(tmp_path / 'target')
    assert report is not None
    with opened(_restored(tmp_path / 'target', tmp_path, report.name), world) as db:
        index = db.engine.site.index
        for table in ('_claim', '_lease', '_deferred'):
            assert index.execute(f'SELECT count(*) FROM {table}').fetchone()[0] == 0
        assert db.maintain() is not None  # the maintenance lease is free
        assert_works(db, world)


def test_a_chunk_sealed_between_the_index_copy_and_its_own(
    world: World, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """E24: the index copy says active, the chunk copy says sealed. The restore unseals it."""
    site = world.db.engine.site
    copy = backup_module.copy_database
    calls: list[Path] = []

    def sealing(source: Path, target: Path, **kwargs: Any) -> None:
        copy(source, target, **kwargs)
        calls.append(source)
        if len(calls) == 1:  # index.db was just copied
            world.clock.advance(hours=1)
            site.rotate('task')
            site.seal_due('task')

    monkeypatch.setattr(backup_module, 'copy_database', sealing)
    report = world.db.backup(tmp_path / 'target')
    monkeypatch.undo()
    assert report is not None and report.live == 1
    with opened(_restored(tmp_path / 'target', tmp_path, report.name), world) as db:
        states = [ref.state for ref in db.engine.site.plan('task', prune=False).chunks]
        assert states.count('active') == 1 and states[-1] == 'active'
        assert rows(db) == oracle_rows(world.oracle)
        assert_works(db, world)


def test_an_empty_live_chunk_has_no_object(world: World, tmp_path: Path) -> None:
    world.clock.advance(hours=1)
    world.db.engine.table('task').rotate()  # the new active chunk has no file yet
    report = world.db.backup(tmp_path / 'target')
    assert report is not None
    live = [
        c
        for c in manifest_of(tmp_path / 'target', report.name)['tables']['task']
        if not c['shared']
    ]
    assert [c['object'] for c in live if c['state'] == 'active'] == [None]
    with opened(_restored(tmp_path / 'target', tmp_path, report.name), world) as db:
        assert rows(db) == oracle_rows(world.oracle)
        assert_works(db, world)


def test_a_restored_site_backs_up_from_its_parent(world: World, tmp_path: Path) -> None:
    target = tmp_path / 'target'
    report = world.db.backup(target)
    assert report is not None
    with opened(_restored(target, tmp_path, report.name), world) as db:
        again = db.backup(target)
        assert again is not None and again.parent == report.name
        assert again.reused == again.shared == 4  # rule 10: versions kept


# ---------------------------------------------------------------- restore's refusals


def test_restore_goes_only_into_an_empty_folder(world: World, tmp_path: Path) -> None:
    target = tmp_path / 'target'
    assert world.db.backup(target) is not None
    with pytest.raises(BackupError, match='holds a site'):
        restore(target, world.db.engine.path)
    busy = tmp_path / 'busy'
    busy.mkdir()
    (busy / 'notes.txt').write_text('mine')
    with pytest.raises(BackupError, match='not empty'):
        restore(target, busy)
    mount = tmp_path / 'mount'
    (mount / 'lost+found').mkdir(parents=True)
    restore(target, mount)
    assert (mount / 'index.db').exists() and (mount / 'lost+found').is_dir()
    assert not [p for p in mount.iterdir() if p.name.startswith('.')]
    with pytest.raises(BackupError, match='not a backup name'):
        restore(target, tmp_path / 'x', '../etc')
    with pytest.raises(BackupError, match='no backup'):
        restore(target, tmp_path / 'x', '2000-01-01T00-00-00Z')
    assert not (tmp_path / 'x').exists()
    with pytest.raises(BackupError, match='no backup'):
        restore(tmp_path / 'nothing', tmp_path / 'y')


def test_a_restore_that_did_not_finish_is_named(
    world: World, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A restore killed after it moved the table folders into place, before index.db: the next
    restore says what the folder holds and what to do, a store opened there refuses, and once
    the folders are moved aside a restore goes in as before."""
    import shutil

    from hypersqlite.errors import HyperError

    target = tmp_path / 'target'
    assert world.db.backup(target) is not None
    half = tmp_path / 'half'

    def killed(*args: object, **kwargs: object) -> None:
        raise KeyboardInterrupt  # stands in for a kill: below, nothing is cleaned up

    with monkeypatch.context() as patched:
        patched.setattr(backup_module.os, 'link', killed)
        patched.setattr(backup_module.shutil, 'rmtree', lambda *args, **kwargs: None)
        with pytest.raises(KeyboardInterrupt):
            restore(target, half)
    assert (half / 'task').is_dir() and not (half / 'index.db').exists()
    with pytest.raises(BackupError, match='did not finish') as raised:
        restore(target, half)
    assert 'it holds task/' in str(raised.value) and 'restore again' in str(raised.value)
    with pytest.raises(HyperError, match='a restore did not finish'):
        opened(half, world)
    assert not (half / 'index.db').exists()  # the refused open made nothing
    with Store(half):  # a store opened with no models makes an index.db
        pass
    with pytest.raises(BackupError, match='did not finish') as raised:
        restore(target, half)
    assert 'index.db' in str(raised.value) and 'restore again' in str(raised.value)
    aside = tmp_path / 'aside'
    aside.mkdir()
    for path in half.iterdir():  # what the message says: move what it holds aside
        if not path.name.startswith('.restore-'):
            shutil.move(path, aside / path.name)
    restore(target, half)
    with opened(half, world) as db:
        assert db.all(Task.where()) == world.db.all(Task.where())
    assert not [p for p in half.iterdir() if p.name.startswith('.restore-')]
    staged = half / '.restore-000000000000'  # a restore that finished, stopped before its
    staged.mkdir()  # cleanup: the same index.db under both names, a whole store
    os.link(half / 'index.db', staged / 'index.db')
    with pytest.raises(BackupError, match='holds a site'):
        restore(target, half)


def test_a_damaged_object_is_caught_and_nothing_appears(world: World, tmp_path: Path) -> None:
    target = tmp_path / 'target'
    report = world.db.backup(target)
    assert report is not None
    chunk = sorted((target / 'chunks' / 'task').glob('*.db.zst'))[0]
    raw = bytearray(chunk.read_bytes())
    raw[len(raw) // 2] ^= 0xFF
    chunk.write_bytes(bytes(raw))
    assert verify(target).ok  # the size is right
    found = verify(target, full=True)
    assert not found.ok and found.wrong_checksum == [chunk.relative_to(target).as_posix()]
    with pytest.raises(BackupError, match='checksum|zstd'):
        restore(target, tmp_path / 'restored')
    assert not (tmp_path / 'restored').exists()
    chunk.unlink()
    found = verify(target)
    assert found.missing == [chunk.relative_to(target).as_posix()]
    mount = tmp_path / 'mount'
    mount.mkdir()
    with pytest.raises(BackupError, match='missing'):
        restore(target, mount)
    assert list(mount.iterdir()) == []


# ---------------------------------------------------------------- bookkeeping


def test_an_existing_site_backs_up_with_no_step_by_hand(world: World, tmp_path: Path) -> None:
    path = world.db.engine.path
    world.db.close()
    with sqlite3.connect(path / 'index.db') as conn:
        conn.execute('DROP TABLE "_backup"')  # a site made before backups
    conn.close()
    with opened(path, world) as db:
        assert db.backup(tmp_path / 'target') is not None
        with pytest.raises(sqlite3.DatabaseError):
            db.engine.index.execute("INSERT INTO _backup VALUES ('parent', '{}')")
        with pytest.raises(sqlite3.DatabaseError):
            db.engine.index.execute('DELETE FROM _backup')
    world.db = opened(path, world)


def test_no_role_reaches_backup(world: World) -> None:
    from hypersqlite.roles import RoleStore

    assert not hasattr(RoleStore, 'backup')


# ---------------------------------------------------------------- the commands


def test_the_backup_commands(world: World, tmp_path: Path, capsys: pytest.CaptureFixture) -> None:
    from cmdkit.app import ApplicationGroup

    from hypersqlite.commands import Database, DatabaseCommand

    class App(ApplicationGroup):
        """An application."""

        name = 'app'
        config_files = ()
        models = (Host, Task)
        commands = (DatabaseCommand,)

    Database.database_clock = world.clock  # type: ignore[misc]
    try:
        site = str(world.db.engine.path)
        environ = {'APP_DATABASE_PATH': site, 'APP_BACKUP_TARGET': str(tmp_path / 'target')}
        assert App.main(['db', 'backups'], environ=environ) == 0
        assert 'no backups' in capsys.readouterr().out
        assert App.main(['db', 'probe'], environ=environ) == 0
        assert 'put: ok' in capsys.readouterr().out
        assert App.main(['db', 'backup'], environ=environ) == 0
        assert 'backup ' in (out := capsys.readouterr().out) and '4 sealed chunks' in out
        assert App.main(['db', 'backup'], environ=environ) == 0
        assert '4 named again' in capsys.readouterr().out
        assert App.main(['db', 'backups'], environ=environ) == 0
        names = capsys.readouterr().out.split()
        assert len(names) == 2 and names == sorted(names, reverse=True)
        assert App.main(['db', 'verify', '--full'], environ=environ) == 0
        assert f'{names[0]}: ok, ' in capsys.readouterr().out
        assert App.main(['db', 'verify', names[1]], environ=environ) == 0
        assert App.main(['db', 'restore'], environ=environ) != 0  # the site is there
        assert 'holds a site' in capsys.readouterr().err
        restored = dict(environ, APP_DATABASE_PATH=str(tmp_path / 'restored'))
        assert App.main(['db', 'restore', names[1]], environ=restored) == 0
        assert f'restored {names[1]}' in capsys.readouterr().out
        assert App.main(['db', 'check'], environ=restored) == 0
        assert App.main(['db', 'backup'], environ={'APP_DATABASE_PATH': site}) != 0
        assert 'backup.target' in capsys.readouterr().err
        with Site.open(world.db.engine.path) as other, other.lease('backup'):
            assert App.main(['db', 'backup'], environ=environ) == 75
    finally:
        Database.database_clock = None  # type: ignore[misc]
