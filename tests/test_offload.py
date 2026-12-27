# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""Offloaded chunks: what a drop asks before it happens, what is refused after it, the way back,
and that no key is ever written or shown."""

from __future__ import annotations

import hashlib
import json
import logging
import os
import random
import shutil
import sqlite3
import uuid
from collections.abc import Iterator
from contextlib import closing
from pathlib import Path
from string.templatelib import Template
from typing import Any

import duckdb
import pytest
from offloading import (
    KEYS,
    TARGETS,
    drop_all,
    every,
    has_httpfs,
    make_target,
    policies,
    real_server,
    s3,
)
from world import Clock, Host, Task, World, build

import hypersqlite.offload as offload_module
from hypersqlite import (
    Col,
    Hyper,
    HyperError,
    Mapped,
    NotExactError,
    OffloadError,
    Role,
    Roles,
    ScopeError,
    See,
    Store,
    Who,
    count,
    count_distinct,
)
from hypersqlite.backup import BackupError, Directory, restore, verify
from hypersqlite.catalog import FORMAT, OFFLOADED, read_stamp
from hypersqlite.chunk import chunk_path, replica_path
from hypersqlite.duck import DuckSession
from hypersqlite.ids import id_floor, id_time
from hypersqlite.remote import ACCESS_KEY, SECRET_KEY, address_of_site
from hypersqlite.stub import is_marker, is_stub


@pytest.fixture
def world(tmp_path: Path) -> Iterator[World]:
    made = build(tmp_path / 'world', hours=4, per_hour=12)
    yield made
    made.close()


@pytest.fixture(params=TARGETS)
def target(request: pytest.FixtureRequest, tmp_path: Path) -> Any:
    return make_target(request.param, tmp_path)


@pytest.fixture
def folder(tmp_path: Path) -> Directory:
    return Directory(tmp_path / 'target')


def rows(db: Store) -> list[Task]:
    return db.all(Task.where().newest(10**6))


def sealed(db: Store) -> list[Any]:
    return [ref for ref in db.engine.site.plan('task').chunks if ref.state == 'sealed']


def file_of(db: Store, chunk: uuid.UUID) -> Path:
    return chunk_path(db.engine.path, 'task', chunk)


def ready(db: Store, target: Any, world: World) -> None:
    """Every chunk may go, has its replica, and is in a backup."""
    policies(db)
    world.clock.advance(seconds=5)
    db.maintain()
    assert db.backup(target) is not None


# ---------------------------------------------------------------- the whole life


def test_a_drop_a_read_and_the_way_back(world: World, target: Any) -> None:
    db = world.db
    want = rows(db)
    report = drop_all(db, target, world.clock.advance, gc=False)
    chunks = [chunk for _, chunk in report.offloaded]
    assert chunks == [ref.id for ref in sealed(db)] and len(chunks) == 4
    assert rows(db) == want
    found = db.engine.check()['task']
    assert found.ok and found.offloaded == 4 and sorted(found.unswapped) == sorted(chunks)
    assert not any(is_stub(file_of(db, chunk)) for chunk in chunks)  # until the grace is out
    db.engine.gc()
    assert all(is_stub(file_of(db, chunk)) for chunk in chunks)
    assert all(is_marker(path) for path in db.engine.path.glob('task/*.pq'))
    assert rows(db) == want and db.get(Task, want[-1].id) == want[-1]
    info = next(item for item in db.engine.info() if item['table'] == 'task')
    assert info['offloaded_chunks'] == 4

    first = want[-1]
    with pytest.raises(OffloadError, match=r'restore_chunk'):
        db.set(Task, first.id, status='failed')
    assert db.restore_chunk(Task, chunks[0]) is True
    assert db.restore_chunk(Task, chunks[0]) is True  # local already
    changed = db.set(Task, first.id, status='failed')
    assert changed is not None and changed.status == 'failed'
    assert rows(db) == [*want[:-1], changed]
    db.maintain()  # its replica is built again
    skipped = db.offload(target)
    assert skipped is not None and [item.why for item in skipped.skipped] == [
        'the last backup does not hold its last version: back up again'
    ]
    assert db.backup(target) is not None
    again = db.offload(target)
    assert again is not None and again.offloaded == [('task', chunks[0])]
    db.engine.gc()
    assert rows(db) == [*want[:-1], changed]
    assert verify(target, full=True).ok


def test_a_chunk_brought_back_before_gc_downloads_nothing(world: World, folder: Directory) -> None:
    db = world.db
    want = rows(db)
    chunks = [c for _, c in drop_all(db, folder, world.clock.advance, gc=False).offloaded]
    shutil.move(folder.path, folder.path.with_name('away'))
    assert db.restore_chunk(Task, chunks[1]) is True
    ref = next(ref for ref in sealed(db) if ref.id == chunks[1])
    assert not ref.remote and ref.fresh  # with the replica it had
    shutil.move(folder.path.with_name('away'), folder.path)
    db.engine.gc()
    assert ref.path.exists() and not is_stub(ref.path) and rows(db) == want
    kept = [path for path in db.engine.path.glob('task/*.pq') if not is_marker(path)]
    assert [path.name for path in kept] == [f'{chunks[1]}.v0.pq']
    assert db.engine.check()['task'].ok


def test_which_chunks_go(world: World, folder: Directory) -> None:
    db = world.db
    ready(db, folder, world)
    table = db.engine.table('task')
    ids = [ref.id for ref in sealed(db)]
    table.set_policy(offload_after=None)
    with pytest.raises(ValueError, match='no offload_after'):
        db.offload(folder, Task)
    report = db.offload(folder)
    assert report is not None and not report.offloaded and not report.skipped
    table.set_policy(offload_after='3 chunks')
    report = db.offload(folder, Task)
    assert report is not None and [c for _, c in report.offloaded] == ids[:1]
    table.set_policy(offload_after='2h30m')  # the newest key of the second is 2h 5m old
    report = db.offload(folder)
    assert report is not None and not report.offloaded
    world.clock.advance(hours=1)
    report = db.offload(folder)
    assert report is not None and [c for _, c in report.offloaded] == ids[1:2]


def test_a_store_that_never_offloads_keeps_its_format(world: World, folder: Directory) -> None:
    index = world.db.engine.site.index
    ready(world.db, folder, world)
    assert read_stamp(index).format == FORMAT  # type: ignore[union-attr]
    world.db.offload(folder)
    stamp = read_stamp(index)
    assert stamp is not None and (stamp.format, stamp.reads) == (OFFLOADED, OFFLOADED)


def test_a_policy_that_could_never_offload_is_refused(world: World) -> None:
    table = world.db.engine.table('task')
    with pytest.raises(ValueError, match='needs columnar_after'):
        table.set_policy(offload_after='30d')
    table.set_policy(columnar_after='1d')
    with pytest.raises(ValueError, match='must be longer'):
        table.set_policy(offload_after='12h')
    table.set_policy(offload_after='30d')
    with pytest.raises(ValueError, match='offload_after'):
        table.set_policy(columnar_after=None)


# ---------------------------------------------------------------- the proof


def why(db: Store, target: Any) -> list[str]:
    """What an offload says of the chunks it leaves; none of them is dropped."""
    report = db.offload(target)
    assert report is not None and not report.offloaded
    assert not any(ref.remote for ref in sealed(db))
    return [item.why for item in report.skipped]


def object_of(target: Directory, pattern: str) -> Path:
    return sorted(target.path.glob(f'chunks/task/{pattern}'))[0]


def test_no_drop_without_a_backup_of_this_store(world: World, tmp_path: Path) -> None:
    db, folder = world.db, Directory(tmp_path / 'target')
    policies(db)
    world.clock.advance(seconds=5)
    db.maintain()
    with pytest.raises(OffloadError, match='has no backup'):
        db.offload(folder)
    db.backup(tmp_path / 'other')
    with pytest.raises(OffloadError, match='is not in'):
        db.offload(folder)
    twin = build(tmp_path / 'twin', hours=1, per_hour=2)
    try:
        twin.clock.now = world.clock.now
        name = db.backup(tmp_path / 'other').name  # type: ignore[union-attr]
        found = twin.db.backup(folder)
        assert found is not None
        (folder.path / 'backups' / found.name).rename(folder.path / 'backups' / name)
        with pytest.raises(OffloadError, match=r'not this store|is not in'):
            db.offload(folder)
    finally:
        twin.close()
    assert not any(ref.remote for ref in sealed(db))


def test_an_upload_that_never_finished_is_caught(world: World, folder: Directory) -> None:
    ready(world.db, folder, world)
    for pattern in ('*.db.zst', '*.pq'):
        cut = object_of(folder, pattern)
        whole = cut.read_bytes()
        cut.write_bytes(whole[: len(whole) // 2])
        found = offload_one(world.db, folder)
        assert 'is not in the target at' in found and 'found' in found
        cut.write_bytes(whole)


def offload_one(db: Store, target: Any) -> str:
    """Why the oldest chunk stays, when it alone may go."""
    db.engine.table('task').set_policy(offload_after=f'{len(sealed(db)) - 1} chunks')
    (found,) = why(db, target)
    return found


def test_a_missing_object_is_caught(world: World, folder: Directory) -> None:
    ready(world.db, folder, world)
    for pattern in ('*.db.zst', '*.pq'):
        lost = object_of(folder, pattern)
        whole = lost.read_bytes()
        lost.unlink()
        assert 'found None' in offload_one(world.db, folder)
        lost.write_bytes(whole)


def test_a_version_written_after_the_backup_is_caught(world: World, folder: Directory) -> None:
    db = world.db
    ready(db, folder, world)
    first = db.all(Task.where().oldest(1))[0]
    db.set(Task, first.id, status='failed')
    assert 'no Parquet replica of its last version' in offload_one(db, folder)
    db.maintain()
    assert 'does not hold its last version' in offload_one(db, folder)


def test_a_write_that_lands_during_the_proof_keeps_the_chunk(
    world: World, folder: Directory, monkeypatch: pytest.MonkeyPatch
) -> None:
    db = world.db
    ready(db, folder, world)
    first = db.all(Task.where().oldest(1))[0]
    real = offload_module._Offload.prove

    def prove(self: Any, *args: Any) -> str | None:
        found = real(self, *args)
        assert found is None
        db.set(Task, first.id, status='failed')
        return found

    monkeypatch.setattr(offload_module._Offload, 'prove', prove)
    assert offload_one(db, folder) == 'it was written or dropped meanwhile'
    assert db.get(Task, first.id).status == 'failed'  # type: ignore[union-attr]


def vouched(target: Directory, path: Path) -> None:
    """Make the last manifest say what an object now holds: the backup stored it so."""
    name = sorted(target.path.glob('backups/*/manifest.json'))[-1]
    manifest = json.loads(name.read_text())
    content = path.read_bytes()
    for chunk in manifest['tables']['task']:
        if chunk['replica'] and chunk['replica']['key'].endswith(path.name):
            chunk['replica'] |= {
                'size': len(content),
                'bytes': len(content),
                'sha256': hashlib.sha256(content).hexdigest(),
            }
    name.write_text(json.dumps(manifest))


@pytest.mark.parametrize('damage', ['bit', 'zeros'])
@pytest.mark.parametrize('pattern', ['*.db.zst', '*.pq'])
def test_an_object_damaged_at_its_size_is_caught(
    world: World, target: Any, tmp_path: Path, pattern: str, damage: str
) -> None:
    """The size is right, the backup listed it, and the file here is whole: only reading the
    object back says that the target could not give these rows."""
    db = world.db
    ready(db, target, world)
    suffix = pattern[1:]
    (key, size) = sorted(item for item in target.list('chunks/task/') if item[0].endswith(suffix))[
        0
    ]
    target.get(key, tmp_path / 'object')
    whole = (tmp_path / 'object').read_bytes()
    for at in (size // 3, size // 2) if damage == 'bit' else (size // 2,):
        content = bytearray(whole)
        if damage == 'bit':
            content[at] ^= 1
        else:
            content[at : at + 64] = b'\0' * 64
        (tmp_path / 'object').write_bytes(content)
        target.delete(key)
        target.put(key, tmp_path / 'object')
        found = offload_one(db, target)
        assert 'does not match its checksum' in found and 'back up again' in found
    target.delete(key)  # what the message says to do
    world.clock.advance(minutes=1)
    assert db.backup(target) is not None
    report = db.offload(target)
    assert report is not None and len(report.offloaded) == 1
    assert verify(target, full=True).ok


def test_a_replica_duckdb_cannot_read_is_caught(world: World, folder: Directory) -> None:
    ready(world.db, folder, world)
    broken = object_of(folder, '*.pq')
    whole = broken.read_bytes()
    broken.write_bytes(b'PAR1' + b'\0' * (len(whole) - 8) + b'PAR1')
    vouched(folder, broken)
    assert 'DuckDB cannot read its replica' in offload_one(world.db, folder)


@pytest.mark.skipif(os.geteuid() == 0, reason='root reads every file')
def test_a_target_that_refuses_a_read_stops_the_run(world: World, folder: Directory) -> None:
    ready(world.db, folder, world)
    shut = object_of(folder, '*.pq')
    shut.chmod(0)
    with pytest.raises(OffloadError, match='could not be read from'):
        world.db.offload(folder)
    assert not any(ref.remote for ref in sealed(world.db))


def test_a_replica_of_another_chunk_is_caught(world: World, folder: Directory) -> None:
    db = world.db
    ready(db, folder, world)
    one, other = sorted(folder.path.glob('chunks/task/*.pq'))[:2]
    one.write_bytes(other.read_bytes())
    vouched(folder, one)
    assert 'is of another chunk' in offload_one(db, folder)


def test_an_object_that_holds_other_rows_is_caught(world: World, folder: Directory) -> None:
    """A manifest names, at the chunk's version, an object that is not this chunk's: what two
    copies of one site that went their own ways could do. The rows decide, not the version."""
    db = world.db
    ready(db, folder, world)
    chunk = sealed(db)[0].id
    with closing(sqlite3.connect(file_of(db, chunk), isolation_level=None)) as conn:
        conn.execute("UPDATE task SET args = 'changed behind the version'")
    assert 'does not hold the rows of its file here' in offload_one(db, folder)


def test_a_replica_that_differs_from_its_file_is_caught(world: World, folder: Directory) -> None:
    db = world.db
    policies(db)
    world.clock.advance(seconds=5)
    db.maintain()
    chunk = sealed(db)[0].id  # the file changes after its replica was built, unseen
    with closing(sqlite3.connect(file_of(db, chunk), isolation_level=None)) as conn:
        conn.execute("UPDATE task SET args = 'changed behind the version'")
    db.backup(folder)
    assert offload_one(db, folder) == 'its replica does not hold the rows of its file'


def test_a_file_copied_by_other_bytes_is_compared_by_its_rows(
    world: World, folder: Directory
) -> None:
    db = world.db
    ready(db, folder, world)
    for ref in sealed(db):
        with closing(sqlite3.connect(ref.path, isolation_level=None)) as conn:
            conn.execute('VACUUM')  # the same rows in another file
    report = db.offload(folder)
    assert report is not None and len(report.offloaded) == 4 and not report.skipped


def test_a_chunk_its_maps_do_not_hold_stays(tmp_path: Path) -> None:
    class Job(Hyper, rotate='@hourly', grace='0s', columnar_after='1s', offload_after='0 chunks'):
        thing: Col[str, Mapped]

    clock = Clock()
    with Store(tmp_path / 'site', Job, clock=clock) as db:
        for i in range(6):
            db.insert(Job(thing=f't{i}'))
            clock.advance(minutes=30)
        db.maintain()
        db.backup(tmp_path / 'target')
        index = db.engine.site.index
        index.execute('UPDATE job SET thing_map = NULL')
        report = db.offload(tmp_path / 'target')
        assert report is not None and not report.offloaded
        assert {item.why for item in report.skipped} == {
            "the map of 'thing' does not hold it yet (maintain writes it)"
        }
        db.maintain()
        report = db.offload(tmp_path / 'target')
        assert report is not None and len(report.offloaded) == 3 and not report.skipped
        db.engine.gc()
        assert [row.thing for row in db.all(Job.where(Job.thing == 't1').newest(5))] == ['t1']
        with pytest.raises(ValueError, match='map'):
            index_table = db.engine.site.maps('job')[0].map
            db.engine.site.set_offload_after(index_table, '0 chunks')


def test_a_target_duckdb_cannot_read_is_refused(world: World, tmp_path: Path) -> None:
    class Own(Directory):
        pass

    class Other:
        def __init__(self, inner: Directory) -> None:
            for name in ('put', 'get', 'head', 'list', 'delete'):
                setattr(self, name, getattr(inner, name))

    db = world.db
    ready(db, Directory(tmp_path / 'target'), world)
    with pytest.raises(OffloadError, match='Other cannot hold offloaded chunks'):
        db.offload(Other(Directory(tmp_path / 'target')))  # type: ignore[arg-type]
    assert db.offload(Own(tmp_path / 'target')) is not None


def test_one_target_at_a_time(world: World, folder: Directory, tmp_path: Path) -> None:
    db = world.db
    drop_all(db, folder, world.clock.advance)
    other = tmp_path / 'other'
    with pytest.raises(BackupError, match='rows only in'):
        db.backup(other)
    with pytest.raises(OffloadError, match='a store has one target'):
        db.offload(other)
    with pytest.raises(OffloadError, match='not in'):
        db.restore_chunk(Task, sealed(db)[0].id, other)
    for ref in sealed(db):
        assert db.restore_chunk(Task, ref.id)
    assert db.backup(other) is not None  # no chunk is there alone any more
    db.maintain()
    db.backup(other)
    assert db.offload(other).offloaded  # type: ignore[union-attr]
    assert address_of_site(db.engine.site) == {'kind': 'directory', 'path': str(other.resolve())}


def test_nothing_runs_beside_a_backup(world: World, folder: Directory) -> None:
    db = world.db
    report = drop_all(db, folder, world.clock.advance)
    with Store(db.engine.path, Host, Task, clock=world.clock) as other:
        with other.engine.site.lease('backup') as held:
            assert held
            assert db.offload(folder) is None
            assert db.restore_chunk(Task, report.offloaded[0][1]) is None
            assert db.retarget(folder) is None


def test_calls_on_the_whole_store_are_refused_elsewhere(world: World, folder: Directory) -> None:
    scoped = world.db.scoped(Task.owner == 'ada')
    for call in (
        lambda db: db.offload(folder),
        lambda db: db.restore_chunk(Task, uuid.uuid7()),
        lambda db: db.retarget(folder),
    ):
        with pytest.raises(ScopeError):
            call(scoped)
        with world.db.transaction() as tx, pytest.raises(HyperError):
            call(tx)


# ---------------------------------------------------------------- after the drop


def test_what_an_offloaded_chunk_refuses(world: World, folder: Directory) -> None:
    db = world.db
    want = rows(db)
    chunks = [c for _, c in drop_all(db, folder, world.clock.advance).offloaded]
    old, new = want[-1], db.insert(Task(owner='ada', status='queued'))
    before = rows(db)
    for call in (
        lambda: db.set(Task, old.id, status='failed'),
        lambda: db.delete(Task, old.id),
        lambda: db.set_many(Task, {new.id: {'status': 'failed'}, old.id: {'status': 'failed'}}),
        lambda: db.delete_many(Task, [new.id, old.id]),
        lambda: db.set_where(Task.where(Task.owner == 'ada'), status='failed'),
        lambda: db.delete_where(Task.where(Task.owner == 'ada')),
    ):
        with pytest.raises(OffloadError, match=r'restore_chunk'):
            call()
        assert rows(db) == before  # and not one row was written on the way
    missing = uuid.UUID(bytes=(int.from_bytes(old.id.bytes) + 1).to_bytes(16))
    assert db.set(Task, missing, status='failed') is None and db.delete(Task, missing) is False
    window = Task.where(Task.id > id_floor(id_time(new.id)))
    assert db.set_where(window, status='failed').rows == 1  # reaches no offloaded chunk
    site = db.engine.site
    with pytest.raises(OffloadError):
        sealed(db)[0].read()
    with pytest.raises(OffloadError):
        with site.update('task', old.id):
            pass
    with pytest.raises(OffloadError, match="engine='sqlite'|SQLite"):
        db.all(Task.where().newest(10**6), engine='sqlite')
    assert site.refresh('task', chunks[0]) is None and db.maintain() is not None


def test_a_condition_with_no_exact_form_names_the_way_out(world: World, folder: Directory) -> None:
    """A model's own conditions all have one; the engine's predicates may not."""
    from hypersqlite.predicate import Col as Column
    from hypersqlite.remote import exact

    db = world.db
    chunks = [c for _, c in drop_all(db, folder, world.clock.advance).offloaded]
    info = db.engine.site.info('task')
    with pytest.raises(NotExactError, match=r"restore_chunk\('task', chunk\)") as caught:
        exact(info, Column('exit_code') < 2.5, chunks)
    assert str(chunks[-1]) in str(caught.value)
    with pytest.raises(NotExactError, match='only in the backup target') as caught:
        exact(info, Column('exit_code') < 2.5, chunks, named=False)
    assert not any(str(chunk) in str(caught.value) for chunk in chunks)


def test_a_limit_on_offloaded_chunks_a_query_may_read(world: World, folder: Directory) -> None:
    db = world.db
    want = rows(db)
    drop_all(db, folder, world.clock.advance)
    db.max_remote_chunks = 2
    with pytest.raises(OffloadError, match='max_remote_chunks'):
        rows(db)
    with pytest.raises(OffloadError, match='max_remote_chunks'):
        db.all(Task.where().agg(n=count()))
    assert db.get(Task, want[-1].id) == want[-1]
    assert db.all(Task.where().newest(3)) == want[:3]
    db.max_remote_chunks = None
    assert rows(db) == want


def test_explain_says_what_is_read_from_the_target(world: World, folder: Directory) -> None:
    db = world.db
    chunks = [c for _, c in drop_all(db, folder, world.clock.advance).offloaded]
    text = db.explain(Task.where().agg(n=count()))
    assert 'offloaded: 4 chunks read from the backup target' in text
    assert all(str(chunk) in text for chunk in chunks)
    quiet = db.scoped(Task.owner == 'ada').explain(Task.where().agg(n=count()))
    assert not any(str(chunk) in quiet for chunk in chunks)


def test_drop_before_forgets_offloaded_chunks(world: World, folder: Directory) -> None:
    db = world.db
    want = rows(db)
    chunks = [c for _, c in drop_all(db, folder, world.clock.advance).offloaded]
    before = len(list(folder.path.rglob('*')))
    refs = sealed(db)
    middle = id_time(want[-18].id)  # inside the second chunk
    report = db.engine.table('task').drop_before(middle)
    assert report.dropped == chunks[:1] and report.kept == chunks[1:2]
    kept = {ref.id for ref in refs[1:]}
    assert {ref.id for ref in sealed(db)} == kept
    assert rows(db) == want[:-12]
    world.clock.advance(days=2)
    db.engine.gc()
    assert not file_of(db, chunks[0]).exists() and db.engine.check()['task'].ok
    assert len(list(folder.path.rglob('*'))) == before  # nothing is deleted in the target


def test_a_reader_planned_before_the_drop_reads_on(world: World, folder: Directory) -> None:
    db = world.db
    want = rows(db)
    ready(db, folder, world)
    planned = db.plan(Task.where().newest(10**6))
    assert db.offload(folder).offloaded  # type: ignore[union-attr]
    assert list(planned.run()) == want  # its files are here until the grace is out
    db.engine.gc()
    planned_late = db.plan(Task.where().newest(10**6))
    assert list(planned_late.run()) == want


def test_a_write_under_the_older_rules_is_refused_by_the_index(
    world: World, folder: Directory
) -> None:
    """A release that does not know offloaded chunks claims a chunk by these statements."""
    db = world.db
    chunk = drop_all(db, folder, world.clock.advance, gc=False).offloaded[0][1]
    index = db.engine.site.index
    for change in ('dirty = dirty + 1', 'version = version + 1'):
        with pytest.raises(sqlite3.IntegrityError, match='offloaded'):
            index.execute(f'UPDATE task SET {change} WHERE id = ?', (chunk.bytes,))


# ---------------------------------------------------------------- the target gone, or moved


def test_a_target_out_of_reach_is_an_error_not_fewer_rows(
    world: World, folder: Directory, tmp_path: Path
) -> None:
    db = world.db
    want = rows(db)
    chunks = [c for _, c in drop_all(db, folder, world.clock.advance).offloaded]
    away = tmp_path / 'moved'
    shutil.move(folder.path, away)
    old = Task.where(Task.id < want[-3].id)
    for call in (
        lambda: rows(db),
        lambda: db.get(Task, want[-1].id),
        lambda: db.all(old.agg(n=count())),
        lambda: db.all(Task.where().oldest(1)),
        lambda: db.duck(t'SELECT count(*) FROM {Task}'),
        lambda: db.set(Task, want[-1].id, status='failed'),
    ):
        with pytest.raises(OffloadError) as caught:
            call()
        assert str(folder.path.resolve()) in str(caught.value)
        assert any(str(chunk) in str(caught.value) for chunk in chunks)
    assert db.all(Task.where(Task.id > id_floor(world.clock.now)).newest(5)) == []
    with pytest.raises(OffloadError, match='restore|could not be read'):
        db.restore_chunk(Task, chunks[0])
    with pytest.raises(OffloadError, match='does not hold 4 of the 4'):
        db.retarget(tmp_path / 'nowhere')
    assert address_of_site(db.engine.site)['path'] == str(folder.path.resolve())  # type: ignore[index]

    lost = object_of(Directory(away), '*.pq')
    whole = lost.read_bytes()
    lost.unlink()
    with pytest.raises(OffloadError, match='does not hold 1 of the 4'):
        db.retarget(away)
    lost.write_bytes(whole[:-1])
    with pytest.raises(OffloadError, match='does not hold 1 of the 4'):
        db.retarget(away)
    lost.write_bytes(whole)
    report = db.retarget(away)
    assert report is not None and report.chunks == 4 and report.backup
    assert rows(db) == want
    assert db.engine.check()['task'].ok
    # every stub names the new address: the index lost, a rebuild finds it
    for left in db.engine.path.glob('index.db*'):
        shutil.copy(left, tmp_path / left.name)
    assert db.restore_chunk(Task, chunks[0]) is True


def test_retarget_without_the_last_backup_says_so(
    world: World, folder: Directory, tmp_path: Path
) -> None:
    db = world.db
    want = rows(db)
    report = db.retarget(tmp_path / 'anywhere')
    assert report is not None and report.chunks == 0
    assert address_of_site(db.engine.site) is None
    drop_all(db, folder, world.clock.advance)
    shutil.copytree(folder.path / 'chunks', tmp_path / 'moved' / 'chunks')
    report = db.retarget(tmp_path / 'moved')
    assert report is not None and report.chunks == 4 and not report.backup
    found = db.backup(tmp_path / 'moved')
    assert found is not None and found.offloaded == 4
    restore(tmp_path / 'moved', tmp_path / 'again')
    with Store(tmp_path / 'again', Host, Task, clock=world.clock) as again:
        assert rows(again) == want


# ---------------------------------------------------------------- backup, restore, rebuild


def test_backup_and_restore_with_offloaded_chunks(
    world: World, target: Any, tmp_path: Path
) -> None:
    db = world.db
    db.engine.table('task').set_policy(columnar_after='1s')
    drop_all(db, target, world.clock.advance, keep='1 chunks')
    want = rows(db)
    report = db.backup(target)
    assert report is not None and report.offloaded == 3 and report.uploaded == 2
    stubs = restore(target, tmp_path / 'stubs')
    assert stubs.offloaded == 3
    whole = restore(target, tmp_path / 'whole', bring_back=True)
    assert whole.offloaded == 0 and whole.bytes > stubs.bytes
    for name, away in (('stubs', 3), ('whole', 0)):
        with Store(tmp_path / name, Host, Task, clock=world.clock) as again:
            assert rows(again) == want
            found = again.engine.check()['task']
            assert found.ok and found.offloaded == away
            assert all(ref.fresh for ref in sealed(again) if not ref.remote)
            assert (address_of_site(again.engine.site) is None) == (away == 0)
            if away:
                assert again.restore_chunk(Task, sealed(again)[0].id)
            assert again.set(Task, want[-1].id, status='failed') is not None


def test_a_restore_refuses_a_target_that_lost_an_offloaded_chunk(
    world: World, folder: Directory, tmp_path: Path
) -> None:
    drop_all(world.db, folder, world.clock.advance)
    world.db.backup(folder)
    object_of(folder, '*.pq').unlink()
    with pytest.raises(BackupError, match='offloaded chunk'):
        restore(folder, tmp_path / 'again')
    assert not (tmp_path / 'again').exists()


@pytest.mark.parametrize('gc', [True, False], ids=['stubs', 'files'])
def test_a_rebuild_finds_offloaded_chunks_by_their_stubs(
    world: World, folder: Directory, gc: bool
) -> None:
    db = world.db
    want = rows(db)
    chunks = {c for _, c in drop_all(db, folder, world.clock.advance, gc=gc).offloaded}
    path = db.engine.path
    db.close()
    for left in path.glob('index.db*'):
        left.unlink()
    from hypersqlite.tables import Store as Engine

    with Engine(path, clock=world.clock) as engine:
        assert chunks <= set(engine.rebuild_index('task'))
        stamp = read_stamp(engine.site.index)
        assert stamp is not None and stamp.reads == (OFFLOADED if gc else FORMAT)
    with Store(path, Task, clock=world.clock) as again:
        assert rows(again) == want
        assert {ref.id for ref in sealed(again) if ref.remote} == (chunks if gc else set())
        found = again.engine.check()['task']
        assert found.ok and found.offloaded == (4 if gc else 0)
        if gc:
            assert again.restore_chunk(Task, min(chunks))
            assert again.set(Task, want[-1].id, status='failed') is not None
    world.db = Store(path, Task, clock=world.clock)


def test_a_backup_an_older_release_made_is_not_trusted(world: World, folder: Directory) -> None:
    """An older release copies a stub as if it were the chunk. Its manifest has no `release`."""
    db = world.db
    drop_all(db, folder, world.clock.advance, keep='2 chunks')
    db.backup(folder)
    name = sorted(folder.path.glob('backups/*/manifest.json'))[-1]
    manifest = json.loads(name.read_text())
    del manifest['release']
    name.write_text(json.dumps(manifest))
    db.engine.table('task').set_policy(offload_after='0 chunks')
    with pytest.raises(OffloadError, match='does not know offloaded'):
        db.offload(folder)
    report = db.backup(folder)
    assert report is not None and report.offloaded == 2 and report.reused == 2 and report.found == 2
    assert len(db.offload(folder).offloaded) == 2  # type: ignore[union-attr]


# ---------------------------------------------------------------- keys


@pytest.fixture
def no_keys(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv(ACCESS_KEY, raising=False)
    monkeypatch.delenv(SECRET_KEY, raising=False)


def reopen(world: World, **options: Any) -> Store:
    path = world.db.engine.path
    world.db.close()
    world.db = Store(path, Host, Task, clock=world.clock, **options)
    return world.db


@pytest.mark.usefixtures('no_keys')
def test_missing_keys_are_named_without_a_server(world: World, folder: Directory) -> None:
    """The address of an S3 target, and no server at all: the refusal comes before a request."""
    drop_all(world.db, folder, world.clock.advance)
    site = world.db.engine.site
    address = {
        'kind': 's3', 'bucket': 'b', 'prefix': '', 'endpoint': 'http://127.0.0.1:9',
        'region': 'us-east-1', 'addressing': 'path', 'ca_file': None,
    }  # fmt: skip
    site.index.execute(
        'UPDATE "_backup" SET value = ? WHERE key = \'offload\'', (json.dumps(address),)
    )
    with pytest.raises(OffloadError, match=f'no keys for s3://b at .*{ACCESS_KEY}'):
        rows(world.db)

    def broken() -> tuple[str, str]:
        raise RuntimeError('the vault said hunter2')

    db = reopen(world, credentials=broken)
    with pytest.raises(OffloadError, match='RuntimeError') as caught:
        rows(db)
    assert 'hunter2' not in str(caught.value) and caught.value.__cause__ is None
    db = reopen(world, credentials=lambda: ('a', 'b'), extension_directory=world.folder / 'none')
    with pytest.raises(OffloadError, match=r'no httpfs extension.*db extensions') as caught:
        rows(db)
    assert str(world.folder / 'none') in str(caught.value)


@pytest.mark.skipif(not has_httpfs(), reason='no httpfs extension')
def test_every_cursor_checks_certificates_and_uses_no_proxy(tmp_path: Path) -> None:
    from hypersqlite.remote import open_target
    from hypersqlite.replica import duckdb_connect

    address = {
        'kind': 's3', 'bucket': 'b', 'prefix': 'p', 'endpoint': 'https://s3.example.org',
        'region': 'us-east-1', 'addressing': 'path', 'ca_file': str(tmp_path / 'authority.pem'),
    }  # fmt: skip
    folder = os.environ['HYPERSQLITE_DUCKDB_EXTENSIONS']
    with closing(duckdb_connect(folder)) as conn:
        open_target(conn, address, ('a', 'b'))
        with closing(conn.cursor()) as cursor:
            assert cursor.execute(
                "SELECT current_setting('enable_server_cert_verification'), "
                "current_setting('ca_cert_file'), current_setting('http_proxy')"
            ).fetchone() == (True, address['ca_file'], '')


@real_server
@pytest.mark.usefixtures('no_keys')
def test_wrong_keys_and_the_readers_keys(world: World) -> None:
    target = s3()
    db = world.db
    want = rows(db)
    ready(db, target, world)
    asked = []

    def keys() -> tuple[str, str]:
        asked.append(1)
        return KEYS

    wrong = ('nobody', 'a-wrong-secret-' + uuid.uuid4().hex)
    db = reopen(world, credentials=lambda: wrong)
    policies(db)
    try:
        report = db.offload(target)
    except OffloadError as error:
        assert wrong[1] not in str(error) and wrong[1] not in repr(error)
        assert not any(ref.remote for ref in sealed(db))
    else:
        if report is not None and report.offloaded:
            pytest.skip('this server checks no keys')
    db = reopen(world, credentials=keys)
    policies(db)
    assert db.offload(target).offloaded  # type: ignore[union-attr]
    db.engine.gc()
    assert rows(db) == want and rows(db) == want
    assert len(asked) == 2  # once for the proof, once for every read after it


@real_server
def test_no_key_is_at_rest_or_in_print(
    world: World, tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.DEBUG)
    target = s3()
    db = world.db
    said: list[str] = [repr(target)]
    want = rows(db)
    drop_all(db, target, world.clock.advance)
    assert rows(db) == want and db.duck(t'SELECT count(*) FROM {Task}') == [(len(want),)]
    said.append(db.explain(Task.where().newest(10**6)))
    said.append(repr(db.engine.info()) + repr(db.engine.check()) + repr(db.backup(target)))
    said.append(repr(db.retarget(target)) + repr(sealed(db)))
    for key, _ in list(target.list('chunks/')):
        if key.endswith('.pq'):
            target.delete(key)
    for call in (
        lambda: rows(db),
        lambda: db.get(Task, want[-1].id),
        lambda: db.duck(t'SELECT count(*) FROM {Task}'),
        lambda: db.offload(target),
        lambda: db.retarget(target),
        lambda: restore(target, tmp_path / 'again'),
    ):
        try:
            said.append(repr(call()))
        except HyperError as error:
            said.append(f'{error!r} {error} {error.__cause__!r} {error.__context__}')
    said.append(caplog.text)
    stored = tmp_path / 'stored'
    for number, (key, _) in enumerate(list(target.list(''))):
        stored.mkdir(exist_ok=True)
        target.get(key, stored / str(number))
    kept = every(tmp_path) + '\n'.join(said).encode()
    assert len(KEYS[1]) > 8 and KEYS[1].encode() not in kept and KEYS[0].encode() not in kept
    assert KEYS[0] not in os.environ.get('HYPERSQLITE_S3_ENDPOINT', '')


# ---------------------------------------------------------------- the extensions


def test_extensions_are_installed_only_from_where_it_is_told(tmp_path: Path) -> None:
    """Without the network: from a folder laid out as DuckDB's repository, and the failure."""
    import gzip

    import duckdb

    from hypersqlite.replica import EXTENSIONS, install_extensions

    empty = tmp_path / 'empty'
    empty.mkdir()
    with pytest.raises(HyperError, match='could not put sqlite'):
        install_extensions(tmp_path / 'none', str(empty))
    given = os.environ.get('HYPERSQLITE_DUCKDB_EXTENSIONS')
    held = sorted(Path(given).glob('*/*/*.duckdb_extension')) if given else []
    if len(held) < len(EXTENSIONS):
        pytest.skip('no sqlite and httpfs extensions here to install again')
    for path in held:
        into = tmp_path / 'repository' / path.parent.relative_to(given)  # type: ignore[arg-type]
        into.mkdir(parents=True, exist_ok=True)
        (into / f'{path.name}.gz').write_bytes(gzip.compress(path.read_bytes(), 1))
    done = install_extensions(tmp_path / 'installed', str(tmp_path / 'repository'))
    assert done == list(EXTENSIONS)
    with duckdb.connect(config={'extension_directory': str(tmp_path / 'installed')}) as conn:
        conn.execute('LOAD httpfs')


# ---------------------------------------------------------------- the commands, the server, awaited


def test_the_commands(
    world: World, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture
) -> None:
    from cmdkit.app import ApplicationGroup

    from hypersqlite.commands import Database, DatabaseCommand

    class App(ApplicationGroup):
        """An application."""

        name = 'app'
        config_files = ()
        models = (Host, Task)
        commands = (DatabaseCommand,)

    monkeypatch.setattr(Database, 'database_clock', world.clock)
    db = world.db
    want = rows(db)
    policies(db, '1 chunks')
    environ = {
        'APP_DATABASE_PATH': str(db.engine.path),
        'APP_BACKUP_TARGET': str(tmp_path / 'target'),
    }

    def run(*args: str, status: int = 0, **changed: str) -> str:
        assert App.main(['db', *args], environ={**environ, **changed}) == status
        said = capsys.readouterr()
        return said.out + said.err

    world.clock.advance(seconds=5)
    run('maintain')
    assert 'no backup' in run('offload', status=65)
    run('backup')
    assert 'offloaded 3 chunks' in run('offload', 'task')
    assert 'not hyper tables' in run('offload', 'host', status=2)
    assert '3 chunks offloaded, 3 of them with their file here' in run('check')
    run('gc')
    assert '3 chunks offloaded, 0 of them' in run('check')
    listed = run('chunks', 'task')
    assert listed.count(' offloaded\n') == 3 and '3 offloaded (offload: all but' in run('info')
    chunk = listed.split()[0]
    assert 'offloaded and holds newer rows' in run(
        'drop', 'task', '--before', f'{id_time(want[-2].id):%Y-%m-%dT%H:%M:%S}', '--yes'
    )
    assert 'no chunk' in run('restore-chunk', 'task', str(uuid.uuid7()), status=2)
    assert f'chunk {chunk} is here' in run('restore-chunk', 'task', chunk)
    (tmp_path / 'target').rename(tmp_path / 'moved')
    assert 'could not be read' in run('restore-chunk', 'task', listed.split('\n')[1].split()[0],
                                      status=65, APP_BACKUP_TARGET='')  # fmt: skip
    moved = {'APP_BACKUP_TARGET': str(tmp_path / 'moved')}
    assert '2 offloaded chunks are read from the directory' in run('retarget', **moved)
    run('backup', **moved)
    again = {**moved, 'APP_DATABASE_PATH': str(tmp_path / 'again')}
    assert '2 left in the target' in run('restore', **again)
    whole = {**moved, 'APP_DATABASE_PATH': str(tmp_path / 'whole')}
    assert '0 left in the target' in run('restore', '--bring-back', **whole)
    assert 'could not put' in run(
        'extensions', str(tmp_path / 'ext'), '--repository', str(tmp_path / 'none'), status=69
    )
    assert rows(db) == want


def test_the_server_says_little_of_what_is_offloaded(world: World, folder: Directory) -> None:
    from litestar import Litestar
    from litestar.testing import TestClient
    from test_roles import ISSUER, ME, ROLES
    from test_server import auth, headers

    from hypersqlite.server import router

    db = world.db
    db.members.add(ISSUER, ME, 'owner')
    mine = [row for row in rows(db) if row.owner == ME]
    drop_all(db, folder, world.clock.advance)
    app = Litestar(route_handlers=[router(db, ROLES, auth=auth())])
    with TestClient(app) as client:
        old = f'/task/{mine[-1].id}'
        assert client.get(old, headers=headers()).json()['id'] == str(mine[-1].id)
        refused = client.patch(old, headers=headers(), json={'status': 'failed'})
        folder.path.rename(folder.path.with_name('gone'))
        for answer in (refused, client.get(old, headers=headers())):
            assert answer.status_code == 503 and 'archived' in answer.json()['detail']
            assert str(folder.path) not in answer.text and 'chunk' not in answer.text


def test_the_awaitable_store_offloads_too(world: World, folder: Directory) -> None:
    import asyncio

    db = world.db
    want = rows(db)
    ready(db, folder, world)

    async def life() -> None:
        report = await db.aio.offload(folder, Task)
        assert report is not None and len(report.offloaded) == 4
        assert await db.aio.all(Task.where().newest(10**6)) == want
        assert await db.aio.restore_chunk(Task, report.offloaded[0][1]) is True
        moved = await db.aio.retarget(folder)
        assert moved is not None and moved.chunks == 3

    asyncio.run(life())


# ---------------------------------------------------------------- what must not get past


def test_retarget_in_full_reads_every_object(
    world: World, folder: Directory, tmp_path: Path
) -> None:
    db = world.db
    want = rows(db)
    drop_all(db, folder, world.clock.advance)
    moved = tmp_path / 'moved'
    shutil.copytree(folder.path, moved)
    last = sorted(moved.glob('chunks/task/*.pq'))[-1]
    whole = last.read_bytes()
    last.write_bytes(b'\0' * len(whole))
    with pytest.raises(OffloadError, match='does not match its checksum'):
        db.retarget(moved, full=True)
    assert address_of_site(db.engine.site)['path'] == str(folder.path)  # type: ignore[index]
    last.write_bytes(whole)
    report = db.retarget(moved, full=True)
    assert report is not None and report.full and report.chunks == 4
    shutil.move(folder.path, tmp_path / 'gone')
    assert rows(db) == want


def test_a_target_under_a_folder_named_like_a_partition(world: World, tmp_path: Path) -> None:
    db = world.db
    want = rows(db)
    groups = Task.where().group(Task.status).agg(n=count())
    counted, hatch = db.all(groups), db.duck(t'SELECT * FROM {Task} ORDER BY id')
    drop_all(db, Directory(tmp_path / 'status=archive' / 'site=a'), world.clock.advance)
    assert rows(db) == want and db.all(groups) == counted
    assert db.duck(t'SELECT * FROM {Task} ORDER BY id') == hatch
    found = db.duck(t'SELECT count(*) FROM {Task.where(Task.owner == want[0].owner)}')
    assert found == [(sum(1 for row in want if row.owner == want[0].owner),)]


def test_sql_beside_offloaded_rows_writes_no_replica(world: World, folder: Directory) -> None:
    """DuckDB lets SQL write a file it lets it read, and the local replicas must be read."""
    db = world.db
    drop_all(db, folder, world.clock.advance, keep='2 chunks')
    (local, *_) = [ref for ref in sealed(db) if not ref.remote]
    path = replica_path(db.engine.path, 'task', local.id, local.version)
    whole = path.read_bytes()
    copy = f"COPY (SELECT 1 AS id) TO '{path}' (FORMAT parquet, USE_TMP_FILE false)"
    for sql in (
        copy,
        f'EXPLAIN ANALYZE {copy}',
        f'PREPARE p AS {copy}; EXECUTE p',
        f"EXPORT DATABASE '{path}'",
        f"ATTACH '{path}' AS other",
    ):
        with pytest.raises(OffloadError, match='statement in a session'):
            db.duck(t'SELECT count(*) FROM {Task}; ' + Template(sql))
        with db.engine.duckdb(db.engine.table('task')) as duck:
            with pytest.raises(OffloadError, match='statement in a session'):
                duck.execute(sql)
            with pytest.raises(OffloadError, match='statement in a session'):
                duck.sql(sql)
    assert path.read_bytes() == whole
    with db.engine.duckdb(db.engine.table('task')) as duck:  # its own tables are its own
        duck.execute('CREATE TABLE mine AS SELECT id FROM task')
        assert duck.execute('SELECT count(*) FROM mine').fetchone() == (48,)


def test_sql_cannot_list_what_was_read_from_the_target(world: World, target: Any) -> None:
    db = world.db
    db.scoped_duck_rows = 10**6
    drop_all(db, target, world.clock.advance)
    for store in (db, db.scoped(Task.owner == 'ada')):
        found = store.duck(
            t'SELECT count(*) FROM {Task}; SELECT * FROM duckdb_external_file_cache()'
        )
        assert found == []


MINE = Roles(
    own=Role({Task: See(columns={Task.id, Task.status}, where=lambda who: Task.owner == who.sub)})
)


@pytest.mark.parametrize('stop', ['limit', 'gone'])
def test_a_refusal_does_not_say_where_anothers_key_lies(
    world: World, folder: Directory, stop: str
) -> None:
    """A role whose rows could lie in these chunks, but do not, asks for keys on both sides of a
    chunk's first and last: were it refused on one side only, a search would find the key."""
    db = world.db
    drop_all(db, folder, world.clock.advance, keep='1 chunks')
    refs = [ref for ref in sealed(db) if ref.remote]
    if stop == 'gone':
        shutil.move(folder.path, folder.path.with_name('away'))
    limit = 0 if stop == 'limit' else None
    world.close()
    with Store(
        db.engine.path, Host, Task, clock=world.clock, roles=MINE, max_remote_chunks=limit
    ) as again:
        nobody = again.as_role('own', Who(iss='x', sub='bbb'))

        def refused(ask: Any) -> bool:
            try:
                assert not ask()
            except OffloadError as error:
                assert 'chunks/' not in str(error) and str(folder.path.parent) not in str(error)
                return True
            return False

        for ref in refs:
            for edge, out in ((ref.key_min, -1), (ref.key_max, 1)):
                key = int.from_bytes(edge)
                inside, outside = uuid.UUID(int=key), uuid.UUID(int=key + out)
                if inside.int >> 80 != outside.int >> 80:
                    continue
                for nth, ask in enumerate(
                    (
                        lambda k: nobody.get(Task, k),
                        lambda k: nobody.all(Task.where(Task.id == k)),
                        lambda k: nobody.all(Task.where(Task.id == k).newest(3)),
                        lambda k: nobody.all(Task.where(Task.id <= k).newest(3)),
                        lambda k: again.scoped(Task.owner == 'bbb').delete(Task, k),
                        lambda k: (
                            again.scoped(Task.owner == 'bbb')
                            .delete_where(Task.where(Task.id == k))
                            .rows
                        ),
                    )
                ):
                    one = refused(lambda ask=ask, k=inside: ask(k))
                    assert one == refused(lambda ask=ask, k=outside: ask(k))
                    assert one, (nth, ref.id, inside, outside)
        mine = again.scoped(Task.owner == 'bbb')
        for value in ('aaa', 'completed', 'zzz'):  # nor a value: inside its bounds, and not
            assert refused(lambda v=value: mine.all(Task.where(Task.status == v)))
        assert not refused(lambda: mine.all(Task.where(Task.id < uuid.UUID(int=1))))
        recent = uuid.UUID(bytes=max(ref.key_max for ref in refs))
        later = uuid.UUID(int=recent.int + (1 << 80))
        assert not refused(lambda: mine.all(Task.where(Task.id >= later)))


def test_a_scoped_read_filled_here_asks_the_target_nothing(world: World, folder: Directory) -> None:
    db = world.db
    ada = db.scoped(Task.owner == 'ada')
    want = ada.all(Task.where().newest(3))
    every_row = ada.all(Task.where().newest(10**6))
    drop_all(db, folder, world.clock.advance, keep='3 chunks')
    assert ada.all(Task.where().newest(10**6)) == every_row
    shutil.move(folder.path, folder.path.with_name('away'))
    assert ada.all(Task.where().newest(3)) == want
    with pytest.raises(OffloadError):
        ada.all(Task.where().newest(10**6))


@pytest.mark.usefixtures('no_keys')
def test_missing_keys_say_nothing_to_a_scoped_caller(
    world: World, folder: Directory, caplog: pytest.LogCaptureFixture
) -> None:
    db = world.db
    drop_all(db, folder, world.clock.advance)
    address = {
        'kind': 's3', 'bucket': 'secret-bucket', 'prefix': 'p', 'endpoint': 'http://127.0.0.1:9',
        'region': 'us-east-1', 'addressing': 'path', 'ca_file': None,
    }  # fmt: skip
    db.engine.site.index.execute(
        'UPDATE "_backup" SET value = ? WHERE key = \'offload\'', (json.dumps(address),)
    )
    with pytest.raises(OffloadError, match='no keys for s3://secret-bucket'):
        rows(db)
    with caplog.at_level(logging.WARNING, 'hypersqlite.remote'):
        with pytest.raises(OffloadError) as raised:
            rows(db.scoped(Task.owner == 'ada'))
    assert 'secret-bucket' not in str(raised.value) and 'keys' not in str(raised.value)
    assert 'no keys for s3://secret-bucket' in caplog.text
    with pytest.raises(OffloadError) as raised:
        db.scoped_duck_rows = 10**6
        db.scoped(Task.owner == 'ada').duck(t'SELECT * FROM {Task}')
    assert 'secret-bucket' not in str(raised.value)


def test_an_index_older_than_the_stubs(world: World, folder: Directory, tmp_path: Path) -> None:
    """index.db put back from a copy taken before the drop records the chunks as local."""
    db = world.db
    want = rows(db)
    ready(db, folder, world)
    path = db.engine.path
    world.close()
    shutil.copy(path / 'index.db', tmp_path / 'old.db')
    with Store(path, Host, Task, clock=world.clock) as again:
        assert len(again.offload(folder).offloaded) == 4  # type: ignore[union-attr]
        world.clock.advance(days=2)
        again.engine.gc()
    shutil.copy(tmp_path / 'old.db', path / 'index.db')
    with Store(path, Host, Task, clock=world.clock) as again:
        chunk = sealed(again)[0].id
        assert len(again.engine.check()['task'].stubs) == 4
        with pytest.raises(OffloadError, match='db rebuild'):
            rows(again)
        with pytest.raises(OffloadError, match='older than the files'):
            again.restore_chunk(Task, chunk)
        with pytest.raises(BackupError, match='its file is a stub'):
            again.backup(tmp_path / 'other')
        assert len(again.engine.table('task').rebuild_index()) == 4
        again.engine.gc()
        assert again.engine.check()['task'].ok and rows(again) == want
        assert again.restore_chunk(Task, chunk) is True and rows(again) == want
        assert again.backup(folder) is not None and verify(folder, full=True).ok


def test_any_damage_duckdb_trips_on_is_an_offload_error(world: World, folder: Directory) -> None:
    db = world.db
    drop_all(db, folder, world.clock.advance)
    path = object_of(folder, '*.pq')
    whole = path.read_bytes()
    rng = random.Random(7)
    raised = 0
    for _ in range(60):
        content = bytearray(whole)
        at = rng.randrange(len(whole) // 2, len(whole))
        content[at : at + 8] = rng.randbytes(8)
        path.write_bytes(content[: len(whole)])
        try:
            rows(db)
        except OffloadError:
            raised += 1
    assert raised > 10
    path.write_bytes(whole)


def test_a_replica_gone_from_this_disk_is_not_the_targets_fault(
    world: World, folder: Directory, monkeypatch: pytest.MonkeyPatch
) -> None:
    db = world.db
    drop_all(db, folder, world.clock.advance, keep='2 chunks')
    (local, *_) = [ref for ref in sealed(db) if not ref.remote]
    planned = db.plan(Task.where().agg(n=count_distinct(Task.id)))
    real = DuckSession._view

    def view(session: DuckSession, table: str) -> Any:  # gc, its grace past, runs just before
        replica_path(db.engine.path, 'task', local.id, local.version).unlink(missing_ok=True)
        return real(session, table)

    monkeypatch.setattr(DuckSession, '_view', view)
    with pytest.raises(HyperError, match='superseded or dropped') as raised:
        planned.run()
    assert not isinstance(raised.value, OffloadError)
    assert str(local.id) in str(raised.value) and str(folder.path) not in str(raised.value)


def test_a_release_that_reads_replicas_alone_raises(world: World, folder: Directory) -> None:
    """0.1.0a1 and 0.1.0a2, with duckdb(live=False), read the replica each row records, and leave
    out a chunk whose row records none."""
    db = world.db
    drop_all(db, folder, world.clock.advance)
    rows_ = db.engine.site.index.execute(
        "SELECT id, version, replica FROM task WHERE state = 'sealed'"
    ).fetchall()
    assert len(rows_) == 4 and all(replica == version for _, version, replica in rows_)
    for chunk, version, _ in rows_:
        path = replica_path(db.engine.path, 'task', uuid.UUID(bytes=bytes(chunk)), version)
        with pytest.raises(duckdb.Error, match='No magic bytes'):
            duckdb.sql(f"SELECT * FROM read_parquet('{path}')").fetchall()
