# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""`db.transaction()`: ordinary tables, all or nothing, its own writes read back, never waiting
on itself; hyper tables stand outside it."""

import asyncio
import sqlite3
import threading
import time
from collections.abc import Iterator
from pathlib import Path

import pytest
from world import Host, Task, World, build

from hypersqlite import Store, TransactionError, count, median
from hypersqlite.roles import Role, Roles, RoleStore, See, Who


@pytest.fixture
def world(tmp_path: Path) -> Iterator[World]:
    made = build(tmp_path, hours=2, per_hour=10)
    yield made
    made.close()


def _cores(db: Store | RoleStore, name: str) -> int | None:
    host = db.get(Host, name)
    return None if host is None else host.cores


def test_a_block_commits_on_a_clean_exit_and_reads_its_own_writes(world: World) -> None:
    db = world.db
    with db.transaction() as tx:
        host = tx.get(Host, 'n01')
        assert host is not None
        tx.set(Host, 'n01', cores=host.cores - 1)
        tx.insert(Host(name='n90', rack='r9', cores=4))
        tx.insert_many([Host(name='n91', rack='r9', cores=4), Host(name='n92', rack='r9', cores=4)])
        assert _cores(tx, 'n01') == host.cores - 1  # its own writes, read back
        assert len(tx.all(Host.where(Host.rack == 'r9'))) == 3
        assert tx.all(Host.where().agg(n=count()))[0]['n'] == len(db.all(Host.where())) + 3
        seen: list[int | None] = []
        other = threading.Thread(target=lambda: seen.append(_cores(db, 'n01')))
        other.start()
        other.join()
        assert seen == [host.cores]  # another thread reads what is committed
        assert tx.first(Task.where().newest(1)) is not None  # a hyper read: committed data
    assert _cores(db, 'n01') == host.cores - 1
    assert {h.name for h in db.all(Host.where(Host.rack == 'r9'))} == {'n90', 'n91', 'n92'}


def test_a_block_rolls_back_on_any_exception(world: World) -> None:
    db = world.db
    before = db.all(Host.where())
    with pytest.raises(KeyError):
        with db.transaction() as tx:
            tx.set(Host, 'n01', cores=999)
            tx.insert(Host(name='n90', rack='r9', cores=4))
            tx.delete(Host, 'n02')
            tx.set_many(Host, {'n03': {'cores': 1}})
            tx.set_where(Host.where(Host.rack == 'r1'), cores=0)
            tx.delete_where(Host.where(Host.rack == 'r2'))
            raise KeyError('the application changes its mind')
    assert db.all(Host.where()) == before


def test_every_write_in_the_grid_runs_in_the_block(world: World) -> None:
    db = world.db
    with db.transaction() as tx:
        tx.insert(Host, {'name': 'n90', 'rack': 'r9', 'cores': 1})
        tx.insert_many(Host, [{'name': 'n91', 'rack': 'r9', 'cores': 1}])
        assert tx.set(Host, 'n90', cores=2) is not None
        assert tx.set_many(Host, {'n91': {'cores': 3}, 'zz': {'cores': 1}}).missing == ['zz']
        assert tx.set_where(Host.where(Host.rack == 'r9'), cores=5).rows == 2
        assert tx.delete(Host, 'n90') is True
        assert tx.delete_many(Host, ['n91', 'zz']).missing == ['zz']
        assert tx.delete_where(Host.where(Host.rack == 'r9')).rows == 0
        assert db.get(Host, 'n90') is None  # nothing is committed yet: n90 never was
    assert db.all(Host.where(Host.rack == 'r9')) == []


def test_a_failed_call_inside_a_block_leaves_the_rest(world: World) -> None:
    db = world.db
    with db.transaction() as tx:
        tx.insert(Host(name='n90', rack='r9', cores=1))
        with pytest.raises(sqlite3.IntegrityError):  # the second row's key is taken
            tx.insert_many(
                [Host(name='n91', rack='r9', cores=1), Host(name='n01', rack='r', cores=1)]
            )
        assert tx.get(Host, 'n91') is None  # that call, all of it, undone
    assert db.get(Host, 'n90') is not None and db.get(Host, 'n91') is None


def test_a_hyper_table_stands_outside_a_block(world: World) -> None:
    db = world.db
    before = len(db.all(Task.where()))
    with pytest.raises(TransactionError, match='hyper table'):
        with db.transaction() as tx:
            tx.insert(Host(name='n90', rack='r9', cores=1))
            tx.insert(Task(owner='ada', status='queued'))
    assert db.get(Host, 'n90') is None and len(db.all(Task.where())) == before
    some = db.first(Task.where())
    assert some is not None
    with db.transaction() as tx:
        for write in (
            lambda: tx.set(Task, some.id, status='x'),
            lambda: tx.set_many(Task, {some.id: {'status': 'x'}}),
            lambda: tx.set_where(Task.where(Task.status == 'queued'), status='x'),
            lambda: tx.delete(Task, some.id),
            lambda: tx.delete_many(Task, [some.id]),
            lambda: tx.delete_where(Task.where(Task.status == 'queued')),
            lambda: tx.insert_many([Task(owner='ada', status='queued')]),
        ):
            with pytest.raises(TransactionError, match='hyper table'):
                write()
        assert tx.get(Task, some.id) == some  # reads are allowed
        with pytest.raises(TransactionError, match='SQLite only'):
            tx.all(Task.where().agg(m=median(Task.duration)))
        with pytest.raises(TransactionError, match='SQLite only'):
            tx.all(Task.where().agg(n=count()), engine='duckdb')
        with pytest.raises(TransactionError, match='join'):
            tx.all(Task.where().join(Host))
    assert db.get(Task, some.id) == some


def test_blocks_do_not_nest_and_never_wait_on_themselves(world: World) -> None:
    db = world.db
    with db.transaction() as tx:
        for nested in (db.transaction, tx.transaction, db.scoped(Host.rack == 'r1').transaction):
            with pytest.raises(TransactionError, match='do not nest'):
                with nested():
                    pass
        started = time.monotonic()
        for write in (
            lambda: db.set(Host, 'n01', cores=1),
            lambda: db.insert(Host(name='n90', rack='r9', cores=1)),
            lambda: db.delete(Host, 'n01'),
            lambda: db.insert(Task(owner='ada', status='queued')),  # hyper too: rotation, claims
            lambda: db.scoped(Host.rack == 'r1').set_where(Host.where(), cores=1),
        ):
            with pytest.raises(TransactionError, match='write through the block'):
                write()
        assert time.monotonic() - started < 1  # at once, not after the busy timeout
        assert db.get(Host, 'n01') is not None  # reads through the store are fine
        for refused in (lambda: tx.duck(t'SELECT 1'), tx.maintain, tx.close, lambda: tx.aio):
            with pytest.raises(TransactionError, match='has no'):
                refused()
    with pytest.raises(TransactionError, match='closed'):
        tx.get(Host, 'n01')
    with pytest.raises(TransactionError, match='closed'):
        tx.set(Host, 'n01', cores=1)
    assert db.set(Host, 'n01', cores=1) is not None  # the store writes again once it closes


def test_others_wait_for_a_block_as_for_any_lock(tmp_path: Path) -> None:
    with Store(tmp_path / 'site', Host, busy_timeout=5) as db:
        db.insert(Host(name='n01', rack='r1', cores=1))
        order: list[str] = []

        def writer() -> None:
            db.set(Host, 'n01', cores=2)
            order.append('writer')

        with db.transaction() as tx:
            tx.set(Host, 'n01', cores=9)
            other = threading.Thread(target=writer)
            other.start()
            time.sleep(0.2)
            order.append('block')
        other.join()
        assert order == ['block', 'writer'] and _cores(db, 'n01') == 2
    with Store(tmp_path / 'quick', Host, busy_timeout=0.1) as db:
        db.insert(Host(name='n01', rack='r1', cores=1))
        failed: list[BaseException] = []

        def impatient() -> None:
            try:
                db.set(Host, 'n01', cores=2)
            except sqlite3.OperationalError as error:
                failed.append(error)

        with db.transaction():
            other = threading.Thread(target=impatient)
            other.start()
            other.join()
        assert failed and 'locked' in str(failed[0])


def test_a_scoped_or_role_block_applies_the_scope(world: World) -> None:
    db = world.db
    r1 = db.scoped(Host.rack == 'r1')
    hidden = db.first(Host.where(Host.rack != 'r1'))
    assert hidden is not None
    with r1.transaction() as tx:
        assert tx.get(Host, hidden.name) is None
        assert tx.delete(Host, hidden.name) is False
        assert tx.set_many(Host, {hidden.name: {'cores': 1}}).missing == [hidden.name]
        assert all(h.rack == 'r1' for h in tx.all(Host.where()))
    assert db.get(Host, hidden.name) == hidden
    db.roles = Roles(
        racker=Role({Host: See(where=lambda who: Host.rack == who.sub, update={Host.cores})})
    )
    view = db.as_role('racker', Who(iss='hosts', sub='r1'))
    mine = db.first(Host.where(Host.rack == 'r1'))
    assert mine is not None
    with view.transaction() as tx:
        assert tx.set(Host, mine.name, cores=77) is not None
        assert tx.set(Host, hidden.name, cores=77) is None
        assert _cores(tx, mine.name) == 77
    assert _cores(db, mine.name) == 77 and db.get(Host, hidden.name) == hidden


def test_an_awaited_block(world: World) -> None:
    db = world.db

    async def run() -> None:
        adb = db.aio
        async with adb.transaction() as tx:
            host = await tx.get(Host, 'n01')
            assert host is not None
            await tx.set(Host, 'n01', cores=host.cores - 1)
            names = [f'g{i:02d}' for i in range(20)]
            await asyncio.gather(  # gathered calls take turns on the one connection
                *(tx.insert(Host(name=n, rack='rg', cores=1)) for n in names)
            )
            assert len(await tx.all(Host.where(Host.rack == 'rg'))) == 20
            with pytest.raises(TransactionError, match='write through the block'):
                await adb.set(Host, 'n02', cores=1)  # the store itself, from this task
        assert len(db.all(Host.where(Host.rack == 'rg'))) == 20
        with pytest.raises(RuntimeError):
            async with adb.transaction() as tx:
                await tx.insert(Host(name='gone', rack='rg', cores=1))
                raise RuntimeError('rolled back')
        assert db.get(Host, 'gone') is None

    asyncio.run(run())


def test_two_awaited_blocks_never_share_or_see_each_other(tmp_path: Path) -> None:
    with Store(tmp_path / 'site', Host, busy_timeout=5) as db:
        db.insert(Host(name='n01', rack='r1', cores=1))
        adb = db.aio
        seen: dict[str, int | None] = {}
        first_open = asyncio.Event()

        async def one() -> None:
            async with adb.transaction() as tx:
                await tx.set(Host, 'n01', cores=10)
                first_open.set()
                await asyncio.sleep(0.2)
                seen['one'] = (await tx.get(Host, 'n01')).cores  # type: ignore[union-attr]

        async def two() -> None:
            await first_open.wait()
            async with adb.transaction() as tx:  # waits for one's lock, off the loop
                seen['two'] = (await tx.get(Host, 'n01')).cores  # type: ignore[union-attr]
                await tx.set(Host, 'n01', cores=20)

        async def both() -> None:
            await asyncio.gather(one(), two())

        asyncio.run(both())
        assert seen == {'one': 10, 'two': 10} and _cores(db, 'n01') == 20
