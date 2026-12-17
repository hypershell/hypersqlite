# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""Newest N without a map is `Site.walk`: the live chunks, then the sealed ones by `reach` in
pages. The walk reads index.db in one read transaction, on a connection of its own, so what
another connection seals, claims or writes between two pages changes nothing it sees."""

import sqlite3
from collections.abc import Callable, Iterator
from datetime import timedelta
from pathlib import Path
from typing import Any

import pytest
from conftest import START, Clock

from hypersqlite import Col, Hyper, Store
from hypersqlite.catalog import bound_columns, quote
from hypersqlite.errors import HyperError
from hypersqlite.ids import new_id
from hypersqlite.predicate import Col as Pick
from hypersqlite.site import Site


class Ev(Hyper, rotate='* * * * *', grace='0s', id_tolerance='2h'):
    tag: Col[int]


def paused(site: Site, after: int, then: Callable[[], None]) -> Callable[..., Iterator[Any]]:
    """site.walk, which runs `then` once it has given `after` chunks."""
    real = site.walk

    def walk(*args: Any, **kwargs: Any) -> Iterator[Any]:
        for n, ref in enumerate(real(*args, **kwargs), start=1):
            yield ref
            if n == after:
                then()

    return walk


def overlapping(path: Path, clock: Clock) -> None:
    """Twenty sealed one-minute chunks, and the active one holding a late id from minute 0:30:
    once it seals, every chunk whose keys start after that id has its reach raised."""
    with Store(path, Ev, clock=clock) as db:
        for minute in range(20):
            clock.set(START + timedelta(minutes=minute, seconds=1))
            db.insert_many([Ev(tag=minute) for _ in range(3)])
        clock.set(START + timedelta(minutes=20, seconds=1))
        db.insert(Ev(tag=20))
        db.engine.table('ev').insert([{'id': new_id(START + timedelta(seconds=30)), 'tag': 99}])
        db.engine.site.seal_due('ev')


def test_a_seal_that_raises_reach_during_the_walk_misses_nothing(
    tmp_path: Path, clock: Clock, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = tmp_path / 'site'
    overlapping(path, clock)
    query = Ev.where(Ev.tag == 2).newest(3)
    with Store(path, Ev, clock=clock) as quiet:
        want = quiet.all(query)
    assert len(want) == 3
    with Store(path, Ev, clock=clock) as reader, Store(path, Ev, clock=clock) as writer:
        site = reader.engine.site

        def seal() -> None:  # the live chunk and a page of eight given: the live one seals
            clock.advance(minutes=1)
            writer.engine.site.rotate('ev')
            assert writer.engine.site.seal_due('ev')
            raised = writer.engine.site.index.execute(
                "SELECT count(*) FROM ev WHERE state = 'sealed' AND reach > ?",
                (new_id(START + timedelta(minutes=19)).bytes,),
            ).fetchone()[0]
            assert raised > 9  # chunks the walk has not read sort above its cursor now

        monkeypatch.setattr(site, 'walk', paused(site, 9, seal))
        assert reader.all(query) == want
        monkeypatch.undo()
        assert reader.all(query) == want


def moved_during_the_walk(
    tmp_path: Path, clock: Clock, monkeypatch: pytest.MonkeyPatch, move: Callable[..., None]
) -> tuple[list[Any], list[Any], list[Any], Any, Any]:
    """newest(30) of 24 sealed chunks of two rows, paused after its first page while `move`
    gives the oldest of the 30 a key newer than every other: (before, during, after, the
    row's id, its new id)."""

    class Plain(Hyper, rotate='* * * * *', grace='0s'):
        tag: Col[int]

    path = tmp_path / 'site'
    with Store(path, Plain, clock=clock) as db:
        for minute in range(24):
            clock.set(START + timedelta(minutes=minute, seconds=1))
            db.insert_many([Plain(tag=0) for _ in range(2)])
        clock.advance(minutes=5)
        db.engine.site.rotate_due('plain')
        db.engine.site.seal_due('plain')
    query = Plain.where(Plain.tag == 0).newest(30)
    with Store(path, Plain, clock=clock) as db:
        before = [row.id for row in db.all(query)]
    row, moved = before[-1], new_id(clock() + timedelta(minutes=1))
    with Store(path, Plain, clock=clock) as reader, Store(path, Plain, clock=clock) as writer:
        site = reader.engine.site
        monkeypatch.setattr(site, 'walk', paused(site, 9, lambda: move(writer, row, moved)))
        during = [r.id for r in reader.all(query)]
        monkeypatch.undo()
        after = [r.id for r in reader.all(query)]
    return before, during, after, row, moved


def test_a_key_moved_past_reach_during_the_walk_reads_before_or_after(
    tmp_path: Path, clock: Clock, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Through the raw path (write_chunk without the guard), a key moved past its chunk's
    reach between two pages raises that reach: read afresh, a page would pass the chunk over
    and the row would be in neither place. The walk reads as of its start, so the answer is
    the one before the write or the one after."""

    def move(writer: Store, row: Any, moved: Any) -> None:
        site = writer.engine.site
        for ref in site.plan('plain', Pick('id') == row).chunks:
            with ref.read() as conn:
                if conn.execute('SELECT 1 FROM plain WHERE id = ?', (row.bytes,)).fetchone():
                    chunk = ref.id
        with site.write_chunk('plain', chunk) as conn:
            conn.execute('UPDATE plain SET id = ? WHERE id = ?', (moved.bytes, row.bytes))

    before, during, after, row, moved = moved_during_the_walk(tmp_path, clock, monkeypatch, move)
    assert row in before and moved in after and before != after
    assert during in (before, after)


def test_update_many_cannot_move_a_key_during_the_walk(
    tmp_path: Path, clock: Clock, monkeypatch: pytest.MonkeyPatch
) -> None:
    refused: list[BaseException] = []

    def move(writer: Store, row: Any, moved: Any) -> None:
        try:
            for conn, hits in writer.engine.table('plain').update_many([row]):
                conn.execute('UPDATE plain SET id = ? WHERE id = ?', (moved.bytes, hits[0]))
        except Exception as error:  # noqa: BLE001
            refused.append(error)

    before, during, after, _, _ = moved_during_the_walk(tmp_path, clock, monkeypatch, move)
    assert len(refused) == 1 and isinstance(refused[0], HyperError)
    assert 'cannot insert rows or change a key' in str(refused[0])
    assert during == before == after


def walk_reader(site: Site) -> sqlite3.Connection:
    (held,) = site._local.walkers
    return held.conn


def test_the_walks_transaction_ends_when_it_ends_is_dropped_or_raises(
    tmp_path: Path, clock: Clock
) -> None:
    path = tmp_path / 'site'
    overlapping(path, clock)
    with Store(path, Ev, clock=clock) as db:
        site = db.engine.site
        assert len(list(site.walk('ev'))) == 21  # ends
        assert not walk_reader(site).in_transaction
        walk = site.walk('ev')
        next(walk)
        assert not site._local.walkers  # in use: taken from the spares
        walk.close()  # dropped
        assert not walk_reader(site).in_transaction
        walk = site.walk('ev')
        next(walk)
        with pytest.raises(KeyError):
            walk.throw(KeyError('raised'))  # raises
        assert not walk_reader(site).in_transaction


def test_other_calls_on_the_thread_go_on_while_a_walk_is_open(tmp_path: Path, clock: Clock) -> None:
    """A walk holds its read transaction on a connection of its own: on the same thread, a
    plan, a write and a second walk go on while it is open, and a walk never closed holds
    only its own snapshot."""
    path = tmp_path / 'site'
    overlapping(path, clock)
    with Store(path, Ev, clock=clock) as db:
        site = db.engine.site
        first = site.walk('ev')
        given = [next(first)]
        assert len(site.plan('ev').chunks) == 21
        db.insert(Ev(tag=7))
        with site.write_chunk('ev', next(iter(site.walk('ev'))).id) as conn:
            conn.execute('UPDATE ev SET tag = tag')
        assert len(list(site.walk('ev'))) == 21  # a second walk, the first still open
        given += list(first)
        assert len(given) == 21
        left = site.walk('ev')
        next(left)  # never closed
        assert len(db.all(Ev.where(Ev.tag == 7).newest(5))) == 4  # three at minute 7, one now
        assert len(site._local.walkers) == 1  # the finished walks' connection, given back


def test_a_quiet_walk_reads_live_chunks_then_sealed_ones_by_reach(
    tmp_path: Path, clock: Clock
) -> None:
    """On a quiet store, the chunks and their order are what the tracking table says: the live
    ones by id descending, then the sealed ones by (reach, key minimum, id) descending."""
    path = tmp_path / 'site'
    overlapping(path, clock)
    with Store(path, Ev, clock=clock) as db:
        site = db.engine.site
        site.rotate('ev')
        low = quote(bound_columns('id')[0])
        live = [
            row[0]
            for row in site.index.execute(
                "SELECT id FROM ev WHERE state IN ('active','closing') OR dirty > 0 "
                'ORDER BY id DESC'
            )
        ]
        sealed = [
            row[0]
            for row in site.index.execute(
                f"SELECT id FROM ev WHERE state = 'sealed' AND dirty = 0 "
                f'ORDER BY reach DESC, {low} DESC, id DESC'
            )
        ]
        assert [ref.id.bytes for ref in site.walk('ev')] == live + sealed
        assert len(live) == 2 and len(sealed) > 16  # more than one page


def test_an_unpruned_walk_holds_nothing_on_the_threads_connection(
    tmp_path: Path, clock: Clock
) -> None:
    """In test mode every chunk comes by id, read from the tracking table at once: a walk left
    open holds no read on this thread's connection, so its later reads and writes go on."""
    path = tmp_path / 'site'
    overlapping(path, clock)
    with Store(path, Ev, clock=clock) as db, Store(path, Ev, clock=clock) as other:
        site = db.engine.site
        walk = site.walk('ev', prune=False)
        next(walk)
        assert not site.index.in_transaction
        other.engine.site.rotate('ev')
        assert len(site.plan('ev').chunks) == 22
        clock.advance(minutes=1)
        site.rotate('ev')
        walk.close()
