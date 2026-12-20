# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""Insert unless present: `insert_many(rows, unless=Model.column)` writes only the rows whose
value in that column no row of the table holds, in any chunk. The receiving half of a copy
between stores: a batch that arrives twice writes nothing the second time, and the key is
still minted by the store that receives it."""

import subprocess
import sys
import uuid
from datetime import timedelta
from pathlib import Path

import pytest
from conftest import START, Clock

from hypersqlite import NULL, Col, Hyper, Indexed, Key, Stat, Store, Table
from hypersqlite.errors import ScopeError


class Copy(Hyper, rotate='* * * * *', grace='0s', id_tolerance='2h'):
    uid: Stat[uuid.UUID, Indexed]
    n: Col[int]
    note: Col[str | None] = NULL


def origin(n: int) -> list[Copy]:
    """Rows as another store made them: each with a uid minted where it was born."""
    return [Copy(uid=uuid.uuid7(), n=i) for i in range(n)]


def test_a_batch_that_arrives_twice_writes_nothing_the_second_time(
    tmp_path: Path, clock: Clock
) -> None:
    rows = origin(5)
    with Store(tmp_path / 'site', Copy, clock=clock) as db:
        clock.set(START + timedelta(seconds=5))
        first = db.insert_many(rows, unless=Copy.uid)
        again = db.insert_many(rows, unless=Copy.uid)
        stored = db.all(Copy.where())
    assert [row.uid for row in first] == [row.uid for row in rows]
    assert all(row.id is not None for row in first)  # minted here
    assert again == []
    assert len(stored) == 5


def test_a_value_in_a_sealed_chunk_is_present(tmp_path: Path, clock: Clock) -> None:
    rows = origin(6)
    with Store(tmp_path / 'site', Copy, clock=clock) as db:
        clock.set(START + timedelta(seconds=5))
        db.insert_many(rows[:3], unless=Copy.uid)
        clock.set(START + timedelta(minutes=1, seconds=5))
        db.insert(Copy(uid=uuid.uuid7(), n=99))  # rotates: the first chunk is closing
        db.engine.site.seal_due('copy')
        plan = db.engine.site.plan('copy')
        assert sorted(c.state for c in plan.chunks) == ['active', 'sealed']
        clock.set(START + timedelta(minutes=2, seconds=5))
        written = db.insert_many(rows, unless=Copy.uid)  # three old, three new
        count = len(db.all(Copy.where()))
    assert [row.n for row in written] == [3, 4, 5]
    assert count == 7


def test_a_value_in_a_closing_chunk_is_present(tmp_path: Path, clock: Clock) -> None:
    rows = origin(4)
    with Store(tmp_path / 'site', Copy, clock=clock) as db:
        clock.set(START + timedelta(seconds=5))
        db.insert_many(rows[:2], unless=Copy.uid)
        db.engine.site.rotate('copy')
        written = db.insert_many(rows, unless=Copy.uid)
    assert [row.n for row in written] == [2, 3]


def test_the_same_value_twice_in_one_call_is_written_once(tmp_path: Path) -> None:
    uid = uuid.uuid7()
    with Store(tmp_path / 'site', Copy) as db:
        written = db.insert_many(
            [Copy(uid=uid, n=1), Copy(uid=uid, n=2), Copy(uid=uuid.uuid7(), n=3)], unless=Copy.uid
        )
        count = len(db.all(Copy.where()))
    assert [row.n for row in written] == [1, 3]
    assert count == 2


def test_a_lookup_reads_only_the_chunks_whose_bounds_hold_the_values(
    tmp_path: Path, clock: Clock, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Thirty sealed one-minute chunks, each holding uids made in its minute: a batch of uids
    from minute 12 reads that chunk and the active one, nothing else."""
    with Store(tmp_path / 'site', Copy, clock=clock) as db:
        made = {}
        for minute in range(30):
            clock.set(START + timedelta(minutes=minute, seconds=1))
            made[minute] = [Copy(uid=uuid.uuid7(), n=minute) for _ in range(3)]
            db.insert_many(made[minute], unless=Copy.uid)
        clock.set(START + timedelta(minutes=31))
        db.insert(Copy(uid=uuid.uuid7(), n=31))
        db.engine.site.seal_due('copy')
        site = db.engine.site
        read: list = []
        real = type(site.plan('copy').chunks[0]).read

        def counted(chunk):  # type: ignore[no-untyped-def]
            read.append(chunk.id)
            return real(chunk)

        monkeypatch.setattr(type(site.plan('copy').chunks[0]), 'read', counted)
        written = db.insert_many(made[12], unless=Copy.uid)
    assert written == []
    assert len(read) == 1


def test_a_column_that_cannot_serve_is_refused_before_anything_is_read(tmp_path: Path) -> None:
    class Loose(Hyper, rotate='@daily'):
        plain: Col[uuid.UUID]
        bounded: Stat[uuid.UUID]
        indexed: Indexed[uuid.UUID]
        maybe: Stat[uuid.UUID | None, Indexed] = NULL
        good: Stat[uuid.UUID, Indexed]

    class Other(Table):
        name: Key[str]

    with Store(tmp_path / 'site', Loose, Other) as db:
        row = Loose(
            plain=uuid.uuid7(), bounded=uuid.uuid7(), indexed=uuid.uuid7(), good=uuid.uuid7()
        )
        for column in (Loose.plain, Loose.bounded, Loose.indexed, Loose.maybe, Loose.id):
            with pytest.raises(TypeError, match='Stat and Indexed'):
                db.insert_many([row], unless=column)
        with pytest.raises(TypeError, match='a column of Loose'):
            db.insert_many([row], unless=Other.name)
        with pytest.raises(TypeError, match='hyper table'):
            db.insert_many([Other(name='a')], unless=Other.name)
        assert db.all(Loose.where()) == []
        assert db.insert_many([row], unless=Loose.good) == [db.first(Loose.where())]


def test_a_scoped_store_refuses_it(tmp_path: Path) -> None:
    with Store(tmp_path / 'site', Copy) as db:
        scoped = db.scoped(Copy.n == 1)
        with pytest.raises(ScopeError, match='outside the scope'):
            scoped.insert_many([Copy(uid=uuid.uuid7(), n=1)], unless=Copy.uid)


def test_the_engine_marks_a_skipped_row_with_none(tmp_path: Path) -> None:
    with Store(tmp_path / 'site', Copy) as db:
        table = db.engine.table('copy')
        uid = uuid.uuid7().bytes
        first = table.insert([{'uid': uid, 'n': 1}], unless='uid')
        second = table.insert(
            [{'uid': uuid.uuid7().bytes, 'n': 2}, {'uid': uid, 'n': 3}], unless='uid'
        )
        with pytest.raises(ValueError, match='every row must give'):
            table.insert([{'n': 4}], unless='uid')
    assert first is not None and first[0] is not None
    assert second is not None and second[0] is not None and second[1] is None


WRITER = """
import sys, uuid
from hypersqlite import Col, Hyper, Indexed, Stat, Store

class Copy(Hyper, rotate='16K'):
    uid: Stat[uuid.UUID, Indexed]
    n: Col[int]

site, me = sys.argv[1], int(sys.argv[2])
uids = [uuid.UUID(line) for line in open(sys.argv[3]).read().split()]
with Store(site, Copy) as db:
    for start in range(0, len(uids), 7):
        db.insert_many([Copy(uid=u, n=me) for u in uids[start:start + 7]], unless=Copy.uid)
"""


class Busy(Hyper, rotate='16K'):
    uid: Stat[uuid.UUID, Indexed]
    n: Col[int]


def test_processes_sending_the_same_rows_write_each_once(tmp_path: Path) -> None:
    """Four processes receive the same 800 rows at once, across rotations: each uid is
    written by exactly one of them."""
    site = tmp_path / 'site'
    uids = tmp_path / 'uids'
    sent = [uuid.uuid7() for _ in range(800)]
    uids.write_text('\n'.join(str(u) for u in sent))
    Store(site, Busy).close()
    procs = [
        subprocess.Popen(
            [sys.executable, '-c', WRITER.replace('Copy', 'Busy'), str(site), str(me), str(uids)]
        )
        for me in range(4)
    ]
    for proc in procs:
        assert proc.wait() == 0
    with Store(site, Busy) as db:
        stored = db.all(Busy.where())
        chunks = len(db.engine.site.plan('busy').chunks)
    assert chunks > 2
    assert sorted(row.uid for row in stored) == sorted(sent)
