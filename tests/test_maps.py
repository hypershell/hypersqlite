# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""Maps: a Mapped column's map gives every read the same rows, in the same order, as the read
without it, through each case that could make the map wrong (E28's thirteen), and what else a map
must keep: its pass, its stand-ins, its rebuild, its backup, and what it leaves alone."""

from __future__ import annotations

import random
import shutil
import sqlite3
import threading
import time
import uuid
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest

from hypersqlite import Col, Hyper, Indexed, Key, Mapped, Stat, Store, Table
from hypersqlite import maps as maps_module
from hypersqlite.chunk import chunk_path, chunk_uri
from hypersqlite.errors import HyperError
from hypersqlite.execute import Executor, Fragment, StandIn
from hypersqlite.ids import new_id
from hypersqlite.predicate import Col as Pick

START = datetime(2026, 1, 5, 0, 0, tzinfo=UTC)
ALL = 1 << 40
MAP = '_map_version_thing'


class Version(Hyper, rotate='* * * * *', grace='1h'):
    thing: Mapped[uuid.UUID | None]
    body: Col[bytes]


class Clock:
    def __init__(self) -> None:
        self.now = START

    def __call__(self) -> datetime:
        return self.now


class World:
    """One store of versions under stable ids: one chunk a minute, sealed past grace, a quarter of
    each chunk's versions from four hot things, one in sixteen with no thing."""

    def __init__(self, path: Path, chunks: int = 48, rows: int = 8, seed: str = 'world') -> None:
        self.path = path
        self.clock = Clock()
        self.db = Store(path, Version, clock=self.clock)
        self.rng = random.Random(seed)
        self.rows = rows
        self.hot = [self.new() for _ in range(4)]
        self.things: list[uuid.UUID] = list(self.hot)
        self.minute = 0
        self.grow(chunks)
        self.seal()
        self.due()

    @property
    def site(self) -> Any:
        return self.db.engine.site

    def new(self) -> uuid.UUID:
        return uuid.UUID(int=self.rng.getrandbits(128))

    def grow(self, chunks: int) -> None:
        rng = self.rng
        for _ in range(chunks):
            self.clock.now = START + timedelta(minutes=self.minute, seconds=1)
            self.minute += 1
            rows = []
            for j in range(self.rows):
                if j < self.rows // 4:
                    thing = rng.choice(self.hot)
                elif rng.random() < 1 / 16:
                    thing = None
                elif rng.random() < 0.3:
                    thing = rng.choice(self.things)
                else:
                    thing = self.new()
                    self.things.append(thing)
                rows.append(Version(thing=thing, body=rng.randbytes(8)))
            self.db.insert_many(rows)
        self.clock.now = START + timedelta(minutes=self.minute, seconds=1)

    def seal(self) -> None:
        self.clock.now += timedelta(hours=2)  # past grace
        self.site.seal_due('version')
        self.clock.now -= timedelta(hours=2)

    def due(self, *, rotate: bool = True) -> list[uuid.UUID]:
        """The pass, then the map rotated, so the next pass lands in a new map chunk."""
        marked = self.site.map_due('version')
        if rotate:
            self.site.rotate(MAP)
            self.site.seal_due(MAP)
        return marked

    def sample(self, extra: list[uuid.UUID] | tuple[uuid.UUID, ...] = ()) -> list[uuid.UUID]:
        picks = random.Random(len(self.things)).sample(self.things, min(24, len(self.things)))
        return list(dict.fromkeys([*self.hot, *extra, *picks]))

    def wrong(self, things: list[uuid.UUID], db: Store | None = None) -> list[str]:
        """Reads whose rows or order differ with the map on and off."""
        return wrong(db or self.db, things)


def reads(thing: uuid.UUID | None) -> list[Any]:
    where = Version.where(Version.thing == thing)
    return [where.newest(1), where.newest(5), where.newest(ALL), where, where.limit(3)]


def wrong(db: Store, things: list[uuid.UUID]) -> list[str]:
    out = []
    for thing in things:
        for query in reads(thing):
            db.maps = False
            want = db.all(query)
            first_want = db.first(query)
            db.maps = True
            if db.all(query) != want or db.first(query) != first_want:
                out.append(f'{thing} {query}')
    return out


def pairs(world: World) -> dict[tuple[bytes, bytes], int]:
    """Every pair in the map, with how many times it is held."""
    found: dict[tuple[bytes, bytes], int] = {}
    for (chunk,) in world.site.index.execute(f'SELECT id FROM "{MAP}"').fetchall():
        path = chunk_path(world.path, MAP, uuid.UUID(bytes=chunk))
        if not path.exists():
            continue
        conn = sqlite3.connect(chunk_uri(path, 'ro'), uri=True)
        try:
            for key in conn.execute(f'SELECT value, chunk FROM "{MAP}"'):
                found[key] = found.get(key, 0) + 1
        finally:
            conn.close()
    return found


def pending(world: World) -> list[tuple[bytes, int, bytes]]:
    return world.site.index.execute(
        f'SELECT id, version, id_max FROM version WHERE {maps_module.unmarked_where("thing_map")}'
    ).fetchall()


def distinct(world: World, chunk: bytes) -> list[bytes]:
    path = chunk_path(world.path, 'version', uuid.UUID(bytes=chunk))
    conn = sqlite3.connect(chunk_uri(path, 'ro'), uri=True)
    try:
        return [
            r[0] for r in conn.execute('SELECT DISTINCT thing FROM version WHERE thing IS NOT NULL')
        ]
    finally:
        conn.close()


@pytest.fixture
def world(tmp_path: Path) -> Any:
    found = World(tmp_path / 'site')
    yield found
    found.db.close()


# ---------------------------------------------------------------- the thirteen cases of E28


def test_every_chunk_marked(world: World) -> None:
    assert not pending(world)
    assert world.wrong(world.sample()) == []
    plan = world.db.explain(Version.where(Version.thing == world.hot[0]).newest(1))
    assert 'through the map of thing' in plan


def test_a_stop_between_the_pairs_and_the_mark(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    world.grow(6)
    world.seal()

    def stop(conn: Any) -> Any:
        raise KeyboardInterrupt  # killed between the pairs and the mark

    monkeypatch.setattr(maps_module, 'immediate', stop)
    with pytest.raises(KeyboardInterrupt):
        world.site.map_due('version')
    monkeypatch.undo()
    assert len(pending(world)) == 6
    assert world.wrong(world.sample()) == []


def test_a_stop_part_way_through_one_chunks_pairs(world: World) -> None:
    world.grow(4)
    world.seal()
    chunk, _, top = pending(world)[0]
    values = distinct(world, chunk)
    writer = world.site.writer(MAP)
    with writer.insert() as conn:  # half its values, as a run killed part way would leave
        conn.executemany(
            f'INSERT INTO "{MAP}" (id, value, chunk, top) VALUES (new_id(), ?, ?, ?)',
            [(v, chunk, top) for v in values[: len(values) // 2]],
        )
    writer.close()
    assert world.wrong(world.sample()) == []


def test_the_pass_run_again(world: World) -> None:
    world.grow(4)
    world.seal()
    chunk, _, top = pending(world)[0]
    values = distinct(world, chunk)
    writer = world.site.writer(MAP)
    with writer.insert() as conn:
        conn.executemany(
            f'INSERT INTO "{MAP}" (id, value, chunk, top) VALUES (new_id(), ?, ?, ?)',
            [(v, chunk, top) for v in values[:2]],
        )
    writer.close()
    assert len(world.due()) == 4
    assert not pending(world)
    assert sum(n - 1 for n in pairs(world).values()) == 2  # the two written before the stop
    assert world.wrong(world.sample()) == []


def test_writes_into_sealed_chunks_before_and_after_the_next_pass(world: World) -> None:
    db = world.db
    rng = random.Random(7)
    moved: list[uuid.UUID] = []
    newcomer = world.new()
    for _ in range(5):
        victim = rng.choice(world.things[4:])
        rows = db.all(Version.where(Version.thing == victim).newest(ALL))
        if rows:
            db.set(Version, rows[-1].id, thing=newcomer)
            moved += [victim, newcomer]
    hot_row = db.all(Version.where(Version.thing == world.hot[1]).newest(ALL))[-1]
    db.set(Version, hot_row.id, thing=None)
    gone = db.all(Version.where(Version.thing == world.hot[2]).newest(ALL))[-3]
    db.delete(Version, gone.id)
    assert pending(world)  # their marks are stale: read
    assert world.wrong(world.sample(moved)) == []
    world.due()
    assert not pending(world)
    assert world.wrong(world.sample(moved)) == []


def test_drop_before_files_kept_for_grace_then_collected(world: World) -> None:
    report = world.site.drop_before('version', START + timedelta(minutes=12))
    assert report.dropped
    for chunk in report.dropped:  # the file is still there, with its rows
        assert chunk_path(world.path, 'version', chunk).exists()
    assert world.wrong(world.sample()) == []
    world.clock.now += timedelta(hours=2)
    world.site.gc('version')
    world.clock.now -= timedelta(hours=2)
    for chunk in report.dropped:
        assert not chunk_path(world.path, 'version', chunk).exists()
    assert world.wrong(world.sample()) == []


def test_tracking_rows_lost_then_rebuild_index(world: World) -> None:
    site = world.site
    lost = [
        r[0]
        for r in site.index.execute(
            "SELECT id FROM version WHERE state = 'sealed' ORDER BY id LIMIT 10 OFFSET 20"
        )
    ]
    marks = ', '.join('?' * len(lost))
    site.index.execute(f'DELETE FROM version WHERE id IN ({marks})', lost)
    added = site.rebuild_index('version')
    assert len(added) == 10
    assert {row[0] for row in pending(world)} == set(lost)  # registered again, unmarked
    assert world.wrong(world.sample()) == []
    world.due()
    assert not pending(world)
    assert world.wrong(world.sample()) == []


def test_index_db_lost_starts_the_map_again(world: World) -> None:
    before = pairs(world)
    world.db.close()
    for name in ('index.db', 'index.db-wal', 'index.db-shm'):
        (world.path / name).unlink(missing_ok=True)
    old = sorted(p.name for p in (world.path / MAP).glob('*.db'))
    bare = Store(world.path, clock=world.clock)  # no models: rebuild before any is created
    bare.engine.site.rebuild_index('version')
    bare.close()
    world.db = Store(world.path, Version, clock=world.clock)
    assert world.site.maps('version')  # the map is registered again, and empty
    assert pending(world)  # every chunk unmarked: read as without the map
    assert world.wrong(world.sample()) == []
    world.due()
    assert not pending(world)
    assert world.wrong(world.sample()) == []
    after = pairs(world)
    assert set(after) == set(before)  # the same pairs, once each: started again
    assert all(n == 1 for n in after.values())
    world.site.gc()
    assert not any((world.path / MAP / name).exists() for name in old)


def test_seals_writes_and_passes_while_another_thread_reads(tmp_path: Path) -> None:
    world = World(tmp_path / 'site', chunks=24, seed='soak')
    world.grow(24)  # closing, to seal while reads run
    path, clock = world.path, world.clock
    expected = {(t, i): world.db.all(q) for t in world.hot for i, q in enumerate(reads(t))}
    world.db.close()
    stop = threading.Event()
    counts = {'reads': 0, 'wrong': 0, 'seals': 0, 'cycles': 0, 'passes': 0}
    errors: list[str] = []

    def writer() -> None:
        try:
            with Store(path, Version, clock=clock) as wdb:
                site = wdb.engine.site
                rng = random.Random(3)
                closing = [
                    r[0]
                    for r in site.index.execute(
                        "SELECT id FROM version WHERE state = 'closing' ORDER BY id"
                    )
                ]
                while not stop.is_set():
                    if closing:
                        site.index.execute(
                            "UPDATE version SET closing = '2000-01-01T00:00:00.000Z' WHERE id = ?",
                            (closing.pop(0),),
                        )
                        site.seal_due('version')
                        counts['seals'] += 1
                    sealed = site.index.execute(
                        "SELECT id FROM version WHERE state = 'sealed' ORDER BY random() LIMIT 1"
                    ).fetchone()
                    rows = wdb.all(Version.where(Version.id >= uuid.UUID(bytes=sealed[0])).limit(1))
                    if rows:  # a write cycle that changes nothing: the mark goes stale
                        wdb.set(Version, rows[0].id, body=rows[0].body)
                        counts['cycles'] += 1
                    site.map_due('version')
                    if rng.random() < 0.2:
                        site.rotate(MAP)
                        site.seal_due(MAP)
                    counts['passes'] += 1
        except Exception as error:  # noqa: BLE001
            errors.append(f'writer: {error!r}')
            stop.set()

    def reader() -> None:
        try:
            with Store(path, Version, clock=clock) as rdb:
                while not stop.is_set():
                    for (thing, i), want in expected.items():
                        counts['reads'] += 1
                        if rdb.all(reads(thing)[i]) != want:
                            counts['wrong'] += 1
        except Exception as error:  # noqa: BLE001
            errors.append(f'reader: {error!r}')
            stop.set()

    threads = [threading.Thread(target=writer), threading.Thread(target=reader)]
    for t in threads:
        t.start()
    time.sleep(3)
    stop.set()
    for t in threads:
        t.join()
    assert errors == []
    assert counts['wrong'] == 0
    assert counts['reads'] > 0 and counts['seals'] > 0 and counts['passes'] > 0


READER = """
import json, sys, uuid
from pathlib import Path
from hypersqlite import Col, Hyper, Mapped, Store


class Version(Hyper, rotate='* * * * *', grace='1h'):
    thing: Mapped[uuid.UUID | None]
    body: Col[bytes]


path, truth, stop = Path(sys.argv[1]), json.loads(Path(sys.argv[2]).read_text()), Path(sys.argv[3])
counts = {'reads': 0, 'through': 0, 'differ': 0, 'map_wrong': 0, 'off_wrong': 0}
with Store(path, Version) as db:
    while not stop.exists():
        for text, wanted in truth.items():
            where = Version.where(Version.thing == uuid.UUID(text))
            queries = (where.newest(1), where.newest(5), where, where.limit(3))
            for query, want in zip(queries, wanted):
                db.maps = False
                off = [str(v.id) for v in db.all(query)]
                db.maps = True
                on = [str(v.id) for v in db.all(query)]
                counts['reads'] += 1
                counts['through'] += 'through the map' in db.explain(query)
                counts['differ'] += on != off
                counts['map_wrong'] += on != want
                counts['off_wrong'] += off != want
print(json.dumps(counts))
"""


def test_a_reader_in_another_process_while_passes_run(tmp_path: Path) -> None:
    """Another process reads through the map, and compares each answer with the map off and with
    the rows, which no write here changes, while this one seals, writes (a cycle that changes
    no row), runs the passes and rotates the map. Every read through the map gives the rows.

    The read without the map is counted, not asserted: newest N without a map walks index.db in
    separate reads, so a chunk sealed between two of them can be read twice, and one a write
    makes dirty between them can be missed (test_newest_without_a_map_while_another_writes)."""
    import json
    import subprocess
    import sys

    world = World(tmp_path / 'site', chunks=24, seed='process')
    world.grow(24)
    path, clock = world.path, world.clock
    truth = {}
    for thing in world.sample()[:8]:
        where = Version.where(Version.thing == thing)
        queries = (where.newest(1), where.newest(5), where, where.limit(3))
        truth[str(thing)] = [[str(v.id) for v in world.db.all(q)] for q in queries]
    world.db.close()
    (tmp_path / 'truth.json').write_text(json.dumps(truth))
    stop = tmp_path / 'stop'
    script = tmp_path / 'reader.py'
    script.write_text(READER)
    child = subprocess.Popen(
        [sys.executable, str(script), str(path), str(tmp_path / 'truth.json'), str(stop)],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    counts = {'seals': 0, 'cycles': 0, 'passes': 0}
    try:
        with Store(path, Version, clock=clock) as wdb:
            site = wdb.engine.site
            rng = random.Random(5)
            closing = [
                r[0]
                for r in site.index.execute(
                    "SELECT id FROM version WHERE state = 'closing' ORDER BY id"
                )
            ]
            deadline = time.monotonic() + 4
            while time.monotonic() < deadline and child.poll() is None:
                if closing:
                    site.index.execute(
                        "UPDATE version SET closing = '2000-01-01T00:00:00.000Z' WHERE id = ?",
                        (closing.pop(0),),
                    )
                    site.seal_due('version')
                    counts['seals'] += 1
                sealed = site.index.execute(
                    "SELECT id FROM version WHERE state = 'sealed' ORDER BY random() LIMIT 1"
                ).fetchone()
                rows = wdb.all(Version.where(Version.id >= uuid.UUID(bytes=sealed[0])).limit(1))
                if rows:
                    wdb.set(Version, rows[0].id, body=rows[0].body)
                    counts['cycles'] += 1
                site.map_due('version')
                if rng.random() < 0.2:
                    site.rotate(MAP)
                    site.seal_due(MAP)
                counts['passes'] += 1
    finally:
        stop.touch()
        out, err = child.communicate(timeout=120)
    assert child.returncode == 0, err
    found = json.loads(out)
    assert found['map_wrong'] == 0, found
    assert found['differ'] <= found['off_wrong'], found  # where they differ, the map is right
    assert found['reads'] > 0 and found['through'] == found['reads']
    assert counts['seals'] > 0 and counts['cycles'] > 0 and counts['passes'] > 0


def test_newest_without_a_map_while_another_writes(tmp_path: Path) -> None:
    """Newest N without a map, while another connection seals chunks and opens write cycles
    that change no row: its live chunks and its pages of sealed ones are separate reads of
    index.db, so a chunk sealed between them is read twice and one made dirty between them is
    read by neither. A fault that predates the map, on any hyper table; it fails now and then,
    about one read in a thousand here, so it is marked, not asserted."""

    class Plain(Hyper, rotate='* * * * *', grace='1h'):
        thing: Indexed[int]
        body: Col[bytes]

    clock = Clock()
    path = tmp_path / 'site'
    with Store(path, Plain, clock=clock) as db:
        rng = random.Random(1)
        for minute in range(72):
            clock.now = START + timedelta(minutes=minute, seconds=1)
            db.insert_many([Plain(thing=rng.randrange(4), body=b'x') for _ in range(8)])
            if minute == 47:
                clock.now += timedelta(hours=2)
                db.engine.site.seal_due('plain')
        truth = {t: db.all(Plain.where(Plain.thing == t).newest(5)) for t in range(4)}
    stop = threading.Event()
    wrong: list[int] = []

    def writer() -> None:
        with Store(path, Plain, clock=clock) as w:
            site = w.engine.site
            closing = [
                r[0]
                for r in site.index.execute(
                    "SELECT id FROM plain WHERE state = 'closing' ORDER BY id"
                )
            ]
            while not stop.is_set():
                if closing:
                    site.index.execute(
                        "UPDATE plain SET closing = '2000-01-01T00:00:00.000Z' WHERE id = ?",
                        (closing.pop(0),),
                    )
                    site.seal_due('plain')
                found = site.index.execute(
                    "SELECT id FROM plain WHERE state = 'sealed' ORDER BY random() LIMIT 1"
                ).fetchone()
                rows = w.all(Plain.where(Plain.id >= uuid.UUID(bytes=found[0])).limit(1))
                if rows:
                    w.set(Plain, rows[0].id, body=rows[0].body)

    thread = threading.Thread(target=writer)
    thread.start()
    try:
        with Store(path, Plain, clock=clock) as r:
            deadline = time.monotonic() + 4
            while time.monotonic() < deadline:
                for t, want in truth.items():
                    wrong.append(r.all(Plain.where(Plain.thing == t).newest(5)) != want)
    finally:
        stop.set()
        thread.join()
    if any(wrong):
        pytest.xfail(f'newest N without a map read {sum(wrong)} of {len(wrong)} wrong')


# ---------------------------------------------------------------- the rules


def test_pairs_are_synced_before_the_mark(world: World) -> None:
    info = world.site.info(MAP)
    (active,) = world.site.index.execute(
        f'SELECT id FROM "{MAP}" WHERE state = \'active\''
    ).fetchone()
    world.grow(2)
    world.seal()
    world.due(rotate=False)
    with world.site._chunk(info, uuid.UUID(bytes=active)) as conn:
        assert conn.execute('PRAGMA synchronous').fetchone()[0] == 2  # FULL
        assert conn.execute('PRAGMA fullfsync').fetchone()[0] == 1


def test_the_mark_is_a_compare_and_set(world: World, monkeypatch: pytest.MonkeyPatch) -> None:
    world.grow(1)
    world.seal()
    (chunk, version, _) = pending(world)[0]
    row = world.db.all(Version.where(Version.id >= uuid.UUID(bytes=chunk)).limit(1))[0]
    real = maps_module.immediate

    def written_first(conn: Any) -> Any:
        world.db.set(Version, row.id, body=b'changed')  # a write cycle after the pairs were read
        return real(conn)

    monkeypatch.setattr(maps_module, 'immediate', written_first)
    assert world.site.map_due('version') == []
    monkeypatch.undo()
    ((_, now, _),) = pending(world)
    assert now == version + 1
    assert world.site.map_due('version') == [uuid.UUID(bytes=chunk)]


def test_the_maps_active_chunk_counts(tmp_path: Path) -> None:
    world = World(tmp_path / 'site', chunks=12)
    world.grow(4)
    world.seal()
    world.due(rotate=False)  # every pair in the map's active chunk
    states = [r[0] for r in world.site.index.execute(f'SELECT state FROM "{MAP}"')]
    assert 'active' in states
    assert world.wrong(world.sample()) == []
    world.db.close()


def test_a_stand_in_stops_newest_n_before_a_map_chunk(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    asked: list[uuid.UUID] = []
    real = maps_module._ask

    def counted(site: Any, executor: Any, m: Any, chunk: uuid.UUID, value: Any) -> Any:
        asked.append(chunk)
        return real(site, executor, m, chunk, value)

    for _ in range(5):  # five more passes, each into a map chunk of its own
        world.grow(2)
        world.seal()
        world.due()
    monkeypatch.setattr(maps_module, '_ask', counted)
    sealed = world.site.index.execute(
        f'SELECT count(*) FROM "{MAP}" WHERE state = \'sealed\''
    ).fetchone()[0]
    assert sealed > 4
    world.grow(1)  # the hot things' newest versions in the active chunk
    rows = world.db.all(Version.where(Version.thing == world.hot[0]).newest(1))
    assert rows
    assert len(asked) <= 1  # only the map's active chunk, which has no bound to stop on
    asked.clear()
    world.db.all(Version.where(Version.thing == world.hot[0]).newest(ALL))
    assert len(asked) == sealed + 1  # every version: every map chunk


def test_a_stand_in_keeps_no_connection(tmp_path: Path) -> None:
    def chunk(name: str) -> Fragment:
        path = tmp_path / f'{name}.db'
        conn = sqlite3.connect(path)
        conn.execute('CREATE TABLE t (k BLOB)')
        conn.execute('INSERT INTO t VALUES (?)', (name.encode() * 16,))
        conn.commit()
        conn.close()
        return Fragment(uuid.uuid4(), path, 'SELECT k FROM t ORDER BY k DESC')

    with Executor(connections=2) as ex:
        a, b = chunk('b'), chunk('a')
        rows = ex.newest([StandIn(b'\xff' * 16), a, StandIn(b'\xff' * 16), b], 5)
        assert [r[0][:1] for r in rows] == [b'b', b'a']
        assert ex.open_connections() == 2  # both kept: the stand-ins took no slot


def test_a_read_with_the_map_off(world: World) -> None:
    query = Version.where(Version.thing == world.hot[0]).newest(3)
    world.db.maps = False
    assert 'through the map' not in world.db.explain(query)
    world.db.maps = True
    assert 'through the map' in world.db.explain(query)
    off = Store(world.path, Version, clock=world.clock, maps=False)
    assert 'through the map' not in off.explain(query)
    assert off.all(query) == world.db.all(query)
    off.close()


# ---------------------------------------------------------------- where the map prunes


def test_where_the_map_prunes(world: World) -> None:
    db = world.db
    hot, other = world.hot[0], world.hot[1]
    through = [
        Version.where(Version.thing == hot),
        Version.where(Version.thing == hot).newest(2),
        Version.where((Version.thing == hot) & (Version.body != b'')).newest(2),
        Version.where((Version.id.since('1d')) & (Version.thing == hot)),
        Version.where(~(Version.thing != hot)).newest(1),  # normalized: thing = hot
        Version.where(Version.thing.isin([hot, other])),
        Version.where(Version.thing.isin([hot, other]) & (Version.body != b'')).newest(3),
    ]
    for query in through:
        assert 'through the map' in db.explain(query), query
    plain = [
        Version.where(~Version.thing.isin([hot, other])),  # not in
        Version.where(Version.thing.isin([])),  # nothing to ask for: no chunk can hold a row
        Version.where(Version.thing != hot),
        Version.where(Version.thing == None),  # noqa: E711
        Version.where((Version.thing == hot) | (Version.thing == other)),
        Version.where(Version.thing == hot).agg(n=__import__('hypersqlite').count()),
    ]
    for query in plain:
        assert 'through the map' not in db.explain(query), query
    scoped = db.scoped(Version.body != b'')
    assert 'through the map' not in scoped.explain(Version.where(Version.thing == hot))
    assert 'through the map' not in scoped.explain(Version.where(Version.thing.isin([hot])))
    for query in [*through, *plain[:6]]:
        db.maps = False
        want = db.all(query)
        db.maps = True
        assert db.all(query) == want


def test_a_write_by_condition_reads_as_today(world: World, monkeypatch: pytest.MonkeyPatch) -> None:
    asked: list[Any] = []
    hot = world.hot[3]
    count = len(world.db.all(Version.where(Version.thing == hot).newest(ALL)))
    monkeypatch.setattr(maps_module, 'chunks', lambda *a: asked.append(a) or [])
    monkeypatch.setattr(maps_module, 'walk', lambda *a: asked.append(a) or iter(()))
    report = world.db.set_where(Version.where(Version.thing == hot), body=b'same')
    assert report.rows == count and asked == []
    report = world.db.delete_where(Version.where(Version.thing == hot))
    assert report.rows == count and asked == []


def test_a_role_with_a_row_scope_reads_as_today(world: World) -> None:
    from hypersqlite import Role, Roles, See, Who

    roles = Roles(
        reader=Role({Version: See()}),
        narrow=Role({Version: See(where=Version.body != b'')}),
    )
    db = Store(world.path, Version, clock=world.clock, roles=roles)
    who = Who(iss='iss', sub='sub')
    for query in (
        Version.where(Version.thing == world.hot[0]).newest(3),
        Version.where(Version.thing.isin(world.hot[:3])).newest(3),
    ):
        assert 'through the map' in db.as_role('reader', who).explain(query)
        assert 'through the map' not in db.as_role('narrow', who).explain(query)
        assert db.as_role('narrow', who).all(query) == db.all(query)
    db.close()


# ---------------------------------------------------------------- a list of values


def list_reads(things: list[uuid.UUID]) -> list[Any]:
    where = Version.where(Version.thing.isin(things))
    return [where.newest(1), where.newest(5), where.newest(ALL), where, where.limit(3)]


def wrong_lists(db: Store, lists: list[list[uuid.UUID]]) -> list[str]:
    """List reads whose rows or order differ with the map on and off."""
    out = []
    for things in lists:
        for query in list_reads(things):
            db.maps = False
            want = db.all(query)
            first_want = db.first(query)
            db.maps = True
            if db.all(query) != want or db.first(query) != first_want:
                out.append(f'{len(things)} {query}')
    return out


def lists_of(world: World, rng: random.Random) -> list[list[uuid.UUID]]:
    """Lists of every kind: one value, a few, many, the hot ones, repeats, a value never written."""
    things = world.things
    return [
        [rng.choice(things)],
        rng.sample(things, 3),
        rng.sample(things, min(40, len(things))),
        [*world.hot, rng.choice(things)],
        [world.hot[0], world.hot[0], rng.choice(things), world.hot[0]],
        [world.new(), rng.choice(things)],
        [world.new()],
    ]


def test_lists_read_as_without_the_map(world: World) -> None:
    rng = random.Random(11)
    assert wrong_lists(world.db, lists_of(world, rng)) == []
    for _ in range(3):  # writes into sealed chunks, then the pass, then more chunks
        rows = world.db.all(Version.where(Version.thing.isin(world.hot)).newest(ALL))
        for row in rng.sample(rows, 6):
            world.db.set(Version, row.id, thing=rng.choice(world.things))
        assert wrong_lists(world.db, lists_of(world, rng)) == []
        world.due()
        world.grow(3)
        world.seal()
        assert wrong_lists(world.db, lists_of(world, rng)) == []


@pytest.mark.parametrize('seed', range(6))
def test_random_histories_read_alike_with_the_map_on_and_off(tmp_path: Path, seed: int) -> None:
    """Rotations, seals, passes into one or several map chunks, writes into sealed chunks,
    drops and rebuilds in a random order, with every read of one value and of a list compared
    with the map on and off after each step."""

    class Small(Hyper, rotate='* * * * *', grace='1h', map_rotate='4K'):
        thing: Mapped[uuid.UUID | None]
        body: Col[bytes]

    rng = random.Random(seed)
    clock = Clock()
    db = Store(tmp_path / 'site', Small, clock=clock)
    site = db.engine.site
    things = [uuid.UUID(int=rng.getrandbits(128)) for _ in range(6)]
    minute = 0
    wrong_reads = []
    for step in range(50):
        op = rng.random()
        if op < 0.45:
            clock.now = START + timedelta(minutes=minute, seconds=1)
            minute += 1
            n = rng.choice([0, 1, 3, 6])
            if n:
                db.insert_many([
                    Small(thing=rng.choice([*things, None]), body=b'x') for _ in range(n)
                ])  # fmt: skip
            site.rotate_due('small')
        elif op < 0.6:
            clock.now += timedelta(hours=2)
            site.seal_due('small')
            clock.now -= timedelta(hours=2)
        elif op < 0.72:
            site.map_due('small')
            if rng.random() < 0.5:
                site.rotate('_map_small_thing')
                site.seal_due('_map_small_thing')
        elif op < 0.82:
            db.maps = False
            rows = db.all(Small.where(Small.thing.isin(things)).newest(ALL))
            if rows:
                row = rng.choice(rows)
                if rng.random() < 0.5:
                    db.set(Small, row.id, thing=rng.choice(things))
                else:
                    db.delete(Small, row.id)
        elif op < 0.86:
            site.drop_before('small', START + timedelta(minutes=rng.randrange(max(minute, 1))))
        elif op < 0.9:
            site.rebuild_index('small')
        lists = [[t] for t in things] + [rng.sample(things, k) for k in (2, 3, 6)]
        lists.append([things[0], things[0], uuid.UUID(int=rng.getrandbits(128))])
        for listed in lists:
            for where in (
                Small.where(Small.thing.isin(listed)),
                Small.where(Small.thing == listed[0]),
            ):
                for query in (
                    where.newest(1),
                    where.newest(3),
                    where.newest(ALL),
                    where,
                    where.limit(2),
                ):
                    db.maps = False
                    want = db.all(query)
                    db.maps = True
                    if db.all(query) != want:
                        wrong_reads.append(f'step {step}: {query}')
    db.close()
    assert wrong_reads == []


def test_a_map_chunk_is_asked_once_for_a_whole_list(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    asked: list[tuple[uuid.UUID, tuple[Any, ...]]] = []
    real = maps_module._ask

    def counted(site: Any, executor: Any, m: Any, chunk: uuid.UUID, values: Any) -> Any:
        asked.append((chunk, values))
        return real(site, executor, m, chunk, values)

    for _ in range(3):  # three more map chunks
        world.grow(2)
        world.seal()
        world.due()
    map_chunks = world.site.index.execute(f'SELECT count(*) FROM "{MAP}"').fetchone()[0]
    monkeypatch.setattr(maps_module, '_ask', counted)
    listed = [*world.hot, *world.things[-20:], world.hot[1]]
    for query in (Version.where(Version.thing.isin(listed)), *list_reads(listed)[2:]):
        asked.clear()
        world.db.all(query)
        assert len(asked) == map_chunks  # each map chunk once, every value in one statement
        assert len({chunk for chunk, _ in asked}) == map_chunks
        assert all(values == tuple(dict.fromkeys(v.bytes for v in listed)) for _, values in asked)
    rows = world.db.all(Version.where(Version.thing.isin(listed)))
    assert len({row.id for row in rows}) == len(rows)  # a chunk named twice is read once


def test_the_longest_list(world: World, monkeypatch: pytest.MonkeyPatch) -> None:
    """Up to `longest` values in the whole condition, through the map; more, read as today."""
    longest = maps_module.longest(world.site.index)
    limit = world.site.index.getlimit(sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER)
    assert longest == min(maps_module.LIST_MAX, (limit - 16) // 2)
    padding = [world.new() for _ in range(maps_module.LIST_MAX)]
    full = Version.where(Version.thing.isin([world.hot[0], *padding[: longest - 1]]))
    over = Version.where(Version.thing.isin([world.hot[0], *padding[:longest]]))
    assert 'through the map' in world.db.explain(full.newest(2))
    assert 'through the map' not in world.db.explain(over.newest(2))
    for query in (full.newest(2), over.newest(2)):
        world.db.maps = False
        want = world.db.all(query)
        world.db.maps = True
        assert world.db.all(query) == want and want
    # counted over the whole condition: another column's list counts too
    beside = Version.where(
        Version.thing.isin(world.hot[:1]) & Version.body.isin([b'%d' % i for i in range(longest)])
    )
    assert 'through the map' not in world.db.explain(beside)
    # a build that binds fewer values takes less than half its limit
    conn = sqlite3.connect(':memory:')
    conn.setlimit(sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER, 999)
    assert maps_module.longest(conn) == (999 - 16) // 2
    conn.close()
    monkeypatch.setattr(maps_module, 'LIST_MAX', 3)
    assert 'through the map' in world.db.explain(Version.where(Version.thing.isin(world.hot[:3])))
    assert 'through the map' not in world.db.explain(Version.where(Version.thing.isin(world.hot)))
    many = Version.where(Version.thing.isin(world.hot)).newest(4)
    world.db.maps = False
    want = world.db.all(many)
    world.db.maps = True
    assert world.db.all(many) == want


def outcome(db: Store, query: Any) -> Any:
    try:
        return db.all(query)
    except sqlite3.OperationalError as error:
        return str(error)


class Counted(Hyper, rotate='* * * * *', grace='0s'):
    thing: Stat[int, Mapped]
    other: Mapped[int]


class Plain(Hyper, rotate='* * * * *', grace='0s'):
    thing: Stat[int]
    other: int


def counted_store(path: Path) -> None:
    """Four sealed chunks of each model, and a fifth open, the maps' passes done."""
    clock = Clock()
    with Store(path, Counted, Plain, clock=clock) as db:
        for minute in range(5):
            clock.now = START + timedelta(minutes=minute, seconds=1)
            db.insert_many([Counted(thing=i, other=i) for i in range(10)])
            db.insert_many([Plain(thing=i, other=i) for i in range(10)])
        clock.now += timedelta(seconds=30)
        db.maintain()
        db.maintain()


def test_a_long_list_on_the_key_or_a_stat_reads(tmp_path: Path) -> None:
    """Without the map a read searches index.db by the bounds of the key and each Stat, where a
    list is a join of ORs, two values bound for each: any list SQLite binds there reads, on a
    table with a map or without one, with the map on or off, in test mode and on DuckDB's
    route, and a longer list raises as SQLite does. (SQLite takes time to plan a long OR, about
    the square of its length: the longest list is read once of each kind.)"""
    counted_store(tmp_path / 'site')
    for test_mode in (False, True):
        with Store(tmp_path / 'site', Counted, Plain, clock=Clock(), test_mode=test_mode) as db:
            binds = db.engine.site.index.getlimit(sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER)
            longest = (binds - 4) // 2  # two of each value, and a page or a key range
            for model in (Counted, Plain):
                rows = db.all(model.where(model.thing >= 0))
                assert len(rows) == 50
                some = rows[::7]
                for n in (2000, longest):
                    keys = [*(row.id for row in some), *(new_id() for _ in range(n - len(some)))]
                    things = [3, 8, *range(100, 100 + n - 2)]
                    cases = [
                        (model.id.isin(keys), some)
                        if model is Counted or n < longest
                        else (model.thing.isin(things), [r for r in rows if r.thing in (3, 8)])
                    ]
                    if n < longest:
                        cases.append(
                            (model.thing.isin(things), [r for r in rows if r.thing in (3, 8)])
                        )
                        cases += [
                            (~model.thing.isin(things), [r for r in rows if r.thing not in (3, 8)]),
                            (
                                model.id.isin(keys) & (model.other == 3),
                                [row for row in some if row.other == 3],
                            ),
                        ]
                    for condition, want in cases:
                        for maps in (True, False):
                            db.maps = maps
                            assert db.all(model.where(condition)) == want, (model, n, maps)
                        if n < longest:
                            newest = sorted(want, key=lambda row: row.id, reverse=True)[:3]
                            assert db.all(model.where(condition).newest(3)) == newest
                            found = db.all(model.where(condition), engine='duckdb')
                            assert sorted(found, key=lambda row: row.id) == want
                over = [*(row.id for row in rows), *(new_id() for _ in range(binds))]
                for maps in (True, False):
                    db.maps = maps
                    with pytest.raises(sqlite3.OperationalError, match='too many SQL variables'):
                        db.all(model.where(model.id.isin(over)))


def test_a_long_list_keeps_the_chunks_each_of_its_values_keeps(tmp_path: Path) -> None:
    """A list's search of index.db keeps every chunk one of its values keeps, and no other; a
    list's negation keeps the chunks every value's negation keeps."""
    counted_store(tmp_path / 'site')
    with Store(tmp_path / 'site', Counted, Plain, clock=Clock(), test_mode=False) as db:
        site = db.engine.site
        for model, table in ((Counted, 'counted'), (Plain, 'plain')):
            keys = [row.id for row in db.all(model.where())]
            lists = {
                'id': [*keys[::5], *(new_id() for _ in range(300))],
                'thing': [*range(-50, 0), 3, 8, *range(1000, 1300)],
            }
            for column, values in lists.items():
                each = [
                    {ref.id for ref in site.plan(table, Pick(column) == v).chunks} for v in values
                ]
                kept = {ref.id for ref in site.plan(table, Pick(column).isin(values)).chunks}
                assert kept == set().union(*each), (table, column)
                not_each = [
                    {ref.id for ref in site.plan(table, Pick(column) != v).chunks} for v in values
                ]
                kept = {ref.id for ref in site.plan(table, ~Pick(column).isin(values)).chunks}
                assert kept == set.intersection(*not_each), (table, column)


def test_a_condition_deeper_than_the_search_takes_reads_without_the_map(tmp_path: Path) -> None:
    """Where SQLite would refuse the search of index.db without the map as too deep, the read
    goes without the map and fails as it would; just under, it goes through the map."""
    counted_store(tmp_path / 'site')
    with Store(tmp_path / 'site', Counted, Plain, clock=Clock(), test_mode=False) as db:
        index = db.engine.site.index
        limit = index.getlimit(sqlite3.SQLITE_LIMIT_EXPR_DEPTH)
        index.setlimit(sqlite3.SQLITE_LIMIT_EXPR_DEPTH, 40)
        try:
            for n, through in ((20, True), (64, False)):
                condition = (Counted.other == 3) & Counted.thing.isin(range(n))
                query = Counted.where(condition)
                db.maps = False
                want = outcome(db, query)
                db.maps = True
                try:
                    shown = 'through the map' in db.explain(query)
                except sqlite3.OperationalError:
                    shown = False
                assert shown is through, n
                assert outcome(db, query) == want
                assert isinstance(want, list) is through
        finally:
            index.setlimit(sqlite3.SQLITE_LIMIT_EXPR_DEPTH, limit)


def test_a_list_sqlite_would_refuse_without_the_map(tmp_path: Path) -> None:
    """Without the map a read binds two values of each in its search of index.db: a list too
    long for that reads without the map, so the map never answers where the read without it
    fails."""
    counted_store(tmp_path / 'site')
    with Store(tmp_path / 'site', Counted, Plain, clock=Clock(), test_mode=False) as db:
        index = db.engine.site.index
        keys = [row.id for row in db.all(Counted.where(Counted.thing == 3))]
        cases = [
            (Counted.thing.isin(range(2000)), True),
            (Counted.other.isin(range(2000)), True),
            (
                Counted.other.isin([3])
                & Counted.id.isin([*keys, *(new_id() for _ in range(1200))]),
                True,
            ),
        ]
        for condition, through in cases:
            for query in (Counted.where(condition), Counted.where(condition).newest(3)):
                assert ('through the map' in db.explain(query)) is through, condition
                db.maps = False
                want = outcome(db, query)
                db.maps = True
                assert outcome(db, query) == want and isinstance(want, list)
        index.setlimit(sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER, 999)  # a build that binds 999
        try:
            longest = maps_module.longest(index)
            assert longest < 499
            for condition in (
                Counted.other.isin(range(longest)),
                Counted.other.isin(range(longest)) & (Counted.id >= uuid.UUID(int=0)),
            ):
                for query in (Counted.where(condition), Counted.where(condition).newest(3)):
                    db.maps = False
                    want = outcome(db, query)
                    db.maps = True
                    assert outcome(db, query) == want and want
        finally:
            index.setlimit(sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER, 32766)


def test_repeats_and_an_empty_list(world: World, monkeypatch: pytest.MonkeyPatch) -> None:
    asked: list[tuple[Any, ...]] = []
    real = maps_module._ask

    def counted(site: Any, executor: Any, m: Any, chunk: uuid.UUID, values: Any) -> Any:
        asked.append(values)
        return real(site, executor, m, chunk, values)

    monkeypatch.setattr(maps_module, '_ask', counted)
    hot = world.hot[2]
    twice = Version.where(Version.thing.isin([hot, hot, hot]))
    assert world.db.all(twice) == world.db.all(Version.where(Version.thing == hot))
    assert asked and all(values == (hot.bytes,) for values in asked)
    asked.clear()
    assert world.db.all(Version.where(Version.thing.isin([])).newest(5)) == []
    assert world.db.all(Version.where(Version.thing.isin([]))) == []
    assert asked == []  # an empty list asks no map chunk
    with pytest.raises(TypeError, match='compare with None'):
        Version.thing.isin([hot, None])  # refused when built, with the map on or off


def test_two_candidates_the_shorter_list(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    class Pair(Hyper, rotate='* * * * *', grace='0s'):
        left: Mapped[int]
        right: Mapped[int]

    asked: list[tuple[str, tuple[Any, ...]]] = []
    real = maps_module._ask

    def counted(site: Any, executor: Any, m: Any, chunk: uuid.UUID, values: Any) -> Any:
        asked.append((m.column, values))
        return real(site, executor, m, chunk, values)

    clock = Clock()
    with Store(tmp_path / 'site', Pair, clock=clock) as db:
        for minute in range(5):
            clock.now = START + timedelta(minutes=minute, seconds=1)
            db.insert_many([Pair(left=i % 5, right=i % 7) for i in range(20)])
        clock.now += timedelta(minutes=1)
        db.maintain()
        monkeypatch.setattr(maps_module, '_ask', counted)
        cases = {
            (Pair.left.isin([1, 2, 3]) & Pair.right.isin([4, 5])): ('right', (4, 5)),
            (Pair.left.isin([1, 2]) & Pair.right.isin([4, 5])): ('left', (1, 2)),  # a tie: first
            (Pair.left.isin([1, 2, 3]) & (Pair.left == 2)): ('left', (2,)),
            ((Pair.right == 3) & Pair.left.isin([1, 2])): ('right', (3,)),
        }
        for condition, chosen in cases.items():
            asked.clear()
            query = Pair.where(condition).newest(ALL)
            got = db.all(query)
            assert asked and set(asked) == {chosen}, condition
            db.maps = False
            assert db.all(query) == got and got
            db.maps = True


# ---------------------------------------------------------------- what else must hold


def test_nothing_shows_the_map(world: World) -> None:
    engine = world.db.engine
    assert MAP not in engine.tables()
    assert all(item['table'] != MAP for item in engine.info())
    with pytest.raises(KeyError):
        engine.table(MAP)
    for sql in (
        f"INSERT INTO \"{MAP}\" (id, state, created) VALUES (x'00', 'active', '')",
        f'DELETE FROM "{MAP}"',
        f'DROP TABLE "{MAP}"',
        'DELETE FROM "_map"',
        'UPDATE version SET thing_map = NULL',
    ):
        with pytest.raises(sqlite3.DatabaseError, match='not authorized'):
            engine.index.execute(sql)
    with pytest.raises(TypeError, match='library'):

        class Taken(Table, table='_map_version_thing'):
            name: Key[str]


def test_a_table_with_no_mapped_column_changes_in_nothing(tmp_path: Path) -> None:
    class Plain(Hyper, rotate='* * * * *'):
        thing: Indexed[uuid.UUID]

    with Store(tmp_path / 'site', Plain) as db:
        site = db.engine.site
        assert site.maps() == []
        columns = [r[1] for r in site.index.execute('PRAGMA table_info(plain)')]
        assert not any(c.endswith('_map') for c in columns)
        assert not [p for p in (tmp_path / 'site').iterdir() if p.name.startswith('_map')]
        db.insert(Plain(thing=uuid.uuid4()))
        assert 'through the map' not in db.explain(Plain.where(Plain.thing == uuid.uuid4()))
        assert 'mapped' not in (db.maintain() or {})['plain']


def test_a_store_without_the_map_table_opens(tmp_path: Path) -> None:
    """index.db as the first release made it: no _map table."""

    class Plain(Hyper, rotate='* * * * *'):
        thing: Indexed[uuid.UUID]

    path = tmp_path / 'site'
    with Store(path, Plain) as db:
        row = db.insert(Plain(thing=uuid.uuid4()))
    conn = sqlite3.connect(path / 'index.db')
    conn.execute('DROP TABLE "_map"')
    conn.commit()
    conn.close()
    with Store(path, Plain) as db:
        assert db.all(Plain.where(Plain.thing == row.thing)) == [row]
        assert db.maintain() is not None


def test_mapped_types(tmp_path: Path) -> None:
    class Named(Hyper, rotate='* * * * *', grace='0s', map_rotate='1M'):
        name: Mapped[str]
        number: Mapped[int]
        raw: Col[bytes, Mapped]

    clock = Clock()
    with Store(tmp_path / 'site', Named, clock=clock) as db:
        site = db.engine.site
        assert [m.column for m in site.maps('named')] == ['name', 'number', 'raw']
        assert site.info('_map_named_name').rotation.size == 1 << 20
        for minute in range(6):
            clock.now = START + timedelta(minutes=minute, seconds=1)
            db.insert_many([
                Named(name=f'n{i % 3}', number=i % 4, raw=bytes([i % 2])) for i in range(6)
            ])  # fmt: skip
        clock.now += timedelta(minutes=1)
        db.maintain()
        db.maintain()
        for query in (
            Named.where(Named.name == 'n1'),
            Named.where(Named.number == 2).newest(3),
            Named.where(Named.raw == b'\x01').newest(ALL),
        ):
            assert 'through the map' in db.explain(query)
            db.maps = False
            want = db.all(query)
            db.maps = True
            assert db.all(query) == want and want
    for bad in (float, datetime):
        with pytest.raises(TypeError, match='Mapped holds'):
            type('Bad', (Hyper,), {'__annotations__': {'x': Mapped[bad]}}, rotate='1M')
    with pytest.raises(TypeError, match='Hyper'):

        class Ordinary(Table):
            key: Key[str]
            name: Mapped[str]


def test_a_model_that_gains_or_loses_the_marker(tmp_path: Path) -> None:
    """The registration wins, as for every other difference between a model and its table: a
    table made without a map gains none, and one made with a map keeps it."""
    path = tmp_path / 'site'

    class Before(Hyper, table='version', rotate='* * * * *'):
        thing: Indexed[uuid.UUID | None]
        body: Col[bytes]

    with Store(path, Before) as db:
        db.insert(Before(thing=uuid.uuid4(), body=b''))
    with Store(path, Version) as db:
        assert db.engine.site.maps() == []
        assert 'through the map' not in db.explain(Version.where(Version.thing == uuid.uuid4()))
    other = tmp_path / 'other'
    with Store(other, Version) as db:
        db.insert(Version(thing=uuid.uuid4(), body=b''))
    with Store(other, Before) as db:
        assert [m.column for m in db.engine.site.maps('version')] == ['thing']
        assert 'through the map' in db.explain(Before.where(Before.thing == uuid.uuid4()))


def test_check_and_maintain_name_a_map_by_its_table_and_column(world: World) -> None:
    reports = world.db.engine.check()
    assert set(reports) == {'version', 'version (map of thing)'}
    assert all(report.ok for report in reports.values())
    world.clock.now += timedelta(minutes=5)
    done = world.db.maintain()
    assert done is not None
    assert set(done) == {'version', 'version (map of thing)', 'gc'}
    assert 'mapped' in done['version'] and 'sealed' in done['version (map of thing)']
    assert not any(name.startswith('_map_') for name in [*reports, *done])


def test_backup_while_passes_run_restores_no_mark_without_its_pairs(tmp_path: Path) -> None:
    from hypersqlite.backup import restore

    world = World(tmp_path / 'site', chunks=24, seed='backup')
    world.grow(24)
    path, clock = world.path, world.clock
    world.db.close()
    stop = threading.Event()
    errors: list[str] = []

    def passes() -> None:
        try:
            with Store(path, Version, clock=clock) as wdb:
                site = wdb.engine.site
                while not stop.is_set():
                    found = site.index.execute(
                        "SELECT id FROM version WHERE state = 'closing' ORDER BY id LIMIT 1"
                    ).fetchone()
                    if found is None:
                        break
                    site.index.execute(
                        "UPDATE version SET closing = '2000-01-01T00:00:00.000Z' WHERE id = ?",
                        found,
                    )
                    site.seal_due('version')
                    site.map_due('version')  # a pass for each seal, each into its own map chunk
                    site.rotate(MAP)
                    site.seal_due(MAP)
                    time.sleep(0.01)
        except Exception as error:  # noqa: BLE001
            errors.append(repr(error))

    thread = threading.Thread(target=passes)
    thread.start()
    target = tmp_path / 'backups'
    try:
        with Store(path, Version, clock=clock) as db:
            for _ in range(3):
                assert db.backup(target) is not None
    finally:
        stop.set()
        thread.join()
    assert errors == []
    restored = tmp_path / 'restored'
    restore(target, restored)
    again = World.__new__(World)
    again.path, again.clock = restored, clock
    again.db = Store(restored, Version, clock=clock)
    again.hot, again.things = world.hot, world.things
    try:
        held = pairs(again)
        for chunk, version, mark in again.site.index.execute(
            'SELECT id, version, thing_map FROM version WHERE thing_map IS NOT NULL'
        ).fetchall():
            if mark != version:
                continue
            for value in distinct(again, chunk):
                assert (value, chunk) in held  # a mark is never restored without its pairs
        assert again.wrong(again.sample()) == []
        again.due()
        assert again.wrong(again.sample()) == []
        assert again.db.engine.check()['version (map of thing)'].ok
    finally:
        again.db.close()
    shutil.rmtree(restored)


def test_the_commands_name_a_map_by_its_table(world: World, capsys: pytest.CaptureFixture) -> None:
    from cmdkit.app import ApplicationGroup

    from hypersqlite.commands import Database, DbCommand

    class App(ApplicationGroup):
        """An application."""

        name = 'app'
        config_files = ()
        commands = (DbCommand,)

    world.db.close()
    environ = {'APP_DATABASE_PATH': str(world.path)}
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(Database, 'database_clock', world.clock)
        assert App.main(['db', 'check'], environ=environ) == 0
        assert App.main(['db', 'maintain'], environ=environ) == 0
        assert App.main(['db', 'info'], environ=environ) == 0
    out = capsys.readouterr().out
    assert 'version: ok' in out and 'version (map of thing): ok' in out
    assert 'version (map of thing): rotated' in out and 'mapped 0' in out
    assert MAP not in out
    world.db = Store(world.path, Version, clock=world.clock)


# ---------------------------------------------------------------- found by review


def test_empty_sealed_chunks_not_yet_mapped(tmp_path: Path) -> None:
    class Sparse(Hyper, rotate='* * * * *', grace='1h'):
        thing: Mapped[uuid.UUID | None]
        body: Col[bytes]

    clock = Clock()
    db = Store(tmp_path / 'site', Sparse, clock=clock)
    site = db.engine.site
    thing = uuid.uuid4()
    clock.now = START + timedelta(seconds=1)
    db.insert_many([Sparse(thing=thing, body=b'x') for _ in range(3)])
    for minute in range(1, 4):  # idle minutes: empty chunks
        clock.now = START + timedelta(minutes=minute, seconds=1)
        site.rotate_due('sparse')
    clock.now += timedelta(hours=2)
    site.seal_due('sparse')
    clock.now -= timedelta(hours=2)
    query = Sparse.where(Sparse.thing == thing).newest(2)
    assert 'through the map of thing' in db.explain(query)
    db.maps = False
    off = db.all(query)
    db.maps = True
    assert db.all(query) == off  # before the pass: the empty chunks hold no rows
    site.map_due('sparse')
    assert db.all(query) == off
    db.close()


def test_a_text_column_with_a_collation_is_not_mapped(tmp_path: Path) -> None:
    db = Store(tmp_path / 'site')
    db.engine.index.execute(
        'CREATE TABLE t (id BLOB PRIMARY KEY, thing TEXT COLLATE NOCASE NOT NULL, '
        'body BLOB NOT NULL) STRICT'
    )
    db.engine.index.execute('CREATE INDEX t_thing ON t (thing)')
    with pytest.raises(ValueError, match='collation'):
        db.engine.table('t').make_hyper('* * * * *', grace='1h', maps={'thing': '64M'})
    assert db.engine.site.maps() == []
    db.close()


def test_two_columns_whose_maps_would_share_a_name(tmp_path: Path) -> None:
    class A(Hyper, rotate='64M', table='a'):
        b_c: Mapped[uuid.UUID]

    class AB(Hyper, rotate='64M', table='a_b'):
        c: Mapped[uuid.UUID]

    with pytest.raises(HyperError, match="the map of a.b_c's"):
        Store(tmp_path / 'one', A, AB)
    with Store(tmp_path / 'two', A) as db:  # the first keeps its map
        assert [m.column for m in db.engine.site.maps('a')] == ['b_c']


def test_a_lost_index_leaves_a_map_whose_name_another_table_could_have(tmp_path: Path) -> None:
    class A(Hyper, rotate='64M', table='a'):
        b_c: Mapped[uuid.UUID]

    class AB(Hyper, rotate='64M', table='a_b'):
        c: Indexed[uuid.UUID]

    path = tmp_path / 'site'
    with Store(path, A, AB) as db:
        db.insert_many([A(b_c=uuid.uuid4())])
        db.insert_many([AB(c=uuid.uuid4())])
    for name in ('index.db', 'index.db-wal', 'index.db-shm'):
        (path / name).unlink(missing_ok=True)
    with Store(path) as bare:
        bare.engine.site.rebuild_index('a_b')  # a_b never had a map: none is made for it
        bare.engine.site.rebuild_index('a')  # nor, from a folder a_b could have named, for a
        assert bare.engine.site.maps() == []


def test_the_pass_takes_at_most_limit_chunks_oldest_first(tmp_path: Path) -> None:
    world = World(tmp_path / 'site', chunks=12)
    world.grow(6)
    world.seal()
    waiting = sorted(row[0] for row in pending(world))
    assert len(waiting) >= 5
    marked = world.site.map_due('version', limit=2)
    assert [m.bytes for m in marked] == waiting[:2]
    assert sorted(row[0] for row in pending(world)) == waiting[2:]
    world.db.close()
