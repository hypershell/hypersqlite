# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""E28: does a chunk map's gate keep every answer the same as the read without it?

The prototype in `chunk_map.py`, with its pairs in a hyper table and in index.db, against
today's read (`db.all(Version.where(Version.thing == x).newest(n))`, the column indexed, no map)
through each case the gate must survive: a stop between the pairs and the mark; a write into a
sealed chunk, read before the next pass; `drop_before`; a chunk sealed, written and marked while
reads run in another thread; tracking rows lost and `rebuild_index`; index.db lost. Each case
compares the latest version, the latest five and every version of a sample of things.

Usage: `uv run python experiments/e28_map_gate.py`. `E28_CHUNKS` sealed chunks (default 200),
`E28_ROWS` versions a chunk (8), `E28_SAMPLE` things compared a case (40), `E28_SOAK` seconds of
the threaded case (10).
"""

import os
import random
import shutil
import sys
import threading
import time
import uuid
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parent))

from _common import md_table, scratch, write_result  # noqa: E402
from chunk_map import ChunkMap, HyperPairs, IndexPairs  # noqa: E402

from hypersqlite import Col, Hyper, Indexed, Store  # noqa: E402

CHUNKS = int(os.environ.get('E28_CHUNKS', '200'))
ROWS = int(os.environ.get('E28_ROWS', '8'))
SAMPLE = int(os.environ.get('E28_SAMPLE', '40'))
SOAK = float(os.environ.get('E28_SOAK', '10'))
START = datetime(2026, 1, 5, 0, 0, tzinfo=UTC)
WORK = scratch('e28')
ALL = 1 << 40


class Version(Hyper, rotate='* * * * *', grace='1h'):
    thing: Indexed[uuid.UUID | None]
    body: Col[bytes]


class Clock:
    def __init__(self) -> None:
        self.now = START

    def __call__(self) -> datetime:
        return self.now


class Fixture:
    def __init__(self, name: str) -> None:
        folder = WORK / name
        if folder.exists():
            shutil.rmtree(folder)
        self.path = folder / 'site'
        self.clock = Clock()
        self.db = Store(self.path, Version, clock=self.clock)
        self.rng = random.Random(name)
        self.hot = [self.new() for _ in range(4)]
        self.things: list[uuid.UUID] = list(self.hot)
        self.minute = 0
        self.grow(CHUNKS)
        self.seal()
        self.maps = self.open_maps(self.db)
        self.due()

    def new(self) -> uuid.UUID:
        return uuid.UUID(int=self.rng.getrandbits(128))

    def grow(self, chunks: int) -> None:
        """`chunks` more chunks of the mixed shape, one in sixteen versions with no thing."""
        rng = self.rng
        for _ in range(chunks):
            self.clock.now = START + timedelta(minutes=self.minute, seconds=1)
            self.minute += 1
            rows = []
            for j in range(ROWS):
                if j < ROWS // 4:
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
        site = self.db.engine.site
        self.clock.now += timedelta(hours=2)  # past grace
        site.seal_due('version')
        self.clock.now -= timedelta(hours=2)

    def open_maps(self, db: Store) -> dict[str, ChunkMap]:
        return {
            'hyper': ChunkMap(db, Version, 'thing', HyperPairs(db, 'pair_h')),
            'index.db': ChunkMap(db, Version, 'thing', IndexPairs(db, 'pair_i')),
        }

    def due(self, **kw: Any) -> dict[str, Any]:
        out = {}
        for name, cmap in self.maps.items():
            out[name] = cmap.due(**kw)
            if name == 'hyper':
                cmap.pairs.rotate()  # type: ignore[attr-defined]
        return out

    def sample(self, extra: list[uuid.UUID] = ()) -> list[uuid.UUID]:  # type: ignore[assignment]
        rng = random.Random(len(self.things))
        picks = rng.sample(self.things, min(SAMPLE, len(self.things)))
        return list(dict.fromkeys([*self.hot, *extra, *picks]))

    def compare(
        self, things: list[uuid.UUID], db: Store | None = None, maps: dict | None = None
    ) -> dict[str, int]:
        """Reads compared and answers that differ, for each design."""
        db = db or self.db
        maps = maps or self.maps
        out = {'reads': 0} | {name: 0 for name in maps}
        for thing in things:
            for n in (1, 5, None):
                expected = db.all(Version.where(Version.thing == thing).newest(n or ALL))
                out['reads'] += 1
                for name, cmap in maps.items():
                    if cmap.newest(thing, n) != expected:
                        out[name] += 1
        return out


def duplicates(db: Store) -> int:
    """Pairs in the hyper map beyond one for each (value, chunk)."""
    site = db.engine.site
    seen: dict[tuple[bytes, bytes], int] = {}
    for (chunk_id,) in site.index.execute('SELECT id FROM pair_h').fetchall():
        path = db.engine.path / 'pair_h' / f'{uuid.UUID(bytes=chunk_id)}.db'
        if not path.exists():
            continue
        import sqlite3

        conn = sqlite3.connect(f'file:{path}?mode=ro', uri=True)
        for value, chunk in conn.execute('SELECT value, chunk FROM pair_h'):
            seen[(value, chunk)] = seen.get((value, chunk), 0) + 1
        conn.close()
    return sum(c - 1 for c in seen.values())


def main() -> None:
    cases: list[list[Any]] = []

    def record(case: str, found: dict[str, int], note: str = '') -> None:
        print(case, found, note, flush=True)
        cases.append([case, found['reads'], found['hyper'], found['index.db'], note])

    f = Fixture('gate')
    db, site = f.db, f.db.engine.site
    record('every chunk marked', f.compare(f.sample()))

    # A stop between the pairs and the mark, then the pass run again.
    f.grow(6)
    f.seal()
    pending = len(f.maps['hyper'].pending())
    f.due(stop_before_mark=True)
    record(
        'a stop between the pairs and the mark',
        f.compare(f.sample()),
        f'{pending} chunks sealed, their pairs written, none marked',
    )
    f.grow(4)
    f.seal()
    # A stop part way through one chunk's pairs: half of its values written, no mark.
    cmap = f.maps['hyper']
    chunk_id, version, top = cmap.pending()[0]
    conn_values = [
        r[0]
        for r in __import__('sqlite3')
        .connect(f'file:{f.path}/version/{uuid.UUID(bytes=chunk_id)}.db?mode=ro', uri=True)
        .execute('SELECT DISTINCT thing FROM version WHERE thing IS NOT NULL')
    ]
    cmap.pairs.write(uuid.UUID(bytes=chunk_id), top, conn_values[: len(conn_values) // 2])
    record(
        "a stop part way through one chunk's pairs",
        f.compare(f.sample()),
        "half of one chunk's values written to the hyper map, no mark",
    )
    runs = f.due()
    record(
        'the pass run again',
        f.compare(f.sample()),
        f'{runs["hyper"].marked} chunks marked; '
        f'{duplicates(db)} pairs in the hyper map written twice',
    )

    # Writes into sealed chunks, read before the next pass.
    rng = random.Random(7)
    moved: list[uuid.UUID] = []
    newcomer = f.new()
    for _ in range(5):
        victim = rng.choice(f.things[4:])
        rows = db.all(Version.where(Version.thing == victim).newest(ALL))
        if not rows:
            continue
        target = rows[-1]
        db.set(Version, target.id, thing=newcomer)
        moved += [victim, newcomer]
    hot_row = db.all(Version.where(Version.thing == f.hot[1]).newest(ALL))[-1]
    db.set(Version, hot_row.id, thing=None)
    gone = db.all(Version.where(Version.thing == f.hot[2]).newest(ALL))[-3]
    db.delete(Version, gone.id)
    stale = len(f.maps['hyper'].pending())
    record(
        'writes into sealed chunks, before the next pass',
        f.compare(f.sample(moved)),
        f'a thing moved to a new value in 5 sealed chunks, one set to NULL, one deleted: '
        f'{stale} marks stale',
    )
    f.due()
    record('the same, after the next pass', f.compare(f.sample(moved)))

    # drop_before, within grace: the dropped chunks' files are still there.
    cut = START + timedelta(minutes=CHUNKS // 4)
    report = site.drop_before('version', cut)
    dropped = len(report.dropped) if hasattr(report, 'dropped') else '?'
    found = f.compare(f.sample())
    for cmap in f.maps.values():
        cmap.confirm = False
    unconfirmed = f.compare(f.sample())
    for cmap in f.maps.values():
        cmap.confirm = True
    record(
        'drop_before, files kept for grace',
        found,
        f'{dropped} chunks dropped. Without confirming each named chunk against the tracking '
        f'table: {unconfirmed["hyper"]} and {unconfirmed["index.db"]} of {unconfirmed["reads"]} '
        'answers wrong',
    )
    f.clock.now += timedelta(hours=2)
    site.gc('version')
    f.clock.now -= timedelta(hours=2)
    record('drop_before, after grace and gc', f.compare(f.sample()))

    # Tracking rows lost, and rebuild_index.
    lost = [
        r[0]
        for r in site.index.execute(
            "SELECT id FROM version WHERE state = 'sealed' ORDER BY id LIMIT 10 OFFSET 20"
        )
    ]
    marks = ', '.join('?' * len(lost))
    site.index.execute(f'DELETE FROM version WHERE id IN ({marks})', lost)
    added = site.rebuild_index('version')
    record(
        'tracking rows lost, then rebuild_index',
        f.compare(f.sample()),
        f'{len(added)} chunks registered again, unmarked; every other mark kept',
    )
    f.due()
    record(
        'the same, after the next pass',
        f.compare(f.sample()),
        f'{duplicates(db)} pairs written twice so far',
    )

    # index.db lost.
    db.close()
    (f.path / 'index.db').unlink()
    for extra in ('index.db-wal', 'index.db-shm'):
        if (f.path / extra).exists():
            (f.path / extra).unlink()
    bare = Store(f.path, clock=f.clock)  # no models: rebuild before any table is created
    registered = len(bare.engine.site.rebuild_index('version'))
    bare.engine.site.rebuild_index('pair_h')
    bare.close()
    db = Store(f.path, Version, clock=f.clock)
    site = db.engine.site
    f.db, f.maps = db, f.open_maps(db)
    record(
        'index.db lost, rebuilt, before the next pass',
        f.compare(f.sample()),
        f'{registered} chunks registered again, every one unmarked: read as today; '
        'the pairs in index.db are gone',
    )
    before = duplicates(db)
    runs = f.due()
    record(
        'the same, after the next pass',
        f.compare(f.sample()),
        f'{runs["hyper"].pairs:,} pairs written again into each map; '
        f'{duplicates(db) - before:,} of them duplicates in the hyper map',
    )

    # A lookup of NULL.
    nulls = db.all(Version.where(Version.thing == None).newest(5))  # noqa: E711
    nulls_note = (
        f'`Version.thing == None` is `is_null()`: {len(nulls)} rows, read as today; '
        'the map holds no pair for NULL and cannot serve it'
    )

    # Seals, writes and passes in one thread while another reads.
    soak = soak_case()
    cases.append(soak)
    print(soak, flush=True)
    sections = [
        (
            'Question',
            'Does the gate keep a lookup through a chunk map the same as the read without it, '
            'in rows and order, through each case that could make the map wrong?',
        ),
        (
            'Method',
            f"""The prototype in `chunk_map.py` on one store of the mixed shape: {CHUNKS} sealed
chunks of {ROWS} versions, a quarter from four hot things, one in sixteen with no thing, the rest
new things or later versions of earlier ones; grace one hour on an injected clock. Two maps of
the same pairs: a hyper table (rotated after each pass, so passes land in new map chunks) and
one table in index.db (written in the transaction that sets the mark). Each case compares the
latest version, the latest five and every version of the four hot things, the things the case
touched and a sample of {SAMPLE} others with today's read: `db.all(Version.where(Version.thing
== x).newest(n))`, the column indexed, no map. A wrong answer is any difference in rows or order.

The threaded case uses two stores on one site, as two processes would: one seals closing
chunks, runs a write cycle on a sealed chunk that rewrites a row with the same values (its
version moves on, so its mark goes stale), and runs the pass, over and over; the other reads
the hot things through both maps and compares each answer with the answer taken before the
threads started (no thing changes, so it may not change).

The threaded case found a fault in the engine, outside any map: a new chunk's file appeared
before its table did, so a read in another connection could fail with `no such table` (map
chunks are made while reads run). The engine now makes a new chunk whole under a hidden name and
links it into place (`docs/layout.md`, A chunk); this run is on that engine.""",
        ),
        (
            'Results',
            md_table(
                ['Case', 'Reads', 'Wrong, hyper', 'Wrong, index.db', 'Note'],
                cases,
            )
            + '\n\n'
            + nulls_note
            + '.',
        ),
        ('Conclusion', CONCLUSION),
    ]
    write_result(__file__, 'E28: the gate of a chunk map', sections)


CONCLUSION = """
- **The gate held in every case, for both designs, once one rule was added: a read takes a
  chunk the map names only while the table still tracks it.** `drop_before` leaves a dropped
  chunk's file in place until grace has passed, and a pair that names it reads rows the table
  no longer holds: without the check, 35 of 132 answers were wrong. The check is one search of
  the tracking table's primary key for each chunk named.
- **Pairs before the mark, the mark by compare-and-set, and no pruning without a current mark**
  covered the rest with no further code: a stop before the mark or part way through the pairs
  leaves the chunk unmarked, so read; a write into a sealed chunk moves its version on, so its
  mark goes stale and it is read until the next pass marks it again.
- **Pairs written twice cost bytes, not answers.** A hyper map keeps each copy; index.db's
  primary key drops them.
- **`rebuild_index` keeps every tracking row it finds, and its mark.** Only a chunk it registers
  again loses its mark. Losing index.db loses every mark and, in the index.db design, every
  pair: every chunk is read until the pass has run again, and a hyper map then holds every pair
  twice.
- **NULL has no pair.** `== None` is `is_null()`, which the map cannot serve: it is read as today.
"""


def soak_case() -> list[Any]:
    f = Fixture('soak')
    # Leave closing chunks to seal while reads run: grow without sealing.
    f.grow(40)
    path, clock = f.path, f.clock
    things = f.hot
    expected = {
        (t, n): f.db.all(Version.where(Version.thing == t).newest(n or ALL))
        for t in things
        for n in (1, 5, None)
    }
    f.db.close()
    stop = threading.Event()
    counts = {'reads': 0, 'hyper': 0, 'index.db': 0, 'seals': 0, 'cycles': 0, 'passes': 0}
    errors: list[str] = []

    def writer() -> None:
        try:
            wdb = Store(path, Version, clock=clock)
            maps = f.open_maps(wdb)
            wsite = wdb.engine.site
            rng = random.Random(3)
            closing = [
                r[0]
                for r in wsite.index.execute(
                    "SELECT id FROM version WHERE state = 'closing' ORDER BY id"
                )
            ]
            while not stop.is_set():
                if closing:
                    chunk = closing.pop(0)
                    wsite.index.execute(
                        "UPDATE version SET closing = '2000-01-01T00:00:00.000Z' WHERE id = ?",
                        (chunk,),
                    )
                    wsite.seal_due('version')
                    counts['seals'] += 1
                sealed = wsite.index.execute(
                    "SELECT id FROM version WHERE state = 'sealed' ORDER BY random() LIMIT 1"
                ).fetchone()
                if sealed:
                    rows = wdb.all(Version.where(Version.id >= uuid.UUID(bytes=sealed[0])).limit(1))
                    if rows:
                        wdb.set(Version, rows[0].id, body=rows[0].body)  # same bytes
                        counts['cycles'] += 1
                for name, cmap in maps.items():
                    cmap.due()
                    if name == 'hyper' and rng.random() < 0.2:
                        cmap.pairs.rotate()  # type: ignore[attr-defined]
                counts['passes'] += 1
            wdb.close()
        except Exception as error:  # noqa: BLE001
            errors.append(f'writer: {error!r}')
            stop.set()

    def reader() -> None:
        try:
            rdb = Store(path, Version, clock=clock)
            maps = f.open_maps(rdb)
            while not stop.is_set():
                for (t, n), want in expected.items():
                    counts['reads'] += 1
                    for name, cmap in maps.items():
                        if cmap.newest(t, n) != want:
                            counts[name] += 1
            rdb.close()
        except Exception as error:  # noqa: BLE001
            errors.append(f'reader: {error!r}')
            stop.set()

    threads = [threading.Thread(target=writer), threading.Thread(target=reader)]
    for t in threads:
        t.start()
    time.sleep(SOAK)
    stop.set()
    for t in threads:
        t.join()
    note = (
        f'{SOAK:.0f} s: {counts["seals"]} seals, {counts["cycles"]} write cycles on sealed '
        f'chunks, {counts["passes"]} passes while reads ran'
    )
    if errors:
        note += '; errors: ' + '; '.join(errors)
    return [
        'seals, writes and passes while another thread reads',
        counts['reads'] * 1,
        counts['hyper'],
        counts['index.db'],
        note,
    ]


if __name__ == '__main__':
    main()
