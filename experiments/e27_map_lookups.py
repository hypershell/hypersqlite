# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""E27: a lookup by a stable id with a chunk map, against today's read of an indexed column.

An append-only store of versions under a stable id (`thing`). Three shapes of data, grown to
10^3, 10^4 and 10^5 sealed chunks of 8 versions each (one a minute, on an injected clock) and an
active chunk. At each size, maps of the same pairs: in a hyper table of 1, 4, 16, 64 and 256
chunks, and in one table in index.db (the prototype in `chunk_map.py`). The latest version, the
latest five and every version, of a thing written a moment ago and of one last written in the
oldest chunk; cold (every read connection closed first) and warm (the same read run just
before). Every answer is compared with today's.

Usage: `uv run python experiments/e27_map_lookups.py`. `E27_CHECKPOINTS` (default
1000,10000,100000), `E27_ROWS` versions a chunk (8), `E27_MAPS` map chunk counts
(1,4,16,64,256), `E27_REPS` timed runs (5; one when a run takes over `E27_SLOW` seconds, 0.3),
`E27_SHAPES` (churn,archive,mixed). `E27_REPORT=1` rewrites the result from saved numbers.
"""

import json
import os
import random
import statistics
import sys
import time
import uuid
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parent))

from _common import fmt_s, md_table, scratch, write_result  # noqa: E402
from chunk_map import ChunkMap, HyperPairs, IndexPairs  # noqa: E402

from hypersqlite import Col, Hyper, Indexed, Store  # noqa: E402

CHECKPOINTS = [int(n) for n in os.environ.get('E27_CHECKPOINTS', '1000,10000,100000').split(',')]
ROWS = int(os.environ.get('E27_ROWS', '8'))
MAPS = [int(n) for n in os.environ.get('E27_MAPS', '1,4,16,64,256').split(',')]
REPS = int(os.environ.get('E27_REPS', '5'))
SLOW = float(os.environ.get('E27_SLOW', '0.3'))
SHAPES = os.environ.get('E27_SHAPES', 'churn,archive,mixed').split(',')
START = datetime(2026, 1, 5, 0, 0, tzinfo=UTC)
WORK = scratch('e27')
ALL = 1 << 40
READS = [('latest', 1), ('latest 5', 5), ('every', None)]


class Version(Hyper, rotate='* * * * *', grace='0s'):
    thing: Indexed[uuid.UUID]
    body: Col[bytes]


class Clock:
    def __init__(self) -> None:
        self.now = START

    def __call__(self) -> datetime:
        return self.now


class Shape:
    """Versions for one chunk at a time; tracks the chunk each thing was last written in."""

    def __init__(self, name: str) -> None:
        self.name = name
        self.rng = random.Random(name)
        self.hot = [self.new() for _ in range(4)]
        self.once: list[uuid.UUID] = []  # mixed: cold things written once so far
        self.recent: list[uuid.UUID] = []  # archive: things of the last 100 chunks
        self.last: dict[uuid.UUID, int] = {}

    def new(self) -> uuid.UUID:
        return uuid.UUID(int=self.rng.getrandbits(128))

    def chunk(self, i: int) -> list[uuid.UUID]:
        rng, out = self.rng, []
        if self.name == 'churn':  # four things, two versions of each in every chunk
            out = [self.hot[j % 4] for j in range(ROWS)]
        elif self.name == 'archive':  # every version a new thing, but one in eight
            for j in range(ROWS):
                if j == 0 and self.recent and i % 2:
                    out.append(rng.choice(self.recent[-800:]))
                else:
                    out.append(self.new())
            self.recent += out
            del self.recent[:-800]
        else:  # mixed: a quarter hot; the rest cold, written once or twice
            for j in range(ROWS):
                if j < ROWS // 4:
                    out.append(rng.choice(self.hot))
                elif j == ROWS // 4 and self.once and i % 2:
                    out.append(self.once.pop(rng.randrange(len(self.once))))
                else:
                    thing = self.new()
                    self.once.append(thing)
                    out.append(thing)
            del self.once[:-2000]
        for thing in out:
            self.last[thing] = i
        return out

    def targets(self, active: int) -> dict[str, uuid.UUID | None]:
        recent = {'churn': self.hot[0], 'mixed': self.hot[0]}.get(self.name)
        if recent is None:
            recent = next(t for t, c in reversed(self.last.items()) if c == active)
        old = None
        if self.name != 'churn':
            old = next((t for t, c in self.last.items() if c == 0 and t not in self.hot), None)
        return {'written a moment ago': recent, 'last written in the oldest chunk': old}


def body(rng: random.Random) -> bytes:
    return rng.randbytes(32)


def runs(fn: Any, db: Store) -> tuple[list[Any], dict[str, float | None]]:
    """The answer and median seconds of `fn`, cold (every read connection closed first) and
    warm (the same read run just before). A read whose cold run takes over SLOW seconds is
    run once, and has no warm time: it reads far more chunks than a thread keeps open."""
    db.executor.close()
    start = time.perf_counter()
    answer = fn()
    cold = [time.perf_counter() - start]
    if cold[0] > SLOW:
        return answer, {'cold': cold[0], 'warm': None}
    for _ in range(REPS - 1):
        db.executor.close()
        start = time.perf_counter()
        fn()
        cold.append(time.perf_counter() - start)
    warm = []
    for _ in range(REPS):
        start = time.perf_counter()
        fn()
        warm.append(time.perf_counter() - start)
    return answer, {'cold': statistics.median(cold), 'warm': statistics.median(warm)}


def measure(shape: str, db: Store, n_chunks: int, targets: dict[str, Any], listing: dict) -> dict:
    site = db.engine.site
    maps: dict[str, ChunkMap] = {}
    built: dict[str, Any] = {}
    sealed = [
        r[0]
        for r in site.index.execute(
            "SELECT id FROM version WHERE state = 'sealed' ORDER BY id"
        ).fetchall()
    ]
    for k in MAPS:
        pairs = HyperPairs(db, f'pair_{n_chunks}_{k}')
        cmap = ChunkMap(db, Version, 'thing', pairs)
        per = -(-len(sealed) // k)
        start = time.perf_counter()
        done = 0
        while True:
            run = cmap.due(limit=per, listing=listing)
            done += run.chunks
            if done >= len(sealed) or run.chunks == 0:
                break
            pairs.rotate()
        built[f'map {k}'] = {
            'seconds': time.perf_counter() - start,
            'map chunks': site.index.execute(f'SELECT count(*) FROM "{pairs.name}"').fetchone()[0],
        }
        maps[f'map {k}'] = cmap
    start = time.perf_counter()
    imap = ChunkMap(db, Version, 'thing', IndexPairs(db, f'pairs_{n_chunks}'))
    imap.due(listing=listing)
    built['index.db'] = {'seconds': time.perf_counter() - start, 'map chunks': 0}
    maps['index.db'] = imap
    pairs_total = sum(len(v[1]) for v in listing.values())
    out: dict[str, Any] = {'chunks': n_chunks, 'pairs': pairs_total, 'built': built, 'reads': []}
    for label, thing in targets.items():
        if thing is None:
            continue
        for read, n in READS:
            limit = n if n is not None else ALL

            def today(thing: uuid.UUID = thing, limit: int = limit) -> list:
                return db.all(Version.where(Version.thing == thing).newest(limit))

            designs: dict[str, Any] = {'today': today}
            for name, cmap in maps.items():
                designs[name] = lambda cmap=cmap, thing=thing, n=n: cmap.newest(thing, n)
            row: dict[str, Any] = {'target': label, 'read': read}
            expected = None
            for name, fn in designs.items():
                ex = db.executor
                before_frag = ex.fragments_run
                cmap = maps.get(name)
                before_probe = cmap.pairs.probes if cmap else 0
                before_stops = cmap.stops if cmap else 0
                got, timing = runs(fn, db)
                if expected is None:
                    expected = got
                    row['rows'] = len(got)
                elif got != expected:
                    raise AssertionError(
                        f'{shape} {n_chunks} {label} {read} {name}: answers differ'
                    )
                count = 1 + (REPS * 2 - 1 if timing['warm'] is not None else 0)
                probes = ((cmap.pairs.probes - before_probe) // count) if cmap else 0
                chunks_read = (ex.fragments_run - before_frag) // count
                if cmap is not None and isinstance(cmap.pairs, HyperPairs):
                    chunks_read -= probes
                if cmap is not None:
                    chunks_read -= (cmap.stops - before_stops) // count
                row[name] = {**timing, 'chunks': chunks_read, 'probes': probes}
            out['reads'].append(row)
            print(
                shape,
                n_chunks,
                label,
                read,
                {
                    k: (round(v['cold'] * 1e3, 2), v['chunks'], v['probes'])
                    for k, v in row.items()
                    if isinstance(v, dict)
                },
                flush=True,
            )
    for cmap in maps.values():
        cmap.drop_mark()
    return out


def run_shape(name: str) -> list[dict]:
    folder = WORK / name
    if folder.exists():
        import shutil

        shutil.rmtree(folder)
    clock = Clock()
    db = Store(folder / 'site', Version, clock=clock)
    site = db.engine.site
    shape = Shape(name)
    rng = random.Random(name + 'body')
    listing: dict[bytes, list[bytes]] = {}
    results = []
    i = 0
    build_start = time.perf_counter()
    for checkpoint in CHECKPOINTS:
        while i <= checkpoint:  # chunk `checkpoint` is the active one
            clock.now = START + timedelta(minutes=i, seconds=1)
            db.insert_many([Version(thing=t, body=body(rng)) for t in shape.chunk(i)])
            i += 1
            if i % 1000 == 0:
                site.seal_due('version')
        site.seal_due('version')
        built = time.perf_counter() - build_start
        found = measure(name, db, checkpoint, shape.targets(checkpoint), listing)
        found['build seconds'] = built
        results.append(found)
        (WORK / f'{name}.json').write_text(json.dumps(results, indent=1))
    db.close()
    return results


CONCLUSION = """
- **Today a lookup by stable id reads back through the chunks.** The latest version of a thing
  last written in the oldest of 100,000 chunks took 72 to 77 s cold. So did the latest five of a
  thing with fewer than five versions, wherever it was written: newest N cannot stop before it
  holds N rows.
- **With every chunk marked, a lookup reads the chunks that hold the thing and the active one**,
  whatever the number of chunks: two data chunks for a thing written once. Through index.db
  that took 0.3 to 0.6 ms cold at every size, one search. Through a map in a hyper table it
  costs the map chunks asked, about 0.4 ms each cold: 0.8 ms with one map chunk, 1.7 ms with 4,
  5 to 7 ms with 16, 24 to 30 ms with 64, 101 to 118 ms with 256.
- **Warm, a map chunk costs about 0.02 ms while the chunks a read touches fit the 64
  connections a thread keeps.** With 64 map chunks at 1,000 data chunks, warm was 1.6 ms; at
  100,000, the 64 map chunks and two data chunks did not fit, every read reopened them, and warm
  was cold (22 ms).
- **A thing in nearly every chunk** (churn, and mixed's hot things): today newest N already stops
  early (0.5 to 1 ms). A map chunk as sketched, its value indexed alone, hands back every pair
  of the value before the read can take the newest: with all 100,000 of a churn thing's pairs
  in one map chunk the latest version took 64 ms, over 256 map chunks 0.9 ms. index.db streams
  the pairs newest first along its (value, top, chunk) key and took 0.3 ms; a map chunk keyed
  the same way would too.
- **Every version of a thing in many chunks** costs the chunks that hold it: a hot thing in 43%
  of 100,000 chunks, 22 s against 65 s today; a churn thing in every chunk, no saving.
- **A read must be able to stop before asking a map chunk.** Before each map chunk the read hands
  the executor a stand-in with no file whose reach is the newest key that map chunk can name, so
  newest N stops there once it holds N newer rows. Without it, the latest version of a thing
  written a moment ago asked all 256 map chunks (110 ms); with it, 0.7 ms, as today.
- **So the map makes a lookup by stable id independent of the table's chunks, and dependent on
  the map's own.** A map in a hyper table wants few chunks, keyed (value, top, chunk), well
  under a thread's connections; one table in index.db needs no such care.
"""


def cell(d: dict) -> str:
    warm = fmt_s(d['warm']) if d['warm'] is not None else '—'
    return f'{fmt_s(d["cold"])} / {warm}'


def report() -> None:
    sections: list[tuple[str, str]] = []
    designs = ['today', 'index.db'] + [f'map {k}' for k in MAPS]
    heads = ['today', 'index.db'] + [f'map of {k}' for k in MAPS]
    found = {s: json.loads((WORK / f'{s}.json').read_text()) for s in SHAPES}
    sections.append(
        (
            'Question',
            'Does a chunk map make a lookup by a stable id independent of the number of chunks, '
            'and what does it cost against the number of map chunks? Kept in a hyper table of '
            'its own, or as one table in index.db?',
        )
    )
    sections.append(
        (
            'Method',
            f"""An append-only store of versions: `Version(Hyper)` with `thing: Indexed[UUID]`
(the stable id) and a 32-byte `body`, rotated every minute of an injected clock, {ROWS} versions
a chunk. Three shapes: **churn**, four things with two versions each in every chunk; **archive**,
every version a new thing except one in sixteen, a second version of a thing from the last 100
chunks; **mixed**, a quarter of the versions from four hot things, the rest cold things written
once or twice. Each grown to {', '.join(f'{c:,}' for c in CHECKPOINTS)} sealed chunks and an
active one. At each size the pairs were written by the prototype's `map_due` into maps of
{', '.join(map(str, MAPS))} chunks (a hyper table with `value: Indexed[UUID]`, `chunk`, and
`top: Stat[UUID]`, the named chunk's largest key; the last map chunk active) and into one
WITHOUT ROWID table in index.db keyed (value, top, chunk). Every chunk was marked.

A read asks the map sources newest first and reads the named chunks by largest key descending
through the store's own executor, stopping as newest N does today. **Today** is
`db.all(Version.where(Version.thing == x).newest(n))` with the column indexed and no map; every
version is `newest(2**40)`. Times are cold / warm: cold closes every read connection first,
warm runs the same read just before. Median of {REPS}; a read whose cold run takes over
{SLOW} s ran once, with no warm time (—), as it reads far more chunks than the 64 connections a
thread keeps. Every answer of every design equalled today's, rows and order.""",
        )
    )
    for shape in SHAPES:
        for result in found[shape]:
            rows = []
            for r in result['reads']:
                rows.append(
                    [f'{r["read"]}, {r["target"]}', r['rows']] + [cell(r[d]) for d in designs]
                )
            reads = []
            for r in result['reads']:
                reads.append(
                    [f'{r["read"]}, {r["target"]}']
                    + [
                        f'{r[d]["chunks"]:,}' + (f' + {r[d]["probes"]}' if r[d]['probes'] else '')
                        for d in designs
                    ]
                )
            text = (
                f'{result["pairs"]:,} pairs for {result["chunks"] * ROWS:,} sealed versions.\n\n'
                + md_table(['Read', 'Rows'] + heads, rows)
                + '\n\nChunks read (data + map chunks asked, or one index search):\n\n'
                + md_table(['Read'] + heads, reads)
            )
            sections.append((f'Results: {shape}, {result["chunks"]:,} chunks, cold / warm', text))
    builds = []
    for shape in SHAPES:
        for result in found[shape]:
            builds.append(
                [shape, f'{result["chunks"]:,}', fmt_s(result['build seconds'])]
                + [fmt_s(result['built'][d]['seconds']) for d in designs[1:]]
            )
    sections.append(
        (
            'Results: building',
            'Store build time so far, and the time to write and mark every pair from a listing '
            'already taken (the first map also lists each chunk):\n\n'
            + md_table(['Shape', 'Chunks', 'store so far'] + heads[1:], builds),
        )
    )
    sections.append(('Conclusion', CONCLUSION))
    write_result(__file__, 'E27: a lookup by stable id with a chunk map', sections)


def main() -> None:
    if os.environ.get('E27_REPORT') != '1':
        for shape in SHAPES:
            run_shape(shape)
    report()


if __name__ == '__main__':
    main()
