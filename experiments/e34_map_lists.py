# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""E34: the latest version of each of many things, one lookup at a time or one list read.

E29's store (`_maps`) in E27's archive shape (every version a new thing, one in sixteen a
version of one from the last hundred chunks), grown to 10^3 and 10^5 sealed chunks of 8 versions
and an active one. The things: the 10, 100 and 1,000 last written longest ago. Two ways to the
latest version of each:

- **one at a time**, `db.first(Version.where(Version.thing == x).newest(1))` for each thing;
- **one list read**, `db.all(Version.where(Version.thing.isin(things)))`, every version of each,
  and the newest of each kept in Python.

Each with the map written into 1, 16 and 64 map chunks (as E29 writes it), and with maps off.
Cold: every read connection closed before the first read of the batch; warm: the same batch just
before. Every answer is compared with the one-at-a-time read with maps off, or where that is not
run, with the list read with maps off.

Usage: `uv run python experiments/e34_map_lists.py`. `E34_CHECKPOINTS` (1000,100000),
`E34_MAPS` (1,16,64), `E34_COUNTS` (10,100,1000), `E34_REPS` (3), `E34_SLOW` (2 s: a batch
slower than that runs once, with no warm time), `E34_OFF_BUDGET` (600 s: the one-at-a-time read
with maps off runs only if its first lookup, times the things, fits). `E34_REPORT=1` rewrites
the result from saved numbers.
"""

import json
import os
import random
import shutil
import sys
import time
from datetime import timedelta
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parent))

from _common import fmt_s, md_table, scratch, write_result  # noqa: E402
from _maps import START, Asked, Clock, Shape, Version, build_map, reset_map, runs  # noqa: E402

from hypersqlite import Store  # noqa: E402

CHECKPOINTS = [int(n) for n in os.environ.get('E34_CHECKPOINTS', '1000,100000').split(',')]
MAPS = [int(n) for n in os.environ.get('E34_MAPS', '1,16,64').split(',')]
COUNTS = [int(n) for n in os.environ.get('E34_COUNTS', '10,100,1000').split(',')]
REPS = int(os.environ.get('E34_REPS', '3'))
SLOW = float(os.environ.get('E34_SLOW', '2'))
OFF_BUDGET = float(os.environ.get('E34_OFF_BUDGET', '600'))
WORK = scratch('e34')
SHAPE = 'archive'


def one_at_a_time(db: Store, things: list) -> dict:
    found = {}
    for thing in things:
        row = db.first(Version.where(Version.thing == thing).newest(1))
        found[thing] = None if row is None else row.id
    return found


def one_list(db: Store, things: list) -> dict:
    found: dict = dict.fromkeys(things)
    for row in db.all(Version.where(Version.thing.isin(things))):
        if found[row.thing] is None or row.id > found[row.thing]:
            found[row.thing] = row.id
    return found


WAYS = {'one at a time': one_at_a_time, 'one list': one_list}


def timed(db: Store, way: str, things: list, asked: Asked) -> tuple[dict, dict]:
    ex = db.executor
    before, before_asked = ex.fragments_run, asked.count
    got, timing = runs(lambda: WAYS[way](db, things), db, REPS, SLOW)
    n_asked = (asked.count - before_asked) // timing['runs']
    timing['asked'] = n_asked
    timing['chunks'] = (ex.fragments_run - before) // timing['runs'] - n_asked
    return got, timing


def measure(db: Store, n_chunks: int, oldest: list, asked: Asked) -> dict:
    found: dict[str, Any] = {'chunks': n_chunks, 'built': {}, 'reads': []}
    rows: dict[tuple[int, str], dict[str, Any]] = {}
    expected: dict[int, dict] = {}
    db.maps = False
    for count in COUNTS:
        things = oldest[:count]
        got, timing = timed(db, 'one list', things, asked)
        expected[count] = got
        rows[count, 'one list'] = {'things': count, 'way': 'one list', 'off': timing}
        print('off', n_chunks, count, 'one list', round(timing['cold'], 3), flush=True)
        _, first = runs(lambda things=things: one_at_a_time(db, things[:1]), db, 1, 0)
        estimate = first['cold'] * count  # each of these things is in the oldest chunks
        if estimate <= OFF_BUDGET:
            got, timing = timed(db, 'one at a time', things, asked)
            if got != expected[count]:
                raise AssertionError(f'{n_chunks} {count}: maps off, the two ways differ')
        else:
            timing = {'cold': None, 'warm': None, 'estimate': estimate, 'chunks': None}
        rows[count, 'one at a time'] = {'things': count, 'way': 'one at a time', 'off': timing}
        print('off', n_chunks, count, 'one at a time', timing.get('cold'), flush=True)
    db.maps = True
    for k in MAPS:
        reset_map(db)
        found['built'][f'map {k}'] = build_map(db, k)
        for count in COUNTS:
            things = oldest[:count]
            for way in WAYS:
                got, timing = timed(db, way, things, asked)
                if got != expected[count]:
                    raise AssertionError(f'{n_chunks} {count} {way} map {k}: answers differ')
                rows[count, way][f'map {k}'] = timing
                print(f'map {k}', n_chunks, count, way, round(timing['cold'], 4), flush=True)
    found['reads'] = list(rows.values())
    return found


def run() -> list[dict]:
    folder = WORK / SHAPE
    if folder.exists():
        shutil.rmtree(folder)
    clock = Clock()
    db = Store(folder / 'site', Version, clock=clock)
    site = db.engine.site
    asked = Asked()
    shape = Shape(SHAPE)
    rng = random.Random('e34 body')
    results = []
    i = 0
    build_start = time.perf_counter()
    for checkpoint in CHECKPOINTS:
        while i <= checkpoint:  # chunk `checkpoint` is the active one
            clock.now = START + timedelta(minutes=i, seconds=1)
            db.insert_many([Version(thing=t, body=rng.randbytes(32)) for t in shape.chunk(i)])
            i += 1
            if i % 1000 == 0:
                site.seal_due('version')
        site.seal_due('version')
        built = time.perf_counter() - build_start
        oldest = sorted(shape.last, key=shape.last.__getitem__)[: max(COUNTS)]
        found = measure(db, checkpoint, oldest, asked)
        found['build seconds'] = built
        found['last chunk of the things'] = shape.last[oldest[-1]]
        results.append(found)
        (WORK / f'{SHAPE}.json').write_text(json.dumps(results, indent=1))
    db.close()
    return results


CONCLUSION = """
- **Every answer matched maps off**, both ways, at both sizes and through 1, 16 and 64 map chunks.
- **A list read asks each map chunk once**, whatever its length: 2, 17 and 65 map chunks asked
  (the sealed ones and the active one) for 10, 100 and 1,000 things alike. One lookup at a time
  asks them again for each thing: 1,000 things through 64 map chunks asked 65,000.
- **Through the map, the cost is the same at 1,000 and 100,000 chunks.** The latest version of
  each of 1,000 things last written long ago: one list read, 136 to 199 ms cold through 1 to 64
  map chunks; one at a time, 297 ms through one map chunk, 501 ms through 16, and 19 s through 64,
  where the map chunks and data chunks together pass the 64 connections a thread keeps, so every
  ask is cold (about 0.3 ms each). For 10 things: 1.3 to 18 ms as a list, 3.6 to 186 ms one at a
  time.
- **The list read gains most where map chunks are many:** two to four times faster than a lookup
  at a time through 1 or 16 map chunks, ten to a hundred times through 64.
- **Maps off, a list read reads every chunk once:** 64 to 116 s at 100,000 chunks, 0.4 to 1 s at
  1,000. One lookup at a time reads back through nearly every chunk for each of these things:
  455 s for 1,000 things at 1,000 chunks, and about a minute a thing at 100,000 chunks (not run;
  the table gives the estimate).
- **The list read gives every version of each thing**, so its cost grows with the versions the
  listed things have; for things written once or twice, as here, it reads one or two chunks for
  each (138 data chunks for 1,000 things).
"""


def cell(d: dict | None) -> str:
    if d is None or d.get('cold') is None:
        if d is not None and d.get('estimate') is not None:
            return f'not run (~{fmt_s(d["estimate"])})'
        return '—'
    warm = fmt_s(d['warm']) if d['warm'] is not None else '—'
    return f'{fmt_s(d["cold"])} / {warm}'


def counted(d: dict | None) -> str:
    if d is None or d.get('chunks') is None:
        return '—'
    return f'{d["chunks"]:,}' + (f' + {d["asked"]:,}' if d.get('asked') else '')


def report() -> None:
    designs = ['off'] + [f'map {k}' for k in MAPS]
    heads = ['maps off'] + [f'map of {k}' for k in MAPS]
    results = json.loads((WORK / f'{SHAPE}.json').read_text())
    sections: list[tuple[str, str]] = [
        (
            'Question',
            'For the latest version of each of many things, what does one list read through the '
            'map (`isin`, each map chunk asked once) save over a lookup at a time, and what do '
            'both cost against the same reads with maps off?',
        ),
        (
            'Method',
            f"""E29's store in E27's archive shape (every version a new thing, one in sixteen a
version of one from the last hundred chunks), grown to
{', '.join(f'{c:,}' for c in CHECKPOINTS)} sealed chunks of 8 versions and an active one, the
map written by the library's pass into {', '.join(map(str, MAPS))} map chunks as in E29. The
things are the {', '.join(f'{c:,}' for c in COUNTS)} last written longest ago. **One at a time**
is `db.first(Version.where(Version.thing == x).newest(1))` for each; **one list** is
`db.all(Version.where(Version.thing.isin(things)))`, every version of each, with the newest of
each kept in Python. **Maps off** is the same store with `store.maps = False`. Every answer was
compared with maps off. Cold: every read connection closed before the batch; warm: the same batch
again. Median of {REPS}; a batch slower than {SLOW} s cold ran once (—). The one-at-a-time read
with maps off ran only where its first lookup times the things came to {OFF_BUDGET:.0f} s or
less; elsewhere the table gives that estimate. Under the times, the data chunks read and, after
+, the map chunks asked, for the whole batch.""",
        ),
    ]
    for result in results:
        table, counts = [], []
        for r in result['reads']:
            label = f'{r["way"]}, {r["things"]:,} things'
            table.append([label, *[cell(r.get(d)) for d in designs]])
            counts.append([label, *[counted(r.get(d)) for d in designs]])
        built = ', '.join(
            f'{v["map chunks"]} map chunk{"s" * (v["map chunks"] != 1)} in {fmt_s(v["seconds"])}'
            for v in result['built'].values()
        )
        sections.append(
            (
                f'Results: {result["chunks"]:,} chunks, cold / warm',
                f'The things were last written in chunks 0 to '
                f'{result["last chunk of the things"]:,}. '
                f'The map written by the pass ({built}).\n\n'
                + md_table(['Read', *heads], table)
                + '\n\nData chunks read + map chunks asked, for the batch:\n\n'
                + md_table(['Read', *heads], counts),
            )
        )
    sections.append(('Conclusion', CONCLUSION.strip()))
    write_result(__file__, 'E34: the latest of many things, one at a time or one list', sections)


def main() -> None:
    if os.environ.get('E34_REPORT') != '1':
        run()
    report()


if __name__ == '__main__':
    main()
