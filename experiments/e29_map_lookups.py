# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""E29: a lookup by a stable id through the library's map, against the same store with maps off.

E27's store and shapes (`_maps`), with `thing: Mapped[UUID]`, grown to 10^3 and 10^5 sealed
chunks of 8 versions and an active one. At each size the map is emptied and written again by
the library's own pass into 1, 16, 64 and 256 map chunks (the pass run over a share of the
chunks, then the map rotated and sealed). The latest version, the latest five and every version,
of a thing written a moment ago and of one last written in the oldest chunk, through
`db.all(Version.where(Version.thing == x).newest(n))`; cold and warm. Every answer is compared
with the store's with `maps` off.

Usage: `uv run python experiments/e29_map_lookups.py`. `E29_CHECKPOINTS` (1000,100000),
`E29_MAPS` (1,16,64,256), `E29_REPS` (5), `E29_SLOW` (0.3 s: a read slower than that runs once,
with no warm time), `E29_SHAPES` (churn,archive,mixed). `E29_REPORT=1` rewrites the result from
saved numbers.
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
from _maps import ALL, START, Asked, Clock, Shape, Version, build_map, reset_map, runs  # noqa: E402

from hypersqlite import Store  # noqa: E402

CHECKPOINTS = [int(n) for n in os.environ.get('E29_CHECKPOINTS', '1000,100000').split(',')]
MAPS = [int(n) for n in os.environ.get('E29_MAPS', '1,16,64,256').split(',')]
REPS = int(os.environ.get('E29_REPS', '5'))
SLOW = float(os.environ.get('E29_SLOW', '0.3'))
SHAPES = os.environ.get('E29_SHAPES', 'churn,archive,mixed').split(',')
WORK = scratch('e29')
READS = [('latest', 1), ('latest 5', 5), ('every', ALL)]


def measure(db: Store, n_chunks: int, targets: dict[str, Any], asked: Asked) -> dict:
    ex = db.executor
    found: dict[str, Any] = {'chunks': n_chunks, 'built': {}, 'reads': []}
    reads: list[tuple[str, str, Any, int]] = [
        (label, read, thing, n)
        for label, thing in targets.items()
        if thing is not None
        for read, n in READS
    ]
    rows: dict[tuple[str, str], dict[str, Any]] = {}
    expected: dict[tuple[str, str], list] = {}
    db.maps = False
    for label, read, thing, n in reads:
        before = ex.fragments_run
        got, timing = runs(
            lambda thing=thing, n=n: db.all(Version.where(Version.thing == thing).newest(n)),
            db,
            REPS,
            SLOW,
        )
        expected[label, read] = got
        rows[label, read] = {
            'target': label,
            'read': read,
            'rows': len(got),
            'today': {
                **timing,
                'chunks': (ex.fragments_run - before) // timing['runs'],
                'asked': 0,
            },
        }
        print('today', n_chunks, label, read, round(timing['cold'] * 1e3, 2), flush=True)
    db.maps = True
    for k in MAPS:
        reset_map(db)
        found['built'][f'map {k}'] = build_map(db, k)
        for label, read, thing, n in reads:
            before, before_asked = ex.fragments_run, asked.count
            got, timing = runs(
                lambda thing=thing, n=n: db.all(Version.where(Version.thing == thing).newest(n)),
                db,
                REPS,
                SLOW,
            )
            if got != expected[label, read]:
                raise AssertionError(f'{n_chunks} {label} {read} map {k}: answers differ')
            n_asked = (asked.count - before_asked) // timing['runs']
            rows[label, read][f'map {k}'] = {
                **timing,
                'chunks': (ex.fragments_run - before) // timing['runs'] - n_asked,
                'asked': n_asked,
            }
            print(f'map {k}', n_chunks, label, read, round(timing['cold'] * 1e3, 2), flush=True)
    found['reads'] = list(rows.values())
    return found


def run_shape(name: str) -> list[dict]:
    folder = WORK / name
    if folder.exists():
        shutil.rmtree(folder)
    clock = Clock()
    db = Store(folder / 'site', Version, clock=clock)
    site = db.engine.site
    asked = Asked()
    shape = Shape(name)
    rng = random.Random(name + 'body')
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
        found = measure(db, checkpoint, shape.targets(checkpoint), asked)
        found['build seconds'] = built
        results.append(found)
        (WORK / f'{name}.json').write_text(json.dumps(results, indent=1))
    db.close()
    return results


CONCLUSION = """
- **Every answer through the map matched the store with maps off**, in every shape, size and
  number of map chunks.
- **A thing in few chunks costs the map chunks asked, not the table's chunks.** At 100,000 chunks
  the latest version of a thing last written in the oldest chunk took 75 to 82 s cold with maps
  off; through the map, 1.0 to 1.4 ms with one map chunk, 3.4 ms with 16, 16 to 18 ms with 64,
  104 to 120 ms with 256, the same at 1,000 chunks: about 0.4 ms a map chunk cold, as the probe
  measured (E27: 0.8 ms, 5 to 7 ms, 24 to 30 ms and 101 to 118 ms).
- **Warm, a map chunk costs about 0.02 ms while the chunks a read touches fit the 64 connections
  a thread keeps:** 0.37 ms through 16 map chunks; through 64 at 100,000 chunks (64 map chunks and
  two data chunks), warm was cold, 18 ms; through 256, always cold.
- **A thing in nearly every chunk reads slower through a large map chunk.** Maps off, newest N of
  such a thing stops after a few chunks (0.4 to 2.2 ms). Through the map the read first takes
  every pair of the value from the map chunk that names its newest chunk: with all of a churn
  thing's 100,000 pairs in one map chunk, the latest five took 62 ms; a mixed hot thing's latest,
  36 ms. With 64 or 256 map chunks the cost falls to 1.6 to 3 ms. The map's default rotation,
  64M, holds about half a million pairs a chunk, so a map of this size is one or two chunks: the
  read of a rarely written thing at its fastest, the read of a constantly written one at its
  slowest.
- **Every version of a hot thing reads the chunks that hold it:** a mixed hot thing in 43% of
  100,000 chunks, 30 to 40 s against 61 s with maps off; a churn thing in every chunk, no saving.
- **The active map chunk is always asked** (rule 7), so a read of a thing not in the newest chunks
  asks one more map chunk than the map has sealed, empty or not.
- **Writing the map**, one chunk of 8 versions at a time, took 0.5 to 0.8 s for 1,000 chunks and
  57 to 85 s for 100,000: about 0.6 to 0.8 ms a chunk, of which its pairs, at about 21 µs
  each (E31), are a fraction.
"""


def cell(d: dict) -> str:
    warm = fmt_s(d['warm']) if d['warm'] is not None else '—'
    return f'{fmt_s(d["cold"])} / {warm}'


def report() -> None:
    designs = ['today'] + [f'map {k}' for k in MAPS]
    heads = ['maps off'] + [f'map of {k}' for k in MAPS]
    found = {s: json.loads((WORK / f'{s}.json').read_text()) for s in SHAPES}
    sections: list[tuple[str, str]] = [
        (
            'Question',
            'Built into the library, does a lookup by a mapped column cost what the probe (E27) '
            'measured: about the map chunks asked, whatever the number of data chunks? Do its '
            'answers match the store with maps off?',
        ),
        (
            'Method',
            f"""E27's store and shapes, with the stable id `thing: Mapped[UUID]` and the map's own
rotation set far off, so the experiment says when a map chunk ends. Grown to
{', '.join(f'{c:,}' for c in CHECKPOINTS)} sealed chunks of 8 versions and an active one. At
each size the map was emptied and written again by the library's pass into
{', '.join(map(str, MAPS))} map chunks: the pass run over an equal share of the chunks at a
time (`map_due(limit=)`), the map rotated and its chunk sealed between. The reads are
`db.all(Version.where(Version.thing == x).newest(n))`, every version `newest(2**40)`; **maps
off** is the same store with `store.maps = False`, today's read of an indexed column. Every
answer was compared with it. Cold / warm as in E27: median of {REPS}, a read slower than
{SLOW} s cold ran once (—). Under the times, the data chunks read and, after +, the map chunks
asked.""",
        ),
    ]
    for shape in SHAPES:
        for result in found[shape]:
            table = []
            for r in result['reads']:
                table.append(
                    [f'{r["read"]}, {r["target"]}', f'{r["rows"]:,}']
                    + [cell(r[d]) for d in designs]
                )
            counts = []
            for r in result['reads']:
                counts.append(
                    [f'{r["read"]}, {r["target"]}']
                    + [
                        f'{r[d]["chunks"]:,}' + (f' + {r[d]["asked"]:,}' if d != 'today' else '')
                        for d in designs
                    ]
                )
            built = ', '.join(
                f'{v["map chunks"]} map chunk{"s" * (v["map chunks"] != 1)} '
                f'in {fmt_s(v["seconds"])}'
                for v in result['built'].values()
            )
            sections.append(
                (
                    f'Results: {shape}, {result["chunks"]:,} chunks, cold / warm',
                    f'The map written by the pass ({built}).\n\n'
                    + md_table(['Read', 'Rows', *heads], table)
                    + '\n\nData chunks read + map chunks asked:\n\n'
                    + md_table(['Read', *heads], counts),
                )
            )
    sections.append(('Conclusion', CONCLUSION.strip()))
    write_result(__file__, 'E29: lookups through the built map', sections)


def main() -> None:
    if os.environ.get('E29_REPORT') != '1':
        for shape in SHAPES:
            run_shape(shape)
    report()


if __name__ == '__main__':
    main()
