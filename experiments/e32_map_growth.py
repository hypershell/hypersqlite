# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""E32: what a map grows by when rows change in sealed chunks. A change to a sealed chunk
bumps its version, so the next pass writes all of that chunk's pairs again; the pairs written
before stay. How many pairs does the map hold against the distinct ones, after rounds of
changes, and what would a pass that skipped pairs already held save?

Usage: `uv run python experiments/e32_map_growth.py`. `E32_CHUNKS` sealed chunks (200),
`E32_ROWS` versions a chunk (1,000), `E32_ROUNDS` rounds of changes (10), `E32_TOUCH` sealed
chunks changed a round, as a share (0.05), `E32_EDITS` rows changed in each (5),
`E32_SHAPES` (churn,archive,mixed).
"""

import os
import random
import shutil
import sys
import time
import uuid
from datetime import timedelta
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parent))

from _common import fmt_bytes, fmt_s, md_table, scratch, write_result  # noqa: E402
from _maps import ALL, MAP, START, Clock, Version, folder_bytes, map_pairs  # noqa: E402
from e26_map_size import Shape  # noqa: E402

from hypersqlite import Store  # noqa: E402

CHUNKS = int(os.environ.get('E32_CHUNKS', '200'))
ROWS = int(os.environ.get('E32_ROWS', '1000'))
ROUNDS = int(os.environ.get('E32_ROUNDS', '10'))
TOUCH = float(os.environ.get('E32_TOUCH', '0.05'))
EDITS = int(os.environ.get('E32_EDITS', '5'))
SHAPES = os.environ.get('E32_SHAPES', 'churn,archive,mixed').split(',')
WORK = scratch('e32')


def held(db: Store) -> dict[str, int]:
    pairs = map_pairs(db)
    return {
        'pairs': sum(pairs.values()),
        'distinct': len(pairs),
        'bytes': folder_bytes(db.engine.path / MAP),
    }


def due(db: Store) -> tuple[int, float]:
    site = db.engine.site
    start = time.perf_counter()
    marked = site.map_due('version')
    seconds = time.perf_counter() - start
    site.rotate(MAP)  # each pass's pairs in a map chunk of their own, sealed
    site.seal_due(MAP)
    return len(marked), seconds


def run_shape(name: str) -> dict[str, Any]:
    folder = WORK / name
    shutil.rmtree(folder, ignore_errors=True)
    clock = Clock()
    db = Store(folder / 'site', Version, clock=clock)
    site = db.engine.site
    shape, rng = Shape(name), random.Random(32)
    for i in range(CHUNKS + 1):
        clock.now = START + timedelta(minutes=i, seconds=1)
        for start in range(0, ROWS, 10_000):
            things = shape.things(min(10_000, ROWS - start))
            db.insert_many([Version(thing=t, body=rng.randbytes(32)) for t in things])
    site.seal_due('version')
    sealed = [
        uuid.UUID(bytes=r[0])
        for r in site.index.execute("SELECT id FROM version WHERE state = 'sealed' ORDER BY id")
    ]
    chunks, seconds = due(db)
    rounds = [{'round': 0, 'chunks': chunks, 'seconds': seconds, **held(db), 'changed': 0}]
    touch = max(1, round(TOUCH * len(sealed)))
    for r in range(1, ROUNDS + 1):
        changed = 0
        for chunk in rng.sample(sealed, touch):
            ids = [
                row.id
                for row in db.all(
                    Version.where(
                        (Version.id >= chunk) & (Version.id < _next(sealed, chunk))
                    ).newest(ALL)
                )
            ]
            for key in rng.sample(ids, min(EDITS, len(ids))):
                db.set(Version, key, thing=shape.things(1)[0])
                changed += 1
        chunks, seconds = due(db)
        rounds.append(
            {'round': r, 'chunks': chunks, 'seconds': seconds, **held(db), 'changed': changed}
        )
        print(name, rounds[-1], flush=True)
    sample = [uuid.UUID(bytes=b) for b in rng.sample(sorted({k[0] for k in map_pairs(db)}), 50)]
    same = True
    for thing in sample:
        db.maps = True
        on = db.all(Version.where(Version.thing == thing).newest(ALL))
        db.maps = False
        off = db.all(Version.where(Version.thing == thing).newest(ALL))
        same = same and on == off
    db.close()
    return {'rounds': rounds, 'same': same, 'touch': touch}


def _next(sealed: list[uuid.UUID], chunk: uuid.UUID) -> uuid.UUID:
    i = sealed.index(chunk)
    return sealed[i + 1] if i + 1 < len(sealed) else uuid.UUID(int=(1 << 128) - 1)


CONCLUSION = """
- **A change to a sealed chunk makes the next pass write all of that chunk's pairs again,** and
  the pairs written before stay. With 5% of the chunks changed each round, the map grew by 5% of
  its pairs a round, whatever the shape: 1.50 times the distinct pairs after 10 rounds.
- **A pass that skipped the pairs the map already holds would write almost none of them.** Each
  round of archive changed 50 rows and added about 50 distinct pairs, but wrote about 10,000. To
  skip them, the pass must know a chunk's pairs: a map chunk is indexed by value, not by chunk, so
  that means reading every map chunk, or a second index of every pair by chunk (more bytes a
  pair, on every pair, to save the writes of a rare change). Neither is built; the pass writes a
  changed chunk's pairs again.
- **The pairs no longer true stay** (a thing moved out of a chunk): the read asks that chunk and
  finds no row, so the answers are the same (50 things, maps on and off, in each shape), at the
  cost of a chunk read.
- The bytes on disk include the map's write-ahead logs, so they fall when one is checkpointed
  (round 3).
"""


def main() -> None:
    found = {name: run_shape(name) for name in SHAPES}
    sections = []
    for name, f in found.items():
        first = f['rounds'][0]
        table = md_table(
            [
                'Round',
                'Rows changed',
                'Chunks the pass wrote again',
                'Pass',
                'Pairs held',
                'Distinct',
                'Held / distinct',
                'Pairs written again since round 0',
                'Map on disk',
            ],
            [
                [
                    str(r['round']),
                    f'{r["changed"]:,}',
                    f'{r["chunks"]:,}',
                    fmt_s(r['seconds']),
                    f'{r["pairs"]:,}',
                    f'{r["distinct"]:,}',
                    f'{r["pairs"] / r["distinct"]:.2f}',
                    f'{r["pairs"] - first["pairs"]:,}',
                    fmt_bytes(r['bytes']),
                ]
                for r in f['rounds']
            ],
        )
        verdict = 'the same' if f['same'] else 'DIFFERENT'
        sections.append(
            (
                f'Results: {name}',
                f'{table}\n\nEvery version of 50 things, maps on and off: {verdict}.',
            )
        )
    method = (
        f"E26's shapes in the library's store, `thing: Mapped[UUID]`: {CHUNKS} sealed chunks of "
        f'{ROWS:,} versions and an active one, every chunk mapped. Then {ROUNDS} rounds: in '
        f'each, {found[SHAPES[0]]["touch"]} sealed chunks chosen at random have {EDITS} rows '
        'each given another thing (`db.set`, a write into a sealed chunk), then the pass runs and '
        "the map is rotated, so each round's pairs land in a map chunk of their own. Pairs held "
        "counts every pair in the map's files; distinct counts each (thing, chunk) once. Pairs "
        'held but no longer true (a thing moved out of a chunk) are left by every design: the '
        'read asks the chunk and finds no row.'
    )
    write_result(
        __file__,
        'E32: what a map grows by under writes into sealed chunks',
        [
            ('Question', __doc__.split('\n\n')[0].removeprefix('E32: ')),
            ('Method', method),
            *sections,
            ('Conclusion', CONCLUSION),
        ],
    )
    for _, text in sections:
        print(text)


if __name__ == '__main__':
    main()
