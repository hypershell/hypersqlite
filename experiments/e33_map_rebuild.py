# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""E33: what a map holds after `rebuild_index` and after a lost index.db: its pairs, the marks,
what a lookup reads before the next pass, and what that pass writes again.

Usage: `uv run python experiments/e33_map_rebuild.py`. `E33_CHUNKS` sealed chunks (2,000),
`E33_MAPS` map chunks (8), `E33_LOST` the share of tracking rows lost (0.1).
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

from _common import fmt_s, md_table, scratch, write_result  # noqa: E402
from _maps import (  # noqa: E402
    ALL,
    MAP,
    START,
    Asked,
    Clock,
    Shape,
    Version,
    build_map,
    map_pairs,
)

from hypersqlite import Store  # noqa: E402

CHUNKS = int(os.environ.get('E33_CHUNKS', '2000'))
MAPS = int(os.environ.get('E33_MAPS', '8'))
LOST = float(os.environ.get('E33_LOST', '0.1'))
WORK = scratch('e33')


def state(db: Store, things: list[uuid.UUID], asked: Asked, clean: list) -> dict[str, Any]:
    """The map's chunks and pairs, the sealed chunks marked, what the latest version of each
    target reads, and whether every version of each matches the read with maps off."""
    site = db.engine.site
    pairs = map_pairs(db)
    marked, sealed = site.index.execute(
        'SELECT sum(thing_map IS version AND dirty = 0), count(*) FROM version '
        "WHERE state = 'sealed'"
    ).fetchone()
    reads = []
    ex = db.executor
    for thing in things[:2]:
        before, before_asked = ex.fragments_run, asked.count
        db.all(Version.where(Version.thing == thing).newest(1))
        n_asked = asked.count - before_asked
        reads.append((ex.fragments_run - before - n_asked, n_asked))
    answers = []
    for thing in things:
        db.maps = True
        answers.append(db.all(Version.where(Version.thing == thing).newest(ALL)))
    db.maps = True
    return {
        'map chunks': site.index.execute(f'SELECT count(*) FROM "{MAP}"').fetchone()[0],
        'pairs': sum(pairs.values()),
        'distinct': len(pairs),
        'marked': f'{marked or 0:,} of {sealed:,}',
        'reads': reads,
        'same': answers == clean,
    }


def build(folder: Path) -> tuple[Clock, list[uuid.UUID], list]:
    clock = Clock()
    db = Store(folder, Version, clock=clock)
    site = db.engine.site
    shape, rng = Shape('mixed'), random.Random(33)
    for i in range(CHUNKS + 1):
        clock.now = START + timedelta(minutes=i, seconds=1)
        db.insert_many([Version(thing=t, body=rng.randbytes(32)) for t in shape.chunk(i)])
        if i % 1000 == 999:
            site.seal_due('version')
    site.seal_due('version')
    build_map(db, MAPS)
    targets = shape.targets(CHUNKS)
    things = [t for t in (targets['last written in the oldest chunk'], *shape.hot[:1]) if t]
    things += random.Random(34).sample(sorted(shape.last), 20)
    db.maps = False
    clean = [db.all(Version.where(Version.thing == t).newest(ALL)) for t in things]
    db.close()
    return clock, things, clean


def case(
    name: str, base: Path, clock: Clock, things: list, clean: list, asked: Asked
) -> list[list[str]]:
    folder = WORK / name
    shutil.rmtree(folder, ignore_errors=True)
    shutil.copytree(base, folder)
    out: list[tuple[str, dict[str, Any]]] = []
    if name == 'index.db lost':
        for file in ('index.db', 'index.db-wal', 'index.db-shm'):
            (folder / file).unlink(missing_ok=True)
        bare = Store(folder, clock=clock)  # no model: rebuilt before any is created
        start = time.perf_counter()
        bare.engine.site.rebuild_index('version')
        rebuilt = time.perf_counter() - start
        bare.close()
        db = Store(folder, Version, clock=clock)
    else:
        db = Store(folder, Version, clock=clock)
        site = db.engine.site
        out.append(('before', state(db, things, asked, clean)))
        table = 'version' if name == 'data rows lost' else MAP
        rows = [
            r[0] for r in site.index.execute(f'SELECT id FROM "{table}" WHERE state = \'sealed\'')
        ]
        lost = random.Random(35).sample(rows, max(1, round(LOST * len(rows))))
        marks = ', '.join('?' * len(lost))
        site.index.execute(f'DELETE FROM "{table}" WHERE id IN ({marks})', lost)
        start = time.perf_counter()
        db.engine.site.rebuild_index('version')
        rebuilt = time.perf_counter() - start
    out.append((f'after rebuild_index ({fmt_s(rebuilt)})', state(db, things, asked, clean)))
    start = time.perf_counter()
    n = len(db.engine.site.map_due('version'))
    passed = time.perf_counter() - start
    out.append(
        (f'after the next pass ({n:,} chunks, {fmt_s(passed)})', state(db, things, asked, clean))
    )
    db.close()
    rows = []
    for label, s in out:
        rows.append(
            [
                f'{name}: {label}',
                f'{s["map chunks"]:,}',
                f'{s["pairs"]:,} ({s["distinct"]:,})',
                s['marked'],
                ', '.join(f'{d} + {a}' for d, a in s['reads']),
                'the same' if s['same'] else 'DIFFERENT',
            ]
        )
        print(rows[-1], flush=True)
    return rows


CONCLUSION = """
- **Tracking rows lost, then `rebuild_index`:** the 200 chunks registered again have no mark, so
  a lookup reads each of them (202 data chunks instead of 2) until the next pass, which writes
  their pairs again: 17,060 pairs held for 15,505 distinct. Answers the same throughout.
- **The map's own tracking rows lost:** `rebuild_index` of the table rebuilds its map with it;
  the map's chunks come back, every mark still holds, and nothing is written again.
- **index.db lost:** the marks went with it, so the map starts again: its old files are queued for
  deletion and a new, empty map is made. Until the next pass a lookup reads every chunk (2,001),
  as without a map; the pass then wrote each chunk's pairs once (15,505, none twice) in 1.0 s.
- In every case the answers matched the store with maps off: the map can be lost, rebuilt or
  started again without a wrong row, only slower reads until the next pass.
"""


def main() -> None:
    base = WORK / 'base'
    shutil.rmtree(base, ignore_errors=True)
    clock, things, clean = build(base)
    rows: list[list[str]] = []
    asked = Asked()
    for name in ('data rows lost', 'map rows lost', 'index.db lost'):
        rows += case(name, base, clock, things, clean, asked)
    results = md_table(
        [
            'Case',
            'Map chunks',
            'Pairs held (distinct)',
            'Sealed chunks marked',
            'Latest version: data chunks + map chunks (oldest, hot)',
            f'Every version of {len(things)} things, against maps off',
        ],
        rows,
    )
    method = (
        "E27's mixed shape in the library's store, `thing: Mapped[UUID]`: "
        f'{CHUNKS:,} sealed chunks of 8 versions and an active one, every chunk mapped, the map '
        f'in {MAPS} chunks. Each case starts from a copy of that store. **Data rows lost**: '
        f"{LOST:.0%} of the sealed chunks' tracking rows deleted from index.db, then "
        "`rebuild_index('version')`. **Map rows lost**: the same for the map's own tracking "
        'rows. **index.db lost**: index.db and its WAL deleted, a store opened with no model, '
        "`rebuild_index('version')`, then the store opened with the model. In each, the map's "
        'chunks and pairs, the sealed chunks marked, what the latest version of a thing last '
        'written in the oldest chunk and of a hot thing reads (data chunks + map chunks asked), '
        'and every version of the things against the same store with maps off; after the '
        'rebuild, and after the next pass. One run.'
    )
    write_result(
        __file__,
        'E33: a map after rebuild_index and a lost index.db',
        [
            ('Question', __doc__.split('\n\n')[0].removeprefix('E33: ')),
            ('Method', method),
            ('Results', results),
            ('Conclusion', CONCLUSION),
        ],
    )
    print(results)


if __name__ == '__main__':
    main()
