# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""E31: the library's pass after a seal, for chunks of 100,000 versions in E26's three shapes:
listing a chunk's distinct values, writing its pairs to the map (synced), marking it, and the
locks each step holds; against the same pass with the pairs' commits not synced.

Usage: `uv run python experiments/e31_map_pass.py`. `E31_ROWS` versions a chunk (100,000),
`E31_CHUNKS` sealed chunks (4), `E31_BODY` bytes of a version's body (256), `E31_SHAPES`
(churn,archive,mixed).
"""

import os
import random
import shutil
import statistics
import sys
import time
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import timedelta
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parent))

from _common import fmt_s, md_table, scratch, write_result  # noqa: E402
from _maps import MAP, START, Clock, Version, map_pairs, reset_map  # noqa: E402
from e26_map_size import Shape  # noqa: E402

from hypersqlite import Store  # noqa: E402
from hypersqlite import maps as maps_module  # noqa: E402
from hypersqlite import site as site_module  # noqa: E402

ROWS = int(os.environ.get('E31_ROWS', '100000'))
CHUNKS = int(os.environ.get('E31_CHUNKS', '4'))
BODY = int(os.environ.get('E31_BODY', '256'))
SHAPES = os.environ.get('E31_SHAPES', 'churn,archive,mixed').split(',')
WORK = scratch('e31')
NOT_SYNCED = (
    'PRAGMA synchronous = NORMAL',
    'PRAGMA fullfsync = OFF',
    'PRAGMA checkpoint_fullfsync = OFF',
)


class Timed:
    """Seconds spent in each step of the pass: the listing (a read-only connection to the
    chunk), each commit of pairs (the map's active chunk locked) and each marking (index.db
    locked)."""

    def __init__(self) -> None:
        self.listing: list[float] = []
        self.writing: list[float] = []
        self.marking: list[float] = []
        real_closing = maps_module.closing
        real_immediate = maps_module.immediate
        real_insert = site_module.Writer.insert

        @contextmanager
        def closing(thing: Any) -> Iterator[Any]:
            start = time.perf_counter()
            with real_closing(thing) as found:
                yield found
            self.listing.append(time.perf_counter() - start)

        @contextmanager
        def immediate(conn: Any) -> Iterator[Any]:
            start = time.perf_counter()
            with real_immediate(conn) as found:
                yield found
            self.marking.append(time.perf_counter() - start)

        @contextmanager
        def insert(writer: Any, *args: Any, **kwargs: Any) -> Iterator[Any]:
            start = time.perf_counter()
            with real_insert(writer, *args, **kwargs) as found:
                yield found
            if writer.table == MAP:
                self.writing.append(time.perf_counter() - start)

        maps_module.closing = closing  # type: ignore[assignment]
        maps_module.immediate = immediate  # type: ignore[assignment]
        site_module.Writer.insert = insert  # type: ignore[method-assign]

    def clear(self) -> None:
        self.listing.clear()
        self.writing.clear()
        self.marking.clear()


def one_pass(db: Store, timed: Timed, synced: bool) -> dict[str, Any]:
    """Every sealed chunk's pairs written again, one chunk a pass, then all of them in one."""
    durable = site_module.DURABLE
    if not synced:
        site_module.DURABLE = NOT_SYNCED
    try:
        site = db.engine.site
        reset_map(db)
        each = []
        for _ in range(CHUNKS):
            timed.clear()
            start = time.perf_counter()
            assert site.map_due('version', limit=1)
            each.append(
                {
                    'seconds': time.perf_counter() - start,
                    'listing': sum(timed.listing),
                    'commits': len(timed.writing),
                    'writing': sum(timed.writing),
                    'longest commit': max(timed.writing),
                    'marking': sum(timed.marking),
                }
            )
        reset_map(db)
        timed.clear()
        start = time.perf_counter()
        assert len(site.map_due('version')) == CHUNKS
        whole = {
            'seconds': time.perf_counter() - start,
            'commits': len(timed.writing),
            'longest commit': max(timed.writing),
            'marking': sum(timed.marking),
        }
    finally:
        site_module.DURABLE = durable
    median = {k: statistics.median(e[k] for e in each) for k in each[0]}
    return {'each': median, 'whole': whole}


def run_shape(name: str, timed: Timed) -> dict[str, Any]:
    folder = WORK / name
    shutil.rmtree(folder, ignore_errors=True)
    clock = Clock()
    db = Store(folder / 'site', Version, clock=clock)
    site = db.engine.site
    shape, rng = Shape(name), random.Random(31)
    for i in range(CHUNKS + 1):
        clock.now = START + timedelta(minutes=i, seconds=1)
        for start in range(0, ROWS, 10_000):
            things = shape.things(min(10_000, ROWS - start))
            db.insert_many([Version(thing=t, body=rng.randbytes(BODY)) for t in things])
    site.seal_due('version')
    sealed = [
        r[0]
        for r in site.index.execute(
            "SELECT id FROM version WHERE state = 'sealed' ORDER BY id"
        ).fetchall()
    ]
    assert len(sealed) == CHUNKS
    synced = one_pass(db, timed, True)
    unsynced = one_pass(db, timed, False)
    total = sum(map_pairs(db).values())
    db.close()
    return {'pairs': total // CHUNKS, 'synced': synced, 'not synced': unsynced}


CONCLUSION = """
- **Writing the pairs is the pass's cost: about 21 µs a pair.** A chunk of 100,000 archive
  versions (95,005 pairs) took 2.0 s, a mixed one (61,641) 1.3 s, a churn one (100 pairs) 15 ms.
  Each pair is a row of the map's chunk with a minted id, an index on the value and the `top`
  bounds kept by triggers. E26's prototype measured 17 µs.
- **Listing a chunk's distinct values is cheap:** 3.5 ms (churn) to 22 ms (archive), one read
  of the column's index.
- **The sync costs little beside the writing:** about 9 ms a commit (churn: 15 ms synced against
  5 ms not); on a chunk of 95,000 pairs it is lost in the 2 s of writing.
- **Locks.** The commit of a chunk's pairs holds the map's active chunk for as long as it writes
  (2 s for an archive chunk; a chunk's pairs are never split between commits), but only the map's
  own pass writes there, so no reader or writer of the table waits on it. Marking holds index.db
  for about 0.1 ms a commit, whatever the number of pairs.
- Four chunks in one pass cost four times one, in four commits of one chunk each (each over
  10,000 pairs).
"""


def main() -> None:
    timed = Timed()
    found = {name: run_shape(name, timed) for name in SHAPES}
    each = []
    whole = []
    for name, f in found.items():
        for mode in ('synced', 'not synced'):
            e, w = f[mode]['each'], f[mode]['whole']
            each.append(
                [
                    name,
                    mode,
                    f'{f["pairs"]:,}',
                    fmt_s(e['seconds']),
                    fmt_s(e['listing']),
                    f'{fmt_s(e["writing"])} in {e["commits"]:.0f}',
                    fmt_s(e['longest commit']),
                    fmt_s(e['marking']),
                ]
            )
            whole.append(
                [
                    name,
                    mode,
                    fmt_s(w['seconds']),
                    str(w['commits']),
                    fmt_s(w['longest commit']),
                    fmt_s(w['marking']),
                ]
            )
    results = md_table(
        [
            'Shape',
            'Pairs commits',
            'Pairs a chunk',
            'Pass',
            'Listing',
            'Writing, in commits',
            'Longest commit (map chunk locked)',
            'Marking (index.db locked)',
        ],
        each,
    )
    together = md_table(
        [
            'Shape',
            'Pairs commits',
            'Pass',
            'Commits',
            'Longest commit (map chunk locked)',
            'Marking (index.db locked)',
        ],
        whole,
    )
    method = (
        f"E26's shapes in the library's store: `thing: Mapped[UUID]`, a {BODY}-byte body, "
        f'{CHUNKS} sealed chunks of {ROWS:,} versions and an active one. **Churn**, 100 things; '
        '**archive**, a new thing for every version but one in sixteen; **mixed**, a quarter '
        'from ten hot things, the rest cold things written once or twice. The map was emptied '
        'and every chunk written again, one chunk a pass (medians over the chunks), then all '
        f'{CHUNKS} in one pass. The pass commits at most 10,000 pairs or 256 chunks at a time, '
        'each commit synced (`synchronous = FULL`, `fullfsync`), then marks those chunks in one '
        'index.db transaction. **Not synced** is the same pass with its commits at '
        "`synchronous = NORMAL`, the library's default elsewhere, to show what the sync costs. "
        'Listing is a read-only connection to the chunk and its distinct values through the '
        "column's index; writing, each commit of pairs, while the map's active chunk is locked "
        "(the map's own writer, no other); marking, each index.db transaction. One run."
    )
    write_result(
        __file__,
        "E31: the map's pass after a seal",
        [
            ('Question', __doc__.split('\n\n')[0].removeprefix('E31: ')),
            ('Method', method),
            ('Results: one chunk a pass', results),
            (f'Results: {CHUNKS} chunks in one pass', together),
            ('Conclusion', CONCLUSION),
        ],
    )
    print(results)
    print(together)


if __name__ == '__main__':
    main()
