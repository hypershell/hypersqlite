# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""E38: a read after a key with an equality on an indexed column, before and after the key walk.

A table like a task queue's attempts: four `Indexed` columns, `rotate='4M'`, `E38_ROWS` rows in
batches of 1,000, every row of one of 20 submissions (A takes half the rows, a rare one a fiftieth,
the rest spread evenly), then one active chunk filled to about the size of a sealed one. A
reader follows the table by cursor, `where(id > cursor).oldest(1000)`, alone and with
`submission == A`.

Each read is timed with the key walk (the library now) and without it (as `0.1.0a2` planned
it: SQLite picks the index), the median of `E38_REPS` runs, and both must return the same rows:

- the idle poll, the cursor at the newest row: nothing after it;
- a cursor 1,000, 4,000 and 20,000 rows back in the active chunk (a reader catching up);
- the rare submission with no bound on the key (the column's index should serve it);
- the rare submission after a cursor at the start of the active chunk.

Usage: `uv run python experiments/e38_key_walk.py`. `E38_ROWS` (300,000), `E38_REPS` (20).
"""

import os
import random
import shutil
import statistics
import sys
import time
import uuid
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parent))

from _common import fmt_s, md_table, scratch, write_result  # noqa: E402

from hypersqlite import Col, Hyper, Indexed, Store, count  # noqa: E402
from hypersqlite import planner as planner_module  # noqa: E402
from hypersqlite.execute import WALK_ROWS  # noqa: E402

ROWS = int(os.environ.get('E38_ROWS', '300000'))
REPS = int(os.environ.get('E38_REPS', '20'))
WORK = scratch('e38')
START = datetime(2026, 5, 1, tzinfo=UTC)


class Attempt(Hyper, rotate='4M', grace='0s', id_tolerance='30d'):
    submission: Indexed[uuid.UUID]
    task: Indexed[uuid.UUID]
    host: Indexed[str]
    status: Indexed[str]
    n: Col[int]


class Clock:
    def __init__(self) -> None:
        self.now = START

    def __call__(self) -> datetime:
        return self.now


def batch(rng: random.Random, subs: list[uuid.UUID], weights: list[float]) -> list[Attempt]:
    return [
        Attempt(
            submission=rng.choices(subs, weights)[0],
            task=uuid.UUID(int=rng.getrandbits(128)),
            host=f'h{rng.randrange(50)}',
            status=rng.choice(['ok', 'fail', 'run']),
            n=i,
        )
        for i in range(1000)
    ]


def build() -> tuple[list[uuid.UUID], Clock]:
    """The store, its active chunk filled to nine tenths of the largest sealed chunk's rows."""
    shutil.rmtree(WORK, ignore_errors=True)
    rng = random.Random(38)
    subs = [uuid.UUID(int=rng.getrandbits(128)) for _ in range(20)]
    weights = [1.0 / 50, 0.5] + [(1 - 0.5 - 1.0 / 50) / 18] * 18  # rare, A, the rest
    clock = Clock()
    with Store(WORK / 'site', Attempt, clock=clock) as db:
        for _ in range(ROWS // 1000):
            clock.now += timedelta(seconds=10)
            db.insert_many(batch(rng, subs, weights))
        db.engine.site.rotate('attempt')
        db.maintain()
        (sealed,) = db.engine.site.index.execute(
            "SELECT max(rows) FROM attempt WHERE state = 'sealed'"
        ).fetchone()
        active = _active_id(db)
        filled = 0
        while filled < 0.9 * sealed and _active_id(db) == active:
            clock.now += timedelta(seconds=10)
            db.insert_many(batch(rng, subs, weights))
            filled += 1000
    return subs, clock


def _active_id(db: Store) -> uuid.UUID:
    (raw,) = db.engine.site.index.execute(
        "SELECT id FROM attempt WHERE state = 'active'"
    ).fetchone()
    return uuid.UUID(bytes=raw)


def timed(db: Store, query: Any) -> tuple[float, list[Any]]:
    got = db.all(query)
    runs = []
    for _ in range(REPS):
        started = time.perf_counter()
        db.all(query)
        runs.append(time.perf_counter() - started)
    return statistics.median(runs), got


def both(db: Store, query: Any) -> tuple[float, float, bool]:
    walked, rows = timed(db, query)
    real = planner_module._key_walk
    planner_module._key_walk = lambda *args, **kwargs: None  # as 0.1.0a2 planned it
    try:
        indexed, before = timed(db, query)
    finally:
        planner_module._key_walk = real
    return indexed, walked, rows == before


def main() -> None:
    subs, clock = build()
    common, rare = subs[1], subs[0]
    rows = []
    with Store(WORK / 'site', Attempt, clock=clock) as db:
        (chunks,) = db.engine.site.index.execute('SELECT count(*) FROM attempt').fetchone()
        total = db.all(Attempt.where().agg(n=count()))[0]['n']
        active = _active_id(db)
        tail = db.all(Attempt.where(Attempt.id >= active).oldest(10**6))
        newest = tail[-1].id
        cases = [('idle poll (nothing after the cursor)', newest)]
        for back in (1000, 4000, 20000):
            if back < len(tail):
                cases.append((f'cursor {back:,} rows back', tail[-back - 1].id))
        for name, cursor in cases:
            for label, extra in (('alone', None), ('submission == A', common)):
                cond = Attempt.id > cursor
                if extra is not None:
                    cond = cond & (Attempt.submission == extra)
                before, after, same = both(db, Attempt.where(cond).oldest(1000))
                rows.append([name, label, fmt_s(before), fmt_s(after), same])
        for name, cond in (
            ('rare submission, no bound on the key', Attempt.submission == rare),
            (
                'rare submission, cursor at the active chunk',
                (Attempt.id > tail[0].id) & (Attempt.submission == rare),
            ),
        ):
            before, after, same = both(db, Attempt.where(cond).oldest(1000))
            rows.append([name, '', fmt_s(before), fmt_s(after), same])
        active_rows = len(tail)
    sections = [
        ('Question', QUESTION),
        (
            'Method',
            METHOD + f'\n\nThe store: {total:,} rows in {chunks} chunks; the active chunk holds '
            f'{active_rows:,}. The walk is taken in a chunk where fewer than {WALK_ROWS:,} rows '
            'lie past the bound.',
        ),
        (
            'Results',
            md_table(['Read', 'Condition', 'Index (0.1.0a2)', 'Key walk (now)', 'Same rows'], rows),
        ),
        ('Conclusion', CONCLUSION),
    ]
    print(write_result(__file__, 'E38: a read after a key, walking the key', sections))


QUESTION = """
A reader that follows a table by cursor and also asks for one value of an indexed column waits
on SQLite, which takes the column's index and sorts every row of that value in the chunk, even
when nothing follows the cursor. Does walking the key's own index, chosen per chunk by how many
rows lie past the bound, bring that poll down to the cost of a poll without the equality, and
does a read the column's index serves better keep it?
"""

METHOD = __doc__.split('\n\n', 1)[1].split('Usage:')[0].strip()

CONCLUSION = """
Yes. The idle poll with `submission == A` took 1.05 ms as `0.1.0a2` planned it, SQLite taking
the column's index and sorting every row of A in the active chunk to find none after the cursor;
walking the key it takes 120 µs, against 98 µs for the same poll without the equality. A reader
catching up gains while the rows past the cursor are few (1,000 back: 2.66 ms to 1.68 ms; 4,000
back: 4.25 ms to 3.29 ms) and is unchanged further back, where more than 4,096 rows lie past the
cursor and SQLite picks (20,000: 4.39 ms against 4.47 ms, within noise).

The reads the column's index serves better keep it: the rare submission with no bound on the key
is never walked (10.39 ms against 10.28 ms), and after a cursor at the start of the active chunk,
where more than 4,096 rows lie past the bound, SQLite still picks (1.46 ms against 1.56 ms, the
cost of the probe). Every read returned the same rows in the same order on both routes.

The rule: a read with an order on the key, a limit, a bound on the key at the side it starts from
and another condition walks the key's index in a chunk where a probe of the key's index counts
fewer than 4,096 rows past the bound; in every other chunk, and for every other read, SQLite
picks as before. The probe reads at most 4,096 entries of the key's index; where it finds too many
rows its cost is what a read pays for nothing, about 0.1 ms in the figures above.
"""

if __name__ == '__main__':
    main()
