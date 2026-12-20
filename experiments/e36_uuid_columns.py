# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""E36: what a uuid7 `Stat` column buys at 10^3 and 10^4 chunks: reads by it, and an insert
that skips the rows whose value the table already holds (`insert_many(rows, unless=...)`).

One table rotated each minute, 100 rows a chunk, with two `Stat[UUID, Indexed]` columns:
`uid`, made by another store a few seconds before the row arrives (up to `E36_UID_LAG`), and
`task`, made when the work was first asked for, up to `E36_TASK_LAG` before. So each chunk's
bounds on `uid` hold a narrow run of values, and on `task` a wide one.

Reads (`db.all`), counted in chunks the plan reads, cold and warm, the same rows asked of the
DuckDB route (from the chunks' replicas): `==`, `isin` of ten values in one chunk and of ten
spread over the table, `>` of the newest 1%, `between` ten minutes, `<=` the oldest 1%.

Inserts of 1,000 rows (`E36_BATCH`): all new, without `unless` and with it; all present, made
from the rows of the newest ten chunks (a batch sent again) and from rows anywhere in the table.
Counted in chunks read for the lookup (ChunkRef.read), and timed around the call.

Usage: `uv run python experiments/e36_uuid_columns.py`. `E36_CHECKPOINTS` (1000,10000),
`E36_ROWS` (100 a chunk), `E36_REPS` (5). `E36_REPORT=1` rewrites the result from saved numbers.
"""

import json
import os
import random
import shutil
import sys
import time
import uuid
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parent))

from _common import fmt_s, md_table, scratch, write_result  # noqa: E402

from hypersqlite import Col, Hyper, Indexed, Stat, Store  # noqa: E402
from hypersqlite.ids import new_id  # noqa: E402
from hypersqlite.site import ChunkRef  # noqa: E402

CHECKPOINTS = [int(n) for n in os.environ.get('E36_CHECKPOINTS', '1000,10000').split(',')]
ROWS = int(os.environ.get('E36_ROWS', '100'))
BATCH = int(os.environ.get('E36_BATCH', '1000'))
REPS = int(os.environ.get('E36_REPS', '5'))
UID_LAG = float(os.environ.get('E36_UID_LAG', '30'))
TASK_LAG = float(os.environ.get('E36_TASK_LAG', '3600'))
WORK = scratch('e36')
START = datetime(2026, 1, 5, 0, 0, tzinfo=UTC)


class Attempt(Hyper, rotate='* * * * *', grace='0s', id_tolerance='1d'):
    uid: Stat[uuid.UUID, Indexed]
    task: Stat[uuid.UUID, Indexed]
    n: Col[int]


class Clock:
    def __init__(self) -> None:
        self.now = START

    def __call__(self) -> datetime:
        return self.now


class Reads:
    """Counts chunk files opened for reading outside a query plan (the lookup of `unless`)."""

    def __init__(self) -> None:
        self.count = 0
        real = ChunkRef.read

        def counted(chunk: ChunkRef) -> Any:
            self.count += 1
            return real(chunk)

        ChunkRef.read = counted  # type: ignore[method-assign]


def made_at(at: datetime, lag: float, rng: random.Random) -> uuid.UUID:
    return new_id(at - timedelta(seconds=rng.uniform(0, lag)))


def chunk_rows(minute: int, rng: random.Random) -> list[Attempt]:
    at = START + timedelta(minutes=minute, seconds=1)
    return [
        Attempt(uid=made_at(at, UID_LAG, rng), task=made_at(at, TASK_LAG, rng), n=minute)
        for _ in range(ROWS)
    ]


def chunks_read(db: Store, query: Any) -> int:
    plan = db.plan(query)
    return len(plan.fragments) + plan.duck_chunks


def timed_read(db: Store, query: Any) -> dict[str, Any]:
    t0 = time.perf_counter()
    got = db.all(query)
    cold = time.perf_counter() - t0
    warm = []
    for _ in range(REPS):
        t0 = time.perf_counter()
        db.all(query)
        warm.append(time.perf_counter() - t0)
    duck = db.all(query, engine='duckdb')
    same = sorted(r.id for r in got) == sorted(r.id for r in duck)
    return {
        'rows': len(got),
        'chunks': chunks_read(db, query),
        'cold': cold,
        'warm': sorted(warm)[len(warm) // 2],
        'duckdb same': same,
    }


def measure_reads(db: Store, made: dict[int, list[Attempt]], n_chunks: int) -> list[dict]:
    rng = random.Random(n_chunks)
    mid = made[n_chunks // 2]
    everywhere = [rng.choice(made[rng.randrange(n_chunks)]) for _ in range(10)]
    all_uids = sorted(r.uid for rows in made.values() for r in rows)
    newest, oldest = all_uids[-len(all_uids) // 100], all_uids[len(all_uids) // 100]
    window = [r.uid for m in range(n_chunks // 2, n_chunks // 2 + 10) for r in made[m]]
    cases = [
        ('uid ==', Attempt.where(Attempt.uid == mid[7].uid)),
        ('uid isin, 10 in one chunk', Attempt.where(Attempt.uid.isin([r.uid for r in mid[:10]]))),
        ('uid isin, 10 spread', Attempt.where(Attempt.uid.isin([r.uid for r in everywhere]))),
        ('uid > newest 1%', Attempt.where(Attempt.uid > newest)),
        ('uid between 10 min', Attempt.where(Attempt.uid.between(min(window), max(window)))),
        ('uid <= oldest 1%', Attempt.where(Attempt.uid <= oldest)),
        ('task ==', Attempt.where(Attempt.task == mid[7].task)),
        (
            'task isin, 10 in one chunk',
            Attempt.where(Attempt.task.isin([r.task for r in mid[:10]])),
        ),
    ]
    out = []
    for label, query in cases:
        found = {'read': label, **timed_read(db, query)}
        print(n_chunks, found, flush=True)
        out.append(found)
    return out


def measure_inserts(
    db: Store, clock: Clock, made: dict[int, list[Attempt]], n_chunks: int, reads: Reads
) -> list[dict]:
    rng = random.Random(-n_chunks)
    now = START + timedelta(minutes=n_chunks, seconds=2)

    def fresh() -> list[Attempt]:
        clock.now = now
        return [
            Attempt(uid=made_at(now, UID_LAG, rng), task=made_at(now, TASK_LAG, rng), n=-1)
            for _ in range(BATCH)
        ]

    recent = [r for m in range(n_chunks - 10, n_chunks) for r in made[m]][:BATCH]
    anywhere = [rng.choice(made[rng.randrange(n_chunks)]) for _ in range(BATCH)]

    def again(rows: list[Attempt]) -> list[Attempt]:
        return [Attempt(uid=r.uid, task=r.task, n=r.n) for r in rows]

    cases = [
        ('all new, no unless', fresh, None, BATCH),
        ('all new, unless=uid', fresh, Attempt.uid, BATCH),
        ('all present, the newest 10 chunks', lambda: again(recent), Attempt.uid, 0),
        ('all present, anywhere', lambda: again(anywhere), Attempt.uid, 0),
    ]
    out = []
    for label, rows_of, unless, expect in cases:
        times, opened = [], []
        for _ in range(REPS):
            rows = rows_of()
            before = reads.count
            t0 = time.perf_counter()
            written = (
                db.insert_many(rows) if unless is None else db.insert_many(rows, unless=unless)
            )
            times.append(time.perf_counter() - t0)
            opened.append(reads.count - before)
            assert len(written) == expect, (label, len(written))
        found = {
            'insert': label,
            'median': sorted(times)[len(times) // 2],
            'first': times[0],
            'rows/s': BATCH / sorted(times)[len(times) // 2],
            'chunks read': max(opened),
        }
        print(n_chunks, found, flush=True)
        out.append(found)
    return out


def run() -> list[dict]:
    if WORK.exists():
        shutil.rmtree(WORK)
    clock = Clock()
    db = Store(WORK / 'site', Attempt, clock=clock)
    site = db.engine.site
    reads = Reads()
    rng = random.Random(36)
    made: dict[int, list[Attempt]] = {}
    results = []
    minute = 0
    t0 = time.perf_counter()
    for checkpoint in CHECKPOINTS:
        while minute < checkpoint:
            clock.now = START + timedelta(minutes=minute, seconds=1)
            made[minute] = db.insert_many(chunk_rows(minute, rng))
            minute += 1
            if minute % 1000 == 0:
                site.seal_due('attempt')
        clock.now = START + timedelta(minutes=minute, seconds=1)
        site.seal_due('attempt')
        db.maintain()  # replicas, for the DuckDB route
        built = time.perf_counter() - t0
        print('built', checkpoint, round(built, 1), flush=True)
        found = {
            'chunks': checkpoint,
            'build seconds': built,
            'reads': measure_reads(db, made, checkpoint),
            'inserts': measure_inserts(db, clock, made, checkpoint, reads),
        }
        results.append(found)
        (WORK.parent / 'e36.json').write_text(json.dumps(results, indent=1, default=str))
        t0 = time.perf_counter()
    db.close()
    return results


def report(results: list[dict]) -> None:
    read_rows, insert_rows = [], []
    for found in results:
        n = f'{found["chunks"]:,}'
        for r in found['reads']:
            read_rows.append(
                (
                    n,
                    r['read'],
                    f'{r["rows"]:,}',
                    f'{r["chunks"]:,}',
                    fmt_s(r['cold']),
                    fmt_s(r['warm']),
                    'yes' if r['duckdb same'] else '**no**',
                )
            )
        for r in found['inserts']:
            insert_rows.append(
                (
                    n,
                    r['insert'],
                    fmt_s(r['first']),
                    fmt_s(r['median']),
                    f'{r["rows/s"]:,.0f}',
                    f'{r["chunks read"]:,}',
                )
            )
    sections = [
        ('Question', QUESTION),
        ('Method', METHOD),
        (
            'Reads by a uuid7 column',
            md_table(
                ('Chunks', 'Read', 'Rows', 'Chunks read', 'Cold', 'Warm', 'DuckDB same rows'),
                read_rows,
            ),
        ),
        (
            'Insert unless present',
            md_table(
                ('Chunks', f'Batch of {BATCH:,}', 'First', 'Median', 'Rows/s', 'Chunks read'),
                insert_rows,
            ),
        ),
        ('Conclusion', CONCLUSION),
    ]
    print(write_result(__file__, 'E36: a uuid7 Stat column, read by and inserted unless', sections))


QUESTION = """
Does a `Stat` column of uuid7 values prune reads by `==`, `isin` and ranges as the key does, and
does the DuckDB route give the same rows? What does `insert_many(rows, unless=column)` cost at
10^3 and 10^4 chunks, for a batch all new and a batch all present, and how many chunks does it
read?
"""

METHOD = __doc__.split('\n\n', 1)[1].split('Usage:')[0].strip()

CONCLUSION = """
- **A uuid7 `Stat` column prunes as the key does, when its values are made near the time their
  rows arrive.** `uid`, made up to 30 s before its row, read 2 chunks for `==` and for `isin` of
  ten values in one chunk (the chunk and the active one), 11 for ten values spread over the
  table, and 11 for a ten-minute `between`, at 10^3 and at 10^4 chunks alike: 1.5 to 3 ms warm at
  10^4. A range reads the chunks its values span: the newest or oldest 1% of 10^4 chunks is 101.
- **A value made long before its row spreads over the chunks of that span.** `task`, made up to
  an hour before, read 59 to 60 one-minute chunks for `==`, and 94 to 115 for ten values of one
  chunk: still flat in the table's size, but the span of the lag, not one chunk. A column whose
  values arrive far apart in time, or are looked up across the whole history, wants `Mapped`
  (E29), which names the chunks that hold a value whatever their span.
- **The DuckDB route gave the same rows for every read.**
- **Insert unless present costs a probe of the active chunk and the chunks whose bounds hold a
  value.** A batch of 1,000 new uids read no sealed chunk and wrote at 86,000 to 91,000 rows/s,
  against 118,000 without `unless`. The same batch sent again, from the newest ten chunks, read
  those ten and wrote nothing in 7 to 8 ms. 1,000 present uids from anywhere in the table read
  a chunk for nearly every value (638 of 10^3 chunks, 949 of 10^4) and took 0.39 s and 0.61 s:
  each value costs the chunk that holds it, never every chunk.
"""


if __name__ == '__main__':
    saved = WORK.parent / 'e36.json'
    if os.environ.get('E36_REPORT') == '1' and saved.exists():
        report(json.loads(saved.read_text()))
    else:
        report(run())
