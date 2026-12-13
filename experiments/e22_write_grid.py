# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""E22: what the write grid's bulk calls and the transaction block save.

Three parts, on the library itself (`hypersqlite.Store`), at each chunk size in `E22_SIZES`:

1. Many keys: 64 `set` calls against one `set_many` over the same 64 keys, with the keys in the
   active chunk, in one sealed chunk, and split across two sealed chunks.
2. Delete against set: one row by key in a sealed chunk, `delete` against `set`. A delete
   recounts the chunk's rows under the index lock; a set does not.
3. Ordinary tables: ten `set` calls on an ordinary table, each its own transaction, against the
   same ten calls in one `transaction()` block, and against one `set_many`.

Usage: `e22_write_grid.py` runs every part and writes `experiments/e22_write_grid.md`.
"""

import os
import random
import statistics
import tempfile
import time
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from _common import fmt_s, md_table, scratch, write_result

from hypersqlite import Col, Hyper, Indexed, Key, Stat, Store, Table

SIZES = [int(n) for n in os.environ.get('E22_SIZES', '10000,100000').split(',')]
RUNS = int(os.environ.get('E22_RUNS', '9'))
CALLS = int(os.environ.get('E22_CALLS', '200'))
KEYS = 64
NODES = 100
SEALED = 3
START = datetime(2026, 1, 5, 0, 0, tzinfo=UTC)
STATUSES = ['completed', 'failed', 'running', 'queued']
OWNERS = ['ada', 'grace', 'alan']


class Ev(Hyper, rotate='* * * * *', grace='0s'):
    owner: Stat[str]
    status: Stat[str, Indexed]
    n: Col[int]
    duration: Col[float]


class Node(Table):
    name: Key[str]
    rack: Col[str]
    cores: Col[int]


class Clock:
    def __init__(self) -> None:
        self.now = START

    def __call__(self) -> datetime:
        return self.now


def insert(db: Store, rng: random.Random, i: int, k: int) -> None:
    for start in range(0, k, 10_000):
        db.insert_many(
            [
                Ev(
                    owner=rng.choice(OWNERS),
                    status=rng.choices(STATUSES, [80, 10, 6, 4])[0],
                    n=i,
                    duration=round(rng.uniform(1, 600), 1),
                )
                for _ in range(min(10_000, k - start))
            ]
        )


def build(folder: Path, rows: int) -> Store:
    """Three sealed chunks of `rows` rows with fresh replicas, an active chunk of `rows` rows,
    and an ordinary table of a hundred rows."""
    clock = Clock()
    rng = random.Random(rows)
    db = Store(folder / 'site', Ev, Node, clock=clock)
    site = db.engine.site
    for i in range(SEALED):
        clock.now = START + timedelta(minutes=i, seconds=1)
        insert(db, rng, i, rows)
    clock.now = START + timedelta(minutes=SEALED, seconds=1)
    site.rotate('ev')
    site.seal_due('ev')
    for ref in site.plan('ev').chunks:
        if ref.state == 'sealed':
            site.refresh('ev', ref.id)
    insert(db, rng, SEALED, rows)
    db.insert_many([Node(name=f'n{i:03d}', rack=f'r{i % 8}', cores=32) for i in range(NODES)])
    states = sorted(ref.state for ref in site.plan('ev').chunks)
    assert states == ['active', *['sealed'] * SEALED], states
    return db


def keys_of(db: Store, i: int) -> list[Any]:
    """The keys in chunk `i` (the rows inserted with n = i), shuffled the same way each run."""
    keys = [row.id for row in db.all(Ev.where(Ev.n == i))]
    random.Random(i).shuffle(keys)
    return keys


def runs(fn: Callable[[int], object], count: int) -> list[float]:
    times = []
    for r in range(count):
        started = time.perf_counter()
        fn(r)
        times.append(time.perf_counter() - started)
    return times


def p99(times: list[float]) -> float:
    return sorted(times)[max(0, round(len(times) * 0.99) - 1)]


# -------------------------------------------------------------- part 1: many keys


def many_keys(db: Store, rows: int) -> list[list[str]]:
    cases = {
        'active chunk': keys_of(db, SEALED)[:KEYS],
        'one sealed chunk': keys_of(db, 0)[:KEYS],
        'two sealed chunks': keys_of(db, 0)[KEYS : KEYS + KEYS // 2] + keys_of(db, 1)[: KEYS // 2],
    }
    out = []
    for case, keys in cases.items():
        one: list[float] = []
        bulk: list[float] = []
        for r in range(RUNS):  # alternate, so drift falls on both ways alike
            value = f's{r}'
            started = time.perf_counter()
            for key in keys:
                db.set(Ev, key, status=value)
            one.append(time.perf_counter() - started)
            value = f'b{r}'
            started = time.perf_counter()
            report = db.set_many(Ev, {key: {'status': value} for key in keys})
            bulk.append(time.perf_counter() - started)
            assert report.rows == KEYS and report.complete, report
        a, b = statistics.median(one), statistics.median(bulk)
        out.append([f'{rows:,}', case, fmt_s(a), fmt_s(b), fmt_s(b / KEYS), f'{a / b:.1f}×'])
    return out


# ---------------------------------------------------------- part 2: delete and set


def delete_and_set(db: Store, rows: int) -> list[list[str]]:
    keys = keys_of(db, 2)
    assert len(keys) >= 2 * CALLS
    sets = runs(lambda r: db.set(Ev, keys[r], status=f'x{r}'), CALLS)
    deletes = runs(lambda r: db.delete(Ev, keys[CALLS + r]), CALLS)
    site = db.engine.site
    ref = next(ref for ref in site.plan('ev').chunks if ref.state == 'sealed' and ref.rows)
    left = db.all(Ev.where(Ev.n == 2))
    assert len(left) == rows - CALLS, len(left)
    chunk_rows = sorted(r.rows for r in site.plan('ev').chunks if r.state == 'sealed')
    assert rows - CALLS in chunk_rows, (chunk_rows, ref)
    return [
        [f'{rows:,}', 'set', fmt_s(statistics.median(sets)), fmt_s(p99(sets))],
        [f'{rows:,}', 'delete', fmt_s(statistics.median(deletes)), fmt_s(p99(deletes))],
    ]


# ---------------------------------------------------------- part 3: ordinary tables


def ordinary(db: Store, rows: int) -> list[list[str]]:
    names = [f'n{i:03d}' for i in range(10)]

    def calls(r: int) -> None:
        for name in names:
            db.set(Node, name, cores=r)

    def block(r: int) -> None:
        with db.transaction() as tx:
            for name in names:
                tx.set(Node, name, cores=r)

    def bulk(r: int) -> None:
        db.set_many(Node, {name: {'cores': r} for name in names})

    out = []
    for way, fn in (
        ('ten calls', calls),
        ('one block of ten calls', block),
        ('one set_many', bulk),
    ):
        times = runs(fn, CALLS)
        out.append([f'{rows:,}', way, fmt_s(statistics.median(times)), fmt_s(p99(times))])
    return out


# ------------------------------------------------------------------------- report


def main() -> None:
    parts: dict[str, list[list[str]]] = {'many': [], 'delete': [], 'ordinary': []}
    for rows in SIZES:
        with tempfile.TemporaryDirectory(dir=scratch('e22')) as folder:
            db = build(Path(folder), rows)
            try:
                parts['many'] += many_keys(db, rows)
                parts['delete'] += delete_and_set(db, rows)
                parts['ordinary'] += ordinary(db, rows)
            finally:
                db.close()
        print(f'{rows:,} rows a chunk: done')
    sections = [
        ('Question', QUESTION),
        ('Method', METHOD.format(sizes=', '.join(f'{n:,}' for n in SIZES), runs=RUNS, calls=CALLS)),
        (
            'Results: 64 keys',
            md_table(
                ('Rows a chunk', 'Keys in', '64 set calls', 'One set_many', 'A row', 'Saved'),
                parts['many'],
            ),
        ),
        (
            'Results: one row in a sealed chunk',
            md_table(('Rows a chunk', 'Call', 'Median', 'p99'), parts['delete']),
        ),
        (
            'Results: ten ordinary-table writes',
            md_table(('Rows a chunk', 'Way', 'Median', 'p99'), parts['ordinary']),
        ),
        ('Reading', READING),
    ]
    path = write_result(__file__, 'E22: the write grid and the transaction block', sections)
    print(path.read_text())


QUESTION = """
What do the bulk calls save over a loop of one-row calls? For 64 keys: `set_many` against 64
`set` calls, with the keys in the active chunk, in one sealed chunk and across two. What does a
`delete` in a sealed chunk cost against a `set` there, now that it recounts the chunk's rows?
And for ordinary tables, what does one `transaction()` block save over ten separate writes?
"""

METHOD = """
A store with three sealed chunks of n rows each, all with fresh Parquet replicas, an active
chunk of n rows, and an ordinary table of a hundred rows; n is {sizes}. Index and chunk files
are in WAL mode at SQLite's default `synchronous`.

- 64 keys: the same 64 keys each run, set to a new status value. The 64 calls and the one
  `set_many` alternate, {runs} runs each, and the median is reported. "Two sealed chunks" is 32
  keys in each.
- One row: {calls} `set` calls, then {calls} `delete` calls, each on a different key in the
  same sealed chunk, timed one by one.
- Ordinary table: ten rows set to a new value, {calls} times for each way.
"""

READING = """
**Bulk calls save an order of magnitude, wherever the keys are.** One `set_many` over 64 keys
took 1.1 to 2.1 ms against 12 to 28 ms for 64 `set` calls: 11 to 18 times less. A row costs 18
µs in the active chunk, 22 to 24 µs in one sealed chunk and about 30 µs across two. A `set`
pays for one find, one transaction and, in a sealed chunk, one claim and release in index.db.
`set_many` pays for these once per chunk, so two sealed chunks cost about one more cycle (0.5
ms) than one. Chunk size barely matters: from 10,000 to 100,000 rows, the cost did not rise.

**A delete in a sealed chunk costs a recount.** At 10,000 rows a chunk, a `delete` costs 444
µs and a `set` 415 µs. At 100,000 rows, the delete costs 682 µs and the set 406 µs. The
difference is the `count(*)` that sets the tracking row's count of rows, about 2.8 ns a row,
and it runs under index.db's write lock, so other writers wait for it too. That is 0.3 ms at
100,000 rows, and it would be about 3 ms on a million-row chunk. Taking the deleted count from
the tracking row would be constant, but a crash between the chunk's commit and the release
would leave the count wrong, with nothing to correct it. The recount is always right, so it
stays.

**For ordinary tables, the block is for atomicity, not speed.** Ten `set` calls in one block
took 355 to 375 µs, against 439 to 461 µs as ten separate calls: about a fifth less. In WAL
mode a commit is cheap, and most of a call's cost is the call itself: finding the row, checking
the scope, and building the row that comes back. In a block, each call also runs in its own
savepoint, so that a failed call leaves nothing behind. One `set_many` over the same ten rows
took 88 to 90 µs, five times less than either.

**What to write.** Many keys to one model: `set_many` or `delete_many`. Writes that must land
together: a block. The block saves a little time, but what it is for is that its writes all
land or none do.
"""


if __name__ == '__main__':
    main()
