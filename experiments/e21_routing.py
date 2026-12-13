# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""E21: routing under the thread maximum, and the split plan for windows that reach the live chunk.

E20 found where SQLite chunk partials cross DuckDB over Parquet replicas, with DuckDB at its own
default (one thread per core). The store now caps DuckDB's threads at its `workers`. Two parts,
on the library itself (`hypersqlite.Store`):

1. Crossover: E20's stores (sealed chunks of 1,000, 10,000 and 100,000 rows, an empty active
   chunk), a distributive aggregate over the newest c chunks, c doubling. SQLite on one worker,
   on four (the pool from two chunks), and as the store schedules it (the rows trigger); DuckDB
   with 1 thread, with 4 (the cap) and at its default. From these, the routing rule's two
   numbers under the cap.
2. Split: the same stores with a live chunk holding rows, and a window that reaches it. Today
   such a plan stays on SQLite. Measured against it: the whole query in DuckDB (the live chunk
   snapshotted), and a split plan: the sealed chunks with fresh replicas as one DuckDB
   statement of partials, the live chunk as SQLite partials, combined.
3. Built: the split as the planner now builds it, on the same stores, at the default rule: the
   store's own plan against SQLite, beside part 2's split by hand.

Usage: `e21_routing.py crossover`, `e21_routing.py split`, `e21_routing.py built`,
`e21_routing.py report`.
Each part keeps its numbers in `$HYPERSQLITE_SCRATCH/e21/<part>.json`; `report` writes the md.
"""

import json
import os
import random
import statistics
import sys
import tempfile
import time
from collections.abc import Callable
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from _common import md_table, scratch, write_result

import hypersqlite as hs
from hypersqlite import Col, Hyper, Indexed, Stat, Store, avg, count, id_floor
from hypersqlite.chunk import chunk_path
from hypersqlite.duck import DuckSession
from hypersqlite.execute import Executor, Fragment
from hypersqlite.store import DUCK_ROWS, DUCK_ROWS_PER_CHUNK

RUNS = int(os.environ.get('E21_RUNS', '7'))
SIZES = [
    (int(r), int(c))
    for r, c in (
        pair.split('x')
        for pair in os.environ.get('E21_SIZES', '1000x512,10000x128,100000x32').split(',')
    )
]
CAP = 4
CORES = os.cpu_count() or 1
START = datetime(2026, 1, 5, 0, 0, tzinfo=UTC)
STATUSES = ['completed', 'failed', 'running', 'queued']
OWNERS = ['ada', 'grace', 'alan']
E20_RULE = (250_000, 4_000)


class Ev(Hyper, rotate='* * * * *', grace='0s'):
    owner: Stat[str]
    status: Stat[str, Indexed]
    n: Col[int]
    duration: Col[float]


class Clock:
    def __init__(self) -> None:
        self.now = START

    def __call__(self) -> datetime:
        return self.now


def data() -> Path:
    return scratch('e21')


def save(part: str, value: Any) -> None:
    (data() / f'{part}.json').write_text(json.dumps(value, indent=1))


def load(part: str) -> Any:
    path = data() / f'{part}.json'
    return json.loads(path.read_text()) if path.exists() else None


def make_rows(rng: random.Random, i: int, k: int) -> list[Ev]:
    return [
        Ev(
            owner=rng.choice(OWNERS),
            status=rng.choices(STATUSES, [80, 10, 6, 4])[0],
            n=i,
            duration=round(rng.uniform(1, 600), 1),
        )
        for _ in range(k)
    ]


def insert(db: Store, rng: random.Random, i: int, k: int) -> None:
    for start in range(0, k, 10_000):
        db.insert_many(make_rows(rng, i, min(10_000, k - start)))


def build(folder: Path, rows_per_chunk: int, chunks: int, live_rows: int) -> tuple[Store, Clock]:
    """`chunks` sealed chunks of `rows_per_chunk` rows with fresh replicas, one minute apart,
    and an active chunk of `live_rows` rows."""
    clock = Clock()
    rng = random.Random(rows_per_chunk)
    db = Store(folder / 'site', Ev, clock=clock, duck_rows=None)
    site = db.engine.site
    for i in range(chunks):
        clock.now = START + timedelta(minutes=i, seconds=1)
        insert(db, rng, i, rows_per_chunk)
    clock.now = START + timedelta(minutes=chunks, seconds=1)
    site.rotate('ev')
    site.seal_due('ev')
    for ref in site.plan('ev').chunks:
        if ref.state == 'sealed':
            site.refresh('ev', ref.id)
    insert(db, rng, chunks, live_rows)
    return db, clock


def window(chunks_total: int, c: int) -> Any:
    """The newest c sealed chunks, and the active one."""
    return Ev.id >= id_floor(START + timedelta(minutes=chunks_total - c))


def query(chunks_total: int, c: int) -> Any:
    return (
        Ev.where(window(chunks_total, c))
        .group(Ev.status)
        .agg(n=count(), total=hs.sum(Ev.duration), mean=avg(Ev.duration))
    )


def doubling(top: int) -> list[int]:
    out, c = [], 1
    while c < top:
        out.append(c)
        c *= 2
    return [*out, top]


def timed_median(fn: Callable[[], object]) -> float:
    fn()  # warm: connections opened
    samples = []
    for _ in range(RUNS):
        start = time.perf_counter()
        fn()
        samples.append(time.perf_counter() - start)
    return statistics.median(samples)


def counts(rows: list[Any]) -> list[tuple[str, int]]:
    return sorted((r['status'], r['n']) for r in rows)


def using(db: Store, workers: int, parallel_rows: int) -> None:
    db.executor.close()
    db.executor = Executor(workers, parallel_rows=parallel_rows)


# ---------------------------------------------------------------- part 1: crossover


def crossover() -> None:
    found = []
    for rows_per_chunk, total in SIZES:
        folder = Path(tempfile.mkdtemp(prefix=f'cross-{rows_per_chunk}-', dir=data()))
        db, _ = build(folder, rows_per_chunk, total, 0)
        try:
            for c in doubling(total):
                q = query(total, c)
                want = counts(db.all(q, engine='sqlite'))
                assert sum_n(want) == c * rows_per_chunk
                assert counts(db.all(q, engine='duckdb')) == want
                row: dict[str, Any] = {'rows_per_chunk': rows_per_chunk, 'chunks': c}
                row['rows'] = c * rows_per_chunk
                for name, workers, trigger in (
                    ('sqlite_1', 1, 1),
                    ('sqlite_4', CAP, 0),
                    ('sqlite_store', CAP, 10_000),
                ):
                    using(db, workers, trigger)
                    row[name] = timed_median(lambda q=q, d=db: d.all(q, engine='sqlite'))
                for name, threads in (('duck_1', 1), ('duck_4', CAP), ('duck_default', CORES)):
                    using(db, threads, 10_000)
                    row[name] = timed_median(lambda q=q, d=db: d.all(q, engine='duckdb'))
                found.append(row)
                print(json.dumps(row), flush=True)
                save('crossover', found)
        finally:
            db.close()
    save('crossover', found)


def sum_n(pairs: list[tuple[str, int]]) -> int:
    return sum(n for _, n in pairs)


# ---------------------------------------------------------------- part 2: the split plan

SQLITE_PARTIAL = (
    'SELECT status, count(*), sum(duration), count(duration) FROM ev WHERE id >= ? GROUP BY status'
)
DUCK_PARTIAL = 'SELECT status, count(*), sum(duration), count(duration) FROM ev GROUP BY status'


def combine(parts: list[tuple]) -> list[dict[str, Any]]:
    merged: dict[str, list[float]] = {}
    for status, n, total, nonnull in parts:
        acc = merged.setdefault(status, [0, 0.0, 0])
        acc[0] += n
        acc[1] += total or 0.0
        acc[2] += nonnull
    return [
        {'status': s, 'n': a[0], 'total': a[1], 'mean': a[1] / a[2] if a[2] else None}
        for s, a in sorted(merged.items())
    ]


def split_run(db: Store, chunks_total: int, c: int) -> tuple[list[dict[str, Any]], float, float]:
    """The split plan, by hand: (rows, DuckDB part seconds, SQLite part seconds)."""
    site = db.engine.site
    pred = window(chunks_total, c).pred
    floor = id_floor(START + timedelta(minutes=chunks_total - c)).bytes
    plan = site.plan('ev', pred)
    fresh = [ref for ref in plan.chunks if ref.fresh]
    rest = [ref for ref in plan.chunks if not ref.fresh]
    start = time.perf_counter()
    parts: list[tuple] = []
    if fresh:
        with DuckSession(site, [replace(plan, chunks=fresh)], threads=db.executor.workers) as s:
            parts += s.execute(DUCK_PARTIAL).fetchall()
    middle = time.perf_counter()
    frags = [
        Fragment(ref.id, chunk_path(site.path, 'ev', ref.id), SQLITE_PARTIAL, (floor,))
        for ref in rest
    ]
    for rows in db.executor.partials(frags):
        parts += rows
    end = time.perf_counter()
    return combine(parts), middle - start, end - middle


def split() -> None:
    found = []
    for rows_per_chunk, total in SIZES:
        folder = Path(tempfile.mkdtemp(prefix=f'split-{rows_per_chunk}-', dir=data()))
        live = rows_per_chunk
        db, _ = build(folder, rows_per_chunk, total, live)
        using(db, CAP, 10_000)
        try:
            for c in doubling(total):
                q = query(total, c)
                want = counts(db.all(q))
                assert sum_n(want) == c * rows_per_chunk + live
                got, _, _ = split_run(db, total, c)
                assert [(r['status'], r['n']) for r in got] == want
                assert counts(db.all(q, engine='duckdb')) == want
                row: dict[str, Any] = {
                    'rows_per_chunk': rows_per_chunk,
                    'chunks': c,
                    'live_rows': live,
                    'rows': c * rows_per_chunk + live,
                    'sqlite': timed_median(lambda q=q, d=db: d.all(q)),
                    'duck_whole': timed_median(lambda q=q, d=db: d.all(q, engine='duckdb')),
                    'split': timed_median(lambda t=total, c=c, d=db: split_run(d, t, c)),
                }
                parts = [split_run(db, total, c)[1:] for _ in range(RUNS)]
                row['split_duck'] = statistics.median(p[0] for p in parts)
                row['split_sqlite'] = statistics.median(p[1] for p in parts)
                found.append(row)
                print(json.dumps(row), flush=True)
                save('split', found)
        finally:
            db.close()
    save('split', found)


# ---------------------------------------------------------------- part 3: the split as built


def built() -> None:
    found = []
    for rows_per_chunk, total in SIZES:
        folder = Path(tempfile.mkdtemp(prefix=f'built-{rows_per_chunk}-', dir=data()))
        live = rows_per_chunk
        db, _ = build(folder, rows_per_chunk, total, live)
        using(db, CAP, 10_000)
        db.duck_rows, db.duck_rows_per_chunk = DUCK_ROWS, DUCK_ROWS_PER_CHUNK
        try:
            for c in doubling(total):
                q = query(total, c)
                want = counts(db.all(q, engine='sqlite'))
                planned = db.plan(q)
                assert counts(planned.run()) == want
                row: dict[str, Any] = {
                    'rows_per_chunk': rows_per_chunk,
                    'chunks': c,
                    'rows': c * rows_per_chunk + live,
                    'route': planned.route,
                    'sqlite': timed_median(lambda q=q, d=db: d.all(q, engine='sqlite')),
                    'store': timed_median(lambda q=q, d=db: d.all(q)),
                }
                found.append(row)
                print(json.dumps(row), flush=True)
                save('built', found)
        finally:
            db.close()
    save('built', found)


# ---------------------------------------------------------------- report


def ms(seconds: float) -> str:
    return f'{seconds * 1e3:.1f}'


def solve(a: list[list[float]], b: list[float]) -> list[float]:
    """Gaussian elimination for a small square system."""
    n = len(b)
    m = [row[:] + [b[i]] for i, row in enumerate(a)]
    for col in range(n):
        pivot = max(range(col, n), key=lambda r: abs(m[r][col]))
        m[col], m[pivot] = m[pivot], m[col]
        for r in range(n):
            if r != col:
                f = m[r][col] / m[col][col]
                m[r] = [x - f * y for x, y in zip(m[r], m[col], strict=True)]
    return [m[i][n] / m[i][i] for i in range(n)]


def fit_duck(found: list[dict[str, Any]], name: str) -> tuple[float, float, float]:
    """Least squares: seconds = start + per_row * rows + per_file * chunks."""
    xs = [(1.0, float(r['rows']), float(r['chunks'])) for r in found]
    ys = [r[name] for r in found]
    ata = [[sum(x[i] * x[j] for x in xs) for j in range(3)] for i in range(3)]
    aty = [sum(x[i] * y for x, y in zip(xs, ys, strict=True)) for i in range(3)]
    start, per_row, per_file = solve(ata, aty)
    return start, per_row, per_file


def rule_picks(found: list[dict[str, Any]], rule: tuple[float, float]) -> tuple[int, float, float]:
    """For a rule (rows over base + per_chunk x chunks: DuckDB), against the store's SQLite
    schedule and capped DuckDB: how often it picks the slower route (by more than 5%), the
    worst time lost, and the time lost over every point."""
    misses, worst, total = 0, 0.0, 0.0
    for r in found:
        duck = r['rows'] > rule[0] + rule[1] * r['chunks']
        picked = r['duck_4'] if duck else r['sqlite_store']
        best = min(r['duck_4'], r['sqlite_store'])
        total += picked - best
        worst = max(worst, picked - best)
        if picked > best * 1.05:
            misses += 1
    return misses, worst, total


def best_rule(found: list[dict[str, Any]]) -> tuple[float, float]:
    """The rule of the ruled form that loses least time over the points (a grid search)."""
    grid = [(a, b) for a in range(0, 600_001, 10_000) for b in range(-2_000, 8_001, 200)]
    return min(grid, key=lambda rule: (rule_picks(found, rule)[2], abs(rule[1])))


def bound_rows(before: list[dict[str, Any]], after: list[dict[str, Any]]) -> list[tuple]:
    """SQLite times past the connection bound, before and after the executor's fix."""
    old = {(r['rows_per_chunk'], r['chunks']): r for r in before}
    return [
        (
            f'{r["rows_per_chunk"]:,}',
            r['chunks'],
            ms(old[key]['sqlite_1']),
            ms(r['sqlite_1']),
            ms(old[key]['sqlite_4']),
            ms(r['sqlite_4']),
        )
        for r in after
        if (key := (r['rows_per_chunk'], r['chunks'])) in old
        and r['rows_per_chunk'] <= 10_000
        and r['chunks'] >= 32
    ]


def report() -> None:
    cross, splits, made = load('crossover'), load('split'), load('built') or []
    duck = {name: fit_duck(cross, name) for name in ('duck_1', 'duck_4', 'duck_default')}
    pooled = [
        r['sqlite_store'] / r['rows']
        for r in cross
        if r['chunks'] >= 2 and r['rows_per_chunk'] >= 10_000
    ]
    per_row = statistics.median(pooled)
    start, d_row, d_file = duck['duck_4']
    base = start / (per_row - d_row)
    per_chunk = d_file / (per_row - d_row)
    proposed = (round(base, -4), round(per_chunk, -2))
    cross_rows = [
        (
            f'{r["rows_per_chunk"]:,}',
            r['chunks'],
            f'{r["rows"]:,}',
            ms(r['sqlite_1']),
            ms(r['sqlite_4']),
            ms(r['sqlite_store']),
            ms(r['duck_1']),
            ms(r['duck_4']),
            ms(r['duck_default']),
        )
        for r in cross
    ]
    fit_rows = [
        (name, f'{s * 1e3:.1f} ms', f'{pr * 1e9:.1f} ns', f'{pf * 1e3:.2f} ms')
        for name, (s, pr, pf) in duck.items()
    ]
    rules = [
        (
            label,
            f'{b:,.0f} {"-" if c < 0 else "+"} {abs(c):,.0f} x chunks',
            *rule_picks(cross, (b, c)),
        )
        for label, (b, c) in (
            ('E20 (DuckDB at its default)', E20_RULE),
            ('the cost model under the cap', proposed),
            ('the least loss in the grid', best_rule(cross)),
            ('the default set from this', (DUCK_ROWS, DUCK_ROWS_PER_CHUNK)),
        )
    ]
    thrash = load('crossover-thrash')
    split_rows = [
        (
            f'{r["rows_per_chunk"]:,}',
            r['chunks'],
            f'{r["rows"]:,}',
            ms(r['sqlite']),
            ms(r['duck_whole']),
            ms(r['split']),
            ms(r['split_duck']),
            ms(r['split_sqlite']),
            f'{r["sqlite"] / r["split"]:.2f}',
        )
        for r in splits
    ]
    by_hand = {(r['rows_per_chunk'], r['chunks']): r for r in splits}
    built_rows = [
        (
            f'{r["rows_per_chunk"]:,}',
            r['chunks'],
            f'{r["rows"]:,}',
            r['route'],
            ms(r['sqlite']),
            ms(r['store']),
            ms(by_hand[k]['split']) if (k := (r['rows_per_chunk'], r['chunks'])) in by_hand else '',
            f'{r["sqlite"] / r["store"]:.2f}',
        )
        for r in made
    ]
    sections = [
        (
            'Question',
            "With DuckDB's threads capped at the store's maximum, where does a distributive "
            'aggregate on SQLite chunk partials cross the same query in DuckDB over replicas, '
            "and what are the routing rule's two numbers? And for a window that reaches the "
            'live chunk, which the rule keeps on SQLite: what would a split plan gain (fresh '
            'replicas in DuckDB, the rest as SQLite partials)?',
        ),
        (
            'Method',
            'Stores of '
            + ', '.join(f'{c} sealed chunks of {r:,} rows' for r, c in SIZES)
            + ' (one minute apart, replicas refreshed after sealing); a count, sum and mean of a '
            'REAL column grouped by status over the newest c chunks, c doubling, through '
            f'`hypersqlite.Store`. Crossover: an empty active chunk; SQLite with 1 worker, with '
            f'{CAP} (the pool from two chunks) and as the store schedules it (pool when two or '
            f'more chunks average 10,000 rows); DuckDB with 1 thread, {CAP} (the cap) and its '
            f'default ({CORES}, one per core). Split: the active chunk holds as many rows as a '
            'sealed one and the window reaches it; the store as it plans today (SQLite, the '
            f'rows trigger, {CAP} workers), the whole query in DuckDB (the live chunk '
            f'snapshotted), and a split plan written for this experiment: one DuckDB statement of '
            'partials over the fresh replicas and SQLite partials on the live chunk, combined. '
            f'Median of {RUNS} after one warm-up; every route checked to give the same counts.',
        ),
        (
            'Results: crossover (ms)',
            md_table(
                (
                    'rows a chunk',
                    'chunks',
                    'rows',
                    'SQLite 1',
                    f'SQLite {CAP}',
                    'SQLite, store',
                    'DuckDB 1',
                    f'DuckDB {CAP}',
                    f'DuckDB {CORES}',
                ),
                cross_rows,
            ),
        ),  # fmt: skip
        (
            'Results: DuckDB cost, fitted (start + per row + per file)',
            md_table(('DuckDB', 'start', 'per row', 'per file'), fit_rows)
            + f'\n\nSQLite as the store schedules it, pooled (chunks of 10,000 rows or more, two '
            f'or more chunks): {per_row * 1e9:.0f} ns a row.',
        ),
        (
            'Results: the routing rule',
            md_table(
                (
                    'rule',
                    'DuckDB when rows exceed',
                    'slower picks (>5%)',
                    'worst loss (ms)',
                    'loss over all points (ms)',
                ),
                [(a, b, m, ms(w), ms(t)) for a, b, m, w, t in rules],
            )
            + '\n\nThe grid: the fixed part from 0 to 600,000 by 10,000, the part a chunk from '
            "-2,000 to 8,000 by 200, against the store's SQLite schedule and DuckDB under the cap.",
        ),  # fmt: skip
        (
            'Results: the connection bound (ms)',
            'The first run of this experiment, on the executor of phase 1, and the run above, '
            'after the fix it found. SQLite, one worker and four:\n\n'
            + md_table(
                (
                    'rows a chunk',
                    'chunks',
                    '1, before',
                    '1, after',
                    f'{CAP}, before',
                    f'{CAP}, after',
                ),
                bound_rows(thrash, cross),
            ),
        ),  # fmt: skip
        (
            'Results: a window that reaches the live chunk (ms)',
            md_table(
                (
                    'rows a chunk',
                    'sealed chunks',
                    'rows',
                    'SQLite (today)',
                    'DuckDB whole',
                    'split',
                    'split: DuckDB part',
                    'split: SQLite part',
                    'today / split',
                ),
                split_rows,
            ),
        ),  # fmt: skip
        (
            'Results: the split as built (ms)',
            'The same stores and windows, after the split went into the planner: the store as it '
            f'plans now, at the default rule ({DUCK_ROWS:,} rows, {DUCK_ROWS_PER_CHUNK} a chunk), '
            'against SQLite forced, in the same run, beside the split by hand above:\n\n'
            + md_table(
                (
                    'rows a chunk',
                    'sealed chunks',
                    'rows',
                    'route',
                    'SQLite',
                    'store',
                    'split by hand',
                    'SQLite / store',
                ),
                built_rows,
            ),
        ),  # fmt: skip
        ('Reading', READING),
    ]
    path = write_result(
        __file__, 'E21: routing under the thread maximum, and the split plan', sections
    )
    print(path.read_text())
    print(f'proposed rule: {proposed}')


READING = """
**The cap costs DuckDB little.** At four threads DuckDB costs about 13 ms to start, 5.2 ns a row
and 0.23 ms a file; at its default of ten threads 3.3 ns a row, and on one 18.5 ns. At 3.2M rows
the cap costs 5 ms (36.3 against 31.1 ms). SQLite as the store schedules it, pooled, costs about
55 ns a row, so DuckDB under the cap is still ten times cheaper a row.

**The routing rule's defaults: 250,000 rows, and nothing a chunk.** The cost model (DuckDB's fit
against pooled SQLite) gives 260,000 + 4,600 a chunk, close to E20's 250,000 + 4,000. Both keep
many small chunks on SQLite, where DuckDB is now the faster route: 512 chunks of 1,000 rows take
261 ms on SQLite and 134 ms in DuckDB, and the rule loses 127 ms there. The per-chunk term counts
DuckDB's 0.23 ms a file, but SQLite pays more a chunk once a plan passes the connection bound
(below): a fresh connection and a cold page cache, about 0.5 ms. And the rows trigger keeps small
chunks off the pool. Within the ruled form, the least loss over the 24 points is at
340,000 - 400 a chunk (11 ms lost in all). 250,000 + 0 loses 20 ms, at worst 8.6 ms (32 chunks of
10,000 rows: DuckDB 22.7 ms against SQLite 14.1 ms). It is the simpler rule, and a negative part
a chunk would be fitted to one machine. The defaults are now 250,000 and 0; both stay settings.

**The connection bound, a defect this run found.** Phase 1 bounded each thread's read
connections at 64, least recently used out. A plan over more chunks than that reads them in the
same order every run, so each connection was closed just before its next use and every run
reopened every chunk: 64 chunks of 1,000 rows took 27.1 ms on one worker against 5.0 ms for 32.
Now a schedule holds connections for its first 64 fragments and reads the rest through
connections opened for one read: 10.1 ms at 64 chunks, and nothing held is closed. Past the
bound each further chunk still costs about 0.5 ms, which is why the rule needs no part a chunk.
A larger bound would move that point; each held connection costs two file descriptors.

**As first ruled, the route did not fire on a table that is being written.** A plan with a
live chunk stayed on SQLite, and every plan keeps the table's active chunk: its rows have no
recorded bounds until it seals, so no condition can rule it out. A hyper table always has an
active chunk, so a distributive aggregate went to DuckDB on its own only when a plan kept no live
chunk.

**The split plan does what the rule is for.** With a live chunk as large as a sealed one and a
window that reaches it, the split by hand (fresh replicas as one DuckDB statement of partials,
the live chunk as SQLite partials, combined) against the store as it then planned:

- Chunks of 100,000 rows: faster from 4 sealed chunks (1.30 times) to 32 (4.4 times: 42 against
  186 ms).
- Chunks of 10,000 rows: faster at 128 (1.35 times); about even at 64 (0.94 times).
- Chunks of 1,000 rows: faster from 256 (1.63 times) to 512 (2.0 times).

It beats the whole query in DuckDB at every size: that route snapshots the live chunk on every
run (57 against 28 ms at one sealed chunk of 100,000 rows). The SQLite part costs what the live
chunk costs, and the DuckDB part follows the cost model.

**The split is built.** The planner now applies the routing rule to the sealed chunks of a plan
that have fresh replicas, runs them as one DuckDB statement of partials, and runs every other
chunk (live, dirty, a stale replica) as SQLite partials, one part after the other. On the same
stores at the default rule (250,000 rows, nothing a chunk) it stays on SQLite below the rule
(the split by hand above split every window) and, where it splits, matches the split by hand:
1.25 times faster at 4 chunks of 100,000 rows and 3.97 times at 32
(47 against 187 ms), 1.61 and 2.05 times at 256 and 512 chunks of 1,000, 1.36 times at 128 of
10,000. It costs where E21 said the rule would miss: 32 chunks of 10,000 rows (330,000 rows,
0.67 times) and 64 (0.90 times). The defaults stand as ruled; a per-chunk term would move those
two points back to SQLite at the price of the small-chunk wins.
"""


def main() -> None:
    match sys.argv[1:]:
        case ['crossover']:
            crossover()
        case ['split']:
            split()
        case ['built']:
            built()
        case ['report']:
            report()
        case _:
            raise SystemExit(__doc__)


if __name__ == '__main__':
    main()
