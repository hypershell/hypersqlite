# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""E20: the typed surface at scale, 10^3 to 10^5 chunks.

The test: can a single record get and set run in constant time regardless of scale? Three
parts, each run through the ORM prototype (`interfaces/orm/orm_proto`) on the library:

1. Lookups: one store of small chunks (a few rows each, rotated every minute of an injected
   clock), measured when it holds 10^3, 10^4 and 10^5 chunks: planning a key, `get` and `set`
   by key, newest N, and planning the whole table. Run twice: `before` on the engine as it
   stood, `after` with the tracking-table lookup this experiment adds.
2. Aggregates: a distributive aggregate over the newest c chunks of stores with larger chunks,
   on SQLite chunk partials and on DuckDB over Parquet replicas, to find where they cross.
3. The pool: the same partials with 1, 2, 4 and 8 workers, to find where threads start to pay.

Usage: `e20_scale.py lookups before|after`, `e20_scale.py aggregates`, `e20_scale.py report`.
Each part keeps its numbers in `$HYPERSQLITE_SCRATCH/e20/<part>.json`; `report` writes the md.
"""

import json
import os
import random
import statistics
import sys
import tempfile
import time
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from _common import HERE, code_block, fmt_bytes, fmt_s, md_table, scratch, write_result

ORM = HERE.parent / 'interfaces' / 'orm'
sys.path.insert(0, str(ORM))

import orm_proto as orm  # noqa: E402
from orm_proto import Col, Hyper, Indexed, Stat, Store  # noqa: E402

from hypersqlite.ids import id_floor  # noqa: E402
from hypersqlite.predicate import Col as EngineCol  # noqa: E402

CHECKPOINTS = [int(n) for n in os.environ.get('E20_CHECKPOINTS', '1000,10000,100000').split(',')]
ROWS_PER_SMALL = int(os.environ.get('E20_SMALL_ROWS', '8'))
KEYS = int(os.environ.get('E20_KEYS', '200'))
SETS = int(os.environ.get('E20_SETS', '100'))
RUNS = int(os.environ.get('E20_RUNS', '7'))
START = datetime(2026, 1, 5, 0, 0, tzinfo=UTC)
STATUSES = ['completed', 'failed', 'running', 'queued']
OWNERS = ['ada', 'grace', 'alan']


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
    return scratch('e20')


def save(part: str, value: Any) -> None:
    (data() / f'{part}.json').write_text(json.dumps(value, indent=1))


def load(part: str) -> Any:
    path = data() / f'{part}.json'
    return json.loads(path.read_text()) if path.exists() else None


def rows(rng: random.Random, i: int, k: int) -> list[Ev]:
    return [
        Ev(
            owner=rng.choice(OWNERS),
            status=rng.choices(STATUSES, [80, 10, 6, 4])[0],
            n=i,
            duration=round(rng.uniform(1, 600), 1),
        )
        for _ in range(k)
    ]


def times(fn: Callable[[Any], object], args: list[Any]) -> list[float]:
    out = []
    for arg in args:
        start = time.perf_counter()
        fn(arg)
        out.append(time.perf_counter() - start)
    return out


def summary(samples: list[float]) -> dict[str, float]:
    ordered = sorted(samples)
    return {
        'median': statistics.median(ordered),
        'p95': ordered[min(len(ordered) - 1, int(0.95 * len(ordered)))],
    }


def query_plan(db: Store, key: bytes) -> list[str]:
    """What SQLite does with the pruning query a key lookup sends to index.db."""
    site = db.engine.site
    info = site.info('ev')
    from hypersqlite.predicate import prune_sql

    if hasattr(site, '_chunk_query'):  # the lookup this experiment adds
        sql, params = site._chunk_query(info, EngineCol(info.key) == key, 'id')
    else:
        sql, params = prune_sql(EngineCol(info.key) == key, info.stats)
        sql = f'SELECT id FROM "ev" WHERE {sql} ORDER BY id'
    found = site.index.execute(f'EXPLAIN QUERY PLAN {sql}', params).fetchall()
    return [row[-1] for row in found]


def measure_lookups(db: Store, clock: Clock, ids: list[Any], n: int) -> dict[str, Any]:
    site = db.engine.site
    rng = random.Random(n)
    sealed = ids[:-1]  # the last chunk is the active one
    keys = rng.sample(sealed, min(KEYS, len(sealed)))
    old = sealed[: max(1, len(sealed) // 100)]
    new = sealed[-max(1, len(sealed) // 100) :]
    active = ids[-1]
    out: dict[str, Any] = {'chunks': n}
    kept = []

    def plan_key(key: Any) -> None:
        kept.append(len(site.plan('ev', EngineCol('id') == key).chunks))

    out['plan_key'] = summary(times(plan_key, keys))
    out['kept'] = statistics.mean(kept)
    for key in keys[:20]:
        assert db.get(Ev, key) is not None
    out['get'] = summary(times(lambda k: db.get(Ev, k), keys))
    out['get_old'] = summary(times(lambda k: db.get(Ev, k), rng.choices(old, k=50)))
    out['get_new'] = summary(times(lambda k: db.get(Ev, k), rng.choices(new, k=50)))
    out['get_active'] = summary(times(lambda k: db.get(Ev, k), [active] * 50))
    targets = rng.sample(sealed, min(SETS, len(sealed)))
    out['set'] = summary(times(lambda k: db.set(Ev, k, n=-1), targets))
    out['newest'] = summary(times(lambda _: db.all(Ev.newest(10)), list(range(30))))
    out['plan_all'] = summary(times(lambda _: site.plan('ev'), list(range(RUNS))))
    out['query_plan'] = query_plan(db, keys[0].bytes)
    out['index_bytes'] = os.path.getsize(db.engine.path / 'index.db')
    return out


def lookups(label: str) -> None:
    folder = Path(tempfile.mkdtemp(prefix=f'lookups-{label}-', dir=data()))
    clock = Clock()
    rng = random.Random(20)
    results = []
    ids: list[Any] = []
    build_seconds = 0.0
    with Store(folder / 'site', Ev, clock=clock) as db:
        site = db.engine.site
        made = 0
        for target in CHECKPOINTS:
            start = time.perf_counter()
            while made < target:
                clock.now = START + timedelta(minutes=made, seconds=1)
                inserted = db.insert_many(rows(rng, made, ROWS_PER_SMALL))
                ids.append(inserted[len(inserted) // 2].id)
                made += 1
                if made % 1000 == 0:
                    site.seal_due('ev')
            site.seal_due('ev')
            build_seconds += time.perf_counter() - start
            found = measure_lookups(db, clock, ids, made)
            found['build_seconds'] = build_seconds
            found['site_bytes'] = sum(p.stat().st_size for p in folder.rglob('*') if p.is_file())
            results.append(found)
            print(json.dumps({k: v for k, v in found.items() if k != 'query_plan'}), flush=True)
            save(f'lookups-{label}', {'rows_per_chunk': ROWS_PER_SMALL, 'runs': results})


def main() -> None:
    match sys.argv[1:]:
        case ['lookups', label]:
            lookups(label)
        case ['aggregates']:
            aggregates()
        case ['report']:
            report()
        case _:
            raise SystemExit(__doc__)


SIZES = [
    (int(r), int(c))
    for r, c in (
        pair.split('x')
        for pair in os.environ.get('E20_SIZES', '1000x512,10000x128,100000x32').split(',')
    )
]
WORKERS = (1, 2, 4, 8)


def doubling(top: int) -> list[int]:
    out, c = [], 1
    while c < top:
        out.append(c)
        c *= 2
    return [*out, top]


def build_sealed(folder: Path, rows_per_chunk: int, chunks: int) -> tuple[Store, Clock]:
    """A store of `chunks` sealed chunks of `rows_per_chunk` rows, one minute apart, and an
    empty active chunk, so every route reads the same sealed rows."""
    clock = Clock()
    rng = random.Random(rows_per_chunk)
    db = Store(folder / 'site', Ev, clock=clock)
    site = db.engine.site
    for i in range(chunks):
        clock.now = START + timedelta(minutes=i, seconds=1)
        for start in range(0, rows_per_chunk, 10_000):
            db.insert_many(rows(rng, i, min(10_000, rows_per_chunk - start)))
    clock.now = START + timedelta(minutes=chunks, seconds=1)
    site.rotate('ev')
    site.seal_due('ev')
    return db, clock


def aggregate_query(chunks_total: int, c: int) -> Any:
    since = id_floor(START + timedelta(minutes=chunks_total - c))
    return (
        Ev.where(Ev.id >= since)
        .group(Ev.status)
        .agg(n=orm.count(), total=orm.sum(Ev.duration), mean=orm.avg(Ev.duration))
    )


def timed_median(fn: Callable[[], object]) -> float:
    fn()  # warm: connections opened, replicas built
    return statistics.median(times(lambda _: fn(), list(range(RUNS))))


def aggregates() -> None:
    from orm_proto.execute import Executor

    found = []
    for rows_per_chunk, total in SIZES:
        folder = Path(tempfile.mkdtemp(prefix=f'agg-{rows_per_chunk}-', dir=data()))
        start = time.perf_counter()
        db, _ = build_sealed(folder, rows_per_chunk, total)
        built = time.perf_counter() - start
        try:
            for c in doubling(total):
                query = aggregate_query(total, c)
                planned = db.plan(query)
                kept = len(planned.fragments)
                expect = sorted(db.all(query), key=lambda r: r['status'])
                duck = sorted(db.all(query, engine='duckdb'), key=lambda r: r['status'])
                assert [r['n'] for r in expect] == [r['n'] for r in duck]
                assert sum(r['n'] for r in expect) == c * rows_per_chunk
                row: dict[str, Any] = {
                    'rows_per_chunk': rows_per_chunk,
                    'chunks': c,
                    'kept': kept,
                    'rows': c * rows_per_chunk,
                }
                for workers in WORKERS:
                    db.executor.close()
                    db.executor = Executor(workers)
                    row[f'sqlite_{workers}'] = timed_median(lambda q=query, d=db: d.all(q))
                row['duckdb'] = timed_median(lambda q=query, d=db: d.all(q, engine='duckdb'))
                found.append(row)
                print(json.dumps(row), flush=True)
                save('aggregates', {'runs': found, 'build': {}})
        finally:
            db.close()
        print(f'built {rows_per_chunk} x {total} in {built:.1f} s', flush=True)
    save('aggregates', {'runs': found})


def ms(seconds: float) -> str:
    return fmt_s(seconds)


def lookup_table(before: dict[str, Any], after: dict[str, Any]) -> str:
    names = [
        ('plan_key', 'plan one key'),
        ('get', '`get` by key (random)'),
        ('get_old', '`get`, oldest 1% of chunks'),
        ('get_new', '`get`, newest 1%'),
        ('get_active', '`get`, the active chunk'),
        ('set', '`set` by key (sealed chunk)'),
        ('newest', 'newest 10'),
        ('plan_all', 'plan the whole table'),
    ]
    sizes = [run['chunks'] for run in after['runs']]
    headers = ['Median (p95)', *[f'{n:,} chunks, before' for n in sizes]]
    headers += [f'{n:,} chunks, after' for n in sizes]
    out = []
    for key, label in names:
        cells = [label]
        for runs in (before['runs'], after['runs']):
            for run in runs:
                cells.append(f'{ms(run[key]["median"])} ({ms(run[key]["p95"])})')
        out.append(cells)
    for key, label, fmt in (
        ('kept', 'chunks a key plan keeps', lambda v: f'{v:g}'),
        ('index_bytes', 'index.db', fmt_bytes),
        ('site_bytes', 'whole site', fmt_bytes),
        ('build_seconds', 'build time so far', lambda v: f'{v:.0f} s'),
    ):
        out.append([label, *[fmt(run[key]) for run in before['runs'] + after['runs']]])
    return md_table(headers, out)


def growth(before: dict[str, Any], after: dict[str, Any]) -> str:
    """How each measure grows from the smallest to the largest store."""
    rows = []
    for key in ('plan_key', 'get', 'set', 'newest', 'plan_all'):
        cells = [key]
        for runs in (before['runs'], after['runs']):
            first, last = runs[0][key]['median'], runs[-1][key]['median']
            cells.append(f'{last / first:.1f}×')
        rows.append(cells)
    first, last = after['runs'][0]['chunks'], after['runs'][-1]['chunks']
    return md_table((f'Measure ({last // first}× the chunks)', 'grew, before', 'grew, after'), rows)


def aggregate_tables(found: list[dict[str, Any]]) -> tuple[str, str]:
    crossing = []
    pool = []
    for row in found:
        serial, duck = row['sqlite_1'], row['duckdb']
        best = min(row[f'sqlite_{w}'] for w in WORKERS)
        crossing.append(
            [
                f'{row["rows_per_chunk"]:,}',
                row['chunks'],
                f'{row["rows"]:,}',
                ms(serial),
                ms(row['sqlite_4']),
                ms(duck),
                'SQLite' if best < duck else '**DuckDB**',
                f'{duck / best:.2f}',
            ]
        )
        pool.append(
            [
                f'{row["rows_per_chunk"]:,}',
                row['chunks'],
                f'{row["rows"]:,}',
                *[f'{serial / row[f"sqlite_{w}"]:.2f}×' for w in WORKERS[1:]],
            ]
        )
    return (
        md_table(
            (
                'Rows a chunk',
                'Chunks',
                'Rows',
                'SQLite, 1 worker',
                'SQLite, 4 workers',
                'DuckDB, replicas',
                'Faster',
                'DuckDB / best SQLite',
            ),
            crossing,
        ),
        md_table(
            ('Rows a chunk', 'Chunks', 'Rows', *[f'{w} workers' for w in WORKERS[1:]]),
            pool,
        ),
    )


def plans() -> tuple[list[str], list[str]]:
    """EXPLAIN QUERY PLAN of a key lookup, the full-scan condition and the search, on one store."""
    from hypersqlite.predicate import prune_sql

    folder = Path(tempfile.mkdtemp(prefix='plans-', dir=data()))
    clock = Clock()
    with Store(folder / 'site', Ev, clock=clock) as db:
        for i in range(50):
            clock.now = START + timedelta(minutes=i, seconds=1)
            key = db.insert_many(rows(random.Random(i), i, 2))[0].id
        db.engine.site.seal_due('ev')
        site = db.engine.site
        info = site.info('ev')
        old, params = prune_sql(EngineCol(info.key) == key.bytes, info.stats)
        scan = site.index.execute(
            f'EXPLAIN QUERY PLAN SELECT id FROM "ev" WHERE {old} ORDER BY id', params
        ).fetchall()
        sql, params = site._chunk_query(info, EngineCol(info.key) == key.bytes, 'id')
        search = site.index.execute(f'EXPLAIN QUERY PLAN {sql}', params).fetchall()
    return [row[-1] for row in scan], [row[-1] for row in search]


def report() -> None:
    before, after, found = load('lookups-before'), load('lookups-after'), load('aggregates')
    scan, search = plans()
    crossing, pool = aggregate_tables(found['runs'])
    sizes = sorted(
        {
            (
                r['rows_per_chunk'],
                max(
                    x['chunks'] for x in found['runs'] if x['rows_per_chunk'] == r['rows_per_chunk']
                ),
            )
            for r in found['runs']
        }
    )
    sections = [
        (
            'Question',
            'Can a single record get and set run in constant time regardless of scale? Planning, '
            '`get` and `set` by key, and newest N against the number of chunks, from 10^3 to '
            '10^5; where a distributive aggregate on SQLite chunks crosses the same query in '
            'DuckDB over replicas, and the routing rule that follows; where a thread pool starts '
            'to pay, for the threshold of the thread ruling.',
        ),
        (
            'Method',
            f'Lookups: one store of {after["rows_per_chunk"]} rows a chunk (a model with two '
            'stats columns, rotated every minute of an injected clock), measured as it reached '
            f'{", ".join(f"{r['chunks']:,}" for r in after["runs"])} sealed chunks, through the '
            f'ORM prototype on the library: {KEYS} random keys planned and fetched, 50 each from '
            f'the oldest and newest 1% of chunks and from the active one, {SETS} `set` calls '
            'on random sealed rows (each a dirty cycle), 30 newest-10 queries. Twice: **before**, '
            'the engine at the start of this round, and **after**, with the lookup this '
            'experiment adds (below). Aggregates: stores of '
            + ', '.join(f'{c} sealed chunks of {r:,} rows' for r, c in sizes)
            + ', an empty active chunk; a count, sum and mean of a REAL column grouped by status '
            'over the newest c chunks (a key condition prunes the rest), c doubling; SQLite '
            f'partials with {", ".join(map(str, WORKERS))} workers, and the DuckDB route over '
            'Parquet replicas (built by a warm-up run); the prototype runs partials on its pool '
            f'whenever a plan keeps two or more chunks. Median of {RUNS} after one warm-up; '
            'both routes checked to give the same counts.',
        ),
        ('Results: lookups', lookup_table(before, after) + '\n\n' + growth(before, after)),
        (
            'Results: what SQLite does with a key lookup',
            'Before, the pruning condition (`live OR dirty OR bounds`) on every tracking row:\n\n'
            + code_block('\n'.join(scan))
            + '\n\nAfter, three searches, the sealed one starting where `reach` arrives at the '
            'key:\n\n' + code_block('\n'.join(search)),
        ),
        ('Results: SQLite chunks against DuckDB replicas', crossing),
        ('Results: the pool (speed-up over one worker)', pool),
        ('Reading', READING),
    ]
    path = write_result(__file__, 'E20: the typed surface at scale', sections)
    print(path.read_text())


READING = """
**Yes, after one change: `get` and `set` by key are flat from 10^3 to 10^5 chunks.** Before,
every key lookup read the whole tracking table: SQLite cannot use an index for the pruning
condition `live OR dirty OR bounds`. Planning a key grew from 0.12 ms to 14 ms, `get` from 0.5 ms
to 14 ms, `set` from 1.2 ms to 24 ms, and newest 10 from 11 ms to 1.3 s: linear in the chunks.
After, across 100 times the chunks, planning a key takes 34 to 39 µs, `get` 0.44 to 0.47 ms,
`set` 1.10 to 1.16 ms and newest 10 0.15 ms. The small growth that is left is B-tree depth.

**What changed in the engine.** When a predicate confines the key to a range (`get`, `set`,
a window, a page), the chunks come from three index searches instead of a scan: the live
chunks and the dirty ones from two partial indexes, and the sealed ones from a short stretch
of an index on each chunk's key minimum. The stretch starts at the first chunk whose `reach`
arrives at the key. `reach` is a new tracking column: the largest key maximum of any chunk at
or before this one, in key-minimum order. Two triggers keep it whenever key bounds are written,
so seal, release, refresh, repair and rebuild all keep it without code of their own. Because it
never decreases along that order, the stretch holds every chunk whose range can hold the key,
including ranges that overlap. Newest N walks the live chunks, then the sealed ones by `reach`
descending, a page at a time, and stops once the N-th key it holds is at or after the next
chunk's reach. A plan's count of every chunk (`considered`) is now taken only when asked. The
key plans agree with the full scan for every key in the tests (with overlapping ranges, dirty
cycles and a rebuild), and E16's 400 drawn queries still agree on all three routes. The cost is
index.db: 32.0 MiB against 21.8 MiB at 10^5 chunks.

**What still grows, and why it is fine.** Planning the whole table (or any condition on the
stats but not the key) reads every tracking row: 2.6 µs a chunk, 0.26 s at 10^5. That is the
price of very many chunks, which 10^5 chunks of 8 rows overstate; rotation by size keeps the
count down. A `get` is mostly the chunk file's open: about 0.1 ms with the connection held and
0.45 ms without, so the per-thread connection bound (phase 1) decides how many chunks keep
that 0.1 ms.

**SQLite partials against DuckDB over replicas.** SQLite costs about 0.17 µs a row on one
thread, plus about 0.08 ms a chunk. DuckDB over Parquet costs about 13 ms to start, about 5 ns
a row, and about 0.2 ms a file. So chunk size decides:

- Chunks of 100,000 rows: DuckDB is faster from the first chunk (14.3 against 16.7 ms), and
  at 32 chunks 4.1 times faster than the best pool.
- Chunks of 10,000 rows: they cross near 1M rows (128 chunks: 45.6 against 53.6 ms).
- Chunks of 1,000 rows: they never cross (512 chunks: 126 against 52 ms). The cost per file
  outweighs DuckDB's speed per row.

**The routing rule this proposes (not built: routing is not ruled).** Send a distributive
aggregate to DuckDB when every sealed chunk it keeps has a fresh replica and their recorded rows
(the tracking table's `rows`, so the choice reads nothing new) exceed about
250,000 + 4,000 × the chunks. That is where four workers of SQLite partials (about 0.055 µs a
row) meet DuckDB's start-up and per-file cost. Here it picks the faster route or misses by under
5 ms. A plan with live chunks, dirty ones or stale replicas stays on SQLite, since DuckDB would
snapshot or rebuild first.

**Where the pool pays: rows a chunk, not chunks.** Four workers against one:

- Chunks of 100,000 or 10,000 rows: 1.8 times faster at two chunks, and 2.8 to 3.3 times from
  four.
- Chunks of 1,000 rows: 0.85 to 1.44 times at any count. Eight workers are up to two times
  slower than one: the per-chunk Python work takes the GIL in turns.

So rows to scan is the better trigger: the pool when the plan keeps two or
more chunks holding about 10,000 rows each on average, again from the tracking table. Under the
ruling's form (more chunks than a threshold), phase 1 sets the threshold at 1 with four workers.
Large chunks then gain from the second chunk, and small ones lose at most 0.05 ms. Phase 1 does
not default to eight workers.
"""


if __name__ == '__main__':
    main()
