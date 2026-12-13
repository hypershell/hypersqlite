# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""E15: the ORM prototype's chunk executor, on a thread pool and from asyncio.

The ORM exploration's planner splits a query into per-chunk fragments and hands them to an
executor (`interfaces/orm/orm_proto/execute.py`): a thread pool whose threads keep their own
read-only connection per chunk, with schedules `all` (every fragment in parallel), `first`
(newest chunk first, stop at the first row) and `newest` (sequential with early exit, or
parallel then merge), and an asyncio bridge `run`. This experiment measures what the schedules
buy at 1, 2, 4 and 8 workers, what a reading executor costs a writer on the active chunk, what
the bridge adds per call, and the same on the free-threaded build when one is available.

The store is built with the library (`hypersqlite.tables.Store`, an injected clock, hourly
rotation):
`E15_CHUNKS` sealed chunks of `E15_CHUNK_ROWS` rows and an active chunk of `E15_ACTIVE_ROWS`.
Fragments come from real plans (`store.table('task').plan(...)`).

Run under a free-threaded interpreter first (it writes `$SCRATCH/e15/ft.json` and no result),
then under the default one, which writes the result and includes the free-threaded numbers:

    UV_PROJECT_ENVIRONMENT=$TMPDIR/venv-ft PYTHON_GIL=0 \\
        uv run --group orm --python 3.14t python experiments/e15_chunk_executor.py
    uv run python experiments/e15_chunk_executor.py
"""

import asyncio
import json
import multiprocessing as mp
import os
import platform
import random
import shutil
import sqlite3
import statistics
import sys
import sysconfig
import threading
import time
import traceback
from collections.abc import Callable, Sequence
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from _common import (
    STATUS_INDEX,
    TASK_DDL,
    bench,
    fmt_s,
    md_table,
    scratch,
    task_rows,
    write_result,
)

import hypersqlite.tables

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / 'interfaces' / 'orm'))
from orm_proto.execute import Executor, Fragment, fragments_newest_first  # noqa: E402

CHUNKS = int(os.environ.get('E15_CHUNKS', '16'))
CHUNK_ROWS = int(os.environ.get('E15_CHUNK_ROWS', '100000'))
ACTIVE_ROWS = int(os.environ.get('E15_ACTIVE_ROWS', '500'))
REPEAT = int(os.environ.get('E15_REPEAT', '5'))
KEYS = int(os.environ.get('E15_KEYS', '60'))
CALLS = int(os.environ.get('E15_CALLS', '400'))
SECONDS = float(os.environ.get('E15_SECONDS', '5'))
BATCH = int(os.environ.get('E15_BATCH', '100'))
WORKERS = tuple(int(w) for w in os.environ.get('E15_WORKERS', '1,2,4,8').split(','))
READER_WORKERS = (4, 8)
CONCURRENCY = (1, 8, 64)

START = datetime(2026, 1, 1, tzinfo=UTC)
NOW = START + timedelta(hours=CHUNKS, minutes=30)
INSERT = 'INSERT INTO task VALUES (new_id(), ?, ?, ?, ?, ?, ?)'
FREE_THREADED = bool(sysconfig.get_config_var('Py_GIL_DISABLED'))

FILTER_INDEXED = 'SELECT id, status, duration FROM task INDEXED BY task_status WHERE status = ?'
FILTER_SCAN = 'SELECT id, status, duration FROM task NOT INDEXED WHERE status = ?'
AGGREGATE = (
    'SELECT status, count(*), sum(duration), min(duration), max(duration), min(submitted), '
    'max(submitted) FROM task GROUP BY status'
)
NEWEST = 'SELECT id, status, duration FROM task ORDER BY id DESC LIMIT ?'
GET = 'SELECT * FROM task WHERE id = ?'


class Clock:
    def __init__(self, now: datetime) -> None:
        self.now = now

    def __call__(self) -> datetime:
        return self.now


# ---------------------------------------------------------------------------- the store


def build(path: Path) -> None:
    """Sealed hourly chunks of CHUNK_ROWS rows each and an active chunk of ACTIVE_ROWS."""
    clock = Clock(START)
    with hypersqlite.tables.Store(path, clock=clock) as store:
        store.index.execute(TASK_DDL)
        store.index.execute(STATUS_INDEX)
        task = store.table('task')
        task.make_hyper('@hourly', grace='0s')
        rows = task_rows(CHUNKS * CHUNK_ROWS + ACTIVE_ROWS)
        for hour in range(CHUNKS):
            clock.now = START + timedelta(hours=hour, minutes=1)
            with task.batch() as conn:
                conn.executemany(
                    INSERT, (row[1:] for _, row in zip(range(CHUNK_ROWS), rows, strict=False))
                )
        clock.now = NOW
        with task.batch() as conn:
            conn.executemany(INSERT, (row[1:] for row in rows))
        store.maintain()


def store_copy() -> Path:
    """A fresh copy of the built store for this run (built once per interpreter flavour)."""
    work = scratch('e15')
    flavour = 'ft' if FREE_THREADED else 'gil'
    pristine = work / f'pristine-{CHUNKS}x{CHUNK_ROWS}+{ACTIVE_ROWS}-{flavour}'
    marker = pristine / 'built.ok'
    if not marker.exists():
        if pristine.exists():
            shutil.rmtree(pristine)
        print('building', pristine.name)
        build(pristine)
        marker.write_text('ok\n')
    run = work / f'run-{flavour}'
    if run.exists():
        shutil.rmtree(run)
    shutil.copytree(pristine, run)
    return run


def fragments(
    plan: hypersqlite.tables.Plan, sql: str, params: tuple = (), decode=None
) -> list[Fragment]:
    """One fragment per chunk the plan kept (oldest first, as plans order them)."""
    return [Fragment(c.ref.id, c.ref.path, sql, params, c.ref.key_max, None, decode) for c in plan]


def keys_of(path: Path, n: int, rng: random.Random) -> list[bytes]:
    con = sqlite3.connect(f'{path.resolve().as_uri()}?mode=ro', uri=True)
    try:
        return rng.sample([row[0] for row in con.execute('SELECT id FROM task')], n)
    finally:
        con.close()


def as_dicts(rows: list[tuple]) -> list[dict]:
    return [{'id': r[0], 'status': r[1], 'duration': r[2]} for r in rows]


def reduce_aggregates(parts: Sequence[list[tuple]]) -> dict[str, list]:
    """Combine per-chunk (status, count, sum, min, max, first, last) rows into one per status."""

    def pick(fn: Callable, a: Any, b: Any) -> Any:
        return b if a is None else a if b is None else fn(a, b)

    out: dict[str, list] = {}
    for rows in parts:
        for status, count, total, low, high, first, last in rows:
            if status not in out:
                out[status] = [count, total, low, high, first, last]
                continue
            acc = out[status]
            acc[0] += count
            acc[1] = pick(lambda a, b: a + b, acc[1], total)
            acc[2], acc[3] = pick(min, acc[2], low), pick(max, acc[3], high)
            acc[4], acc[5] = pick(min, acc[4], first), pick(max, acc[5], last)
    return out


# ---------------------------------------------------------------------------- 1. schedules


def measure_schedules(store: hypersqlite.tables.Store) -> dict:
    task = store.table('task')
    status = task.c.status
    plan = task.plan(status == 'failed')
    everything = task.plan()
    ops: dict[str, tuple[list[Fragment], Callable[[Executor, list[Fragment]], Any]]] = {
        'filter, index on status': (
            fragments(plan, FILTER_INDEXED, ('failed',)),
            lambda ex, fr: sum(len(r) for r in ex.all(fr)),
        ),
        'filter, no index (full scan)': (
            fragments(plan, FILTER_SCAN, ('failed',)),
            lambda ex, fr: sum(len(r) for r in ex.all(fr)),
        ),
        'filter, index, rows decoded to dicts': (
            fragments(plan, FILTER_INDEXED, ('failed',), as_dicts),
            lambda ex, fr: sum(len(r) for r in ex.all(fr)),
        ),
        'partial aggregates, reduced after': (
            fragments(everything, AGGREGATE),
            lambda ex, fr: reduce_aggregates(ex.all(fr)),
        ),
    }
    for n in (10, 1000):
        newest = fragments_newest_first(fragments(everything, NEWEST, (n,)))
        ops[f'newest {n}, sequential early exit'] = (
            newest,
            lambda ex, fr, n=n: ex.newest(fr, n),
        )
        ops[f'newest {n}, parallel then merge'] = (
            newest,
            lambda ex, fr, n=n: ex.newest(fr, n, parallel=True),
        )
    results: dict[str, dict] = {}
    found: dict[str, Any] = {}
    for name, (frags, call) in ops.items():
        row: dict[str, Any] = {'fragments': len(frags), 'times': {}}
        answers = []
        for workers in WORKERS:
            with Executor(workers) as ex:
                before = ex.fragments_run
                timing = bench(lambda ex=ex, frags=frags, call=call: call(ex, frags), REPEAT)
                calls = 1 + len(timing['runs'])
                row['run'] = (ex.fragments_run - before) / calls
                row['times'][str(workers)] = timing['median']
                answers.append(timing['result'])
        assert all(a == answers[0] for a in answers), f'{name}: answers differ by workers'
        row['rows'] = answers[0] if isinstance(answers[0], int) else len(answers[0])
        results[name] = row
        found[name] = answers[0]
        print(f'  {name}: {row["times"]} run {row["run"]}')
    for n in (10, 1000):
        sequential = found[f'newest {n}, sequential early exit']
        assert sequential == found[f'newest {n}, parallel then merge'], f'newest {n} differs'
        assert len(sequential) == n
    return results


def measure_gets(store: hypersqlite.tables.Store) -> dict:
    """get by key: pruned plan + `first`, and unpruned (every chunk) sequential vs parallel."""
    task = store.table('task')
    refs = [c.ref for c in task.plan()]
    rng = random.Random(15)
    sets = {
        'newest chunk': keys_of(refs[-1].path, min(KEYS, ACTIVE_ROWS), rng),
        'oldest chunk': keys_of(refs[0].path, KEYS, rng),
        'spread over all': [k for ref in refs for k in keys_of(ref.path, max(1, KEYS // 8), rng)],
    }
    out: dict[str, dict] = {}
    for label, keys in sets.items():
        rng.shuffle(keys)
        row: dict[str, Any] = {'keys': len(keys), 'parallel': {}}
        # Every loop runs once untimed first: each connection has its own page cache, and a
        # cold pass costs about twice a warm one.
        # Pruned: what a get costs with recorded bounds (plan, then first over what is kept).
        with Executor(1) as ex:
            for _ in range(2):  # the second pass is the one kept
                plans, firsts, kept = [], [], []
                for key in keys:
                    t0 = time.perf_counter()
                    plan = task.plan(task.c.id == key)
                    t1 = time.perf_counter()
                    found = ex.first(fragments_newest_first(fragments(plan, GET, (key,))))
                    t2 = time.perf_counter()
                    assert found is not None and found[0] == key
                    plans.append(t1 - t0)
                    firsts.append(t2 - t1)
                    kept.append(len(plan))
        row['plan'] = statistics.median(plans)
        row['pruned_first'] = statistics.median(firsts)
        row['pruned_fragments'] = statistics.mean(kept)
        # Unpruned: every chunk, as when bounds are unknown (dirty or routing by arrival).
        unpruned = [
            fragments_newest_first(fragments(task.plan(task.c.id == key, prune=False), GET, (key,)))
            for key in keys
        ]
        with Executor(1) as ex:
            for frags in unpruned:
                ex.first(frags)
            before = ex.fragments_run
            t0 = time.perf_counter()
            for frags, key in zip(unpruned, keys, strict=True):
                assert ex.first(frags)[0] == key
            row['sequential'] = (time.perf_counter() - t0) / len(keys)
            row['sequential_fragments'] = (ex.fragments_run - before) / len(keys)
            row['chunks'] = len(unpruned[0])
        for workers in WORKERS:
            with Executor(workers) as ex:
                for _ in range(2):  # any thread may run any fragment: warm them all
                    for frags in unpruned:
                        ex.all(frags)
                t0 = time.perf_counter()
                for frags, key in zip(unpruned, keys, strict=True):
                    hit = next(r[0] for r in ex.all(frags) if r)
                    assert hit[0] == key
                row['parallel'][str(workers)] = (time.perf_counter() - t0) / len(keys)
        out[label] = row
        print(f'  get {label}: {row}')
    return out


# ---------------------------------------------------------------------------- 2. writer cost


def pct(values: list[float], p: float) -> float:
    return values[min(len(values) - 1, int(p * len(values)))]


def writer_summary(latencies: list[float]) -> dict:
    latencies = sorted(latencies)
    return {
        'rate': len(latencies) * BATCH / SECONDS,
        'p50': statistics.median(latencies),
        'p99': pct(latencies, 0.99),
        'p999': pct(latencies, 0.999),
        'max': latencies[-1],
    }


def write_loop(task: hypersqlite.tables.Table, seconds: float) -> list[float]:
    rows = [row[1:] for row in task_rows(BATCH, seed=3)]
    with task.batch() as conn:  # warm the writer's connection
        conn.executemany(INSERT, rows)
    latencies = []
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        begin = time.perf_counter()
        with task.batch() as conn:
            conn.executemany(INSERT, rows)
        latencies.append(time.perf_counter() - begin)
    return latencies


def child_writer(path: str, now: str, ready, go, seconds: float, out) -> None:
    try:
        with hypersqlite.tables.Store(path, clock=Clock(datetime.fromisoformat(now))) as store:
            task = store.table('task')
            with task.batch() as conn:
                conn.executemany(INSERT, [row[1:] for row in task_rows(BATCH, seed=4)])
            ready.set()
            go.wait()
            out.put(write_loop(task, seconds))
    except BaseException:
        out.put(traceback.format_exc())
        ready.set()


def measure_writer(store: hypersqlite.tables.Store, clock: Clock, sealed: set) -> list[dict]:
    """A writer inserting into the active chunk while the executor runs aggregates in a loop."""
    task = store.table('task')
    runs = []
    variants = [
        (writer, reader) for writer in ('thread', 'process') for reader in (0, *READER_WORKERS)
    ]
    for step, (writer, reader) in enumerate(variants):
        clock.now = NOW + timedelta(minutes=step + 1)
        task.rotate()  # a fresh active chunk, so every run's reader sees the same load
        refs = [c.ref for c in task.plan() if c.ref.id in sealed or c.ref.state == 'active']
        frags = [Fragment(r.id, r.path, AGGREGATE, (), r.key_max) for r in refs]
        stop = threading.Event()
        scans = [0]
        ex = Executor(reader) if reader else None

        failed: list[BaseException] = []

        def read(ex=ex, frags=frags, stop=stop, scans=scans, failed=failed) -> None:
            try:
                while not stop.is_set():
                    ex.all(frags)
                    scans[0] += 1
            except BaseException as error:
                failed.append(error)

        reader_thread = threading.Thread(target=read) if ex is not None else None
        if writer == 'thread':
            if reader_thread is not None:
                reader_thread.start()
            latencies = write_loop(task, SECONDS)
        else:
            context = mp.get_context('spawn')
            ready, go, out = context.Event(), context.Event(), context.Queue()
            process = context.Process(
                target=child_writer,
                args=(str(store.path), clock.now.isoformat(), ready, go, SECONDS, out),
            )
            process.start()
            if not ready.wait(120):
                process.kill()
                raise RuntimeError(f'writer process not ready (exit code {process.exitcode})')
            if reader_thread is not None:
                reader_thread.start()
            go.set()
            latencies = out.get(timeout=SECONDS + 120)
            if isinstance(latencies, str):
                raise RuntimeError(f'writer process failed:\n{latencies}')
            process.join()
        stop.set()
        if reader_thread is not None:
            reader_thread.join()
        if ex is not None:
            ex.close()
        if failed:
            raise failed[0]
        summary = writer_summary(latencies)
        summary.update(writer=writer, reader=reader, scans=scans[0])
        runs.append(summary)
        print(f'  writer {writer} reader {reader}: {summary}')
    return runs


# ---------------------------------------------------------------------------- 3. asyncio bridge


def measure_bridge(store: hypersqlite.tables.Store) -> dict:
    task = store.table('task')
    oldest = task.plan().chunks[0].ref
    key = keys_of(oldest.path, 1, random.Random(3))[0]
    get = fragments_newest_first(fragments(task.plan(task.c.id == key), GET, (key,)))
    scan = fragments(task.plan(task.c.status == 'failed'), FILTER_INDEXED, ('failed',))
    ops = {
        'get (`first`, pruned plan)': ('first', get, CALLS),
        'filter scan (`all`, index)': ('all', scan, max(10, CALLS // 20)),
    }
    out: dict[str, dict] = {}

    async def bridged(fn: Callable, frags: list[Fragment], calls: int) -> list[float]:
        times = []
        for _ in range(calls):
            t0 = time.perf_counter()
            await ex.run(fn, frags)
            times.append(time.perf_counter() - t0)
        return times

    async def concurrent(fn: Callable, frags: list[Fragment], calls: int, width: int) -> float:
        rounds = max(width, calls) // width
        t0 = time.perf_counter()
        for _ in range(rounds):
            await asyncio.gather(*(ex.run(fn, frags) for _ in range(width)))
        return rounds * width / (time.perf_counter() - t0)

    async def main() -> None:  # one event loop (and one default executor) for every call
        for name, (method, frags, calls) in ops.items():
            fn = getattr(ex, method)
            for _ in range(5):
                fn(frags)
            direct = []
            for _ in range(calls):
                t0 = time.perf_counter()
                fn(frags)
                direct.append(time.perf_counter() - t0)
            rounds, width = (10, 64) if method == 'first' else (1, 16)
            for _ in range(rounds):  # warm the default executor's threads and connections
                await asyncio.gather(*(ex.run(fn, frags) for _ in range(width)))
            via = await bridged(fn, frags, calls)
            direct.sort()
            via.sort()
            row: dict[str, Any] = {
                'calls': calls,
                'direct_p50': statistics.median(direct),
                'direct_p99': pct(direct, 0.99),
                'bridge_p50': statistics.median(via),
                'bridge_p99': pct(via, 0.99),
                'direct_rate': len(direct) / sum(direct),
                'concurrent': {},
            }
            for width in CONCURRENCY:
                row['concurrent'][str(width)] = await concurrent(fn, frags, calls, width)
            out[name] = row
            print(f'  bridge {name}: {row}')

    with Executor(4) as ex:
        asyncio.run(main())
        out['_connections'] = len(ex._all)
    return out


# ---------------------------------------------------------------------------- run and render


def measure() -> dict:
    path = store_copy()
    clock = Clock(NOW)
    with hypersqlite.tables.Store(path, clock=clock) as store:
        refs = [c.ref for c in store.table('task').plan()]
        sealed = {r.id for r in refs if r.state == 'sealed' and r.key_max is not None}
        assert len(sealed) == CHUNKS, f'{len(sealed)} sealed chunks, expected {CHUNKS}'
        print('schedules')
        schedules = measure_schedules(store)
        print('gets')
        gets = measure_gets(store)
        print('bridge')
        bridge = measure_bridge(store)
        print('writer')
        writer = measure_writer(store, clock, sealed)
    return {
        'python': platform.python_version(),
        'free_threaded': FREE_THREADED,
        'gil_enabled': sys._is_gil_enabled(),
        'sqlite': sqlite3.sqlite_version,
        'knobs': [CHUNKS, CHUNK_ROWS, ACTIVE_ROWS, list(WORKERS)],
        'schedules': schedules,
        'gets': gets,
        'bridge': bridge,
        'writer': writer,
    }


def speed_cell(times: dict, workers: int) -> str:
    base, t = times[str(WORKERS[0])], times[str(workers)]
    return fmt_s(t) if workers == WORKERS[0] else f'{fmt_s(t)} ({base / t:.1f}×)'


def schedules_table(res: dict) -> str:
    rows = []
    for name, row in res['schedules'].items():
        sequential = 'sequential' in name
        cells = [speed_cell(row['times'], w) for w in WORKERS]
        if sequential:  # runs in the calling thread: the worker count does not apply
            cells = [fmt_s(statistics.median(row['times'].values()))] + ['—'] * (len(WORKERS) - 1)
        run = f'{row["run"]:g} of {row["fragments"]}'
        rows.append((name, row['rows'], run, *cells))
    for label, row in res['gets'].items():
        rows.append(
            (
                f'get, {label}: plan + `first`',
                row['keys'],
                f'{row["pruned_fragments"]:.1f} of {row["chunks"]}',
                f'{fmt_s(row["plan"])} + {fmt_s(row["pruned_first"])}',
                *(['—'] * (len(WORKERS) - 1)),
            )
        )
        rows.append(
            (
                f'get, {label}: no pruning, sequential `first`',
                row['keys'],
                f'{row["sequential_fragments"]:.1f} of {row["chunks"]}',
                fmt_s(row['sequential']),
                *(['—'] * (len(WORKERS) - 1)),
            )
        )
        rows.append(
            (
                f'get, {label}: no pruning, parallel `all`',
                row['keys'],
                f'{row["chunks"]} of {row["chunks"]}',
                *(speed_cell(row['parallel'], w) for w in WORKERS),
            )
        )
    headers = (
        'Operation',
        'Rows / keys',
        'Fragments run',
        *(f'{w} worker{"s" * (w > 1)}' for w in WORKERS),
    )
    return md_table(headers, rows)


def writer_table(res: dict) -> str:
    rows = [
        (
            r['writer'],
            f'executor, {r["reader"]} workers' if r['reader'] else 'none',
            f'{r["rate"]:,.0f}',
            fmt_s(r['p50']),
            fmt_s(r['p99']),
            fmt_s(r['p999']),
            fmt_s(r['max']),
            r['scans'] or '—',
        )
        for r in res['writer']
    ]
    headers = ('Writer', 'Reader', 'Rows/s', 'p50', 'p99', 'p99.9', 'Max', 'Reader scans')
    return md_table(headers, rows)


def bridge_table(res: dict) -> str:
    rows = []
    for name, r in res['bridge'].items():
        if name.startswith('_'):
            continue
        rows.append(
            (
                name,
                f'{fmt_s(r["direct_p50"])} / {fmt_s(r["direct_p99"])}',
                f'{fmt_s(r["bridge_p50"])} / {fmt_s(r["bridge_p99"])}',
                fmt_s(r['bridge_p50'] - r['direct_p50']),
                f'{r["direct_rate"]:,.0f}',
                *(f'{r["concurrent"][str(w)]:,.0f}' for w in CONCURRENCY),
            )
        )
    headers = (
        'Call',
        'Direct p50 / p99',
        'Awaited p50 / p99',
        'Added (p50)',
        'Direct calls/s',
        *(f'Awaited calls/s, {w} at once' for w in CONCURRENCY),
    )
    return md_table(headers, rows)


def compare_table(gil: dict, ft: dict) -> str:
    """Best speedup over one worker, and the 1-worker time, on each build."""
    rows = []
    top = str(WORKERS[-1])
    for name, a in gil['schedules'].items():
        if 'sequential' in name:
            continue
        b = ft['schedules'][name]
        rows.append(
            (
                name,
                fmt_s(a['times']['1']),
                fmt_s(b['times']['1']),
                f'{a["times"]["1"] / a["times"][top]:.1f}×',
                f'{b["times"]["1"] / b["times"][top]:.1f}×',
                fmt_s(a['times'][top]),
                fmt_s(b['times'][top]),
            )
        )
    for label in gil['gets']:
        a, b = gil['gets'][label]['parallel'], ft['gets'][label]['parallel']
        rows.append(
            (
                f'get, {label}: no pruning, parallel `all`',
                fmt_s(a['1']),
                fmt_s(b['1']),
                f'{a["1"] / a[top]:.1f}×',
                f'{b["1"] / b[top]:.1f}×',
                fmt_s(a[top]),
                fmt_s(b[top]),
            )
        )
    headers = (
        'Operation',
        '1 worker, GIL',
        '1 worker, 3.14t',
        f'{top} workers speedup, GIL',
        f'{top} workers speedup, 3.14t',
        f'{top} workers, GIL',
        f'{top} workers, 3.14t',
    )
    return md_table(headers, rows)


FT_SETUP = """
`uv python install 3.14t` installed CPython {version} (free-threading build) from
python-build-standalone. `uv sync --python 3.14t` into a separate environment then:

- **cmdkit** 3.0.0a1 installed (pure Python).
- **duckdb** 2.0.1 has no `cp314t` wheel on PyPI, so uv built it from the sdist (about two and a
  half minutes); it builds and imports, but its extension module does not declare that it runs
  without the GIL, so `import duckdb` (which `import hypersqlite` does, through `site.py`)
  **turns the GIL back on** for the whole process, with a RuntimeWarning. The free-threaded
  numbers below were therefore taken with `PYTHON_GIL=0`, which overrides that at DuckDB's own
  risk; nothing here calls DuckDB at run time.
- **msgspec** 0.23.0 (the `orm` group) installed from a `cp314t` wheel and leaves the GIL off.

GIL state while measuring: {gil}. That interpreter carries SQLite {sqlite} (the default
build's stdlib carries the version in the environment table).
"""

FT_MISSING = """
No free-threaded result was found (`$SCRATCH/e15/ft.json`): run the script under a 3.14t
interpreter first, as the module docstring shows.
"""

DECIDES = """
- **On the default build, parallel pays only for fragments that return few rows.** Partial
  aggregates (one row per status per chunk) speed up about 1.9× at 2 workers, 3.2× at 4 and
  3.7× at 8. Fragments that return many rows get slower with every worker: the filter scans
  (about 80,000 rows) take tens of milliseconds at 1 worker and seconds at 8, with or without
  the index and whether or not rows are decoded. `sqlite3` releases the GIL around every step,
  so threads that each fetch rows hand the GIL back and forth once per row (in a timed run,
  system CPU time was three times user time). Parallel merge for newest N collapses the same
  way. The planner's `all` schedule should therefore run partial aggregates and other
  few-rows-per-chunk fragments on the pool, and row-returning fragments in the calling thread,
  one chunk after another. (Measured on macOS; the size of the convoy depends on the platform's
  GIL handoff, the direction does not.)
- **Free-threaded, scans scale modestly and nothing collapses.** On 3.14t the same scans
  speed up 1.6–2.0× at 8 workers, all of it by 4; aggregates scale as on the default build.
  It would make parallel row fragments safe, but see the setup above: DuckDB turns the GIL back
  on unless it is forced off.
- **newest N: sequential with early exit, always.** It ran 1 of 17 fragments for n = 10 and 2
  for n = 1000 (the active chunk held 500 rows), in microseconds to a millisecond; parallel
  then merge ran all 17 and was 10 to several hundred times slower, on both builds.
- **get: sequential `first`, always.** With recorded bounds the plan keeps at most two chunks
  and the plan itself (an index.db query, about 35 µs) costs more than the lookups. Without
  pruning, `first` costs about 3 µs per chunk it visits; running every chunk at once never
  won (0.1–0.3× at 2 to 8 workers), as each fragment's trip through the pool costs more than
  a point lookup.
- **Default worker count: 4.** Aggregates get most of their speedup by 4 workers. A reader at
  4 workers costs a writer in the same process about a tenth of its rate and under a
  millisecond at p99.9; at 8 workers it costs about half the rate (a sixth on 3.14t) and three
  times the p99.9. A writer in a separate process loses nothing measurable at 4 and little at
  8, so a heavy reader belongs in another process from the writer, as maintenance did in E12.
- **The asyncio bridge adds about 40 µs per call** (one hop through the loop's default
  executor). That is lost in the run-to-run variance of a scan (hence the negative "added"
  for scans) but is most of a get (about 6 µs direct). On the default build many awaited gets
  in flight do not scale (half the calls per second at 8 and 64 in flight as at 1); on 3.14t
  they do, to four times. Sequential schedules that cost microseconds (`first`, `newest`) could
  run on the loop thread itself; anything that scans should keep the hop.
- **Connections are never released.** After the bridge runs, the 4-worker executor held one
  connection per chunk for every pool thread and every default-executor thread that ran a
  fragment, until `close()`. At three file descriptors each, a default macOS limit of 256
  descriptors is reached at about 85 connections: a real executor needs a per-thread bound
  (least recently used) and to drop connections of threads that have exited.
"""


def method(res: dict) -> str:
    return (
        f'A store built with the library: {CHUNKS} sealed hourly chunks of {CHUNK_ROWS:,} rows '
        f'and an active chunk of {ACTIVE_ROWS:,} (the task fixture with an index on status, '
        'invented data, an injected clock). Fragments come from `store.table("task").plan(...)`: '
        'one per chunk the plan keeps, with the chunk path and its recorded newest key. Each '
        'operation runs on a fresh `Executor(workers)` (`orm_proto/execute.py`); times are the '
        f'median of {REPEAT} warm calls after a cold one. The filter scans select '
        "status = 'failed' (about 5% of rows) with `INDEXED BY task_status` or `NOT INDEXED`; "
        'the aggregate is a per-chunk `GROUP BY status` reduced in Python; newest N reads '
        '`ORDER BY id DESC LIMIT n` per chunk. A get looks up one key: through a pruned plan '
        '(the chunk whose bounds hold it, plus the active chunk), or through every chunk, as '
        'when bounds are unknown, sequentially newest first (`first`) or all at once (`all`). '
        f'Gets are timed per key over {KEYS} keys from the newest chunk, {KEYS} from the oldest, '
        'and an even spread.\n\n'
        f'Writer cost: a writer inserts {BATCH}-row batches into the active chunk for '
        f'{SECONDS:g} s through `Table.batch()` (one transaction each) while the executor runs '
        'the aggregate over the sealed chunks and the active one in a loop; the writer is the '
        'main thread of the reading process, or a spawned process with its own Store. The '
        'active chunk is rotated before each run so every run reads the same load.\n\n'
        f'Bridge: `await executor.run(fn, fragments)` against `fn(fragments)` called directly, '
        f'per-call latency over {CALLS} gets and {max(10, CALLS // 20)} scans on a 4-worker '
        'executor, then throughput with 1, 8 and 64 awaits in flight (`asyncio.gather`).\n\n'
        f'Python {res["python"]}, stdlib SQLite {res["sqlite"]}.'
    )


def render(gil: dict, ft: dict | None) -> None:
    connections = gil['bridge']['_connections']
    sections = [
        (
            'Question',
            "What does the ORM prototype's chunk executor buy and cost? Speedup of its schedules "
            'from 1 to 8 workers for scans, partial aggregates, newest N and get; the cost of a '
            'reading executor to a writer on the active chunk; the latency of its asyncio '
            'bridge; and whether the free-threaded build changes the picture.',
        ),
        ('Method', method(gil)),
        (
            'Results: schedules by worker count',
            'Time per call (per key for gets), speedup over one worker in parentheses. '
            '"Fragments run" counts the fragments the executor actually ran per call.\n\n'
            + schedules_table(gil),
        ),
        ('Results: cost to a concurrent writer', writer_table(gil)),
        (
            'Results: the asyncio bridge',
            bridge_table(gil)
            + f'\n\nAfter the bridge runs the 4-worker executor held {connections} open '
            "connections: one per chunk for each pool thread and each thread of the loop's "
            'default executor that ran a `first` (each read-only WAL connection holds three '
            'file descriptors).',
        ),
    ]
    if ft is not None:
        gil_state = 'off' if not ft['gil_enabled'] else 'on (re-enabled by an import)'
        sections += [
            (
                'Free-threaded build (3.14t): setup',
                FT_SETUP.format(version=ft['python'], gil=gil_state, sqlite=ft['sqlite']),
            ),
            ('Free-threaded build: GIL against 3.14t', compare_table(gil, ft)),
            ('Free-threaded build: schedules by worker count', schedules_table(ft)),
            ('Free-threaded build: cost to a concurrent writer', writer_table(ft)),
            ('Free-threaded build: the asyncio bridge', bridge_table(ft)),
        ]
    else:
        sections.append(('Free-threaded build (3.14t)', FT_MISSING))
    sections.append(('What this decides', DECIDES))
    print(
        write_result(
            __file__, 'E15: the chunk executor, by worker count and from asyncio', sections
        )
    )


def main() -> None:
    """Measure and save (`gil.json` or `ft.json`); the default build also writes the result.

    `E15_RENDER=1` writes the result again from the saved measurements without measuring.
    """
    found = scratch('e15') / 'ft.json'
    saved = scratch('e15') / ('ft.json' if FREE_THREADED else 'gil.json')
    if os.environ.get('E15_RENDER') and not FREE_THREADED:
        results = json.loads(saved.read_text())
    else:
        results = measure()
        saved.write_text(json.dumps(results, indent=1))
        print(saved)
    if FREE_THREADED:
        return
    ft = json.loads(found.read_text()) if found.exists() else None
    if ft is not None and ft['knobs'] != results['knobs']:
        print('ignoring ft.json: recorded with other size knobs')
        ft = None
    render(results, ft)


if __name__ == '__main__':
    main()
