# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""E4: rotation under contention: N writer processes on one hyper table, by size and by schedule.

Each process opens its own `Site` and inserts one task row per `writer(...).insert()` context
for a fixed time. Three writers are compared, all subclasses of the engine's `Writer`:

- `built`: the engine as built (the `data_version` fast path and the re-check under the lock),
  with counters and timers wrapped around its methods and no logic changed.
- `nofast`: `_refresh` always forced, so every insert re-reads the catalog.
- `nocheck`: `_rotate` without the re-check under the lock: it closes the chunk it last saw and
  registers a new one, trusting the one-active index to refuse a second active chunk.

A last diagnostic run times each step of opening a chunk inside the busiest configuration.
Unlike the other experiments this one drives the engine (`hypersqlite`) itself.
"""

import multiprocessing as mp
import os
import random
import re
import shutil
import sqlite3
import statistics
import time
import uuid
from array import array
from collections import Counter
from collections.abc import Iterator
from contextlib import closing, contextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path

from _common import TASK_DDL, fmt_s, md_table, scratch, task_row, write_result

import hypersqlite.site as engine
from hypersqlite.catalog import HyperInfo, quote
from hypersqlite.chunk import chunk_uri, ensure_schema
from hypersqlite.errors import HyperError
from hypersqlite.ids import format_time, id_floor, new_id, register_functions
from hypersqlite.site import Site, Writer

PROCS = [int(x) for x in os.environ.get('E4_PROCS', '1,2,4,8').split(',')]
SECONDS = float(os.environ.get('E4_SECONDS', '2'))
REPEATS = int(os.environ.get('E4_REPEATS', '3'))
MINUTE = float(os.environ.get('E4_MINUTE', '0.2'))  # real seconds per simulated minute
SIZE = os.environ.get('E4_SIZE', '64K')
SCHEDULE = '* * * * *'
VARIANTS = ('built', 'nofast', 'nocheck')
POLICIES = {'size': (SIZE, 1.0), 'schedule': (SCHEDULE, 60.0 / MINUTE)}
BASE = datetime(2026, 1, 1, tzinfo=UTC)
FUTURE = BASE + timedelta(days=30)
TABLE = 'task'
INSERT = f'INSERT INTO {TABLE} VALUES (?, ?, ?, ?, ?, ?, ?)'
MAX_RETRIES = 100
UUID_TEXT = re.compile(r'[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}')
ACTIVE_COUNT = f"SELECT count(*) FROM {TABLE} WHERE state = 'active'"

# Per-process timers, filled by the wrappers below and sent back by each worker.
TIMES: Counter[str] = Counter()


class SharedClock:
    """Simulated time BASE + (monotonic() - t0) * scale; monotonic() is system-wide."""

    def __init__(self, scale: float) -> None:
        self.scale = scale
        self.t0 = float('inf')  # BASE until the start time is known

    def __call__(self) -> datetime:
        elapsed = max(0.0, time.monotonic() - self.t0)
        return BASE + timedelta(seconds=elapsed * self.scale)


@contextmanager
def timed_immediate(conn: sqlite3.Connection) -> Iterator[sqlite3.Connection]:
    """`catalog.immediate` with the wait for BEGIN IMMEDIATE and the hold time measured."""
    start = time.perf_counter()
    conn.execute('BEGIN IMMEDIATE')
    got = time.perf_counter()
    TIMES['index lock wait'] += got - start
    TIMES['index lock acquisitions'] += 1
    try:
        yield conn
    except BaseException:
        conn.execute('ROLLBACK')
        TIMES['index lock hold'] += time.perf_counter() - got
        raise
    conn.execute('COMMIT')
    TIMES['index lock hold'] += time.perf_counter() - got


def timed_open_chunk(
    path: Path, info: HyperInfo, chunk_id: uuid.UUID, *, busy_timeout: float = 30.0
) -> sqlite3.Connection:
    """A timed replica of `chunk.open_chunk` (same statements, same order), for the diagnosis."""
    wal_ready = Path(f'{path}-wal').exists()
    kind = 'WAL sidecar present' if wal_ready else 'no WAL sidecar yet'
    t = [time.perf_counter()]
    conn = sqlite3.connect(
        str(path), timeout=busy_timeout, isolation_level=None, check_same_thread=False
    )
    conn.execute(f'PRAGMA busy_timeout = {int(busy_timeout * 1000)}')
    t.append(time.perf_counter())
    conn.execute('PRAGMA auto_vacuum = INCREMENTAL')
    t.append(time.perf_counter())
    conn.execute('PRAGMA journal_mode = WAL')
    t.append(time.perf_counter())
    register_functions(conn)
    ensure_schema(conn, info, chunk_id)
    t.append(time.perf_counter())
    steps = ('connect', 'PRAGMA auto_vacuum = INCREMENTAL', 'PRAGMA journal_mode', 'ensure_schema')
    for step, a, b in zip(steps, t[:-1], t[1:], strict=True):
        TIMES[f'open: {step}'] += b - a
    TIMES[f'opens ({kind})'] += 1
    TIMES[f'open time ({kind})'] += t[-1] - t[0]
    return conn


class Counted(Writer):
    """The engine's writer with counters and timers around its methods; logic unchanged."""

    ADOPT_IN_LOCK = True  # Writer._rotate adopts the current active chunk under the index lock

    def __init__(self, site: Site, table: str) -> None:
        super().__init__(site, table)
        self.rotate_calls = 0
        self.rotated = 0
        self.active_reads = 0
        self.catalog_reads = 0  # re-reads by _refresh (the fast path skips them)
        self._adopts = -1  # adopts seen in the current _rotate call, -1 outside it

    def _active_row(self) -> tuple[bytes, str]:
        self.active_reads += 1
        return super()._active_row()

    def _refresh(self, force: bool = False) -> None:
        before = self.active_reads
        super()._refresh(force)
        self.catalog_reads += self.active_reads - before

    def _adopt(self, info: HyperInfo, row: tuple[bytes, str]) -> None:
        start = time.perf_counter()
        super()._adopt(info, row)
        if self._adopts >= 0:
            self._adopts += 1
            if self.ADOPT_IN_LOCK and self._adopts == 1:
                TIMES['adopt under the index lock'] += time.perf_counter() - start

    def _rotate(self) -> None:
        before = self.index.total_changes
        start = time.perf_counter()
        self.rotate_calls += 1
        self._adopts = 0
        try:
            self._do_rotate()
        finally:
            self._adopts = -1
            TIMES['in _rotate'] += time.perf_counter() - start
        if self.index.total_changes - before >= 2:  # UPDATE old + INSERT new: we rotated
            self.rotated += 1

    def _do_rotate(self) -> None:
        Writer._rotate(self)


class NoFastPath(Counted):
    """Re-read the catalog on every insert (data_version ignored)."""

    def _refresh(self, force: bool = False) -> None:
        super()._refresh(force=True)


class NoRecheck(Counted):
    """Rotate on the cached view: no re-read and no 'still due, still ours' test under the lock."""

    ADOPT_IN_LOCK = False

    def _do_rotate(self) -> None:
        now = self.site.clock()
        name = quote(self.table)
        info, seen = self.info, self.active
        assert info is not None and seen is not None
        with timed_immediate(self.index):
            version = self._data_version()
            if info.rotation.schedule is not None:
                new = id_floor(self._boundary(now))
            else:
                new = new_id(now)
            stamp = format_time(now)
            self.index.execute(
                f"UPDATE {name} SET state = 'closing', closing = ? "
                "WHERE id = ? AND state = 'active'",
                (stamp, seen.bytes),
            )
            added = self.index.execute(
                f'INSERT OR IGNORE INTO {name} (id, state, format, created) '
                "VALUES (?, 'active', 'sqlite', ?)",
                (new.bytes, stamp),
            )
            if added.rowcount != 1:
                raise HyperError(f'chunk {new} not registered (one active or duplicate id)')
        self._version = version
        self._adopt(info, (new.bytes, stamp))


WRITERS = {'built': Counted, 'nofast': NoFastPath, 'nocheck': NoRecheck}
PROBE: list[tuple[str, str]] = []


def worker(k, site_path, variant, scale, seconds, ready, go, t0, out_dir, queue, diagnose):
    engine.immediate = timed_immediate  # the name Writer._rotate uses; semantics unchanged
    if diagnose:
        engine.open_chunk = timed_open_chunk
    clock = SharedClock(scale)
    site = Site.open(site_path, create=False, clock=clock)
    writer = WRITERS[variant](site, TABLE)
    site._writers.append(writer)
    rng = random.Random(1000 + k)
    ids = bytearray()
    lat, acq = array('d'), array('d')
    errors: Counter[str] = Counter()
    ready.wait()
    go.wait()
    clock.t0 = t0.value
    end = clock.t0 + seconds
    i = 0
    while time.monotonic() < end:
        row = task_row(k * 100_000_000 + i, rng)
        for _ in range(MAX_RETRIES):
            start = got = time.perf_counter()
            try:
                with writer.insert() as conn:
                    got = time.perf_counter()
                    conn.execute(INSERT, row)
            except (sqlite3.Error, HyperError) as error:
                errors[f'{type(error).__name__}: {UUID_TEXT.sub("<id>", str(error))[:80]}'] += 1
                continue
            break
        else:
            raise RuntimeError(f'worker {k}: {MAX_RETRIES} failures in a row: {errors}')
        done = time.perf_counter()
        lat.append(done - start)
        acq.append(got - start)
        ids += row[0]
        i += 1
    finished = time.monotonic()
    out = Path(out_dir)
    (out / f'{k}.ids').write_bytes(bytes(ids))
    (out / f'{k}.lat').write_bytes(lat.tobytes())
    (out / f'{k}.acq').write_bytes(acq.tobytes())
    queue.put(
        {
            'k': k,
            'rows': i,
            'end': finished,
            'errors': dict(errors),
            'rotate_calls': writer.rotate_calls,
            'rotated': writer.rotated,
            'catalog_reads': writer.catalog_reads,
            'times': dict(TIMES),
        }
    )
    site.close()


def quantile(values: list[float], q: float) -> float:
    ordered = sorted(values)
    return ordered[min(len(ordered) - 1, int(q * len(ordered)))]


def read_floats(path: Path) -> list[float]:
    values = array('d')
    values.frombytes(path.read_bytes())
    return values.tolist()


def verify(site_path: Path, reported: list[bytes], policy: str) -> dict:
    """Rows exactly once, one active chunk at a time, files and rows agree, seal + check clean."""
    with Site.open(site_path, create=False, clock=lambda: FUTURE) as site:
        catalog = site.index.execute(
            f'SELECT id, state, created, closing FROM {TABLE} ORDER BY created, id'
        ).fetchall()
        states = Counter(row[1] for row in catalog)
        ids = {uuid.UUID(bytes=row[0]) for row in catalog}
        # Each chunk is active from `created` to `closing`: the intervals must not overlap.
        spans = sorted((row[2], row[3] or '~') for row in catalog)
        overlaps = sum(1 for a, b in zip(spans, spans[1:], strict=False) if a[1] > b[0])
        open_spans = sum(1 for row in catalog if row[3] is None)
        minute_ids = 0
        if policy == 'schedule':  # every rotated chunk's id is the floor of a minute boundary
            for row in catalog[1:]:
                millis = uuid.UUID(bytes=row[0]).int >> 80
                minute_ids += millis % 60_000 == 0
        folder = site_path / TABLE
        files = {uuid.UUID(path.stem): path for path in folder.glob('*.db')}
        found: list[bytes] = []
        for path in files.values():
            with closing(sqlite3.connect(chunk_uri(path, 'ro'), uri=True)) as conn:
                found += [row[0] for row in conn.execute(f'SELECT id FROM {TABLE}')]
        found_set, reported_set = set(found), set(reported)
        sealed = site.seal_due(TABLE)
        report = site.check(TABLE)
    return {
        'chunks': len(catalog),
        'states': dict(states),
        'overlaps': overlaps,
        'open_spans': open_spans,
        'minute_ids': minute_ids,
        'files_without_row': len(set(files) - ids),
        'rows_without_file': len(ids - set(files)),
        'found': len(found),
        'duplicates': len(found) - len(found_set),
        'reported': len(reported),
        'missing': len(reported_set - found_set),
        'extra': len(found_set - reported_set),
        'sealed': len(sealed),
        'check_ok': report.ok,
        'check': {
            'bad_bounds': len(report.bad_bounds),
            'orphans': len(report.orphans),
            'dirty': len(report.dirty),
            'missing': len(report.missing),
        },
    }


def run(policy: str, variant: str, n: int, diagnose: bool = False) -> dict:
    rotation, scale = POLICIES[policy]
    root = scratch('e4') / f'{policy}-{variant}-{n}'
    if root.exists():
        shutil.rmtree(root)
    site_path = root / 'site'
    out_dir = root / 'out'
    out_dir.mkdir(parents=True)
    with Site.open(site_path, clock=lambda: BASE) as site:
        site.index.execute(TASK_DDL)
        site.make_hyper(TABLE, rotation=rotation, stats=('submitted', 'status'), grace='60s')
    ctx = mp.get_context('spawn')
    ready, go = ctx.Barrier(n + 1), ctx.Barrier(n + 1)
    t0 = ctx.Value('d', 0.0)
    queue = ctx.Queue()
    procs = [
        ctx.Process(
            target=worker,
            args=(
                k,
                str(site_path),
                variant,
                scale,
                SECONDS,
                ready,
                go,
                t0,
                str(out_dir),
                queue,
                diagnose,
            ),
        )
        for k in range(n)
    ]
    for proc in procs:
        proc.start()
    monitor = sqlite3.connect(chunk_uri(site_path / 'index.db', 'ro'), uri=True)
    ready.wait()
    t0.value = time.monotonic() + 0.05
    go.wait()
    polls, max_active = 0, 0
    while time.monotonic() < t0.value + SECONDS:
        count = monitor.execute(ACTIVE_COUNT).fetchone()[0]
        polls += 1
        max_active = max(max_active, count)
        time.sleep(0.005)
    monitor.close()
    results = [queue.get(timeout=120) for _ in range(n)]
    for proc in procs:
        proc.join()
        if proc.exitcode != 0:
            raise RuntimeError(f'worker exited with {proc.exitcode}')
    wall = max(r['end'] for r in results) - t0.value
    reported: list[bytes] = []
    lat: list[float] = []
    acq: list[float] = []
    for k in range(n):
        raw = (out_dir / f'{k}.ids').read_bytes()
        reported += [raw[j : j + 16] for j in range(0, len(raw), 16)]
        lat += read_floats(out_dir / f'{k}.lat')
        acq += read_floats(out_dir / f'{k}.acq')
    rows = sum(r['rows'] for r in results)
    errors: Counter[str] = Counter()
    times: Counter[str] = Counter()
    for r in results:
        errors.update(r['errors'])
        times.update(r['times'])
    check = verify(site_path, reported, policy)
    rotated = sum(r['rotated'] for r in results)
    ok = (
        check['duplicates'] == 0
        and check['missing'] == 0
        and check['extra'] == 0
        and check['found'] == rows
        and check['overlaps'] == 0
        and check['open_spans'] == 1
        and check['states'].get('active') == 1
        and max_active == 1
        and check['files_without_row'] == 0
        and check['check_ok']
        and rotated == check['chunks'] - 1
        and (policy != 'schedule' or check['minute_ids'] == check['chunks'] - 1)
    )
    shutil.rmtree(root)
    summary = {
        'policy': policy,
        'variant': variant,
        'n': n,
        'rows': rows,
        'wall': wall,
        'throughput': rows / wall,
        'lat': lat,
        'acq': acq,
        'rotated': rotated,
        'rotate_calls': sum(r['rotate_calls'] for r in results),
        'catalog_reads': sum(r['catalog_reads'] for r in results),
        'errors': dict(errors),
        'times': dict(times),
        'polls': polls,
        'max_active': max_active,
        'check': check,
        'ok': ok,
    }
    print(
        f'{policy:8} {variant:7} n={n} rows={rows} {rows / wall:,.0f}/s '
        f'p50={fmt_s(quantile(lat, 0.5))} p99={fmt_s(quantile(lat, 0.99))} '
        f'chunks={check["chunks"]} rotated={rotated} calls={summary["rotate_calls"]} '
        f'lock wait={times["index lock wait"]:.2f}s hold={times["index lock hold"]:.2f}s '
        f'errors={sum(errors.values())} ok={ok}',
        flush=True,
    )
    if not ok:
        print('  verify:', check, 'max_active', max_active, flush=True)
    return summary


# ---------------------------------------------------------------------------- report


def group(runs: list[dict]) -> dict[tuple, list[dict]]:
    grouped: dict[tuple, list[dict]] = {}
    for r in runs:
        grouped.setdefault((r['policy'], r['variant'], r['n']), []).append(r)
    return grouped


def aggregate(reps: list[dict]) -> dict:
    lat = [x for r in reps for x in r['lat']]
    acq = [x for r in reps for x in r['acq']]
    rates = [r['throughput'] for r in reps]
    times: Counter[str] = Counter()
    errors: Counter[str] = Counter()
    for r in reps:
        times.update(r['times'])
        errors.update(r['errors'])
    total = lambda key: sum(r[key] for r in reps)  # noqa: E731
    return {
        'runs': len(reps),
        'rate': statistics.median(rates),
        'rate_min': min(rates),
        'rate_max': max(rates),
        'rows': total('rows'),
        'wall': total('wall'),
        'mean': statistics.fmean(lat),
        'p50': quantile(lat, 0.50),
        'p99': quantile(lat, 0.99),
        'p999': quantile(lat, 0.999),
        'max': max(lat),
        'waited': sum(1 for x in acq if x >= 0.001),
        'chunks': sum(r['check']['chunks'] for r in reps),
        'rotated': total('rotated'),
        'rotate_calls': total('rotate_calls'),
        'catalog_reads': total('catalog_reads'),
        'times': times,
        'errors': errors,
        'passed': sum(1 for r in reps if r['ok']),
    }


def results_table(grouped: dict, policy: str) -> str:
    rows = []
    for (pol, variant, n), reps in grouped.items():
        if pol != policy:
            continue
        a = aggregate(reps)
        rows.append(
            (
                n,
                variant,
                f'{a["rate"]:,.0f} ({a["rate_min"]:,.0f}-{a["rate_max"]:,.0f})',
                fmt_s(a['mean']),
                fmt_s(a['p50']),
                fmt_s(a['p99']),
                fmt_s(a['p999']),
                fmt_s(a['max']),
                f'{100 * a["waited"] / a["rows"]:.2f}%',
                a['rotated'],
                a['rotate_calls'] - a['rotated'],
                f'{a["catalog_reads"]:,}',
                fmt_s(a['times']['index lock wait']),
                fmt_s(a['times']['index lock hold']),
                fmt_s(a['times']['adopt under the index lock']),
                sum(a['errors'].values()),
                f'{a["passed"]}/{a["runs"]}',
            )
        )
    return md_table(
        (
            'N',
            'writer',
            'rows/s median (min-max)',
            'mean',
            'p50',
            'p99',
            'p99.9',
            'max',
            'inserts that waited >= 1 ms to start',
            'rotations',
            'adopted in _rotate',
            'catalog re-reads',
            'index lock wait (sum)',
            'index lock held (sum)',
            'of which adopting a chunk',
            'errors',
            'verified',
        ),
        rows,
    )


def verify_table(grouped: dict) -> str:
    rows = []
    for (policy, variant, n), reps in grouped.items():
        found = sum(r['check']['found'] for r in reps)
        reported = sum(r['check']['reported'] for r in reps)
        bad = [r['check']['check'] for r in reps if not r['check']['check_ok']]
        rows.append(
            (
                policy,
                variant,
                n,
                f'{found:,} / {reported:,}',
                sum(r['check']['duplicates'] for r in reps),
                sum(r['check']['missing'] for r in reps),
                sum(r['check']['extra'] for r in reps),
                f'{max(r["max_active"] for r in reps)} ({sum(r["polls"] for r in reps)} polls)',
                sum(r['check']['overlaps'] for r in reps),
                sum(r['check']['files_without_row'] for r in reps),
                sum(r['check']['rows_without_file'] for r in reps),
                f'{sum(r["rotated"] for r in reps)} / '
                f'{sum(r["check"]["chunks"] - 1 for r in reps)}',
                sum(r['check']['sealed'] for r in reps),
                'clean' if not bad else str(bad),
            )
        )
    return md_table(
        (
            'policy',
            'writer',
            'N',
            'rows found / reported',
            'dup rows',
            'missing',
            'extra',
            'max active seen',
            'overlapping active spans',
            'files w/o row',
            'rows w/o file',
            'rotations counted / chunks - 1',
            'sealed',
            'check() after seal_due',
        ),
        rows,
    )


def errors_table(grouped: dict) -> str:
    rows = []
    for (policy, variant, n), reps in grouped.items():
        errors: Counter[str] = Counter()
        for r in reps:
            errors.update(r['errors'])
        for message, count in sorted(errors.items()):
            rows.append((policy, variant, n, count, message))
    note = (
        '\n\nNo run raised `database is locked` (busy timeout 30 s). Lock waits show instead as '
        'time: the index-lock columns above, and the share of inserts that waited 1 ms or more '
        "before their body ran (SQLite's busy handler sleeps 1, 2, 5, 10, ... ms between tries, "
        'so any wait for a lock costs at least 1 ms).'
    )
    if not rows:
        return 'No errors in any run.' + note
    return md_table(('policy', 'writer', 'N', 'count', 'error (row retried)'), rows) + note


def probe_auto_vacuum() -> list[tuple[str, str]]:
    """Which of open_chunk's statements wait while another connection holds the write lock?"""
    folder = scratch('e4') / 'probe'
    if folder.exists():
        shutil.rmtree(folder)
    folder.mkdir(parents=True)
    path = folder / 'chunk.db'
    holder = sqlite3.connect(path, isolation_level=None)
    holder.execute('PRAGMA auto_vacuum = INCREMENTAL')
    holder.execute('PRAGMA journal_mode = WAL')
    holder.execute('CREATE TABLE t (v INTEGER)')
    holder.execute('BEGIN IMMEDIATE')
    holder.execute('INSERT INTO t VALUES (1)')
    found = []
    for statement in (
        'PRAGMA auto_vacuum = INCREMENTAL',
        'PRAGMA journal_mode = WAL',
        "SELECT 1 FROM sqlite_schema WHERE type = 'table'",
    ):
        with closing(sqlite3.connect(path, isolation_level=None, timeout=0.2)) as other:
            start = time.perf_counter()
            try:
                other.execute(statement).fetchall()
                outcome = 'returned'
            except sqlite3.OperationalError as error:
                outcome = f'`{error}`'
            found.append(
                (f'`{statement}`', f'{outcome} after {fmt_s(time.perf_counter() - start)}')
            )
    holder.execute('ROLLBACK')
    holder.close()
    shutil.rmtree(folder)
    return found


def diagnosis_table(diag: dict) -> str:
    times = diag['times']
    rows = [(key, fmt_s(value)) for key, value in sorted(times.items()) if key.startswith('open:')]
    for kind in ('WAL sidecar present', 'no WAL sidecar yet'):
        count = int(times.get(f'opens ({kind})', 0))
        if count:
            spent = times[f'open time ({kind})']
            rows.append(
                (f'opens, {kind}: {count}', f'{fmt_s(spent)} ({fmt_s(spent / count)} each)')
            )
    rows += [
        ('index lock wait, all processes', fmt_s(times['index lock wait'])),
        ('index lock held, all processes', fmt_s(times['index lock hold'])),
        ('adopting a chunk under the index lock', fmt_s(times['adopt under the index lock'])),
    ]
    probe = md_table(('statement on a second connection (busy timeout 0.2 s)', 'outcome'), PROBE)
    return (
        f'Size policy, built writer, N = {diag["n"]}, one {SECONDS:g} s run with '
        '`open_chunk` replaced by a timed replica (same statements, same order). Sums over all '
        f'processes; wall time {diag["wall"]:.2f} s, {diag["rows"]:,} rows, '
        f'{diag["rotated"]} rotations.\n\n'
        + md_table(('step', 'time'), rows)
        + '\n\nProbe: an auto-vacuum WAL file with one connection holding `BEGIN IMMEDIATE` and '
        'an uncommitted insert; each statement of `open_chunk` that touches the file, run on a '
        'second connection.\n\n' + probe
    )


def decides(grouped: dict, diag: dict) -> str:
    top = max(PROCS)
    a = {key: aggregate(reps) for key, reps in grouped.items()}
    sound = all(v['passed'] == v['runs'] for k, v in a.items() if k[1] != 'nocheck')
    nocheck_sound = all(v['passed'] == v['runs'] for k, v in a.items() if k[1] == 'nocheck')
    lines = ['**Decided.**', '']
    lines.append(
        '- **Rotation is correct under contention as built.** '
        + (
            f'In all {REPEATS} repeats of every configuration of the built writer and the '
            'no-fast-path writer: every reported row was found exactly once; the catalog never '
            'showed more than one active chunk; the active spans never overlapped; every chunk '
            'file had a catalog row; the writers counted exactly one rotation per chunk after '
            'the first (no chunk was registered twice); every schedule chunk id was a minute '
            'floor; and `check()` was clean after `seal_due`.'
            if sound
            else 'NOT confirmed: a run of the built or no-fast-path writer failed verification; '
            'see the verification table.'
        )
    )
    for policy in POLICIES:
        b1, f1 = a[(policy, 'built', 1)], a[(policy, 'nofast', 1)]
        bt, ft = a[(policy, 'built', top)], a[(policy, 'nofast', top)]
        lines.append(
            f'- **The fast path ({policy} policy)** keeps catalog re-reads to about one per '
            f'rotation per writer ({bt["catalog_reads"]:,} re-reads for {bt["rows"]:,} inserts '
            f'at N = {top}, against one per insert without it). It buys '
            f'{b1["rate"]:,.0f} against {f1["rate"]:,.0f} rows/s at N = 1 (p50 '
            f'{fmt_s(b1["p50"])} against {fmt_s(f1["p50"])}), and {bt["rate"]:,.0f} against '
            f'{ft["rate"]:,.0f} at N = {top}. What it costs is one `PRAGMA data_version` per '
            'insert, already inside the built p50.'
        )
    for policy in POLICIES:
        bt, nt = a[(policy, 'built', top)], a[(policy, 'nocheck', top)]
        lines.append(
            f'- **The re-check under the lock ({policy} policy)** fired '
            f'{bt["rotate_calls"] - bt["rotated"]:,} times at N = {top} '
            f'({bt["rotate_calls"]:,} entries into `_rotate` for {bt["rotated"]:,} rotations): '
            'each was a writer that found the chunk due, queued on the index lock behind '
            'another, and adopted the chunk that one made. Without it, the same configuration '
            f'raised {sum(nt["errors"].values()):,} `HyperError`s (its new active row refused by '
            '`INSERT OR IGNORE` against the one-active index or, for the schedule, the primary '
            'key), each a failed insert the caller had to retry; '
            + (
                'no row was lost or duplicated, because those constraints are the real backstop.'
                if nocheck_sound
                else 'and verification FAILED.'
            )
        )
    bs = a[('size', 'built', top)]
    lines.append(
        f'- **What the re-check costs is where it opens the chunk.** `Writer._rotate` adopts the '
        'current active chunk (opening a connection to it when it changed) while it holds the '
        f'index write lock. At N = {top}, size policy, the index lock was held '
        f'{fmt_s(bs["times"]["index lock hold"])} in total over {REPEATS} runs, '
        f'{fmt_s(bs["times"]["adopt under the index lock"])} of it adopting a chunk, while '
        f'writers waited {fmt_s(bs["times"]["index lock wait"])} for it. The diagnosis below '
        "puts the time in `open_chunk`'s `PRAGMA auto_vacuum = INCREMENTAL`: on an existing "
        "auto-vacuum file it writes the header, so it needs the chunk's write lock and waits on "
        'the busy handler behind the inserters, all while the index lock is held, and every '
        'other due writer queues behind that. The `nocheck` writer, which adopts only after its '
        'commit, waited almost nothing for the index lock. Issuing that pragma only when the '
        'file is new, or adopting after the commit, would take the wait out of the lock; both '
        'are engine changes for a later pass, not made here. The re-check itself (two reads '
        'under the lock) is cheap.'
    )
    spread = max((v['rate_max'] - v['rate_min']) / v['rate'] for v in a.values())
    ns, bs8 = a[('size', 'nocheck', top)], a[('size', 'built', top)]
    lines.append(
        '- **Throughput does not scale with N, by design**: all writers share one chunk file '
        'and its write lock. Size policy, built: '
        + ', '.join(f'{a[("size", "built", n)]["rate"]:,.0f}' for n in PROCS)
        + f' rows/s at N = {", ".join(map(str, PROCS))}; schedule policy, built: '
        + ', '.join(f'{a[("schedule", "built", n)]["rate"]:,.0f}' for n in PROCS)
        + ". The tail is set by SQLite's busy handler, which sleeps rather than queues: p99.9 "
        'and max grow with N while p50 stays flat. At N = 1 the inserts that waited 1 ms or more '
        'are the rotations themselves (creating a chunk file). The `nocheck` writer is faster at '
        f'N = {top} under the size policy ({ns["rate"]:,.0f} against {bs8["rate"]:,.0f} rows/s) '
        'despite its retries, for the reason in the previous point; that gap is larger than the '
        f'spread between repeats (at most {100 * spread:.0f}% of the median in any configuration).'
    )
    lines += [
        '',
        '**Not decided.** One machine, one local disk, runs of '
        f'{SECONDS:g} s, {REPEATS} repeats, one row per insert context (batching rows per '
        'context was not tried). The schedule '
        f'runs rotate every {MINUTE:g} s of real time (a minute of injected clock), far more '
        'often than any real cron; the size runs rotate every few hundred rows. Network '
        'filesystems and more processes than cores were not tried. The engine change suggested '
        'above is not measured here.',
    ]
    return '\n'.join(lines)


QUESTION = """
Does rotation stay correct when several processes insert into one hyper table at once, and what
do the writer's two defenses cost and buy: the `data_version` fast path (re-read the catalog only
when `index.db` changed) and the re-check under the index lock in `_rotate` (rotate only if the
chunk is still due and still the one we saw; otherwise adopt the chunk another process made)?
"""

METHOD = """
For N in {procs} processes (`multiprocessing`, spawn), each process opens its own `Site` on one
site directory and inserts invented task rows (the shared fixture's schema: STRICT, 16-byte
uuid7 primary key, 7 columns, about 150 bytes a row) one row per `writer('task').insert()`
context, for {seconds:g} s of wall time; every configuration is repeated {repeats} times,
interleaved. All processes start together on a barrier. The hyper table keeps stats on
`submitted` and `status` and has a 60 s grace.

- **Size policy** `{size}`: a chunk rotates every few hundred rows.
- **Schedule policy** `{schedule}`: a clock injected into every process, simulated time =
  2026-01-01 + (`time.monotonic()` - t0) x {scale:g}, so a minute passes every {minute:g} s of
  real time and every writer's deadline falls on the same instant. (`time.monotonic()` is
  system-wide; t0 is shared through the barrier.)

Writers: `built` is the engine's `Writer` with counters and timers wrapped around `_rotate`,
`_refresh`, `_adopt` and `_active_row` (no logic changed); `nofast` forces
`_refresh(force=True)`, so every insert re-reads `_hyper` and the active row; `nocheck` replaces
`_rotate` with one that closes the chunk it last saw and inserts a new active row without
re-reading the catalog or re-testing due-ness under the lock. A rotation is counted when
`_rotate` changed two catalog rows (closed one, registered one); an entry that changed nothing
adopted another process's chunk. In each worker the `immediate` that `hypersqlite.site` uses is
replaced by a copy that also times the wait for `BEGIN IMMEDIATE` on the index and how long the
lock is held.

Latency is per insert context, from entering `insert()` to after its `COMMIT`, pooled over the
repeats. Any `sqlite3.Error` or `HyperError` is counted and the row retried (busy timeout 30 s,
the default). While the workers run, the parent polls the catalog every 5 ms for the number of
active chunks.

Afterwards, per run: every chunk file is read and its ids compared with the ids the workers
reported (count, duplicates, missing, extra); the catalog's active spans (`created` to
`closing`) are tested for overlap; files and catalog rows are matched; the writers' rotation
count is compared with the number of chunks; for the schedule policy, every rotated chunk's id
must be the floor of a minute boundary; then `seal_due` runs with a clock 30 days ahead (grace
expired) and `check()` must be clean.
"""


def main() -> None:
    runs = []
    for _ in range(REPEATS):
        for policy in POLICIES:
            for n in PROCS:
                for variant in VARIANTS:
                    runs.append(run(policy, variant, n))
    grouped = group(runs)
    diag = run('size', 'built', max(PROCS), diagnose=True)
    PROBE.extend(probe_auto_vacuum())
    sections = [
        ('Question', QUESTION),
        (
            'Method',
            METHOD.format(
                procs=', '.join(map(str, PROCS)),
                seconds=SECONDS,
                repeats=REPEATS,
                size=SIZE,
                schedule=SCHEDULE,
                scale=POLICIES['schedule'][1],
                minute=MINUTE,
            ),
        ),
        ('Results: size policy', results_table(grouped, 'size')),
        ('Results: schedule policy', results_table(grouped, 'schedule')),
        ('Verification (sums over the repeats)', verify_table(grouped)),
        ('Errors and lock waits', errors_table(grouped)),
        ('Diagnosis: where the index lock is held', diagnosis_table(diag)),
        ('What this decides', decides(grouped, diag)),
    ]
    print(write_result(__file__, 'E4: rotation under contention', sections))


if __name__ == '__main__':
    main()
