# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""E6: keeping a sealed chunk's bounds on update: triggers against recompute-on-exit, and crashes.

Part A measures update throughput on a sealed chunk for the engine's triggers, for recomputing
the touched columns' bounds when the write context ends (with and without indexes on them), for
the dirty cycle alone, and for a plain chunk with no stats. Part B kills a write context with
SIGKILL at three points and checks that planning stays conservative and `check(repair=True)`
restores exact bounds.

Unlike the other experiments this one drives the engine (`hypersqlite`) itself.
"""

import multiprocessing as mp
import os
import random
import shutil
import signal
import sqlite3
import statistics
import time
import uuid
from collections.abc import Callable, Iterator
from contextlib import closing
from datetime import UTC, datetime, timedelta
from pathlib import Path

from _common import (
    TASK_DDL,
    batched,
    fmt_bytes,
    fmt_s,
    md_table,
    scratch,
    task_rows,
    write_result,
)

from hypersqlite.catalog import HyperInfo, bound_columns, immediate, quote
from hypersqlite.chunk import chunk_path, chunk_uri, compute_bounds, open_chunk, read_bounds
from hypersqlite.predicate import Col
from hypersqlite.site import Site

SIZES = [int(x) for x in os.environ.get('E6_ROWS', '100000,1000000').split(',')]
BUDGET = float(os.environ.get('E6_BUDGET', '1'))  # seconds of timed contexts per config and pass
PASSES = int(os.environ.get('E6_PASSES', '3'))
CRASH_ROWS = int(os.environ.get('E6_CRASH_ROWS', '100000'))
TABLE = 'task'
STATS = ('status', 'exit_code', 'duration')  # the key (id) is added by make_hyper
COLSETS = {1: ('exit_code',), 3: ('exit_code', 'duration', 'status')}
BATCHES = (1, 100, 10_000)
MAX_CONTEXTS = {1: 500, 100: 100, 10_000: 5}
MIN_CONTEXTS = 3
METHODS = ('triggers', 'recompute', 'recompute+idx', 'dirty only', 'plain+open', 'plain')
BASE = datetime(2026, 1, 1, tzinfo=UTC)
CRASH_POINTS = ('after dirty + 1', 'mid-write, before chunk commit', 'after chunk commit')
CRASH_UPDATES = 50
MARK = 1000  # crash updates set exit_code >= MARK; the fixture's exit codes are 0..255


class ManualClock:
    def __init__(self, now: datetime) -> None:
        self.now = now

    def __call__(self) -> datetime:
        return self.now


# ---------------------------------------------------------------------------- fixtures


def template(n: int) -> tuple[Path, uuid.UUID]:
    """A site holding one sealed n-row chunk (and an empty active one), built by the engine."""
    root = scratch('e6') / f'template-{n}'
    marker = root / 'chunk'
    if marker.exists():
        return root / 'site', uuid.UUID(marker.read_text().strip())
    if root.exists():
        shutil.rmtree(root)
    clock = ManualClock(BASE)
    with Site.open(root / 'site', clock=clock) as site:
        site.index.execute(TASK_DDL)
        site.make_hyper(TABLE, rotation='@hourly', stats=STATS, grace='0s')
        writer = site.writer(TABLE)
        for batch in batched(task_rows(n, seed=6), 100_000):
            with writer.insert() as conn:
                conn.executemany(f'INSERT INTO {TABLE} VALUES (?, ?, ?, ?, ?, ?, ?)', batch)
        chunk_id = writer.active
        assert chunk_id is not None
        clock.now += timedelta(hours=1)
        with writer.insert():
            pass
        assert site.seal_due(TABLE) == [chunk_id]
    for path in (root / 'site' / 'index.db', chunk_path(root / 'site', TABLE, chunk_id)):
        with closing(sqlite3.connect(path)) as conn:
            conn.execute('PRAGMA wal_checkpoint(TRUNCATE)')
    marker.write_text(f'{chunk_id}\n')
    return root / 'site', chunk_id


def copy_site(source: Path, name: str) -> Path:
    target = scratch('e6') / 'work' / name
    if target.exists():
        shutil.rmtree(target)
    shutil.copytree(source, target)
    return target


def drop_triggers(path: Path) -> None:
    with closing(sqlite3.connect(path, autocommit=True)) as conn:
        names = [
            row[0] for row in conn.execute("SELECT name FROM sqlite_schema WHERE type = 'trigger'")
        ]
        for name in names:
            conn.execute(f'DROP TRIGGER {quote(name)}')


def chunk_ids(path: Path) -> list[bytes]:
    with closing(sqlite3.connect(chunk_uri(path, 'ro'), uri=True)) as conn:
        return [row[0] for row in conn.execute(f'SELECT id FROM {TABLE}')]


# ---------------------------------------------------------------------------- alternatives


def exact(conn: sqlite3.Connection, column: str) -> tuple:
    """min, max and NULL count of one column, as three separate statements."""
    col = quote(column)
    low = conn.execute(f'SELECT min({col}) FROM {TABLE}').fetchone()[0]
    high = conn.execute(f'SELECT max({col}) FROM {TABLE}').fetchone()[0]
    nulls = conn.execute(f'SELECT count(*) FROM {TABLE} WHERE {col} IS NULL').fetchone()[0]
    return low, high, nulls


class RecomputeSite(Site):
    """The engine's dirty cycle with no triggers: recompute the touched columns on exit.

    The recompute runs under the index lock, as the engine reads `_bounds` there: otherwise two
    writers could copy in the wrong order and leave bounds narrower than the rows.
    """

    columns: tuple[str, ...] = ()
    recompute = True
    lock_seconds: list[float]

    def _dirty_cycle(self, info: HyperInfo, chunk_id: uuid.UUID) -> Iterator[sqlite3.Connection]:
        name = quote(info.name)
        with immediate(self.index):
            self.index.execute(
                f'UPDATE {name} SET dirty = dirty + 1 WHERE id = ?', (chunk_id.bytes,)
            )
        conn = None
        try:
            conn = self._open_chunk(info, chunk_id)
            with immediate(conn):
                yield conn
        finally:
            start = time.perf_counter()
            with immediate(self.index):
                sets, params = ['dirty = dirty - 1'], []
                if conn is not None and self.recompute:
                    for column in self.columns:
                        for label, value in zip(
                            bound_columns(column), exact(conn, column), strict=True
                        ):
                            sets.append(f'{quote(label)} = ?')
                            params.append(value)
                self.index.execute(
                    f'UPDATE {name} SET {", ".join(sets)} WHERE id = ?', [*params, chunk_id.bytes]
                )
            self.lock_seconds.append(time.perf_counter() - start)
            if conn is not None:
                conn.close()


class DirtyOnlySite(RecomputeSite):
    """The dirty cycle with nothing to keep: what the protocol costs before any bounds work."""

    recompute = False


# ---------------------------------------------------------------------------- part A


def update_sql(columns: tuple[str, ...]) -> str:
    sets = ', '.join(f'{quote(c)} = ?' for c in columns)
    return f'UPDATE {TABLE} SET {sets} WHERE id = ?'


def new_values(rng: random.Random, columns: tuple[str, ...]) -> list:
    make = {
        'exit_code': lambda: rng.randint(0, 255),
        'duration': lambda: round(rng.uniform(0.5, 3600.0), 3),
        'status': lambda: rng.choice(('completed', 'failed')),
    }
    return [make[c]() for c in columns]


def timed_contexts(
    context: Callable[[str, list], None],
    ids: list[bytes],
    columns: tuple[str, ...],
    batch: int,
    rng: random.Random,
) -> dict:
    sql = update_sql(columns)
    times: list[float] = []
    spent = 0.0
    while len(times) < MAX_CONTEXTS[batch] and (len(times) < MIN_CONTEXTS or spent < BUDGET):
        params = [(*new_values(rng, columns), key) for key in rng.sample(ids, batch)]
        start = time.perf_counter()
        context(sql, params)
        elapsed = time.perf_counter() - start
        times.append(elapsed)
        spent += elapsed
    updates = batch * len(times)
    return {
        'contexts': len(times),
        'updates': updates,
        'seconds': spent,
        'per_second': updates / spent,
        'per_context': statistics.median(times),
    }


def measure_method(method: str, n: int, source: Path, chunk_id: uuid.UUID) -> dict:
    site_path = copy_site(source, f'{n}-{method.replace(" ", "_").replace("+", "_")}')
    chunk = chunk_path(site_path, TABLE, chunk_id)
    extra: dict = {}
    if method != 'triggers':
        drop_triggers(chunk)
    if method == 'recompute+idx':
        before = chunk.stat().st_size
        with closing(sqlite3.connect(chunk, autocommit=True)) as conn:
            start = time.perf_counter()
            for column in STATS:
                conn.execute(f'CREATE INDEX {quote("e6_" + column)} ON {TABLE} ({quote(column)})')
            extra['index_build'] = time.perf_counter() - start
            conn.execute('PRAGMA wal_checkpoint(TRUNCATE)')
        extra['index_growth'] = chunk.stat().st_size - before
    ids = chunk_ids(chunk)
    rng = random.Random(f'{n}-{method}')
    results: dict = {}
    lock: dict = {}
    site: Site | None = None
    plain: sqlite3.Connection | None = None
    info: HyperInfo | None = None
    if method == 'plain':
        plain = sqlite3.connect(chunk, autocommit=True, timeout=30.0)
        plain.execute('PRAGMA journal_mode = WAL')
    elif method == 'plain+open':
        with Site.open(site_path, create=False) as opened:
            info = opened.info(TABLE)
    else:
        cls = {'triggers': Site, 'recompute': RecomputeSite, 'recompute+idx': RecomputeSite}
        site = cls.get(method, DirtyOnlySite).open(site_path, create=False)
        if isinstance(site, RecomputeSite):
            site.lock_seconds = []

    def context(sql: str, params: list) -> None:
        if info is not None:  # the engine's chunk connection, opened per context
            with closing(open_chunk(chunk, info, chunk_id)) as conn:
                conn.execute('BEGIN IMMEDIATE')
                conn.executemany(sql, params)
                conn.execute('COMMIT')
        elif plain is not None:
            plain.execute('BEGIN IMMEDIATE')
            plain.executemany(sql, params)
            plain.execute('COMMIT')
        else:
            assert site is not None
            with site.write_chunk(TABLE, chunk_id) as conn:
                conn.executemany(sql, params)

    grid = [(ncols, batch) for ncols in COLSETS for batch in BATCHES]
    passes: dict = {key: [] for key in grid}
    holds: dict = {key: [] for key in grid}
    for number in range(PASSES):
        for ncols, batch in grid if number % 2 == 0 else reversed(grid):
            if isinstance(site, RecomputeSite):
                site.columns = COLSETS[ncols]
                site.lock_seconds = []
            passes[(ncols, batch)].append(timed_contexts(context, ids, COLSETS[ncols], batch, rng))
            if isinstance(site, RecomputeSite):
                holds[(ncols, batch)] += site.lock_seconds
    for key, runs in passes.items():
        rates = [run['per_second'] for run in runs]
        results[key] = {
            'per_second': statistics.median(rates),
            'min': min(rates),
            'max': max(rates),
            'contexts': sum(run['contexts'] for run in runs),
            'per_context': statistics.median(run['per_context'] for run in runs),
        }
        if holds[key]:
            lock[key] = statistics.median(holds[key])
        print(
            f'n={n} {method:13} cols={key[0]} batch={key[1]:>5} '
            f'{results[key]["per_second"]:>10,.0f} updates/s '
            f'({results[key]["min"]:,.0f}-{results[key]["max"]:,.0f}, '
            f'{results[key]["contexts"]} contexts)',
            flush=True,
        )
    verdict = ''
    if site is not None:
        report = site.check(TABLE)
        info = site.info(TABLE)
        stored = site.index.execute(
            f'SELECT {", ".join(quote(label) for c in STATS for label in bound_columns(c))}, '
            f'dirty FROM {TABLE} WHERE id = ?',
            (chunk_id.bytes,),
        ).fetchone()
        with closing(sqlite3.connect(chunk_uri(chunk, 'ro'), uri=True)) as conn:
            actual, _ = compute_bounds(conn, TABLE, info.stats)
        catalog = {c: tuple(stored[3 * i : 3 * i + 3]) for i, c in enumerate(STATS)}
        same = all(catalog[c] == actual[c] for c in STATS)
        verdict = (
            f'check() {"clean" if report.ok else "NOT clean"}, dirty = {stored[-1]}, '
            f'catalog bounds {"exact" if same else "wider than the rows (covering)"}'
        )
        if not report.ok:
            verdict += f' {report}'
        site.close()
    if plain is not None:
        plain.close()
    shutil.rmtree(site_path)
    return {'results': results, 'lock': lock, 'verdict': verdict, **extra}


def part_a() -> dict:
    measured: dict = {}
    for n in SIZES:
        source, chunk_id = template(n)
        for method in METHODS:
            measured[(n, method)] = measure_method(method, n, source, chunk_id)
    return measured


def table_a(measured: dict) -> str:
    rows = []
    for n in SIZES:
        for ncols in COLSETS:
            for batch in BATCHES:
                cells = [f'{n:,}', ncols, f'{batch:,}']
                for method in METHODS:
                    r = measured[(n, method)]['results'][(ncols, batch)]
                    cells.append(f'{r["per_second"]:,.0f} ({r["min"]:,.0f}-{r["max"]:,.0f})')
                trig = measured[(n, 'triggers')]['results'][(ncols, batch)]
                floor = measured[(n, 'plain')]['results'][(ncols, batch)]
                cells.append(f'{floor["per_second"] / trig["per_second"]:.2f}x')
                rows.append(cells)
    return md_table(
        ('rows', 'stats cols touched', 'updates/context', *METHODS, 'plain / triggers'), rows
    )


def table_context(measured: dict) -> str:
    rows = []
    for n in SIZES:
        for ncols in COLSETS:
            for batch in BATCHES:
                cells = [f'{n:,}', ncols, f'{batch:,}']
                for method in METHODS:
                    r = measured[(n, method)]['results'][(ncols, batch)]
                    cells.append(f'{fmt_s(r["per_context"])} ({r["contexts"]})')
                for method in ('recompute', 'recompute+idx'):
                    lock = measured[(n, method)]['lock'].get((ncols, batch))
                    cells.append(fmt_s(lock) if lock is not None else '')
                rows.append(cells)
    return md_table(
        (
            'rows',
            'cols',
            'updates/context',
            *METHODS,
            'index lock held on exit: recompute',
            'recompute+idx',
        ),
        rows,
    )


def table_checks(measured: dict) -> str:
    rows = []
    for n in SIZES:
        for method in METHODS:
            m = measured[(n, method)]
            note = m['verdict'] or 'no catalog (plain chunk)'
            if 'index_build' in m:
                note += (
                    f'; building 3 indexes took {fmt_s(m["index_build"])} and grew the file '
                    f'by {fmt_bytes(m["index_growth"])}'
                )
            rows.append((f'{n:,}', method, note))
    return md_table(('rows', 'method', 'after the run'), rows)


# ---------------------------------------------------------------------------- part B


def crash_child(site_path: str, chunk_hex: str, point: str, keys: list[bytes], ready) -> None:
    import hypersqlite.site as engine

    chunk_id = uuid.UUID(chunk_hex)
    site = Site.open(site_path, create=False)
    if point == CRASH_POINTS[2]:

        def hold(conn: sqlite3.Connection) -> None:  # replaces read_bounds in _dirty_cycle
            ready.set()
            time.sleep(600)

        engine.read_bounds = hold
    with site.write_chunk(TABLE, chunk_id) as conn:
        if point == CRASH_POINTS[0]:
            ready.set()
            time.sleep(600)
        conn.executemany(
            f'UPDATE {TABLE} SET exit_code = ? WHERE id = ?',
            [(MARK + j, key) for j, key in enumerate(keys)],
        )
        if point == CRASH_POINTS[1]:
            ready.set()
            time.sleep(600)
    ready.set()  # not reached when killed


def tracking_row(site: Site, chunk_id: uuid.UUID) -> dict:
    cursor = site.index.execute(f'SELECT * FROM {TABLE} WHERE id = ?', (chunk_id.bytes,))
    names = [d[0] for d in cursor.description]
    return dict(zip(names, cursor.fetchone(), strict=True))


def crash_case(point: str, source: Path, chunk_id: uuid.UUID) -> dict:
    site_path = copy_site(source, f'crash-{CRASH_POINTS.index(point)}')
    chunk = chunk_path(site_path, TABLE, chunk_id)
    keys = random.Random(point).sample(chunk_ids(chunk), CRASH_UPDATES)
    ctx = mp.get_context('spawn')
    ready = ctx.Event()
    proc = ctx.Process(target=crash_child, args=(str(site_path), str(chunk_id), point, keys, ready))
    proc.start()
    if not ready.wait(60):
        proc.kill()
        raise RuntimeError(f'child never reached {point!r}')
    os.kill(proc.pid, signal.SIGKILL)
    proc.join()
    out: dict = {'point': point, 'exitcode': proc.exitcode}
    predicate = Col('exit_code') >= MARK
    with Site.open(site_path, create=False) as site:
        info = site.info(TABLE)
        row = tracking_row(site, chunk_id)
        with closing(sqlite3.connect(chunk_uri(chunk, 'ro'), uri=True)) as conn:
            out['committed'] = conn.execute(
                f'SELECT count(*) FROM {TABLE} WHERE exit_code >= ?', (MARK,)
            ).fetchone()[0]
            out['chunk_bounds_before'] = (read_bounds(conn) or {}).get('exit_code')
        out['dirty_before'] = row['dirty']
        out['catalog_before'] = (row['exit_code_min'], row['exit_code_max'])
        out['kept_before'] = chunk_id in [ref.id for ref in site.plan(TABLE, predicate).chunks]
        before = site.check(TABLE)
        out['check_before'] = {
            'dirty': len(before.dirty),
            'bad_bounds': [problem for _, _, problem in before.bad_bounds],
        }
        repaired = site.check(TABLE, repair=True)
        out['repaired'] = chunk_id in repaired.repaired
        after = site.check(TABLE)
        row = tracking_row(site, chunk_id)
        with closing(sqlite3.connect(chunk_uri(chunk, 'ro'), uri=True)) as conn:
            actual, _ = compute_bounds(conn, TABLE, info.stats)
            chunk_bounds = read_bounds(conn) or {}
        catalog = {c: tuple(row[label] for label in bound_columns(c)) for c in info.stats}
        out['clean_after'] = after.ok
        out['dirty_after'] = row['dirty']
        out['exact_after'] = all(catalog[c] == actual[c] for c in info.stats)
        out['chunk_exact_after'] = all(chunk_bounds.get(c) == actual[c] for c in info.stats)
        out['catalog_after'] = (row['exit_code_min'], row['exit_code_max'])
        out['kept_after'] = chunk_id in [ref.id for ref in site.plan(TABLE, predicate).chunks]
        # The chunk and the index must be writable again: no lock left behind.
        with site.write_chunk(TABLE, chunk_id) as conn:
            conn.execute(f'UPDATE {TABLE} SET exit_code = 7 WHERE id = ?', (keys[0],))
        out['writable_after'] = tracking_row(site, chunk_id)['dirty'] == 0 and site.check(TABLE).ok
    shutil.rmtree(site_path)
    print('crash', out, flush=True)
    return out


def probe_open(source: Path, chunk_id: uuid.UUID, count: int = 300) -> list[tuple]:
    """Median cost of open_chunk, a one-row write, and close: alone, and with the file held open."""
    site_path = copy_site(source, 'probe-open')
    chunk = chunk_path(site_path, TABLE, chunk_id)
    with Site.open(site_path, create=False) as site:
        info = site.info(TABLE)
    rows = []
    for label in ('no other connection to the chunk', 'another connection holds the chunk open'):
        keeper = None
        if label.startswith('another'):
            keeper = sqlite3.connect(chunk)
            keeper.execute('SELECT count(*) FROM _meta').fetchone()
        steps: dict[str, list[float]] = {'open_chunk': [], 'write': [], 'close': []}
        for i in range(count):
            a = time.perf_counter()
            conn = open_chunk(chunk, info, chunk_id)
            b = time.perf_counter()
            conn.execute('BEGIN IMMEDIATE')
            conn.execute(f'UPDATE {TABLE} SET exit_code = 1 WHERE rowid = ?', (i + 1,))
            conn.execute('COMMIT')
            c = time.perf_counter()
            conn.close()
            d = time.perf_counter()
            steps['open_chunk'].append(b - a)
            steps['write'].append(c - b)
            steps['close'].append(d - c)
        if keeper is not None:
            keeper.close()
        rows.append((label, *(fmt_s(statistics.median(steps[k])) for k in steps)))
    shutil.rmtree(site_path)
    return rows


def part_b() -> list[dict]:
    source, chunk_id = template(CRASH_ROWS)
    return [crash_case(point, source, chunk_id) for point in CRASH_POINTS]


def table_b(cases: list[dict]) -> str:
    rows = []
    for c in cases:
        rows.append(
            (
                c['point'],
                c['exitcode'],
                c['committed'],
                c['dirty_before'],
                f'{c["catalog_before"][1]} / {c["chunk_bounds_before"][1]}',
                'kept' if c['kept_before'] else 'PRUNED',
                f'dirty {c["check_before"]["dirty"]}, bad bounds '
                f'{"; ".join(c["check_before"]["bad_bounds"]) or "none"}',
                'yes' if c['repaired'] else 'no',
                'clean' if c['clean_after'] else 'NOT clean',
                c['dirty_after'],
                'exact' if c['exact_after'] and c['chunk_exact_after'] else 'NOT exact',
                c['catalog_after'][1],
                'kept' if c['kept_after'] else 'pruned',
                'yes' if c['writable_after'] else 'no',
            )
        )
    return md_table(
        (
            'killed',
            'exit code',
            'rows with exit_code >= 1000 committed',
            'dirty',
            'exit_code max: catalog / chunk _bounds',
            'plan(exit_code >= 1000)',
            'check() before',
            'repaired',
            'check() after',
            'dirty after',
            'bounds after (catalog and _bounds)',
            'exit_code max after',
            'plan after repair',
            'next write ok',
        ),
        rows,
    )


# ---------------------------------------------------------------------------- report


def rate(measured: dict, n: int, method: str, ncols: int, batch: int) -> float:
    return measured[(n, method)]['results'][(ncols, batch)]['per_second']


def decides(measured: dict, cases: list[dict]) -> str:
    big = max(SIZES)
    t = {(c, b): rate(measured, big, 'triggers', c, b) for c in COLSETS for b in BATCHES}
    r = {(c, b): rate(measured, big, 'recompute', c, b) for c in COLSETS for b in BATCHES}
    ri = {(c, b): rate(measured, big, 'recompute+idx', c, b) for c in COLSETS for b in BATCHES}
    d = {(c, b): rate(measured, big, 'dirty only', c, b) for c in COLSETS for b in BATCHES}
    p = {(c, b): rate(measured, big, 'plain', c, b) for c in COLSETS for b in BATCHES}
    po = {(c, b): rate(measured, big, 'plain+open', c, b) for c in COLSETS for b in BATCHES}
    small = min(SIZES)
    rs = rate(measured, small, 'recompute', 1, 10_000)
    ts = rate(measured, small, 'triggers', 1, 10_000)
    us = lambda x: fmt_s(1 / x)  # noqa: E731
    crash_ok = all(
        c['exitcode'] == -signal.SIGKILL
        and c['dirty_before'] == 1
        and c['kept_before']
        and c['repaired']
        and c['clean_after']
        and c['dirty_after'] == 0
        and c['exact_after']
        and c['chunk_exact_after']
        and c['kept_after'] == (c['committed'] > 0)
        and c['writable_after']
        for c in cases
    )
    lock = measured[(big, 'recompute')]['lock']
    lock_idx = measured[(big, 'recompute+idx')]['lock']
    idx = measured[(big, 'recompute+idx')]
    lines = [
        '**Decided.**',
        '',
        f'At {big:,} rows (updates per second; the full tables are above):',
        '',
        f'- **Triggers cost little against the floor once a context does real work.** With '
        f'10,000 updates per context the triggers ran at {t[(1, 10_000)]:,.0f} (1 column) and '
        f'{t[(3, 10_000)]:,.0f} (3 columns) against a plain chunk with no stats at '
        f'{p[(1, 10_000)]:,.0f} and {p[(3, 10_000)]:,.0f}, and the dirty cycle with no bounds '
        f'work at {d[(1, 10_000)]:,.0f} and {d[(3, 10_000)]:,.0f}.',
        f'- **With one update per context the triggers are not the cost:** {t[(1, 1)]:,.0f} '
        f'with triggers ({us(t[(1, 1)])} a context), {d[(1, 1)]:,.0f} for the dirty cycle '
        f'alone ({us(d[(1, 1)])}), {po[(1, 1)]:,.0f} for a plain write that opens and closes '
        f'the chunk with `open_chunk` ({us(po[(1, 1)])}), {p[(1, 1)]:,.0f} on a persistent '
        f'connection ({us(p[(1, 1)])}); 1 column. Most of a small context is opening and '
        'closing the chunk connection; the two index transactions of the dirty cycle and the '
        'triggers each add far less. The probe above shows open and close are cheaper when '
        'another connection holds the file open, consistent with SQLite checkpointing and '
        'removing the WAL when the last connection closes and setting it up on the next open.',
        f'- **Recompute on exit without indexes loses at every batch size at {big:,} rows:** '
        f'{r[(1, 1)]:,.0f} / {r[(1, 100)]:,.0f} / {r[(1, 10_000)]:,.0f} for 1 column at 1 / '
        f'100 / 10,000 updates per context, against {t[(1, 1)]:,.0f} / {t[(1, 100)]:,.0f} / '
        f'{t[(1, 10_000)]:,.0f} with triggers (at {small:,} rows and 10,000 updates per context '
        f'the two are {"level" if abs(rs - ts) <= 0.1 * ts else "apart"}, {rs:,.0f} against '
        f'{ts:,.0f}); each exit is full scans of the chunk, '
        'and it '
        f'holds the index write lock for them (median '
        f'{fmt_s(lock.get((1, 1), 0.0))} for 1 column, {fmt_s(lock.get((3, 1), 0.0))} for 3), '
        'stalling every rotation and every other dirty cycle in the site meanwhile.',
        f'- **Recompute with indexes on the stats columns** ran at {ri[(1, 1)]:,.0f} / '
        f'{ri[(1, 100)]:,.0f} / {ri[(1, 10_000)]:,.0f} (1 column) and held the index lock for '
        f'{fmt_s(lock_idx.get((1, 1), 0.0))} to {fmt_s(lock_idx.get((3, 1), 0.0))}, but needs '
        f'three extra indexes per chunk ({fmt_s(idx["index_build"])} to build, '
        f'+{fmt_bytes(idx["index_growth"])} on disk at this size) that every insert and update '
        'must also maintain. Its one advantage is exact (shrinking) bounds; triggers only widen.',
        '- **Keep the triggers.** '
        + (
            'The crash tests passed at every kill point: the chunk stayed dirty (dirty = 1) and '
            'was kept by a plan whose predicate matches only the updated rows, whether or not '
            'those rows had committed; `check(repair=True)` then left `check()` clean, dirty = 0, '
            'catalog and `_bounds` equal to exact bounds, the plan pruning the chunk only when '
            'the rows had rolled back, and the next write context working.'
            if crash_ok
            else 'BUT at least one crash case failed: see the crash table.'
        ),
        '',
        f'**Not decided.** {PASSES} passes on one machine and one local disk, warm OS cache, a '
        f'{BUDGET:g} s budget per configuration and pass (the context counts are in the second '
        'table); the plain floor at 1 update per context varies most between passes (see its '
        'range), the engine rows little. '
        'Updated values stay mostly inside the existing range, so triggers rarely widen; '
        'that does not change their cost (each fires an `UPDATE _bounds` by primary key per row '
        'and column regardless). The per-context overhead (a new chunk connection, two index '
        'transactions) is the larger cost for small contexts and is the thing to shave if '
        'single-row updates to sealed chunks are common; that is a separate decision. '
        'Concurrent writers were not run here; the recompute variant would serialize them on the '
        'index lock for the duration of its scans. The crash tests use the engine only; the '
        'recompute variant keeps the same dirty protocol, so the same argument applies to it, '
        'untested. `check(repair=True)` sets dirty = 0 unconditionally, which is right after a '
        "crash but would clear a live writer's count if run concurrently with one.",
    ]
    return '\n'.join(lines)


QUESTION = """
A sealed chunk's bounds must keep covering its rows when rows are updated later. The engine keeps
them with triggers that widen a `_bounds` table inside each write, plus a dirty count in the
catalog for the duration of a write context. The alternative: no triggers, and on leaving the
write context recompute the touched columns' bounds and copy them. What does each cost per
update, and does the dirty protocol keep planning correct when a writer is killed?
"""

METHOD = """
**Part A.** A site with one sealed chunk of {sizes} task rows (the shared fixture's schema and
invented rows, inserted through `writer().insert()` in batches of 100,000, rotated, then sealed
by `seal_due`; stats on `status`, `exit_code`, `duration` and the key). For each method, a fresh
copy of the site; updates by primary key on random ids of the chunk, in contexts of 1, 100 and
10,000 updates (`executemany` inside one context), touching 1 stats column (`exit_code`) or 3
(`exit_code`, `duration`, `status`). New values stay in the existing ranges. The grid of
configurations runs {passes} times on the same copy, in alternating order (forward, reverse,
...); in each pass a configuration runs contexts until it has spent {budget:g} s in them (at
least {min_ctx}, at most {max_ctx} contexts for 1 / 100 / 10,000 updates). Throughput is updates
divided by the time inside the contexts; the tables give the median of the passes and their
range. The OS file cache is warm (the site was just copied); the SQLite page cache is the default.

- **triggers**: the engine as built, `site.write_chunk(table, chunk)`.
- **recompute**: triggers dropped from the copy; a `Site` subclass replaces `_dirty_cycle` so that
  on exit it runs, under the index write lock, separate `min`, `max` and `count(*) WHERE c IS
  NULL` queries for each touched column and copies them with `dirty - 1`. Everything else in
  `write_chunk` is the engine's.
- **recompute+idx**: the same, after `CREATE INDEX` on each of the three stats columns.
- **dirty only**: the same cycle with no bounds work at all, to separate the protocol's cost.
- **plain+open**: triggers dropped, no catalog; each context opens the chunk with the engine's
  `open_chunk` (as `write_chunk` does), `BEGIN IMMEDIATE`, updates, `COMMIT`, close.
- **plain**: the floor; triggers dropped, one persistent connection, `BEGIN IMMEDIATE`,
  updates, `COMMIT`; no catalog.

**Part B.** On a copy of a {crash_rows}-row sealed site per case, a spawned child opens its own
`Site` and runs `write_chunk` that sets `exit_code` to {mark} and above on {updates} rows (no
fixture row has an exit code above 255). The child signals the parent at one point and sleeps;
the parent sends SIGKILL. Points: inside the context before any write (after dirty + 1, chunk
`BEGIN IMMEDIATE` held); after the updates but before the chunk commits; after the chunk commits
but before the bounds copy (the child's `read_bounds` in `hypersqlite.site` is replaced by one
that signals and sleeps, so the kill lands inside the index transaction that would copy bounds
and decrement dirty; that copy and the decrement are one transaction, so there is no later
point to kill at). Then: the dirty count, whether `plan(exit_code >= {mark})` keeps the chunk,
`check()`, `check(repair=True)`, `check()` again, the catalog and `_bounds` against exact
bounds, the plan again, and one more write context.
"""


def main() -> None:
    measured = part_a()
    probe = probe_open(*template(min(SIZES)))
    cases = part_b()
    sections = [
        ('Question', QUESTION),
        (
            'Method',
            METHOD.format(
                sizes=' and '.join(f'{n:,}' for n in SIZES),
                budget=BUDGET,
                passes=PASSES,
                min_ctx=MIN_CONTEXTS,
                max_ctx=' / '.join(f'{MAX_CONTEXTS[b]}' for b in BATCHES),
                crash_rows=f'{CRASH_ROWS:,}',
                mark=MARK,
                updates=CRASH_UPDATES,
            ),
        ),
        ('Results: updates per second, median of passes (min-max)', table_a(measured)),
        (
            'Results: median time per context (contexts run), index lock hold on exit',
            table_context(measured),
        ),
        ('State after each run', table_checks(measured)),
        (
            'Where the per-context cost goes',
            f'Median of 300 contexts on a {min(SIZES):,}-row chunk with no triggers and no '
            'catalog: `open_chunk`, `BEGIN IMMEDIATE`, one update by rowid, `COMMIT`, close.\n\n'
            + md_table(('', 'open_chunk', 'write + commit', 'close'), probe),
        ),
        ('Crash tests', table_b(cases)),
        ('What this decides', decides(measured, cases)),
    ]
    print(write_result(__file__, 'E6: maintaining stats on sealed chunks', sections))


if __name__ == '__main__':
    main()
