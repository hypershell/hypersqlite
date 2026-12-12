# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""E2: a sqlite3 writer and a long DuckDB scan on one WAL chunk, in two processes and in one.

Part A puts the writer, a checkpoint monitor and the DuckDB reader in separate processes.
Part B puts a stdlib connection and DuckDB's bundled SQLite in the same process and tries to
provoke the POSIX advisory-lock hazard (closing one library's descriptor drops the other's locks).
The main process never holds a stdlib connection to a chunk while DuckDB has it open, except
where Part B does so on purpose.
"""

import multiprocessing as mp
import os
import random
import sqlite3
import statistics
import threading
import time
import uuid
from pathlib import Path

from _common import (
    build_task_chunk,
    cached_task_chunk,
    copy_db,
    duck,
    fmt_bytes,
    fmt_s,
    md_table,
    scratch,
    write_result,
)

ROWS = int(os.environ.get('E2_ROWS', 1_000_000))
SENTINELS = 100
WRITER_PAUSE = 0.002  # seconds between writer transactions
BEFORE, AFTER = 1.0, 2.0  # seconds of writing before and after the scan
SOAK_SECONDS = float(os.environ.get('E2_SOAK', 15))


# ---------------------------------------------------------------------------- child processes


def child_call(fn, *args):
    """Run `fn(*args)` in a fresh spawned process and return its result."""
    ctx = mp.get_context('spawn')
    with ctx.Pool(1) as pool:
        return pool.apply(fn, args)


def prepare_chunk(source: str, target: str) -> list[int]:
    """Copy the fixture and mark sentinel rows (host = 'sentinel', exit_code = 0)."""
    copy_db(Path(source), Path(target))
    con = sqlite3.connect(target, autocommit=True)
    n = con.execute('SELECT max(rowid) FROM task').fetchone()[0]
    rowids = [1 + k * (n - 1) // (SENTINELS - 1) for k in range(SENTINELS)]
    con.execute('BEGIN')
    con.executemany(
        "UPDATE task SET host = 'sentinel', exit_code = 0 WHERE rowid = ?", [(r,) for r in rowids]
    )
    con.execute('COMMIT')
    con.execute('PRAGMA wal_checkpoint(TRUNCATE)')
    con.close()
    return rowids


def appended_row(i: int) -> tuple:
    raw = uuid.uuid7().bytes
    return (raw, 'completed', '2026-01-01T00:00:00.000+00:00', i, 1.0, 'appended', f'--txn {i}')


def writer_main(path: str, rowids: list[int], stop, commits, out) -> None:
    """Commit small transactions until `stop`: bump every sentinel to i, append one row."""
    con = sqlite3.connect(path, autocommit=True, timeout=5.0)
    con.execute('PRAGMA synchronous=NORMAL')
    log = []
    i = 0
    params = [(r,) for r in rowids]
    while not stop.is_set():
        t0 = time.monotonic()
        try:
            con.execute('BEGIN IMMEDIATE')
            con.executemany(
                'UPDATE task SET exit_code = ? WHERE rowid = ?', [(i + 1, r) for (r,) in params]
            )
            con.execute('INSERT INTO task VALUES (?, ?, ?, ?, ?, ?, ?)', appended_row(i + 1))
            con.execute('COMMIT')
            i += 1
            commits.value = i
            log.append((t0, time.monotonic() - t0, ''))
        except sqlite3.Error as exc:
            if con.in_transaction:
                con.execute('ROLLBACK')
            log.append((t0, time.monotonic() - t0, f'{type(exc).__name__}: {exc}'))
        time.sleep(WRITER_PAUSE)
    con.close()
    out.put(log)


def monitor_main(path: str, stop, out) -> None:
    """Every 50 ms: WAL file size and `PRAGMA wal_checkpoint(PASSIVE)` from a third process."""
    con = sqlite3.connect(path, autocommit=True, timeout=0.0)
    wal = Path(f'{path}-wal')
    samples = []
    while not stop.is_set():
        t = time.monotonic()
        try:
            busy, log, done = con.execute('PRAGMA wal_checkpoint(PASSIVE)').fetchone()
        except sqlite3.Error as exc:
            busy, log, done = str(exc), -1, -1
        size = wal.stat().st_size if wal.exists() else 0
        samples.append((t, size, busy, log, done))
        time.sleep(0.05)
    con.close()
    out.put(samples)


def verify(path: str) -> dict:
    """Integrity check and counts from a fresh process; errors are returned as text."""
    queries = {
        'integrity': 'PRAGMA integrity_check',
        'rows': 'SELECT count(*) FROM task',
        'appended': "SELECT count(*) FROM task WHERE host = 'appended'",
        'max_appended': "SELECT max(exit_code) FROM task WHERE host = 'appended'",
    }
    result = {}
    try:
        con = sqlite3.connect(path, autocommit=True)
    except sqlite3.Error as exc:
        return dict.fromkeys(queries, f'{type(exc).__name__}: {exc}')
    for key, sql in queries.items():
        try:
            rows = con.execute(sql).fetchall()
            if key == 'integrity':
                lines = [r[0] for r in rows]
                result[key] = '; '.join(lines[:3]) + (
                    f' (+{len(lines) - 3} more)' if len(lines) > 3 else ''
                )
            else:
                result[key] = rows[0][0]
        except sqlite3.Error as exc:
            result[key] = f'{type(exc).__name__}: {exc}'
    con.close()
    return result


class Worker:
    """A stdlib sqlite3 connection in another process, driven by commands over a pipe."""

    def __init__(self, path: str) -> None:
        ctx = mp.get_context('spawn')
        self.conn, child = ctx.Pipe()
        self.proc = ctx.Process(target=worker_main, args=(path, child))
        self.proc.start()

    def __call__(self, *command):
        self.conn.send(command)
        ok, value = self.conn.recv()
        if not ok:
            return f'error: {value}'
        return value

    def close(self) -> None:
        self.conn.send(('stop',))
        self.proc.join()


def worker_main(path: str, conn) -> None:
    con = sqlite3.connect(path, autocommit=True, timeout=0.0)
    while True:
        command = conn.recv()
        try:
            match command:
                case ('stop',):
                    con.close()
                    conn.send((True, None))
                    return
                case ('insert', n, start):
                    con.execute('BEGIN IMMEDIATE')
                    con.executemany(
                        'INSERT INTO task VALUES (?, ?, ?, ?, ?, ?, ?)',
                        [appended_row(start + k) for k in range(n)],
                    )
                    con.execute('COMMIT')
                    conn.send((True, n))
                case ('checkpoint', mode):
                    conn.send((True, con.execute(f'PRAGMA wal_checkpoint({mode})').fetchone()))
                case ('count',):
                    conn.send((True, con.execute('SELECT count(*) FROM task').fetchone()[0]))
        except sqlite3.Error as exc:
            if con.in_transaction:
                con.execute('ROLLBACK')
            conn.send((False, f'{type(exc).__name__}: {exc}'))


# ---------------------------------------------------------------------------- part A


SCAN_SQL = """
SELECT
    min(exit_code) FILTER (WHERE host = 'sentinel') AS sentinel_min,
    max(exit_code) FILTER (WHERE host = 'sentinel') AS sentinel_max,
    count(DISTINCT exit_code) FILTER (WHERE host = 'sentinel') AS sentinel_values,
    count(*) FILTER (WHERE host = 'appended') AS appended,
    max(exit_code) FILTER (WHERE host = 'appended') AS appended_max,
    count(*) AS rows,
    sum(length(repeat(args, {repeat}))) AS work
FROM {table}
"""


def reader_variants(path: Path) -> list[tuple[str, list[str], str]]:
    attach = f"ATTACH '{path}' AS s (TYPE sqlite, READ_ONLY)"
    scan = f"sqlite_scan('{path}', 'task')"
    single = 'SET sqlite_disable_multithreaded_scans = true'
    return [
        ('sqlite_scan, multithreaded', [], scan),
        ('sqlite_scan, single thread', [single], scan),
        ('ATTACH READ_ONLY, multithreaded', [attach], 's.task'),
        ('ATTACH READ_ONLY, single thread', [single, attach], 's.task'),
    ]


def calibrate(path: Path, setup: list[str], table: str, target: float = 4.0) -> int:
    """`repeat` count that makes the scan take about `target` seconds with no writer."""
    repeat = 8
    con = duck()
    for statement in setup:
        con.execute(statement)
    while True:
        start = time.perf_counter()
        con.execute(SCAN_SQL.format(repeat=repeat, table=table)).fetchall()
        elapsed = time.perf_counter() - start
        if elapsed > target / 4 or repeat > 20_000:
            con.close()
            return max(1, int(repeat * target / elapsed))
        repeat *= 4


def phase_stats(log, samples, t_scan0, t_scan1, t_end) -> list[tuple]:
    rows = []
    for name, lo, hi in (
        ('before scan', -1e18, t_scan0),
        ('during scan', t_scan0, t_scan1),
        ('after scan', t_scan1, t_end),
    ):
        commits = [x for x in log if lo <= x[0] < hi]
        ok = [x[1] for x in commits if not x[2]]
        errors = [x[2] for x in commits if x[2]]
        span = max(1e-9, min(hi, t_end) - max(lo, log[0][0] if log else lo))
        mon = [s for s in samples if lo <= s[0] < hi]
        wal_max = max((s[1] for s in mon), default=0)
        logs = [s[3] for s in mon if isinstance(s[3], int) and s[3] >= 0]
        behind = [s[3] - s[4] for s in mon if isinstance(s[3], int) and s[3] >= 0]
        busy = sum(1 for s in mon if s[2] not in (0,))
        rows.append(
            (
                name,
                len(ok),
                f'{len(ok) / span:.0f}/s',
                fmt_s(statistics.median(ok)) if ok else '',
                fmt_s(sorted(ok)[int(0.99 * (len(ok) - 1))]) if ok else '',
                fmt_s(max(ok)) if ok else '',
                len(errors),
                fmt_bytes(wal_max),
                f'{min(logs, default=0)}–{max(logs, default=0)}',
                max(behind, default=0),
                f'{busy}/{len(mon)}',
            )
        )
    return rows


def part_a(source: Path, work: Path) -> tuple[list, list, list]:
    ctx = mp.get_context('spawn')
    results, phases, calib = [], [], []
    for label, setup, table_tpl in reader_variants(work / 'a.db'):
        path = work / 'a.db'
        rowids = child_call(prepare_chunk, str(source), str(path))
        repeat = calibrate(path, setup, table_tpl)
        calib.append((label, repeat))
        child_call(prepare_chunk, str(source), str(path))  # fresh again after calibration
        stop = ctx.Event()
        commits = ctx.Value('q', 0)
        wq, mq = ctx.Queue(), ctx.Queue()
        writer = ctx.Process(target=writer_main, args=(str(path), rowids, stop, commits, wq))
        monitor = ctx.Process(target=monitor_main, args=(str(path), stop, mq))
        writer.start()
        monitor.start()
        while commits.value == 0:
            time.sleep(0.01)
        time.sleep(BEFORE)
        con = duck()
        for statement in setup:
            con.execute(statement)
        c0, t0 = commits.value, time.monotonic()
        error = ''
        try:
            row = con.execute(SCAN_SQL.format(repeat=repeat, table=table_tpl)).fetchone()
        except Exception as exc:
            row, error = None, f'{type(exc).__name__}: {exc}'
        t1, c1 = time.monotonic(), commits.value
        con.close()
        time.sleep(AFTER)
        t_end = time.monotonic()
        stop.set()
        log, samples = wq.get(), mq.get()
        writer.join()
        monitor.join()
        check = child_call(verify, str(path))
        if row:
            smin, smax, svals, app, app_max, nrows, _ = row
            consistent = smin == smax == app == app_max
            results.append(
                (
                    label,
                    fmt_s(t1 - t0),
                    f'{c0}–{c1}',
                    f'{smin}–{smax} ({svals} values)',
                    f'{app} (max {app_max})',
                    'yes' if consistent else 'NO',
                    check['integrity'],
                )
            )
        else:
            results.append((label, fmt_s(t1 - t0), f'{c0}–{c1}', error, '', '', check['integrity']))
        phases += [(label, *r) for r in phase_stats(log, samples, t0, t1, t_end)]
    return results, phases, calib


# ---------------------------------------------------------------------------- part B


def wal_identity(path: Path) -> str:
    wal = Path(f'{path}-wal')
    if not wal.exists():
        return 'absent'
    st = wal.stat()
    return f'inode {st.st_ino}, {fmt_bytes(st.st_size)}'


def attempt(fn) -> str:
    """Run `fn` and return its result as text, or the error it raised."""
    try:
        return str(fn())
    except Exception as exc:
        return f'{type(exc).__name__}: {exc}'


def b1_lost_read_lock(work: Path, base: Path, attach_mode: str) -> list[tuple[str, str]]:
    """A stdlib read transaction is open; DuckDB opens and closes the same chunk in-process."""
    path = copy_db(base, work / f'b1-{attach_mode}.db')
    steps: list[tuple[str, str]] = []
    other = Worker(str(path))
    a = sqlite3.connect(path, autocommit=True, timeout=0.0)
    a.execute('BEGIN')
    first = a.execute('SELECT count(*) FROM task').fetchone()[0]
    steps.append(('stdlib A: BEGIN; count rows (read transaction held)', str(first)))
    steps.append(('other process: insert 1,000 rows', str(other('insert', 1000, 1))))
    steps.append(
        (
            'other process: wal_checkpoint(TRUNCATE) while A reads -> (busy, log, checkpointed)',
            str(other('checkpoint', 'TRUNCATE')),
        )
    )
    steps.append(('WAL file', wal_identity(path)))

    def duck_read() -> int:
        con = duck()
        try:
            if attach_mode == 'attach':
                con.execute(f"ATTACH '{path}' AS s (TYPE sqlite, READ_ONLY)")
                n = con.execute('SELECT count(*) FROM s.task').fetchone()[0]
                con.execute('DETACH s')
            else:
                n = con.execute(f"SELECT count(*) FROM sqlite_scan('{path}', 'task')").fetchone()[0]
            return n
        finally:
            con.close()

    label = (
        'DuckDB in this process: ATTACH READ_ONLY, count, DETACH'
        if attach_mode == 'attach'
        else 'DuckDB in this process: sqlite_scan count'
    )
    steps.append((label, attempt(duck_read)))
    steps.append(
        (
            'other process: wal_checkpoint(TRUNCATE) while A still reads',
            str(other('checkpoint', 'TRUNCATE')),
        )
    )
    steps.append(('WAL file', wal_identity(path)))
    steps.append(
        (
            'stdlib A: count again in the same transaction',
            attempt(lambda: a.execute('SELECT count(*) FROM task').fetchone()[0]),
        )
    )
    steps.append(
        (
            'stdlib A: integrity_check in the same transaction',
            attempt(lambda: '; '.join(r[0] for r in a.execute('PRAGMA integrity_check'))),
        )
    )
    steps.append(
        ('stdlib A: COMMIT (end the read transaction)', attempt(lambda: a.execute('COMMIT')))
    )
    steps.append(('stdlib A: close', attempt(a.close)))
    other.close()
    v = child_call(verify, str(path))
    steps.append(('fresh process: integrity_check', v['integrity']))
    steps.append(('fresh process: rows', str(v['rows'])))
    return steps


def b2_wal_deleted(work: Path, base: Path, read_only: bool) -> list[tuple[str, str]]:
    """Only this process has the chunk open: stdlib A writes; DuckDB attaches, reads, detaches."""
    name = 'ro' if read_only else 'rw'
    path = copy_db(base, work / f'b2-{name}.db')
    steps: list[tuple[str, str]] = []
    a = sqlite3.connect(path, autocommit=True, timeout=0.0)
    a.execute('PRAGMA wal_autocheckpoint=0')
    base_rows = a.execute('SELECT count(*) FROM task').fetchone()[0]

    def insert(n: int, start: int) -> None:
        a.execute('BEGIN IMMEDIATE')
        a.executemany(
            'INSERT INTO task VALUES (?, ?, ?, ?, ?, ?, ?)',
            [appended_row(start + k) for k in range(n)],
        )
        a.execute('COMMIT')

    steps.append(
        (
            'stdlib A (autocheckpoint off): insert and commit 1,000 rows',
            attempt(lambda: insert(1000, 1)) + '; WAL ' + wal_identity(path),
        )
    )
    mode = ', READ_ONLY' if read_only else ''

    def duck_read() -> int:
        con = duck()
        try:
            con.execute(f"ATTACH '{path}' AS s (TYPE sqlite{mode})")
            n = con.execute('SELECT count(*) FROM s.task').fetchone()[0]
            con.execute('DETACH s')
            return n
        finally:
            con.close()

    steps.append(
        (
            f'DuckDB in this process: ATTACH{mode}, count, DETACH',
            attempt(duck_read) + '; WAL ' + wal_identity(path),
        )
    )
    steps.append(
        (
            'stdlib A: insert and commit 1,000 more rows',
            attempt(lambda: insert(1000, 1001)) + '; WAL ' + wal_identity(path),
        )
    )
    steps.append(
        (
            'stdlib A: count in its own connection',
            attempt(lambda: a.execute('SELECT count(*) FROM task').fetchone()[0]),
        )
    )
    seen = child_call(verify, str(path))
    steps.append(
        (
            f'fresh process while A is still open: rows (expected {base_rows + 2000}), integrity',
            f'{seen["rows"]}, {seen["integrity"]}',
        )
    )
    steps.append(('stdlib A: close', attempt(a.close) + '; WAL ' + wal_identity(path)))
    final = child_call(verify, str(path))
    steps.append(
        (
            f'fresh process after A closed: rows (expected {base_rows + 2000}), integrity',
            f'{final["rows"]}, {final["integrity"]}',
        )
    )
    return steps


def b4_lost_write_lock(work: Path, base: Path) -> list[tuple[str, str]]:
    """stdlib A holds the write lock; DuckDB opens and closes the chunk in the same process."""
    path = copy_db(base, work / 'b4.db')
    steps: list[tuple[str, str]] = []
    other = Worker(str(path))
    a = sqlite3.connect(path, autocommit=True, timeout=0.0)
    base_rows = a.execute('SELECT count(*) FROM task').fetchone()[0]
    a.execute('BEGIN IMMEDIATE')
    a.executemany(
        'INSERT INTO task VALUES (?, ?, ?, ?, ?, ?, ?)', [appended_row(k) for k in range(1, 1001)]
    )
    steps.append(('stdlib A: BEGIN IMMEDIATE; insert 1,000 rows (not committed)', 'ok'))
    steps.append(('other process: insert 10 rows (busy_timeout 0)', str(other('insert', 10, 5001))))

    def duck_read() -> int:
        con = duck()
        try:
            con.execute(f"ATTACH '{path}' AS s (TYPE sqlite, READ_ONLY)")
            n = con.execute('SELECT count(*) FROM s.task').fetchone()[0]
            con.execute('DETACH s')
            return n
        finally:
            con.close()

    steps.append(('DuckDB in this process: ATTACH READ_ONLY, count, DETACH', attempt(duck_read)))
    steps.append(('other process: insert 10 rows again', str(other('insert', 10, 6001))))
    steps.append(('stdlib A: COMMIT', attempt(lambda: a.execute('COMMIT'))))
    steps.append(('stdlib A: close', attempt(a.close)))
    other.close()
    v = child_call(verify, str(path))
    steps.append(('fresh process: integrity_check', v['integrity']))
    steps.append(
        (
            f'fresh process: rows (base {base_rows:,}; +1,000 from A; '
            '+10 per other insert that succeeded)',
            str(v['rows']),
        )
    )
    return steps


def b3_soak(work: Path, base: Path, seconds: float) -> list[tuple[str, str]]:
    """A stdlib writer thread and a DuckDB attach/scan/detach loop in one process."""
    path = copy_db(base, work / 'b3.db')
    stop = threading.Event()
    stats = {'commits': 0, 'errors': [], 'wal_changes': 0, 'scans': 0, 'scan_errors': []}
    inodes: set = set()

    def writer() -> None:
        con = sqlite3.connect(path, autocommit=True, timeout=5.0, check_same_thread=False)
        i = 0
        while not stop.is_set():
            try:
                con.execute('BEGIN IMMEDIATE')
                con.execute('INSERT INTO task VALUES (?, ?, ?, ?, ?, ?, ?)', appended_row(i + 1))
                con.execute(
                    'UPDATE task SET duration = ? WHERE rowid = ?',
                    (float(i), random.randrange(1, 50_000)),
                )
                con.execute('COMMIT')
                i += 1
                stats['commits'] = i
            except sqlite3.Error as exc:
                if con.in_transaction:
                    con.execute('ROLLBACK')
                stats['errors'].append(f'{type(exc).__name__}: {exc}')
            wal = Path(f'{path}-wal')
            if wal.exists():
                inodes.add(wal.stat().st_ino)
            time.sleep(0.001)
        con.close()

    def reader() -> None:
        while not stop.is_set():
            con = duck()
            try:
                if stats['scans'] % 2:
                    con.execute(f"ATTACH '{path}' AS s (TYPE sqlite, READ_ONLY)")
                    con.execute('SELECT count(*), max(exit_code) FROM s.task').fetchall()
                    con.execute('DETACH s')
                else:
                    con.execute(
                        f"SELECT count(*), max(exit_code) FROM sqlite_scan('{path}', 'task')"
                    ).fetchall()
                stats['scans'] += 1
            except Exception as exc:
                stats['scan_errors'].append(f'{type(exc).__name__}: {exc}')
            finally:
                con.close()

    checkpointer_stop = mp.get_context('spawn').Event()
    q = mp.get_context('spawn').Queue()
    monitor = mp.get_context('spawn').Process(
        target=monitor_main, args=(str(path), checkpointer_stop, q)
    )
    monitor.start()
    threads = [threading.Thread(target=writer), threading.Thread(target=reader)]
    for t in threads:
        t.start()
    time.sleep(seconds)
    stop.set()
    for t in threads:
        t.join()
    checkpointer_stop.set()
    samples = q.get()
    monitor.join()
    v = child_call(verify, str(path))
    busy = sum(1 for s in samples if s[2] != 0)
    return [
        ('duration', f'{seconds:.0f} s'),
        ('writer commits reported', str(stats['commits'])),
        (
            'writer errors',
            str(len(stats['errors']))
            + (f' (first: {stats["errors"][0]})' if stats['errors'] else ''),
        ),
        ('DuckDB scans completed', str(stats['scans'])),
        (
            'DuckDB scan errors',
            str(len(stats['scan_errors']))
            + (f' (first: {stats["scan_errors"][0]})' if stats['scan_errors'] else ''),
        ),
        ('distinct WAL inodes seen by the writer', str(len(inodes))),
        ('PASSIVE checkpoints from another process (busy / total)', f'{busy}/{len(samples)}'),
        (
            'fresh process: appended rows (expected = commits)',
            f'{v["appended"]} (max txn {v["max_appended"]})',
        ),
        ('fresh process: integrity_check', v['integrity']),
    ]


# ---------------------------------------------------------------------------- main


def main() -> None:
    work = scratch('e2')
    source, built = cached_task_chunk(ROWS)
    parts = os.environ.get('E2_PARTS', 'AB')
    results, phases, calib = part_a(source, work) if 'A' in parts else ([], [], [])
    print('part A done', flush=True)

    small = work / 'base-100k.db'
    child_call(build_task_chunk, small, 100_000)
    b1 = {mode: b1_lost_read_lock(work, small, mode) for mode in ('attach', 'scan')}
    b2 = {ro: b2_wal_deleted(work, small, ro) for ro in (True, False)}
    b4 = b4_lost_write_lock(work, small)
    print('B1, B2, B4 done', flush=True)
    b3 = b3_soak(work, small, SOAK_SECONDS)

    sections = [
        ('Question', QUESTION),
        (
            'Method',
            METHOD.format(
                rows=ROWS,
                pause=WRITER_PAUSE * 1000,
                before=BEFORE,
                after=AFTER,
                soak=SOAK_SECONDS,
                calib=', '.join(f'{label}: {r}' for label, r in calib),
            ),
        ),
        (
            'Results A: what snapshot the scan saw',
            'Commits are writer transactions; a consistent snapshot has every sentinel and the '
            'appended-row count equal to one transaction number.\n\n'
            + md_table(
                (
                    'Reader',
                    'Scan time',
                    'Commits at scan start–end',
                    'Sentinel values seen',
                    'Appended rows seen',
                    'One point in time',
                    'integrity_check after',
                ),
                results,
            ),
        ),
        (
            'Results A: writer and checkpoints by phase',
            "Commit latency is `BEGIN IMMEDIATE` to `COMMIT` returning (includes the writer's "
            'own automatic checkpoints). WAL frames is the `log` column of `PRAGMA '
            'wal_checkpoint(PASSIVE)` from the monitor process; "behind" is `log - checkpointed`.'
            '\n\n'
            + md_table(
                (
                    'Reader',
                    'Phase',
                    'Commits',
                    'Rate',
                    'Median latency',
                    'p99',
                    'Max',
                    'Errors',
                    'WAL file max',
                    'WAL frames',
                    'Max frames behind',
                    'PASSIVE busy',
                ),
                phases,
            ),
        ),
        (
            'Results B: two SQLite libraries in one process',
            '**B1, read lock held by stdlib, DuckDB opens and closes the chunk (ATTACH)**\n\n'
            + md_table(('Step', 'Observed'), b1['attach'])
            + '\n\n**B1, same with `sqlite_scan`**\n\n'
            + md_table(('Step', 'Observed'), b1['scan'])
            + '\n\n**B2, only this process has the chunk open; DuckDB ATTACH READ_ONLY**\n\n'
            + md_table(('Step', 'WAL file / observed'), b2[True])
            + '\n\n**B2, same with a read-write ATTACH**\n\n'
            + md_table(('Step', 'WAL file / observed'), b2[False])
            + '\n\n**B4, write lock held by stdlib, DuckDB opens and closes the chunk**\n\n'
            + md_table(('Step', 'Observed'), b4)
            + '\n\n**B3, soak: stdlib writer thread and DuckDB scan loop in one process**\n\n'
            + md_table(('Measure', 'Value'), b3),
        ),
        ('What this decides', DECIDES),
    ]
    print(write_result(__file__, 'E2: a writer and a DuckDB scan on one WAL chunk', sections))


QUESTION = """
A WAL chunk has a stdlib `sqlite3` writer committing small transactions continuously in one
process, and a long DuckDB scan of the same file through the sqlite extension. What snapshot does
the scan see: one point in time, or rows from mid-scan? Does it block the writer or make it fail
(`SQLITE_BUSY`), and for how long? Does it hold back checkpoints? Then, with the stdlib writer and
the DuckDB reader in one process (two SQLite libraries, one POSIX lock table), can the lock hazard
be provoked: a lost lock, a deleted WAL, lost writes, corruption?
"""

METHOD = """
**Part A, separate processes.** A {rows:,}-row task chunk (copy of the shared fixture, WAL) gets
100 sentinel rows spread evenly by rowid (`host = 'sentinel'`, `exit_code = 0`). A writer process
commits transactions in a loop (`BEGIN IMMEDIATE`, set `exit_code = i` on all 100 sentinels,
append one row with `host = 'appended'` and `exit_code = i`, `COMMIT`, sleep {pause:.0f} ms;
`synchronous=NORMAL`, `busy_timeout` 5 s, default autocheckpoint). A monitor process runs
`PRAGMA wal_checkpoint(PASSIVE)` every 50 ms with `busy_timeout` 0 and records the WAL file
size. After {before} s of writing, the main process (which has no stdlib connection to the chunk)
runs one DuckDB aggregate over the whole table: the min, max and distinct count of sentinel
`exit_code`, the count and max of appended rows, and a per-row string expression
(`sum(length(repeat(args, R)))`) that keeps the scan running for about 4 s (R was calibrated with
no writer: {calib}). Writing continues {after} s after the scan. In a consistent snapshot at
transaction S, every sentinel reads S and exactly S appended rows are visible. Four readers:
`sqlite_scan` and `ATTACH … (TYPE sqlite, READ_ONLY)`, each with the default parallel scan and
with `sqlite_disable_multithreaded_scans = true`. Each starts from a fresh copy;
`PRAGMA integrity_check` runs afterwards in a fresh process.

**Part B, one process.** A 100,000-row chunk. B1: a stdlib connection A in the main process holds
a read transaction; a worker process inserts rows and tries `wal_checkpoint(TRUNCATE)` (which
must report busy while A reads); DuckDB in the main process opens the chunk, counts and closes it;
the worker tries `TRUNCATE` again; A reads again inside its transaction. B2: only the main process
has the chunk open; A (autocheckpoint off) commits rows to the WAL; DuckDB attaches, counts,
detaches; A commits more rows; a fresh process counts rows while A is still open and again after
A closes. B3: a stdlib writer thread (insert one row and update one row per transaction) and a
DuckDB loop alternating `sqlite_scan` and `ATTACH`/`DETACH`, both in the main process, for
{soak:.0f} s, with the PASSIVE checkpoint monitor in another process; then counts and
`integrity_check` in a fresh process.
"""

DECIDES = """
**Separate processes (part A).**

- **Snapshot.** Only `ATTACH … (TYPE sqlite, READ_ONLY)` with `sqlite_disable_multithreaded_scans
  = true` read one point in time: the snapshot at scan start. Every other reader mixed
  snapshots. With `sqlite_scan` (even with the single-thread setting) and with a multithreaded
  `ATTACH`, sentinels in different rowid ranges carried up to 9 different transaction numbers,
  spanning most of the writes made during the scan. Rows appended during the scan were never seen,
  because the rowid bounds are fixed when the query is bound, though sentinel updates made in the
  same transactions were. **A query that needs a consistent read of a live (unsealed) chunk must
  not go through DuckDB's default parallel scan.** Use stdlib `sqlite3` in one transaction, or
  `ATTACH` with multithreaded scans disabled. Sealed chunks, which no longer change, are not
  affected.
- **Blocking.** The scan never blocked the writer or made it fail: 0 errors, no `SQLITE_BUSY`, and
  a maximum commit latency of about 11 ms in every phase. The highest latencies were before and
  after the scan, when the writer's automatic checkpoints had work to do.
- **Checkpoints.** A long reader stops the WAL from being reset. The WAL file grew from 4 MiB to
  350–440 MiB during the 4 s scan (each transaction rewrites 100 scattered pages). With
  either `ATTACH` reader, checkpoints copied back almost nothing during the scan (frames behind
  close to all frames: some `ATTACH` connection holds its snapshot for the whole query). With
  `sqlite_scan`, the backlog stayed around 14k frames, but the file still grew.
  After the scan the WAL restarted (`log` back to about 1,000 frames), but
  **the file kept its peak size**. Rotation logic must not read WAL file size as data size, and
  a chunk that is read for a long time under heavy writes needs `journal_size_limit` or an
  explicit `TRUNCATE` checkpoint afterwards.

**One process (part B): the hazard is real.** Both SQLite libraries track POSIX locks
separately, and closing either library's descriptor drops the process's locks.

- B1: while stdlib held a read transaction, DuckDB opening and closing the chunk in the same
  process (`ATTACH`+`DETACH`, or `sqlite_scan`) dropped stdlib's read lock. Another process's
  `wal_checkpoint(TRUNCATE)` then succeeded, though it had reported busy a moment before. The
  stdlib connection's next read in the same transaction failed with `database disk image is
  malformed`. The file itself checked `ok` afterwards: the snapshot was destroyed, not the file.
- B4: while stdlib held the write lock (an open `BEGIN IMMEDIATE`), DuckDB opening and closing
  the chunk let another process take the write lock and commit. Stdlib's own `COMMIT` then failed
  with `locking protocol`, and its 1,000 rows were lost (reported as an error, not silently).
- B2: with only this process holding the chunk, a **read-write** `ATTACH` believed it was the
  last connection when it closed, checkpointed, and deleted the WAL under the live stdlib
  connection. Stdlib's next 1,000 committed rows went into the unlinked WAL and were invisible to
  other processes (101,000 rows seen instead of 102,000) until stdlib closed and checkpointed
  them back. A crash in that window would have lost committed writes. A `READ_ONLY` attach did not
  do this.
- B3: a 15 s soak (stdlib writer thread plus a DuckDB scan loop in the main process, with another
  process holding the chunk open) gave the writer no error, and all 6,935 commits were present and
  `integrity_check` was `ok` afterwards. But 1 of 394 DuckDB scans failed with `database disk
  image is malformed`: the same broken-snapshot symptom as B1, hit by chance. The targeted cases
  above fail every time; the soak shows they also happen without trying.

**Decided:** in one process, never let DuckDB's sqlite extension open a chunk file that a stdlib
connection in that process has open, or may open while DuckDB has it. Any design that reads live
chunks through DuckDB must do it from a separate process, or only touch chunks the stdlib side
has closed for good (sealed, converted). Writing into SQLite through DuckDB (E8's route back from
Parquet) must use a file no stdlib connection holds.

**Not decided:** whether a future extension build sharing the host's SQLite (or `sqlite_keep_
database_open`) changes any of this; behaviour on network filesystems.
"""

if __name__ == '__main__':
    main()
