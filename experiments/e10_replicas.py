# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""E10: Parquet replicas: refreshing a live chunk, refreshing many in parallel, one view over many.

Every chunk keeps its .db; a Parquet replica beside it serves DuckDB analytics. Two routes build a
replica. "stream": stdlib sqlite3 reads the rows (one statement, one snapshot) and DuckDB writes
the file from batches, which is how `hypersqlite.parquet.write_parquet` works. "extension": a
process holding no stdlib connection to the chunk lets DuckDB's sqlite extension `ATTACH` it
`READ_ONLY` with multithreaded scans off (E2: the only consistent DuckDB reader) and `COPY` it.
DuckDB never opens a .db in a process that holds it through sqlite3 (E2).
"""

import json
import multiprocessing as mp
import os
import random
import sqlite3
import statistics
import subprocess
import sys
import time
import uuid
from pathlib import Path

import duckdb
from _common import (
    TASK_COLUMNS,
    bench,
    cached_task_chunk,
    code_block,
    connect,
    copy_db,
    duck_config,
    file_sizes,
    fmt_bytes,
    fmt_s,
    md_table,
    remove_db,
    scratch,
    task_row,
    timed,
    write_result,
)

LIVE_ROWS = int(os.environ.get('E10_LIVE_ROWS', '5000000'))
LIVE_REPEATS = int(os.environ.get('E10_REPEATS', '3'))
POOL_CHUNKS = int(os.environ.get('E10_CHUNKS', '16'))
POOL_ROWS = int(os.environ.get('E10_CHUNK_ROWS', '500000'))
POOL_SIZES = [int(x) for x in os.environ.get('E10_PROCS', '1,2,4,8').split(',')]
VIEW_FILES = int(os.environ.get('E10_FILES', '50'))
VIEW_ROWS = int(os.environ.get('E10_VIEW_ROWS', '5000000'))
SENTINELS = 100
CORES = os.cpu_count() or 1
WORK = scratch('e10')

TYPES = ('UUID', 'VARCHAR', 'VARCHAR', 'BIGINT', 'DOUBLE', 'VARCHAR', 'VARCHAR')
NAMES = ', '.join(TASK_COLUMNS)
SELECT_AS_UUID = 'SELECT id::UUID AS id, status, submitted, exit_code, duration, host, args'


# ---------------------------------------------------------------------------- the two routes


def stream_replica(db: Path, out: Path, *, sort: bool = True, threads: int | None = None) -> dict:
    """Route "stream": sqlite3 reads, DuckDB writes (the mechanism of `write_parquet`)."""
    start = time.perf_counter()
    src = connect(f'file:{db}?mode=ro', uri=True)
    duck = duckdb.connect(config=duck_config())
    if threads:
        duck.execute(f'SET threads = {threads}')
    definition = ', '.join(f'{n} {t}' for n, t in zip(TASK_COLUMNS, TYPES, strict=True))
    unnest = ', '.join(
        'unnest(?::BLOB[])::UUID' if t == 'UUID' else f'unnest(?::{t}[])' for t in TYPES
    )
    duck.execute(f'CREATE TEMP TABLE stage ({definition})')
    rows = 0
    cursor = src.execute(f'SELECT {NAMES} FROM task')
    while batch := cursor.fetchmany(65536):
        duck.execute(
            f'INSERT INTO stage SELECT {unnest}', [list(col) for col in zip(*batch, strict=True)]
        )
        rows += len(batch)
    cursor.close()
    read_done = time.perf_counter()
    src.close()
    order = ' ORDER BY id' if sort else ''
    tmp = out.with_name(out.name + '.tmp')
    duck.execute(f"COPY (SELECT * FROM stage{order}) TO '{tmp}' (FORMAT parquet, COMPRESSION zstd)")
    duck.close()
    os.replace(tmp, out)
    end = time.perf_counter()
    return {'rows': rows, 'seconds': end - start, 'read': read_done - start}


def extension_replica(db: Path, out: Path, *, single: bool = True, threads: int | None = None):
    """Route "extension": DuckDB ATTACH READ_ONLY in this process, which holds no sqlite3."""
    start = time.perf_counter()
    duck = duckdb.connect(config=duck_config())
    duck.execute('LOAD sqlite')
    if threads:
        duck.execute(f'SET threads = {threads}')
    if single:
        duck.execute('SET sqlite_disable_multithreaded_scans = true')
    duck.execute(f"ATTACH '{db}' AS s (TYPE sqlite, READ_ONLY)")
    tmp = out.with_name(out.name + '.tmp')
    duck.execute(
        f"COPY ({SELECT_AS_UUID} FROM s.task ORDER BY id) TO '{tmp}' "
        f'(FORMAT parquet, COMPRESSION zstd)'
    )
    rows = duck.execute(f"SELECT count(*) FROM read_parquet('{tmp}')").fetchone()[0]
    duck.close()
    os.replace(tmp, out)
    return {'rows': rows, 'seconds': time.perf_counter() - start}


def snapshot_replica(db: Path, out: Path) -> dict:
    """Route "snapshot": stdlib backup copies the chunk to a private file in one step (one
    snapshot); DuckDB, in this process, converts the copy, which no stdlib connection holds."""
    start = time.perf_counter()
    copy = out.with_name(out.name + '.snap.db')
    remove_db(copy)
    src = connect(f'file:{db}?mode=ro', uri=True)
    dst = connect(copy)
    src.backup(dst)
    src.close()
    dst.execute('PRAGMA journal_mode = DELETE')
    dst.close()
    copied = time.perf_counter()
    result = extension_replica(copy, out, single=False)
    remove_db(copy)
    return {'rows': result['rows'], 'seconds': time.perf_counter() - start, 'read': copied - start}


_CHILD = r"""
import json, sys, time
t0 = time.perf_counter()
sys.path.insert(0, {here!r})
from e10_replicas import extension_replica
from pathlib import Path
spec = json.loads(sys.stdin.read())
result = extension_replica(Path(spec['db']), Path(spec['out']), single=spec['single'])
result['child_total'] = time.perf_counter() - t0
print(json.dumps(result))
"""


def extension_subprocess(db: Path, out: Path, *, single: bool = True) -> dict:
    """The extension route in a fresh interpreter, as a just-in-time refresh would run it."""
    start = time.perf_counter()
    child = _CHILD.replace('{here!r}', repr(str(Path(__file__).resolve().parent)))
    done = subprocess.run(
        [sys.executable, '-c', child],
        input=json.dumps({'db': str(db), 'out': str(out), 'single': single}),
        capture_output=True,
        text=True,
        check=True,
    )
    result = json.loads(done.stdout.strip().splitlines()[-1])
    return {'rows': result['rows'], 'seconds': time.perf_counter() - start}


# ---------------------------------------------------------------------------- part A: live chunk


def writer_loop(db: str, sentinels: list[int], stop, ready, out) -> None:
    """Commit continuously: set every sentinel's exit_code to i, append one row with exit_code i."""
    con = connect(db)
    con.execute('PRAGMA busy_timeout = 5000')
    con.execute('PRAGMA synchronous = NORMAL')
    rng = random.Random(7)
    marks = ', '.join('?' * len(sentinels))
    log: list[tuple[float, float]] = []
    errors = 0
    i = 0
    ready.set()
    while not stop.is_set():
        i += 1
        row = list(task_row(LIVE_ROWS + i, rng, status='completed'))
        row[3], row[5] = i, 'appended'
        t0 = time.time()
        try:
            con.execute('BEGIN IMMEDIATE')
            con.execute(f'UPDATE task SET exit_code = ? WHERE rowid IN ({marks})', [i, *sentinels])
            con.execute('INSERT INTO task VALUES (?, ?, ?, ?, ?, ?, ?)', row)
            con.execute('COMMIT')
        except sqlite3.Error:
            errors += 1
            if con.in_transaction:
                con.execute('ROLLBACK')
            i -= 1
        log.append((t0, time.time() - t0))
        time.sleep(0.002)
    con.close()
    out.put({'commits': i, 'errors': errors, 'log': log})


def live_copy(name: str) -> tuple[Path, list[int]]:
    """A fresh copy of the shared fixture with SENTINELS rows spread evenly by rowid."""
    source, _ = cached_task_chunk(LIVE_ROWS)
    path = copy_db(source, WORK / f'{name}.db')
    con = connect(path)
    step = LIVE_ROWS // SENTINELS
    sentinels = [1 + k * step for k in range(SENTINELS)]
    con.execute('BEGIN')
    con.executemany(
        "UPDATE task SET host = 'sentinel', exit_code = 0 WHERE rowid = ?",
        [(r,) for r in sentinels],
    )
    con.execute('COMMIT')
    con.execute('PRAGMA wal_checkpoint(TRUNCATE)')
    con.close()
    return path, sentinels


def snapshot_check(pq: Path) -> dict:
    """Whether a replica is one point in time: every sentinel and the appended count agree."""
    duck = duckdb.connect(config=duck_config())
    smin, smax, sdistinct, appended, amax, rows = duck.execute(
        'SELECT min(exit_code) FILTER (WHERE host = $s), max(exit_code) FILTER (WHERE host = $s), '
        'count(DISTINCT exit_code) FILTER (WHERE host = $s), '
        'count(*) FILTER (WHERE host = $a), coalesce(max(exit_code) FILTER (WHERE host = $a), 0), '
        f"count(*) FROM read_parquet('{pq}')",
        {'s': 'sentinel', 'a': 'appended'},
    ).fetchone()
    duck.close()
    return {
        'sentinels': (smin, smax, sdistinct),
        'appended': appended,
        'rows': rows,
        'consistent': smin == smax == appended == amax,
    }


LIVE_ROUTES = [
    ('stream (sqlite3 reads, DuckDB writes), this process', 'stream'),
    ('extension, single-thread scan, fresh subprocess', 'ext-single'),
    ('extension, multithreaded scan, fresh subprocess (control)', 'ext-multi'),
    (
        'snapshot (stdlib backup to a private file), then extension multithreaded, this process',
        'snap',
    ),
]


def live_run(label: str, route: str, repeat: int) -> dict:
    db, sentinels = live_copy(f'live-{route}-{repeat}')
    out = WORK / f'live-{route}-{repeat}.pq'
    out.unlink(missing_ok=True)
    ctx = mp.get_context('spawn')
    stop, ready, queue = ctx.Event(), ctx.Event(), ctx.Queue()
    proc = ctx.Process(target=writer_loop, args=(str(db), sentinels, stop, ready, queue))
    proc.start()
    ready.wait()
    time.sleep(1.0)
    t0 = time.time()
    if route == 'stream':
        result = stream_replica(db, out)
    elif route == 'snap':
        result = snapshot_replica(db, out)
    else:
        result = extension_subprocess(db, out, single=route == 'ext-single')
    t1 = time.time()
    wal_after = file_sizes(db)['wal']
    time.sleep(0.5)
    stop.set()
    stats = queue.get()
    proc.join()
    during = [lat for t, lat in stats['log'] if t0 <= t <= t1]
    check = snapshot_check(out)
    remove_db(db)
    return {
        'label': label,
        'route': route,
        'seconds': result['seconds'],
        'read': result.get('read'),
        'rows': check['rows'],
        'size': out.stat().st_size,
        'check': check,
        'commits_during': len(during),
        'rate': len(during) / (t1 - t0) if t1 > t0 else 0,
        'lat_median': statistics.median(during) if during else 0,
        'lat_max': max(during) if during else 0,
        'errors': stats['errors'],
        'wal_after': wal_after,
    }


def part_a() -> list[dict]:
    runs = []
    for repeat in range(LIVE_REPEATS):
        for label, route in LIVE_ROUTES:
            run = live_run(label, route, repeat)
            print(
                f'A {route} #{repeat}: {fmt_s(run["seconds"])} {run["check"]}',
                file=sys.stderr,
            )
            runs.append(run)
    # The sort's share of the stream route, on a quiet copy.
    db, _ = live_copy('live-quiet')
    for sort in (True, False):
        out = WORK / f'live-quiet-{sort}.pq'
        result = stream_replica(db, out, sort=sort)
        runs.append(
            {
                'label': f'stream, quiet chunk, {"sorted" if sort else "unsorted (rowid order)"}',
                'route': 'quiet',
                'seconds': result['seconds'],
                'read': result['read'],
                'rows': result['rows'],
                'size': out.stat().st_size,
                'check': None,
            }
        )
    remove_db(db)
    return runs


# ---------------------------------------------------------------------------- part B: many chunks


def _warm(_: int) -> int:
    duckdb.connect(config=duck_config()).close()
    return os.getpid()


def _pool_job(args: tuple[str, str, str, int]) -> dict:
    route, db, out, threads = args
    if route == 'stream':
        return stream_replica(Path(db), Path(out), threads=threads)
    return extension_replica(Path(db), Path(out), threads=threads, single=route == 'extension')


def part_b() -> list[dict]:
    source, _ = cached_task_chunk(POOL_ROWS)
    folder = WORK / 'pool'
    folder.mkdir(exist_ok=True)
    chunks = [copy_db(source, folder / f'c{k:02d}.db') for k in range(POOL_CHUNKS)]
    results = []
    ctx = mp.get_context('spawn')
    for route in ('stream', 'extension', 'extension-multi'):
        for procs in POOL_SIZES:
            threads = max(1, CORES // procs)
            outs = [folder / f'c{k:02d}.{route}.pq' for k in range(POOL_CHUNKS)]
            for out in outs:
                out.unlink(missing_ok=True)
            spawn_start = time.perf_counter()
            with ctx.Pool(procs) as pool:
                pool.map(_warm, range(procs * 2), chunksize=1)
                spawn = time.perf_counter() - spawn_start
                jobs = [
                    (route, str(db), str(out), threads)
                    for db, out in zip(chunks, outs, strict=True)
                ]
                wall, done = timed(lambda jobs=jobs: pool.map(_pool_job, jobs, chunksize=1))
            rows = sum(d['rows'] for d in done)
            per = [d['seconds'] for d in done]
            results.append(
                {
                    'route': route,
                    'procs': procs,
                    'threads': threads,
                    'spawn': spawn,
                    'wall': wall,
                    'rows': rows,
                    'per_median': statistics.median(per),
                    'size': sum(o.stat().st_size for o in outs),
                }
            )
            print(f'B {route} x{procs}: {fmt_s(wall)}', file=sys.stderr)
    for db in chunks:
        remove_db(db)
    return results


# ---------------------------------------------------------------------------- part C: one view


def build_view_replicas() -> tuple[list[Path], list[tuple[bytes, bytes, int]]]:
    """VIEW_FILES replicas of consecutive slices of one VIEW_ROWS chunk, each sorted by id."""
    source, _ = cached_task_chunk(VIEW_ROWS)
    folder = WORK / 'view'
    folder.mkdir(exist_ok=True)
    marker = folder / f'{VIEW_FILES}x{VIEW_ROWS}.json'
    if marker.exists():
        meta = json.loads(marker.read_text())
        return [Path(p) for p in meta['files']], [
            (bytes.fromhex(a), bytes.fromhex(b), n) for a, b, n in meta['bounds']
        ]
    src = connect(f'file:{source}?mode=ro', uri=True)
    duck = duckdb.connect(config=duck_config())
    per = VIEW_ROWS // VIEW_FILES
    files, bounds = [], []
    definition = ', '.join(f'{n} {t}' for n, t in zip(TASK_COLUMNS, TYPES, strict=True))
    unnest = ', '.join(
        'unnest(?::BLOB[])::UUID' if t == 'UUID' else f'unnest(?::{t}[])' for t in TYPES
    )
    for k in range(VIEW_FILES):
        lo, hi = k * per + 1, (k + 1) * per
        rows = src.execute(
            f'SELECT {NAMES} FROM task WHERE rowid BETWEEN ? AND ?', (lo, hi)
        ).fetchall()
        duck.execute(f'CREATE OR REPLACE TEMP TABLE stage ({definition})')
        for start in range(0, len(rows), 65536):
            batch = rows[start : start + 65536]
            duck.execute(
                f'INSERT INTO stage SELECT {unnest}',
                [list(col) for col in zip(*batch, strict=True)],
            )
        chunk_id = uuid.UUID(bytes=min(r[0] for r in rows))
        out = folder / f'{chunk_id}.v1.pq'
        duck.execute(
            f"COPY (SELECT * FROM stage ORDER BY id) TO '{out}' (FORMAT parquet, COMPRESSION zstd)"
        )
        files.append(out)
        bounds.append((min(r[0] for r in rows), max(r[0] for r in rows), len(rows)))
    duck.close()
    src.close()
    marker.write_text(
        json.dumps(
            {
                'files': [str(f) for f in files],
                'bounds': [(a.hex(), b.hex(), n) for a, b, n in bounds],
            }
        )
    )
    return files, bounds


def file_list(files: list[Path]) -> str:
    return '[' + ', '.join(f"'{f}'" for f in files) + ']'


def session(files: list[Path], how: str) -> duckdb.DuckDBPyConnection:
    """A `.duckdb()`-like session: one in-memory connection, one view named for the table."""
    duck = duckdb.connect(config=duck_config())
    if how == 'list':
        duck.execute(f'CREATE VIEW task AS SELECT * FROM read_parquet({file_list(files)})')
    else:
        union = ' UNION ALL '.join(f"SELECT * FROM read_parquet('{f}')" for f in files)
        duck.execute(f'CREATE VIEW task AS {union}')
    return duck


AGGREGATE = (
    'SELECT status, count(*), avg(duration), max(exit_code) FROM task '
    'GROUP BY status ORDER BY status'
)
SELECTIVE_HOST = (
    "SELECT count(*), avg(duration) FROM task WHERE host = 'node-0042' AND status = 'failed'"
)
ID_RANGE = 'SELECT count(*), avg(duration) FROM task WHERE id BETWEEN ?::UUID AND ?::UUID'
POINT = 'SELECT status, exit_code FROM task WHERE id = ?::UUID'


def part_c() -> dict:
    (seconds_build, (files, bounds)) = timed(build_view_replicas)
    total = sum(f.stat().st_size for f in files)
    # A window inside one chunk: the middle tenth of chunk 25's ids, so the plan keeps one file.
    target = VIEW_FILES // 2
    lo, hi, _ = bounds[target]
    src, _ = cached_task_chunk(VIEW_ROWS)
    con = connect(f'file:{src}?mode=ro', uri=True)
    per = VIEW_ROWS // VIEW_FILES
    ids = [
        r[0]
        for r in con.execute(
            'SELECT id FROM task WHERE rowid BETWEEN ? AND ? ORDER BY id',
            (target * per + 1, (target + 1) * per),
        )
    ]
    lo_id, hi_id = ids[len(ids) * 45 // 100], ids[len(ids) * 55 // 100]
    point = ids[len(ids) // 3]
    range_args = [str(uuid.UUID(bytes=lo_id)), str(uuid.UUID(bytes=hi_id))]
    point_args = [str(uuid.UUID(bytes=point))]
    kept = [f for f, (a, b, _) in zip(files, bounds, strict=True) if a <= hi_id and b >= lo_id]

    rows = []
    for how in ('list', 'union'):
        open_s, duck = timed(lambda h=how: session(files, h))
        rows.append(
            (f'all {VIEW_FILES} replicas, {how}', 'open session, create view', open_s, None)
        )
        for name, sql, args in (
            ('full aggregate by status', AGGREGATE, []),
            ('selective: one host, failed', SELECTIVE_HOST, []),
            ('id window inside one chunk (Parquet stats prune)', ID_RANGE, range_args),
            ('point lookup by id', POINT, point_args),
        ):
            result = bench(lambda s=sql, a=args, d=duck: d.execute(s, a).fetchall(), repeat=5)
            rows.append(
                (f'all {VIEW_FILES} replicas, {how}', name, result['first'], result['median'])
            )
        duck.close()
    open_s, duck = timed(lambda: session(kept, 'list'))
    result = bench(lambda: duck.execute(ID_RANGE, range_args).fetchall(), repeat=5)
    rows.append(
        (f'{len(kept)} replica kept by the index', 'open session, create view', open_s, None)
    )
    rows.append(
        (
            f'{len(kept)} replica kept by the index',
            'id window inside one chunk',
            result['first'],
            result['median'],
        )
    )
    window_rows = result['result'][0][0]
    duck.close()

    # The same questions through sqlite3 on the one 5M-row .db, for scale.
    reference = []
    for name, sql, args in (
        ('full aggregate by status', AGGREGATE, []),
        ('selective: one host, failed', SELECTIVE_HOST, []),
        (
            'id window',
            'SELECT count(*), avg(duration) FROM task WHERE id BETWEEN ? AND ?',
            [lo_id, hi_id],
        ),
        ('point lookup by id', 'SELECT status, exit_code FROM task WHERE id = ?', [point]),
    ):
        result = bench(lambda s=sql, a=args: con.execute(s, a).fetchall(), repeat=3)
        reference.append(
            ('sqlite3, one .db (no indexes but the key)', name, result['first'], result['median'])
        )
    con.close()
    return {
        'build': seconds_build,
        'files': len(files),
        'bytes': total,
        'rows': rows,
        'reference': reference,
        'window_rows': window_rows,
    }


# ---------------------------------------------------------------------------- report


def main() -> None:
    a = part_a()
    b = part_b()
    c = part_c()

    live_rows = []
    for run in a:
        check = run['check']
        live_rows.append(
            (
                run['label'],
                f'{run["rows"]:,}',
                fmt_s(run['seconds']),
                fmt_s(run['read']) if run.get('read') else '',
                fmt_bytes(run['size']),
                '' if check is None else ('yes' if check['consistent'] else 'NO'),
                ''
                if check is None
                else '{}–{} ({}), {}'.format(*check['sentinels'], check['appended']),
                '' if check is None else f'{run["commits_during"]} ({run["rate"]:.0f}/s)',
                '' if check is None else fmt_s(run['lat_median']),
                '' if check is None else fmt_s(run['lat_max']),
                '' if check is None else run['errors'],
                '' if check is None else fmt_bytes(run['wal_after']),
            )
        )
    live = md_table(
        (
            'Route',
            'Rows in replica',
            'Refresh time',
            'of which reading or copying',
            'Replica size',
            'One point in time',
            'Sentinels min–max (distinct), appended',
            'Writer commits during',
            'Commit median',
            'Commit max',
            'Writer errors',
            'WAL after',
        ),
        live_rows,
    )

    def route_summary(route: str) -> str:
        times = [r['seconds'] for r in a if r['route'] == route]
        ok = sum(1 for r in a if r['route'] == route and r['check']['consistent'])
        median = fmt_s(statistics.median(times))
        return f'median {median} over {len(times)}, {ok} of {len(times)} consistent'

    summary = md_table(
        ('Route', 'Result'),
        [(label, route_summary(route)) for label, route in LIVE_ROUTES],
    )

    base = {r['route']: r['wall'] for r in b if r['procs'] == POOL_SIZES[0]}
    pool = md_table(
        (
            'Route',
            'Processes',
            'DuckDB threads each',
            'Pool start (warm-up)',
            f'Wall for {POOL_CHUNKS} chunks',
            'Rows/s',
            'Median per chunk',
            'Speed-up vs 1',
            'Replica bytes',
        ),
        [
            (
                r['route'],
                r['procs'],
                r['threads'],
                fmt_s(r['spawn']),
                fmt_s(r['wall']),
                f'{r["rows"] / r["wall"]:,.0f}',
                fmt_s(r['per_median']),
                f'{base[r["route"]] / r["wall"]:.1f}×',
                fmt_bytes(r['size']),
            )
            for r in b
        ],
    )

    view = md_table(
        ('Relation', 'Query', 'First run', 'Warm median'),
        [
            (rel, q, fmt_s(first), fmt_s(med) if med is not None else '')
            for rel, q, first, med in c['rows'] + c['reference']
        ],
    )

    results_c = (
        f'{c["files"]} replicas of consecutive slices of one {VIEW_ROWS:,}-row chunk, '
        f'{VIEW_ROWS // VIEW_FILES:,} rows each, {fmt_bytes(c["bytes"])} in all (built in '
        f'{fmt_s(c["build"])} when not cached). '
        f'The id window matched {c["window_rows"]:,} rows.\n\n'
        + view
        + '\n\nThe view, as a session would create it:\n\n'
        + code_block("CREATE VIEW task AS SELECT * FROM read_parquet(['…/0190….v1.pq', …])", 'sql')
    )

    write_result(
        __file__,
        'E10: Parquet replicas: live refresh, parallel refresh, one view',
        [
            ('Question', QUESTION),
            ('Method', METHOD),
            ('Results A: refreshing a live 5M-row chunk', summary + '\n\n' + live),
            ('Results B: many chunks in parallel', pool),
            ('Results C: one session over many replicas', results_c),
            ('What this decides', DECIDES),
        ],
    )


QUESTION = """
Every chunk keeps its .db; a Parquet replica beside it serves `.duckdb()`. How long does a
just-in-time refresh of an active 5M-row chunk take with a writer committing into it, by each route
(stdlib sqlite3 streaming rows into DuckDB, or DuckDB's sqlite extension in a process holding no
stdlib connection)? Is each replica one point in time, and what does the refresh cost the writer?
How does refreshing N chunks scale with worker processes? And a session over 50 replicas through
one view: what do opening it, a full aggregate, a selective query and an id window cost?
"""

METHOD = f"""
**A, live chunk.** A copy of the shared {LIVE_ROWS:,}-row task fixture (STRICT, WAL) gets
{SENTINELS} sentinel rows spread evenly by rowid. A writer process commits in a loop
(`BEGIN IMMEDIATE`, set every sentinel's `exit_code` to i, append one row with `exit_code` i,
`COMMIT`, sleep 2 ms; `synchronous=NORMAL`). After 1 s the refresh runs; writing goes on 0.5 s after
it. A replica at transaction S has every sentinel at S and exactly S appended rows. Routes:
"stream", in the measuring process, opens the chunk `mode=ro` through stdlib sqlite3, reads it in
one `SELECT` with `fetchmany(65536)`, loads each batch into a DuckDB temporary table as one list per
column, then `COPY … ORDER BY id` to zstd Parquet (the mechanism of `write_parquet`); "extension"
starts a fresh interpreter that loads DuckDB's sqlite extension, `ATTACH … (TYPE sqlite,
READ_ONLY)` with `sqlite_disable_multithreaded_scans = true`, and `COPY (SELECT id::UUID AS id, …
FROM s.task ORDER BY id)`; its time includes interpreter start and loading the extension. A third
route with multithreaded scans on is a control for the check. "snapshot", in the measuring process,
copies the chunk with the stdlib backup API in one step (one read transaction) to a private file,
closes it, and lets DuckDB convert the copy with multithreaded scans: no stdlib connection holds
the copy while DuckDB has it open, so E2's one-process hazard does not arise. Each route runs
{LIVE_REPEATS} times on fresh copies. The stream route also runs once on a quiet copy, sorted and
unsorted.

**B, many chunks.** {POOL_CHUNKS} copies of the {POOL_ROWS:,}-row fixture (sealed, no writer) are
refreshed by a spawn-mode process pool of each size, each worker's DuckDB limited to
cores ÷ processes threads: stream, extension with single-thread scans, and extension with
multithreaded scans (a sealed chunk does not change while it converts). The pool is warmed (every
worker imports DuckDB) before timing; the warm-up is reported apart.

**C, one view.** {VIEW_FILES} replicas of consecutive rowid slices of the {VIEW_ROWS:,}-row fixture,
each sorted by id and named `{{uuid7}}.v1.pq`. A session is one in-memory DuckDB connection with a
view named for the table, as one `read_parquet([…])` over the list or as a `UNION ALL` of one
`read_parquet` per file. Queries: an aggregate over every row grouped by status; a selective filter
on two non-key columns; an id window inside one chunk (the middle tenth of its ids); a point lookup
by id. The id window also runs on a session built only from the replica the index's bounds keep,
which is what pruning before the session does. First run and the median of five warm runs. The same
questions through stdlib sqlite3 on the one {VIEW_ROWS:,}-row .db give the scale.

A follow-up profile of the stream route on 500,000 rows (not part of this script): `fetchall`
0.51 s, transposing to column lists 0.09 s, and DuckDB binding the seven lists 1.86 s (0.49 s for
the BLOB id alone); numpy, pandas, pyarrow and polars are absent. Writing CSV with `csv.writer`
took 0.82 s and DuckDB's `read_csv` 0.10 s.
"""

DECIDES = """
**Decided.**

- **The conversion route is "snapshot": stdlib backup to a private file, then DuckDB's sqlite
  extension converts the copy in the same process.** On the live 5M-row chunk it took 1.75 s
  (1.1 s of it copying), consistent in 3 of 3 runs, and held the chunk's read snapshot only for the
  copy. The single-thread extension route took 2.91 s (consistent, but a subprocess each time and
  no parallel scan); streaming rows through Python took 22.98 s. The cost is shipping the sqlite
  extension (E9: it loads from a local directory with no network), and a transient copy the size
  of the .db. Streaming stays as the fallback when the extension cannot load, documented as about
  13 times slower.
- **Streaming is bound by DuckDB binding Python lists, not by SQLite.** About 0.5 µs per value
  (follow-up profile); the sort is free (sorted 22.93 s, unsorted 23.03 s). With no numpy or
  pyarrow there is no cheap columnar hand-over: CSV would bring 5M rows to roughly 14 s, with
  quoting and NULL fidelity to defend. Not worth it.
- **A long read on a live chunk costs the writer disk, not latency.** Commit latency stayed at a
  median of about 0.6 ms (max 22 ms) under every route. But a 23-second read snapshot kept the
  writer's checkpoints from resetting, and the WAL grew to 2.4 GiB; the 1.1-second backup left it
  at about 115 MiB. Whatever reads a live chunk for a replica should hold its snapshot briefly,
  which the backup does.
- **Every DuckDB read of a live .db must be single-threaded or a copy.** The multithreaded control
  mixed 19 to 21 transactions in every run (E2 again). The snapshot route sidesteps it: the copy
  does not change, so DuckDB may scan it in parallel.
- **Parallel refresh: one process with DuckDB's own threads is enough.** For sealed chunks (no
  writer), multithreaded extension conversion of 16 chunks (8M rows) took 2.05 s in one process
  and 1.27 s at best in four (1.6x); single-thread scans needed eight processes to reach 1.48 s.
  Streaming scaled almost linearly with processes (5.7x at 8) but stayed slowest (6.44 s). The
  library refreshes a plan's stale chunks in one process: backups in threads, conversions on
  DuckDB's pool. A pool of processes is not worth its start-up (0.2 to 0.5 s here).
- **A session over 50 replicas is cheap to open and fast for analytics.** Creating the view took
  9 ms; a full aggregate over 5M rows 18 ms (sqlite3 on one .db: 1.64 s); a selective filter on two
  non-key columns 13 ms (sqlite3: 249 ms). One `read_parquet([...])` over the file list beat a
  `UNION ALL` of per-file scans on every query (13 ms against 78 ms on the selective filter), so a
  view is one `read_parquet` over a list.
- **Pruning in the index first still pays.** An id window inside one chunk took 5.3 ms through all
  50 replicas (DuckDB reads every footer to prune by row-group stats) and 2.8 ms on the one replica
  the index's bounds keep.
- **Lookups stay on plans.** A point lookup by id took 4.5 ms through the 50-replica view against
  3 µs through sqlite3; an id window 5.3 ms against 0.6 ms. `.duckdb()` is for analytics;
  history's lookups go through plans and the .db.

**Not decided.** Whether stdlib's backup releases the GIL enough to copy several chunks in parallel
threads (not measured); row-group size for replicas; a refresh on network storage (local SSD only
here); the version check that discards a replica of a sealed chunk written during its conversion
(phase 3).
"""


if __name__ == '__main__':
    main()
