# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""E37: probes for offload, a sealed chunk read by DuckDB from its replica in a backup target and
never brought back to disk. Nothing here changes the library: it backs a store up with replicas,
as today, and reads the replica objects the backup wrote.

A store of one hyper table, `job`, rotated hourly, `E37_ROWS` rows in each of three chunks, and
backed up with replicas to a directory target and to an S3-compatible server on the loopback
address (`E37_S3_ENDPOINT`, bucket `E37_S3_BUCKET`, throwaway keys `E37_S3_ACCESS_KEY` and
`E37_S3_SECRET_KEY`). DuckDB's `httpfs` extension is read from `E37_EXTENSIONS`, a local
extension directory; nothing is installed.

1. `httpfs`: whether the pinned DuckDB wheel carries it, what `duckdb_extensions()` reports, and
   a `LOAD` from the local directory with every proxy pointed at a closed port (no network).
2. One replica read from each target: by its path in the directory target, and by its
   `s3://` address with the keys in a TEMP secret.
3. What a remote replica costs: an aggregate, a keyed read, and 100 rows by key; the first read
   on a new connection and the median of `E37_REPS` later ones, with the HTTP requests and bytes
   each asked for (DuckDB's own HTTP log), beside the same reads of the replica on local disk.
4. Under a scope: what DuckDB allows once external access is off with the target's prefix in
   `allowed_directories` and its configuration locked: reads in and out of the prefix, a write,
   the secret's keys, a second secret, local files.
5. A condition with no exact DuckDB form, on a chunk read only from its replica.

Usage: `uv run python experiments/e37_offload_probes.py` with an S3-compatible server running
(`moto_server -H 127.0.0.1 -p 7071` serves one). `E37_ROWS` (100,000), `E37_REPS` (5).
"""

import os
import statistics
import sys
import time
import uuid
from contextlib import closing
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import duckdb

sys.path.insert(0, str(Path(__file__).resolve().parent))

from _common import fmt_bytes, fmt_s, md_table, scratch, write_result  # noqa: E402

from hypersqlite import Col, Hyper, Indexed, Stat, Store  # noqa: E402
from hypersqlite.backup import S3  # noqa: E402

ROWS = int(os.environ.get('E37_ROWS', '100000'))
REPS = int(os.environ.get('E37_REPS', '5'))
SMALL_GROUPS = 8192  # rows a row group, in the rewritten replica of section 3
ENDPOINT = os.environ.get('E37_S3_ENDPOINT', 'http://127.0.0.1:7071')
BUCKET = os.environ.get('E37_S3_BUCKET', 'offload-probe')
ACCESS = os.environ.get('E37_S3_ACCESS_KEY', 'throwaway-access')
SECRET = os.environ.get('E37_S3_SECRET_KEY', 'throwaway-secret')
EXTENSIONS = os.environ.get('E37_EXTENSIONS', '')
WORK = scratch('e37')
START = datetime(2026, 4, 1, 0, 0, tzinfo=UTC)
PROXIES = ('http_proxy', 'https_proxy', 'HTTP_PROXY', 'HTTPS_PROXY', 'ALL_PROXY', 'all_proxy')


class Job(Hyper, rotate='@hourly', grace='0s', columnar_after='1m'):
    status: Stat[str, Indexed]
    host: Stat[str]
    duration: Col[float | None]
    exit_code: Col[int | None]


class Clock:
    def __init__(self) -> None:
        self.now = START

    def __call__(self) -> datetime:
        return self.now


def build() -> tuple[Path, Path, list[str]]:
    """The store, its directory target, and the replica keys (oldest chunk first)."""
    import random
    import shutil

    shutil.rmtree(WORK, ignore_errors=True)
    WORK.mkdir(parents=True)
    rng, clock = random.Random(37), Clock()
    site = WORK / 'site'
    with Store(site, Job, clock=clock) as db:
        for hour in range(3):
            clock.now = START + timedelta(hours=hour, minutes=1)
            batch = []
            for _ in range(ROWS):
                status = rng.choices(['completed', 'failed', 'running', 'queued'], [90, 5, 3, 2])[0]
                batch.append(
                    Job(
                        status=status,
                        host=f'n{rng.randrange(1000):04d}',
                        duration=rng.uniform(1, 3600) if status != 'queued' else None,
                        exit_code=(0 if status == 'completed' else 1)
                        if status in ('completed', 'failed')
                        else None,
                    )
                )
                if len(batch) == 10_000:
                    db.insert_many(batch)
                    batch = []
            db.insert_many(batch)
        clock.now = START + timedelta(hours=4)
        db.maintain()  # rotates the last chunk, seals every chunk, builds the replicas
        directory = WORK / 'target'
        db.backup(directory)
        db.backup(S3(BUCKET, endpoint=ENDPOINT, access_key=ACCESS, secret_key=SECRET))
    keys = sorted(
        str(p.relative_to(directory)) for p in (directory / 'chunks' / 'job').glob('*.pq')
    )
    return site, directory, keys


def connect(**config: Any) -> duckdb.DuckDBPyConnection:
    return duckdb.connect(
        config={
            'autoinstall_known_extensions': False,
            'autoload_known_extensions': False,
            'extension_directory': EXTENSIONS,
            **config,
        }
    )


def remote(**config: Any) -> duckdb.DuckDBPyConnection:
    conn = connect(**config)
    conn.execute('LOAD httpfs')
    host = ENDPOINT.split('://', 1)[1]
    conn.execute(
        f"CREATE TEMP SECRET target (TYPE s3, KEY_ID '{ACCESS}', SECRET '{SECRET}', "
        f"ENDPOINT '{host}', URL_STYLE 'path', USE_SSL false, REGION 'us-east-1', "
        f"SCOPE 's3://{BUCKET}/chunks/')"
    )
    return conn


# ---------------------------------------------------------------------------- 1. httpfs


def probe_httpfs() -> list[tuple[str, str]]:
    out = []
    with closing(duckdb.connect(config={'extension_directory': str(WORK / 'empty')})) as bare:
        (installed, loaded, mode) = bare.execute(
            'SELECT installed, loaded, install_mode FROM duckdb_extensions() '
            "WHERE extension_name = 'httpfs'"
        ).fetchone()
        out.append(('in the wheel (installed, loaded, mode)', f'{installed}, {loaded}, {mode}'))
        try:
            bare.execute('LOAD httpfs')
            out.append(('LOAD with an empty extension directory', 'loaded'))
        except duckdb.Error as error:
            out.append(('LOAD with an empty extension directory', str(error).splitlines()[0]))
    saved = {name: os.environ.get(name) for name in PROXIES}
    for name in PROXIES:
        os.environ[name] = 'http://127.0.0.1:9'  # a closed port: no network
    try:
        started = time.perf_counter()
        with closing(connect()) as conn:
            conn.execute('LOAD httpfs')
            took = time.perf_counter() - started
            version, mode, path = conn.execute(
                'SELECT extension_version, install_mode, install_path FROM duckdb_extensions() '
                "WHERE extension_name = 'httpfs'"
            ).fetchone()
    finally:
        for name, value in saved.items():
            if value is None:
                os.environ.pop(name, None)
            else:
                os.environ[name] = value
    size = Path(path).stat().st_size
    out.append(('LOAD from the local directory, no network', f'loaded in {fmt_s(took)}'))
    out.append(('its version, install mode', f'{version}, {mode}'))
    out.append(('its file', f'{Path(path).name}, {fmt_bytes(size)}'))
    return out


# ---------------------------------------------------------------------------- 2 and 3. reads


def http_requests(conn: duckdb.DuckDBPyConnection) -> tuple[int, int]:
    """Requests and bytes asked for since the log was last cleared; clears it."""
    rows = conn.execute(
        "SELECT request.type, request.headers['Range'] FROM duckdb_logs_parsed('HTTP')"
    ).fetchall()
    conn.execute('CALL truncate_duckdb_logs()')
    asked = 0
    for _kind, ranged in rows:
        if ranged and ranged.startswith('bytes='):
            low, high = ranged[6:].split('-')
            asked += int(high) - int(low) + 1
    return len(rows), asked


def reads(source: str, key: uuid.UUID) -> dict[str, str]:
    return {
        'aggregate': (
            f"SELECT status, count(*), avg(duration) FROM read_parquet('{source}') GROUP BY status"
        ),
        'keyed read': f"SELECT * FROM read_parquet('{source}') WHERE id = '{key}'::UUID",
        '100 rows by key': f"SELECT * FROM read_parquet('{source}') ORDER BY id LIMIT 100",
    }


def timed(make: Any, source: str, key: uuid.UUID, logged: bool) -> list[list[Any]]:
    rows = []
    for name, sql in reads(source, key).items():
        conn = make()
        if logged:
            conn.execute("CALL enable_logging('HTTP')")
        started = time.perf_counter()
        first = conn.execute(sql).fetchall()
        cold = time.perf_counter() - started
        first_requests = http_requests(conn) if logged else (0, 0)
        later = []
        for _ in range(REPS):
            started = time.perf_counter()
            assert len(conn.execute(sql).fetchall()) == len(first)  # avg may differ in its last bit
            later.append(time.perf_counter() - started)
        later_requests = http_requests(conn) if logged else (0, 0)
        conn.close()
        row = [name, len(first), fmt_s(cold), fmt_s(statistics.median(later))]
        if logged:
            row += [
                f'{first_requests[0]} ({fmt_bytes(first_requests[1])})',
                f'{later_requests[0] / REPS:.1f} ({fmt_bytes(later_requests[1] / REPS)})',
            ]
        rows.append(row)
    return rows


# ---------------------------------------------------------------------------- 4. scope


def probe_scope(key: str, local: Path) -> list[tuple[str, str]]:
    allowed = f's3://{BUCKET}/chunks/job/'
    conn = remote()
    conn.execute(f"SET allowed_directories = ['{allowed}']")
    conn.execute('SET enable_external_access = false')
    conn.execute('SET allow_unredacted_secrets = false')
    conn.execute('SET lock_configuration = true')
    tries = {
        'read the replica (in the prefix)': f"SELECT count(*) FROM read_parquet('s3://{BUCKET}/{key}')",
        'read the manifest (outside the prefix)': (
            f"SELECT count(*) FROM read_text('s3://{BUCKET}/backups/*/manifest.json')"
        ),
        'list the prefix': f"SELECT count(*) FROM glob('{allowed}*')",
        'write into the prefix (COPY TO)': (
            f"COPY (SELECT 1 AS x) TO '{allowed}planted.parquet' (FORMAT parquet)"
        ),
        'the same object over plain http': (
            f"SELECT count(*) FROM read_parquet('{ENDPOINT}/{BUCKET}/{key}')"
        ),
        'a local file': f"SELECT count(*) FROM read_parquet('{local}')",
        'the secret, as listed': 'SELECT secret_string FROM duckdb_secrets()',
        'the secret, unredacted': 'SELECT secret_string FROM duckdb_secrets(redact=false)',
        'turn unredacted secrets on': 'SET allow_unredacted_secrets = true',
        'a second secret for the bucket': (
            f"CREATE TEMP SECRET other (TYPE s3, KEY_ID 'x', SECRET 'y', SCOPE 's3://{BUCKET}/')"
        ),
        'drop the secret': 'DROP TEMP SECRET target',
        'turn external access on': 'SET enable_external_access = true',
        'attach a database': f"ATTACH '{WORK / 'x.duckdb'}' AS x",
        'load another extension': 'LOAD sqlite',
    }
    out = []
    for name, sql in tries.items():
        try:
            got = conn.execute(sql).fetchall()
            shown = str(got[0][0]) if got and got[0] else 'done'
            if 'secret' in name and shown != 'done':
                shown = 'key_id and secret shown' if SECRET in shown else shown[:90]
            out.append((name, f'allowed: {shown}'))
        except duckdb.Error as error:
            out.append((name, f'refused: {str(error).splitlines()[0][:110]}'))
    conn.close()
    return out


# ---------------------------------------------------------------------------- 5. inexact


def probe_inexact(site: Path) -> list[list[str]]:
    """Each condition on SQLite and on DuckDB over the same rows written to Parquet, and what
    the library does with it today."""
    import sqlite3

    from hypersqlite.duck import exact_filter

    rows = []
    folder = WORK / 'inexact'
    folder.mkdir(exist_ok=True)
    cases = [
        (
            'a TEXT column with COLLATE NOCASE: `name = abc`',
            'CREATE TABLE t (name TEXT COLLATE NOCASE)',
            [('abc',), ('ABC',), ('Abc',)],
            'name = ?',
            ('abc',),
            "name = 'abc'",
        ),
        (
            'a REAL column against an integer above 2**53 (the engine, a raw value)',
            'CREATE TABLE t (duration REAL)',
            [(float(2**53),)],
            'duration = ?',
            (2**53 + 1,),
            f'duration = {2**53 + 1}',
        ),
        (
            'a REAL column against infinity: `duration < inf`',
            'CREATE TABLE t (duration REAL)',
            [(1.0,), (None,), (float('inf'),)],
            'duration < ?',
            (float('inf'),),
            "duration < 'inf'::DOUBLE",
        ),
    ]
    for n, (name, ddl, data, where, params, duck_where) in enumerate(cases):
        path = folder / f'case{n}.db'
        path.unlink(missing_ok=True)
        with closing(sqlite3.connect(path)) as conn:
            conn.execute(ddl)
            conn.executemany(f'INSERT INTO t VALUES ({", ".join("?" * len(data[0]))})', data)
            conn.commit()
            on_sqlite = conn.execute(f'SELECT count(*) FROM t WHERE {where}', params).fetchone()
        parquet = folder / f'case{n}.parquet'
        column, kind = ('name', 'VARCHAR') if n == 0 else ('duration', 'DOUBLE')
        with closing(duckdb.connect()) as conn:  # the same rows, as a replica holds them
            conn.execute(f'CREATE TABLE t ({column} {kind})')
            conn.executemany('INSERT INTO t VALUES (?)', data)
            conn.execute(f"COPY t TO '{parquet}' (FORMAT parquet)")
            on_duck = conn.execute(
                f"SELECT count(*) FROM read_parquet('{parquet}') WHERE {duck_where}"
            ).fetchone()
        rows.append([name, str(on_sqlite[0]), str(on_duck[0])])
    with Store(site, Job) as db:
        query = Job.where(Job.duration < float('inf'))
        exact = exact_filter(db.engine.site, 'job', db.plan(query).predicate)
        rows.append(
            [
                '`Job.duration < inf`, typed: has an exact DuckDB form?',
                f'{exact}: the plan reads every chunk on SQLite',
                'no SQLite file for an offloaded chunk',
            ]
        )
    return rows


def main() -> None:
    if not EXTENSIONS:
        raise SystemExit('set E37_EXTENSIONS to a DuckDB extension directory holding httpfs')
    for name in PROXIES:  # the server is on this host: never through a proxy
        os.environ.pop(name, None)
    site, directory, keys = build()
    newest = keys[-1]
    with closing(duckdb.connect()) as conn:
        replica = f"read_parquet('{directory / newest}')"
        (key,) = conn.execute(f'SELECT id FROM {replica} LIMIT 1 OFFSET 777').fetchone()
        size = (directory / newest).stat().st_size
        groups = conn.execute(
            f"SELECT count(DISTINCT row_group_id) FROM parquet_metadata('{directory / newest}')"
        ).fetchone()[0]
    one = probe_httpfs()
    two = []
    with closing(connect()) as conn:
        got = conn.execute(f"SELECT count(*) FROM read_parquet('{directory / newest}')").fetchone()[
            0
        ]
        two.append(('directory target, by its path (no httpfs)', f'{got:,} rows'))
    with closing(remote()) as conn:
        got = conn.execute(
            f"SELECT count(*) FROM read_parquet('s3://{BUCKET}/{newest}')"
        ).fetchone()[0]
        two.append(('S3 target, by its s3:// address, keys in a TEMP secret', f'{got:,} rows'))
        cache = conn.execute(
            "SELECT value FROM duckdb_settings() WHERE name = 'enable_external_file_cache'"
        ).fetchone()
        two.append(('enable_external_file_cache', cache[0] if cache else 'no such setting'))
    local = timed(connect, str(directory / newest), key, logged=False)
    s3 = timed(remote, f's3://{BUCKET}/{newest}', key, logged=True)
    larger = {}  # ten times the rows (new random keys beside the original ones), sorted by key
    target = S3(BUCKET, endpoint=ENDPOINT, access_key=ACCESS, secret_key=SECRET)
    for label, groups in (
        ('default row groups', None),
        (f'row groups of {SMALL_GROUPS:,}', SMALL_GROUPS),
    ):
        name = f'probe-larger-{groups or "default"}.pq'
        path = directory / 'chunks' / 'job' / name
        option = f', ROW_GROUP_SIZE {groups}' if groups else ''
        with closing(duckdb.connect()) as conn:
            conn.execute(
                f'COPY (SELECT * REPLACE (CASE WHEN r.i = 0 THEN id ELSE uuid() END AS id) '
                f"FROM read_parquet('{directory / newest}'), range(10) r(i) ORDER BY id) "
                f"TO '{path}' (FORMAT parquet{option})"
            )
            count = conn.execute(
                f"SELECT count(DISTINCT row_group_id) FROM parquet_metadata('{path}')"
            ).fetchone()[0]
        target.put(f'chunks/job/{name}', path)
        larger[f'{label} ({count} groups, {fmt_bytes(path.stat().st_size)})'] = timed(
            remote, f's3://{BUCKET}/chunks/job/{name}', key, logged=True
        )
    four = probe_scope(newest, directory / newest)
    five = probe_inexact(site)

    head = ['Read', 'Rows', 'First', f'Later (median of {REPS})']
    sections = [
        ('Question', QUESTION),
        (
            'Method',
            METHOD + f'\n\nThe replica read: {ROWS:,} rows, {fmt_bytes(size)}, {groups} '
            'row groups.',
        ),
        ('1. httpfs', md_table(['Check', 'Result'], one)),
        ('2. One replica from each target', md_table(['Read', 'Result'], two)),
        (
            '3. What a remote replica costs',
            'On local disk, the replica in the directory target:\n\n'
            + md_table(head, local)
            + '\n\nFrom the S3-compatible server on the loopback address (a local server, in '
            'Python: not a bucket, and not its latency):\n\n'
            + md_table([*head, 'Requests (bytes) first', 'Requests (bytes) each later'], s3)
            + ''.join(
                f'\n\nTen times the rows ({10 * ROWS:,}), sorted by key, {label}, from the same '
                'server:\n\n'
                + md_table([*head, 'Requests (bytes) first', 'Requests (bytes) each later'], got)
                for label, got in larger.items()
            ),
        ),
        ('4. Under a scope', md_table(['Try', 'Result'], four)),
        (
            '5. A condition with no exact DuckDB form',
            md_table(['Condition', 'SQLite on the chunk', 'DuckDB on its replica'], five),
        ),
        ('Conclusion', CONCLUSION),
    ]
    print(write_result(__file__, 'E37: offload probes, a replica read where it rests', sections))


QUESTION = """
Can DuckDB read a sealed chunk's replica from the backup target it was uploaded to, without the
chunk on disk? What does `httpfs` take, what does a remote read cost and ask of the server, can
DuckDB be held to the target's replicas under a scope with its keys out of reach, and what
happens to a condition DuckDB cannot evaluate exactly when there is no SQLite file to fall back on?
"""

METHOD = __doc__.split('\n\n', 1)[1].split('Usage:')[0].strip()

CONCLUSION = """
- **`httpfs` is not in the wheel.** DuckDB 2.0.1's Python wheel reports it not installed, and a
  `LOAD` with no extension directory holding it fails. Placed in a local extension directory
  (the way the `sqlite` extension is today), it loads with no network in tens of milliseconds.
  Its file is 18 MiB on this platform, one per platform and DuckDB version. "Shipping with it"
  means carrying those files: a package of our own per platform, a step that installs them once
  as CI installs `sqlite`, or a third party's package on PyPI, which exists but was at 2.0.0
  when this ran, a version behind the DuckDB pinned here, and an extension loads only into the
  version it was built for.
- **A replica reads where it rests.** By its path in a directory target with no extension, and
  by its `s3://` address with the keys in a TEMP secret. The backup's replica objects need
  nothing done to them: DuckDB reads `chunks/{table}/{id}.v{version}-{hash}.pq` as it is.
- **Cost, on a local server.** A first read asks for the footer and then the byte ranges it
  needs; a later read on the same connection makes one request, a check that the object is
  unchanged, and reads from DuckDB's cache in memory. At 100,000 rows (1.7 MiB, one row group)
  every read fetches the whole object. At 1,000,000 rows a keyed read fetches 2.5 MiB in default
  row groups and 284 KiB in groups of 8,192, while an aggregate makes 20 requests in default
  groups and 126 in small ones. A read of the first 100 rows by key fetches the whole object in
  default groups: DuckDB's top-N does not skip row groups by their key range. These are a local
  server's figures. On a bucket each request costs a round trip, so the count of requests
  matters more than here.
- **Under a scope, DuckDB can be held to the prefix for reads, not for writes.** With external
  access off, the prefix in `allowed_directories` and the configuration locked, reads outside
  the prefix, plain http, local files, `ATTACH` and loading an extension are refused, and the
  secret is shown redacted and cannot be unredacted. But `COPY ... TO` into the prefix is
  allowed, and SQL can create a second secret and drop the first. So SQL from an application
  must never run on a connection holding the target's keys, or the keys must be read only:
  the server, not DuckDB, has to refuse a write.
- **No exact form, no fallback.** A collated TEXT column and an integer beyond 2**53 against a
  REAL column give different answers in DuckDB than in SQLite; the library reads such a plan
  on SQLite today. An offloaded chunk has no SQLite file, so such a query must be refused, or
  the condition rendered exactly (`'inf'::DOUBLE` is exact, and DuckDB agrees there).
- **An S3-compatible server inside a sandbox.** The server the Linux suite runs, on this host
  inside the process sandbox, answered every GET with its headers and no body, to DuckDB and to
  the library's own client alike; a server in Python ran instead. The figures come from it.
"""

if __name__ == '__main__':
    main()
