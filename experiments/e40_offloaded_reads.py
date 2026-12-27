# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""E40: what a read of offloaded chunks costs, through the library.

A store of one hyper table, `job`, rotated hourly, `E40_ROWS` rows in each of `E40_CHUNKS` chunks,
backed up with replicas; the older half of its chunks is then offloaded with `db.offload` and
their files here replaced by stubs. Three copies of the store: one with every chunk local, one
offloaded to a directory, one offloaded to an S3-compatible server on the loopback address
(`E40_S3_ENDPOINT`, bucket `E40_S3_BUCKET`, throwaway keys `E40_S3_ACCESS_KEY` and
`E40_S3_SECRET_KEY`). DuckDB's extensions are read from `HYPERSQLITE_DUCKDB_EXTENSIONS`; nothing
is installed.

Every read goes through the typed store (`db.all`, `db.get`), and must return the same rows on
all three:

- an aggregate over every chunk, offloaded and local;
- the same over the local chunks alone, by a bound on the key: it should ask the target nothing;
- a `get` by a key in an offloaded chunk, and one by a key in a local chunk;
- the newest 100 rows, which are local, and the oldest 100, which are offloaded;
- rows by a bound on a `Stat` column with a limit.

For each: the first read on a store just opened (it loads `httpfs` and reads each object's
footer), the median of `E40_REPS` later ones, and the HTTP requests and bytes each asked for
(DuckDB's own HTTP log, on a run of its own). Also what `offload` and `restore_chunk` themselves
take, a chunk.

The server is on this host: a request here costs well under a millisecond, and on a bucket
a round trip. Read the requests, not the times, for what a bucket would take.

Usage: `uv run python experiments/e40_offloaded_reads.py`. `E40_ROWS` (100,000), `E40_CHUNKS` (8),
`E40_REPS` (20).
"""

import os
import random
import shutil
import statistics
import sys
import time
import uuid
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parent))

from _common import fmt_bytes, fmt_s, md_table, scratch, write_result  # noqa: E402

from hypersqlite import Col, Hyper, Indexed, Stat, Store, avg, count  # noqa: E402
from hypersqlite.backup import S3  # noqa: E402

ROWS = int(os.environ.get('E40_ROWS', '100000'))
CHUNKS = int(os.environ.get('E40_CHUNKS', '8'))
REPS = int(os.environ.get('E40_REPS', '20'))
ENDPOINT = os.environ.get('E40_S3_ENDPOINT', 'http://127.0.0.1:7070')
BUCKET = os.environ.get('E40_S3_BUCKET', 'offload-reads')
KEYS = (
    os.environ.get('E40_S3_ACCESS_KEY', 'throwaway'),
    os.environ.get('E40_S3_SECRET_KEY', 'throwaway-secret'),
)
WORK = scratch('e40')
START = datetime(2026, 4, 1, tzinfo=UTC)
AWAY = CHUNKS // 2


class Job(
    Hyper,
    rotate='@hourly',
    grace='0s',
    columnar_after='1m',
    offload_after=f'{CHUNKS - AWAY} chunks',
):
    status: Stat[str, Indexed]
    host: Stat[str]
    duration: Col[float | None]
    exit_code: Col[int | None]


class Clock:
    def __init__(self) -> None:
        self.now = START

    def __call__(self) -> datetime:
        return self.now


CLOCK = Clock()


def opened(site: Path) -> Store:
    return Store(site, Job, clock=CLOCK, credentials=lambda: KEYS)


def build(site: Path) -> None:
    rng = random.Random(40)
    with opened(site) as db:
        db.set_auto_maintain(False)
        for hour in range(CHUNKS):
            CLOCK.now = START + timedelta(hours=hour, minutes=1)
            for start in range(0, ROWS, 10_000):
                batch = []
                for _ in range(min(10_000, ROWS - start)):
                    status = rng.choices(['completed', 'failed', 'running'], [92, 5, 3])[0]
                    batch.append(
                        Job(
                            status=status,
                            host=f'n{rng.randrange(1000):04d}',
                            duration=rng.uniform(1, 3600) if status != 'running' else None,
                            exit_code={'completed': 0, 'failed': 1}.get(status),
                        )
                    )
                db.insert_many(batch)
        CLOCK.now = START + timedelta(hours=CHUNKS + 1)
        db.maintain()  # rotates the last chunk, seals every chunk
        CLOCK.now += timedelta(minutes=5)
        db.maintain()  # builds the replicas


def offloaded(site: Path, target: Any) -> tuple[list[uuid.UUID], float, int]:
    """Back the store up to the target and offload the older half: the chunks, the time a chunk
    took, and the bytes freed here."""
    with opened(site) as db:
        db.backup(target)
        before = sum(p.stat().st_size for p in (site / 'job').iterdir())
        started = time.perf_counter()
        report = db.offload(target)
        took = (time.perf_counter() - started) / AWAY
        assert report is not None and len(report.offloaded) == AWAY, report
        CLOCK.now += timedelta(minutes=5)
        db.maintain()
        assert not db.engine.check()['job'].unswapped
        after = sum(p.stat().st_size for p in (site / 'job').iterdir())
    return [chunk for _, chunk in report.offloaded], took, before - after


def queries(db: Store) -> dict[str, Callable[[Store], Any]]:
    """The reads, by name, over keys taken from the store itself."""
    middle = START + timedelta(hours=AWAY)
    old = db.all(Job.where().oldest(1000))[-1].id
    new = db.all(Job.where().newest(1000))[-1].id
    grouped = Job.where().group(Job.status).agg(n=count(), mean=avg(Job.duration))
    recent = (
        Job.where(Job.id.since(middle)).group(Job.status).agg(n=count(), mean=avg(Job.duration))
    )
    failed = Job.where((Job.status == 'failed') & (Job.host == 'n0500')).oldest(20)
    return {
        'aggregate, every chunk': lambda db: db.all(grouped),
        'aggregate, the local chunks': lambda db: db.all(recent),
        '`get`, an offloaded row': lambda db: db.get(Job, old),
        '`get`, a local row': lambda db: db.get(Job, new),
        'newest 100': lambda db: db.all(Job.where().newest(100)),
        'oldest 100': lambda db: db.all(Job.where().oldest(100)),
        'oldest 20 of a status and host': lambda db: db.all(failed),
    }


def plain(found: Any) -> Any:
    """Rows to compare: means agree within the last bits, whatever engine summed them."""
    if isinstance(found, list) and found and isinstance(found[0], dict):
        return sorted((r['status'], r['n'], f'{r["mean"] or 0:.9g}') for r in found)
    return found


def requests(db: Store) -> tuple[int, int]:
    """HTTP requests and the bytes they asked for since last called; clears the log."""
    with db.engine.site.remote.connect() as conn:
        rows = conn.execute(
            "SELECT request.type, request.headers['Range'] FROM duckdb_logs_parsed('HTTP')"
        ).fetchall()
        conn.execute('CALL truncate_duckdb_logs()')
    asked = 0
    for _, ranged in rows:
        if ranged and ranged.startswith('bytes='):
            low, high = ranged[6:].split('-')
            asked += int(high) - int(low) + 1
    return len(rows), asked


def measure(site: Path, name: str, *, logged: bool) -> tuple[Any, float, float, list[str]]:
    """One read's rows, first time and later median; and its requests, first and later."""
    with opened(site) as db:
        run = queries_of[name]
        started = time.perf_counter()
        found = run(db)
        first = time.perf_counter() - started
        later = []
        for _ in range(REPS):
            started = time.perf_counter()
            run(db)
            later.append(time.perf_counter() - started)
    asked = []
    if logged:
        with opened(site) as db:
            with db.engine.site.remote.connect() as conn:
                conn.execute("CALL enable_logging('HTTP')")
            for _ in range(2):
                queries_of[name](db)
                n, size = requests(db)
                asked.append(f'{n} ({fmt_bytes(size)})' if n else '0')
    return plain(found), first, statistics.median(later), asked


def main() -> None:
    global queries_of
    shutil.rmtree(WORK, ignore_errors=True)
    WORK.mkdir(parents=True)
    build(WORK / 'local')
    for name in ('directory', 's3'):
        shutil.copytree(WORK / 'local', WORK / name)
    bucket = S3(
        BUCKET,
        prefix=f'e40-{uuid.uuid4().hex[:8]}',
        endpoint=ENDPOINT,
        access_key=KEYS[0],
        secret_key=KEYS[1],
    )
    work = []
    drops = {}
    for name, target in (('directory', WORK / 'target'), ('s3', bucket)):
        drops[name] = offloaded(WORK / name, target)
    with opened(WORK / 'local') as db:
        queries_of = queries(db)
    rows = []
    for name in queries_of:
        local = measure(WORK / 'local', name, logged=False)
        folder = measure(WORK / 'directory', name, logged=False)
        s3 = measure(WORK / 's3', name, logged=True)
        assert local[0] == folder[0] == s3[0], name
        rows.append([name, *(fmt_s(t) for one in (local, folder, s3) for t in one[1:3]), *s3[3]])
    for name in ('directory', 's3'):
        chunks, took, freed = drops[name]
        with opened(WORK / name) as db:
            started = time.perf_counter()
            assert db.restore_chunk(Job, chunks[0])
            back = time.perf_counter() - started
        work.append([name, AWAY, fmt_s(took), fmt_bytes(freed), fmt_s(back)])
    replica = next(p for p in (WORK / 'target/chunks/job').glob('*.pq')).stat().st_size
    write_result(
        __file__,
        'E40: reads of offloaded chunks, through the library',
        [
            (
                'Question',
                "With half of a store's chunks offloaded, what does each kind of read cost and "
                'ask of the target, beside the same read with every chunk local, and does it '
                'return the same rows?',
            ),
            ('Method', __doc__.split('\n\n', 1)[1].rsplit('\n\nUsage:', 1)[0]
             + f'\n\nThe store: {CHUNKS} chunks of {ROWS:,} rows, {AWAY} of them offloaded; a '
             f'replica is {fmt_bytes(replica)}.'),
            (
                'Reads',
                'Every read returned the same rows on all three stores. Requests are the S3 '
                "store's.\n\n"
                + md_table(
                    (
                        'Read', 'Local, first', 'later', 'Directory, first', 'later',
                        'S3 on this host, first', 'later', 'Requests, first', 'later',
                    ),
                    rows,
                ),
            ),
            (
                'Offloading and bringing back',
                md_table(
                    ('Target', 'Chunks', '`offload`, a chunk', 'Freed here', '`restore_chunk`'),
                    work,
                ),
            ),
            ('Conclusion', CONCLUSION),
        ],
    )  # fmt: skip


queries_of: dict[str, Callable[[Store], Any]] = {}
CONCLUSION = """
- **The rows are the same** with every chunk local, half of them in a directory, and half in an
  S3-compatible server.
- **A read that prunes the offloaded chunks asks the target nothing.** An aggregate bounded by the
  key to the local chunks, a `get` of a local row and the newest 100 made no request, and cost what
  they cost with every chunk local.
- **A first read of a chunk makes two requests:** one for the footer, one for the columns it needs
  or, for a replica of this size (one row group), nearly the whole object. A later read by the
  same open store makes one small request a chunk, which checks that the object is unchanged,
  and takes the bytes from DuckDB's memory.
- **A `get` in an offloaded chunk reads a row group to find one row.** It costs twenty to
  thirty times a local one here once the object is in memory; on a bucket, a round trip for each
  request.
- **A read of the oldest rows with a limit asks every offloaded chunk it keeps.** Newest first, the
  walk stops at the first chunk that fills the limit; oldest first, the library merges all the
  chunks the condition keeps, as it does on local files, where a chunk that gives no row costs
  little. Bound such a read by the key.
- **`offload` downloads both of a chunk's objects and compares every row** before it lets the file
  go, so its time grows with the chunk, and on a bucket with the bandwidth too. The bytes freed
  are the chunk's file and its local replica, less a stub of a few pages.
- These are figures of a server on this host. On a bucket, a first read waits for its requests one
  after another in a chunk, so the requests are what to count.
"""

if __name__ == '__main__':
    main()
