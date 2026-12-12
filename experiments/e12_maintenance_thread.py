# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""E12: maintenance in a thread of the writing process, against a separate process.

A service that inserts small batches all day also needs its replicas refreshed. The question is
whether that refresh can run in a thread of the same process, or whether it stalls the inserts
(the GIL, the shared index.db, the chunk files) enough that it belongs in a subprocess. The
refresh takes E10's route: a backup-API snapshot converted to Parquet by DuckDB's sqlite
extension, or, without the extension, rows streamed through Python.

The main thread inserts batches into the active chunk for a fixed time and records each batch's
latency. Alongside it, nothing runs; or a maintenance loop runs in a thread of the same process
(sharing the Site object); or the same loop runs in a separate process. The loop keeps sealed
chunks stale and refreshes them: it updates one row of a sealed chunk, then refreshes it.

Unlike most experiments this one drives the engine (`hypersqlite`) itself.
"""

import multiprocessing as mp
import os
import statistics
import threading
import time
from contextlib import closing
from datetime import UTC, datetime, timedelta
from pathlib import Path

from _common import TASK_DDL, extension_dir, fmt_s, md_table, scratch, task_rows, write_result

from hypersqlite.site import Site

CHUNKS = int(os.environ.get('E12_CHUNKS', '4'))
CHUNK_ROWS = int(os.environ.get('E12_CHUNK_ROWS', '200000'))
SECONDS = float(os.environ.get('E12_SECONDS', '8'))
BATCH = int(os.environ.get('E12_BATCH', '100'))
START = datetime(2026, 1, 1, tzinfo=UTC)
NOW = START + timedelta(hours=CHUNKS, minutes=30)
INSERT = 'INSERT INTO task VALUES (new_id(), ?, ?, ?, ?, ?, ?)'


class Clock:
    def __init__(self, now: datetime) -> None:
        self.now = now

    def __call__(self) -> datetime:
        return self.now


def build(path: Path) -> None:
    clock = Clock(START)
    with Site.open(path, clock=clock, extension_directory=extension_dir()) as site:
        site.index.execute(TASK_DDL)
        site.index.execute('CREATE INDEX task_status ON task (status)')
        site.make_hyper('task', rotation='@hourly', grace='0s', stats=['status', 'exit_code'])
        writer = site.writer('task')
        rows = task_rows(CHUNKS * CHUNK_ROWS)
        for hour in range(CHUNKS):
            clock.now = START + timedelta(hours=hour, minutes=1)
            with writer.insert() as conn:
                conn.executemany(
                    INSERT, (row[1:] for _, row in zip(range(CHUNK_ROWS), rows, strict=False))
                )
        clock.now = NOW
        with writer.insert() as conn:
            conn.executemany(INSERT, [row[1:] for row in task_rows(10, seed=7)])
        site.seal_due('task')


def sealed_keys(site: Site) -> list[tuple]:
    """One key in each sealed chunk, to update and so make its replica stale."""
    found = []
    for ref in site.plan('task').chunks:
        if ref.state == 'sealed':
            with closing(ref.read()) as conn:
                found.append((ref.id, conn.execute('SELECT id FROM task LIMIT 1').fetchone()[0]))
    return found


def maintain(site: Site, stop: threading.Event | None, deadline: float | None) -> int:
    """Update one row of a sealed chunk and refresh it, round robin; returns refreshes done."""
    done = 0
    keys = sealed_keys(site)
    while not (stop is not None and stop.is_set()) and not (
        deadline is not None and time.monotonic() > deadline
    ):
        chunk, key = keys[done % len(keys)]
        with site.update('task', key) as conn:
            conn.execute('UPDATE task SET exit_code = coalesce(exit_code, 0) WHERE id = ?', (key,))
        if site.refresh('task', chunk) is not None:
            done += 1
    return done


def child(path: str, use_extension: bool, ready, go, seconds: float, out) -> None:
    with Site.open(
        path, clock=Clock(NOW), extension_directory=extension_dir(), use_extension=use_extension
    ) as site:
        sealed_keys(site)  # warm up before the clock starts
        ready.set()
        go.wait()
        out.put(maintain(site, None, time.monotonic() + seconds))


def run(path: Path, mode: str, use_extension: bool) -> dict:
    clock = Clock(NOW)
    with Site.open(
        path, clock=clock, extension_directory=extension_dir(), use_extension=use_extension
    ) as site:
        writer = site.writer('task')
        rows = [row[1:] for row in task_rows(BATCH, seed=3)]
        with writer.insert() as conn:  # warm the writer's connection
            conn.executemany(INSERT, rows)
        stop = threading.Event()
        refreshes: list[int] = []
        process = None
        thread = None
        if mode == 'thread':
            thread = threading.Thread(target=lambda: refreshes.append(maintain(site, stop, None)))
        elif mode == 'process':
            context = mp.get_context('spawn')
            ready, go, out = context.Event(), context.Event(), context.Queue()
            process = context.Process(
                target=child, args=(str(path), use_extension, ready, go, SECONDS, out)
            )
            process.start()
            ready.wait()
            go.set()
        if thread is not None:
            thread.start()
        latencies = []
        deadline = time.monotonic() + SECONDS
        while time.monotonic() < deadline:
            begin = time.perf_counter()
            with writer.insert() as conn:
                conn.executemany(INSERT, rows)
            latencies.append(time.perf_counter() - begin)
        stop.set()
        if thread is not None:
            thread.join()
        if process is not None:
            refreshes.append(out.get())
            process.join()
    latencies.sort()

    def pct(p: float) -> float:
        return latencies[min(len(latencies) - 1, int(p * len(latencies)))]

    return {
        'batches': len(latencies),
        'rate': len(latencies) * BATCH / SECONDS,
        'p50': statistics.median(latencies),
        'p99': pct(0.99),
        'p999': pct(0.999),
        'max': latencies[-1],
        'refreshes': refreshes[0] if refreshes else 0,
    }


DECIDES = """
- **With the extension, a thread costs what a process costs.** DuckDB converts the snapshot
  outside the GIL, so the writer loses about a tenth of its rate and its tail moves by a
  millisecond or two, the same in a thread as in a separate process. Most of that cost is the
  disk and index.db, not the interpreter.
- **Without the extension, a thread stalls the writer.** The streaming route walks every row in
  Python while holding the GIL: the writer's rate halves and its p99.9 batch takes tens of
  milliseconds. In a separate process the same route costs no more than the extension route.
- So an in-process maintenance thread is safe only on the extension route. Where the extension
  is missing, maintenance belongs in a subprocess (or a separate `db maintain` process).
"""


def main() -> None:
    work = scratch('e12')
    path = work / 'site'
    if not (path / 'index.db').exists():
        print('building')
        build(path)
    routes = [(False, 'stream')]
    if extension_dir() is not None:
        routes.insert(0, (True, 'extension'))
    variants = [('none', True, '—')] + [
        (mode, flag, label) for mode in ('thread', 'process') for flag, label in routes
    ]
    rows = []
    for mode, flag, label in variants:
        print(mode, label)
        result = run(path, mode, flag)
        rows.append(
            (
                mode,
                label,
                f'{result["rate"]:,.0f}',
                fmt_s(result['p50']),
                fmt_s(result['p99']),
                fmt_s(result['p999']),
                fmt_s(result['max']),
                result['refreshes'],
            )
        )
    table = md_table(
        ('Maintenance', 'Route', 'Rows/s', 'p50', 'p99', 'p99.9', 'Max', 'Refreshes'), rows
    )
    result = write_result(
        __file__,
        'E12: refreshing replicas in a thread of the writing process',
        [
            (
                'Question',
                'Does a maintenance loop in a thread of the writing process stall its inserts '
                'enough that it belongs in a separate process?',
            ),
            (
                'Method',
                f'{CHUNKS} sealed chunks of {CHUNK_ROWS:,} rows (the task fixture, an index on '
                f'status). The main thread inserts {BATCH}-row batches into the active chunk for '
                f"{SECONDS:g} s, one transaction each, and records each batch's latency. The "
                'maintenance loop updates one row of a sealed chunk and refreshes it, round robin, '
                'in a thread sharing the Site object or in a spawned process with its own.',
            ),
            ('Results', table),
            ('What this decides', DECIDES),
        ],
    )
    print(result)


if __name__ == '__main__':
    main()
