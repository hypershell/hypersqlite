# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""E35: the batched write rate, by batch size, as the table grows, by marker and by writers.

One model, the widest row of an application that appends a row for each finished task: four
uuid7 columns that name things (`Stat`, `Indexed`), an outcome of six values (`Stat`,
`Indexed`), an exit status, a command of about 150 bytes and its arguments of about 100, and two
times. The table rotates at 256 MiB. Every rate is rows a second through `insert_many`, timed
around the call alone (the rows are built before it), against the same rows into one plain
SQLite file with the same table and indexes (the DDL is read from a chunk the library made).

Phases (`E35_PHASES`, default all four):

- `batch`: an empty table; batches of 1 to 10,000; markers as given, with no `Indexed` (bounds
  only) and with no `Stat` (an index only); the library and the plain file; at SQLite's default
  `synchronous` (FULL) and at NORMAL.
- `grow`: one table filled to `E35_GROW` rows in batches of 1,000, the rate kept for every
  `E35_SLAB` rows; at each power of ten from 10^6, the batch sizes again on the grown table.
  Then the plain file, the same way. Each is removed before the next is made.
- `writers`: 1, 2, 4 and 8 processes for `E35_SECONDS_W` seconds, batches of 1,000: all on one
  table, and each process cycling over three tables a batch at a time. The plain file beside it
  (one table). Each process builds four batches before the clock starts and sends them in turn
  (the store mints every key; the plain file's rows get fresh keys each time).
- `rows`: reports what each row and table took on disk at the end of `grow`.

Results are saved by label (`E35_LABEL`, default the commit) under the scratch directory, so a
run before a change and a run after it can be read side by side: `E35_REPORT=1` writes the
result from every saved label. Usage: `uv run python experiments/e35_write_rate.py`.
`E35_SECONDS` (2: insert time per batch-size point), `E35_SIZES` (1,10,100,1000,10000),
`E35_GROW` (10000000), `E35_SLAB` (1000000), `E35_WRITERS` (1,2,4,8), `E35_SECONDS_W` (5).
Automatic maintenance is as the store has it (on, unless `HYPERSQLITE_AUTO_MAINTAIN=0`);
`E35_EVERY` sets the least time between passes, in seconds, on every store the run makes.
"""

import json
import multiprocessing as mp
import os
import random
import shutil
import sqlite3
import subprocess
import sys
import time
import uuid
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parent))

from _common import fmt_bytes, md_table, scratch, write_result  # noqa: E402

import hypersqlite.chunk as chunk_module  # noqa: E402
import hypersqlite.site as site_module  # noqa: E402
from hypersqlite import NULL, Col, Hyper, Indexed, Stat, Store  # noqa: E402
from hypersqlite.ids import datetime_text  # noqa: E402

PHASES = os.environ.get('E35_PHASES', 'batch,grow,writers,rows').split(',')
SECONDS = float(os.environ.get('E35_SECONDS', '2'))
SIZES = [int(n) for n in os.environ.get('E35_SIZES', '1,10,100,1000,10000').split(',')]
GROW = int(os.environ.get('E35_GROW', '10000000'))
SLAB = int(os.environ.get('E35_SLAB', '1000000'))
WRITERS = [int(n) for n in os.environ.get('E35_WRITERS', '1,2,4,8').split(',')]
SECONDS_W = float(os.environ.get('E35_SECONDS_W', '5'))
EVERY = os.environ.get('E35_EVERY')
WORK = scratch('e35')
OUTCOMES = (
    ('succeeded', 0.80),
    ('failed', 0.10),
    ('timeout', 0.04),
    ('cancelled', 0.03),
    ('lost', 0.02),
    ('signalled', 0.01),
)


class Attempt(Hyper, rotate='256M', table='attempt'):
    uid: Stat[uuid.UUID, Indexed]
    task: Stat[uuid.UUID, Indexed]
    submission: Stat[uuid.UUID, Indexed]
    node: Stat[uuid.UUID, Indexed]
    outcome: Stat[str, Indexed]
    exit_status: Col[int | None] = NULL
    command: Col[str]
    args: Col[str]
    started: Col[datetime]
    ended: Col[datetime]


class AttemptNoIndex(Hyper, rotate='256M', table='attempt'):
    """The same row with bounds and no index."""

    uid: Stat[uuid.UUID]
    task: Stat[uuid.UUID]
    submission: Stat[uuid.UUID]
    node: Stat[uuid.UUID]
    outcome: Stat[str]
    exit_status: Col[int | None] = NULL
    command: Col[str]
    args: Col[str]
    started: Col[datetime]
    ended: Col[datetime]


class AttemptNoStat(Hyper, rotate='256M', table='attempt'):
    """The same row with an index and no bounds."""

    uid: Indexed[uuid.UUID]
    task: Indexed[uuid.UUID]
    submission: Indexed[uuid.UUID]
    node: Indexed[uuid.UUID]
    outcome: Indexed[str]
    exit_status: Col[int | None] = NULL
    command: Col[str]
    args: Col[str]
    started: Col[datetime]
    ended: Col[datetime]


class Start(Hyper, rotate='256M', table='start'):
    uid: Stat[uuid.UUID, Indexed]
    task: Stat[uuid.UUID, Indexed]
    submission: Stat[uuid.UUID, Indexed]
    node: Stat[uuid.UUID, Indexed]
    outcome: Stat[str, Indexed]
    exit_status: Col[int | None] = NULL
    command: Col[str]
    args: Col[str]
    started: Col[datetime]
    ended: Col[datetime]


class Task(Hyper, rotate='256M', table='task'):
    uid: Stat[uuid.UUID, Indexed]
    task: Stat[uuid.UUID, Indexed]
    submission: Stat[uuid.UUID, Indexed]
    node: Stat[uuid.UUID, Indexed]
    outcome: Stat[str, Indexed]
    exit_status: Col[int | None] = NULL
    command: Col[str]
    args: Col[str]
    started: Col[datetime]
    ended: Col[datetime]


MODELS = {'full': Attempt, 'no Indexed': AttemptNoIndex, 'no Stat': AttemptNoStat}
FIELDS = ('uid', 'task', 'submission', 'node', 'outcome', 'exit_status', 'command', 'args',
          'started', 'ended')  # fmt: skip


# ---------------------------------------------------------------------------- rows


class Rows:
    """Rows as an application appends them: a submission's tasks in order, on a few nodes."""

    def __init__(self, seed: int) -> None:
        self.rng = random.Random(seed)
        self.submission = uuid.uuid7()
        self.nodes = [uuid.uuid7() for _ in range(64)]
        self.part = 0
        self.weights = [w for _, w in OUTCOMES]
        self.names = [o for o, _ in OUTCOMES]

    def values(self, n: int) -> list[tuple]:
        rng = self.rng
        out = []
        now = datetime.now(UTC)
        outcomes = rng.choices(self.names, self.weights, k=n)
        for i in range(n):
            if self.part % 100_000 == 0:
                self.submission = uuid.uuid7()
            self.part += 1
            outcome = outcomes[i]
            started = now - timedelta(seconds=rng.uniform(1, 600))
            out.append(
                (
                    uuid.uuid7(),
                    uuid.uuid7(),
                    self.submission,
                    self.nodes[rng.randrange(64)],
                    outcome,
                    0 if outcome == 'succeeded' else rng.choice((1, 2, 137, None)),
                    '/opt/apps/pipeline/bin/stage-run --config /data/project/config/'
                    f'pipeline-{self.part % 97:02d}.toml --threads 4 --memory 8G --log-level info'
                    f' --checkpoint-every 300 --input-format parquet --part {self.part:010d}',
                    f'--input /scratch/run/in/{self.part:010d}.parquet --output '
                    f'/scratch/run/out/{self.part:010d}.parquet --seed {rng.getrandbits(32)}',
                    started,
                    now,
                )
            )
        return out

    def structs(self, model: type, n: int) -> list[Any]:
        return [model(**dict(zip(FIELDS, v, strict=True))) for v in self.values(n)]

    def plain(self, n: int) -> list[tuple]:
        return [
            (
                uuid.uuid7().bytes,
                *(x.bytes for x in v[:4]),
                *v[4:8],
                datetime_text(v[8]),
                datetime_text(v[9]),
            )  # fmt: skip
            for v in self.values(n)
        ]


# ---------------------------------------------------------------------------- targets


def normal_sync() -> None:
    """Open every chunk at synchronous = NORMAL (this process)."""
    opened = chunk_module.open_chunk

    def open_chunk(*args: Any, **kwargs: Any) -> sqlite3.Connection:
        conn = opened(*args, **kwargs)
        conn.execute('PRAGMA synchronous = NORMAL')
        return conn

    chunk_module.open_chunk = open_chunk
    site_module.open_chunk = open_chunk  # type: ignore[attr-defined]


class Library:
    def __init__(self, path: Path, model: type) -> None:
        self.store = Store(path, model)
        self.model = model
        self.passes = 0
        if EVERY:
            self.store.set_auto_maintain(True, every=float(EVERY))

    def make(self, rows: Rows, n: int) -> Any:
        return rows.structs(self.model, n)

    def again(self, batch: Any) -> Any:
        return batch  # the store mints every key: the same rows can go in again

    def insert(self, batch: Any) -> None:
        self.store.insert_many(batch)

    def close(self) -> None:
        self.passes = self.store.engine.auto.started
        self.store.close()


def plain_ddl() -> list[str]:
    """The table and indexes the library makes for Attempt, read from a chunk it made."""
    path = WORK / 'ddl'
    shutil.rmtree(path, ignore_errors=True)
    with Store(path, Attempt) as db:
        db.insert(Attempt, Rows(0).structs(Attempt, 1)[0])
    chunk = next((path / 'attempt').glob('*.db'))
    with sqlite3.connect(chunk) as conn:
        ddl = [
            sql
            for (sql,) in conn.execute(
                "SELECT sql FROM sqlite_schema WHERE tbl_name = 'attempt' AND sql IS NOT NULL "
                'ORDER BY type DESC'
            )
        ]
    shutil.rmtree(path)
    return ddl


class Plain:
    """One SQLite file in WAL mode, the same table and indexes, keys minted in Python."""

    def __init__(self, path: Path, ddl: list[str], sync: str = 'default') -> None:
        path.mkdir(parents=True, exist_ok=True)
        self.conn = sqlite3.connect(path / 'attempt.db', isolation_level=None, timeout=60)
        self.conn.execute('PRAGMA journal_mode = WAL')
        self.conn.execute('PRAGMA busy_timeout = 60000')
        if sync == 'normal':
            self.conn.execute('PRAGMA synchronous = NORMAL')
        with_table = self.conn.execute(
            "SELECT 1 FROM sqlite_schema WHERE name = 'attempt'"
        ).fetchone()
        if not with_table:
            self.conn.execute('BEGIN IMMEDIATE')
            for statement in ddl:
                self.conn.execute(statement)
            self.conn.execute('COMMIT')
        marks = ', '.join('?' * 11)
        self.sql = f'INSERT INTO attempt (id, {", ".join(FIELDS)}) VALUES ({marks})'

    def make(self, rows: Rows, n: int) -> Any:
        return rows.plain(n)

    def again(self, batch: Any) -> Any:
        return [(uuid.uuid7().bytes, *row[1:]) for row in batch]  # fresh keys, as a store mints

    def insert(self, batch: Any) -> None:
        self.conn.execute('BEGIN IMMEDIATE')
        self.conn.executemany(self.sql, batch)
        self.conn.execute('COMMIT')

    def close(self) -> None:
        self.conn.close()


def rate(target: Any, rows: Rows, size: int, seconds: float, cap: int | None = None) -> dict:
    """Insert batches of `size` until `seconds` of insert time (or `cap` rows): rows a second."""
    spent, done, calls = 0.0, 0, 0
    while spent < seconds and (cap is None or done < cap):
        batch = target.make(rows, size)
        t0 = time.perf_counter()
        target.insert(batch)
        spent += time.perf_counter() - t0
        done += size
        calls += 1
    return {'rows': done, 'calls': calls, 'seconds': spent, 'rate': done / spent}


def fresh(name: str) -> Path:
    path = WORK / name
    shutil.rmtree(path, ignore_errors=True)
    return path


def disk(path: Path) -> int:
    return sum(p.stat().st_size for p in path.rglob('*') if p.is_file())


# ---------------------------------------------------------------------------- phases


def phase_batch(ddl: list[str]) -> list[dict]:
    out = []
    for sync in ('default', 'normal'):
        targets: list[tuple[str, Callable[[], Any]]] = [
            (label, lambda m=model: Library(fresh('batch'), m)) for label, model in MODELS.items()
        ]
        targets.append(('plain SQLite', lambda s=sync: Plain(fresh('batch'), ddl, s)))
        for label, make in targets:
            if sync == 'normal' and label in ('no Indexed', 'no Stat'):
                continue
            for size in SIZES:
                if sync == 'normal' and label != 'plain SQLite':
                    normal_sync()
                target = make()
                rows = Rows(size)
                rate(target, rows, size, min(0.2, SECONDS / 10))  # warm: the file, the plan
                found = rate(target, rows, size, SECONDS)
                target.close()
                if sync == 'normal' and label != 'plain SQLite':
                    restore_sync()
                found.update(target=label, sync=sync, size=size)
                found['passes'] = getattr(target, 'passes', 0)
                print(
                    f'batch  {sync:7} {label:13} {size:6} {found["rate"]:12,.0f} rows/s'
                    f'  {found["passes"]} pass(es)'
                )
                out.append(found)
    shutil.rmtree(WORK / 'batch', ignore_errors=True)
    return out


_OPEN_CHUNK = chunk_module.open_chunk


def restore_sync() -> None:
    chunk_module.open_chunk = _OPEN_CHUNK
    site_module.open_chunk = _OPEN_CHUNK  # type: ignore[attr-defined]


def phase_grow(ddl: list[str]) -> dict:
    out: dict[str, Any] = {}
    for label, make in (
        ('library', lambda: Library(fresh('grow'), Attempt)),
        ('plain SQLite', lambda: Plain(fresh('grow'), ddl)),
    ):
        target = make()
        rows = Rows(7)
        slabs, sweeps = [], []
        total, mark = 0, 10**6
        while total < GROW:
            found = rate(target, rows, 1000, float('inf'), cap=min(SLAB, GROW - total))
            total += found['rows']
            slabs.append({'at': total, 'rate': found['rate']})
            print(f'grow   {label:13} {total:13,} {found["rate"]:12,.0f} rows/s')
            if total >= mark:
                for size in SIZES:
                    swept = rate(target, rows, size, SECONDS)
                    total += swept['rows']
                    sweeps.append({'at': mark, 'size': size, 'rate': swept['rate']})
                    print(f'grow   {label:13} at {mark:,} batch {size:6} {swept["rate"]:12,.0f}')
                mark *= 10
        target.close()
        path = WORK / 'grow'
        chunks = len(list((path / 'attempt').glob('*.db'))) if label == 'library' else 1
        out[label] = {
            'slabs': slabs,
            'sweeps': sweeps,
            'rows': total,
            'bytes': disk(path),
            'chunks': chunks,
        }
        shutil.rmtree(path)
    return out


def _writer(args: tuple) -> None:
    kind, path, ddl, tables, seconds, barrier, seed, queue = args
    rows = Rows(seed)
    if kind == 'library':
        models = [{'attempt': Attempt, 'start': Start, 'task': Task}[t] for t in tables]
        store = Store(path, *models)
        targets = []
        for model in models:
            target = Library.__new__(Library)
            target.store, target.model = store, model
            targets.append(target)
    else:
        targets = [Plain(path, ddl)]
    batches = [t.make(rows, 1000) for _ in range(4) for t in targets]  # built before the clock
    barrier.wait()
    t0 = time.perf_counter()
    done, turn = 0, 0
    while time.perf_counter() - t0 < seconds:
        target = targets[turn % len(targets)]
        target.insert(target.again(batches[turn % len(batches)]))
        done += 1000
        turn += 1
    elapsed = time.perf_counter() - t0
    if kind == 'library':
        store.close()
    else:
        targets[0].close()
    queue.put({'rows': done, 'seconds': elapsed})


def phase_writers(ddl: list[str]) -> list[dict]:
    out = []
    ctx = mp.get_context('spawn')
    for kind, tables in (
        ('library', ('attempt',)),
        ('library', ('attempt', 'start', 'task')),
        ('plain', ('attempt',)),
    ):
        for n in WRITERS:
            path = fresh('writers')
            if kind == 'library':
                models = [{'attempt': Attempt, 'start': Start, 'task': Task}[t] for t in tables]
                Store(path, *models).close()
            else:
                Plain(path, ddl).close()
            barrier, queue = ctx.Barrier(n), ctx.Queue()
            procs = [
                ctx.Process(
                    target=_writer, args=((kind, path, ddl, tables, SECONDS_W, barrier, i, queue),)
                )
                for i in range(n)
            ]
            for proc in procs:
                proc.start()
            results = [queue.get() for _ in procs]
            for proc in procs:
                proc.join()
            total = sum(r['rows'] for r in results)
            seconds = max(r['seconds'] for r in results)
            label = 'plain SQLite' if kind == 'plain' else f'library, {len(tables)} table(s)'
            found = {'target': label, 'writers': n, 'rows': total, 'rate': total / seconds}
            print(f'writers {label:22} {n} {found["rate"]:12,.0f} rows/s')
            out.append(found)
    shutil.rmtree(WORK / 'writers', ignore_errors=True)
    return out


# ---------------------------------------------------------------------------- report


def label() -> str:
    given = os.environ.get('E35_LABEL')
    if given:
        return given
    root = Path(__file__).resolve().parent.parent
    sha = subprocess.run(
        ['git', 'rev-parse', '--short', 'HEAD'], cwd=root, capture_output=True, text=True
    ).stdout.strip()
    dirty = subprocess.run(
        ['git', 'status', '--porcelain', 'src'], cwd=root, capture_output=True, text=True
    ).stdout.strip()
    return sha + ('+' if dirty else '')


def run() -> None:
    name = label()
    saved = WORK / f'{name}.json'
    results = json.loads(saved.read_text()) if saved.exists() else {}
    results['label'] = name
    ddl = plain_ddl()
    if 'batch' in PHASES:
        results['batch'] = phase_batch(ddl)
    if 'grow' in PHASES:
        results['grow'] = phase_grow(ddl)
        results['grow_target'] = GROW
    if 'writers' in PHASES:
        results['writers'] = phase_writers(ddl)
    saved.write_text(json.dumps(results, indent=1))
    print(f'saved {saved}')


def k(value: float) -> str:
    return f'{value:,.0f}'


def report() -> None:
    runs = [json.loads(p.read_text()) for p in sorted(WORK.glob('*.json'))]
    runs.sort(key=lambda found: found['label'] != FIRST)  # the run before the change first
    sections: list[tuple[str, str]] = [
        (
            'Question',
            'How many rows a second does one process append through `insert_many`, by batch '
            'size? Does it hold as the table grows to 10^7 rows and beyond? What does each '
            'marker cost, what do more writers give, and how far is it from the same rows into '
            'one plain SQLite file?',
        ),
        ('Method', __doc__.split('\n\n', 1)[1].split('Results are saved')[0]),
    ]
    for found in runs:
        name = found['label']
        if 'batch' in found:
            by = {(r['target'], r['sync'], r['size']): r['rate'] for r in found['batch']}
            heads = ['Batch', *[f'{t} ({s})' for t, s in _columns(found['batch'])]]
            table = [
                [f'{size:,}', *[k(by[(t, s, size)]) for t, s in _columns(found['batch'])]]
                for size in sorted({r['size'] for r in found['batch']})
            ]
            sections.append(
                (f'Results at {name}: rows a second by batch size', md_table(heads, table))
            )
        if 'grow' in found:
            text = []
            for target, g in found['grow'].items():
                every = max(1, len(g['slabs']) // 20)  # at most about twenty lines a table
                kept = g['slabs'][::every] + (
                    [g['slabs'][-1]] if len(g['slabs']) % every != 1 else []
                )
                slabs = [[f'{s["at"]:,}', k(s['rate'])] for s in kept]
                shown = f'shown every {SLAB * every:,}' if every > 1 else f'every {SLAB:,}'
                text.append(
                    f'**{target}**, batches of 1,000, the rate of each {SLAB:,}, {shown} rows:\n'
                )
                text.append(md_table(['Rows in the table', 'Rows a second'], slabs))
                if g['sweeps']:
                    marks = sorted({s['at'] for s in g['sweeps']})
                    by = {(s['at'], s['size']): s['rate'] for s in g['sweeps']}
                    sizes = sorted({s['size'] for s in g['sweeps']})
                    text.append(f'\n**{target}**, by batch size on the grown table:\n')
                    text.append(
                        md_table(
                            ['Rows in the table', *[f'{s:,}' for s in sizes]],
                            [[f'{m:,}', *[k(by[(m, s)]) for s in sizes]] for m in marks],
                        )
                    )
                text.append(
                    f'\n{g["rows"]:,} rows in {g["chunks"]} file(s), {fmt_bytes(g["bytes"])} '
                    f'({g["bytes"] / g["rows"]:,.0f} bytes a row).\n'
                )
            sections.append((f'Results at {name}: as the table grows', '\n'.join(text)))
        if 'writers' in found:
            targets = list(dict.fromkeys(r['target'] for r in found['writers']))
            by = {(r['target'], r['writers']): r['rate'] for r in found['writers']}
            ns = sorted({r['writers'] for r in found['writers']})
            table = [[t, *[k(by[(t, n)]) for n in ns]] for t in targets]
            sections.append(
                (
                    f'Results at {name}: writers in separate processes, batches of 1,000',
                    md_table(['Target', *[f'{n} writer(s)' for n in ns]], table),
                )
            )
    sections += [('Sync settings and a loss of power', DURABILITY), ('Conclusion', CONCLUSION)]
    write_result(__file__, 'E35: the batched write rate', sections)


FIRST = os.environ.get('E35_FIRST', 'de99aa1')  # the label of the run before the change

DURABILITY = """
Both the library's chunks and the plain file are in WAL mode at SQLite's default `synchronous`
(FULL), the library's default: each commit syncs the WAL before it returns, so a committed
batch survives a process crash and, where the sync reaches the disk, a loss of power. At NORMAL
the WAL is synced only at a checkpoint: a process crash loses nothing, and a loss of power may
take the batches committed since the last checkpoint, never leaving the file inconsistent.
NORMAL gained the library 1% or less at batches of 100 and more (8% at 10, 13% at one), and
the plain file under 1% at 100 and more (10% at 10, 27% at one): past small batches the sync
is not what a batch waits for. On macOS a sync is `fsync`, which does not flush the
drive's own cache (`fullfsync` is off), so there a loss of power can take recent batches even
at FULL; on Linux `fsync` reaches the disk. The numbers here are macOS's.
"""

CONCLUSION = """
- **The library's ceiling was a trigger, not SQLite.** Before the change (`de99aa1`) one process
  plateaued at about 21,000 rows a second from batches of 100 up, with or without `Stat`, while
  the same table without `Indexed` reached 70,000 and the plain file 135,000 to 157,000. The
  write guard armed a TEMP trigger on every insert, and any trigger on a table makes SQLite keep
  a statement journal for each statement, which with several indexes writes most of the pages
  twice (measured apart while finding the cause: a plain file with the same five indexes took
  180,000 rows a second without a trigger and 28,000 with one that never fires). The typed
  inserts now check keys in Python and arm none.
- **After (`590e0ec`), batches of 1,000 and 10,000 run at 60,000 and 62,000 rows a second, three
  times before**: 5,000 at a batch of one (a sync per commit), 20,000 at 10, 42,000 at 100. The
  plain file is still about twice that; the rest is the library's own work per row in Python
  (minting the key in commit order, encoding the row, checking it).
- **The rate holds as the table grows.** 59,000 rows a second at 10^6 rows, 58,000 at 10^7, and
  54,000 to 58,000 all the way to 10^8 (100 million rows in 253 chunks of 256 MiB, 63 GiB, 676
  bytes a row); the sweep by batch size at 10^8 is the one at 10^6. One plain file slows as its
  indexes deepen: 131,000 at 10^6, 116,000 at 10^7, 100,000 at 10^8.
- **Markers.** `Stat` costs an insert nothing (bounds are taken at the seal). `Indexed` on five
  columns is the difference between 84,000 and 60,000 rows a second at batches of 1,000.
- **More writers.** On one table, writers share the active chunk's write lock: 40,000 rows a
  second for one, 55,000 for two, 59,000 for four, 66,000 for eight (19,000 to 22,000 before).
  Spread over three tables they write side by side: 51,000, 86,000, 135,000 and 171,000 (21,000
  to 39,000 before), past the plain file's 52,000 to 104,000 into one file. One writer here
  ran at 40,000 against 60,000 in the batch phase, and the plain file at 52,000 against 136,000,
  before and after the change alike; why a fresh process for five seconds runs slower was not
  pinned down, so this phase's rates compare numbers of writers with each other, not with the
  phases above.
- **Automatic maintenance costs an insert about 1% at most.** The labels `auto-off`, `auto-off2`
  (`HYPERSQLITE_AUTO_MAINTAIN=0`), `auto-on`, `auto-on2` (the default) and `auto-on1s`
  (`E35_EVERY=1`) ran the batch phase at batches of 1 and 1,000, 10 seconds a point. On, each
  fresh table's first insert started one pass; with a pass due every second, 11 to 15 passes ran
  during each point. Batches of 1,000 with five indexes: 58,900 and 59,400 rows a second off,
  59,400 and 59,100 on, 59,200 with a pass every second, all within the 0.9% two runs of one
  setting differ by. Single rows: 4,920 and 4,910 off, 4,850 and 4,840 on, 4,890 with a pass
  every second; on is about 1% under in both runs, the look each insert takes at the clock. The
  passes here have little to do (the tables are small and never rotate), so these are the cost
  of looking and of starting passes. What a pass that seals and warms costs a writer beside it is
  E12's: 6% for a thread on the extension route, 4% for a subprocess on the streaming route.
"""


def _columns(batch: list[dict]) -> list[tuple[str, str]]:
    return list(dict.fromkeys((r['target'], r['sync']) for r in batch))


if __name__ == '__main__':
    if os.environ.get('E35_REPORT') == '1':
        report()
    else:
        run()
        report()
