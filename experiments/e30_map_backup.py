# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""E30: E25's three backups with a mapped table, against the same rows with no map; and what a
restore keeps of the map: its pairs, the marks, and what the next pass writes again.

Usage: `uv run python experiments/e30_map_backup.py`. `E30_CHUNKS` sealed chunks (24),
`E30_ROWS` rows in each (50,000), `E30_JOBS` new jobs a chunk (5,000), `E30_NODES` rows of the
ordinary table (5,000).
"""

import os
import random
import shutil
import sqlite3
import time
import uuid
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from _common import fmt_bytes, fmt_s, md_table, scratch, write_result

from hypersqlite import Col, Hyper, Indexed, Key, Mapped, Stat, Store, Table
from hypersqlite.backup import BackupReport, Directory, restore
from hypersqlite.chunk import chunk_path, chunk_uri

CHUNKS = int(os.environ.get('E30_CHUNKS', '24'))
ROWS = int(os.environ.get('E30_ROWS', '50000'))
JOBS = int(os.environ.get('E30_JOBS', '5000'))
NODES = int(os.environ.get('E30_NODES', '5000'))
START = datetime(2026, 1, 5, 0, 0, tzinfo=UTC)
STATUSES = ['completed', 'failed', 'running', 'queued']
OWNERS = ['ada', 'grace', 'alan']
WORK = scratch('e30')
MAP = '_map_ev_job'


class Ev(Hyper, rotate='0 * * * *', grace='0s'):
    """E25's events, each of one job: `job` mapped."""

    owner: Stat[str]
    status: Stat[str, Indexed]
    job: Mapped[uuid.UUID]
    n: Col[int]
    duration: Col[float]
    host: Col[str]


class Plain(Hyper, table='ev', rotate='0 * * * *', grace='0s'):
    """The same rows, `job` indexed and not mapped."""

    owner: Stat[str]
    status: Stat[str, Indexed]
    job: Indexed[uuid.UUID]
    n: Col[int]
    duration: Col[float]
    host: Col[str]


class Node(Table):
    name: Key[str]
    rack: Col[str]
    cores: Col[int]


class Clock:
    def __init__(self) -> None:
        self.now = START

    def __call__(self) -> datetime:
        return self.now


class Jobs:
    """JOBS new jobs an hour; each event is of a job of this hour or the last."""

    def __init__(self, rng: random.Random) -> None:
        self.rng = rng
        self.last: list[uuid.UUID] = []
        self.now: list[uuid.UUID] = []

    def hour(self) -> None:
        self.last = self.now
        self.now = [uuid.UUID(int=self.rng.getrandbits(128)) for _ in range(JOBS)]

    def pick(self) -> uuid.UUID:
        pool = self.now if not self.last or self.rng.random() < 0.8 else self.last
        return self.rng.choice(pool)


def insert(db: Store, model: type, rng: random.Random, jobs: Jobs, n: int, k: int) -> None:
    for start in range(0, k, 10_000):
        db.insert_many(
            [
                model(
                    owner=rng.choice(OWNERS),
                    status=rng.choices(STATUSES, [80, 10, 6, 4])[0],
                    job=jobs.pick(),
                    n=n,
                    duration=round(rng.uniform(1, 600), 1),
                    host=f'host-{rng.randrange(1000):04d}',
                )
                for _ in range(min(10_000, k - start))
            ]
        )


def pass_seconds(db: Store, mapped: bool) -> float:
    if not mapped:
        return 0.0
    start = time.perf_counter()
    db.engine.site.map_due('ev')
    return time.perf_counter() - start


def folder_bytes(path: Path) -> int:
    return sum(p.stat().st_size for p in path.rglob('*') if p.is_file())


def pairs(folder: Path) -> dict[tuple[bytes, bytes], int]:
    """Every pair the map's files hold, with how many times."""
    found: dict[tuple[bytes, bytes], int] = {}
    with sqlite3.connect(f'file:{folder / "index.db"}?mode=ro', uri=True) as index:
        chunks = [uuid.UUID(bytes=r[0]) for r in index.execute(f'SELECT id FROM "{MAP}"')]
    for chunk in chunks:
        path = chunk_path(folder, MAP, chunk)
        if not path.exists():
            continue
        conn = sqlite3.connect(chunk_uri(path, 'ro'), uri=True)
        try:
            for key in conn.execute(f'SELECT value, chunk FROM "{MAP}"'):
                found[key] = found.get(key, 0) + 1
        finally:
            conn.close()
    return found


def marked(db: Store) -> tuple[int, int]:
    """Sealed chunks marked at their version, and sealed chunks."""
    return db.engine.site.index.execute(
        "SELECT sum(job_map IS version AND dirty = 0), count(*) FROM ev WHERE state = 'sealed'"
    ).fetchone()


def run(name: str, model: type) -> dict[str, Any]:
    mapped = model is Ev
    work = WORK / name
    shutil.rmtree(work, ignore_errors=True)
    work.mkdir(parents=True)
    clock = Clock()
    rng = random.Random(30)
    jobs = Jobs(random.Random(31))
    db = Store(work / 'site', model, Node, clock=clock)
    site = db.engine.site
    for i in range(CHUNKS):
        clock.now = START + timedelta(hours=i, seconds=1)
        jobs.hour()
        insert(db, model, rng, jobs, i, ROWS)
    clock.now = START + timedelta(hours=CHUNKS, seconds=1)
    jobs.hour()
    insert(db, model, rng, jobs, CHUNKS, ROWS // 2)
    site.seal_due('ev')
    for ref in site.plan('ev').chunks:
        if ref.state == 'sealed':
            site.refresh('ev', ref.id)
    db.insert_many(
        [
            Node(name=f'n{i:05d}', rack=f'r{i % 64}', cores=rng.choice([32, 64, 128]))
            for i in range(NODES)
        ]
    )
    out: dict[str, Any] = {'pass': [pass_seconds(db, mapped)]}
    target = Directory(work / 'target')
    first = db.backup(target)
    second = db.backup(target)
    clock.now += timedelta(hours=1)
    jobs.hour()
    insert(db, model, rng, jobs, CHUNKS + 1, ROWS // 2)  # the old active chunk is now due
    site.seal_due('ev')
    out['pass'].append(pass_seconds(db, mapped))
    third = db.backup(target)
    assert first and second and third
    out['backups'] = [('first', first), ('nothing changed', second), ('after one seal', third)]
    out['site'] = folder_bytes(work / 'site')
    out['map folder'] = folder_bytes(work / 'site' / MAP) if mapped else 0
    out['target'] = folder_bytes(work / 'target')
    sample = random.Random(32).sample(sorted(set(jobs.last + jobs.now)), 20)
    if mapped:
        out['marked'] = marked(db)
        out['pairs'] = pairs(work / 'site')
        out['map chunks'] = site.index.execute(
            f'SELECT state, count(*) FROM "{MAP}" GROUP BY state ORDER BY state'
        ).fetchall()
    db.close()

    start = time.perf_counter()
    restore(target, work / 'restored')
    out['restore'] = time.perf_counter() - start
    with Store(work / 'restored', model, Node, clock=clock) as back:
        out['check'] = all(r.ok for r in back.engine.check().values())
        if mapped:
            out['marked after'] = marked(back)
            after = pairs(work / 'restored')
            out['pairs kept'] = after == out['pairs']
            start = time.perf_counter()
            again = back.engine.site.map_due('ev')
            out['pass after'] = (len(again), time.perf_counter() - start)
            grown = pairs(work / 'restored')
            out['pairs after'] = (sum(after.values()), sum(grown.values()), len(grown))
            same = True
            for job in sample:
                back.maps = True
                on = back.all(model.where(model.job == job).newest(1 << 40))
                back.maps = False
                off = back.all(model.where(model.job == job).newest(1 << 40))
                same = same and on == off
            out['same answers'] = same
    return out


def row(label: str, report: BackupReport) -> list[str]:
    return [
        label,
        fmt_s(report.seconds),
        f'{report.shared} ({report.reused} named again)',
        str(report.live),
        str(report.uploaded),
        str(report.requests),
        fmt_bytes(report.written),
        fmt_bytes(report.index_bytes),
    ]


CONCLUSION = """
- **Every backup carries the map's active chunk whole.** Here every pair (227,549, 36.5 MiB on
  disk) sat in the map's active chunk, as it does until the map reaches its rotation (64M by
  default). A backup with nothing changed put 11.3 MiB against 1.3 MiB with no map, and one after a
  seal 12.8 MiB against 2.5 MiB: the active map chunk, compressed, each time. The first backup
  grew by 10 MiB (87 against 77 MiB), the target after three by 30 MiB. Once a map chunk seals it
  is stored once, like any chunk; a smaller `map_rotate` bounds what every backup carries, at the
  cost of more map chunks for a lookup to ask (E29).
- **Restore keeps the map and its marks.** Every sealed chunk was stored and named again, so
  restore kept its version and its mark: all 25 marked after restore, the same pairs, and the
  first pass after it had nothing to do. `check` was clean, and every event of 20 jobs matched
  the read with maps off. A chunk copied live (active, closing or dirty at the backup) comes back
  with a new version, so its mark lapses and the next pass writes its pairs again.
- **The pass** wrote 24 chunks of 50,000 events (about 9,500 pairs each) in 4.0 s before the
  first backup, and the one chunk sealed later in 0.2 s.
- The backup's time grew with the active map chunk too: 0.15 s with nothing changed against
  0.02 s, the copy and compression of 36 MiB.
"""


def main() -> None:
    plain = run('plain', Plain)
    mapped = run('mapped', Ev)
    heads = ['backup', 'time', 'sealed chunks', 'live', 'objects put', 'requests', 'written']
    heads.append('of which index.db')
    tables = []
    for label, found in (('no map', plain), ('mapped', mapped)):
        tables.append(
            f'**{label}**\n\n' + md_table(heads, [row(n, r) for n, r in found['backups']])
        )
    unique = len(mapped['pairs'])
    total = sum(mapped['pairs'].values())
    held, sealed = mapped['marked']
    held_after, _ = mapped['marked after']
    redone, redone_s = mapped['pass after']
    before, grown, grown_unique = mapped['pairs after']
    other = md_table(
        ['measure', 'no map', 'mapped'],
        [
            ['site on disk', fmt_bytes(plain['site']), fmt_bytes(mapped['site'])],
            ['of which the map', '—', fmt_bytes(mapped['map folder'])],
            ['target after three backups', fmt_bytes(plain['target']), fmt_bytes(mapped['target'])],
            [
                'the pass before the first backup, and after the seal',
                '—',
                ' and '.join(fmt_s(s) for s in mapped['pass']),
            ],
            ['map chunks, by state', '—', ', '.join(f'{n} {s}' for s, n in mapped['map chunks'])],
            ['pairs (distinct)', '—', f'{total:,} ({unique:,})'],
            ['restore', fmt_s(plain['restore']), fmt_s(mapped['restore'])],
            ['check after restore', str(plain['check']), str(mapped['check'])],
            ['sealed chunks marked, source', '—', f'{held} of {sealed}'],
            ['sealed chunks marked, restored', '—', f'{held_after} of {sealed}'],
            ['pairs restored the same', '—', str(mapped['pairs kept'])],
            [
                'the first pass after restore',
                '—',
                f'{redone} chunks in {fmt_s(redone_s)}; pairs {before:,} to {grown:,} '
                f'({grown_unique:,} distinct)',
            ],
            [
                '20 jobs, every event, maps on and off',
                '—',
                'the same' if mapped['same answers'] else 'DIFFER',
            ],
        ],
    )
    method = (
        f"E25's store, each event of a job: {CHUNKS} sealed hourly chunks of {ROWS:,} rows with "
        f'fresh replicas, an active chunk of {ROWS // 2:,}, and an ordinary table of {NODES:,} '
        f'rows. {JOBS:,} new jobs an hour; four events in five are of a job of the hour, the '
        "rest of the last hour's. Run twice: `job: Mapped[UUID]` (the map's own rotation the "
        'default, 64M, so its pairs sit in its active chunk), and `job: Indexed[UUID]`. Mapped, '
        'the pass runs before the first backup and after the seal. Three backups to a directory '
        "as in E25; the newest restored and checked; then the restored store's marks, its "
        "map's pairs against the source's, a pass, and every event of 20 jobs with maps on and "
        'off. One run.'
    )
    write_result(
        __file__,
        'E30: backups of a mapped table',
        [
            ('Question', __doc__.split('\n\n')[0].removeprefix('E30: ')),
            ('Method', method),
            ('Results: three backups', '\n\n'.join(tables)),
            ('Results: the map and the restore', other),
            ('Conclusion', CONCLUSION),
        ],
    )
    print('\n\n'.join(tables))
    print(other)


if __name__ == '__main__':
    main()
