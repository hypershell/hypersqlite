# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""E23: routing for a role whose scope hides rows, on the points where DuckDB won in E21.

A role whose scope reads a column other than the key takes an aggregate's route from the time
window: the routing rule is applied to every row of the chunks its bounds on the key keep,
whatever share of them the scope keeps. E21 measured the routes with no scope. This measures
them under an owner scope that keeps about 1% and about 10% of each chunk's rows, with the scope
column indexed and not, on E21's points where the split or DuckDB won:

1. The newest c sealed chunks with fresh replicas and a live chunk of as many rows (E21, part 3):
   the route from the window is the split.
2. The newest c sealed chunks alone (E21, part 1, where DuckDB won when forced). The live chunk
   is still kept, as it always is, with no row in the window: the route is the split with an
   empty SQLite part, never the whole query in DuckDB.

Against each, the same role's query forced onto SQLite (`engine='sqlite'`).

Usage: `e23_scoped_routing.py run`, `e23_scoped_routing.py report`.
The numbers are kept in `$HYPERSQLITE_SCRATCH/e23/run.json`; `report` writes the md.
"""

import json
import os
import random
import statistics
import sys
import tempfile
import time
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from _common import md_table, scratch, write_result

import hypersqlite as hs
from hypersqlite import (
    Col,
    Hyper,
    Indexed,
    Role,
    Roles,
    See,
    Stat,
    Store,
    Who,
    avg,
    count,
    id_floor,
)
from hypersqlite.execute import Executor
from hypersqlite.model import info_of
from hypersqlite.store import DUCK_ROWS, DUCK_ROWS_PER_CHUNK

RUNS = int(os.environ.get('E23_RUNS', '7'))
POINTS = [
    (int(r), [int(c) for c in cs.split('/')])
    for r, cs in (
        item.split('x')
        for item in os.environ.get('E23_POINTS', '1000x256/512,10000x128,100000x4/8/16/32').split(
            ','
        )
    )
]
CAP = 4
START = datetime(2026, 1, 5, 0, 0, tzinfo=UTC)
STATUSES = ['completed', 'failed', 'running', 'queued']
OWNERS = ['p1', 'p10', 'a', 'b', 'c']  # p1 holds about 1% of the rows, p10 about 10%
WEIGHTS = [1, 10, 30, 30, 29]


class Plain(Hyper, rotate='* * * * *', grace='0s'):
    owner: Stat[str]
    status: Stat[str, Indexed]
    n: Col[int]
    duration: Col[float]


class Keyed(Hyper, rotate='* * * * *', grace='0s'):
    owner: Stat[str, Indexed]
    status: Stat[str, Indexed]
    n: Col[int]
    duration: Col[float]


MODELS = {'no': Plain, 'yes': Keyed}
ROLES = Roles(
    **{
        f'{name}_{share}': Role({m: See(where=m.owner == share) for m in MODELS.values()})
        for name, share in (('one', 'p1'), ('ten', 'p10'))
    }
)
SCOPES = {'1%': 'one_p1', '10%': 'ten_p10'}
WHO = Who(iss='e23', sub='reader')


class Clock:
    def __init__(self) -> None:
        self.now = START

    def __call__(self) -> datetime:
        return self.now


def data() -> Path:
    return scratch('e23')


def save(value: Any) -> None:
    (data() / 'run.json').write_text(json.dumps(value, indent=1))


def load() -> Any:
    path = data() / 'run.json'
    return json.loads(path.read_text()) if path.exists() else None


def insert(db: Store, rng: random.Random, i: int, k: int) -> None:
    """k rows, the same in both tables."""
    for start in range(0, k, 10_000):
        rows = [
            (
                rng.choices(OWNERS, WEIGHTS)[0],
                rng.choices(STATUSES, [80, 10, 6, 4])[0],
                round(rng.uniform(1, 600), 1),
            )
            for _ in range(min(10_000, k - start))
        ]
        for model in MODELS.values():
            db.insert_many(
                [model(owner=o, status=s, n=i, duration=d) for o, s, d in rows]  # type: ignore[call-arg]
            )


def build(folder: Path, rows_per_chunk: int, chunks: int) -> Store:
    """`chunks` sealed chunks of `rows_per_chunk` rows with fresh replicas, one minute apart,
    and an active chunk of as many rows, in both tables."""
    clock = Clock()
    rng = random.Random(rows_per_chunk)
    db = Store(folder / 'site', *MODELS.values(), clock=clock, duck_rows=None, roles=ROLES)
    site = db.engine.site
    for i in range(chunks):
        clock.now = START + timedelta(minutes=i, seconds=1)
        insert(db, rng, i, rows_per_chunk)
    clock.now = START + timedelta(minutes=chunks, seconds=1)
    for model in MODELS.values():
        table = info_of(model).table
        site.rotate(table)
        site.seal_due(table)
        for ref in site.plan(table).chunks:
            if ref.state == 'sealed':
                site.refresh(table, ref.id)
    insert(db, rng, chunks, rows_per_chunk)
    db.executor.close()
    db.executor = Executor(CAP, parallel_rows=10_000)
    db.duck_rows, db.duck_rows_per_chunk = DUCK_ROWS, DUCK_ROWS_PER_CHUNK
    return db


def query(model: Any, total: int, c: int, live: bool) -> Any:
    """The newest c sealed chunks, and the live one when `live`."""
    where = model.id >= id_floor(START + timedelta(minutes=total - c))
    if not live:
        where = where & (model.id < id_floor(START + timedelta(minutes=total)))
    return (
        model.where(where)
        .group(model.status)
        .agg(n=count(), total=hs.sum(model.duration), mean=avg(model.duration))
    )


def timed_median(fn: Callable[[], object]) -> float:
    fn()  # warm: connections opened
    samples = []
    for _ in range(RUNS):
        start = time.perf_counter()
        fn()
        samples.append(time.perf_counter() - start)
    return statistics.median(samples)


def counts(rows: list[Any]) -> list[tuple[str, int]]:
    return sorted((r['status'], r['n']) for r in rows)


def run() -> None:
    found: list[dict[str, Any]] = []
    for rows_per_chunk, cs in POINTS:
        total = max(cs)
        folder = Path(tempfile.mkdtemp(prefix=f'scoped-{rows_per_chunk}-', dir=data()))
        db = build(folder, rows_per_chunk, total)
        try:
            for c in cs:
                for live in (True, False):
                    for indexed, model in MODELS.items():
                        for share, name in SCOPES.items():
                            role = db.as_role(name, WHO)
                            q = query(model, total, c, live)
                            want = counts(role.all(q, engine='sqlite'))
                            assert counts(role.all(q)) == want
                            route = role._store.plan(role._check(q)).route
                            row: dict[str, Any] = {
                                'rows_per_chunk': rows_per_chunk,
                                'chunks': c,
                                'live': live,
                                'rows': (c + live) * rows_per_chunk,
                                'kept': sum(n for _, n in want),
                                'share': share,
                                'indexed': indexed,
                                'route': route,
                                'sqlite': timed_median(
                                    lambda r=role, q=q: r.all(q, engine='sqlite')
                                ),
                                'routed': timed_median(lambda r=role, q=q: r.all(q)),
                            }
                            found.append(row)
                            print(json.dumps(row), flush=True)
                            save(found)
        finally:
            db.close()
    save(found)


def ms(seconds: float) -> str:
    return f'{seconds * 1000:.1f}'


def report() -> None:
    found = load() or []
    sections = []
    for live, label in (
        (True, 'the window reaches the live chunk'),
        (False, 'the window ends before the live chunk'),
    ):
        rows = [
            (
                f'{r["rows_per_chunk"]:,}',
                r['chunks'],
                f'{r["rows"]:,}',
                r['share'],
                r['indexed'],
                f'{r["kept"]:,}',
                r['route'],
                ms(r['sqlite']),
                ms(r['routed']),
                f'{r["sqlite"] / r["routed"]:.2f}',
            )
            for r in found
            if r['live'] is live
        ]
        table = md_table(
            (
                'rows a chunk',
                'sealed chunks',
                'rows in the window',
                'scope keeps',
                'owner indexed',
                'rows kept',
                'route',
                'SQLite alone',
                'route from the window',
                'SQLite / route',
            ),
            rows,
        )
        sections.append((f'Results: {label} (ms)', table))
    write_result(
        __file__,
        'E23: routing for a role whose scope hides rows',
        [
            ('Question', QUESTION),
            ('Method', METHOD),
            *sections,
            ('Reading', READING),
        ],
    )


QUESTION = """
A role whose scope reads a column other than the key takes an aggregate's route from the time
window: the routing rule counts every row of the window's chunks, however few of them the scope
keeps. On E21's points where the split or the whole query in DuckDB won with no scope, does that
route still win under an owner scope that keeps about 1% or 10% of each chunk's rows, with the
scope column indexed and not? If these roles gain nothing from DuckDB, sending their aggregates
to SQLite alone would cost nothing.
"""

METHOD = f"""
E21's stores, built again with two tables holding the same rows: sealed chunks of 1,000, 10,000
and 100,000 rows one minute apart with fresh replicas, and a live chunk of as many rows. The
owner column is a `Stat` in both tables and indexed in one. Owners are drawn with weights 1, 10
and 89 (three others), so a scope `owner == 'p1'` keeps about 1% of the rows and
`owner == 'p10'` about 10%. Two roles, one for each scope, on both tables. The query is E21's: a
count, sum and mean of a REAL column grouped by status, over the newest c sealed chunks and the
live one (E21, part 3) or the newest c sealed chunks alone (E21, part 1), at E21's points where
the split, or DuckDB forced, won. The live chunk is always kept, so the route the role takes is
the split in both; with the window ending before the live chunk, its SQLite part reads no row.
Each through `RoleStore.all`, as the role routes it and forced onto SQLite, under the default
rule ({DUCK_ROWS:,} rows + {DUCK_ROWS_PER_CHUNK} a chunk) and 4 workers. Median of {RUNS} after
one warm-up; both routes checked to give the same counts.
"""

READING = """
The route is the split at every point: the rule counts every row of the window's chunks, and
the live chunk is always kept. Whether that pays depends on the scope column far more than on
the share the scope keeps.

**Owner not indexed.** The route from the window beats SQLite alone at 26 of 28 points: 1.1 to
1.95 times with chunks of 1,000 and 10,000 rows, and up to 3.96 times at 32 chunks of 100,000
(37 against 147 ms). SQLite reads every row of every chunk to apply the scope; DuckDB reads the
two columns it needs. The two losses are the smallest window of large chunks ending before the
live chunk, 4 chunks of 100,000 rows (0.64 and 0.71: 13 against 9 ms), where DuckDB's start
costs more than it saves.

**Owner indexed.** SQLite alone reads only the rows the scope keeps. At 1% it wins at every
point with chunks of 10,000 or 100,000 rows, by up to 5.3 times (2.7 against 14.4 ms at 4
chunks of 100,000); at 10% it wins up to 8 chunks of 100,000 and at 128 of 10,000, and loses
from 16 chunks of 100,000 (1.1 to 1.6 times). With chunks of 1,000 rows the route still wins,
1.1 to 1.6 times: per-chunk costs dominate there, not rows.

So sending these roles' aggregates to SQLite alone is not free: on a scope column without an
index it costs up to four times at the largest windows. Taking the route from the window is not
free either: with an indexed, selective scope it sends to DuckDB queries that SQLite answers in
a few milliseconds. The rule cannot weigh the scope's share without counting the rows it keeps,
and that count would follow rows the role cannot see. Whether the scope column is indexed is
part of the schema, though, and leaks nothing: a rule that kept a row-scoped role on SQLite when
its scope's columns are indexed would have taken the better route at 42 of these 56 points.
Two runs on a quiet machine agree within a few percent at every point.
"""


def main() -> None:
    match sys.argv[1:]:
        case ['run']:
            run()
        case ['report']:
            report()
        case _:
            raise SystemExit(__doc__)


if __name__ == '__main__':
    main()
