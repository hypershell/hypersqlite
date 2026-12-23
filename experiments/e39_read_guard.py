# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""E39: the read view as a guard under a scope, its cost, and the values a caller controls.

A hyper table with an `Indexed` text column `owner`, a blob, a float and an integer column,
`rotate='4M'`, `E39_ROWS` rows in batches of 1,000 spread over 50 owners. A scoped store
`db.scoped(Task.owner == ...)` reads through the guarded view; as `0.1.0a2` read it (no view,
no guard, the scope in the statement alone) is the same store with the view left off.

A. Read-back. E11's read-back again, for the values a caller's token may hold: each value is
   stored on some rows, and a scope on it must keep exactly the rows a bound parameter on the
   table finds. Text with a quote, a NUL, non-ASCII, case, the empty string, a long value (1 MB);
   blobs with NUL and high bytes; floats with signed zero, subnormal and infinite values;
   integers at the 64-bit ends. Text that is not valid UTF-8 has no SQLite value: the read must
   fail, and return no row.

B. Cost on a real chunk, the median of `E39_REPS` runs each:

- a `get` by key, on connections already open: unscoped, scoped as `0.1.0a2`, scoped now;
- a cursor's poll (`id > newest`, nothing after it), the same three ways;
- a chunk open with a keyed read and a close: a plain read connection, one with the view and
  guard set (what a scoped read pays on a connection it has not held before);
- setting the view again on a held connection, then a keyed read: new values of the same shape
  (another owner: an assignment), and a scope of another shape (a DROP and a CREATE);
- an engine plan's chunk opened with its view seeded and a keyed read, against the same without
  the view (the engine's reads under no scope).

Usage: `uv run python experiments/e39_read_guard.py`. `E39_ROWS` (200,000), `E39_REPS` (200).
"""

import math
import os
import random
import shutil
import sqlite3
import statistics
import sys
import time
import uuid
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parent))

from _common import fmt_s, md_table, scratch, write_result  # noqa: E402

from hypersqlite import Col, Hyper, Indexed, Store  # noqa: E402
from hypersqlite import planner as planner_module  # noqa: E402
from hypersqlite import tables as tables_module  # noqa: E402
from hypersqlite.chunk import chunk_uri  # noqa: E402
from hypersqlite.guard import ReadConnection, set_view, view_of  # noqa: E402
from hypersqlite.ids import register_functions  # noqa: E402

ROWS = int(os.environ.get('E39_ROWS', '200000'))
REPS = int(os.environ.get('E39_REPS', '200'))
WORK = scratch('e39')
START = datetime(2026, 5, 1, tzinfo=UTC)

TEXT = ["o'brien", "''; DROP VIEW task; --", 'nul\x00byte', '\x00', 'ü', 'Ada', 'ada', '', '1',
        'x' * 1_000_000]  # fmt: skip
BLOBS = [b'', b'\x00', b'\x00\xff' * 8, bytes(range(256))]
FLOATS = [0.0, -0.0, 5e-324, -5e-324, math.inf, -math.inf, 1.7976931348623157e308, 0.1]
INTS = [0, -1, 2**63 - 1, -(2**63), 2**53 + 1]


class Task(Hyper, rotate='4M', grace='0s', id_tolerance='30d'):
    owner: Indexed[str]
    tag: Col[bytes]
    score: Col[float]
    big: Col[int]
    n: Col[int]


class Clock:
    def __init__(self) -> None:
        self.now = START

    def __call__(self) -> datetime:
        return self.now


def build() -> Clock:
    shutil.rmtree(WORK, ignore_errors=True)
    rng = random.Random(39)
    owners = [f'user{i}' for i in range(50)]
    clock = Clock()
    with Store(WORK / 'site', Task, clock=clock) as db:
        n = 0
        while n < ROWS:
            clock.now += timedelta(seconds=10)
            batch = []
            for _ in range(1000):
                batch.append(
                    Task(
                        owner=TEXT[n % len(TEXT)] if n % 97 == 0 else rng.choice(owners),
                        tag=BLOBS[n % len(BLOBS)],
                        score=FLOATS[n % len(FLOATS)],
                        big=INTS[n % len(INTS)],
                        n=n,
                    )
                )
                n += 1
            db.insert_many(batch)
        db.engine.site.rotate('task')
        db.maintain()
        db.insert_many([Task(owner='user0', tag=b'', score=0.0, big=0, n=n)])
    return clock


def median(fn: Callable[[], Any], reps: int = REPS) -> float:
    fn()
    runs = []
    for _ in range(reps):
        started = time.perf_counter()
        fn()
        runs.append(time.perf_counter() - started)
    return statistics.median(runs)


def as_before(fn: Callable[[], Any]) -> Callable[[], Any]:
    """Run fn as 0.1.0a2 planned a scoped read: the scope in the statement, no view, no guard."""

    def run() -> Any:
        real = planner_module._scoped_parts
        planner_module._scoped_parts = lambda store, query: (real(store, query)[0], None)
        try:
            return fn()
        finally:
            planner_module._scoped_parts = real

    return run


def read_back(db: Store) -> list[list[Any]]:
    """Each value: rows a scope on it keeps, against rows a bound parameter finds on the table."""
    rows = []
    sealed = db.engine.site.index.execute("SELECT id FROM task WHERE state = 'sealed'").fetchall()
    paths = [db.engine.path / 'task' / f'{uuid.UUID(bytes=r[0])}.db' for r in sealed]
    paths += [
        db.engine.path / 'task' / f'{uuid.UUID(bytes=r[0])}.db'
        for r in db.engine.site.index.execute(
            "SELECT id FROM task WHERE state != 'sealed'"
        ).fetchall()
    ]

    def bound(column: str, value: Any) -> int:
        total = 0
        for path in paths:
            if path.exists():
                with sqlite3.connect(chunk_uri(path, 'ro'), uri=True) as conn:
                    sql = f'SELECT count(*) FROM main.task WHERE "{column}" = ?'
                    total += conn.execute(sql, (value,)).fetchone()[0]
        return total

    cases = [('owner', Task.owner, v) for v in TEXT]
    cases += [('tag', Task.tag, v) for v in BLOBS]
    cases += [('score', Task.score, v) for v in FLOATS]
    cases += [('big', Task.big, v) for v in INTS]
    for column, col, value in cases:
        got = db.scoped(col == value).all(Task.where().oldest(10**7))
        exact = all(getattr(r, column) == value for r in got)  # SQLite's equality: -0.0 = 0.0
        shown = repr(value) if len(repr(value)) < 40 else f'{repr(value)[:20]}… ({len(value):,})'
        rows.append([column, shown, len(got), bound(column, value), exact])
    try:
        db.scoped(Task.owner == 'a\udc80').all(Task.where().oldest(10))
        rows.append(['owner', "'a\\udc80' (not UTF-8)", 'read', '—', False])
    except UnicodeEncodeError:
        rows.append(['owner', "'a\\udc80' (not UTF-8)", 'refused (UnicodeEncodeError)', '—', True])
    return rows


def costs(db: Store) -> list[list[Any]]:
    every = db.all(Task.where().newest(1))
    newest = every[0].id
    some = db.all(Task.where(Task.owner == 'user7').oldest(500))
    key = some[250].id
    mine = db.scoped(Task.owner == 'user7')
    poll = Task.where(Task.id > newest).oldest(1000)
    rows = [
        [
            'get by key, connections open',
            fmt_s(median(lambda: db.get(Task, key))),
            fmt_s(median(as_before(lambda: mine.get(Task, key)))),
            fmt_s(median(lambda: mine.get(Task, key))),
        ],
        [
            "a cursor's poll (nothing after it)",
            fmt_s(median(lambda: db.all(poll))),
            fmt_s(median(as_before(lambda: mine.all(poll)))),
            fmt_s(median(lambda: mine.all(poll))),
        ],
    ]
    return rows


def opens(db: Store) -> list[list[Any]]:
    """A chunk open, a keyed read and a close; then setting the view again on a held one."""
    (raw,) = db.engine.site.index.execute(
        "SELECT id FROM task WHERE state = 'sealed' ORDER BY id LIMIT 1"
    ).fetchone()
    path = db.engine.path / 'task' / f'{uuid.UUID(bytes=raw)}.db'
    with sqlite3.connect(chunk_uri(path, 'ro'), uri=True) as conn:
        key, owner = conn.execute('SELECT id, owner FROM task LIMIT 1 OFFSET 1000').fetchone()
    pk = 'sqlite_autoindex_task_1'
    scope = view_of('task', (Task.owner == owner).pred, key='id', guard=True, walk=pk)
    other = view_of('task', (Task.owner == 'user1').pred, key='id', guard=True, walk=pk)
    shape = view_of('task', ((Task.owner == owner) & (Task.n >= 0)).pred, key='id', guard=True)
    keyed = 'SELECT * FROM task WHERE id = ?'

    def plain() -> None:
        conn = sqlite3.connect(
            chunk_uri(path, 'ro'), uri=True, isolation_level=None, check_same_thread=False
        )
        register_functions(conn)
        conn.execute(keyed, (key,)).fetchall()
        conn.close()

    def guarded() -> None:
        conn = sqlite3.connect(
            chunk_uri(path, 'ro'),
            uri=True,
            isolation_level=None,
            check_same_thread=False,
            factory=ReadConnection,
        )
        register_functions(conn)
        conn.install_guard()
        set_view(conn, scope)
        conn.execute(keyed, (key,)).fetchall()
        conn.close()

    held = sqlite3.connect(
        chunk_uri(path, 'ro'),
        uri=True,
        isolation_level=None,
        check_same_thread=False,
        factory=ReadConnection,
    )
    held.install_guard()
    set_view(held, scope)
    turn = [scope, other]
    flip = [scope, shape]

    def same_shape() -> None:
        turn.reverse()
        set_view(held, turn[0])
        held.execute(keyed, (key,)).fetchall()

    def new_shape() -> None:
        flip.reverse()
        set_view(held, flip[0])
        held.execute(keyed, (key,)).fetchall()

    def unchanged() -> None:
        set_view(held, scope)
        held.execute(keyed, (key,)).fetchall()

    rows = [
        ['open, keyed read, close: no view', fmt_s(median(plain))],
        ['open, view and guard set, keyed read, close', fmt_s(median(guarded))],
        ['held: the same scope, keyed read', fmt_s(median(unchanged))],
        ['held: new values of the same shape, keyed read', fmt_s(median(same_shape))],
        ['held: a scope of another shape (DROP, CREATE), keyed read', fmt_s(median(new_shape))],
    ]
    held.close()

    with tables_module.Store(WORK / 'site') as engine:
        table = engine.table('task')
        plan = table.plan(table.c.owner == owner)
        chunk = next(c for c in plan.chunks if c.id == uuid.UUID(bytes=raw))

        def engine_open() -> None:
            with chunk as conn:
                conn.execute(keyed, (key,)).fetchall()

        seeded = median(engine_open)
        real = tables_module.set_view
        tables_module.set_view = lambda conn, view: None
        try:
            bare = median(engine_open)
        finally:
            tables_module.set_view = real
    rows += [
        ["engine plan: a chunk open with the plan's view, keyed read", fmt_s(seeded)],
        ['engine plan: the same without the view (0.1.0a2)', fmt_s(bare)],
    ]
    return rows


def main() -> None:
    clock = build()
    with Store(WORK / 'site', Task, clock=clock) as db:
        (chunks,) = db.engine.site.index.execute('SELECT count(*) FROM task').fetchone()
        backs = read_back(db)
        cost = costs(db)
        open_rows = opens(db)
    sections = [
        ('Question', QUESTION),
        ('Method', METHOD + f'\n\nThe store: {ROWS:,} rows in {chunks} chunks.'),
        (
            'A. Read-back',
            md_table(['Column', 'Value', 'Scoped rows', 'Bound on the table', 'Exact'], backs),
        ),
        (
            'B. Reads on held connections',
            md_table(['Read', 'Unscoped', 'Scoped, 0.1.0a2', 'Scoped, the guard'], cost),
        ),
        ('C. Opening and setting the view', md_table(['Step', 'Median'], open_rows)),
        ('Conclusion', CONCLUSION),
    ]
    print(write_result(__file__, 'E39: the read view as a guard', sections))


QUESTION = """
Under a scope, a read connection carries a TEMP view of the table holding the scope's rows and
an authorizer that lets a statement read the table only through it. Do the values a caller
controls read back exactly through the view, and what does the guard cost a scoped read on a
held connection, a chunk open, and a change of scope?
"""

METHOD = __doc__.split('\n\n', 1)[1].split('Usage:')[0].strip()

CONCLUSION = """
Every value reads back exactly. A scope on each text, blob, float and integer value keeps the rows
a bound parameter finds on the table, and only those: a quote, SQL in the value, a NUL byte, a
lone NUL, a megabyte of text, case and non-ASCII text change nothing, because the values never
enter the view's SQL. `-0.0` keeps the rows of `0.0` too, as a bound parameter does: SQLite's
equality holds them equal. Text that is not valid UTF-8 has no SQLite value, and the read
raises `UnicodeEncodeError` before any row is read.

The guard costs a scoped read little on a held connection: a `get` by key 138 µs as `0.1.0a2`
read it, 142 µs now; a cursor's idle poll 110 µs then and 114 µs now. Setting the view before a
read costs nothing measurable when the scope or its shape is unchanged (3 µs with the keyed read
itself); a scope of another shape remakes the views (the secret one, the bare name over it and
the key walk's), 73 µs with the read. A connection a scoped read has not held before costs
215 µs to open with its views and guard set, against 140 µs for a plain one. An unscoped read
of the typed store carries no view and costs what it did. An engine plan's chunk open with
the plan's view seeded costs 336 µs against 296 µs without it: about the 25 µs E11 found, and
a little more for the function the view reads its values through.
"""

if __name__ == '__main__':
    main()
