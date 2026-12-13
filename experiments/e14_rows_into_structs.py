# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""E14: rows from a chunk cursor into msgspec Structs.

The typed ORM surface makes a `msgspec.Struct` subclass the table, the row and the wire type.
Reading a chunk then means turning cursor rows into `list[Task]` with the 16-byte BLOB key as a
`uuid.UUID`. This compares the routes: plain tuples (the floor), a constructor per row,
`msgspec.convert` over a fetched batch, and JSON built inside SQLite and decoded by msgspec.

Two costs are measured for each route: rows per second, and how much of its time holds the GIL.
The stdlib `sqlite3` module releases the GIL only inside `sqlite3_step`; building Python objects,
constructors and msgspec all hold it. So the GIL-free part of a route is the time SQLite spends
producing its rows, measured with a twin query that does the same SQL work and returns one row
(`max()` over every output column). A third table puts each route beside a busy Python thread,
the method the twin replaces, to show why that one does not measure the GIL here.

Stdlib `sqlite3` and `msgspec` only; the task chunk fixture from `_common`.
"""

import gc
import math
import os
import sqlite3
import statistics
import threading
import time
import uuid
from collections.abc import Callable
from dataclasses import dataclass
from itertools import starmap

import msgspec
from _common import (
    TASK_COLUMNS,
    bench,
    cached_task_chunk,
    connect,
    fmt_s,
    md_table,
    write_result,
)

SIZES = [int(s) for s in os.environ.get('E14_SIZES', '1000,100000,1000000').split(',')]
BUSY_ROWS = int(os.environ.get('E14_BUSY_ROWS', '2000'))
BATCH = int(os.environ.get('E14_BATCH', '10000'))
CHECKS = 1000  # rows compared against the reference on every route


class Task(msgspec.Struct):
    id: uuid.UUID
    status: str
    submitted: str
    exit_code: int | None
    duration: float | None
    host: str | None
    args: str


class TaskRow(Task, array_like=True):
    """The same fields, encoded and decoded as an array: what `convert` needs from tuples."""


UUID = uuid.UUID
COLS = ', '.join(TASK_COLUMNS)
REST = ', '.join(TASK_COLUMNS[1:])
ROWS_SQL = f'SELECT {COLS} FROM task'
CONV_SQL = f'SELECT id AS "id [uuid]", {REST} FROM task'
CANONICAL = (
    "lower(substr(hex(id), 1, 8) || '-' || substr(hex(id), 9, 4) || '-' || "
    "substr(hex(id), 13, 4) || '-' || substr(hex(id), 17, 4) || '-' || substr(hex(id), 21))"
)
EXACT_DURATION = "json(iif(duration IS NULL, 'null', printf('%!.17g', duration)))"


def group_array(key: str, duration: str = 'duration') -> str:
    rest = REST.replace('duration', duration)
    return f'SELECT json_group_array(json_array({key}, {rest})) FROM task'


GROUP_CANONICAL_SQL = group_array(CANONICAL)
GROUP_HEX_SQL = group_array('hex(id)')
GROUP_EXACT_SQL = group_array('hex(id)', EXACT_DURATION)
GROUP_OBJECT_SQL = (
    "SELECT json_group_array(json_object('id', hex(id), "
    + ', '.join(f"'{c}', {c}" for c in TASK_COLUMNS[1:])
    + ')) FROM task'
)
PER_ROW_SQL = f'SELECT json_array(hex(id), {REST}) FROM task'
BATCH_SQL = (
    f'SELECT max(rowid), CAST(json_group_array(json_array(hex(id), {REST})) AS BLOB) '
    'FROM (SELECT rowid, * FROM task WHERE rowid > ? ORDER BY rowid LIMIT ?)'
)

ROW_DECODER = msgspec.json.Decoder(TaskRow)
ROWS_DECODER = msgspec.json.Decoder(list[TaskRow])
OBJECTS_DECODER = msgspec.json.Decoder(list[Task])


@dataclass
class Route:
    name: str
    group: str
    output: str
    run: Callable[[sqlite3.Connection, sqlite3.Connection], list]
    twin: Callable[[sqlite3.Connection], object]


# ---------------------------------------------------------------------------- the routes


def tuples_fetchall(con, conv):
    return con.execute(ROWS_SQL).fetchall()


def tuples_iterate(con, conv):
    return [row for row in con.execute(ROWS_SQL)]


def ctor_star(con, conv):
    return [Task(UUID(bytes=r[0]), *r[1:]) for r in con.execute(ROWS_SQL).fetchall()]


def ctor_unpack(con, conv):
    return [Task(UUID(bytes=i), s, t, e, d, h, a) for i, s, t, e, d, h, a in con.execute(ROWS_SQL)]


def ctor_keyword(con, conv):
    return [
        Task(id=UUID(bytes=i), status=s, submitted=t, exit_code=e, duration=d, host=h, args=a)
        for i, s, t, e, d, h, a in con.execute(ROWS_SQL)
    ]


def task_factory(cursor: sqlite3.Cursor, row: tuple) -> Task:
    return Task(UUID(bytes=row[0]), *row[1:])


def ctor_row_factory(con, conv):
    cur = con.cursor()
    cur.row_factory = task_factory
    return cur.execute(ROWS_SQL).fetchall()


sqlite3.register_converter('uuid', lambda raw: UUID(bytes=raw))


def ctor_converter(con, conv):
    return list(starmap(Task, conv.execute(CONV_SQL)))


def ctor_batch_uuid(con, conv):
    rows = con.execute(ROWS_SQL).fetchall()
    ids = msgspec.convert([r[0] for r in rows], list[UUID])
    return [Task(u, *r[1:]) for u, r in zip(ids, rows, strict=True)]


def convert_fetchall(con, conv):
    return msgspec.convert(con.execute(ROWS_SQL).fetchall(), list[TaskRow])


def convert_fetchmany(con, conv):
    cur = con.execute(ROWS_SQL)
    out: list = []
    while batch := cur.fetchmany(BATCH):
        out += msgspec.convert(batch, list[TaskRow])
    return out


def dict_factory(cursor: sqlite3.Cursor, row: tuple) -> dict:
    return dict(zip(TASK_COLUMNS, row, strict=True))


def convert_dicts(con, conv):
    cur = con.cursor()
    cur.row_factory = dict_factory
    return msgspec.convert(cur.execute(ROWS_SQL).fetchall(), list[Task])


def json_group(sql: str, decoder: msgspec.json.Decoder) -> Callable:
    def run(con, conv):
        return decoder.decode(con.execute(sql).fetchone()[0])

    return run


def json_batches(con, conv):
    out: list = []
    last = 0
    while True:
        top, doc = con.execute(BATCH_SQL, (last, BATCH)).fetchone()
        if top is None:
            return out
        out += ROWS_DECODER.decode(doc)
        last = top


def json_per_row(con, conv):
    decode = ROW_DECODER.decode
    return [decode(j) for (j,) in con.execute(PER_ROW_SQL)]


def twin_query(sql: str, ncols: int) -> Callable:
    """The same SQL work, rows kept inside SQLite: one row of max() over every output column."""
    names = [f'c{i}' for i in range(ncols)]
    maxes = ', '.join(f'max({n})' for n in names)
    twin = f'WITH q({", ".join(names)}) AS ({sql}) SELECT {maxes} FROM q'
    return lambda con: con.execute(twin).fetchall()


def twin_batches(con):
    """The batched aggregate with the JSON kept inside SQLite (only its length comes out)."""
    sql = BATCH_SQL.replace('CAST(json_group_array', 'octet_length(json_group_array')
    sql = sql.replace(') AS BLOB)', '))')
    last = 0
    while (top := con.execute(sql, (last, BATCH)).fetchone()[0]) is not None:
        last = top


ROWS_TWIN = twin_query(ROWS_SQL, 7)
PATHS = [
    Route('fetchall()', 'tuples', 'tuple', tuples_fetchall, ROWS_TWIN),
    Route('iterate the cursor', 'tuples', 'tuple', tuples_iterate, ROWS_TWIN),
    Route('`Task(UUID(bytes=r[0]), *r[1:])` over fetchall()', 'ctor', 'Task', ctor_star, ROWS_TWIN),
    Route('unpack in the loop, positional', 'ctor', 'Task', ctor_unpack, ROWS_TWIN),
    Route('unpack in the loop, keywords', 'ctor', 'Task', ctor_keyword, ROWS_TWIN),
    Route('cursor row_factory', 'ctor', 'Task', ctor_row_factory, ROWS_TWIN),
    Route(
        '`[uuid]` column converter + starmap(Task)',
        'ctor',
        'Task',
        ctor_converter,
        twin_query(CONV_SQL, 7),
    ),
    Route(
        'ids by one msgspec.convert, then Task(u, *r[1:])',
        'ctor',
        'Task',
        ctor_batch_uuid,
        ROWS_TWIN,
    ),
    Route('convert(fetchall(), list[TaskRow])', 'convert', 'TaskRow', convert_fetchall, ROWS_TWIN),
    Route(f'convert per fetchmany({BATCH:,})', 'convert', 'TaskRow', convert_fetchmany, ROWS_TWIN),
    Route('dict row_factory, convert(list[Task])', 'convert', 'Task', convert_dicts, ROWS_TWIN),
    Route(
        'json_group_array(json_array), canonical key',
        'json',
        'TaskRow',
        json_group(GROUP_CANONICAL_SQL, ROWS_DECODER),
        twin_query(GROUP_CANONICAL_SQL, 1),
    ),
    Route(
        'json_group_array(json_array), hex(id) key',
        'json',
        'TaskRow',
        json_group(GROUP_HEX_SQL, ROWS_DECODER),
        twin_query(GROUP_HEX_SQL, 1),
    ),
    Route(
        f'as above, per {BATCH:,}-row rowid batch',
        'json',
        'TaskRow',
        json_batches,
        twin_batches,
    ),
    Route(
        'as above (whole table), exact REAL',
        'json',
        'TaskRow',
        json_group(GROUP_EXACT_SQL, ROWS_DECODER),
        twin_query(GROUP_EXACT_SQL, 1),
    ),
    Route(
        'json_group_array(json_object), hex(id) key',
        'json',
        'Task',
        json_group(GROUP_OBJECT_SQL, OBJECTS_DECODER),
        twin_query(GROUP_OBJECT_SQL, 1),
    ),
    Route(
        'json_array per row, Decoder per row',
        'json',
        'TaskRow',
        json_per_row,
        twin_query(PER_ROW_SQL, 1),
    ),
]


# ---------------------------------------------------------------------------- measuring


def repeats(n: int) -> int:
    return max(5, min(100, 1_000_000 // n // 10))


def timed_bench(fn: Callable[[], object], n: int) -> dict:
    gc.collect()
    return bench(fn, repeat=repeats(n))


def check(path: Route, result: list, reference: list[Task], n: int) -> None:
    assert len(result) == n, (path.name, len(result), n)
    if path.group == 'tuples':
        return
    picks = sorted(set(range(0, n, max(1, n // CHECKS))) | {n - 1})
    for i in picks:
        got, want = result[i], reference[i]
        assert isinstance(got, Task) and isinstance(got.id, uuid.UUID), (path.name, got)
        assert msgspec.structs.astuple(got) == msgspec.structs.astuple(want), (path.name, i)


def measure_size(n: int) -> dict[str, dict]:
    db, built = cached_task_chunk(n)
    print(f'{n:,} rows' + (' (built)' if built else ''))
    con = connect(db)
    conv = connect(db, detect_types=sqlite3.PARSE_COLNAMES)
    con.execute(ROWS_SQL).fetchall()  # warm the page cache
    reference = ctor_star(con, conv)
    twins: dict[Callable, float] = {}
    out = {}
    for path in PATHS:
        result = timed_bench(lambda p=path: p.run(con, conv), n)
        check(path, result.pop('result'), reference, n)
        if path.twin not in twins:
            twins[path.twin] = timed_bench(lambda p=path: p.twin(con), n)['median']
        free = twins[path.twin]
        held = max(0.0, result['median'] - free)
        out[path.name] = {
            'seconds': result['median'],
            'rate': n / result['median'],
            'free': free,
            'held': held,
            'fraction': held / result['median'],
        }
        print(f'  {path.name}: {fmt_s(result["median"])}, held {held / result["median"]:.2f}')
    del reference
    con.close()
    conv.close()
    return out


def spin(flag: list[bool], out: list[int]) -> None:
    count = 0
    while flag[0]:
        count += 1
    out.append(count)


def spin_rate(seconds: float = 0.25) -> float:
    rates = []
    for _ in range(3):
        flag, out = [True], []
        thread = threading.Thread(target=spin, args=(flag, out))
        thread.start()
        time.sleep(seconds)
        flag[0] = False
        thread.join()
        rates.append(out[0] / seconds)
    return statistics.median(rates)


def beside_busy(fn: Callable[[], object]) -> tuple[float, int]:
    flag, out = [True], []
    thread = threading.Thread(target=spin, args=(flag, out))
    thread.start()
    start = time.perf_counter()
    fn()
    wall = time.perf_counter() - start
    flag[0] = False
    thread.join()
    return wall, out[0]


def measure_busy(n: int) -> list[tuple]:
    db, _ = cached_task_chunk(n)
    print(f'beside a busy thread, {n:,} rows')
    con = connect(db, check_same_thread=False)
    conv = connect(db, detect_types=sqlite3.PARSE_COLNAMES, check_same_thread=False)
    con.execute(ROWS_SQL).fetchall()
    rate = spin_rate()
    rows = []
    for path in PATHS:
        alone = timed_bench(lambda p=path: p.run(con, conv), n)['median']
        runs = []
        for _ in range(3):
            gc.collect()
            runs.append(beside_busy(lambda p=path: p.run(con, conv)))
        wall, count = sorted(runs)[1]
        share = min(1.0, count / wall / rate)
        counter_fraction = wall * (1 - share) / alone
        rows.append(
            (
                path.name,
                fmt_s(alone),
                fmt_s(wall),
                f'{wall / alone:.1f}×',
                f'{share:.2f}',
                f'{counter_fraction:.2f}',
            )
        )
        print(f'  {path.name}: {fmt_s(alone)} alone, {fmt_s(wall)} beside')
    con.close()
    conv.close()
    return rows


def precision_probe() -> list[tuple]:
    con = sqlite3.connect(':memory:')
    rows = []
    for label, value in (
        ('1/3', 1 / 3),
        ('sqrt(2)', math.sqrt(2)),
        ('3600.125', 3600.125),
        ('123456789.12345679', 123456789.12345679),
    ):
        plain, exact = con.execute(
            "SELECT json_array(?1), json_array(json(printf('%!.17g', ?1)))", (value,)
        ).fetchone()
        rows.append(
            (
                label,
                f'`{plain}`',
                msgspec.json.decode(plain)[0] == value,
                f'`{exact}`',
                msgspec.json.decode(exact)[0] == value,
            )
        )
    con.close()
    return rows


def uuid_probe() -> list[tuple]:
    """What msgspec accepts for a UUID field, from convert and from JSON."""
    key = uuid.UUID('0192f3a4-5b6c-7d8e-9f01-23456789abcd')
    cases = [
        ('convert', '16-byte bytes', key.bytes),
        ('convert', '15-byte bytes', key.bytes[:15]),
        ('convert', 'canonical string', str(key)),
        ('json', 'canonical string', f'"{key}"'),
        ('json', '32 hex digits, upper case (`hex(id)`)', f'"{key.hex.upper()}"'),
        ('json', '32 hex digits, lower case', f'"{key.hex}"'),
    ]
    rows = []
    for route, label, value in cases:
        try:
            if route == 'convert':
                got = msgspec.convert(value, UUID)
            else:
                got = msgspec.json.decode(value, type=UUID)
            verdict = 'accepted' if got == key else f'wrong value {got}'
        except msgspec.ValidationError as error:
            verdict = f'rejected: {error}'
        rows.append((route, label, verdict))
    return rows


# ---------------------------------------------------------------------------- result


READING = """
- **The cheapest route is JSON built by SQLite:** `SELECT json_group_array(json_array(hex(id),
  ...)) FROM task`, decoded once with `msgspec.json.decode(..., type=list[TaskRow])`. It beat
  plain `fetchall()` tuples at every size, ran about 1.5 times as fast as `msgspec.convert` and
  about three times as fast as any per-row constructor, and held the GIL for the least time per
  row of any route: about 0.4 ms per 1,000 rows, against about 0.7 ms for bare tuples, about
  1 ms for `convert` and 2 ms or more for constructors. The table crosses into Python as one
  string from one `sqlite3_step`, and msgspec builds the Structs in C straight from it; there
  is no row tuple at all.
- **`hex(id)` is enough for the key.** msgspec accepts 32 hex digits, either case, for a
  `uuid.UUID` field. Rendering the canonical dashed form in SQL cost 40 to 50% of the
  throughput and bought nothing.
- **JSON has correctness traps, one of them silent.** SQLite renders REAL with 15 significant
  digits, so a double that needs 17 comes back different with no error (the probe above). The
  fixture's durations have three decimals and survive. `json(printf('%!.17g', x))` keeps every
  bit and cost about a sixth of the throughput, still well ahead of `convert`; the library
  should render REAL that way. BLOB values cannot enter JSON at all, so the route suits tables
  whose only BLOB is the key (a `bytes` field would need base64, which SQLite has no built-in
  for). Infinities render as `9e999`, which msgspec rejects.
- **Memory is the other cost.** The whole table becomes one string. Batching by rowid (a
  `LIMIT` subquery per batch) bounds that and kept most of the speed at 100k rows. At 1M rows
  it fell well behind the whole-table form, in two runs, and `convert` per `fetchmany` batch
  shows the same drop against `convert(fetchall())`: batched routes lose ground at this size,
  by more than the extra statements explain. The cause is not isolated here; garbage collection
  over the growing list of live Structs (they are GC-tracked) is the likely one.
- **`msgspec.convert(cursor.fetchall(), list[TaskRow])` is the best route without JSON,** at
  about 0.7 of bare `fetchall()`. msgspec 0.23 accepts 16-byte `bytes` for a `uuid.UUID` field,
  so the key needs no pre-mapping, no `dec_hook` and no SQL-side text. It is the fallback for
  arbitrary SQL and for tables with other BLOB columns.
- **Both fast routes need `array_like=True`.** `convert` maps a tuple, and `decode` a JSON
  array, onto a Struct only when the Struct is array-like. An array-like subclass of the user's
  class (`TaskRow`) gives `Task` instances, but `TaskRow(...) == Task(...)` is false (msgspec
  compares the exact type) and the subclass encodes as an array. The library can make that
  subclass once per table class. Staying map-like costs: `json_object` decoded into `Task` ran
  near the exact-REAL route; dict rows into `convert` were among the slowest routes.
- **Per-row constructors are bounded by `uuid.UUID(bytes=...)`,** Python code in the stdlib.
  Star-unpack, positional, keywords, row factory and a `[uuid]` column converter with
  `starmap` all land within a narrow band at a third of bare tuples; building the ids with one
  `msgspec.convert(..., list[UUID])` reaches half. A constructor also validates nothing:
  `Task(id=b'...')` is accepted silently (this experiment's own check caught exactly that before
  the converter was registered), while `convert` and `decode` reject a wrong-length key or a
  REAL in an `int` field. NULL becomes `None` on every route and needs `| None` in the type.
- **Beside a busy Python thread, every row-at-a-time cursor collapses.** Each `sqlite3_step`
  drops the GIL and the cursor must win it back from the busy thread: two thousand rows took
  hundreds of times longer than alone, whatever the conversion, while the busy thread lost
  only a few percent, so the counter method reads nonsense (estimates above 1). The JSON
  aggregate steps once and pays one GIL hand-off (a few milliseconds, the switch interval) in
  place of one per row. This is the mechanism behind E12's stalled stream route, and the
  strongest argument for the aggregate: a reader in a process with any busy Python thread
  should cross the C boundary once per batch, not once per row.
"""


def main() -> None:
    by_size = {n: measure_size(n) for n in SIZES}
    largest = SIZES[-1]
    base = by_size[largest][PATHS[0].name]['rate']
    order = sorted(PATHS, key=lambda p: -by_size[largest][p.name]['rate'])
    throughput = md_table(
        ['Route', 'Output']
        + [f'rows/s at {n:,}' for n in SIZES]
        + [f'vs fetchall() at {largest:,}'],
        [
            [p.name, p.output]
            + [f'{by_size[n][p.name]["rate"]:,.0f}' for n in SIZES]
            + [f'{by_size[largest][p.name]["rate"] / base:.2f}']
            for p in order
        ],
    )
    gil = md_table(
        ['Route']
        + [f'GIL share at {n:,}' for n in SIZES]
        + [f'GIL µs per 1k rows at {n:,}' for n in SIZES],
        [
            [p.name]
            + [f'{by_size[n][p.name]["fraction"]:.2f}' for n in SIZES]
            + [f'{by_size[n][p.name]["held"] / n * 1e9:,.0f}' for n in SIZES]
            for p in order
        ],
    )
    busy = md_table(
        (
            'Route',
            'Alone',
            'Beside a busy thread',
            'Slowdown',
            "Busy thread's share",
            'Counter estimate of GIL share',
        ),
        measure_busy(BUSY_ROWS),
    )
    precision = md_table(
        ('REAL', '`json_array(x)`', 'Round trip', "`json(printf('%!.17g', x))`", 'Round trip'),
        precision_probe(),
    )
    uuids = md_table(('Route', 'Value given for a `uuid.UUID` field', 'msgspec 0.23'), uuid_probe())
    results = '\n\n'.join(
        [
            f'Throughput, ranked by rows/s at {largest:,} (median of warm runs; every route builds '
            'the whole list):',
            throughput,
            "Time holding the GIL: the route's time minus its twin query's time, as a share of "
            'the route and in µs per 1,000 rows:',
            gil,
            f'Beside a busy Python thread ({BUSY_ROWS:,} rows; median of 3). The busy thread '
            'counts in a pure-Python loop; its share is its count rate against running alone, '
            "and the counter estimate is the time it lost divided by the route's time alone:",
            busy,
            'What msgspec accepts for a `uuid.UUID` field:',
            uuids,
            "SQLite's JSON rendering of REAL values:",
            precision,
        ]
    )
    method = f"""
One chunk file from the task fixture (`cached_task_chunk(n)`: STRICT table, `id` BLOB key,
rows in id order) at {', '.join(f'{n:,}' for n in SIZES)} rows. Every route reads the whole
table in one stdlib `sqlite3` connection (warm page cache) and builds the whole list: tuples,
`Task` (a map-like `msgspec.Struct` whose fields follow the fixture's columns) or `TaskRow`
(an `array_like=True` subclass of `Task`). Each route's result is checked against a per-row
constructor on {CHECKS:,} rows spread over the table (same `Task` field values, `uuid.UUID`
key). Times are the median of warm runs after a first run, with a garbage collection before
each route.

**GIL share.** The stdlib `sqlite3` module releases the GIL only around `sqlite3_step`; row
tuples, constructors and msgspec all run holding it. So a route's GIL-free time is the time
SQLite spends producing its rows. That is measured with a twin query that runs the route's
SQL as a subquery and returns one row of `max()` over every output column, which makes SQLite
compute every value without handing any to Python. GIL-held time is the route's time minus
its twin's. The twin's `max()` comparisons add a little SQLite work, so the GIL share is
slightly understated.

The method first suggested, a pure-Python counter thread beside the route with its slowdown
read as the GIL share, does not work for cursor routes: each `sqlite3_step` drops the GIL and
the cursor must win it back from the busy thread, a convoy that slows the route by two orders
of magnitude and makes the counter's loss measure the convoy rather than the route. A sleeping
probe thread (wake often, time the wake-up) perturbs the cursor the same way, if less, and
cannot see holds shorter than a thread wake-up. The busy-thread run is kept as its own table,
because a reader beside a busy thread is a real case.
"""
    path = write_result(
        __file__,
        'E14: rows from a chunk cursor into msgspec Structs',
        [
            (
                'Question',
                'What is the cheapest path from a chunk cursor to `list[Task]`, a `msgspec.Struct` '
                'with the 16-byte key as `uuid.UUID`, and how much of each path holds the GIL?',
            ),
            ('Method', method),
            ('Results', results),
            ('Reading', READING),
        ],
    )
    print(path)


if __name__ == '__main__':
    main()
