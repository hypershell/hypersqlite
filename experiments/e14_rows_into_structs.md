# E14: rows from a chunk cursor into msgspec Structs

Recorded by `experiments/e14_rows_into_structs.py` on 2026-12-12.

## Question

What is the cheapest path from a chunk cursor to `list[Task]`, a `msgspec.Struct` with the 16-byte key as `uuid.UUID`, and how much of each path holds the GIL?

## Method

One chunk file from the task fixture (`cached_task_chunk(n)`: STRICT table, `id` BLOB key,
rows in id order) at 1,000, 100,000, 1,000,000 rows. Every route reads the whole
table in one stdlib `sqlite3` connection (warm page cache) and builds the whole list: tuples,
`Task` (a map-like `msgspec.Struct` whose fields follow the fixture's columns) or `TaskRow`
(an `array_like=True` subclass of `Task`). Each route's result is checked against a per-row
constructor on 1,000 rows spread over the table (same `Task` field values, `uuid.UUID`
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

## Environment

| Item | Value |
|---|---|
| CPU | Apple M2 Pro (10 cores) |
| OS | Darwin 27.2.0 (arm64) |
| Storage | local disk |
| Python | 3.14.6 |
| SQLite (stdlib sqlite3) | 3.53.1 |
| DuckDB | 2.0.1 |
| DuckDB sqlite extension | ce0987fda4 |
| SQLite (bundled in the DuckDB sqlite extension) | 3.38.1 |

## Results

Throughput, ranked by rows/s at 1,000,000 (median of warm runs; every route builds the whole list):

| Route | Output | rows/s at 1,000 | rows/s at 100,000 | rows/s at 1,000,000 | vs fetchall() at 1,000,000 |
|---|---|---|---|---|---|
| json_group_array(json_array), hex(id) key | TaskRow | 1,591,935 | 1,310,439 | 1,276,898 | 1.09 |
| iterate the cursor | tuple | 1,409,898 | 1,236,258 | 1,238,027 | 1.06 |
| fetchall() | tuple | 1,420,329 | 1,179,018 | 1,170,276 | 1.00 |
| as above (whole table), exact REAL | TaskRow | 1,265,422 | 1,079,573 | 1,059,785 | 0.91 |
| json_group_array(json_object), hex(id) key | Task | 1,266,424 | 1,069,142 | 1,047,765 | 0.90 |
| convert(fetchall(), list[TaskRow]) | TaskRow | 1,116,668 | 886,083 | 853,793 | 0.73 |
| as above, per 10,000-row rowid batch | TaskRow | 1,343,821 | 1,123,477 | 754,399 | 0.64 |
| json_group_array(json_array), canonical key | TaskRow | 821,664 | 736,870 | 718,125 | 0.61 |
| convert per fetchmany(10,000) | TaskRow | 1,083,081 | 901,309 | 638,945 | 0.55 |
| ids by one msgspec.convert, then Task(u, *r[1:]) | Task | 973,710 | 737,386 | 592,882 | 0.51 |
| json_array per row, Decoder per row | TaskRow | 1,191,333 | 720,893 | 559,054 | 0.48 |
| dict row_factory, convert(list[Task]) | Task | 735,734 | 541,909 | 497,965 | 0.43 |
| `Task(UUID(bytes=r[0]), *r[1:])` over fetchall() | Task | 721,035 | 498,935 | 439,920 | 0.38 |
| `[uuid]` column converter + starmap(Task) | Task | 821,946 | 524,089 | 426,828 | 0.36 |
| unpack in the loop, positional | Task | 784,134 | 521,658 | 414,808 | 0.35 |
| unpack in the loop, keywords | Task | 774,056 | 521,105 | 409,752 | 0.35 |
| cursor row_factory | Task | 731,161 | 496,677 | 396,699 | 0.34 |

Time holding the GIL: the route's time minus its twin query's time, as a share of the route and in µs per 1,000 rows:

| Route | GIL share at 1,000 | GIL share at 100,000 | GIL share at 1,000,000 | GIL µs per 1k rows at 1,000 | GIL µs per 1k rows at 100,000 | GIL µs per 1k rows at 1,000,000 |
|---|---|---|---|---|---|---|
| json_group_array(json_array), hex(id) key | 0.44 | 0.49 | 0.50 | 278 | 374 | 389 |
| iterate the cursor | 0.78 | 0.79 | 0.78 | 555 | 637 | 629 |
| fetchall() | 0.78 | 0.80 | 0.79 | 550 | 676 | 676 |
| as above (whole table), exact REAL | 0.36 | 0.41 | 0.40 | 282 | 377 | 380 |
| json_group_array(json_object), hex(id) key | 0.41 | 0.45 | 0.45 | 320 | 421 | 433 |
| convert(fetchall(), list[TaskRow]) | 0.83 | 0.85 | 0.85 | 741 | 957 | 993 |
| as above, per 10,000-row rowid batch | 0.41 | 0.50 | 0.66 | 306 | 442 | 874 |
| json_group_array(json_array), canonical key | 0.23 | 0.29 | 0.28 | 280 | 396 | 390 |
| convert per fetchmany(10,000) | 0.83 | 0.85 | 0.89 | 769 | 938 | 1,387 |
| ids by one msgspec.convert, then Task(u, *r[1:]) | 0.85 | 0.87 | 0.89 | 873 | 1,184 | 1,508 |
| json_array per row, Decoder per row | 0.55 | 0.71 | 0.77 | 465 | 986 | 1,370 |
| dict row_factory, convert(list[Task]) | 0.89 | 0.91 | 0.91 | 1,205 | 1,674 | 1,830 |
| `Task(UUID(bytes=r[0]), *r[1:])` over fetchall() | 0.89 | 0.91 | 0.92 | 1,233 | 1,833 | 2,095 |
| `[uuid]` column converter + starmap(Task) | 0.87 | 0.91 | 0.92 | 1,063 | 1,730 | 2,166 |
| unpack in the loop, positional | 0.88 | 0.91 | 0.93 | 1,121 | 1,745 | 2,232 |
| unpack in the loop, keywords | 0.88 | 0.91 | 0.93 | 1,138 | 1,747 | 2,262 |
| cursor row_factory | 0.89 | 0.91 | 0.93 | 1,213 | 1,842 | 2,342 |

Beside a busy Python thread (2,000 rows; median of 3). The busy thread counts in a pure-Python loop; its share is its count rate against running alone, and the counter estimate is the time it lost divided by the route's time alone:

| Route | Alone | Beside a busy thread | Slowdown | Busy thread's share | Counter estimate of GIL share |
|---|---|---|---|---|---|
| fetchall() | 1.50 ms | 106.59 ms | 71.2× | 0.93 | 5.29 |
| iterate the cursor | 1.48 ms | 591.68 ms | 400.8× | 0.94 | 22.22 |
| `Task(UUID(bytes=r[0]), *r[1:])` over fetchall() | 2.84 ms | 738.72 ms | 259.7× | 0.94 | 16.47 |
| unpack in the loop, positional | 2.65 ms | 491.14 ms | 185.2× | 0.93 | 12.47 |
| unpack in the loop, keywords | 2.70 ms | 329.89 ms | 122.3× | 0.50 | 61.60 |
| cursor row_factory | 2.88 ms | 696.47 ms | 241.8× | 0.93 | 17.10 |
| `[uuid]` column converter + starmap(Task) | 2.53 ms | 560.84 ms | 222.0× | 0.94 | 13.95 |
| ids by one msgspec.convert, then Task(u, *r[1:]) | 2.13 ms | 528.40 ms | 248.0× | 0.88 | 28.83 |
| convert(fetchall(), list[TaskRow]) | 1.89 ms | 576.13 ms | 304.7× | 0.93 | 21.33 |
| convert per fetchmany(10,000) | 1.90 ms | 569.29 ms | 300.2× | 0.94 | 18.22 |
| dict row_factory, convert(list[Task]) | 2.94 ms | 519.29 ms | 176.8× | 0.93 | 12.62 |
| json_group_array(json_array), canonical key | 2.52 ms | 14.19 ms | 5.6× | 1.00 | 0.00 |
| json_group_array(json_array), hex(id) key | 1.26 ms | 9.13 ms | 7.2× | 1.00 | 0.00 |
| as above, per 10,000-row rowid batch | 1.49 ms | 23.29 ms | 15.7× | 1.00 | 0.00 |
| as above (whole table), exact REAL | 1.56 ms | 16.84 ms | 10.8× | 1.00 | 0.00 |
| json_group_array(json_object), hex(id) key | 1.58 ms | 17.00 ms | 10.8× | 1.00 | 0.00 |
| json_array per row, Decoder per row | 1.63 ms | 1.58 s | 970.3× | 0.93 | 65.30 |

What msgspec accepts for a `uuid.UUID` field:

| Route | Value given for a `uuid.UUID` field | msgspec 0.23 |
|---|---|---|
| convert | 16-byte bytes | accepted |
| convert | 15-byte bytes | rejected: Invalid UUID bytes |
| convert | canonical string | accepted |
| json | canonical string | accepted |
| json | 32 hex digits, upper case (`hex(id)`) | accepted |
| json | 32 hex digits, lower case | accepted |

SQLite's JSON rendering of REAL values:

| REAL | `json_array(x)` | Round trip | `json(printf('%!.17g', x))` | Round trip |
|---|---|---|---|---|
| 1/3 | `[0.333333333333333]` | False | `[0.33333333333333332]` | True |
| sqrt(2) | `[1.4142135623731]` | False | `[1.4142135623730952]` | True |
| 3600.125 | `[3600.125]` | True | `[3600.125]` | True |
| 123456789.12345679 | `[123456789.123457]` | False | `[123456789.12345679]` | True |

## Reading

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
