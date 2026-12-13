# E15: the chunk executor, by worker count and from asyncio

Recorded by `experiments/e15_chunk_executor.py` on 2026-12-12.

## Question

What does the ORM prototype's chunk executor buy and cost? Speedup of its schedules from 1 to 8 workers for scans, partial aggregates, newest N and get; the cost of a reading executor to a writer on the active chunk; the latency of its asyncio bridge; and whether the free-threaded build changes the picture.

## Method

A store built with the library: 16 sealed hourly chunks of 100,000 rows and an active chunk of 500 (the task fixture with an index on status, invented data, an injected clock). Fragments come from `store.table("task").plan(...)`: one per chunk the plan keeps, with the chunk path and its recorded newest key. Each operation runs on a fresh `Executor(workers)` (`orm_proto/execute.py`); times are the median of 5 warm calls after a cold one. The filter scans select status = 'failed' (about 5% of rows) with `INDEXED BY task_status` or `NOT INDEXED`; the aggregate is a per-chunk `GROUP BY status` reduced in Python; newest N reads `ORDER BY id DESC LIMIT n` per chunk. A get looks up one key: through a pruned plan (the chunk whose bounds hold it, plus the active chunk), or through every chunk, as when bounds are unknown, sequentially newest first (`first`) or all at once (`all`). Gets are timed per key over 60 keys from the newest chunk, 60 from the oldest, and an even spread.

Writer cost: a writer inserts 100-row batches into the active chunk for 5 s through `Table.batch()` (one transaction each) while the executor runs the aggregate over the sealed chunks and the active one in a loop; the writer is the main thread of the reading process, or a spawned process with its own Store. The active chunk is rotated before each run so every run reads the same load.

Bridge: `await executor.run(fn, fragments)` against `fn(fragments)` called directly, per-call latency over 400 gets and 20 scans on a 4-worker executor, then throughput with 1, 8 and 64 awaits in flight (`asyncio.gather`).

Python 3.14.6, stdlib SQLite 3.53.1.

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

## Results: schedules by worker count

Time per call (per key for gets), speedup over one worker in parentheses. "Fragments run" counts the fragments the executor actually ran per call.

| Operation | Rows / keys | Fragments run | 1 worker | 2 workers | 4 workers | 8 workers |
|---|---|---|---|---|---|---|
| filter, index on status | 79994 | 17 of 17 | 79.53 ms | 155.47 ms (0.5×) | 564.95 ms (0.1×) | 2.35 s (0.0×) |
| filter, no index (full scan) | 79994 | 17 of 17 | 118.18 ms | 175.51 ms (0.7×) | 549.66 ms (0.2×) | 2.35 s (0.1×) |
| filter, index, rows decoded to dicts | 79994 | 17 of 17 | 91.89 ms | 198.34 ms (0.5×) | 704.65 ms (0.1×) | 2.14 s (0.0×) |
| partial aggregates, reduced after | 4 | 17 of 17 | 396.37 ms | 210.13 ms (1.9×) | 125.62 ms (3.2×) | 105.87 ms (3.7×) |
| newest 10, sequential early exit | 10 | 1 of 17 | 12 µs | — | — | — |
| newest 10, parallel then merge | 10 | 17 of 17 | 175 µs | 505 µs (0.3×) | 1.78 ms (0.1×) | 5.36 ms (0.0×) |
| newest 1000, sequential early exit | 1000 | 2 of 17 | 1.10 ms | — | — | — |
| newest 1000, parallel then merge | 1000 | 17 of 17 | 9.73 ms | 21.39 ms (0.5×) | 80.99 ms (0.1×) | 425.36 ms (0.0×) |
| get, newest chunk: plan + `first` | 60 | 1.0 of 17 | 33 µs + 11 µs | — | — | — |
| get, newest chunk: no pruning, sequential `first` | 60 | 1.0 of 17 | 4 µs | — | — | — |
| get, newest chunk: no pruning, parallel `all` | 60 | 17 of 17 | 54 µs | 230 µs (0.2×) | 591 µs (0.1×) | 901 µs (0.1×) |
| get, oldest chunk: plan + `first` | 60 | 2.0 of 17 | 35 µs + 19 µs | — | — | — |
| get, oldest chunk: no pruning, sequential `first` | 60 | 17.0 of 17 | 53 µs | — | — | — |
| get, oldest chunk: no pruning, parallel `all` | 60 | 17 of 17 | 53 µs | 351 µs (0.2×) | 591 µs (0.1×) | 913 µs (0.1×) |
| get, spread over all: plan + `first` | 119 | 1.9 of 17 | 35 µs + 20 µs | — | — | — |
| get, spread over all: no pruning, sequential `first` | 119 | 9.0 of 17 | 29 µs | — | — | — |
| get, spread over all: no pruning, parallel `all` | 119 | 17 of 17 | 55 µs | 359 µs (0.2×) | 582 µs (0.1×) | 924 µs (0.1×) |

## Results: cost to a concurrent writer

| Writer | Reader | Rows/s | p50 | p99 | p99.9 | Max | Reader scans |
|---|---|---|---|---|---|---|---|
| thread | none | 87,800 | 1.08 ms | 2.93 ms | 3.74 ms | 4.43 ms | — |
| thread | executor, 4 workers | 78,820 | 1.15 ms | 3.69 ms | 4.52 ms | 5.41 ms | 29 |
| thread | executor, 8 workers | 45,380 | 1.87 ms | 6.42 ms | 11.07 ms | 15.95 ms | 39 |
| process | none | 91,940 | 1.04 ms | 2.86 ms | 3.48 ms | 7.31 ms | — |
| process | executor, 4 workers | 94,260 | 1.01 ms | 2.93 ms | 4.10 ms | 5.01 ms | 29 |
| process | executor, 8 workers | 91,160 | 1.00 ms | 3.47 ms | 5.84 ms | 9.71 ms | 35 |

## Results: the asyncio bridge

| Call | Direct p50 / p99 | Awaited p50 / p99 | Added (p50) | Direct calls/s | Awaited calls/s, 1 at once | Awaited calls/s, 8 at once | Awaited calls/s, 64 at once |
|---|---|---|---|---|---|---|---|
| get (`first`, pruned plan) | 6 µs / 10 µs | 44 µs / 79 µs | 38 µs | 154,126 | 11,244 | 5,518 | 5,171 |
| filter scan (`all`, index) | 685.39 ms / 753.11 ms | 588.72 ms / 634.85 ms | -96676 µs | 1 | 2 | 2 | 2 |

After the bridge runs the 4-worker executor held 98 open connections: one per chunk for each pool thread and each thread of the loop's default executor that ran a `first` (each read-only WAL connection holds three file descriptors).

## Free-threaded build (3.14t): setup

`uv python install 3.14t` installed CPython 3.14.10 (free-threading build) from
python-build-standalone. `uv sync --python 3.14t` into a separate environment then:

- **cmdkit** 3.0.0a1 installed (pure Python).
- **duckdb** 2.0.1 has no `cp314t` wheel on PyPI, so uv built it from the sdist (about two and a
  half minutes); it builds and imports, but its extension module does not declare that it runs
  without the GIL, so `import duckdb` (which `import hypersqlite` does, through `site.py`)
  **turns the GIL back on** for the whole process, with a RuntimeWarning. The free-threaded
  numbers below were therefore taken with `PYTHON_GIL=0`, which overrides that at DuckDB's own
  risk; nothing here calls DuckDB at run time.
- **msgspec** 0.23.0 (the `orm` group) installed from a `cp314t` wheel and leaves the GIL off.

GIL state while measuring: off. That interpreter carries SQLite 3.54.1 (the default
build's stdlib carries the version in the environment table).

## Free-threaded build: GIL against 3.14t

| Operation | 1 worker, GIL | 1 worker, 3.14t | 8 workers speedup, GIL | 8 workers speedup, 3.14t | 8 workers, GIL | 8 workers, 3.14t |
|---|---|---|---|---|---|---|
| filter, index on status | 79.53 ms | 68.87 ms | 0.0× | 1.6× | 2.35 s | 44.43 ms |
| filter, no index (full scan) | 118.18 ms | 106.65 ms | 0.1× | 2.0× | 2.35 s | 52.84 ms |
| filter, index, rows decoded to dicts | 91.89 ms | 80.96 ms | 0.0× | 1.6× | 2.14 s | 49.81 ms |
| partial aggregates, reduced after | 396.37 ms | 352.12 ms | 3.7× | 3.3× | 105.87 ms | 106.73 ms |
| newest 10, parallel then merge | 175 µs | 118 µs | 0.0× | 0.1× | 5.36 ms | 1.70 ms |
| newest 1000, parallel then merge | 9.73 ms | 6.46 ms | 0.0× | 0.9× | 425.36 ms | 6.87 ms |
| get, newest chunk: no pruning, parallel `all` | 54 µs | 48 µs | 0.1× | 0.3× | 901 µs | 183 µs |
| get, oldest chunk: no pruning, parallel `all` | 53 µs | 49 µs | 0.1× | 0.3× | 913 µs | 188 µs |
| get, spread over all: no pruning, parallel `all` | 55 µs | 51 µs | 0.1× | 0.3× | 924 µs | 188 µs |

## Free-threaded build: schedules by worker count

| Operation | Rows / keys | Fragments run | 1 worker | 2 workers | 4 workers | 8 workers |
|---|---|---|---|---|---|---|
| filter, index on status | 79994 | 17 of 17 | 68.87 ms | 59.91 ms (1.1×) | 44.57 ms (1.5×) | 44.43 ms (1.6×) |
| filter, no index (full scan) | 79994 | 17 of 17 | 106.65 ms | 78.80 ms (1.4×) | 53.74 ms (2.0×) | 52.84 ms (2.0×) |
| filter, index, rows decoded to dicts | 79994 | 17 of 17 | 80.96 ms | 61.09 ms (1.3×) | 52.92 ms (1.5×) | 49.81 ms (1.6×) |
| partial aggregates, reduced after | 4 | 17 of 17 | 352.12 ms | 197.45 ms (1.8×) | 123.65 ms (2.8×) | 106.73 ms (3.3×) |
| newest 10, sequential early exit | 10 | 1 of 17 | 9 µs | — | — | — |
| newest 10, parallel then merge | 10 | 17 of 17 | 118 µs | 130 µs (0.9×) | 1.01 ms (0.1×) | 1.70 ms (0.1×) |
| newest 1000, sequential early exit | 1000 | 2 of 17 | 889 µs | — | — | — |
| newest 1000, parallel then merge | 1000 | 17 of 17 | 6.46 ms | 6.61 ms (1.0×) | 7.97 ms (0.8×) | 6.87 ms (0.9×) |
| get, newest chunk: plan + `first` | 60 | 1.0 of 17 | 30 µs + 10 µs | — | — | — |
| get, newest chunk: no pruning, sequential `first` | 60 | 1.0 of 17 | 3 µs | — | — | — |
| get, newest chunk: no pruning, parallel `all` | 60 | 17 of 17 | 48 µs | 70 µs (0.7×) | 105 µs (0.5×) | 183 µs (0.3×) |
| get, oldest chunk: plan + `first` | 60 | 2.0 of 17 | 32 µs + 19 µs | — | — | — |
| get, oldest chunk: no pruning, sequential `first` | 60 | 17.0 of 17 | 50 µs | — | — | — |
| get, oldest chunk: no pruning, parallel `all` | 60 | 17 of 17 | 49 µs | 78 µs (0.6×) | 108 µs (0.5×) | 188 µs (0.3×) |
| get, spread over all: plan + `first` | 119 | 1.9 of 17 | 32 µs + 19 µs | — | — | — |
| get, spread over all: no pruning, sequential `first` | 119 | 9.0 of 17 | 29 µs | — | — | — |
| get, spread over all: no pruning, parallel `all` | 119 | 17 of 17 | 51 µs | 71 µs (0.7×) | 105 µs (0.5×) | 188 µs (0.3×) |

## Free-threaded build: cost to a concurrent writer

| Writer | Reader | Rows/s | p50 | p99 | p99.9 | Max | Reader scans |
|---|---|---|---|---|---|---|---|
| thread | none | 93,820 | 1.00 ms | 2.83 ms | 3.39 ms | 11.37 ms | — |
| thread | executor, 4 workers | 86,940 | 1.08 ms | 3.33 ms | 4.32 ms | 4.80 ms | 29 |
| thread | executor, 8 workers | 77,300 | 1.06 ms | 6.18 ms | 12.56 ms | 20.46 ms | 38 |
| process | none | 100,480 | 952 µs | 2.55 ms | 2.99 ms | 5.55 ms | — |
| process | executor, 4 workers | 98,700 | 970 µs | 2.77 ms | 3.88 ms | 4.55 ms | 30 |
| process | executor, 8 workers | 97,240 | 971 µs | 2.97 ms | 4.66 ms | 7.21 ms | 36 |

## Free-threaded build: the asyncio bridge

| Call | Direct p50 / p99 | Awaited p50 / p99 | Added (p50) | Direct calls/s | Awaited calls/s, 1 at once | Awaited calls/s, 8 at once | Awaited calls/s, 64 at once |
|---|---|---|---|---|---|---|---|
| get (`first`, pruned plan) | 6 µs / 10 µs | 47 µs / 77 µs | 41 µs | 160,616 | 11,023 | 31,503 | 44,528 |
| filter scan (`all`, index) | 43.79 ms / 50.10 ms | 32.11 ms / 200.71 ms | -11671 µs | 23 | 24 | 25 | 29 |

## What this decides

- **On the default build, parallel pays only for fragments that return few rows.** Partial
  aggregates (one row per status per chunk) speed up about 1.9× at 2 workers, 3.2× at 4 and
  3.7× at 8. Fragments that return many rows get slower with every worker: the filter scans
  (about 80,000 rows) take tens of milliseconds at 1 worker and seconds at 8, with or without
  the index and whether or not rows are decoded. `sqlite3` releases the GIL around every step,
  so threads that each fetch rows hand the GIL back and forth once per row (in a timed run,
  system CPU time was three times user time). Parallel merge for newest N collapses the same
  way. The planner's `all` schedule should therefore run partial aggregates and other
  few-rows-per-chunk fragments on the pool, and row-returning fragments in the calling thread,
  one chunk after another. (Measured on macOS; the size of the convoy depends on the platform's
  GIL handoff, the direction does not.)
- **Free-threaded, scans scale modestly and nothing collapses.** On 3.14t the same scans
  speed up 1.6–2.0× at 8 workers, all of it by 4; aggregates scale as on the default build.
  It would make parallel row fragments safe, but see the setup above: DuckDB turns the GIL back
  on unless it is forced off.
- **newest N: sequential with early exit, always.** It ran 1 of 17 fragments for n = 10 and 2
  for n = 1000 (the active chunk held 500 rows), in microseconds to a millisecond; parallel
  then merge ran all 17 and was 10 to several hundred times slower, on both builds.
- **get: sequential `first`, always.** With recorded bounds the plan keeps at most two chunks
  and the plan itself (an index.db query, about 35 µs) costs more than the lookups. Without
  pruning, `first` costs about 3 µs per chunk it visits; running every chunk at once never
  won (0.1–0.3× at 2 to 8 workers), as each fragment's trip through the pool costs more than
  a point lookup.
- **Default worker count: 4.** Aggregates get most of their speedup by 4 workers. A reader at
  4 workers costs a writer in the same process about a tenth of its rate and under a
  millisecond at p99.9; at 8 workers it costs about half the rate (a sixth on 3.14t) and three
  times the p99.9. A writer in a separate process loses nothing measurable at 4 and little at
  8, so a heavy reader belongs in another process from the writer, as maintenance did in E12.
- **The asyncio bridge adds about 40 µs per call** (one hop through the loop's default
  executor). That is lost in the run-to-run variance of a scan (hence the negative "added"
  for scans) but is most of a get (about 6 µs direct). On the default build many awaited gets
  in flight do not scale (half the calls per second at 8 and 64 in flight as at 1); on 3.14t
  they do, to four times. Sequential schedules that cost microseconds (`first`, `newest`) could
  run on the loop thread itself; anything that scans should keep the hop.
- **Connections are never released.** After the bridge runs, the 4-worker executor held one
  connection per chunk for every pool thread and every default-executor thread that ran a
  fragment, until `close()`. At three file descriptors each, a default macOS limit of 256
  descriptors is reached at about 85 connections: a real executor needs a per-thread bound
  (least recently used) and to drop connections of threads that have exited.
