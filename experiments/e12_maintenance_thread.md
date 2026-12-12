# E12: refreshing replicas in a thread of the writing process

Recorded by `experiments/e12_maintenance_thread.py` on 2026-12-12.

## Question

Does a maintenance loop in a thread of the writing process stall its inserts enough that it belongs in a separate process?

## Method

4 sealed chunks of 200,000 rows (the task fixture, an index on status). The main thread inserts 100-row batches into the active chunk for 8 s, one transaction each, and records each batch's latency. The maintenance loop updates one row of a sealed chunk and refreshes it, round robin, in a thread sharing the Site object or in a spawned process with its own.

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

| Maintenance | Route | Rows/s | p50 | p99 | p99.9 | Max | Refreshes |
|---|---|---|---|---|---|---|---|
| none | — | 95,488 | 970 µs | 2.99 ms | 5.01 ms | 8.24 ms | 0 |
| thread | extension | 89,662 | 1.00 ms | 3.41 ms | 5.68 ms | 6.47 ms | 45 |
| thread | stream | 45,500 | 1.02 ms | 10.94 ms | 91.73 ms | 92.97 ms | 6 |
| process | extension | 88,825 | 1.01 ms | 3.61 ms | 5.97 ms | 9.39 ms | 46 |
| process | stream | 92,050 | 983 µs | 3.31 ms | 7.67 ms | 10.96 ms | 8 |

## What this decides

- **With the extension, a thread costs what a process costs.** DuckDB converts the snapshot
  outside the GIL, so the writer loses about a tenth of its rate and its tail moves by a
  millisecond or two, the same in a thread as in a separate process. Most of that cost is the
  disk and index.db, not the interpreter.
- **Without the extension, a thread stalls the writer.** The streaming route walks every row in
  Python while holding the GIL: the writer's rate halves and its p99.9 batch takes tens of
  milliseconds. In a separate process the same route costs no more than the extension route.
- So an in-process maintenance thread is safe only on the extension route. Where the extension
  is missing, maintenance belongs in a subprocess (or a separate `db maintain` process).
