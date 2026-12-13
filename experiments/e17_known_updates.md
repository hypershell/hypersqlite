# E17: updates with known values

Recorded by `experiments/e17_known_updates.py` on 2026-12-12.

## Question

When an update names its new values, can the library widen bounds before the write instead of reading them back after it, and what does that save against today's dirty cycle on sealed chunks? What does the replica version still need? For a bulk set over a query, committed per chunk in parallel: what does a failure or a crash part-way leave, what should the call return, and how does a retry stay safe?

## Method

The ORM fixture with 2,000 task rows an hour for four hours (four sealed chunks and an active one). Part 1: 300 one-row updates (status and exit_code) spread over the sealed chunks, each way in turn, timed per update. Part 2: `set_where` from the prototype, with an error injected in one chunk, then in a child process killed (os._exit) inside the third chunk's write before its commit; after each, the same call again, and the state compared with an oracle file that received the same changes.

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

## Results: one row in a sealed chunk

| Way | Median | p99 | Rate |
|---|---|---|---|
| finding the chunk only (both ways do this first) | 62 µs | 82 µs | 15,549/s |
| today: claim, write, read _bounds and release | 718 µs | 1.01 ms | 1,360/s |
| known values: widen and claim, write, release | 576 µs | 784 µs | 1,699/s |
| known values, no claim row | 517 µs | 715 µs | 1,876/s |

| Check | Result |
|---|---|
| check() problems after all updates | 0 |
| during a known write: tracking status_max, dirty | ('zzz-during', 1) |

## Results: bulk set, one transaction per chunk

| Workers | Chunks | Rows | Time |
|---|---|---|---|
| 1 | 5 | 459 | 7.05 ms |
| 4 | 5 | 459 | 5.53 ms |

| Step | Returned | Left behind |
|---|---|---|
| set_where with an error in the third chunk | SetReport(rows=533, chunks committed=4, failed=['OSError: disk full (injected)']) | 533 of 725 rows changed; claims left: 0 |
| the same call again | SetReport(rows=192, chunks=5, failed={}) | complete: True; matches the oracle: True |
| a process killed inside the third chunk's write | exit code 9 | 3109 of 6190 rows changed (two chunks committed, the third rolled back); claims left: 1, dirty chunks: 1 |
| reading meanwhile | 5 of 5 chunks kept for status = completed | a dirty chunk is always a candidate: reads stay correct, it is not pruned |
| the same call again, before any repair | SetReport(rows=3081, chunks=5, failed={}) | matches the oracle: True; claims left: 1 |
| check(repair=True) | CheckReport: CheckReport(table='task', bad_bounds=[], orphans=[], dirty=[], stale_claims=[], unclaimed=[], missing=[], repaired=[UUID | claims left: 0, dirty chunks: 0 |

## Reading

To be written from the results.
