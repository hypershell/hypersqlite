# E4: rotation under contention

Recorded by `experiments/e4_rotation.py` on 2026-12-11.

## Question

Does rotation stay correct when several processes insert into one hyper table at once, and what
do the writer's two defenses cost and buy: the `data_version` fast path (re-read the catalog only
when `index.db` changed) and the re-check under the index lock in `_rotate` (rotate only if the
chunk is still due and still the one we saw; otherwise adopt the chunk another process made)?

## Method

For N in 1, 2, 4, 8 processes (`multiprocessing`, spawn), each process opens its own `Site` on one
site directory and inserts invented task rows (the shared fixture's schema: STRICT, 16-byte
uuid7 primary key, 7 columns, about 150 bytes a row) one row per `writer('task').insert()`
context, for 2 s of wall time; every configuration is repeated 3 times,
interleaved. All processes start together on a barrier. The hyper table keeps stats on
`submitted` and `status` and has a 60 s grace.

- **Size policy** `64K`: a chunk rotates every few hundred rows.
- **Schedule policy** `* * * * *`: a clock injected into every process, simulated time =
  2026-01-01 + (`time.monotonic()` - t0) x 300, so a minute passes every 0.2 s of
  real time and every writer's deadline falls on the same instant. (`time.monotonic()` is
  system-wide; t0 is shared through the barrier.)

Writers: `built` is the engine's `Writer` with counters and timers wrapped around `_rotate`,
`_refresh`, `_adopt` and `_active_row` (no logic changed); `nofast` forces
`_refresh(force=True)`, so every insert re-reads `_hyper` and the active row; `nocheck` replaces
`_rotate` with one that closes the chunk it last saw and inserts a new active row without
re-reading the catalog or re-testing due-ness under the lock. A rotation is counted when
`_rotate` changed two catalog rows (closed one, registered one); an entry that changed nothing
adopted another process's chunk. In each worker the `immediate` that `hypersqlite.site` uses is
replaced by a copy that also times the wait for `BEGIN IMMEDIATE` on the index and how long the
lock is held.

Latency is per insert context, from entering `insert()` to after its `COMMIT`, pooled over the
repeats. Any `sqlite3.Error` or `HyperError` is counted and the row retried (busy timeout 30 s,
the default). While the workers run, the parent polls the catalog every 5 ms for the number of
active chunks.

Afterwards, per run: every chunk file is read and its ids compared with the ids the workers
reported (count, duplicates, missing, extra); the catalog's active spans (`created` to
`closing`) are tested for overlap; files and catalog rows are matched; the writers' rotation
count is compared with the number of chunks; for the schedule policy, every rotated chunk's id
must be the floor of a minute boundary; then `seal_due` runs with a clock 30 days ahead (grace
expired) and `check()` must be clean.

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

## Results: size policy

| N | writer | rows/s median (min-max) | mean | p50 | p99 | p99.9 | max | inserts that waited >= 1 ms to start | rotations | adopted in _rotate | catalog re-reads | index lock wait (sum) | index lock held (sum) | of which adopting a chunk | errors | verified |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 1 | built | 11,182 (10,400-11,253) | 88 µs | 78 µs | 136 µs | 2.16 ms | 6.55 ms | 0.44% | 290 | 0 | 3 | 486 µs | 32.26 ms | 1.36 ms | 0 | 3/3 |
| 1 | nofast | 9,720 (9,074-9,846) | 101 µs | 92 µs | 127 µs | 2.14 ms | 2.74 ms | 0.44% | 253 | 0 | 57,283 | 420 µs | 25.96 ms | 533 µs | 0 | 3/3 |
| 1 | nocheck | 11,142 (11,072-11,393) | 86 µs | 77 µs | 110 µs | 2.05 ms | 3.47 ms | 0.45% | 297 | 0 | 3 | 480 µs | 25.56 ms | 0 µs | 0 | 3/3 |
| 2 | built | 10,666 (10,515-10,737) | 186 µs | 77 µs | 1.14 ms | 29.37 ms | 54.80 ms | 1.20% | 282 | 122 | 166 | 674.18 ms | 1.47 s | 1.43 s | 0 | 3/3 |
| 2 | nofast | 9,727 (9,482-9,766) | 206 µs | 90 µs | 1.52 ms | 27.20 ms | 58.54 ms | 1.42% | 256 | 80 | 58,029 | 234.69 ms | 850.81 ms | 820.63 ms | 0 | 3/3 |
| 2 | nocheck | 11,127 (10,797-11,157) | 133 µs | 79 µs | 1.08 ms | 12.17 ms | 40.99 ms | 1.03% | 292 | 143 | 298 | 1.04 ms | 31.19 ms | 0 µs | 143 | 3/3 |
| 4 | built | 9,227 (8,790-9,294) | 441 µs | 79 µs | 4.99 ms | 65.31 ms | 505.49 ms | 1.90% | 241 | 294 | 232 | 8.00 s | 3.63 s | 3.59 s | 0 | 3/3 |
| 4 | nofast | 8,598 (8,266-8,675) | 470 µs | 93 µs | 11.79 ms | 50.83 ms | 293.05 ms | 2.89% | 227 | 236 | 51,845 | 4.17 s | 2.39 s | 2.36 s | 0 | 3/3 |
| 4 | nocheck | 10,937 (10,403-11,048) | 239 µs | 80 µs | 3.13 ms | 26.57 ms | 67.37 ms | 1.96% | 287 | 355 | 789 | 8.06 ms | 42.28 ms | 0 µs | 355 | 3/3 |
| 8 | built | 8,416 (7,490-8,421) | 983 µs | 80 µs | 12.15 ms | 164.90 ms | 1.69 s | 2.27% | 221 | 366 | 233 | 31.46 s | 4.45 s | 4.40 s | 0 | 3/3 |
| 8 | nofast | 7,644 (7,564-7,651) | 1.05 ms | 92 µs | 24.92 ms | 152.97 ms | 702.51 ms | 4.01% | 204 | 444 | 46,980 | 22.43 s | 3.86 s | 3.82 s | 0 | 3/3 |
| 8 | nocheck | 10,537 (10,353-10,701) | 460 µs | 81 µs | 12.14 ms | 44.20 ms | 75.26 ms | 3.45% | 278 | 769 | 1,697 | 36.04 ms | 64.61 ms | 0 µs | 769 | 3/3 |

## Results: schedule policy

| N | writer | rows/s median (min-max) | mean | p50 | p99 | p99.9 | max | inserts that waited >= 1 ms to start | rotations | adopted in _rotate | catalog re-reads | index lock wait (sum) | index lock held (sum) | of which adopting a chunk | errors | verified |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 1 | built | 19,261 (19,132-19,443) | 48 µs | 42 µs | 85 µs | 271 µs | 3.20 ms | 0.03% | 28 | 0 | 3 | 70 µs | 4.96 ms | 369 µs | 0 | 3/3 |
| 1 | nofast | 13,114 (12,747-13,184) | 73 µs | 66 µs | 114 µs | 305 µs | 3.01 ms | 0.04% | 27 | 0 | 78,092 | 71 µs | 3.72 ms | 99 µs | 0 | 3/3 |
| 1 | nocheck | 19,055 (19,038-19,100) | 48 µs | 42 µs | 87 µs | 268 µs | 3.54 ms | 0.03% | 27 | 0 | 3 | 64 µs | 3.27 ms | 0 µs | 0 | 3/3 |
| 2 | built | 18,703 (18,558-18,889) | 104 µs | 43 µs | 94 µs | 1.56 ms | 395.14 ms | 0.13% | 27 | 3 | 30 | 12.13 ms | 284.69 ms | 279.62 ms | 0 | 3/3 |
| 2 | nofast | 12,764 (12,124-12,977) | 156 µs | 67 µs | 161 µs | 23.33 ms | 272.93 ms | 0.67% | 29 | 0 | 75,831 | 88 µs | 4.37 ms | 115 µs | 0 | 3/3 |
| 2 | nocheck | 18,876 (17,681-19,118) | 94 µs | 43 µs | 91 µs | 1.99 ms | 277.36 ms | 0.14% | 27 | 5 | 33 | 110 µs | 3.76 ms | 0 µs | 5 | 3/3 |
| 4 | built | 17,905 (17,347-18,597) | 220 µs | 43 µs | 101 µs | 47.01 ms | 455.52 ms | 0.31% | 27 | 18 | 74 | 678.87 ms | 791.20 ms | 784.38 ms | 0 | 3/3 |
| 4 | nofast | 12,253 (11,754-12,530) | 327 µs | 68 µs | 1.60 ms | 72.45 ms | 376.73 ms | 1.40% | 28 | 4 | 74,182 | 1.63 ms | 172.04 ms | 167.38 ms | 0 | 3/3 |
| 4 | nocheck | 18,381 (17,561-18,960) | 187 µs | 43 µs | 109 µs | 47.09 ms | 230.75 ms | 0.32% | 30 | 15 | 93 | 189 µs | 5.41 ms | 0 µs | 15 | 3/3 |
| 8 | built | 16,645 (16,458-17,822) | 463 µs | 43 µs | 113 µs | 139.00 ms | 567.36 ms | 0.60% | 30 | 53 | 157 | 2.85 s | 2.11 s | 2.10 s | 0 | 3/3 |
| 8 | nofast | 12,027 (11,322-12,155) | 674 µs | 70 µs | 4.64 ms | 157.41 ms | 325.87 ms | 2.67% | 30 | 16 | 72,779 | 6.30 ms | 114.33 ms | 107.29 ms | 0 | 3/3 |
| 8 | nocheck | 18,226 (17,754-18,281) | 364 µs | 43 µs | 115 µs | 123.80 ms | 392.24 ms | 0.62% | 30 | 38 | 215 | 1.76 ms | 7.59 ms | 0 µs | 38 | 3/3 |

## Verification (sums over the repeats)

| policy | writer | N | rows found / reported | dup rows | missing | extra | max active seen | overlapping active spans | files w/o row | rows w/o file | rotations counted / chunks - 1 | sealed | check() after seal_due |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| size | built | 1 | 65,672 / 65,672 | 0 | 0 | 0 | 1 (856 polls) | 0 | 0 | 0 | 290 / 290 | 290 | clean |
| size | nofast | 1 | 57,283 / 57,283 | 0 | 0 | 0 | 1 (851 polls) | 0 | 0 | 0 | 253 / 253 | 253 | clean |
| size | nocheck | 1 | 67,215 / 67,215 | 0 | 0 | 0 | 1 (852 polls) | 0 | 0 | 0 | 297 / 297 | 297 | clean |
| size | built | 2 | 63,920 / 63,920 | 0 | 0 | 0 | 1 (886 polls) | 0 | 0 | 0 | 282 / 282 | 282 | clean |
| size | nofast | 2 | 58,029 / 58,029 | 0 | 0 | 0 | 1 (884 polls) | 0 | 0 | 0 | 256 / 256 | 256 | clean |
| size | nocheck | 2 | 66,273 / 66,273 | 0 | 0 | 0 | 1 (885 polls) | 0 | 0 | 0 | 292 / 292 | 292 | clean |
| size | built | 4 | 55,180 / 55,180 | 0 | 0 | 0 | 1 (889 polls) | 0 | 0 | 0 | 241 / 241 | 241 | clean |
| size | nofast | 4 | 51,845 / 51,845 | 0 | 0 | 0 | 1 (891 polls) | 0 | 0 | 0 | 227 / 227 | 227 | clean |
| size | nocheck | 4 | 65,278 / 65,278 | 0 | 0 | 0 | 1 (901 polls) | 0 | 0 | 0 | 287 / 287 | 287 | clean |
| size | built | 8 | 50,303 / 50,303 | 0 | 0 | 0 | 1 (893 polls) | 0 | 0 | 0 | 221 / 221 | 221 | clean |
| size | nofast | 8 | 46,980 / 46,980 | 0 | 0 | 0 | 1 (895 polls) | 0 | 0 | 0 | 204 / 204 | 204 | clean |
| size | nocheck | 8 | 63,972 / 63,972 | 0 | 0 | 0 | 1 (911 polls) | 0 | 0 | 0 | 278 / 278 | 278 | clean |
| schedule | built | 1 | 115,720 / 115,720 | 0 | 0 | 0 | 1 (851 polls) | 0 | 0 | 0 | 28 / 28 | 28 | clean |
| schedule | nofast | 1 | 78,092 / 78,092 | 0 | 0 | 0 | 1 (853 polls) | 0 | 0 | 0 | 27 / 27 | 27 | clean |
| schedule | nocheck | 1 | 114,386 / 114,386 | 0 | 0 | 0 | 1 (854 polls) | 0 | 0 | 0 | 27 / 27 | 27 | clean |
| schedule | built | 2 | 112,947 / 112,947 | 0 | 0 | 0 | 1 (862 polls) | 0 | 0 | 0 | 27 / 27 | 27 | clean |
| schedule | nofast | 2 | 75,831 / 75,831 | 0 | 0 | 0 | 1 (866 polls) | 0 | 0 | 0 | 29 / 29 | 29 | clean |
| schedule | nocheck | 2 | 112,911 / 112,911 | 0 | 0 | 0 | 1 (858 polls) | 0 | 0 | 0 | 27 / 27 | 27 | clean |
| schedule | built | 4 | 109,950 / 109,950 | 0 | 0 | 0 | 1 (864 polls) | 0 | 0 | 0 | 27 / 27 | 27 | clean |
| schedule | nofast | 4 | 74,182 / 74,182 | 0 | 0 | 0 | 1 (869 polls) | 0 | 0 | 0 | 28 / 28 | 28 | clean |
| schedule | nocheck | 4 | 111,600 / 111,600 | 0 | 0 | 0 | 1 (864 polls) | 0 | 0 | 0 | 30 / 30 | 30 | clean |
| schedule | built | 8 | 106,852 / 106,852 | 0 | 0 | 0 | 1 (870 polls) | 0 | 0 | 0 | 30 / 30 | 30 | clean |
| schedule | nofast | 8 | 72,779 / 72,779 | 0 | 0 | 0 | 1 (880 polls) | 0 | 0 | 0 | 30 / 30 | 30 | clean |
| schedule | nocheck | 8 | 112,035 / 112,035 | 0 | 0 | 0 | 1 (875 polls) | 0 | 0 | 0 | 30 / 30 | 30 | clean |

## Errors and lock waits

| policy | writer | N | count | error (row retried) |
|---|---|---|---|---|
| size | nocheck | 2 | 143 | HyperError: chunk <id> not registered (one active or duplicate id) |
| size | nocheck | 4 | 355 | HyperError: chunk <id> not registered (one active or duplicate id) |
| size | nocheck | 8 | 769 | HyperError: chunk <id> not registered (one active or duplicate id) |
| schedule | nocheck | 2 | 5 | HyperError: chunk <id> not registered (one active or duplicate id) |
| schedule | nocheck | 4 | 15 | HyperError: chunk <id> not registered (one active or duplicate id) |
| schedule | nocheck | 8 | 38 | HyperError: chunk <id> not registered (one active or duplicate id) |

No run raised `database is locked` (busy timeout 30 s). Lock waits show instead as time: the index-lock columns above, and the share of inserts that waited 1 ms or more before their body ran (SQLite's busy handler sleeps 1, 2, 5, 10, ... ms between tries, so any wait for a lock costs at least 1 ms).

## Diagnosis: where the index lock is held

Size policy, built writer, N = 8, one 2 s run with `open_chunk` replaced by a timed replica (same statements, same order). Sums over all processes; wall time 2.04 s, 17,158 rows, 75 rotations.

| step | time |
|---|---|
| open: PRAGMA auto_vacuum = INCREMENTAL | 2.51 s |
| open: PRAGMA journal_mode | 18.44 ms |
| open: connect | 32.35 ms |
| open: ensure_schema | 33.91 ms |
| opens, WAL sidecar present: 205 | 2.16 s (10.55 ms each) |
| opens, no WAL sidecar yet: 97 | 426.75 ms (4.40 ms each) |
| index lock wait, all processes | 9.62 s |
| index lock held, all processes | 1.44 s |
| adopting a chunk under the index lock | 1.43 s |

Probe: an auto-vacuum WAL file with one connection holding `BEGIN IMMEDIATE` and an uncommitted insert; each statement of `open_chunk` that touches the file, run on a second connection.

| statement on a second connection (busy timeout 0.2 s) | outcome |
|---|---|
| `PRAGMA auto_vacuum = INCREMENTAL` | `database is locked` after 251.59 ms |
| `PRAGMA journal_mode = WAL` | returned after 619 µs |
| `SELECT 1 FROM sqlite_schema WHERE type = 'table'` | returned after 283 µs |

## What this decides

**Decided.**

- **Rotation is correct under contention as built.** In all 3 repeats of every configuration of the built writer and the no-fast-path writer: every reported row was found exactly once; the catalog never showed more than one active chunk; the active spans never overlapped; every chunk file had a catalog row; the writers counted exactly one rotation per chunk after the first (no chunk was registered twice); every schedule chunk id was a minute floor; and `check()` was clean after `seal_due`.
- **The fast path (size policy)** keeps catalog re-reads to about one per rotation per writer (233 re-reads for 50,303 inserts at N = 8, against one per insert without it). It buys 11,182 against 9,720 rows/s at N = 1 (p50 78 µs against 92 µs), and 8,416 against 7,644 at N = 8. What it costs is one `PRAGMA data_version` per insert, already inside the built p50.
- **The fast path (schedule policy)** keeps catalog re-reads to about one per rotation per writer (157 re-reads for 106,852 inserts at N = 8, against one per insert without it). It buys 19,261 against 13,114 rows/s at N = 1 (p50 42 µs against 66 µs), and 16,645 against 12,027 at N = 8. What it costs is one `PRAGMA data_version` per insert, already inside the built p50.
- **The re-check under the lock (size policy)** fired 366 times at N = 8 (587 entries into `_rotate` for 221 rotations): each was a writer that found the chunk due, queued on the index lock behind another, and adopted the chunk that one made. Without it, the same configuration raised 769 `HyperError`s (its new active row refused by `INSERT OR IGNORE` against the one-active index or, for the schedule, the primary key), each a failed insert the caller had to retry; no row was lost or duplicated, because those constraints are the real backstop.
- **The re-check under the lock (schedule policy)** fired 53 times at N = 8 (83 entries into `_rotate` for 30 rotations): each was a writer that found the chunk due, queued on the index lock behind another, and adopted the chunk that one made. Without it, the same configuration raised 38 `HyperError`s (its new active row refused by `INSERT OR IGNORE` against the one-active index or, for the schedule, the primary key), each a failed insert the caller had to retry; no row was lost or duplicated, because those constraints are the real backstop.
- **What the re-check costs is where it opens the chunk.** `Writer._rotate` adopts the current active chunk (opening a connection to it when it changed) while it holds the index write lock. At N = 8, size policy, the index lock was held 4.45 s in total over 3 runs, 4.40 s of it adopting a chunk, while writers waited 31.46 s for it. The diagnosis below puts the time in `open_chunk`'s `PRAGMA auto_vacuum = INCREMENTAL`: on an existing auto-vacuum file it writes the header, so it needs the chunk's write lock and waits on the busy handler behind the inserters, all while the index lock is held, and every other due writer queues behind that. The `nocheck` writer, which adopts only after its commit, waited almost nothing for the index lock. Issuing that pragma only when the file is new, or adopting after the commit, would take the wait out of the lock; both are engine changes for a later pass, not made here. The re-check itself (two reads under the lock) is cheap.
- **Throughput does not scale with N, by design**: all writers share one chunk file and its write lock. Size policy, built: 11,182, 10,666, 9,227, 8,416 rows/s at N = 1, 2, 4, 8; schedule policy, built: 19,261, 18,703, 17,905, 16,645. The tail is set by SQLite's busy handler, which sleeps rather than queues: p99.9 and max grow with N while p50 stays flat. At N = 1 the inserts that waited 1 ms or more are the rotations themselves (creating a chunk file). The `nocheck` writer is faster at N = 8 under the size policy (10,537 against 8,416 rows/s) despite its retries, for the reason in the previous point; that gap is larger than the spread between repeats (at most 11% of the median in any configuration).

**Not decided.** One machine, one local disk, runs of 2 s, 3 repeats, one row per insert context (batching rows per context was not tried). The schedule runs rotate every 0.2 s of real time (a minute of injected clock), far more often than any real cron; the size runs rotate every few hundred rows. Network filesystems and more processes than cores were not tried. The engine change suggested above is not measured here.
