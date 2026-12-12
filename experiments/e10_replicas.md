# E10: Parquet replicas: live refresh, parallel refresh, one view

Recorded by `experiments/e10_replicas.py` on 2026-12-12.

## Question

Every chunk keeps its .db; a Parquet replica beside it serves `.duckdb()`. How long does a
just-in-time refresh of an active 5M-row chunk take with a writer committing into it, by each route
(stdlib sqlite3 streaming rows into DuckDB, or DuckDB's sqlite extension in a process holding no
stdlib connection)? Is each replica one point in time, and what does the refresh cost the writer?
How does refreshing N chunks scale with worker processes? And a session over 50 replicas through
one view: what do opening it, a full aggregate, a selective query and an id window cost?

## Method

**A, live chunk.** A copy of the shared 5,000,000-row task fixture (STRICT, WAL) gets
100 sentinel rows spread evenly by rowid. A writer process commits in a loop
(`BEGIN IMMEDIATE`, set every sentinel's `exit_code` to i, append one row with `exit_code` i,
`COMMIT`, sleep 2 ms; `synchronous=NORMAL`). After 1 s the refresh runs; writing goes on 0.5 s after
it. A replica at transaction S has every sentinel at S and exactly S appended rows. Routes:
"stream", in the measuring process, opens the chunk `mode=ro` through stdlib sqlite3, reads it in
one `SELECT` with `fetchmany(65536)`, loads each batch into a DuckDB temporary table as one list per
column, then `COPY … ORDER BY id` to zstd Parquet (the mechanism of `write_parquet`); "extension"
starts a fresh interpreter that loads DuckDB's sqlite extension, `ATTACH … (TYPE sqlite,
READ_ONLY)` with `sqlite_disable_multithreaded_scans = true`, and `COPY (SELECT id::UUID AS id, …
FROM s.task ORDER BY id)`; its time includes interpreter start and loading the extension. A third
route with multithreaded scans on is a control for the check. "snapshot", in the measuring process,
copies the chunk with the stdlib backup API in one step (one read transaction) to a private file,
closes it, and lets DuckDB convert the copy with multithreaded scans: no stdlib connection holds
the copy while DuckDB has it open, so E2's one-process hazard does not arise. Each route runs
3 times on fresh copies. The stream route also runs once on a quiet copy, sorted and
unsorted.

**B, many chunks.** 16 copies of the 500,000-row fixture (sealed, no writer) are
refreshed by a spawn-mode process pool of each size, each worker's DuckDB limited to
cores ÷ processes threads: stream, extension with single-thread scans, and extension with
multithreaded scans (a sealed chunk does not change while it converts). The pool is warmed (every
worker imports DuckDB) before timing; the warm-up is reported apart.

**C, one view.** 50 replicas of consecutive rowid slices of the 5,000,000-row fixture,
each sorted by id and named `{uuid7}.v1.pq`. A session is one in-memory DuckDB connection with a
view named for the table, as one `read_parquet([…])` over the list or as a `UNION ALL` of one
`read_parquet` per file. Queries: an aggregate over every row grouped by status; a selective filter
on two non-key columns; an id window inside one chunk (the middle tenth of its ids); a point lookup
by id. The id window also runs on a session built only from the replica the index's bounds keep,
which is what pruning before the session does. First run and the median of five warm runs. The same
questions through stdlib sqlite3 on the one 5,000,000-row .db give the scale.

A follow-up profile of the stream route on 500,000 rows (not part of this script): `fetchall`
0.51 s, transposing to column lists 0.09 s, and DuckDB binding the seven lists 1.86 s (0.49 s for
the BLOB id alone); numpy, pandas, pyarrow and polars are absent. Writing CSV with `csv.writer`
took 0.82 s and DuckDB's `read_csv` 0.10 s.

## Environment

| Item | Value |
|---|---|
| CPU | Apple M2 Pro (10 cores) |
| OS | Darwin 27.2.0 (arm64) |
| Storage | internal SSD (APFS) |
| Python | 3.14.6 |
| SQLite (stdlib sqlite3) | 3.53.1 |
| DuckDB | 2.0.1 |
| DuckDB sqlite extension | ce0987fda4 |
| SQLite (bundled in the DuckDB sqlite extension) | 3.38.1 |

## Results A: refreshing a live 5M-row chunk

| Route | Result |
|---|---|
| stream (sqlite3 reads, DuckDB writes), this process | median 22.98 s over 3, 3 of 3 consistent |
| extension, single-thread scan, fresh subprocess | median 2.91 s over 3, 3 of 3 consistent |
| extension, multithreaded scan, fresh subprocess (control) | median 844.61 ms over 3, 0 of 3 consistent |
| snapshot (stdlib backup to a private file), then extension multithreaded, this process | median 1.75 s over 3, 3 of 3 consistent |

| Route | Rows in replica | Refresh time | of which reading or copying | Replica size | One point in time | Sentinels min–max (distinct), appended | Writer commits during | Commit median | Commit max | Writer errors | WAL after |
|---|---|---|---|---|---|---|---|---|---|---|---|
| stream (sqlite3 reads, DuckDB writes), this process | 5,000,195 | 22.83 s | 22.41 s | 101.7 MiB | yes | 195–195 (1), 195 | 6215 (272/s) | 618 µs | 18.81 ms | 0 | 2.4 GiB |
| extension, single-thread scan, fresh subprocess | 5,000,255 | 2.90 s |  | 101.7 MiB | yes | 255–255 (1), 255 | 761 (262/s) | 609 µs | 9.36 ms | 0 | 284.3 MiB |
| extension, multithreaded scan, fresh subprocess (control) | 5,000,235 | 822.96 ms |  | 101.7 MiB | NO | 236–285 (21), 235 | 169 (205/s) | 1.38 ms | 8.86 ms | 0 | 49.0 MiB |
| snapshot (stdlib backup to a private file), then extension multithreaded, this process | 5,000,190 | 1.73 s | 1.10 s | 101.7 MiB | yes | 190–190 (1), 190 | 394 (227/s) | 1.07 ms | 7.83 ms | 0 | 110.0 MiB |
| stream (sqlite3 reads, DuckDB writes), this process | 5,000,193 | 22.98 s | 22.59 s | 101.7 MiB | yes | 193–193 (1), 193 | 6249 (272/s) | 627 µs | 19.57 ms | 0 | 2.4 GiB |
| extension, single-thread scan, fresh subprocess | 5,000,265 | 2.93 s |  | 101.8 MiB | yes | 265–265 (1), 265 | 779 (266/s) | 601 µs | 8.94 ms | 0 | 291.9 MiB |
| extension, multithreaded scan, fresh subprocess (control) | 5,000,301 | 850.29 ms |  | 101.8 MiB | NO | 302–344 (19), 301 | 180 (212/s) | 1.11 ms | 8.80 ms | 0 | 50.6 MiB |
| snapshot (stdlib backup to a private file), then extension multithreaded, this process | 5,000,192 | 1.75 s | 1.12 s | 101.7 MiB | yes | 192–192 (1), 192 | 411 (235/s) | 853 µs | 9.30 ms | 0 | 120.5 MiB |
| stream (sqlite3 reads, DuckDB writes), this process | 5,000,205 | 23.10 s | 22.71 s | 101.7 MiB | yes | 205–205 (1), 205 | 6341 (275/s) | 616 µs | 21.50 ms | 0 | 2.5 GiB |
| extension, single-thread scan, fresh subprocess | 5,000,235 | 2.91 s |  | 101.7 MiB | yes | 235–235 (1), 235 | 774 (266/s) | 615 µs | 10.24 ms | 0 | 291.1 MiB |
| extension, multithreaded scan, fresh subprocess (control) | 5,000,251 | 844.61 ms |  | 101.8 MiB | NO | 251–292 (20), 251 | 165 (195/s) | 1.19 ms | 9.11 ms | 0 | 45.0 MiB |
| snapshot (stdlib backup to a private file), then extension multithreaded, this process | 5,000,190 | 1.77 s | 1.12 s | 101.7 MiB | yes | 190–190 (1), 190 | 398 (224/s) | 1.07 ms | 10.58 ms | 0 | 110.8 MiB |
| stream, quiet chunk, sorted | 5,000,000 | 22.93 s | 22.57 s | 101.7 MiB |  |  |  |  |  |  |  |
| stream, quiet chunk, unsorted (rowid order) | 5,000,000 | 23.03 s | 22.58 s | 101.7 MiB |  |  |  |  |  |  |  |

## Results B: many chunks in parallel

| Route | Processes | DuckDB threads each | Pool start (warm-up) | Wall for 16 chunks | Rows/s | Median per chunk | Speed-up vs 1 | Replica bytes |
|---|---|---|---|---|---|---|---|---|
| stream | 1 | 10 | 191.42 ms | 36.54 s | 218,949 | 2.28 s | 1.0× | 162.6 MiB |
| stream | 2 | 5 | 169.30 ms | 18.63 s | 429,339 | 2.31 s | 2.0× | 162.6 MiB |
| stream | 4 | 2 | 252.88 ms | 9.89 s | 809,064 | 2.46 s | 3.7× | 162.6 MiB |
| stream | 8 | 1 | 480.99 ms | 6.44 s | 1,241,390 | 3.14 s | 5.7× | 162.6 MiB |
| extension | 1 | 10 | 165.52 ms | 5.07 s | 1,577,983 | 313.86 ms | 1.0× | 162.6 MiB |
| extension | 2 | 5 | 182.87 ms | 2.94 s | 2,720,835 | 363.86 ms | 1.7× | 162.6 MiB |
| extension | 4 | 2 | 279.82 ms | 1.96 s | 4,087,343 | 473.79 ms | 2.6× | 162.6 MiB |
| extension | 8 | 1 | 489.37 ms | 1.48 s | 5,419,027 | 726.97 ms | 3.4× | 162.6 MiB |
| extension-multi | 1 | 10 | 163.01 ms | 2.05 s | 3,907,147 | 126.20 ms | 1.0× | 162.6 MiB |
| extension-multi | 2 | 5 | 168.79 ms | 1.30 s | 6,147,740 | 160.70 ms | 1.6× | 162.6 MiB |
| extension-multi | 4 | 2 | 253.89 ms | 1.27 s | 6,322,069 | 298.56 ms | 1.6× | 162.6 MiB |
| extension-multi | 8 | 1 | 483.40 ms | 1.42 s | 5,643,417 | 669.47 ms | 1.4× | 162.6 MiB |

## Results C: one session over many replicas

50 replicas of consecutive slices of one 5,000,000-row chunk, 100,000 rows each, 101.5 MiB in all (built in 25.95 s when not cached). The id window matched 10,001 rows.

| Relation | Query | First run | Warm median |
|---|---|---|---|
| all 50 replicas, list | open session, create view | 8.80 ms |  |
| all 50 replicas, list | full aggregate by status | 18.95 ms | 18.34 ms |
| all 50 replicas, list | selective: one host, failed | 13.17 ms | 13.02 ms |
| all 50 replicas, list | id window inside one chunk (Parquet stats prune) | 5.55 ms | 5.25 ms |
| all 50 replicas, list | point lookup by id | 4.63 ms | 4.45 ms |
| all 50 replicas, union | open session, create view | 12.80 ms |  |
| all 50 replicas, union | full aggregate by status | 23.00 ms | 23.59 ms |
| all 50 replicas, union | selective: one host, failed | 78.92 ms | 78.08 ms |
| all 50 replicas, union | id window inside one chunk (Parquet stats prune) | 9.35 ms | 9.94 ms |
| all 50 replicas, union | point lookup by id | 8.90 ms | 8.04 ms |
| 1 replica kept by the index | open session, create view | 7.31 ms |  |
| 1 replica kept by the index | id window inside one chunk | 2.95 ms | 2.79 ms |
| sqlite3, one .db (no indexes but the key) | full aggregate by status | 1.63 s | 1.64 s |
| sqlite3, one .db (no indexes but the key) | selective: one host, failed | 249.75 ms | 248.56 ms |
| sqlite3, one .db (no indexes but the key) | id window | 909 µs | 572 µs |
| sqlite3, one .db (no indexes but the key) | point lookup by id | 24 µs | 3 µs |

The view, as a session would create it:

```sql
CREATE VIEW task AS SELECT * FROM read_parquet(['…/0190….v1.pq', …])
```

## What this decides

**Decided.**

- **The conversion route is "snapshot": stdlib backup to a private file, then DuckDB's sqlite
  extension converts the copy in the same process.** On the live 5M-row chunk it took 1.75 s
  (1.1 s of it copying), consistent in 3 of 3 runs, and held the chunk's read snapshot only for the
  copy. The single-thread extension route took 2.91 s (consistent, but a subprocess each time and
  no parallel scan); streaming rows through Python took 22.98 s. The cost is shipping the sqlite
  extension (E9: it loads from a local directory with no network), and a transient copy the size
  of the .db. Streaming stays as the fallback when the extension cannot load, documented as about
  13 times slower.
- **Streaming is bound by DuckDB binding Python lists, not by SQLite.** About 0.5 µs per value
  (follow-up profile); the sort is free (sorted 22.93 s, unsorted 23.03 s). With no numpy or
  pyarrow there is no cheap columnar hand-over: CSV would bring 5M rows to roughly 14 s, with
  quoting and NULL fidelity to defend. Not worth it.
- **A long read on a live chunk costs the writer disk, not latency.** Commit latency stayed at a
  median of about 0.6 ms (max 22 ms) under every route. But a 23-second read snapshot kept the
  writer's checkpoints from resetting, and the WAL grew to 2.4 GiB; the 1.1-second backup left it
  at about 115 MiB. Whatever reads a live chunk for a replica should hold its snapshot briefly,
  which the backup does.
- **Every DuckDB read of a live .db must be single-threaded or a copy.** The multithreaded control
  mixed 19 to 21 transactions in every run (E2 again). The snapshot route sidesteps it: the copy
  does not change, so DuckDB may scan it in parallel.
- **Parallel refresh: one process with DuckDB's own threads is enough.** For sealed chunks (no
  writer), multithreaded extension conversion of 16 chunks (8M rows) took 2.05 s in one process
  and 1.27 s at best in four (1.6x); single-thread scans needed eight processes to reach 1.48 s.
  Streaming scaled almost linearly with processes (5.7x at 8) but stayed slowest (6.44 s). The
  library refreshes a plan's stale chunks in one process: backups in threads, conversions on
  DuckDB's pool. A pool of processes is not worth its start-up (0.2 to 0.5 s here).
- **A session over 50 replicas is cheap to open and fast for analytics.** Creating the view took
  9 ms; a full aggregate over 5M rows 18 ms (sqlite3 on one .db: 1.64 s); a selective filter on two
  non-key columns 13 ms (sqlite3: 249 ms). One `read_parquet([...])` over the file list beat a
  `UNION ALL` of per-file scans on every query (13 ms against 78 ms on the selective filter), so a
  view is one `read_parquet` over a list.
- **Pruning in the index first still pays.** An id window inside one chunk took 5.3 ms through all
  50 replicas (DuckDB reads every footer to prune by row-group stats) and 2.8 ms on the one replica
  the index's bounds keep.
- **Lookups stay on plans.** A point lookup by id took 4.5 ms through the 50-replica view against
  3 µs through sqlite3; an id window 5.3 ms against 0.6 ms. `.duckdb()` is for analytics;
  history's lookups go through plans and the .db.

**Not decided.** Whether stdlib's backup releases the GIL enough to copy several chunks in parallel
threads (not measured); row-group size for replicas; a refresh on network storage (local SSD only
here); the version check that discards a replica of a sealed chunk written during its conversion
(phase 3).
