# E7: column bounds at seal

Recorded by `experiments/e7_bounds.py` on 2026-12-11.

## Question

When a chunk is sealed, `index.db` needs each stats column's min, max and NULL count. What does
it cost to compute them as separate `SELECT min(c)` / `SELECT max(c)` statements with an index on
each column, without indexes, or in one full scan computing every aggregate at once, for 1, 4 or
all columns and 100k, 1M and 5M rows? What do the indexes cost to build at seal, and how much do
they grow the chunk?

## Method

Task chunks of 100,000, 1,000,000, 5,000,000 rows (the shared fixture: STRICT, uuid7 blob primary key inserted in id
order, WAL, no secondary index). Stats sets: 1 column (`id`), 4 (`id`, `submitted`, `status`,
`exit_code`) and all 7. For each column, three separate statements: `SELECT min(c)`,
`SELECT max(c)`, `SELECT count(*) WHERE c IS NULL`, timed on their own (first run, then the median
of 3 warm runs). Then one statement per set computing `min`, `max` and `count(*) - count(c)` for
every column of the set in a single scan. Then one index per column is built (`id` already has
the primary-key index), each timed, with the main file size measured after a `TRUNCATE`
checkpoint, and the separate statements are timed again. The OS file cache is warm (the fixture
was just copied); the SQLite page cache is the default 2 MB, so a full scan of the larger chunks
reads through the OS cache.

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

## Results: per column

Warm medians of `min` / `max` / NULL count as separate statements. Index growth is the main-file growth after building that column's index and checkpointing.

| Rows | Column | No index: min / max / nulls | With index: min / max / nulls | Index build | Index growth |
|---|---|---|---|---|---|
| 100,000 | id | 3 µs / 3 µs / 2 µs | 2 µs / 2 µs / 2 µs | (primary key) |  |
| 100,000 | status | 4.43 ms / 4.34 ms / 4 µs | 2 µs / 2 µs / 2 µs | 26.26 ms | 1.7 MiB |
| 100,000 | submitted | 4.61 ms / 4.61 ms / 4 µs | 2 µs / 2 µs / 2 µs | 30.60 ms | 3.6 MiB |
| 100,000 | exit_code | 4.23 ms / 4.13 ms / 3.69 ms | 2 µs / 2 µs / 64 µs | 26.14 ms | 860.0 KiB |
| 100,000 | duration | 4.53 ms / 4.48 ms / 3.90 ms | 2 µs / 2 µs / 67 µs | 39.88 ms | 1.6 MiB |
| 100,000 | host | 4.63 ms / 4.56 ms / 3.94 ms | 3 µs / 2 µs / 28 µs | 37.10 ms | 1.7 MiB |
| 100,000 | args | 5.39 ms / 10.94 ms / 4 µs | 2 µs / 2 µs / 2 µs | 42.37 ms | 4.9 MiB |
| 1,000,000 | id | 2 µs / 2 µs / 2 µs | 2 µs / 2 µs / 2 µs | (primary key) |  |
| 1,000,000 | status | 48.35 ms / 47.98 ms / 7 µs | 2 µs / 2 µs / 2 µs | 270.61 ms | 16.9 MiB |
| 1,000,000 | submitted | 51.12 ms / 50.97 ms / 8 µs | 2 µs / 2 µs / 2 µs | 363.61 ms | 36.5 MiB |
| 1,000,000 | exit_code | 45.86 ms / 46.16 ms / 41.70 ms | 2 µs / 2 µs / 661 µs | 291.95 ms | 8.7 MiB |
| 1,000,000 | duration | 49.18 ms / 50.81 ms / 46.50 ms | 3 µs / 2 µs / 686 µs | 459.90 ms | 15.9 MiB |
| 1,000,000 | host | 51.86 ms / 51.45 ms / 44.06 ms | 3 µs / 2 µs / 274 µs | 502.49 ms | 17.0 MiB |
| 1,000,000 | args | 58.91 ms / 117.00 ms / 11 µs | 2 µs / 2 µs / 2 µs | 476.25 ms | 49.5 MiB |
| 5,000,000 | id | 3 µs / 3 µs / 2 µs | 2 µs / 2 µs / 2 µs | (primary key) |  |
| 5,000,000 | status | 251.19 ms / 252.55 ms / 10 µs | 2 µs / 2 µs / 2 µs | 1.55 s | 84.8 MiB |
| 5,000,000 | submitted | 266.52 ms / 262.69 ms / 17 µs | 2 µs / 2 µs / 2 µs | 2.00 s | 182.7 MiB |
| 5,000,000 | exit_code | 232.11 ms / 234.12 ms / 214.30 ms | 3 µs / 4 µs / 3.62 ms | 1.79 s | 43.4 MiB |
| 5,000,000 | duration | 259.91 ms / 259.33 ms / 235.06 ms | 3 µs / 4 µs / 3.75 ms | 2.62 s | 79.5 MiB |
| 5,000,000 | host | 267.42 ms / 268.86 ms / 230.80 ms | 3 µs / 2 µs / 1.37 ms | 2.33 s | 85.3 MiB |
| 5,000,000 | args | 297.61 ms / 588.43 ms / 15 µs | 2 µs / 2 µs / 2 µs | 2.32 s | 247.5 MiB |

## Results: per stats set

"Separate" sums the warm per-statement medians above (3 statements per column). "One scan" is a single `SELECT min(c), max(c), count(*) - count(c), …` over the set. "Indexed total" is building the set's indexes at seal plus the separate statements on them.

| Rows | Stats columns | Separate, no index | One scan (warm) | One scan (first) | Index build | Separate, indexed | Indexed total | Index growth |
|---|---|---|---|---|---|---|---|---|
| 100,000 | 1 (1) | 8 µs | 11.04 ms | 11.49 ms | 0 µs | 6 µs | 6 µs | 0 B (+0%) |
| 100,000 | 4 (4) | 30.06 ms | 25.93 ms | 25.94 ms | 83.00 ms | 87 µs | 83.09 ms | 6.1 MiB (+41%) |
| 100,000 | all (7) | 72.42 ms | 46.64 ms | 46.42 ms | 202.36 ms | 196 µs | 202.56 ms | 14.3 MiB (+96%) |
| 100,000 | file size | 14.9 MiB |  |  |  |  |  | all indexes: 29.3 MiB |
| 1,000,000 | 1 (1) | 7 µs | 114.36 ms | 114.09 ms | 0 µs | 7 µs | 7 µs | 0 B (+0%) |
| 1,000,000 | 4 (4) | 332.16 ms | 265.65 ms | 266.04 ms | 926.18 ms | 684 µs | 926.86 ms | 62.1 MiB (+41%) |
| 1,000,000 | all (7) | 801.94 ms | 468.47 ms | 468.45 ms | 2.36 s | 1.66 ms | 2.37 s | 144.5 MiB (+97%) |
| 1,000,000 | file size | 149.7 MiB |  |  |  |  |  | all indexes: 294.2 MiB |
| 5,000,000 | 1 (1) | 8 µs | 584.51 ms | 591.18 ms | 0 µs | 6 µs | 6 µs | 0 B (+0%) |
| 5,000,000 | 4 (4) | 1.71 s | 1.33 s | 1.33 s | 5.34 s | 3.65 ms | 5.34 s | 310.9 MiB (+41%) |
| 5,000,000 | all (7) | 4.12 s | 2.37 s | 2.36 s | 12.61 s | 8.79 ms | 12.61 s | 723.1 MiB (+96%) |
| 5,000,000 | file size | 754.6 MiB |  |  |  |  |  | all indexes: 1.4 GiB |

Agreement of the bounds:

| Rows | Columns that differ |
|---|---|
| 100,000 | all three methods agree |
| 1,000,000 | all three methods agree |
| 5,000,000 | all three methods agree |

## Results: query plans at 5,000,000 rows

| Column | min(), no index | min(), indexed | NULL count, indexed |
|---|---|---|---|
| id | SEARCH task USING COVERING INDEX sqlite_autoindex_task_1 | SEARCH task USING COVERING INDEX sqlite_autoindex_task_1 | SCAN task USING COVERING INDEX sqlite_autoindex_task_1 |
| status | SEARCH task | SEARCH task USING COVERING INDEX task_status | SCAN task USING COVERING INDEX task_status |
| submitted | SEARCH task | SEARCH task USING COVERING INDEX task_submitted | SCAN task USING COVERING INDEX task_submitted |
| exit_code | SEARCH task | SEARCH task USING COVERING INDEX task_exit_code | SEARCH task USING COVERING INDEX task_exit_code (exit_code=?) |
| duration | SEARCH task | SEARCH task USING COVERING INDEX task_duration | SEARCH task USING COVERING INDEX task_duration (duration=?) |
| host | SEARCH task | SEARCH task USING COVERING INDEX task_host | SEARCH task USING COVERING INDEX task_host (host=?) |
| args | SEARCH task | SEARCH task USING COVERING INDEX task_args | SCAN task USING COVERING INDEX task_args |
| one scan, all columns | SCAN task |  |  |

## What this decides

**Decided.**

- **Do not build per-column indexes to compute bounds at seal.** For all 7 columns at 5M rows,
  building the indexes took about 12.6 s and nearly doubled the chunk (+96%, 755 MiB to 1.4 GiB).
  Once they exist, the bounds queries take microseconds, but the build is about five times the
  cost of computing the same bounds in one scan (about 2.4 s). For 4 columns it is about four
  times: 5.3 s and +41% against 1.3 s.
- **Compute bounds in one full scan** that returns `min`, `max` and `count(*) - count(c)` for
  every stats column. It is cheaper than separate statements without indexes: for all columns,
  2.4 s against 4.1 s at 5M rows, because each separate `min` or `max` is its own full scan. The
  cost is linear in rows: about 0.47 µs per row for 7 columns and 0.27 µs per row for 4 at 1M and
  5M rows, so a sealed 5M-row chunk costs seconds, not minutes.
- **Take the id's bounds from the primary-key index** (`min(id)` and `max(id)` in a few µs at any
  size) and leave `id` out of the scan. For `id` alone, the one-scan method is the wrong choice
  (585 ms at 5M). Columns declared `NOT NULL` (and the STRICT primary key) need no NULL count:
  SQLite answers `IS NULL` on them in µs, and the schema says 0.
- All three methods returned identical bounds.

**Not decided.** Whether some column deserves an index for query reasons (E1: `ATTACH` does
push text equality into SQLite, and SQLite then uses a matching index); that is a separate cost
from bounds. Times assume a warm OS cache; a cold 750 MiB chunk adds its read time to the single
scan.
