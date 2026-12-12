# E5: measuring chunk size

Recorded by `experiments/e5_size.py` on 2026-12-11.

## Question

Under a uuid7 append workload where every row is inserted and later updated three times, which
size measure tracks what a chunk really holds: `os.stat` of the main file, main plus WAL, the live
size `(page_count - freelist_count) * page_size`, or the size after `VACUUM`? What does `VACUUM`
cost (time, peak extra disk, WAL growth)? What does `auto_vacuum=INCREMENTAL` with
`PRAGMA incremental_vacuum` reclaim, and at what cost? Does live size predict post-VACUUM size
well enough to decide rotation on?

## Method

One chunk with the shared task schema, WAL mode, default page size (4096 bytes),
`synchronous` at its default. Workload step i inserts task i with a stdlib uuid7 id as `queued`
(no host, exit code or duration) and updates three older tasks by id: task i-100 becomes
`running` and gets a host, task i-1000 becomes `completed` (5% `failed`) with an exit code,
and task i-5000 gets its duration. Steps run 1,000 per transaction. At 100,000, 250,000, 500,000, 1,000,000, 2,000,000 rows
the script records the main file, main plus WAL, and the live size from the open connection, then
copies the file (main and WAL), checkpoints the copy with `TRUNCATE`, runs `VACUUM` on it and
checkpoints again, and on a second copy runs `VACUUM INTO` a new file. The same workload then runs
on a chunk created with `PRAGMA auto_vacuum=INCREMENTAL` before the table, to 100,000, 250,000, 500,000, 1,000,000 rows; at each
point a checkpointed copy runs `PRAGMA incremental_vacuum` (no limit) and is checkpointed again.
As an extra beyond the update-only workload, two copies of the final incremental chunk have rows
deleted (every tenth row by rowid; the oldest tenth by rowid), then run `incremental_vacuum`, to
show what that pragma does reclaim.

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

## Results: size measures as the chunk grows

Percentages are relative to the size after `VACUUM`.

| Rows | Main file | Main + WAL | Live size | Freelist pages | After VACUUM | Live vs VACUUM | Main vs VACUUM | Main+WAL vs VACUUM |
|---|---|---|---|---|---|---|---|---|
| 100,000 | 14.6 MiB | 19.0 MiB | 15.7 MiB | 0 | 14.6 MiB | +7.6% | +0.2% | +30.3% |
| 250,000 | 38.5 MiB | 42.8 MiB | 39.1 MiB | 0 | 36.5 MiB | +6.9% | +5.2% | +17.3% |
| 500,000 | 77.6 MiB | 82.0 MiB | 77.9 MiB | 0 | 73.1 MiB | +6.6% | +6.1% | +12.1% |
| 1,000,000 | 154.7 MiB | 159.1 MiB | 155.8 MiB | 0 | 146.3 MiB | +6.5% | +5.7% | +8.7% |
| 2,000,000 | 310.0 MiB | 314.4 MiB | 311.3 MiB | 0 | 292.7 MiB | +6.3% | +5.9% | +7.4% |

## Results: cost of VACUUM

Both run on a checkpointed copy. A thread polls the process's open files every 2 ms: "peak temp file" is the most bytes held by unlinked open files (SQLite's temporary database, created in the system temporary directory, not beside the chunk); "peak temp + WAL" adds the WAL at the same instant. The WAL column is its size right after `VACUUM`; the automatic checkpoint at `VACUUM`'s commit has already copied it into the main file, so the `TRUNCATE` checkpoint after it only truncates. For `VACUUM INTO` the extra disk is the output file (plus any temp file seen).

| Rows | File before | VACUUM | WAL after VACUUM | Checkpoint after | Peak temp file | Peak temp + WAL | VACUUM INTO | INTO file size | INTO peak extra disk |
|---|---|---|---|---|---|---|---|---|---|
| 100,000 | 15.7 MiB | 75.78 ms | 14.7 MiB | 202 µs | 13.3 MiB | 28.0 MiB | 32.50 ms | 14.6 MiB | 14.6 MiB |
| 250,000 | 39.1 MiB | 219.03 ms | 36.8 MiB | 285 µs | 36.2 MiB | 72.9 MiB | 99.25 ms | 36.5 MiB | 36.5 MiB |
| 500,000 | 77.9 MiB | 425.78 ms | 73.6 MiB | 647 µs | 71.5 MiB | 145.1 MiB | 159.20 ms | 73.1 MiB | 73.1 MiB |
| 1,000,000 | 155.8 MiB | 736.28 ms | 147.2 MiB | 1.08 ms | 144.6 MiB | 291.8 MiB | 319.63 ms | 146.3 MiB | 146.3 MiB |
| 2,000,000 | 311.3 MiB | 1.44 s | 294.4 MiB | 2.09 ms | 291.8 MiB | 586.2 MiB | 618.02 ms | 292.7 MiB | 292.7 MiB |

## Results: auto_vacuum=INCREMENTAL

| Rows | Main file | Live size | Freelist pages | incremental_vacuum | Pages freed | File after | After full VACUUM | Default-mode main file |
|---|---|---|---|---|---|---|---|---|
| 100,000 | 14.5 MiB | 15.7 MiB | 0 | 5 µs | 0 | 15.7 MiB | 14.6 MiB | 14.6 MiB |
| 250,000 | 38.4 MiB | 39.1 MiB | 0 | 5 µs | 0 | 39.1 MiB | 36.6 MiB | 38.5 MiB |
| 500,000 | 77.6 MiB | 78.0 MiB | 0 | 5 µs | 0 | 78.0 MiB | 73.2 MiB | 77.6 MiB |
| 1,000,000 | 154.7 MiB | 156.0 MiB | 0 | 4 µs | 0 | 156.0 MiB | 146.5 MiB | 154.7 MiB |

Extra: copies of the 1,000,000-row incremental chunk with rows deleted, then `incremental_vacuum`:

| Measure | every tenth row | oldest tenth |
|---|---|---|
| DELETE time | 480.39 ms | 85.18 ms |
| main file after DELETE (checkpointed) | 156.0 MiB | 156.0 MiB |
| freelist pages after DELETE | 1 | 4019 |
| incremental_vacuum time | 3.46 ms | 59.94 ms |
| WAL after incremental_vacuum | 4.1 KiB | 15.9 MiB |
| pages freed | 1 | 4024 |
| main file after incremental_vacuum | 156.0 MiB | 140.2 MiB |
| full VACUUM instead: size | 131.8 MiB | 131.9 MiB |
| full VACUUM instead: time | 673.64 ms | 671.09 ms |

Workload time:

| Mode | Rows | Workload time | Per step |
|---|---|---|---|
| default (auto_vacuum=NONE) | 2,000,000 | 22.35 s | 11.2 µs |
| auto_vacuum=INCREMENTAL | 1,000,000 | 11.02 s | 11.0 µs |

## What this decides

**Decided.**

- **Rotate on live size**, `(page_count - freelist_count) * page_size` read from the open
  connection (two pragmas, no I/O). Under this insert-then-update workload it ran a steady 6.3% to
  7.6% above the size after `VACUUM` from 100k to 2M rows, and the margin narrows as the chunk
  grows. The slack is internal fragmentation, rows growing in place after insert: the freelist
  stayed at 0 throughout. A rotation threshold aimed at the sealed size can apply a fixed factor
  of about 0.94. Main plus WAL overstated by up to 30% on small chunks (the WAL holds up to the
  1,000-page autocheckpoint threshold, and E2 shows it can reach hundreds of MiB behind a long
  reader and never shrink). The main file alone lags whatever is still in the WAL. **Do not rotate
  on `os.stat`.**
- **`VACUUM` in place costs about 0.7 s and about 2x the compacted size in extra disk per
  ~150 MiB chunk (1M rows)**, linear in size. It builds a temporary database (in the system
  temporary directory, not beside the chunk), then writes the whole result through the WAL. The
  WAL file stays at that size until truncated. The automatic checkpoint at `VACUUM`'s commit
  already copies the WAL back inside the `VACUUM` time; the `TRUNCATE` afterwards only shortens the
  file. **`VACUUM INTO` a new file was about 2.3x faster**, needed only the output file (no
  temporary database, no WAL growth) and produced the same size. If a chunk is compacted at seal,
  write a new file with `VACUUM INTO` and swap it in, which suits the one-file-per-chunk layout.
  The gain is about 6% here.
- **`auto_vacuum=INCREMENTAL` is not worth enabling for append-and-update chunks.** It cost
  nothing measurable (11.0 against 11.2 µs per step, same size), but there was nothing for
  `incremental_vacuum` to return: it only truncates whole free pages. With every tenth row deleted
  it freed 1 page. With the oldest tenth deleted (contiguous) it freed 4,024 pages (15.7 MiB) in
  60 ms, leaving 140 MiB against 132 MiB for a full `VACUUM`. It only matters if live chunks see
  range deletes, which dropping whole chunks avoids.

**Not decided.** Page sizes other than 4,096 bytes, workloads that delete inside live chunks, and
a cold OS cache.
