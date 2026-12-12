# E2: a writer and a DuckDB scan on one WAL chunk

Recorded by `experiments/e2_concurrency.py` on 2026-12-11.

## Question

A WAL chunk has a stdlib `sqlite3` writer committing small transactions continuously in one
process, and a long DuckDB scan of the same file through the sqlite extension. What snapshot does
the scan see: one point in time, or rows from mid-scan? Does it block the writer or make it fail
(`SQLITE_BUSY`), and for how long? Does it hold back checkpoints? Then, with the stdlib writer and
the DuckDB reader in one process (two SQLite libraries, one POSIX lock table), can the lock hazard
be provoked: a lost lock, a deleted WAL, lost writes, corruption?

## Method

**Part A, separate processes.** A 1,000,000-row task chunk (copy of the shared fixture, WAL) gets
100 sentinel rows spread evenly by rowid (`host = 'sentinel'`, `exit_code = 0`). A writer process
commits transactions in a loop (`BEGIN IMMEDIATE`, set `exit_code = i` on all 100 sentinels,
append one row with `host = 'appended'` and `exit_code = i`, `COMMIT`, sleep 2 ms;
`synchronous=NORMAL`, `busy_timeout` 5 s, default autocheckpoint). A monitor process runs
`PRAGMA wal_checkpoint(PASSIVE)` every 50 ms with `busy_timeout` 0 and records the WAL file
size. After 1.0 s of writing, the main process (which has no stdlib connection to the chunk)
runs one DuckDB aggregate over the whole table: the min, max and distinct count of sentinel
`exit_code`, the count and max of appended rows, and a per-row string expression
(`sum(length(repeat(args, R)))`) that keeps the scan running for about 4 s (R was calibrated with
no writer: sqlite_scan, multithreaded: 308, sqlite_scan, single thread: 308, ATTACH READ_ONLY, multithreaded: 309, ATTACH READ_ONLY, single thread: 294). Writing continues 2.0 s after the scan. In a consistent snapshot at
transaction S, every sentinel reads S and exactly S appended rows are visible. Four readers:
`sqlite_scan` and `ATTACH … (TYPE sqlite, READ_ONLY)`, each with the default parallel scan and
with `sqlite_disable_multithreaded_scans = true`. Each starts from a fresh copy;
`PRAGMA integrity_check` runs afterwards in a fresh process.

**Part B, one process.** A 100,000-row chunk. B1: a stdlib connection A in the main process holds
a read transaction; a worker process inserts rows and tries `wal_checkpoint(TRUNCATE)` (which
must report busy while A reads); DuckDB in the main process opens the chunk, counts and closes it;
the worker tries `TRUNCATE` again; A reads again inside its transaction. B2: only the main process
has the chunk open; A (autocheckpoint off) commits rows to the WAL; DuckDB attaches, counts,
detaches; A commits more rows; a fresh process counts rows while A is still open and again after
A closes. B3: a stdlib writer thread (insert one row and update one row per transaction) and a
DuckDB loop alternating `sqlite_scan` and `ATTACH`/`DETACH`, both in the main process, for
15 s, with the PASSIVE checkpoint monitor in another process; then counts and
`integrity_check` in a fresh process.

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

## Results A: what snapshot the scan saw

Commits are writer transactions; a consistent snapshot has every sentinel and the appended-row count equal to one transaction number.

| Reader | Scan time | Commits at scan start–end | Sentinel values seen | Appended rows seen | One point in time | integrity_check after |
|---|---|---|---|---|---|---|
| sqlite_scan, multithreaded | 3.97 s | 212–1303 | 212–1286 (9 values) | 212 (max 212) | NO | ok |
| sqlite_scan, single thread | 4.05 s | 217–1326 | 217–1308 (9 values) | 217 (max 217) | NO | ok |
| ATTACH READ_ONLY, multithreaded | 4.00 s | 204–1089 | 205–1077 (9 values) | 204 (max 204) | NO | ok |
| ATTACH READ_ONLY, single thread | 3.93 s | 209–1291 | 209–209 (1 values) | 209 (max 209) | yes | ok |

## Results A: writer and checkpoints by phase

Commit latency is `BEGIN IMMEDIATE` to `COMMIT` returning (includes the writer's own automatic checkpoints). WAL frames is the `log` column of `PRAGMA wal_checkpoint(PASSIVE)` from the monitor process; "behind" is `log - checkpointed`.

| Reader | Phase | Commits | Rate | Median latency | p99 | Max | Errors | WAL file max | WAL frames | Max frames behind | PASSIVE busy |
|---|---|---|---|---|---|---|---|---|---|---|---|
| sqlite_scan, multithreaded | before scan | 212 | 196/s | 1.62 ms | 8.78 ms | 10.31 ms | 0 | 4.4 MiB | 0–1020 | 0 | 2/19 |
| sqlite_scan, multithreaded | during scan | 1092 | 275/s | 655 µs | 1.19 ms | 5.53 ms | 0 | 379.8 MiB | 1428–96671 | 13585 | 2/71 |
| sqlite_scan, multithreaded | after scan | 373 | 186/s | 1.93 ms | 9.65 ms | 11.02 ms | 0 | 383.1 MiB | 102–1025 | 0 | 8/34 |
| sqlite_scan, single thread | before scan | 217 | 201/s | 1.51 ms | 8.39 ms | 9.94 ms | 0 | 4.4 MiB | 0–1023 | 0 | 2/19 |
| sqlite_scan, single thread | during scan | 1110 | 274/s | 662 µs | 1.29 ms | 6.87 ms | 0 | 389.5 MiB | 306–97495 | 13995 | 1/72 |
| sqlite_scan, single thread | after scan | 382 | 191/s | 1.87 ms | 9.03 ms | 9.54 ms | 0 | 389.5 MiB | 0–1025 | 0 | 5/33 |
| ATTACH READ_ONLY, multithreaded | before scan | 204 | 190/s | 1.89 ms | 9.98 ms | 11.18 ms | 0 | 4.5 MiB | 0–1020 | 0 | 5/19 |
| ATTACH READ_ONLY, multithreaded | during scan | 886 | 221/s | 1.56 ms | 2.69 ms | 6.06 ms | 0 | 353.0 MiB | 1428–89829 | 89829 | 12/70 |
| ATTACH READ_ONLY, multithreaded | after scan | 377 | 187/s | 1.92 ms | 9.12 ms | 9.48 ms | 0 | 355.8 MiB | 102–1026 | 0 | 6/33 |
| ATTACH READ_ONLY, single thread | before scan | 209 | 192/s | 1.83 ms | 8.87 ms | 9.21 ms | 0 | 4.4 MiB | 0–918 | 0 | 2/19 |
| ATTACH READ_ONLY, single thread | during scan | 1083 | 276/s | 652 µs | 1.14 ms | 6.55 ms | 0 | 436.4 MiB | 2346–111079 | 110263 | 0/70 |
| ATTACH READ_ONLY, single thread | after scan | 370 | 184/s | 2.00 ms | 9.06 ms | 11.10 ms | 0 | 438.0 MiB | 107–1020 | 102 | 8/33 |

## Results B: two SQLite libraries in one process

**B1, read lock held by stdlib, DuckDB opens and closes the chunk (ATTACH)**

| Step | Observed |
|---|---|
| stdlib A: BEGIN; count rows (read transaction held) | 100000 |
| other process: insert 1,000 rows | 1000 |
| other process: wal_checkpoint(TRUNCATE) while A reads -> (busy, log, checkpointed) | (1, 36, 0) |
| WAL file | inode 373962803, 144.9 KiB |
| DuckDB in this process: ATTACH READ_ONLY, count, DETACH | 101000 |
| other process: wal_checkpoint(TRUNCATE) while A still reads | (0, 0, 0) |
| WAL file | inode 373962803, 0 B |
| stdlib A: count again in the same transaction | DatabaseError: database disk image is malformed |
| stdlib A: integrity_check in the same transaction | DatabaseError: database disk image is malformed |
| stdlib A: COMMIT (end the read transaction) | DatabaseError: database disk image is malformed |
| stdlib A: close | None |
| fresh process: integrity_check | ok |
| fresh process: rows | 101000 |

**B1, same with `sqlite_scan`**

| Step | Observed |
|---|---|
| stdlib A: BEGIN; count rows (read transaction held) | 100000 |
| other process: insert 1,000 rows | 1000 |
| other process: wal_checkpoint(TRUNCATE) while A reads -> (busy, log, checkpointed) | (1, 36, 0) |
| WAL file | inode 373962808, 144.9 KiB |
| DuckDB in this process: sqlite_scan count | 101000 |
| other process: wal_checkpoint(TRUNCATE) while A still reads | (0, 0, 0) |
| WAL file | inode 373962808, 0 B |
| stdlib A: count again in the same transaction | DatabaseError: database disk image is malformed |
| stdlib A: integrity_check in the same transaction | DatabaseError: database disk image is malformed |
| stdlib A: COMMIT (end the read transaction) | DatabaseError: database disk image is malformed |
| stdlib A: close | None |
| fresh process: integrity_check | ok |
| fresh process: rows | 101000 |

**B2, only this process has the chunk open; DuckDB ATTACH READ_ONLY**

| Step | WAL file / observed |
|---|---|
| stdlib A (autocheckpoint off): insert and commit 1,000 rows | None; WAL inode 373962813, 144.9 KiB |
| DuckDB in this process: ATTACH, READ_ONLY, count, DETACH | 101000; WAL inode 373962813, 144.9 KiB |
| stdlib A: insert and commit 1,000 more rows | None; WAL inode 373962813, 289.7 KiB |
| stdlib A: count in its own connection | 102000 |
| fresh process while A is still open: rows (expected 102000), integrity | 102000, ok |
| stdlib A: close | None; WAL absent |
| fresh process after A closed: rows (expected 102000), integrity | 102000, ok |

**B2, same with a read-write ATTACH**

| Step | WAL file / observed |
|---|---|
| stdlib A (autocheckpoint off): insert and commit 1,000 rows | None; WAL inode 373962818, 144.9 KiB |
| DuckDB in this process: ATTACH, count, DETACH | 101000; WAL absent |
| stdlib A: insert and commit 1,000 more rows | None; WAL absent |
| stdlib A: count in its own connection | 102000 |
| fresh process while A is still open: rows (expected 102000), integrity | 101000, ok |
| stdlib A: close | None; WAL absent |
| fresh process after A closed: rows (expected 102000), integrity | 102000, ok |

**B4, write lock held by stdlib, DuckDB opens and closes the chunk**

| Step | Observed |
|---|---|
| stdlib A: BEGIN IMMEDIATE; insert 1,000 rows (not committed) | ok |
| other process: insert 10 rows (busy_timeout 0) | error: OperationalError: database is locked |
| DuckDB in this process: ATTACH READ_ONLY, count, DETACH | 100000 |
| other process: insert 10 rows again | 10 |
| stdlib A: COMMIT | OperationalError: locking protocol |
| stdlib A: close | None |
| fresh process: integrity_check | ok |
| fresh process: rows (base 100,000; +1,000 from A; +10 per other insert that succeeded) | 100010 |

**B3, soak: stdlib writer thread and DuckDB scan loop in one process**

| Measure | Value |
|---|---|
| duration | 15 s |
| writer commits reported | 6935 |
| writer errors | 0 |
| DuckDB scans completed | 393 |
| DuckDB scan errors | 1 (first: Error: database disk image is malformed) |
| distinct WAL inodes seen by the writer | 1 |
| PASSIVE checkpoints from another process (busy / total) | 0/259 |
| fresh process: appended rows (expected = commits) | 6935 (max txn 6935) |
| fresh process: integrity_check | ok |

## What this decides

**Separate processes (part A).**

- **Snapshot.** Only `ATTACH … (TYPE sqlite, READ_ONLY)` with `sqlite_disable_multithreaded_scans
  = true` read one point in time: the snapshot at scan start. Every other reader mixed
  snapshots. With `sqlite_scan` (even with the single-thread setting) and with a multithreaded
  `ATTACH`, sentinels in different rowid ranges carried up to 9 different transaction numbers,
  spanning most of the writes made during the scan. Rows appended during the scan were never seen,
  because the rowid bounds are fixed when the query is bound, though sentinel updates made in the
  same transactions were. **A query that needs a consistent read of a live (unsealed) chunk must
  not go through DuckDB's default parallel scan.** Use stdlib `sqlite3` in one transaction, or
  `ATTACH` with multithreaded scans disabled. Sealed chunks, which no longer change, are not
  affected.
- **Blocking.** The scan never blocked the writer or made it fail: 0 errors, no `SQLITE_BUSY`, and
  a maximum commit latency of about 11 ms in every phase. The highest latencies were before and
  after the scan, when the writer's automatic checkpoints had work to do.
- **Checkpoints.** A long reader stops the WAL from being reset. The WAL file grew from 4 MiB to
  350–440 MiB during the 4 s scan (each transaction rewrites 100 scattered pages). With
  either `ATTACH` reader, checkpoints copied back almost nothing during the scan (frames behind
  close to all frames: some `ATTACH` connection holds its snapshot for the whole query). With
  `sqlite_scan`, the backlog stayed around 14k frames, but the file still grew.
  After the scan the WAL restarted (`log` back to about 1,000 frames), but
  **the file kept its peak size**. Rotation logic must not read WAL file size as data size, and
  a chunk that is read for a long time under heavy writes needs `journal_size_limit` or an
  explicit `TRUNCATE` checkpoint afterwards.

**One process (part B): the hazard is real.** Both SQLite libraries track POSIX locks
separately, and closing either library's descriptor drops the process's locks.

- B1: while stdlib held a read transaction, DuckDB opening and closing the chunk in the same
  process (`ATTACH`+`DETACH`, or `sqlite_scan`) dropped stdlib's read lock. Another process's
  `wal_checkpoint(TRUNCATE)` then succeeded, though it had reported busy a moment before. The
  stdlib connection's next read in the same transaction failed with `database disk image is
  malformed`. The file itself checked `ok` afterwards: the snapshot was destroyed, not the file.
- B4: while stdlib held the write lock (an open `BEGIN IMMEDIATE`), DuckDB opening and closing
  the chunk let another process take the write lock and commit. Stdlib's own `COMMIT` then failed
  with `locking protocol`, and its 1,000 rows were lost (reported as an error, not silently).
- B2: with only this process holding the chunk, a **read-write** `ATTACH` believed it was the
  last connection when it closed, checkpointed, and deleted the WAL under the live stdlib
  connection. Stdlib's next 1,000 committed rows went into the unlinked WAL and were invisible to
  other processes (101,000 rows seen instead of 102,000) until stdlib closed and checkpointed
  them back. A crash in that window would have lost committed writes. A `READ_ONLY` attach did not
  do this.
- B3: a 15 s soak (stdlib writer thread plus a DuckDB scan loop in the main process, with another
  process holding the chunk open) gave the writer no error, and all 6,935 commits were present and
  `integrity_check` was `ok` afterwards. But 1 of 394 DuckDB scans failed with `database disk
  image is malformed`: the same broken-snapshot symptom as B1, hit by chance. The targeted cases
  above fail every time; the soak shows they also happen without trying.

**Decided:** in one process, never let DuckDB's sqlite extension open a chunk file that a stdlib
connection in that process has open, or may open while DuckDB has it. Any design that reads live
chunks through DuckDB must do it from a separate process, or only touch chunks the stdlib side
has closed for good (sealed, converted). Writing into SQLite through DuckDB (E8's route back from
Parquet) must use a file no stdlib connection holds.

**Not decided:** whether a future extension build sharing the host's SQLite (or `sqlite_keep_
database_open`) changes any of this; behaviour on network filesystems.
