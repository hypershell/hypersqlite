# E1: predicate pushdown through DuckDB's sqlite extension

Recorded by `experiments/e1_pushdown.py` on 2026-12-11.

## Question

On a large chunk, does DuckDB's sqlite extension push WHERE predicates into the SQLite scan and let SQLite use the chunk's indexes (the primary-key index on `id`, an index on `status`)? How do DuckDB's two access paths compare with stdlib `sqlite3`, and how should a blob key be passed?

## Method

One 5,000,000-row task chunk (shared fixture: STRICT, ids from stdlib `uuid.uuid7()` as 16-byte blobs inserted in id order, an index on `status`, WAL mode, checkpointed; reused from the scratch fixtures). Five queries run through stdlib `sqlite3` (read-only URI), DuckDB `sqlite_scan(path, 'task')`, DuckDB `ATTACH … (TYPE sqlite, READ_ONLY)`, and `ATTACH` with `sqlite_enable_remote_pushdown = true` (a setting of this extension version, off by default). Each engine/query pair gets a fresh connection: "first" is the first execution on it (SQLite page cache and DuckDB state empty), "warm median" the median of 5 further runs (3 when the first run took over 1 s). The OS file cache was not dropped (that needs root), so "first" is process-cold, not disk-cold. Evidence comes from a separate, untimed run: the SQL DuckDB sent to SQLite (`SET sqlite_debug_show_queries = true`, printed to stderr and captured from a child process), the scan operator's filters and output rows from `EXPLAIN (ANALYZE, FORMAT json)`, and SQLite's `EXPLAIN QUERY PLAN`. DuckDB ran with 10 threads.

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

## Results: timings

| Query | Engine | First | Warm median | Warm runs |
|---|---|---|---|---|
| point lookup by id | sqlite3 | 244 µs | 4 µs | 5 |
| point lookup by id | DuckDB sqlite_scan | 1.12 s | 1.11 s | 3 |
| point lookup by id | DuckDB ATTACH | 1.12 s | 1.12 s | 3 |
| point lookup by id | DuckDB ATTACH, remote pushdown | 1.12 s | 1.12 s | 3 |
| id range, 1% of rows | sqlite3 | 5.13 ms | 4.00 ms | 5 |
| id range, 1% of rows | DuckDB sqlite_scan | 172.65 ms | 171.51 ms | 5 |
| id range, 1% of rows | DuckDB ATTACH | 172.10 ms | 170.96 ms | 5 |
| id range, 1% of rows | DuckDB ATTACH, remote pushdown | 171.12 ms | 170.96 ms | 5 |
| indexed status = 'queued' (2%) | sqlite3 | 82.65 ms | 79.54 ms | 5 |
| indexed status = 'queued' (2%) | DuckDB sqlite_scan | 173.15 ms | 170.10 ms | 5 |
| indexed status = 'queued' (2%) | DuckDB ATTACH | 78.40 ms | 79.02 ms | 5 |
| indexed status = 'queued' (2%) | DuckDB ATTACH, remote pushdown | 86.80 ms | 80.73 ms | 5 |
| unindexed host = 'node-0042' (0.1%) | sqlite3 | 249.77 ms | 247.13 ms | 5 |
| unindexed host = 'node-0042' (0.1%) | DuckDB sqlite_scan | 174.27 ms | 171.73 ms | 5 |
| unindexed host = 'node-0042' (0.1%) | DuckDB ATTACH | 160.15 ms | 163.36 ms | 5 |
| unindexed host = 'node-0042' (0.1%) | DuckDB ATTACH, remote pushdown | 253.79 ms | 247.33 ms | 5 |
| full count | sqlite3 | 15.59 ms | 14.15 ms | 5 |
| full count | DuckDB sqlite_scan | 165.71 ms | 160.51 ms | 5 |
| full count | DuckDB ATTACH | 160.23 ms | 160.25 ms | 5 |
| full count | DuckDB ATTACH, remote pushdown | 16.13 ms | 15.12 ms | 5 |

Result agreement with `sqlite3`:

| Query | Engines that differ |
|---|---|
| point lookup by id | all agree |
| id range, 1% of rows | all agree |
| indexed status = 'queued' (2%) | all agree |
| unindexed host = 'node-0042' (0.1%) | all agree |
| full count | all agree |

## Results: what reached SQLite

For `sqlite3` the "SQL sent" column is its query plan. For DuckDB it is the data query the extension prepared (metadata queries dropped; `?` there are the rowid bounds of each parallel range). "Rows out of scan" is what the SQLite scan operator handed to DuckDB.

| Query | Engine | SQL sent to SQLite / plan | DuckDB scan filters | Rows out of scan |
|---|---|---|---|---|
| point lookup by id | sqlite3 | SEARCH task USING INDEX sqlite_autoindex_task_1 (id=?) |  |  |
| point lookup by id | DuckDB sqlite_scan | SELECT "id", "status", "submitted", "exit_code", "duration", "host", "args" FROM "task" WHERE rowid BETWEEN ? AND ? | (none) | 5000000 |
| point lookup by id | DuckDB ATTACH | SELECT "id", "status", "submitted", "exit_code", "duration", "host", "args" FROM "task" WHERE rowid BETWEEN ? AND ? | (id = '\x01\xA2g\xEB\x0Aoq\xC8\xB1.\x8E\x08\x90($3'::BLOB) | 1 |
| point lookup by id | DuckDB ATTACH, remote pushdown | [Remote pushdown: expression not supported: $1] / SELECT "id", "status", "submitted", "exit_code", "duration", "host", "args" FROM "task" WHERE rowid BETWEEN ? AND ? | (id = '\x01\xA2g\xEB\x0Aoq\xC8\xB1.\x8E\x08\x90($3'::BLOB) | 1 |
| id range, 1% of rows | sqlite3 | SEARCH task USING INDEX sqlite_autoindex_task_1 (id>? AND id<?) |  |  |
| id range, 1% of rows | DuckDB sqlite_scan | SELECT "id", "submitted" FROM "task" WHERE rowid BETWEEN ? AND ? | (none) | 5000000 |
| id range, 1% of rows | DuckDB ATTACH | SELECT "id", "submitted" FROM "task" WHERE rowid BETWEEN ? AND ? | ((id >= '\x01\xA2g\xEA\xFAEs}\x83{\x88\xA7\xE2\xA5\xF2\xC6'::BLOB) AND (id <= '\x01\xA2g\xEA\xFBwv7\x87\x82FX1@\xCF\x05'::BLOB)) | 50000 |
| id range, 1% of rows | DuckDB ATTACH, remote pushdown | [Remote pushdown: expression not supported: $1] / SELECT "id", "submitted" FROM "task" WHERE rowid BETWEEN ? AND ? | ((id >= '\x01\xA2g\xEA\xFAEs}\x83{\x88\xA7\xE2\xA5\xF2\xC6'::BLOB) AND (id <= '\x01\xA2g\xEA\xFBwv7\x87\x82FX1@\xCF\x05'::BLOB)) | 50000 |
| indexed status = 'queued' (2%) | sqlite3 | SEARCH task USING INDEX task_status (status=?) |  |  |
| indexed status = 'queued' (2%) | DuckDB sqlite_scan | SELECT "status", "submitted" FROM "task" WHERE rowid BETWEEN ? AND ? | (none) | 5000000 |
| indexed status = 'queued' (2%) | DuckDB ATTACH | SELECT "status", "submitted" FROM "task" WHERE rowid BETWEEN ? AND ? AND "status" COLLATE BINARY = 'queued' | (status = 'queued') | 99411 |
| indexed status = 'queued' (2%) | DuckDB ATTACH, remote pushdown | SELECT count(*) AS "count_star()", max("submitted") AS "max(submitted)" FROM "task" WHERE ("status" = 'queued') | (none) | 1 |
| unindexed host = 'node-0042' (0.1%) | sqlite3 | SCAN task |  |  |
| unindexed host = 'node-0042' (0.1%) | DuckDB sqlite_scan | SELECT "host", "submitted" FROM "task" WHERE rowid BETWEEN ? AND ? | (none) | 5000000 |
| unindexed host = 'node-0042' (0.1%) | DuckDB ATTACH | SELECT "host", "submitted" FROM "task" WHERE rowid BETWEEN ? AND ? AND "host" COLLATE BINARY = 'node-0042' | (host = 'node-0042') | 4907 |
| unindexed host = 'node-0042' (0.1%) | DuckDB ATTACH, remote pushdown | SELECT count(*) AS "count_star()", max("submitted") AS "max(submitted)" FROM "task" WHERE ("host" = 'node-0042') | (none) | 1 |
| full count | sqlite3 | SCAN task USING COVERING INDEX task_status |  |  |
| full count | DuckDB sqlite_scan | SELECT "id" FROM "task" WHERE rowid BETWEEN ? AND ? | (none) | 5000000 |
| full count | DuckDB ATTACH | SELECT rowid FROM "task" WHERE rowid BETWEEN ? AND ? | (none) | 5000000 |
| full count | DuckDB ATTACH, remote pushdown | SELECT count(*) AS "count_star()" FROM "task" | (none) | 1 |

DuckDB ATTACH, point lookup, EXPLAIN ANALYZE:

```
╭─ Summary ──────────╮
│ Total Time: 0.224s │
╰────────────────────╯
╭─ Table Scan ────────────────────────────────────────────────╮
│ Table: task                                                 │
│ File:                                                       │
│ $SCRATCH/fixtures/task-5000000-status.db │
│ Projections: id, status, submitted, exit_code, duration,    │
│              host, args                                     │
│ Filters:                                                    │
│ id = '\x01\xA2g\xEB\x0Aoq\xC8\xB1.\x8E\x08\x90($3'::BLOB    │
│ 1 row                                                 2.14s │
╰─────────────────────────────────────────────────────────────╯
```

## Results: blob key forms in DuckDB

| Mode | Key form | Warm median | Correct row | SQL sent to SQLite |
|---|---|---|---|---|
| ATTACH | `id = ?` with Python `bytes` | 1.12 s | yes | SELECT "id", "status", "submitted", "exit_code", "duration", "host", "args" FROM "task" WHERE rowid BETWEEN ? AND ? |
| ATTACH | `id = from_hex(?)` with a hex `str` | 1.12 s | yes | SELECT "id", "status", "submitted", "exit_code", "duration", "host", "args" FROM "task" WHERE rowid BETWEEN ? AND ? |
| ATTACH | `id = from_hex('…')` literal | 1.12 s | yes | SELECT "id", "status", "submitted", "exit_code", "duration", "host", "args" FROM "task" WHERE rowid BETWEEN ? AND ? |
| ATTACH | `id = '\x…'::BLOB` literal | 1.12 s | yes | SELECT "id", "status", "submitted", "exit_code", "duration", "host", "args" FROM "task" WHERE rowid BETWEEN ? AND ? |
| remote pushdown | `id = ?` with Python `bytes` | 1.12 s | yes | [Remote pushdown: expression not supported: $1] / SELECT "id", "status", "submitted", "exit_code", "duration", "host", "args" FROM "task" WHERE rowid BETWEEN ? AND ? |
| remote pushdown | `id = from_hex(?)` with a hex `str` | 1.12 s | yes | [Remote pushdown: expression not supported: $1] / SELECT "id", "status", "submitted", "exit_code", "duration", "host", "args" FROM "task" WHERE rowid BETWEEN ? AND ? |
| remote pushdown | `id = from_hex('…')` literal | 1.11 s | yes | SELECT "id", "status", "submitted", "exit_code", "duration", "host", "args" FROM "task" WHERE rowid BETWEEN ? AND ? |
| remote pushdown | `id = '\x…'::BLOB` literal | 1.12 s | yes | SELECT "id", "status", "submitted", "exit_code", "duration", "host", "args" FROM "task" WHERE rowid BETWEEN ? AND ? |
| ATTACH | `sqlite_query('s', '… WHERE id = ?', params=row(?))` | error |  | InvalidInputException: Invalid Input Error: Invalid unicode (byte sequence mismatch) detected in value construction |
| ATTACH | `sqlite_query(…, params=row(?), column_types=[…])` | 830 µs | yes | SELECT * FROM task WHERE id = ? |

## What this decides

**Decided.**

- With this extension build, DuckDB never pushes a predicate on the `BLOB` id into SQLite,
  whatever form the key takes (Python `bytes` parameter, `from_hex`, escaped literal). The SQL it
  prepares is a bare `rowid BETWEEN ? AND ?` range scan; DuckDB filters afterwards. So a point
  lookup by id through DuckDB reads the whole chunk: about 1.1 s against about 4 µs for stdlib
  `sqlite3` on 5M rows. A 1% id range takes about 170 ms against 4 ms. Results are correct, only
  slow. **Id lookups and id ranges on SQLite chunks go through stdlib `sqlite3`, not DuckDB.**
  Pruning chunks by id must happen in `index.db`, before DuckDB is involved.
- `ATTACH … (TYPE sqlite, READ_ONLY)` pushes simple comparisons on text columns into SQLite (as
  `"col" COLLATE BINARY = 'v'` next to the rowid range), and SQLite then uses a matching index:
  `status = 'queued'` ran in about 79 ms through DuckDB and through `sqlite3` alike. `sqlite_scan`
  pushes nothing. **When DuckDB reads a SQLite chunk, use `ATTACH`, not `sqlite_scan`.**
- On unindexed filters and full scans, `ATTACH`'s parallel rowid ranges beat single-threaded
  `sqlite3` (about 160 ms against 247 ms for the 0.1% `host` filter). A bare `count(*)` loses to
  `sqlite3`, which counts from the small `status` index (14 ms against 160 ms).
- `sqlite_enable_remote_pushdown` sends the whole query to SQLite when it can (`count(*)` in 15 ms,
  `status` filter via the index). But any prepared parameter disables it (`Remote pushdown:
  expression not supported: $1`), blob literals don't go through either, and an unindexed filter
  runs single-threaded (247 ms). It is not a fix for keyed lookups.
- `sqlite_query('s', 'SELECT … WHERE id = ?', params=row(?), column_types=[…])` runs the SQL as
  written in the bundled SQLite and uses the primary-key index (under 1 ms). Without
  `column_types` it fails: the `BLOB` id is inferred as text (`Invalid unicode`). This is a
  workable escape hatch if a DuckDB-side query must do a keyed lookup. The SQL then runs in the
  bundled SQLite (3.38.1, see the environment table), so it cannot use newer functions such as
  `unhex`.

**Not decided.** Behaviour with a cold OS cache (not dropped here), on network filesystems, or
in later releases of the extension: re-run this script when the DuckDB pin moves. Parquet chunks
are E3's question.
