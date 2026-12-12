# E8: conversion between SQLite and Parquet chunks

Recorded by `experiments/e8_conversion.py` on 2026-12-11.

## Question

How long does it take, and how big is the result, to convert a sealed SQLite chunk to Parquet
through DuckDB (id as `UUID`, rows in id order), and to convert it back into a fresh STRICT SQLite
chunk with nothing lost? What DuckDB types does the sqlite extension infer from STRICT columns,
NULL-only columns and loosely declared non-STRICT columns, and where does it fail or change values?
How is one SQLite chunk and one Parquet chunk of the same table read as one relation when the
older chunk lacks a column?

## Method

Task chunks of 1,000,000, 5,000,000 rows (the shared fixture). Forward: `ATTACH … (TYPE sqlite, READ_ONLY)`
then `COPY (SELECT id::UUID AS id, … FROM s.task ORDER BY id) TO '….parquet' (FORMAT parquet,
COMPRESSION snappy|zstd)` with DuckDB's default row-group size. Back, from the zstd file, two
routes into a fresh chunk created by stdlib `sqlite3` with the STRICT DDL in WAL mode: DuckDB
`INSERT INTO d.task SELECT id::BLOB, … FROM read_parquet(…) ORDER BY id` into the attached SQLite
file, and DuckDB `fetchmany(100000)` batches inserted by stdlib `executemany` in one transaction.
The round trip is checked in stdlib `sqlite3`: equal row counts, every original row matched by id
with equal values and equal `typeof()` in every column, no unmatched row in the copy, and rowid
order equal to id order. Type inference: a STRICT table with
INTEGER, REAL, TEXT, BLOB and ANY columns (ANY holding mixed values) and NULL-only columns, and a
non-STRICT table with `DATETIME`, `VARCHAR(10)`, untyped, `INTEGER` holding text, `NUMERIC`,
`BOOLEAN`, `DECIMAL(10,2)` and `DOUBLE` columns holding mismatched values; each column is read on
its own through `ATTACH`, with default settings and with `sqlite_all_varchar = true`. Timings are
single runs with a warm OS cache.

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

## Results: conversion

| Rows | Step | Time | Output size | vs .db | Round-trip check |
|---|---|---|---|---|---|
| 1,000,000 | .db to .pq (snappy) | 248.98 ms | 29.9 MiB | 20% of 149.7 MiB |  |
| 1,000,000 | .db to .pq (zstd) | 129.02 ms | 20.3 MiB | 14% of 149.7 MiB |  |
| 1,000,000 | .pq to .db (DuckDB INSERT INTO attached SQLite) | 1.17 s | 149.7 MiB |  | equal: 1,000,000 rows, 0 missing, 0 extra, 0 out of order |
| 1,000,000 | .pq to .db (DuckDB fetch, stdlib executemany) | 2.00 s | 149.7 MiB |  | equal: 1,000,000 rows, 0 missing, 0 extra, 0 out of order |
| 5,000,000 | .db to .pq (snappy) | 1.13 s | 149.6 MiB | 20% of 754.6 MiB |  |
| 5,000,000 | .db to .pq (zstd) | 543.33 ms | 101.7 MiB | 13% of 754.6 MiB |  |
| 5,000,000 | .pq to .db (DuckDB INSERT INTO attached SQLite) | 6.01 s | 754.6 MiB |  | equal: 5,000,000 rows, 0 missing, 0 extra, 0 out of order |
| 5,000,000 | .pq to .db (DuckDB fetch, stdlib executemany) | 10.11 s | 754.6 MiB |  | equal: 5,000,000 rows, 0 missing, 0 extra, 0 out of order |

## Results: type inference (default settings)

| Column | Declared | SQLite storage classes by row | DuckDB type | Values DuckDB returned |
|---|---|---|---|---|
| strict_types.i | INTEGER | integer, integer, integer, null | BIGINT | 1, 2, 3, None |
| strict_types.r | REAL | real, real, real, null | DOUBLE | 1.5, 2.25, 0.0, None |
| strict_types.t | TEXT | text, text, text, null | VARCHAR | 'one', 'two', 'three', None |
| strict_types.b | BLOB | blob, blob, blob, null | BLOB | b'\x00\x01', b'\xff', b'', None |
| strict_types.a | ANY | integer, text, real, blob | VARCHAR | error: Mismatch Type Error: Invalid type in column "a": column was declared as text, found "7" of type "integer" instead. |
| strict_types.null_i | INTEGER | null, null, null, null | BIGINT | None, None, None, None |
| strict_types.null_t | TEXT | null, null, null, null | VARCHAR | None, None, None, None |
| strict_types.null_a | ANY | null, null, null, null | VARCHAR | None, None, None, None |
| loose.dt | DATETIME | text, text, integer, null | TIMESTAMP | datetime.datetime(2026, 1, 1, 12, 0), datetime.datetime(2026, 1, 2, 8, 30, 0, 123000), datetime.datetime(2026, 1, 1, 0, 0), None |
| loose.v10 | VARCHAR(10) | text, text, text, null | VARCHAR | 'short', 'longer than ten characters', 'x', None |
| loose.untyped | (none) | integer, text, real, blob | BLOB | b'1', b'text', b'2.5', b'\x00\xff' |
| loose.mixed_int | INTEGER | integer, text, real, null | BIGINT | error: Mismatch Type Error: Invalid type in column "mixed_int": column was declared as integer, found "abc" of type "text" instead. |
| loose.num | NUMERIC | integer, real, text, null | DOUBLE | error: Mismatch Type Error: Invalid type in column "num": expected float or integer, found "n/a" of type "text" instead. |
| loose.flag | BOOLEAN | integer, integer, text, null | BIGINT | error: Mismatch Type Error: Invalid type in column "flag": column was declared as integer, found "yes" of type "text" instead. |
| loose.dec | DECIMAL(10,2) | real, real, integer, null | DOUBLE | 1.25, 3.14, 7.0, None |
| loose.dbl | DOUBLE | real, real, text, null | DOUBLE | error: Mismatch Type Error: Invalid type in column "dbl": expected float or integer, found "three" of type "text" instead. |
| loose.all_null_untyped | (none) | null, null, null, null | BLOB | None, None, None, None |

## Results: type inference with sqlite_all_varchar = true

| Column | Declared | SQLite storage classes by row | DuckDB type | Values DuckDB returned |
|---|---|---|---|---|
| strict_types.i | INTEGER | integer, integer, integer, null | VARCHAR | '1', '2', '3', None |
| strict_types.r | REAL | real, real, real, null | VARCHAR | '1.5', '2.25', '0.0', None |
| strict_types.t | TEXT | text, text, text, null | VARCHAR | 'one', 'two', 'three', None |
| strict_types.b | BLOB | blob, blob, blob, null | VARCHAR | error: Invalid Input Error: Invalid unicode (byte sequence mismatch) detected in value construction |
| strict_types.a | ANY | integer, text, real, blob | VARCHAR | '7', 'text in ANY', '3.75', '\x01\x02' |
| strict_types.null_i | INTEGER | null, null, null, null | VARCHAR | None, None, None, None |
| strict_types.null_t | TEXT | null, null, null, null | VARCHAR | None, None, None, None |
| strict_types.null_a | ANY | null, null, null, null | VARCHAR | None, None, None, None |
| loose.dt | DATETIME | text, text, integer, null | VARCHAR | '2026-01-01 12:00:00', '2026-01-02T08:30:00.123', '1767225600', None |
| loose.v10 | VARCHAR(10) | text, text, text, null | VARCHAR | 'short', 'longer than ten characters', 'x', None |
| loose.untyped | (none) | integer, text, real, blob | VARCHAR | error: Invalid Input Error: Invalid unicode (byte sequence mismatch) detected in value construction |
| loose.mixed_int | INTEGER | integer, text, real, null | VARCHAR | '1', 'abc', '2.5', None |
| loose.num | NUMERIC | integer, real, text, null | VARCHAR | '10', '12.5', 'n/a', None |
| loose.flag | BOOLEAN | integer, integer, text, null | VARCHAR | '1', '0', 'yes', None |
| loose.dec | DECIMAL(10,2) | real, real, integer, null | VARCHAR | '1.25', '3.14', '7', None |
| loose.dbl | DOUBLE | real, real, text, null | VARCHAR | '1.0', '2.0', 'three', None |
| loose.all_null_untyped | (none) | null, null, null, null | VARCHAR | None, None, None, None |

## Results: one view over a Parquet chunk and a SQLite chunk

Older chunk as Parquet (100,000 rows, no `priority`), newer chunk as SQLite (50,000 rows, `priority INTEGER`). Types each side presents to DuckDB:

**Parquet**

| Column | DuckDB type |
|---|---|
| id | UUID |
| status | VARCHAR |
| submitted | VARCHAR |
| exit_code | BIGINT |
| duration | DOUBLE |
| host | VARCHAR |
| args | VARCHAR |

**SQLite (through the extension)**

| Column | DuckDB type |
|---|---|
| id | BLOB |
| status | VARCHAR |
| submitted | VARCHAR |
| exit_code | BIGINT |
| duration | DOUBLE |
| host | VARCHAR |
| args | VARCHAR |
| priority | BIGINT |

```sql
CREATE VIEW task_explicit AS
SELECT id, status, submitted, exit_code, duration, host, args, NULL::BIGINT AS priority
FROM read_parquet('$SCRATCH/e8/old.parquet')
UNION ALL
SELECT id::UUID AS id, status, submitted, exit_code, duration, host, args, priority
FROM c1.task
```

Result: 150,000 rows, 100,000 with `priority` NULL, 150,000 distinct ids, `id` is `UUID`. Schema: `id UUID`, `status VARCHAR`, `submitted VARCHAR`, `exit_code BIGINT`, `duration DOUBLE`, `host VARCHAR`, `args VARCHAR`, `priority BIGINT`.

```sql
CREATE VIEW task_by_name AS
SELECT * FROM read_parquet('$SCRATCH/e8/old.parquet')
UNION ALL BY NAME
SELECT * REPLACE (id::UUID AS id) FROM c1.task
```

Result: 150,000 rows, 100,000 with `priority` NULL, 150,000 distinct ids, `id` is `UUID`. Schema: `id UUID`, `status VARCHAR`, `submitted VARCHAR`, `exit_code BIGINT`, `duration DOUBLE`, `host VARCHAR`, `args VARCHAR`, `priority BIGINT`.

```sql
CREATE VIEW task_naive AS
SELECT * FROM read_parquet('$SCRATCH/e8/old.parquet')
UNION ALL BY NAME
SELECT * FROM c1.task
```

Result: 150,000 rows, 100,000 with `priority` NULL, 150,000 distinct ids, `id` is `UUID`. Schema: `id UUID`, `status VARCHAR`, `submitted VARCHAR`, `exit_code BIGINT`, `duration DOUBLE`, `host VARCHAR`, `args VARCHAR`, `priority BIGINT`.

An id range across both chunks (`50,101` rows):

| Scan | Filters | Rows out | Row groups |
|---|---|---|---|
| READ_PARQUET | (id >= '01a267fe-7d4c-704c-a2e8-9c2e30f7ef24'::UUID) | 50000 | 1 of 1 |
| SQLITE_SCAN | (none) | 50000 |  |

## What this decides

**Decided.**

- **Conversion to Parquet is cheap, and zstd beats snappy on both counts.** A 5M-row chunk
  (755 MiB) became 102 MiB of zstd Parquet (13%) in 0.54 s, against 150 MiB (20%) in 1.1 s with
  snappy. 1M rows scaled linearly.
- **Both routes back to a STRICT SQLite chunk are exact**: values, storage classes and id order.
  DuckDB inserting into the attached SQLite file took 6.0 s for 5M rows; DuckDB fetching and stdlib
  `executemany` took 10.1 s. The DuckDB route is faster. Per E2 it must target a file that no
  stdlib connection in the same process holds while DuckDB has it attached. A new file satisfies
  that if stdlib closes it after creating the table and opens it again only after `DETACH`.
- **Type inference.** STRICT columns with concrete types map cleanly: INTEGER→BIGINT,
  REAL→DOUBLE, TEXT→VARCHAR, BLOB→BLOB. NULL-only columns keep their declared type. STRICT `ANY`
  becomes VARCHAR, and the scan fails on the first non-text value (`Mismatch Type Error`). In
  non-STRICT tables, the declared type decides and any mismatched stored value fails the whole
  query (INTEGER holding `'abc'`, NUMERIC or DOUBLE holding text, BOOLEAN→BIGINT holding
  `'yes'`). Silent changes: an untyped column becomes BLOB, and numbers become their text bytes
  (`1` → `b'1'`). DATETIME becomes TIMESTAMP: text is parsed, integers are read as Unix seconds.
  `VARCHAR(10)` length is not enforced. DECIMAL(10,2) becomes DOUBLE. `sqlite_all_varchar` avoids
  the errors but fails on BLOBs (invalid unicode) and drops all types. **Chunks must be STRICT
  with concrete column types (no `ANY`), and the DuckDB-side types should come from the schema
  HyperSQLite records, not from the extension's inference.**
- **One view over both formats needs one cast.** Parquet presents `id` as UUID and SQLite as
  BLOB; every other column already agrees (BIGINT, DOUBLE, VARCHAR). The SQLite side needs
  `id::UUID`; the column the older chunk lacks needs `NULL::BIGINT AS priority`. `UNION ALL BY
  NAME` fills the missing column with NULL by itself, and in DuckDB 2.0.1 it even cast the BLOB id
  to UUID implicitly (the naive view gave 150,000 distinct UUID ids). Generating explicit casts
  from the recorded schema is still the safer choice than relying on implicit union casting.
- **An id range through the view is pruned only on the Parquet side.** The Parquet scan received
  the filter (its upper bound dropped as redundant given the file's statistics). The SQLite scan
  received none and returned all 50,000 rows, as in E1. Chunk selection by id must happen before
  the view is built (from the bounds in `index.db`).

**Not decided.** Row-group size, schema changes other than an added nullable column (type
changes, renames, drops), and storing `submitted` as a TIMESTAMP (kept as TEXT here).
