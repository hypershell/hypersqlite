# E3: uuid7 ordering across Python, SQLite, DuckDB and Parquet

Recorded by `experiments/e3_uuid_order.py` on 2026-12-11.

## Question

Do the ordering and the comparison of uuid7 ids agree across Python `bytes`, SQLite `BLOB`, DuckDB reading the SQLite blob through the sqlite extension (as `BLOB` and as `UUID`), and Parquet written by DuckDB with the id as `UUID` and read back? Are Parquet row-group statistics present on the id, and does DuckDB prune row groups on an id range?

## Method

A Hypothesis property test (`test_order_agrees`, run by `.venv/bin/pytest experiments/e3_uuid_order.py`) builds lists of uuid7s from random 48-bit timestamps (a few fixed values drawn often, so equal timestamps are common, plus 0 and the maximum) and random `rand_a`/`rand_b`, then checks every path below against Python `bytes` order, with Parquet row groups of 64 rows. The script runs the same check once on a large sample: 100,000 stdlib `uuid.uuid7()` values (all in the current millisecond range) and 100,000 constructed ones over 1,000 timestamps spread across the whole 48-bit range, so first bytes above 0x7F occur. Rows go into SQLite shuffled. Comparisons are 2,000+ random pairs (and equal pairs) evaluated as `<` and `=` in each engine, and 20 random `BETWEEN` ranges counted on each Parquet file. Parquet files are written by `COPY (SELECT … ORDER BY id) TO … (FORMAT parquet, ROW_GROUP_SIZE 2048)`; pruning evidence is `EXPLAIN (ANALYZE, FORMAT json)` on a range covering about 1% of the ids.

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

## Results: ordering

Property test: passed (100 Hypothesis examples, plus the stdlib layout check).

Large sample:

| Path | Same order as Python bytes | Rows |
|---|---|---|
| Python bytes | yes | 200000 |
| Python uuid.UUID | yes | 200000 |
| SQLite BLOB ORDER BY | yes | 200000 |
| DuckDB BLOB (via sqlite) | yes | 200000 |
| DuckDB id::UUID (via sqlite) | yes | 200000 |
| Parquet UUID, file order | yes | 200000 |
| Parquet UUID, ORDER BY | yes | 200000 |
| Parquet BLOB, file order | yes | 200000 |
| Parquet BLOB, ORDER BY | yes | 200000 |

## Results: comparisons

| Check | Agrees with Python |
|---|---|
| SQLite BLOB < and = | yes |
| DuckDB BLOB < and = | yes |
| DuckDB UUID < and = | yes |
| DuckDB id::UUID::BLOB = id | yes |
| Parquet UUID range count | yes |
| Parquet BLOB range count | yes |

## Results: SQLite BLOB to DuckDB UUID

| Expression | Result on 200,000 ids |
|---|---|
| `id::UUID` | ok |
| `CAST(id AS UUID)` | ok |
| `hex(id)::UUID` | ok |
| `id::VARCHAR::UUID` | error: Conversion Error: Could not convert string '\x01\xA2g\xF8\x7FyvA\xB1\x05\xA9\xC7\x8DZ\xC5\x80' to UUID |
| `?::BLOB::UUID` on a 15-byte blob | error: Conversion Error: Could not convert string '' to INT128 |
| `?::BLOB::UUID` on a 17-byte blob | error: Conversion Error: Could not convert string '' to INT128 |

## Results: Parquet types written by DuckDB

| File | Column | Physical type | Length | Converted type | Logical type |
|---|---|---|---|---|---|
| ids-uuid.parquet | id | FIXED_LEN_BYTE_ARRAY | 16 |  | UUIDType() |
| ids-blob.parquet | id | BYTE_ARRAY |  |  |  |

## Results: Parquet statistics

| File | Row groups | Rows per group | Groups with min/max | Groups ordered (min, max ascending; max ≤ next min) | First group min / max | Last group min / max |
|---|---|---|---|---|---|---|
| ids-uuid.parquet | 98 | 1344–2048 | 98/98 | yes | `00000000-0000-7007-afcd-1aa17aef9e71` / `01a267f8-7ee4-7454-9224-b42a5c048612` | `fcf78c77-e6e8-7828-a9f9-c8c7d74f33f6` / `ffffffff-ffff-7fe9-bc17-3881ad7736c4` |
| ids-blob.parquet | 98 | 1344–2048 | 98/98 | yes | `\x00\x00\x00\x00\x00\x00p\x07\xAF\xCD\x1A\xA1z\xEF\x9Eq` / `\x01\xA2g\xF8~\xE4tT\x92$\xB4*\x5C\x04\x86\x12` | `\xFC\xF7\x8Cw\xE6\xE8x(\xA9\xF9\xC8\xC7\xD7O3\xF6` / `\xFF\xFF\xFF\xFF\xFF\xFF\x7F\xE9\xBC\x178\x81\xADw6\xC4` |

## Results: row-group pruning on an id range

| File | Expected count | Count | Row groups scanned | Rows scanned | Scan filters |
|---|---|---|---|---|---|
| ids-uuid.parquet | 2,001 | 2,001 | 2 of 98 | 2,001 | ((id >= '01a267f8-7f7a-706a-8263-10d3259c4775'::UUID) AND (id <= '0547739b-9b28-7000-bf7c-9aea2d99921f'::UUID)) |
| ids-blob.parquet | 2,001 | 2,001 | 2 of 98 | 2,001 | ((id >= '\x01\xA2g\xF8\x7Fzpj\x82c\x10\xD3%\x9CGu'::BLOB) AND (id <= '\x05Gs\x9B\x9B(p\x00\xBF\|\x9A\xEA-\x99\x92\x1F'::BLOB)) |

```
╭─ Summary ───────────╮
│ Total Time: 0.0016s │
│ Data Read:  57.1 kB │
╰─────────────────────╯
╭─ Ungrouped Aggregate ─────────────────────────────────────────────────────────────────────────────────────────╮
│ Aggregates: count_star()                                                                                      │
│ 1 row                                                                                                     0µs │
╰───────────────────────────────────────────────────────┒┎──────────────────────────────────────────────────────╯
╭─ Table Scan ──────────────────────────────────────────┚┖──────────────────────────────────────────────────────╮
│ Function: READ_PARQUET                                                                                        │
│ Filters:                                                                                                      │
│ (id >= '01a267f8-7f7a-706a-8263-10d3259c4775'::UUID) AND (id <= '0547739b-9b28-7000-bf7c-9aea2d99921f'::UUID) │
│ Total Files Read: 1                                                                                           │
│ Filename(s):                                                                                                  │
│ $SCRATCH/e3/large/ids-uuid.parquet                                                         │
│ Row Groups Scanned: 2 / 98                                                                                    │
│ 2,001 rows                                                                                             10.0ms │
╰───────────────────────────────────────────────────────────────────────────────────────────────────────────────╯
```

## What this decides

**Decided.**

- uuid7 ordering agrees on every path tested. Python `bytes`, `uuid.UUID`, SQLite `BLOB`, DuckDB
  `BLOB` and `UUID` read through the sqlite extension, and Parquet stored as `UUID` or as `BLOB`
  all sort the same, and `<`, `=` and `BETWEEN` agree with Python. That held for 100 Hypothesis
  examples (many equal timestamps, plus the minimum and maximum timestamps) and for 200,000 ids
  including first bytes above 0x7F. DuckDB's `UUID` compares as unsigned bytes, unlike a naive
  signed 128-bit integer compare, so it is safe as the id type in Parquet.
- The cleanest correct conversion in DuckDB 2.0.1 is a plain cast, `id::UUID` (big-endian, 16
  bytes), with `id::UUID::BLOB` as its exact inverse. `hex(id)::UUID` also works; `id::VARCHAR::
  UUID` does not. A blob of the wrong length is rejected (with an unhelpful message about
  `INT128`), not silently padded.
- DuckDB writes `UUID` as Parquet `FIXED_LEN_BYTE_ARRAY(16)` with the `UUID` logical type. Every
  row group has min/max statistics, and they increase from group to group in a sorted file. A 1%
  id range read 2 of 98 row groups (2,001 rows), so **row-group pruning on the id works**. The
  same holds for a `BLOB` (`BYTE_ARRAY`) id. `UUID` is preferred: fixed width, self-describing,
  and readable as a uuid by other Parquet tools.
- `ROW_GROUP_SIZE` is a target, not exact: groups came out at 1,344 to 2,048 rows.

**No path where order or comparison differed was found.** **Not decided:** other Parquet readers
(this only tests DuckDB reading DuckDB's files), and ids that are not RFC 9562 uuid7s.
