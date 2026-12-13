# E22: the write grid and the transaction block

Recorded by `experiments/e22_write_grid.py` on 2026-12-13.

## Question

What do the bulk calls save over a loop of one-row calls? For 64 keys: `set_many` against 64
`set` calls, with the keys in the active chunk, in one sealed chunk and across two. What does a
`delete` in a sealed chunk cost against a `set` there, now that it recounts the chunk's rows?
And for ordinary tables, what does one `transaction()` block save over ten separate writes?

## Method

A store with three sealed chunks of n rows each, all with fresh Parquet replicas, an active
chunk of n rows, and an ordinary table of a hundred rows; n is 10,000, 100,000. Index and chunk files
are in WAL mode at SQLite's default `synchronous`.

- 64 keys: the same 64 keys each run, set to a new status value. The 64 calls and the one
  `set_many` alternate, 9 runs each, and the median is reported. "Two sealed chunks" is 32
  keys in each.
- One row: 200 `set` calls, then 200 `delete` calls, each on a different key in the
  same sealed chunk, timed one by one.
- Ordinary table: ten rows set to a new value, 200 times for each way.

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

## Results: 64 keys

| Rows a chunk | Keys in | 64 set calls | One set_many | A row | Saved |
|---|---|---|---|---|---|
| 10,000 | active chunk | 13.86 ms | 1.13 ms | 18 µs | 12.3× |
| 10,000 | one sealed chunk | 27.43 ms | 1.56 ms | 24 µs | 17.6× |
| 10,000 | two sealed chunks | 28.25 ms | 2.07 ms | 32 µs | 13.7× |
| 100,000 | active chunk | 12.46 ms | 1.13 ms | 18 µs | 11.1× |
| 100,000 | one sealed chunk | 24.78 ms | 1.42 ms | 22 µs | 17.4× |
| 100,000 | two sealed chunks | 24.20 ms | 1.88 ms | 29 µs | 12.9× |

## Results: one row in a sealed chunk

| Rows a chunk | Call | Median | p99 |
|---|---|---|---|
| 10,000 | set | 415 µs | 542 µs |
| 10,000 | delete | 444 µs | 574 µs |
| 100,000 | set | 406 µs | 637 µs |
| 100,000 | delete | 682 µs | 820 µs |

## Results: ten ordinary-table writes

| Rows a chunk | Way | Median | p99 |
|---|---|---|---|
| 10,000 | ten calls | 461 µs | 811 µs |
| 10,000 | one block of ten calls | 375 µs | 484 µs |
| 10,000 | one set_many | 88 µs | 130 µs |
| 100,000 | ten calls | 439 µs | 564 µs |
| 100,000 | one block of ten calls | 355 µs | 545 µs |
| 100,000 | one set_many | 90 µs | 121 µs |

## Reading

**Bulk calls save an order of magnitude, wherever the keys are.** One `set_many` over 64 keys
took 1.1 to 2.1 ms against 12 to 28 ms for 64 `set` calls: 11 to 18 times less. A row costs 18
µs in the active chunk, 22 to 24 µs in one sealed chunk and about 30 µs across two. A `set`
pays for one find, one transaction and, in a sealed chunk, one claim and release in index.db.
`set_many` pays for these once per chunk, so two sealed chunks cost about one more cycle (0.5
ms) than one. Chunk size barely matters: from 10,000 to 100,000 rows, the cost did not rise.

**A delete in a sealed chunk costs a recount.** At 10,000 rows a chunk, a `delete` costs 444
µs and a `set` 415 µs. At 100,000 rows, the delete costs 682 µs and the set 406 µs. The
difference is the `count(*)` that sets the tracking row's count of rows, about 2.8 ns a row,
and it runs under index.db's write lock, so other writers wait for it too. That is 0.3 ms at
100,000 rows, and it would be about 3 ms on a million-row chunk. Taking the deleted count from
the tracking row would be constant, but a crash between the chunk's commit and the release
would leave the count wrong, with nothing to correct it. The recount is always right, so it
stays.

**For ordinary tables, the block is for atomicity, not speed.** Ten `set` calls in one block
took 355 to 375 µs, against 439 to 461 µs as ten separate calls: about a fifth less. In WAL
mode a commit is cheap, and most of a call's cost is the call itself: finding the row, checking
the scope, and building the row that comes back. In a block, each call also runs in its own
savepoint, so that a failed call leaves nothing behind. One `set_many` over the same ten rows
took 88 to 90 µs, five times less than either.

**What to write.** Many keys to one model: `set_many` or `delete_many`. Writes that must land
together: a block. The block saves a little time, but what it is for is that its writes all
land or none do.
