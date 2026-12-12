# E6: maintaining stats on sealed chunks

Recorded by `experiments/e6_stats.py` on 2026-12-11.

## Question

A sealed chunk's bounds must keep covering its rows when rows are updated later. The engine keeps
them with triggers that widen a `_bounds` table inside each write, plus a dirty count in the
catalog for the duration of a write context. The alternative: no triggers, and on leaving the
write context recompute the touched columns' bounds and copy them. What does each cost per
update, and does the dirty protocol keep planning correct when a writer is killed?

## Method

**Part A.** A site with one sealed chunk of 100,000 and 1,000,000 task rows (the shared fixture's schema and
invented rows, inserted through `writer().insert()` in batches of 100,000, rotated, then sealed
by `seal_due`; stats on `status`, `exit_code`, `duration` and the key). For each method, a fresh
copy of the site; updates by primary key on random ids of the chunk, in contexts of 1, 100 and
10,000 updates (`executemany` inside one context), touching 1 stats column (`exit_code`) or 3
(`exit_code`, `duration`, `status`). New values stay in the existing ranges. The grid of
configurations runs 3 times on the same copy, in alternating order (forward, reverse,
...); in each pass a configuration runs contexts until it has spent 1 s in them (at
least 3, at most 500 / 100 / 5 contexts for 1 / 100 / 10,000 updates). Throughput is updates
divided by the time inside the contexts; the tables give the median of the passes and their
range. The OS file cache is warm (the site was just copied); the SQLite page cache is the default.

- **triggers**: the engine as built, `site.write_chunk(table, chunk)`.
- **recompute**: triggers dropped from the copy; a `Site` subclass replaces `_dirty_cycle` so that
  on exit it runs, under the index write lock, separate `min`, `max` and `count(*) WHERE c IS
  NULL` queries for each touched column and copies them with `dirty - 1`. Everything else in
  `write_chunk` is the engine's.
- **recompute+idx**: the same, after `CREATE INDEX` on each of the three stats columns.
- **dirty only**: the same cycle with no bounds work at all, to separate the protocol's cost.
- **plain+open**: triggers dropped, no catalog; each context opens the chunk with the engine's
  `open_chunk` (as `write_chunk` does), `BEGIN IMMEDIATE`, updates, `COMMIT`, close.
- **plain**: the floor; triggers dropped, one persistent connection, `BEGIN IMMEDIATE`,
  updates, `COMMIT`; no catalog.

**Part B.** On a copy of a 100,000-row sealed site per case, a spawned child opens its own
`Site` and runs `write_chunk` that sets `exit_code` to 1000 and above on 50 rows (no
fixture row has an exit code above 255). The child signals the parent at one point and sleeps;
the parent sends SIGKILL. Points: inside the context before any write (after dirty + 1, chunk
`BEGIN IMMEDIATE` held); after the updates but before the chunk commits; after the chunk commits
but before the bounds copy (the child's `read_bounds` in `hypersqlite.site` is replaced by one
that signals and sleeps, so the kill lands inside the index transaction that would copy bounds
and decrement dirty; that copy and the decrement are one transaction, so there is no later
point to kill at). Then: the dirty count, whether `plan(exit_code >= 1000)` keeps the chunk,
`check()`, `check(repair=True)`, `check()` again, the catalog and `_bounds` against exact
bounds, the plan again, and one more write context.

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

## Results: updates per second, median of passes (min-max)

| rows | stats cols touched | updates/context | triggers | recompute | recompute+idx | dirty only | plain+open | plain | plain / triggers |
|---|---|---|---|---|---|---|---|---|---|
| 100,000 | 1 | 1 | 1,248 (1,171-1,260) | 61 (61-74) | 1,212 (1,070-1,225) | 1,374 (1,297-1,388) | 1,577 (1,547-1,591) | 19,960 (19,065-27,135) | 16.00x |
| 100,000 | 1 | 100 | 27,507 (26,684-28,060) | 5,134 (5,098-6,104) | 16,345 (16,030-19,706) | 28,379 (27,491-28,740) | 30,069 (29,378-30,241) | 62,690 (61,030-62,738) | 2.28x |
| 100,000 | 1 | 10,000 | 104,837 (88,258-105,558) | 100,851 (100,824-101,404) | 91,079 (90,378-91,358) | 118,896 (118,566-120,535) | 120,066 (119,280-120,231) | 127,831 (126,693-128,659) | 1.22x |
| 100,000 | 3 | 1 | 1,190 (1,180-1,196) | 25 (25-25) | 1,016 (916-1,028) | 1,371 (1,365-1,380) | 1,577 (1,559-1,578) | 25,944 (25,613-26,907) | 21.80x |
| 100,000 | 3 | 100 | 26,536 (26,453-26,610) | 2,263 (2,243-2,297) | 8,354 (8,325-8,355) | 28,893 (28,710-28,931) | 29,759 (29,670-29,842) | 60,818 (57,787-62,257) | 2.29x |
| 100,000 | 3 | 10,000 | 94,589 (94,513-95,164) | 80,238 (79,976-81,203) | 43,063 (42,913-43,126) | 117,625 (116,977-119,027) | 118,079 (117,732-118,928) | 127,272 (120,758-128,005) | 1.35x |
| 1,000,000 | 1 | 1 | 1,220 (1,147-1,229) | 7 (7-7) | 682 (633-684) | 1,312 (1,305-1,333) | 1,517 (1,501-1,537) | 18,414 (14,546-27,519) | 15.09x |
| 1,000,000 | 1 | 100 | 25,204 (25,086-25,765) | 691 (681-712) | 10,812 (10,731-12,352) | 26,095 (25,458-26,884) | 27,175 (25,725-28,006) | 35,617 (34,559-36,195) | 1.41x |
| 1,000,000 | 1 | 10,000 | 44,005 (39,296-44,278) | 28,132 (27,834-28,310) | 32,826 (32,115-34,548) | 47,136 (46,409-47,281) | 46,074 (45,370-47,167) | 50,887 (50,884-52,145) | 1.16x |
| 1,000,000 | 3 | 1 | 1,209 (1,176-1,226) | 3 (3-3) | 427 (396-443) | 1,321 (1,304-1,345) | 1,556 (1,514-1,556) | 26,390 (26,317-26,783) | 21.83x |
| 1,000,000 | 3 | 100 | 24,724 (24,639-24,764) | 258 (256-263) | 4,813 (4,673-4,940) | 26,514 (26,485-26,537) | 27,165 (27,127-27,427) | 35,685 (35,562-35,942) | 1.44x |
| 1,000,000 | 3 | 10,000 | 42,639 (42,085-42,752) | 16,950 (16,617-16,967) | 18,602 (18,350-18,785) | 46,538 (45,930-46,563) | 47,268 (46,273-47,381) | 51,820 (51,117-51,894) | 1.22x |

## Results: median time per context (contexts run), index lock hold on exit

| rows | cols | updates/context | triggers | recompute | recompute+idx | dirty only | plain+open | plain | index lock held on exit: recompute | recompute+idx |
|---|---|---|---|---|---|---|---|---|---|---|
| 100,000 | 1 | 1 | 795 µs (1500) | 16.27 ms (198) | 816 µs (1500) | 719 µs (1500) | 628 µs (1500) | 35 µs (1500) | 15.11 ms | 69 µs |
| 100,000 | 1 | 100 | 3.62 ms (300) | 19.23 ms (166) | 6.06 ms (300) | 3.48 ms (300) | 3.32 ms (300) | 907 µs (300) | 14.85 ms | 76 µs |
| 100,000 | 1 | 10,000 | 94.86 ms (15) | 98.61 ms (15) | 110.05 ms (15) | 83.62 ms (15) | 83.17 ms (15) | 78.23 ms (15) | 15.33 ms | 132 µs |
| 100,000 | 3 | 1 | 835 µs (1500) | 40.05 ms (75) | 973 µs (1500) | 719 µs (1500) | 629 µs (1500) | 37 µs (1500) | 38.92 ms | 128 µs |
| 100,000 | 3 | 100 | 3.74 ms (300) | 43.72 ms (69) | 11.90 ms (252) | 3.43 ms (300) | 3.32 ms (300) | 924 µs (300) | 39.10 ms | 142 µs |
| 100,000 | 3 | 10,000 | 104.40 ms (15) | 123.39 ms (15) | 232.15 ms (15) | 84.54 ms (15) | 84.34 ms (15) | 78.88 ms (15) | 39.45 ms | 228 µs |
| 1,000,000 | 1 | 1 | 807 µs (1500) | 141.54 ms (23) | 1.46 ms (1500) | 748 µs (1500) | 652 µs (1500) | 35 µs (1500) | 140.12 ms | 680 µs |
| 1,000,000 | 1 | 100 | 3.95 ms (300) | 144.39 ms (22) | 9.20 ms (300) | 3.79 ms (300) | 3.66 ms (300) | 952 µs (300) | 139.21 ms | 680 µs |
| 1,000,000 | 1 | 10,000 | 224.82 ms (14) | 355.46 ms (9) | 304.07 ms (12) | 211.25 ms (15) | 217.00 ms (15) | 192.69 ms (15) | 141.92 ms | 814 µs |
| 1,000,000 | 3 | 1 | 817 µs (1500) | 383.87 ms (9) | 2.32 ms (1266) | 747 µs (1500) | 637 µs (1500) | 36 µs (1500) | 382.44 ms | 1.42 ms |
| 1,000,000 | 3 | 100 | 4.03 ms (300) | 387.37 ms (9) | 20.84 ms (146) | 3.75 ms (300) | 3.66 ms (300) | 954 µs (300) | 381.21 ms | 1.42 ms |
| 1,000,000 | 3 | 10,000 | 235.16 ms (15) | 589.71 ms (9) | 537.82 ms (9) | 214.37 ms (15) | 210.94 ms (15) | 192.44 ms (15) | 380.37 ms | 1.64 ms |

## State after each run

| rows | method | after the run |
|---|---|---|
| 100,000 | triggers | check() clean, dirty = 0, catalog bounds wider than the rows (covering) |
| 100,000 | recompute | check() clean, dirty = 0, catalog bounds exact |
| 100,000 | recompute+idx | check() clean, dirty = 0, catalog bounds exact; building 3 indexes took 96.55 ms and grew the file by 4.1 MiB |
| 100,000 | dirty only | check() clean, dirty = 0, catalog bounds wider than the rows (covering) |
| 100,000 | plain+open | no catalog (plain chunk) |
| 100,000 | plain | no catalog (plain chunk) |
| 1,000,000 | triggers | check() clean, dirty = 0, catalog bounds wider than the rows (covering) |
| 1,000,000 | recompute | check() clean, dirty = 0, catalog bounds exact |
| 1,000,000 | recompute+idx | check() clean, dirty = 0, catalog bounds exact; building 3 indexes took 1.04 s and grew the file by 41.5 MiB |
| 1,000,000 | dirty only | check() clean, dirty = 0, catalog bounds wider than the rows (covering) |
| 1,000,000 | plain+open | no catalog (plain chunk) |
| 1,000,000 | plain | no catalog (plain chunk) |

## Where the per-context cost goes

Median of 300 contexts on a 100,000-row chunk with no triggers and no catalog: `open_chunk`, `BEGIN IMMEDIATE`, one update by rowid, `COMMIT`, close.

|  | open_chunk | write + commit | close |
|---|---|---|---|
| no other connection to the chunk | 456 µs | 50 µs | 177 µs |
| another connection holds the chunk open | 194 µs | 12 µs | 17 µs |

## Crash tests

| killed | exit code | rows with exit_code >= 1000 committed | dirty | exit_code max: catalog / chunk _bounds | plan(exit_code >= 1000) | check() before | repaired | check() after | dirty after | bounds after (catalog and _bounds) | exit_code max after | plan after repair | next write ok |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| after dirty + 1 | -9 | 0 | 1 | 255 / 255 | kept | dirty 1, bad bounds none | yes | clean | 0 | exact | 255 | pruned | yes |
| mid-write, before chunk commit | -9 | 0 | 1 | 255 / 255 | kept | dirty 1, bad bounds none | yes | clean | 0 | exact | 255 | pruned | yes |
| after chunk commit | -9 | 50 | 1 | 255 / 1049 | kept | dirty 1, bad bounds values [0, 1049] outside [0, 255] | yes | clean | 0 | exact | 1049 | kept | yes |

## What this decides

**Decided.**

At 1,000,000 rows (updates per second; the full tables are above):

- **Triggers cost little against the floor once a context does real work.** With 10,000 updates per context the triggers ran at 44,005 (1 column) and 42,639 (3 columns) against a plain chunk with no stats at 50,887 and 51,820, and the dirty cycle with no bounds work at 47,136 and 46,538.
- **With one update per context the triggers are not the cost:** 1,220 with triggers (820 µs a context), 1,312 for the dirty cycle alone (762 µs), 1,517 for a plain write that opens and closes the chunk with `open_chunk` (659 µs), 18,414 on a persistent connection (54 µs); 1 column. Most of a small context is opening and closing the chunk connection; the two index transactions of the dirty cycle and the triggers each add far less. The probe above shows open and close are cheaper when another connection holds the file open, consistent with SQLite checkpointing and removing the WAL when the last connection closes and setting it up on the next open.
- **Recompute on exit without indexes loses at every batch size at 1,000,000 rows:** 7 / 691 / 28,132 for 1 column at 1 / 100 / 10,000 updates per context, against 1,220 / 25,204 / 44,005 with triggers (at 100,000 rows and 10,000 updates per context the two are level, 100,851 against 104,837); each exit is full scans of the chunk, and it holds the index write lock for them (median 140.12 ms for 1 column, 382.44 ms for 3), stalling every rotation and every other dirty cycle in the site meanwhile.
- **Recompute with indexes on the stats columns** ran at 682 / 10,812 / 32,826 (1 column) and held the index lock for 680 µs to 1.42 ms, but needs three extra indexes per chunk (1.04 s to build, +41.5 MiB on disk at this size) that every insert and update must also maintain. Its one advantage is exact (shrinking) bounds; triggers only widen.
- **Keep the triggers.** The crash tests passed at every kill point: the chunk stayed dirty (dirty = 1) and was kept by a plan whose predicate matches only the updated rows, whether or not those rows had committed; `check(repair=True)` then left `check()` clean, dirty = 0, catalog and `_bounds` equal to exact bounds, the plan pruning the chunk only when the rows had rolled back, and the next write context working.

**Not decided.** 3 passes on one machine and one local disk, warm OS cache, a 1 s budget per configuration and pass (the context counts are in the second table); the plain floor at 1 update per context varies most between passes (see its range), the engine rows little. Updated values stay mostly inside the existing range, so triggers rarely widen; that does not change their cost (each fires an `UPDATE _bounds` by primary key per row and column regardless). The per-context overhead (a new chunk connection, two index transactions) is the larger cost for small contexts and is the thing to shave if single-row updates to sealed chunks are common; that is a separate decision. Concurrent writers were not run here; the recompute variant would serialize them on the index lock for the duration of its scans. The crash tests use the engine only; the recompute variant keeps the same dirty protocol, so the same argument applies to it, untested. `check(repair=True)` sets dirty = 0 unconditionally, which is right after a crash but would clear a live writer's count if run concurrently with one.
