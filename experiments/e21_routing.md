# E21: routing under the thread maximum, and the split plan

Recorded by `experiments/e21_routing.py` on 2026-12-13.

## Question

With DuckDB's threads capped at the store's maximum, where does a distributive aggregate on SQLite chunk partials cross the same query in DuckDB over replicas, and what are the routing rule's two numbers? And for a window that reaches the live chunk, which the rule keeps on SQLite: what would a split plan gain (fresh replicas in DuckDB, the rest as SQLite partials)?

## Method

Stores of 512 sealed chunks of 1,000 rows, 128 sealed chunks of 10,000 rows, 32 sealed chunks of 100,000 rows (one minute apart, replicas refreshed after sealing); a count, sum and mean of a REAL column grouped by status over the newest c chunks, c doubling, through `hypersqlite.Store`. Crossover: an empty active chunk; SQLite with 1 worker, with 4 (the pool from two chunks) and as the store schedules it (pool when two or more chunks average 10,000 rows); DuckDB with 1 thread, 4 (the cap) and its default (10, one per core). Split: the active chunk holds as many rows as a sealed one and the window reaches it; the store as it plans today (SQLite, the rows trigger, 4 workers), the whole query in DuckDB (the live chunk snapshotted), and a split plan written for this experiment: one DuckDB statement of partials over the fresh replicas and SQLite partials on the live chunk, combined. Median of 7 after one warm-up; every route checked to give the same counts.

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

## Results: crossover (ms)

| rows a chunk | chunks | rows | SQLite 1 | SQLite 4 | SQLite, store | DuckDB 1 | DuckDB 4 | DuckDB 10 |
|---|---|---|---|---|---|---|---|---|
| 1,000 | 1 | 1,000 | 0.3 | 0.3 | 0.2 | 11.9 | 12.5 | 12.5 |
| 1,000 | 2 | 2,000 | 0.4 | 0.3 | 0.4 | 12.4 | 13.2 | 13.2 |
| 1,000 | 4 | 4,000 | 0.7 | 0.9 | 0.7 | 13.0 | 14.1 | 14.5 |
| 1,000 | 8 | 8,000 | 1.3 | 1.3 | 1.3 | 14.2 | 15.0 | 15.2 |
| 1,000 | 16 | 16,000 | 2.5 | 2.2 | 2.5 | 16.3 | 17.3 | 17.5 |
| 1,000 | 32 | 32,000 | 5.0 | 4.3 | 5.0 | 20.8 | 20.7 | 21.0 |
| 1,000 | 64 | 64,000 | 10.1 | 6.8 | 10.3 | 29.5 | 27.7 | 27.9 |
| 1,000 | 128 | 128,000 | 38.2 | 29.5 | 38.6 | 47.9 | 43.0 | 41.9 |
| 1,000 | 256 | 256,000 | 111.2 | 77.3 | 112.2 | 84.1 | 71.7 | 69.4 |
| 1,000 | 512 | 512,000 | 263.1 | 186.1 | 261.5 | 154.9 | 134.2 | 125.6 |
| 10,000 | 1 | 10,000 | 1.4 | 1.5 | 1.5 | 12.0 | 12.6 | 13.1 |
| 10,000 | 2 | 20,000 | 2.8 | 1.5 | 1.5 | 13.4 | 13.3 | 13.6 |
| 10,000 | 4 | 40,000 | 5.5 | 2.2 | 1.7 | 14.5 | 15.1 | 16.2 |
| 10,000 | 8 | 80,000 | 10.8 | 4.2 | 4.3 | 16.4 | 15.8 | 15.8 |
| 10,000 | 16 | 160,000 | 21.7 | 7.7 | 7.6 | 20.7 | 18.0 | 17.9 |
| 10,000 | 32 | 320,000 | 43.6 | 14.1 | 14.1 | 29.1 | 22.7 | 21.6 |
| 10,000 | 64 | 640,000 | 88.1 | 27.7 | 26.9 | 44.9 | 32.0 | 29.3 |
| 10,000 | 128 | 1,280,000 | 203.5 | 66.5 | 70.4 | 78.2 | 50.5 | 45.8 |
| 100,000 | 1 | 100,000 | 16.8 | 17.4 | 17.0 | 14.3 | 14.3 | 14.6 |
| 100,000 | 2 | 200,000 | 34.5 | 18.5 | 18.3 | 16.2 | 14.9 | 16.0 |
| 100,000 | 4 | 400,000 | 70.6 | 22.8 | 23.0 | 20.9 | 16.3 | 17.0 |
| 100,000 | 8 | 800,000 | 140.5 | 44.3 | 44.2 | 28.7 | 20.0 | 19.0 |
| 100,000 | 16 | 1,600,000 | 280.0 | 89.2 | 88.8 | 44.4 | 25.4 | 21.9 |
| 100,000 | 32 | 3,200,000 | 563.0 | 176.0 | 179.2 | 77.2 | 36.3 | 31.1 |

## Results: DuckDB cost, fitted (start + per row + per file)

| DuckDB | start | per row | per file |
|---|---|---|---|
| duck_1 | 12.5 ms | 18.5 ns | 0.26 ms |
| duck_4 | 13.2 ms | 5.2 ns | 0.23 ms |
| duck_default | 13.8 ms | 3.3 ns | 0.22 ms |

SQLite as the store schedules it, pooled (chunks of 10,000 rows or more, two or more chunks): 55 ns a row.

## Results: the routing rule

| rule | DuckDB when rows exceed | slower picks (>5%) | worst loss (ms) | loss over all points (ms) |
|---|---|---|---|---|
| E20 (DuckDB at its default) | 250,000 + 4,000 x chunks | 5 | 127.3 | 179.0 |
| the cost model under the cap | 260,000 + 4,600 x chunks | 5 | 127.3 | 179.0 |
| the least loss in the grid | 340,000 - 400 x chunks | 3 | 5.1 | 11.3 |
| the default set from this | 250,000 + 0 x chunks | 4 | 8.6 | 19.9 |

The grid: the fixed part from 0 to 600,000 by 10,000, the part a chunk from -2,000 to 8,000 by 200, against the store's SQLite schedule and DuckDB under the cap.

## Results: the connection bound (ms)

The first run of this experiment, on the executor of phase 1, and the run above, after the fix it found. SQLite, one worker and four:

| rows a chunk | chunks | 1, before | 1, after | 4, before | 4, after |
|---|---|---|---|---|---|
| 1,000 | 32 | 4.9 | 5.0 | 4.2 | 4.3 |
| 1,000 | 64 | 27.1 | 10.1 | 8.1 | 6.8 |
| 1,000 | 128 | 66.6 | 38.2 | 26.0 | 29.5 |
| 1,000 | 256 | 142.2 | 111.2 | 78.8 | 77.3 |
| 1,000 | 512 | 308.0 | 263.1 | 225.5 | 186.1 |
| 10,000 | 32 | 43.5 | 43.6 | 14.2 | 14.1 |
| 10,000 | 64 | 117.1 | 88.1 | 28.7 | 27.7 |
| 10,000 | 128 | 247.1 | 203.5 | 66.7 | 66.5 |

## Results: a window that reaches the live chunk (ms)

| rows a chunk | sealed chunks | rows | SQLite (today) | DuckDB whole | split | split: DuckDB part | split: SQLite part | today / split |
|---|---|---|---|---|---|---|---|---|
| 1,000 | 1 | 2,000 | 0.4 | 14.1 | 9.8 | 9.6 | 0.2 | 0.04 |
| 1,000 | 2 | 3,000 | 0.5 | 13.5 | 9.8 | 9.5 | 0.2 | 0.05 |
| 1,000 | 4 | 5,000 | 0.9 | 15.5 | 11.0 | 10.8 | 0.2 | 0.08 |
| 1,000 | 8 | 9,000 | 1.4 | 16.1 | 13.0 | 12.3 | 0.2 | 0.11 |
| 1,000 | 16 | 17,000 | 2.7 | 18.5 | 15.1 | 14.2 | 0.2 | 0.18 |
| 1,000 | 32 | 33,000 | 5.1 | 21.4 | 18.3 | 18.4 | 0.2 | 0.28 |
| 1,000 | 64 | 65,000 | 10.2 | 29.4 | 25.4 | 25.2 | 0.2 | 0.40 |
| 1,000 | 128 | 129,000 | 38.3 | 44.6 | 40.2 | 39.5 | 0.2 | 0.95 |
| 1,000 | 256 | 257,000 | 111.4 | 74.3 | 68.3 | 67.9 | 0.2 | 1.63 |
| 1,000 | 512 | 513,000 | 256.8 | 133.1 | 126.6 | 125.1 | 0.2 | 2.03 |
| 10,000 | 1 | 20,000 | 1.5 | 17.9 | 11.7 | 9.3 | 1.3 | 0.13 |
| 10,000 | 2 | 30,000 | 1.6 | 19.2 | 11.5 | 10.4 | 1.4 | 0.14 |
| 10,000 | 4 | 50,000 | 3.0 | 19.7 | 13.2 | 11.5 | 1.4 | 0.23 |
| 10,000 | 8 | 90,000 | 4.5 | 21.0 | 15.2 | 12.9 | 1.4 | 0.30 |
| 10,000 | 16 | 170,000 | 7.7 | 23.2 | 16.8 | 15.2 | 1.4 | 0.46 |
| 10,000 | 32 | 330,000 | 13.6 | 27.9 | 20.6 | 19.4 | 1.5 | 0.66 |
| 10,000 | 64 | 650,000 | 27.5 | 39.0 | 29.2 | 27.2 | 1.5 | 0.94 |
| 10,000 | 128 | 1,290,000 | 63.9 | 55.9 | 47.4 | 43.5 | 1.4 | 1.35 |
| 100,000 | 1 | 200,000 | 18.2 | 57.1 | 27.5 | 10.0 | 17.7 | 0.66 |
| 100,000 | 2 | 300,000 | 20.5 | 58.7 | 28.1 | 10.7 | 17.3 | 0.73 |
| 100,000 | 4 | 500,000 | 39.5 | 61.2 | 30.5 | 13.0 | 18.7 | 1.30 |
| 100,000 | 8 | 900,000 | 62.2 | 65.1 | 32.9 | 14.4 | 18.6 | 1.89 |
| 100,000 | 16 | 1,700,000 | 102.6 | 69.0 | 36.0 | 17.0 | 19.7 | 2.85 |
| 100,000 | 32 | 3,300,000 | 186.3 | 81.4 | 42.3 | 22.8 | 18.5 | 4.41 |

## Results: the split as built (ms)

The same stores and windows, after the split went into the planner: the store as it plans now, at the default rule (250,000 rows, 0 a chunk), against SQLite forced, in the same run, beside the split by hand above:

| rows a chunk | sealed chunks | rows | route | SQLite | store | split by hand | SQLite / store |
|---|---|---|---|---|---|---|---|
| 1,000 | 1 | 2,000 | sqlite | 0.4 | 0.4 | 9.8 | 1.02 |
| 1,000 | 2 | 3,000 | sqlite | 0.5 | 0.5 | 9.8 | 1.02 |
| 1,000 | 4 | 5,000 | sqlite | 0.8 | 0.8 | 11.0 | 1.00 |
| 1,000 | 8 | 9,000 | sqlite | 1.4 | 1.4 | 13.0 | 0.99 |
| 1,000 | 16 | 17,000 | sqlite | 2.6 | 2.6 | 15.1 | 1.00 |
| 1,000 | 32 | 33,000 | sqlite | 5.0 | 5.1 | 18.3 | 0.99 |
| 1,000 | 64 | 65,000 | sqlite | 10.1 | 10.2 | 25.4 | 0.99 |
| 1,000 | 128 | 129,000 | sqlite | 38.7 | 38.0 | 40.2 | 1.02 |
| 1,000 | 256 | 257,000 | split | 110.6 | 68.5 | 68.3 | 1.61 |
| 1,000 | 512 | 513,000 | split | 256.7 | 125.2 | 126.6 | 2.05 |
| 10,000 | 1 | 20,000 | sqlite | 1.5 | 1.5 | 11.7 | 1.01 |
| 10,000 | 2 | 30,000 | sqlite | 1.6 | 1.6 | 11.5 | 1.01 |
| 10,000 | 4 | 50,000 | sqlite | 3.1 | 3.0 | 13.2 | 1.03 |
| 10,000 | 8 | 90,000 | sqlite | 4.5 | 4.3 | 15.2 | 1.04 |
| 10,000 | 16 | 170,000 | sqlite | 7.7 | 7.6 | 16.8 | 1.01 |
| 10,000 | 32 | 330,000 | split | 13.8 | 20.7 | 20.6 | 0.67 |
| 10,000 | 64 | 650,000 | split | 25.9 | 28.8 | 29.2 | 0.90 |
| 10,000 | 128 | 1,290,000 | split | 62.9 | 46.2 | 47.4 | 1.36 |
| 100,000 | 1 | 200,000 | sqlite | 18.4 | 18.1 | 27.5 | 1.02 |
| 100,000 | 2 | 300,000 | sqlite | 20.1 | 19.6 | 28.1 | 1.03 |
| 100,000 | 4 | 500,000 | split | 38.9 | 31.2 | 30.5 | 1.25 |
| 100,000 | 8 | 900,000 | split | 59.8 | 33.6 | 32.9 | 1.78 |
| 100,000 | 16 | 1,700,000 | split | 102.6 | 38.9 | 36.0 | 2.64 |
| 100,000 | 32 | 3,300,000 | split | 187.2 | 47.2 | 42.3 | 3.97 |

## Reading

**The cap costs DuckDB little.** At four threads DuckDB costs about 13 ms to start, 5.2 ns a row
and 0.23 ms a file; at its default of ten threads 3.3 ns a row, and on one 18.5 ns. At 3.2M rows
the cap costs 5 ms (36.3 against 31.1 ms). SQLite as the store schedules it, pooled, costs about
55 ns a row, so DuckDB under the cap is still ten times cheaper a row.

**The routing rule's defaults: 250,000 rows, and nothing a chunk.** The cost model (DuckDB's fit
against pooled SQLite) gives 260,000 + 4,600 a chunk, close to E20's 250,000 + 4,000. Both keep
many small chunks on SQLite, where DuckDB is now the faster route: 512 chunks of 1,000 rows take
261 ms on SQLite and 134 ms in DuckDB, and the rule loses 127 ms there. The per-chunk term counts
DuckDB's 0.23 ms a file, but SQLite pays more a chunk once a plan passes the connection bound
(below): a fresh connection and a cold page cache, about 0.5 ms. And the rows trigger keeps small
chunks off the pool. Within the ruled form, the least loss over the 24 points is at
340,000 - 400 a chunk (11 ms lost in all). 250,000 + 0 loses 20 ms, at worst 8.6 ms (32 chunks of
10,000 rows: DuckDB 22.7 ms against SQLite 14.1 ms). It is the simpler rule, and a negative part
a chunk would be fitted to one machine. The defaults are now 250,000 and 0; both stay settings.

**The connection bound, a defect this run found.** Phase 1 bounded each thread's read
connections at 64, least recently used out. A plan over more chunks than that reads them in the
same order every run, so each connection was closed just before its next use and every run
reopened every chunk: 64 chunks of 1,000 rows took 27.1 ms on one worker against 5.0 ms for 32.
Now a schedule holds connections for its first 64 fragments and reads the rest through
connections opened for one read: 10.1 ms at 64 chunks, and nothing held is closed. Past the
bound each further chunk still costs about 0.5 ms, which is why the rule needs no part a chunk.
A larger bound would move that point; each held connection costs two file descriptors.

**As first ruled, the route did not fire on a table that is being written.** A plan with a
live chunk stayed on SQLite, and every plan keeps the table's active chunk: its rows have no
recorded bounds until it seals, so no condition can rule it out. A hyper table always has an
active chunk, so a distributive aggregate went to DuckDB on its own only when a plan kept no live
chunk.

**The split plan does what the rule is for.** With a live chunk as large as a sealed one and a
window that reaches it, the split by hand (fresh replicas as one DuckDB statement of partials,
the live chunk as SQLite partials, combined) against the store as it then planned:

- Chunks of 100,000 rows: faster from 4 sealed chunks (1.30 times) to 32 (4.4 times: 42 against
  186 ms).
- Chunks of 10,000 rows: faster at 128 (1.35 times); about even at 64 (0.94 times).
- Chunks of 1,000 rows: faster from 256 (1.63 times) to 512 (2.0 times).

It beats the whole query in DuckDB at every size: that route snapshots the live chunk on every
run (57 against 28 ms at one sealed chunk of 100,000 rows). The SQLite part costs what the live
chunk costs, and the DuckDB part follows the cost model.

**The split is built.** The planner now applies the routing rule to the sealed chunks of a plan
that have fresh replicas, runs them as one DuckDB statement of partials, and runs every other
chunk (live, dirty, a stale replica) as SQLite partials, one part after the other. On the same
stores at the default rule (250,000 rows, nothing a chunk) it stays on SQLite below the rule
(the split by hand above split every window) and, where it splits, matches the split by hand:
1.25 times faster at 4 chunks of 100,000 rows and 3.97 times at 32
(47 against 187 ms), 1.61 and 2.05 times at 256 and 512 chunks of 1,000, 1.36 times at 128 of
10,000. It costs where E21 said the rule would miss: 32 chunks of 10,000 rows (330,000 rows,
0.67 times) and 64 (0.90 times). The defaults stand as ruled; a per-chunk term would move those
two points back to SQLite at the price of the small-chunk wins.
