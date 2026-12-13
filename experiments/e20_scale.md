# E20: the typed surface at scale

Recorded by `experiments/e20_scale.py` on 2026-12-12.

## Question

Can a single record get and set run in constant time regardless of scale? Planning, `get` and `set` by key, and newest N against the number of chunks, from 10^3 to 10^5; where a distributive aggregate on SQLite chunks crosses the same query in DuckDB over replicas, and the routing rule that follows; where a thread pool starts to pay, for the threshold of the thread ruling.

## Method

Lookups: one store of 8 rows a chunk (a model with two stats columns, rotated every minute of an injected clock), measured as it reached 1,000, 10,000, 100,000 sealed chunks, through the ORM prototype on the library: 200 random keys planned and fetched, 50 each from the oldest and newest 1% of chunks and from the active one, 100 `set` calls on random sealed rows (each a dirty cycle), 30 newest-10 queries. Twice: **before**, the engine at the start of this round, and **after**, with the lookup this experiment adds (below). Aggregates: stores of 512 sealed chunks of 1,000 rows, 128 sealed chunks of 10,000 rows, 32 sealed chunks of 100,000 rows, an empty active chunk; a count, sum and mean of a REAL column grouped by status over the newest c chunks (a key condition prunes the rest), c doubling; SQLite partials with 1, 2, 4, 8 workers, and the DuckDB route over Parquet replicas (built by a warm-up run); the prototype runs partials on its pool whenever a plan keeps two or more chunks. Median of 7 after one warm-up; both routes checked to give the same counts.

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

## Results: lookups

| Median (p95) | 1,000 chunks, before | 10,000 chunks, before | 100,000 chunks, before | 1,000 chunks, after | 10,000 chunks, after | 100,000 chunks, after |
|---|---|---|---|---|---|---|
| plan one key | 122 µs (134 µs) | 1.18 ms (1.26 ms) | 13.62 ms (14.78 ms) | 34 µs (39 µs) | 36 µs (44 µs) | 39 µs (47 µs) |
| `get` by key (random) | 506 µs (569 µs) | 1.57 ms (1.69 ms) | 13.98 ms (14.86 ms) | 435 µs (492 µs) | 441 µs (517 µs) | 468 µs (549 µs) |
| `get`, oldest 1% of chunks | 181 µs (513 µs) | 1.46 ms (1.55 ms) | 12.94 ms (13.17 ms) | 113 µs (463 µs) | 422 µs (525 µs) | 450 µs (488 µs) |
| `get`, newest 1% | 190 µs (394 µs) | 1.62 ms (1.70 ms) | 14.65 ms (15.16 ms) | 107 µs (335 µs) | 426 µs (502 µs) | 456 µs (513 µs) |
| `get`, the active chunk | 171 µs (182 µs) | 1.30 ms (1.47 ms) | 14.43 ms (16.60 ms) | 81 µs (89 µs) | 81 µs (92 µs) | 83 µs (95 µs) |
| `set` by key (sealed chunk) | 1.18 ms (1.47 ms) | 2.85 ms (3.01 ms) | 23.87 ms (25.39 ms) | 1.10 ms (1.32 ms) | 1.12 ms (1.27 ms) | 1.16 ms (2.06 ms) |
| newest 10 | 10.61 ms (11.02 ms) | 117.46 ms (126.78 ms) | 1.31 s (1.38 s) | 154 µs (184 µs) | 151 µs (195 µs) | 153 µs (189 µs) |
| plan the whole table | 1.79 ms (1.81 ms) | 18.97 ms (24.53 ms) | 228.49 ms (242.45 ms) | 2.00 ms (2.97 ms) | 20.88 ms (27.36 ms) | 259.24 ms (274.80 ms) |
| chunks a key plan keeps | 2 | 2 | 2 | 2 | 2 | 2 |
| index.db | 268.0 KiB | 2.2 MiB | 21.8 MiB | 396.0 KiB | 3.3 MiB | 32.0 MiB |
| whole site | 47.3 MiB | 374.1 MiB | 3.5 GiB | 47.4 MiB | 375.2 MiB | 3.5 GiB |
| build time so far | 3 s | 27 s | 292 s | 3 s | 29 s | 298 s |

| Measure (100× the chunks) | grew, before | grew, after |
|---|---|---|
| plan_key | 111.8× | 1.1× |
| get | 27.6× | 1.1× |
| set | 20.2× | 1.1× |
| newest | 123.8× | 1.0× |
| plan_all | 127.5× | 129.3× |

## Results: what SQLite does with a key lookup

Before, the pruning condition (`live OR dirty OR bounds`) on every tracking row:

```
SCAN ev USING INDEX sqlite_autoindex_ev_1
```

After, three searches, the sealed one starting where `reach` arrives at the key:

```
COMPOUND QUERY
LEFT-MOST SUBQUERY
SEARCH ev USING INDEX ev_live (state=?)
UNION ALL
SEARCH ev USING INDEX ev_dirty (dirty>?)
UNION ALL
SEARCH ev USING INDEX ev_key (id_min>? AND id_min<?)
SCALAR SUBQUERY 3
SEARCH ev USING COVERING INDEX ev_reach (reach>?)
```

## Results: SQLite chunks against DuckDB replicas

| Rows a chunk | Chunks | Rows | SQLite, 1 worker | SQLite, 4 workers | DuckDB, replicas | Faster | DuckDB / best SQLite |
|---|---|---|---|---|---|---|---|
| 1,000 | 1 | 1,000 | 233 µs | 275 µs | 13.10 ms | SQLite | 56.24 |
| 1,000 | 2 | 2,000 | 394 µs | 322 µs | 13.54 ms | SQLite | 42.59 |
| 1,000 | 4 | 4,000 | 687 µs | 695 µs | 14.15 ms | SQLite | 26.16 |
| 1,000 | 8 | 8,000 | 1.30 ms | 1.05 ms | 15.44 ms | SQLite | 16.99 |
| 1,000 | 16 | 16,000 | 2.53 ms | 1.88 ms | 17.34 ms | SQLite | 9.97 |
| 1,000 | 32 | 32,000 | 4.97 ms | 4.23 ms | 21.13 ms | SQLite | 6.49 |
| 1,000 | 64 | 64,000 | 9.85 ms | 7.57 ms | 27.73 ms | SQLite | 4.37 |
| 1,000 | 128 | 128,000 | 19.81 ms | 16.02 ms | 44.90 ms | SQLite | 3.48 |
| 1,000 | 256 | 256,000 | 39.87 ms | 27.60 ms | 69.01 ms | SQLite | 2.68 |
| 1,000 | 512 | 512,000 | 80.55 ms | 56.52 ms | 125.61 ms | SQLite | 2.42 |
| 10,000 | 1 | 10,000 | 1.42 ms | 1.49 ms | 13.33 ms | SQLite | 9.40 |
| 10,000 | 2 | 20,000 | 2.74 ms | 1.55 ms | 13.86 ms | SQLite | 9.00 |
| 10,000 | 4 | 40,000 | 5.43 ms | 1.97 ms | 14.76 ms | SQLite | 7.48 |
| 10,000 | 8 | 80,000 | 10.80 ms | 4.15 ms | 16.16 ms | SQLite | 4.13 |
| 10,000 | 16 | 160,000 | 21.60 ms | 7.31 ms | 17.11 ms | SQLite | 2.34 |
| 10,000 | 32 | 320,000 | 43.51 ms | 13.74 ms | 21.06 ms | SQLite | 1.53 |
| 10,000 | 64 | 640,000 | 87.34 ms | 26.14 ms | 29.95 ms | SQLite | 1.15 |
| 10,000 | 128 | 1,280,000 | 174.70 ms | 53.55 ms | 45.55 ms | **DuckDB** | 0.85 |
| 100,000 | 1 | 100,000 | 16.73 ms | 16.98 ms | 14.29 ms | **DuckDB** | 0.85 |
| 100,000 | 2 | 200,000 | 34.69 ms | 18.90 ms | 15.44 ms | **DuckDB** | 0.82 |
| 100,000 | 4 | 400,000 | 70.37 ms | 22.24 ms | 16.74 ms | **DuckDB** | 0.75 |
| 100,000 | 8 | 800,000 | 140.24 ms | 44.41 ms | 18.04 ms | **DuckDB** | 0.49 |
| 100,000 | 16 | 1,600,000 | 280.63 ms | 89.49 ms | 23.25 ms | **DuckDB** | 0.32 |
| 100,000 | 32 | 3,200,000 | 567.13 ms | 174.25 ms | 30.22 ms | **DuckDB** | 0.24 |

## Results: the pool (speed-up over one worker)

| Rows a chunk | Chunks | Rows | 2 workers | 4 workers | 8 workers |
|---|---|---|---|---|---|
| 1,000 | 1 | 1,000 | 0.88× | 0.85× | 0.92× |
| 1,000 | 2 | 2,000 | 1.19× | 1.22× | 1.24× |
| 1,000 | 4 | 4,000 | 1.27× | 0.99× | 0.72× |
| 1,000 | 8 | 8,000 | 1.43× | 1.24× | 0.51× |
| 1,000 | 16 | 16,000 | 1.45× | 1.34× | 0.50× |
| 1,000 | 32 | 32,000 | 1.53× | 1.17× | 0.56× |
| 1,000 | 64 | 64,000 | 1.55× | 1.30× | 0.56× |
| 1,000 | 128 | 128,000 | 1.53× | 1.24× | 0.57× |
| 1,000 | 256 | 256,000 | 1.55× | 1.44× | 0.56× |
| 1,000 | 512 | 512,000 | 1.55× | 1.43× | 0.58× |
| 10,000 | 1 | 10,000 | 0.96× | 0.95× | 0.97× |
| 10,000 | 2 | 20,000 | 1.77× | 1.77× | 1.78× |
| 10,000 | 4 | 40,000 | 1.82× | 2.75× | 2.06× |
| 10,000 | 8 | 80,000 | 1.85× | 2.60× | 2.76× |
| 10,000 | 16 | 160,000 | 1.78× | 2.96× | 2.45× |
| 10,000 | 32 | 320,000 | 1.89× | 3.17× | 3.07× |
| 10,000 | 64 | 640,000 | 1.80× | 3.34× | 3.16× |
| 10,000 | 128 | 1,280,000 | 1.87× | 3.26× | 3.00× |
| 100,000 | 1 | 100,000 | 0.98× | 0.99× | 0.99× |
| 100,000 | 2 | 200,000 | 1.85× | 1.84× | 1.81× |
| 100,000 | 4 | 400,000 | 1.89× | 3.16× | 3.17× |
| 100,000 | 8 | 800,000 | 1.87× | 3.16× | 3.83× |
| 100,000 | 16 | 1,600,000 | 1.83× | 3.14× | 3.91× |
| 100,000 | 32 | 3,200,000 | 1.89× | 3.25× | 4.55× |

## Reading

**Yes, after one change: `get` and `set` by key are flat from 10^3 to 10^5 chunks.** Before,
every key lookup read the whole tracking table: SQLite cannot use an index for the pruning
condition `live OR dirty OR bounds`. Planning a key grew from 0.12 ms to 14 ms, `get` from 0.5 ms
to 14 ms, `set` from 1.2 ms to 24 ms, and newest 10 from 11 ms to 1.3 s: linear in the chunks.
After, across 100 times the chunks, planning a key takes 34 to 39 µs, `get` 0.44 to 0.47 ms,
`set` 1.10 to 1.16 ms and newest 10 0.15 ms. The small growth that is left is B-tree depth.

**What changed in the engine.** When a predicate confines the key to a range (`get`, `set`,
a window, a page), the chunks come from three index searches instead of a scan: the live
chunks and the dirty ones from two partial indexes, and the sealed ones from a short stretch
of an index on each chunk's key minimum. The stretch starts at the first chunk whose `reach`
arrives at the key. `reach` is a new tracking column: the largest key maximum of any chunk at
or before this one, in key-minimum order. Two triggers keep it whenever key bounds are written,
so seal, release, refresh, repair and rebuild all keep it without code of their own. Because it
never decreases along that order, the stretch holds every chunk whose range can hold the key,
including ranges that overlap. Newest N walks the live chunks, then the sealed ones by `reach`
descending, a page at a time, and stops once the N-th key it holds is at or after the next
chunk's reach. A plan's count of every chunk (`considered`) is now taken only when asked. The
key plans agree with the full scan for every key in the tests (with overlapping ranges, dirty
cycles and a rebuild), and E16's 400 drawn queries still agree on all three routes. The cost is
index.db: 32.0 MiB against 21.8 MiB at 10^5 chunks.

**What still grows, and why it is fine.** Planning the whole table (or any condition on the
stats but not the key) reads every tracking row: 2.6 µs a chunk, 0.26 s at 10^5. That is the
price of very many chunks, which 10^5 chunks of 8 rows overstate; rotation by size keeps the
count down. A `get` is mostly the chunk file's open: about 0.1 ms with the connection held and
0.45 ms without, so the per-thread connection bound (phase 1) decides how many chunks keep
that 0.1 ms.

**SQLite partials against DuckDB over replicas.** SQLite costs about 0.17 µs a row on one
thread, plus about 0.08 ms a chunk. DuckDB over Parquet costs about 13 ms to start, about 5 ns
a row, and about 0.2 ms a file. So chunk size decides:

- Chunks of 100,000 rows: DuckDB is faster from the first chunk (14.3 against 16.7 ms), and
  at 32 chunks 4.1 times faster than the best pool.
- Chunks of 10,000 rows: they cross near 1M rows (128 chunks: 45.6 against 53.6 ms).
- Chunks of 1,000 rows: they never cross (512 chunks: 126 against 52 ms). The cost per file
  outweighs DuckDB's speed per row.

**The routing rule this proposes (not built: routing is not ruled).** Send a distributive
aggregate to DuckDB when every sealed chunk it keeps has a fresh replica and their recorded rows
(the tracking table's `rows`, so the choice reads nothing new) exceed about
250,000 + 4,000 × the chunks. That is where four workers of SQLite partials (about 0.055 µs a
row) meet DuckDB's start-up and per-file cost. Here it picks the faster route or misses by under
5 ms. A plan with live chunks, dirty ones or stale replicas stays on SQLite, since DuckDB would
snapshot or rebuild first.

**Where the pool pays: rows a chunk, not chunks.** Four workers against one:

- Chunks of 100,000 or 10,000 rows: 1.8 times faster at two chunks, and 2.8 to 3.3 times from
  four.
- Chunks of 1,000 rows: 0.85 to 1.44 times at any count. Eight workers are up to two times
  slower than one: the per-chunk Python work takes the GIL in turns.

So rows to scan is the better trigger: the pool when the plan keeps two or
more chunks holding about 10,000 rows each on average, again from the tracking table. Under the
ruling's form (more chunks than a threshold), phase 1 sets the threshold at 1 with four workers.
Large chunks then gain from the second chunk, and small ones lose at most 0.05 ms. Phase 1 does
not default to eight workers.
