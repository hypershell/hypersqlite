# E34: the latest of many things, one at a time or one list

Recorded by `experiments/e34_map_lists.py` on 2026-12-16.

## Question

For the latest version of each of many things, what does one list read through the map (`isin`, each map chunk asked once) save over a lookup at a time, and what do both cost against the same reads with maps off?

## Method

E29's store in E27's archive shape (every version a new thing, one in sixteen a
version of one from the last hundred chunks), grown to
1,000, 100,000 sealed chunks of 8 versions and an active one, the
map written by the library's pass into 1, 16, 64 map chunks as in E29. The
things are the 10, 100, 1,000 last written longest ago. **One at a time**
is `db.first(Version.where(Version.thing == x).newest(1))` for each; **one list** is
`db.all(Version.where(Version.thing.isin(things)))`, every version of each, with the newest of
each kept in Python. **Maps off** is the same store with `store.maps = False`. Every answer was
compared with maps off. Cold: every read connection closed before the batch; warm: the same batch
again. Median of 3; a batch slower than 2.0 s cold ran once (—). The one-at-a-time read
with maps off ran only where its first lookup times the things came to 600 s or
less; elsewhere the table gives that estimate. Under the times, the data chunks read and, after
+, the map chunks asked, for the whole batch.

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

## Results: 1,000 chunks, cold / warm

The things were last written in chunks 0 to 136. The map written by the pass (1 map chunk in 625.87 ms, 16 map chunks in 849.64 ms, 63 map chunks in 1.44 s).

| Read | maps off | map of 1 | map of 16 | map of 64 |
|---|---|---|---|---|
| one list, 10 things | 432.10 ms / 391.57 ms | 1.35 ms / 301 µs | 3.95 ms / 561 µs | 21.08 ms / 19.03 ms |
| one at a time, 10 things | 7.71 s / — | 3.79 ms / 2.32 ms | 7.82 ms / 4.15 ms | 181.75 ms / 177.90 ms |
| one list, 100 things | 995.81 ms / 688.57 ms | 7.49 ms / 1.41 ms | 12.07 ms / 2.34 ms | 28.50 ms / 30.15 ms |
| one at a time, 100 things | 45.26 s / — | 30.10 ms / 23.35 ms | 54.45 ms / 42.91 ms | 1.82 s / 1.84 s |
| one list, 1,000 things | 971.99 ms / 945.94 ms | 155.67 ms / 142.05 ms | 149.09 ms / 147.37 ms | 197.86 ms / 198.72 ms |
| one at a time, 1,000 things | 454.64 s / — | 428.04 ms / 505.27 ms | 489.32 ms / 483.72 ms | 2.79 s / — |

Data chunks read + map chunks asked, for the batch:

| Read | maps off | map of 1 | map of 16 | map of 64 |
|---|---|---|---|---|
| one list, 10 things | 1,001 | 3 + 2 | 3 + 17 | 3 + 64 |
| one at a time, 10 things | 10,005 | 20 + 20 | 20 + 170 | 20 + 640 |
| one list, 100 things | 1,001 | 17 + 2 | 17 + 17 | 17 + 64 |
| one at a time, 100 things | 99,322 | 200 + 200 | 200 + 1,700 | 200 + 6,400 |
| one list, 1,000 things | 1,001 | 138 + 2 | 138 + 17 | 138 + 64 |
| one at a time, 1,000 things | 931,969 | 2,000 + 2,000 | 2,000 + 16,376 | 2,000 + 60,143 |

## Results: 100,000 chunks, cold / warm

The things were last written in chunks 0 to 136. The map written by the pass (1 map chunk in 89.44 s, 16 map chunks in 79.30 s, 64 map chunks in 77.95 s).

| Read | maps off | map of 1 | map of 16 | map of 64 |
|---|---|---|---|---|
| one list, 10 things | 79.40 s / — | 1.31 ms / 292 µs | 4.00 ms / 531 µs | 17.80 ms / 19.77 ms |
| one at a time, 10 things | not run (~607.22 s) | 3.57 ms / 2.29 ms | 7.82 ms / 4.10 ms | 185.89 ms / 185.37 ms |
| one list, 100 things | 64.38 s / — | 6.46 ms / 1.35 ms | 11.71 ms / 2.28 ms | 33.39 ms / 35.79 ms |
| one at a time, 100 things | not run (~5707.21 s) | 28.66 ms / 22.75 ms | 51.80 ms / 41.45 ms | 1.90 s / 1.90 s |
| one list, 1,000 things | 116.25 s / — | 135.76 ms / 131.77 ms | 153.58 ms / 153.12 ms | 198.93 ms / 202.48 ms |
| one at a time, 1,000 things | not run (~61347.51 s) | 297.38 ms / 296.05 ms | 501.20 ms / 491.16 ms | 19.04 s / — |

Data chunks read + map chunks asked, for the batch:

| Read | maps off | map of 1 | map of 16 | map of 64 |
|---|---|---|---|---|
| one list, 10 things | 100,001 | 3 + 2 | 3 + 17 | 3 + 65 |
| one at a time, 10 things | — | 20 + 20 | 20 + 170 | 20 + 650 |
| one list, 100 things | 100,001 | 17 + 2 | 17 + 17 | 17 + 65 |
| one at a time, 100 things | — | 200 + 200 | 200 + 1,700 | 200 + 6,500 |
| one list, 1,000 things | 100,001 | 138 + 2 | 138 + 17 | 138 + 65 |
| one at a time, 1,000 things | — | 2,000 + 2,000 | 2,000 + 17,000 | 2,000 + 65,000 |

## Conclusion

- **Every answer matched maps off**, both ways, at both sizes and through 1, 16 and 64 map chunks.
- **A list read asks each map chunk once**, whatever its length: 2, 17 and 65 map chunks asked
  (the sealed ones and the active one) for 10, 100 and 1,000 things alike. One lookup at a time
  asks them again for each thing: 1,000 things through 64 map chunks asked 65,000.
- **Through the map, the cost is the same at 1,000 and 100,000 chunks.** The latest version of
  each of 1,000 things last written long ago: one list read, 136 to 199 ms cold through 1 to 64
  map chunks; one at a time, 297 ms through one map chunk, 501 ms through 16, and 19 s through 64,
  where the map chunks and data chunks together pass the 64 connections a thread keeps, so every
  ask is cold (about 0.3 ms each). For 10 things: 1.3 to 18 ms as a list, 3.6 to 186 ms one at a
  time.
- **The list read gains most where map chunks are many:** two to four times faster than a lookup
  at a time through 1 or 16 map chunks, ten to a hundred times through 64.
- **Maps off, a list read reads every chunk once:** 64 to 116 s at 100,000 chunks, 0.4 to 1 s at
  1,000. One lookup at a time reads back through nearly every chunk for each of these things:
  455 s for 1,000 things at 1,000 chunks, and about a minute a thing at 100,000 chunks (not run;
  the table gives the estimate).
- **The list read gives every version of each thing**, so its cost grows with the versions the
  listed things have; for things written once or twice, as here, it reads one or two chunks for
  each (138 data chunks for 1,000 things).
