# E32: what a map grows by under writes into sealed chunks

Recorded by `experiments/e32_map_growth.py` on 2026-12-16.

## Question

what a map grows by when rows change in sealed chunks. A change to a sealed chunk
bumps its version, so the next pass writes all of that chunk's pairs again; the pairs written
before stay. How many pairs does the map hold against the distinct ones, after rounds of
changes, and what would a pass that skipped pairs already held save?

## Method

E26's shapes in the library's store, `thing: Mapped[UUID]`: 200 sealed chunks of 1,000 versions and an active one, every chunk mapped. Then 10 rounds: in each, 10 sealed chunks chosen at random have 5 rows each given another thing (`db.set`, a write into a sealed chunk), then the pass runs and the map is rotated, so each round's pairs land in a map chunk of their own. Pairs held counts every pair in the map's files; distinct counts each (thing, chunk) once. Pairs held but no longer true (a thing moved out of a chunk) are left by every design: the read asks the chunk and finds no row.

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

## Results: churn

| Round | Rows changed | Chunks the pass wrote again | Pass | Pairs held | Distinct | Held / distinct | Pairs written again since round 0 | Map on disk |
|---|---|---|---|---|---|---|---|---|
| 0 | 0 | 200 | 274.74 ms | 20,000 | 20,000 | 1.00 | 0 | 2.9 MiB |
| 1 | 50 | 10 | 19.95 ms | 20,999 | 20,000 | 1.05 | 999 | 3.1 MiB |
| 2 | 50 | 10 | 20.95 ms | 21,999 | 20,000 | 1.10 | 1,999 | 3.3 MiB |
| 3 | 50 | 10 | 29.06 ms | 22,999 | 20,000 | 1.15 | 2,999 | 3.2 MiB |
| 4 | 50 | 10 | 24.04 ms | 23,999 | 20,000 | 1.20 | 3,999 | 3.4 MiB |
| 5 | 50 | 10 | 19.66 ms | 24,999 | 20,000 | 1.25 | 4,999 | 3.6 MiB |
| 6 | 50 | 10 | 24.54 ms | 25,998 | 20,000 | 1.30 | 5,998 | 3.8 MiB |
| 7 | 50 | 10 | 26.40 ms | 26,998 | 20,000 | 1.35 | 6,998 | 4.0 MiB |
| 8 | 50 | 10 | 19.31 ms | 27,998 | 20,000 | 1.40 | 7,998 | 4.2 MiB |
| 9 | 50 | 10 | 18.58 ms | 28,998 | 20,000 | 1.45 | 8,998 | 4.4 MiB |
| 10 | 50 | 10 | 19.57 ms | 29,998 | 20,000 | 1.50 | 9,998 | 4.6 MiB |

Every version of 50 things, maps on and off: the same.

## Results: archive

| Round | Rows changed | Chunks the pass wrote again | Pass | Pairs held | Distinct | Held / distinct | Pairs written again since round 0 | Map on disk |
|---|---|---|---|---|---|---|---|---|
| 0 | 0 | 200 | 4.29 s | 199,731 | 199,731 | 1.00 | 0 | 32.5 MiB |
| 1 | 50 | 10 | 98.69 ms | 209,726 | 199,781 | 1.05 | 9,995 | 33.8 MiB |
| 2 | 50 | 10 | 99.51 ms | 219,719 | 199,831 | 1.10 | 19,988 | 35.2 MiB |
| 3 | 50 | 10 | 105.12 ms | 229,705 | 199,881 | 1.15 | 29,974 | 29.3 MiB |
| 4 | 50 | 10 | 106.00 ms | 239,699 | 199,931 | 1.20 | 39,968 | 30.6 MiB |
| 5 | 50 | 10 | 98.77 ms | 249,688 | 199,981 | 1.25 | 49,957 | 31.8 MiB |
| 6 | 50 | 10 | 106.78 ms | 259,656 | 200,031 | 1.30 | 59,925 | 33.1 MiB |
| 7 | 50 | 10 | 104.75 ms | 269,643 | 200,081 | 1.35 | 69,912 | 34.4 MiB |
| 8 | 50 | 10 | 98.11 ms | 279,627 | 200,131 | 1.40 | 79,896 | 35.7 MiB |
| 9 | 50 | 10 | 101.53 ms | 289,619 | 200,181 | 1.45 | 89,888 | 37.0 MiB |
| 10 | 50 | 10 | 98.98 ms | 299,540 | 200,231 | 1.50 | 99,809 | 38.3 MiB |

Every version of 50 things, maps on and off: the same.

## Results: mixed

| Round | Rows changed | Chunks the pass wrote again | Pass | Pairs held | Distinct | Held / distinct | Pairs written again since round 0 | Map on disk |
|---|---|---|---|---|---|---|---|---|
| 0 | 0 | 200 | 3.01 s | 150,886 | 150,886 | 1.00 | 0 | 26.1 MiB |
| 1 | 50 | 10 | 79.66 ms | 158,518 | 150,927 | 1.05 | 7,632 | 27.1 MiB |
| 2 | 50 | 10 | 76.95 ms | 166,134 | 150,963 | 1.10 | 15,248 | 28.2 MiB |
| 3 | 50 | 10 | 82.04 ms | 173,758 | 151,002 | 1.15 | 22,872 | 22.2 MiB |
| 4 | 50 | 10 | 84.70 ms | 181,417 | 151,042 | 1.20 | 30,531 | 23.2 MiB |
| 5 | 50 | 10 | 86.65 ms | 189,022 | 151,081 | 1.25 | 38,136 | 24.2 MiB |
| 6 | 50 | 10 | 84.46 ms | 196,456 | 151,119 | 1.30 | 45,570 | 25.2 MiB |
| 7 | 50 | 10 | 83.54 ms | 203,967 | 151,156 | 1.35 | 53,081 | 26.2 MiB |
| 8 | 50 | 10 | 77.33 ms | 211,497 | 151,193 | 1.40 | 60,611 | 27.2 MiB |
| 9 | 50 | 10 | 77.42 ms | 219,104 | 151,233 | 1.45 | 68,218 | 28.2 MiB |
| 10 | 50 | 10 | 75.12 ms | 226,426 | 151,268 | 1.50 | 75,540 | 29.1 MiB |

Every version of 50 things, maps on and off: the same.

## Conclusion

- **A change to a sealed chunk makes the next pass write all of that chunk's pairs again,** and
  the pairs written before stay. With 5% of the chunks changed each round, the map grew by 5% of
  its pairs a round, whatever the shape: 1.50 times the distinct pairs after 10 rounds.
- **A pass that skipped the pairs the map already holds would write almost none of them.** Each
  round of archive changed 50 rows and added about 50 distinct pairs, but wrote about 10,000. To
  skip them, the pass must know a chunk's pairs: a map chunk is indexed by value, not by chunk, so
  that means reading every map chunk, or a second index of every pair by chunk (more bytes a
  pair, on every pair, to save the writes of a rare change). Neither is built; the pass writes a
  changed chunk's pairs again.
- **The pairs no longer true stay** (a thing moved out of a chunk): the read asks that chunk and
  finds no row, so the answers are the same (50 things, maps on and off, in each shape), at the
  cost of a chunk read.
- The bytes on disk include the map's write-ahead logs, so they fall when one is checkpointed
  (round 3).
