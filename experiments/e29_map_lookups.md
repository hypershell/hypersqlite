# E29: lookups through the built map

Recorded by `experiments/e29_map_lookups.py` on 2026-12-16.

## Question

Built into the library, does a lookup by a mapped column cost what the probe (E27) measured: about the map chunks asked, whatever the number of data chunks? Do its answers match the store with maps off?

## Method

E27's store and shapes, with the stable id `thing: Mapped[UUID]` and the map's own
rotation set far off, so the experiment says when a map chunk ends. Grown to
1,000, 100,000 sealed chunks of 8 versions and an active one. At
each size the map was emptied and written again by the library's pass into
1, 16, 64, 256 map chunks: the pass run over an equal share of the chunks at a
time (`map_due(limit=)`), the map rotated and its chunk sealed between. The reads are
`db.all(Version.where(Version.thing == x).newest(n))`, every version `newest(2**40)`; **maps
off** is the same store with `store.maps = False`, today's read of an indexed column. Every
answer was compared with it. Cold / warm as in E27: median of 5, a read slower than
0.3 s cold ran once (—). Under the times, the data chunks read and, after +, the map chunks
asked.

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

## Results: churn, 1,000 chunks, cold / warm

The map written by the pass (1 map chunk in 540.71 ms, 16 map chunks in 610.42 ms, 63 map chunks in 1.33 s, 250 map chunks in 5.21 s).

| Read | Rows | maps off | map of 1 | map of 16 | map of 64 | map of 256 |
|---|---|---|---|---|---|---|
| latest, written a moment ago | 1 | 336 µs / 171 µs | 517 µs / 150 µs | 521 µs / 176 µs | 632 µs / 288 µs | 1.03 ms / 645 µs |
| latest 5, written a moment ago | 5 | 740 µs / 232 µs | 1.95 ms / 771 µs | 1.48 ms / 367 µs | 1.51 ms / 447 µs | 1.88 ms / 858 µs |
| every, written a moment ago | 2,002 | 377.59 ms / — | 503.60 ms / — | 486.10 ms / — | 503.56 ms / — | 615.81 ms / — |

Data chunks read + map chunks asked:

| Read | maps off | map of 1 | map of 16 | map of 64 | map of 256 |
|---|---|---|---|---|---|
| latest, written a moment ago | 1 | 1 + 1 | 1 + 1 | 1 + 1 | 1 + 1 |
| latest 5, written a moment ago | 3 | 3 + 2 | 3 + 2 | 3 + 2 | 3 + 2 |
| every, written a moment ago | 1,001 | 1,001 + 2 | 1,001 + 17 | 1,001 + 64 | 1,001 + 251 |

## Results: churn, 100,000 chunks, cold / warm

The map written by the pass (1 map chunk in 73.34 s, 16 map chunks in 56.91 s, 64 map chunks in 57.21 s, 256 map chunks in 67.58 s).

| Read | Rows | maps off | map of 1 | map of 16 | map of 64 | map of 256 |
|---|---|---|---|---|---|---|
| latest, written a moment ago | 1 | 428 µs / 193 µs | 527 µs / 146 µs | 491 µs / 174 µs | 576 µs / 263 µs | 972 µs / 667 µs |
| latest 5, written a moment ago | 5 | 669 µs / 231 µs | 61.66 ms / 61.94 ms | 4.76 ms / 3.50 ms | 2.30 ms / 1.11 ms | 1.97 ms / 954 µs |
| every, written a moment ago | 200,002 | 60.86 s / — | 62.10 s / — | 58.98 s / — | 61.77 s / — | 66.05 s / — |

Data chunks read + map chunks asked:

| Read | maps off | map of 1 | map of 16 | map of 64 | map of 256 |
|---|---|---|---|---|---|
| latest, written a moment ago | 1 | 1 + 1 | 1 + 1 | 1 + 1 | 1 + 1 |
| latest 5, written a moment ago | 3 | 3 + 2 | 3 + 2 | 3 + 2 | 3 + 2 |
| every, written a moment ago | 100,001 | 100,001 + 2 | 100,001 + 17 | 100,001 + 65 | 100,001 + 257 |

## Results: archive, 1,000 chunks, cold / warm

The map written by the pass (1 map chunk in 598.81 ms, 16 map chunks in 819.01 ms, 63 map chunks in 1.97 s, 250 map chunks in 9.19 s).

| Read | Rows | maps off | map of 1 | map of 16 | map of 64 | map of 256 |
|---|---|---|---|---|---|---|
| latest, written a moment ago | 1 | 326 µs / 164 µs | 511 µs / 152 µs | 523 µs / 181 µs | 852 µs / 359 µs | 2.79 ms / 1.30 ms |
| latest 5, written a moment ago | 1 | 362.67 ms / — | 608 µs / 161 µs | 3.12 ms / 324 µs | 19.40 ms / 865 µs | 114.14 ms / 114.81 ms |
| every, written a moment ago | 1 | 575.16 ms / — | 600 µs / 159 µs | 3.07 ms / 317 µs | 16.72 ms / 846 µs | 112.58 ms / 113.52 ms |
| latest, last written in the oldest chunk | 1 | 606.57 ms / — | 950 µs / 212 µs | 3.44 ms / 392 µs | 17.20 ms / 17.92 ms | 111.03 ms / 113.42 ms |
| latest 5, last written in the oldest chunk | 1 | 506.68 ms / — | 986 µs / 220 µs | 3.45 ms / 378 µs | 19.44 ms / 17.83 ms | 110.27 ms / 117.56 ms |
| every, last written in the oldest chunk | 1 | 534.17 ms / — | 947 µs / 211 µs | 3.43 ms / 372 µs | 17.04 ms / 17.92 ms | 116.32 ms / 119.30 ms |

Data chunks read + map chunks asked:

| Read | maps off | map of 1 | map of 16 | map of 64 | map of 256 |
|---|---|---|---|---|---|
| latest, written a moment ago | 1 | 1 + 1 | 1 + 1 | 1 + 1 | 1 + 1 |
| latest 5, written a moment ago | 1,001 | 1 + 2 | 1 + 17 | 1 + 64 | 1 + 251 |
| every, written a moment ago | 1,001 | 1 + 2 | 1 + 17 | 1 + 64 | 1 + 251 |
| latest, last written in the oldest chunk | 1,001 | 2 + 2 | 2 + 17 | 2 + 64 | 2 + 251 |
| latest 5, last written in the oldest chunk | 1,001 | 2 + 2 | 2 + 17 | 2 + 64 | 2 + 251 |
| every, last written in the oldest chunk | 1,001 | 2 + 2 | 2 + 17 | 2 + 64 | 2 + 251 |

## Results: archive, 100,000 chunks, cold / warm

The map written by the pass (1 map chunk in 80.06 s, 16 map chunks in 78.82 s, 64 map chunks in 79.78 s, 256 map chunks in 83.36 s).

| Read | Rows | maps off | map of 1 | map of 16 | map of 64 | map of 256 |
|---|---|---|---|---|---|---|
| latest, written a moment ago | 1 | 423 µs / 196 µs | 538 µs / 144 µs | 476 µs / 169 µs | 589 µs / 267 µs | 953 µs / 647 µs |
| latest 5, written a moment ago | 1 | 54.67 s / — | 619 µs / 157 µs | 3.09 ms / 329 µs | 17.50 ms / 18.04 ms | 105.88 ms / 106.22 ms |
| every, written a moment ago | 1 | 74.70 s / — | 620 µs / 151 µs | 3.09 ms / 313 µs | 16.02 ms / 17.84 ms | 104.64 ms / 104.65 ms |
| latest, last written in the oldest chunk | 1 | 76.38 s / — | 937 µs / 211 µs | 3.40 ms / 370 µs | 16.56 ms / 18.30 ms | 106.81 ms / 106.98 ms |
| latest 5, last written in the oldest chunk | 1 | 76.00 s / — | 1.00 ms / 210 µs | 3.43 ms / 373 µs | 16.41 ms / 18.28 ms | 103.98 ms / 106.86 ms |
| every, last written in the oldest chunk | 1 | 76.67 s / — | 957 µs / 209 µs | 3.39 ms / 371 µs | 16.25 ms / 19.04 ms | 105.53 ms / 111.33 ms |

Data chunks read + map chunks asked:

| Read | maps off | map of 1 | map of 16 | map of 64 | map of 256 |
|---|---|---|---|---|---|
| latest, written a moment ago | 1 | 1 + 1 | 1 + 1 | 1 + 1 | 1 + 1 |
| latest 5, written a moment ago | 100,001 | 1 + 2 | 1 + 17 | 1 + 65 | 1 + 257 |
| every, written a moment ago | 100,001 | 1 + 2 | 1 + 17 | 1 + 65 | 1 + 257 |
| latest, last written in the oldest chunk | 100,001 | 2 + 2 | 2 + 17 | 2 + 65 | 2 + 257 |
| latest 5, last written in the oldest chunk | 100,001 | 2 + 2 | 2 + 17 | 2 + 65 | 2 + 257 |
| every, last written in the oldest chunk | 100,001 | 2 + 2 | 2 + 17 | 2 + 65 | 2 + 257 |

## Results: mixed, 1,000 chunks, cold / warm

The map written by the pass (1 map chunk in 530.58 ms, 16 map chunks in 720.48 ms, 63 map chunks in 1.40 s, 250 map chunks in 5.91 s).

| Read | Rows | maps off | map of 1 | map of 16 | map of 64 | map of 256 |
|---|---|---|---|---|---|---|
| latest, written a moment ago | 1 | 663 µs / 222 µs | 1.38 ms / 454 µs | 1.09 ms / 311 µs | 1.18 ms / 399 µs | 3.06 ms / 1.32 ms |
| latest 5, written a moment ago | 5 | 1.32 ms / 317 µs | 2.43 ms / 631 µs | 2.15 ms / 507 µs | 2.16 ms / 547 µs | 3.71 ms / 1.10 ms |
| every, written a moment ago | 477 | 368.61 ms / — | 205.68 ms / 200.87 ms | 204.15 ms / 201.92 ms | 223.98 ms / 224.32 ms | 331.68 ms / — |
| latest, last written in the oldest chunk | 1 | 471.34 ms / — | 1.22 ms / 225 µs | 3.50 ms / 389 µs | 16.58 ms / 17.52 ms | 106.26 ms / 106.87 ms |
| latest 5, last written in the oldest chunk | 1 | 437.27 ms / — | 943 µs / 211 µs | 3.46 ms / 375 µs | 17.88 ms / 17.44 ms | 104.12 ms / 107.15 ms |
| every, last written in the oldest chunk | 1 | 440.73 ms / — | 1.01 ms / 221 µs | 3.42 ms / 371 µs | 17.74 ms / 17.48 ms | 98.88 ms / 100.95 ms |

Data chunks read + map chunks asked:

| Read | maps off | map of 1 | map of 16 | map of 64 | map of 256 |
|---|---|---|---|---|---|
| latest, written a moment ago | 3 | 2 + 2 | 2 + 2 | 2 + 2 | 2 + 2 |
| latest 5, written a moment ago | 7 | 5 + 2 | 5 + 2 | 5 + 2 | 5 + 3 |
| every, written a moment ago | 1,001 | 420 + 2 | 420 + 17 | 420 + 64 | 420 + 251 |
| latest, last written in the oldest chunk | 1,001 | 2 + 2 | 2 + 17 | 2 + 64 | 2 + 251 |
| latest 5, last written in the oldest chunk | 1,001 | 2 + 2 | 2 + 17 | 2 + 64 | 2 + 251 |
| every, last written in the oldest chunk | 1,001 | 2 + 2 | 2 + 17 | 2 + 64 | 2 + 251 |

## Results: mixed, 100,000 chunks, cold / warm

The map written by the pass (1 map chunk in 83.62 s, 16 map chunks in 85.38 s, 64 map chunks in 76.73 s, 256 map chunks in 82.23 s).

| Read | Rows | maps off | map of 1 | map of 16 | map of 64 | map of 256 |
|---|---|---|---|---|---|---|
| latest, written a moment ago | 1 | 661 µs / 215 µs | 36.49 ms / 34.92 ms | 2.88 ms / 2.08 ms | 1.55 ms / 670 µs | 1.59 ms / 802 µs |
| latest 5, written a moment ago | 5 | 2.16 ms / 482 µs | 38.55 ms / 35.39 ms | 4.56 ms / 2.28 ms | 2.94 ms / 892 µs | 2.86 ms / 1.03 ms |
| every, written a moment ago | 49,659 | 61.07 s / — | 39.69 s / — | 29.55 s / — | 29.44 s / — | 32.53 s / — |
| latest, last written in the oldest chunk | 1 | 82.15 s / — | 1.20 ms / 262 µs | 3.60 ms / 385 µs | 18.35 ms / 18.30 ms | 119.66 ms / 119.95 ms |
| latest 5, last written in the oldest chunk | 1 | 76.50 s / — | 1.39 ms / 215 µs | 3.39 ms / 376 µs | 16.30 ms / 18.60 ms | 116.01 ms / 115.44 ms |
| every, last written in the oldest chunk | 1 | 75.40 s / — | 988 µs / 221 µs | 3.41 ms / 395 µs | 16.53 ms / 18.04 ms | 113.46 ms / 117.70 ms |

Data chunks read + map chunks asked:

| Read | maps off | map of 1 | map of 16 | map of 64 | map of 256 |
|---|---|---|---|---|---|
| latest, written a moment ago | 2 | 2 + 2 | 2 + 2 | 2 + 2 | 2 + 2 |
| latest 5, written a moment ago | 12 | 6 + 2 | 6 + 2 | 6 + 2 | 6 + 2 |
| every, written a moment ago | 100,001 | 43,490 + 2 | 43,490 + 17 | 43,490 + 65 | 43,490 + 257 |
| latest, last written in the oldest chunk | 100,001 | 2 + 2 | 2 + 17 | 2 + 65 | 2 + 257 |
| latest 5, last written in the oldest chunk | 100,001 | 2 + 2 | 2 + 17 | 2 + 65 | 2 + 257 |
| every, last written in the oldest chunk | 100,001 | 2 + 2 | 2 + 17 | 2 + 65 | 2 + 257 |

## Conclusion

- **Every answer through the map matched the store with maps off**, in every shape, size and
  number of map chunks.
- **A thing in few chunks costs the map chunks asked, not the table's chunks.** At 100,000 chunks
  the latest version of a thing last written in the oldest chunk took 75 to 82 s cold with maps
  off; through the map, 1.0 to 1.4 ms with one map chunk, 3.4 ms with 16, 16 to 18 ms with 64,
  104 to 120 ms with 256, the same at 1,000 chunks: about 0.4 ms a map chunk cold, as the probe
  measured (E27: 0.8 ms, 5 to 7 ms, 24 to 30 ms and 101 to 118 ms).
- **Warm, a map chunk costs about 0.02 ms while the chunks a read touches fit the 64 connections
  a thread keeps:** 0.37 ms through 16 map chunks; through 64 at 100,000 chunks (64 map chunks and
  two data chunks), warm was cold, 18 ms; through 256, always cold.
- **A thing in nearly every chunk reads slower through a large map chunk.** Maps off, newest N of
  such a thing stops after a few chunks (0.4 to 2.2 ms). Through the map the read first takes
  every pair of the value from the map chunk that names its newest chunk: with all of a churn
  thing's 100,000 pairs in one map chunk, the latest five took 62 ms; a mixed hot thing's latest,
  36 ms. With 64 or 256 map chunks the cost falls to 1.6 to 3 ms. The map's default rotation,
  64M, holds about half a million pairs a chunk, so a map of this size is one or two chunks: the
  read of a rarely written thing at its fastest, the read of a constantly written one at its
  slowest.
- **Every version of a hot thing reads the chunks that hold it:** a mixed hot thing in 43% of
  100,000 chunks, 30 to 40 s against 61 s with maps off; a churn thing in every chunk, no saving.
- **The active map chunk is always asked** (rule 7), so a read of a thing not in the newest chunks
  asks one more map chunk than the map has sealed, empty or not.
- **Writing the map**, one chunk of 8 versions at a time, took 0.5 to 0.8 s for 1,000 chunks and
  57 to 85 s for 100,000: about 0.6 to 0.8 ms a chunk, of which its pairs, at about 21 µs
  each (E31), are a fraction.
