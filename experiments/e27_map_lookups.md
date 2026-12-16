# E27: a lookup by stable id with a chunk map

Recorded by `experiments/e27_map_lookups.py` on 2026-12-16.

## Question

Does a chunk map make a lookup by a stable id independent of the number of chunks, and what does it cost against the number of map chunks? Kept in a hyper table of its own, or as one table in index.db?

## Method

An append-only store of versions: `Version(Hyper)` with `thing: Indexed[UUID]`
(the stable id) and a 32-byte `body`, rotated every minute of an injected clock, 8 versions
a chunk. Three shapes: **churn**, four things with two versions each in every chunk; **archive**,
every version a new thing except one in sixteen, a second version of a thing from the last 100
chunks; **mixed**, a quarter of the versions from four hot things, the rest cold things written
once or twice. Each grown to 1,000, 10,000, 100,000 sealed chunks and an
active one. At each size the pairs were written by the prototype's `map_due` into maps of
1, 4, 16, 64, 256 chunks (a hyper table with `value: Indexed[UUID]`, `chunk`, and
`top: Stat[UUID]`, the named chunk's largest key; the last map chunk active) and into one
WITHOUT ROWID table in index.db keyed (value, top, chunk). Every chunk was marked.

A read asks the map sources newest first and reads the named chunks by largest key descending
through the store's own executor, stopping as newest N does today. **Today** is
`db.all(Version.where(Version.thing == x).newest(n))` with the column indexed and no map; every
version is `newest(2**40)`. Times are cold / warm: cold closes every read connection first,
warm runs the same read just before. Median of 5; a read whose cold run takes over
0.3 s ran once, with no warm time (—), as it reads far more chunks than the 64 connections a
thread keeps. Every answer of every design equalled today's, rows and order.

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

4,000 pairs for 8,000 sealed versions.

| Read | Rows | today | index.db | map of 1 | map of 4 | map of 16 | map of 64 | map of 256 |
|---|---|---|---|---|---|---|---|---|
| latest, written a moment ago | 1 | 525 µs / 162 µs | 296 µs / 49 µs | 1.06 ms / 484 µs | 684 µs / 170 µs | 642 µs / 104 µs | 630 µs / 141 µs | 743 µs / 379 µs |
| latest 5, written a moment ago | 5 | 1.18 ms / 236 µs | 875 µs / 89 µs | 1.65 ms / 548 µs | 1.37 ms / 225 µs | 1.24 ms / 165 µs | 1.23 ms / 184 µs | 1.36 ms / 434 µs |
| every, written a moment ago | 2002 | 425.16 ms / — | 380.20 ms / — | 400.03 ms / — | 387.01 ms / — | 394.41 ms / — | 411.16 ms / — | 479.28 ms / — |

Chunks read (data + map chunks asked, or one index search):

| Read | today | index.db | map of 1 | map of 4 | map of 16 | map of 64 | map of 256 |
|---|---|---|---|---|---|---|---|
| latest, written a moment ago | 1 | 1 + 1 | 1 + 1 | 1 + 1 | 1 + 1 | 1 + 1 | 1 + 1 |
| latest 5, written a moment ago | 3 | 3 + 1 | 3 + 1 | 3 + 1 | 3 + 1 | 3 + 1 | 3 + 1 |
| every, written a moment ago | 1,001 | 1,001 + 1 | 1,001 + 1 | 1,001 + 4 | 1,001 + 16 | 1,001 + 63 | 1,001 + 250 |

## Results: churn, 10,000 chunks, cold / warm

40,000 pairs for 80,000 sealed versions.

| Read | Rows | today | index.db | map of 1 | map of 4 | map of 16 | map of 64 | map of 256 |
|---|---|---|---|---|---|---|---|---|
| latest, written a moment ago | 1 | 545 µs / 157 µs | 313 µs / 50 µs | 5.82 ms / 5.07 ms | 1.79 ms / 1.09 ms | 890 µs / 332 µs | 736 µs / 181 µs | 759 µs / 384 µs |
| latest 5, written a moment ago | 5 | 1.09 ms / 227 µs | 888 µs / 90 µs | 6.29 ms / 5.06 ms | 2.37 ms / 1.13 ms | 1.46 ms / 381 µs | 1.28 ms / 226 µs | 1.33 ms / 423 µs |
| every, written a moment ago | 20002 | 5.22 s / — | 5.52 s / — | 5.13 s / — | 4.84 s / — | 4.90 s / — | 4.83 s / — | 4.96 s / — |

Chunks read (data + map chunks asked, or one index search):

| Read | today | index.db | map of 1 | map of 4 | map of 16 | map of 64 | map of 256 |
|---|---|---|---|---|---|---|---|
| latest, written a moment ago | 1 | 1 + 1 | 1 + 1 | 1 + 1 | 1 + 1 | 1 + 1 | 1 + 1 |
| latest 5, written a moment ago | 3 | 3 + 1 | 3 + 1 | 3 + 1 | 3 + 1 | 3 + 1 | 3 + 1 |
| every, written a moment ago | 10,001 | 10,001 + 1 | 10,001 + 1 | 10,001 + 4 | 10,001 + 16 | 10,001 + 64 | 10,001 + 250 |

## Results: churn, 100,000 chunks, cold / warm

400,000 pairs for 800,000 sealed versions.

| Read | Rows | today | index.db | map of 1 | map of 4 | map of 16 | map of 64 | map of 256 |
|---|---|---|---|---|---|---|---|---|
| latest, written a moment ago | 1 | 524 µs / 164 µs | 299 µs / 47 µs | 64.01 ms / 66.82 ms | 14.72 ms / 13.81 ms | 3.91 ms / 3.13 ms | 1.36 ms / 758 µs | 889 µs / 485 µs |
| latest 5, written a moment ago | 5 | 1.05 ms / 213 µs | 866 µs / 88 µs | 64.71 ms / 63.80 ms | 15.99 ms / 14.04 ms | 4.50 ms / 3.19 ms | 1.90 ms / 804 µs | 1.45 ms / 529 µs |
| every, written a moment ago | 200002 | 63.08 s / — | 71.10 s / — | 74.87 s / — | 73.72 s / — | 70.42 s / — | 70.48 s / — | 71.42 s / — |

Chunks read (data + map chunks asked, or one index search):

| Read | today | index.db | map of 1 | map of 4 | map of 16 | map of 64 | map of 256 |
|---|---|---|---|---|---|---|---|
| latest, written a moment ago | 1 | 1 + 1 | 1 + 1 | 1 + 1 | 1 + 1 | 1 + 1 | 1 + 1 |
| latest 5, written a moment ago | 3 | 3 + 1 | 3 + 1 | 3 + 1 | 3 + 1 | 3 + 1 | 3 + 1 |
| every, written a moment ago | 100,001 | 100,001 + 1 | 100,001 + 1 | 100,001 + 4 | 100,001 + 16 | 100,001 + 64 | 100,001 + 256 |

## Results: archive, 1,000 chunks, cold / warm

8,000 pairs for 8,000 sealed versions.

| Read | Rows | today | index.db | map of 1 | map of 4 | map of 16 | map of 64 | map of 256 |
|---|---|---|---|---|---|---|---|---|
| latest, written a moment ago | 1 | 479 µs / 160 µs | 289 µs / 40 µs | 559 µs / 53 µs | 570 µs / 60 µs | 592 µs / 76 µs | 636 µs / 134 µs | 727 µs / 361 µs |
| latest 5, written a moment ago | 1 | 520.90 ms / — | 377 µs / 39 µs | 582 µs / 56 µs | 1.40 ms / 112 µs | 5.04 ms / 341 µs | 22.80 ms / 1.30 ms | 105.14 ms / 109.02 ms |
| every, written a moment ago | 1 | 493.70 ms / — | 299 µs / 41 µs | 553 µs / 49 µs | 1.43 ms / 115 µs | 5.08 ms / 344 µs | 23.59 ms / 1.26 ms | 110.24 ms / 110.49 ms |
| latest, last written in the oldest chunk | 1 | 462.04 ms / — | 575 µs / 60 µs | 828 µs / 74 µs | 1.70 ms / 134 µs | 5.31 ms / 364 µs | 24.18 ms / 1.60 ms | 106.89 ms / 108.50 ms |
| latest 5, last written in the oldest chunk | 1 | 435.75 ms / — | 590 µs / 59 µs | 813 µs / 75 µs | 1.69 ms / 130 µs | 6.39 ms / 362 µs | 23.50 ms / 1.58 ms | 103.35 ms / 107.52 ms |
| every, last written in the oldest chunk | 1 | 461.89 ms / — | 556 µs / 56 µs | 818 µs / 72 µs | 1.69 ms / 128 µs | 6.29 ms / 354 µs | 23.69 ms / 1.57 ms | 101.46 ms / 107.24 ms |

Chunks read (data + map chunks asked, or one index search):

| Read | today | index.db | map of 1 | map of 4 | map of 16 | map of 64 | map of 256 |
|---|---|---|---|---|---|---|---|
| latest, written a moment ago | 1 | 1 + 1 | 1 + 1 | 1 + 1 | 1 + 1 | 1 + 1 | 1 + 1 |
| latest 5, written a moment ago | 1,001 | 1 + 1 | 1 + 1 | 1 + 4 | 1 + 16 | 1 + 63 | 1 + 250 |
| every, written a moment ago | 1,001 | 1 + 1 | 1 + 1 | 1 + 4 | 1 + 16 | 1 + 63 | 1 + 250 |
| latest, last written in the oldest chunk | 1,001 | 2 + 1 | 2 + 1 | 2 + 4 | 2 + 16 | 2 + 63 | 2 + 250 |
| latest 5, last written in the oldest chunk | 1,001 | 2 + 1 | 2 + 1 | 2 + 4 | 2 + 16 | 2 + 63 | 2 + 250 |
| every, last written in the oldest chunk | 1,001 | 2 + 1 | 2 + 1 | 2 + 4 | 2 + 16 | 2 + 63 | 2 + 250 |

## Results: archive, 10,000 chunks, cold / warm

80,000 pairs for 80,000 sealed versions.

| Read | Rows | today | index.db | map of 1 | map of 4 | map of 16 | map of 64 | map of 256 |
|---|---|---|---|---|---|---|---|---|
| latest, written a moment ago | 1 | 481 µs / 166 µs | 306 µs / 40 µs | 618 µs / 53 µs | 599 µs / 63 µs | 599 µs / 75 µs | 649 µs / 133 µs | 751 µs / 355 µs |
| latest 5, written a moment ago | 1 | 5.35 s / — | 316 µs / 46 µs | 567 µs / 53 µs | 1.44 ms / 118 µs | 5.87 ms / 344 µs | 23.58 ms / 23.73 ms | 105.95 ms / 106.77 ms |
| every, written a moment ago | 1 | 5.03 s / — | 305 µs / 40 µs | 706 µs / 55 µs | 1.43 ms / 111 µs | 5.19 ms / 351 µs | 24.69 ms / 21.22 ms | 104.70 ms / 107.05 ms |
| latest, last written in the oldest chunk | 1 | 4.77 s / — | 633 µs / 63 µs | 953 µs / 73 µs | 1.74 ms / 130 µs | 5.35 ms / 378 µs | 26.34 ms / 21.92 ms | 108.94 ms / 113.37 ms |
| latest 5, last written in the oldest chunk | 1 | 4.94 s / — | 616 µs / 57 µs | 860 µs / 77 µs | 1.88 ms / 131 µs | 5.41 ms / 374 µs | 27.16 ms / 21.89 ms | 107.71 ms / 109.66 ms |
| every, last written in the oldest chunk | 1 | 4.79 s / — | 585 µs / 58 µs | 1.10 ms / 67 µs | 1.77 ms / 128 µs | 5.30 ms / 362 µs | 26.22 ms / 22.77 ms | 106.46 ms / 108.18 ms |

Chunks read (data + map chunks asked, or one index search):

| Read | today | index.db | map of 1 | map of 4 | map of 16 | map of 64 | map of 256 |
|---|---|---|---|---|---|---|---|
| latest, written a moment ago | 1 | 1 + 1 | 1 + 1 | 1 + 1 | 1 + 1 | 1 + 1 | 1 + 1 |
| latest 5, written a moment ago | 10,001 | 1 + 1 | 1 + 1 | 1 + 4 | 1 + 16 | 1 + 64 | 1 + 250 |
| every, written a moment ago | 10,001 | 1 + 1 | 1 + 1 | 1 + 4 | 1 + 16 | 1 + 64 | 1 + 250 |
| latest, last written in the oldest chunk | 10,001 | 2 + 1 | 2 + 1 | 2 + 4 | 2 + 16 | 2 + 64 | 2 + 250 |
| latest 5, last written in the oldest chunk | 10,001 | 2 + 1 | 2 + 1 | 2 + 4 | 2 + 16 | 2 + 64 | 2 + 250 |
| every, last written in the oldest chunk | 10,001 | 2 + 1 | 2 + 1 | 2 + 4 | 2 + 16 | 2 + 64 | 2 + 250 |

## Results: archive, 100,000 chunks, cold / warm

800,000 pairs for 800,000 sealed versions.

| Read | Rows | today | index.db | map of 1 | map of 4 | map of 16 | map of 64 | map of 256 |
|---|---|---|---|---|---|---|---|---|
| latest, written a moment ago | 1 | 555 µs / 173 µs | 285 µs / 42 µs | 578 µs / 53 µs | 602 µs / 60 µs | 615 µs / 71 µs | 652 µs / 131 µs | 745 µs / 365 µs |
| latest 5, written a moment ago | 1 | 74.98 s / — | 304 µs / 43 µs | 555 µs / 53 µs | 1.46 ms / 115 µs | 6.27 ms / 331 µs | 26.96 ms / 21.63 ms | 118.28 ms / 117.27 ms |
| every, written a moment ago | 1 | 79.61 s / — | 296 µs / 39 µs | 737 µs / 55 µs | 1.46 ms / 116 µs | 5.69 ms / 350 µs | 25.64 ms / 22.05 ms | 106.57 ms / 109.38 ms |
| latest, last written in the oldest chunk | 1 | 76.72 s / — | 573 µs / 59 µs | 827 µs / 68 µs | 1.71 ms / 125 µs | 5.30 ms / 361 µs | 26.84 ms / 22.47 ms | 109.13 ms / 110.69 ms |
| latest 5, last written in the oldest chunk | 1 | 76.68 s / — | 584 µs / 62 µs | 840 µs / 69 µs | 1.71 ms / 141 µs | 6.79 ms / 356 µs | 26.74 ms / 22.72 ms | 109.14 ms / 109.26 ms |
| every, last written in the oldest chunk | 1 | 76.70 s / — | 584 µs / 61 µs | 842 µs / 71 µs | 1.73 ms / 139 µs | 5.40 ms / 362 µs | 26.78 ms / 22.64 ms | 111.33 ms / 116.73 ms |

Chunks read (data + map chunks asked, or one index search):

| Read | today | index.db | map of 1 | map of 4 | map of 16 | map of 64 | map of 256 |
|---|---|---|---|---|---|---|---|
| latest, written a moment ago | 1 | 1 + 1 | 1 + 1 | 1 + 1 | 1 + 1 | 1 + 1 | 1 + 1 |
| latest 5, written a moment ago | 100,001 | 1 + 1 | 1 + 1 | 1 + 4 | 1 + 16 | 1 + 64 | 1 + 256 |
| every, written a moment ago | 100,001 | 1 + 1 | 1 + 1 | 1 + 4 | 1 + 16 | 1 + 64 | 1 + 256 |
| latest, last written in the oldest chunk | 100,001 | 2 + 1 | 2 + 1 | 2 + 4 | 2 + 16 | 2 + 64 | 2 + 256 |
| latest 5, last written in the oldest chunk | 100,001 | 2 + 1 | 2 + 1 | 2 + 4 | 2 + 16 | 2 + 64 | 2 + 256 |
| every, last written in the oldest chunk | 100,001 | 2 + 1 | 2 + 1 | 2 + 4 | 2 + 16 | 2 + 64 | 2 + 256 |

## Results: mixed, 1,000 chunks, cold / warm

7,749 pairs for 8,000 sealed versions.

| Read | Rows | today | index.db | map of 1 | map of 4 | map of 16 | map of 64 | map of 256 |
|---|---|---|---|---|---|---|---|---|
| latest, written a moment ago | 1 | 1.09 ms / 224 µs | 563 µs / 66 µs | 1.12 ms / 253 µs | 919 µs / 136 µs | 879 µs / 108 µs | 919 µs / 155 µs | 1.03 ms / 392 µs |
| latest 5, written a moment ago | 5 | 2.21 ms / 306 µs | 1.37 ms / 121 µs | 1.94 ms / 317 µs | 1.72 ms / 189 µs | 1.76 ms / 175 µs | 1.77 ms / 210 µs | 2.02 ms / 456 µs |
| every, written a moment ago | 477 | 520.63 ms / — | 190.66 ms / 167.77 ms | 179.05 ms / 160.33 ms | 189.58 ms / 189.62 ms | 202.86 ms / 213.97 ms | 225.93 ms / 236.28 ms | 330.17 ms / 331.90 ms |
| latest, last written in the oldest chunk | 1 | 503.09 ms / — | 610 µs / 60 µs | 910 µs / 75 µs | 1.78 ms / 131 µs | 5.79 ms / 364 µs | 25.39 ms / 1.61 ms | 109.10 ms / 110.59 ms |
| latest 5, last written in the oldest chunk | 1 | 460.14 ms / — | 571 µs / 59 µs | 871 µs / 68 µs | 1.77 ms / 139 µs | 6.36 ms / 354 µs | 26.08 ms / 1.63 ms | 107.79 ms / 109.82 ms |
| every, last written in the oldest chunk | 1 | 459.82 ms / — | 577 µs / 56 µs | 916 µs / 67 µs | 1.75 ms / 127 µs | 7.01 ms / 349 µs | 25.84 ms / 1.57 ms | 108.18 ms / 110.79 ms |

Chunks read (data + map chunks asked, or one index search):

| Read | today | index.db | map of 1 | map of 4 | map of 16 | map of 64 | map of 256 |
|---|---|---|---|---|---|---|---|
| latest, written a moment ago | 3 | 2 + 1 | 2 + 1 | 2 + 1 | 2 + 1 | 2 + 1 | 2 + 1 |
| latest 5, written a moment ago | 7 | 5 + 1 | 5 + 1 | 5 + 1 | 5 + 1 | 5 + 1 | 5 + 2 |
| every, written a moment ago | 1,001 | 420 + 1 | 420 + 1 | 420 + 4 | 420 + 16 | 420 + 63 | 420 + 250 |
| latest, last written in the oldest chunk | 1,001 | 2 + 1 | 2 + 1 | 2 + 4 | 2 + 16 | 2 + 63 | 2 + 250 |
| latest 5, last written in the oldest chunk | 1,001 | 2 + 1 | 2 + 1 | 2 + 4 | 2 + 16 | 2 + 63 | 2 + 250 |
| every, last written in the oldest chunk | 1,001 | 2 + 1 | 2 + 1 | 2 + 4 | 2 + 16 | 2 + 63 | 2 + 250 |

## Results: mixed, 10,000 chunks, cold / warm

77,540 pairs for 80,000 sealed versions.

| Read | Rows | today | index.db | map of 1 | map of 4 | map of 16 | map of 64 | map of 256 |
|---|---|---|---|---|---|---|---|---|
| latest, written a moment ago | 1 | 478 µs / 161 µs | 298 µs / 49 µs | 3.93 ms / 3.07 ms | 1.27 ms / 543 µs | 910 µs / 207 µs | 677 µs / 164 µs | 766 µs / 377 µs |
| latest 5, written a moment ago | 5 | 2.60 ms / 340 µs | 1.15 ms / 106 µs | 4.91 ms / 3.09 ms | 2.23 ms / 600 µs | 1.60 ms / 257 µs | 1.54 ms / 216 µs | 1.61 ms / 441 µs |
| every, written a moment ago | 4979 | 8.24 s / — | 2.06 s / — | 2.26 s / — | 2.07 s / — | 2.12 s / — | 2.08 s / — | 2.29 s / — |
| latest, last written in the oldest chunk | 1 | 4.92 s / — | 594 µs / 59 µs | 885 µs / 78 µs | 1.78 ms / 137 µs | 5.72 ms / 373 µs | 24.44 ms / 22.34 ms | 106.23 ms / 109.10 ms |
| latest 5, last written in the oldest chunk | 1 | 4.88 s / — | 586 µs / 56 µs | 835 µs / 71 µs | 1.78 ms / 136 µs | 5.39 ms / 360 µs | 25.86 ms / 22.61 ms | 109.53 ms / 108.47 ms |
| every, last written in the oldest chunk | 1 | 4.81 s / — | 570 µs / 58 µs | 1.09 ms / 72 µs | 1.76 ms / 129 µs | 5.46 ms / 374 µs | 27.99 ms / 22.89 ms | 106.03 ms / 108.51 ms |

Chunks read (data + map chunks asked, or one index search):

| Read | today | index.db | map of 1 | map of 4 | map of 16 | map of 64 | map of 256 |
|---|---|---|---|---|---|---|---|
| latest, written a moment ago | 1 | 1 + 1 | 1 + 1 | 1 + 1 | 1 + 1 | 1 + 1 | 1 + 1 |
| latest 5, written a moment ago | 8 | 4 + 1 | 4 + 1 | 4 + 1 | 4 + 1 | 4 + 1 | 4 + 1 |
| every, written a moment ago | 10,001 | 4,366 + 1 | 4,366 + 1 | 4,366 + 4 | 4,366 + 16 | 4,366 + 64 | 4,366 + 250 |
| latest, last written in the oldest chunk | 10,001 | 2 + 1 | 2 + 1 | 2 + 4 | 2 + 16 | 2 + 64 | 2 + 250 |
| latest 5, last written in the oldest chunk | 10,001 | 2 + 1 | 2 + 1 | 2 + 4 | 2 + 16 | 2 + 64 | 2 + 250 |
| every, last written in the oldest chunk | 10,001 | 2 + 1 | 2 + 1 | 2 + 4 | 2 + 16 | 2 + 64 | 2 + 250 |

## Results: mixed, 100,000 chunks, cold / warm

775,158 pairs for 800,000 sealed versions.

| Read | Rows | today | index.db | map of 1 | map of 4 | map of 16 | map of 64 | map of 256 |
|---|---|---|---|---|---|---|---|---|
| latest, written a moment ago | 1 | 851 µs / 187 µs | 579 µs / 67 µs | 39.71 ms / 38.62 ms | 9.20 ms / 8.28 ms | 2.78 ms / 1.83 ms | 1.35 ms / 443 µs | 1.14 ms / 436 µs |
| latest 5, written a moment ago | 5 | 3.77 ms / 433 µs | 1.68 ms / 136 µs | 42.15 ms / 38.79 ms | 11.01 ms / 8.66 ms | 4.52 ms / 1.94 ms | 2.63 ms / 519 µs | 2.24 ms / 532 µs |
| every, written a moment ago | 49659 | 65.43 s / — | 22.02 s / — | 27.69 s / — | 22.49 s / — | 22.97 s / — | 21.61 s / — | 22.54 s / — |
| latest, last written in the oldest chunk | 1 | 71.72 s / — | 556 µs / 59 µs | 857 µs / 65 µs | 1.72 ms / 125 µs | 5.28 ms / 379 µs | 29.55 ms / 22.44 ms | 106.16 ms / 107.67 ms |
| latest 5, last written in the oldest chunk | 1 | 76.39 s / — | 560 µs / 60 µs | 845 µs / 71 µs | 1.75 ms / 132 µs | 6.89 ms / 364 µs | 25.63 ms / 23.04 ms | 107.32 ms / 107.59 ms |
| every, last written in the oldest chunk | 1 | 76.02 s / — | 587 µs / 57 µs | 830 µs / 66 µs | 1.76 ms / 142 µs | 6.64 ms / 366 µs | 26.41 ms / 21.90 ms | 110.05 ms / 114.20 ms |

Chunks read (data + map chunks asked, or one index search):

| Read | today | index.db | map of 1 | map of 4 | map of 16 | map of 64 | map of 256 |
|---|---|---|---|---|---|---|---|
| latest, written a moment ago | 2 | 2 + 1 | 2 + 1 | 2 + 1 | 2 + 1 | 2 + 1 | 2 + 1 |
| latest 5, written a moment ago | 12 | 6 + 1 | 6 + 1 | 6 + 1 | 6 + 1 | 6 + 1 | 6 + 1 |
| every, written a moment ago | 100,001 | 43,490 + 1 | 43,490 + 1 | 43,490 + 4 | 43,490 + 16 | 43,490 + 64 | 43,490 + 256 |
| latest, last written in the oldest chunk | 100,001 | 2 + 1 | 2 + 1 | 2 + 4 | 2 + 16 | 2 + 64 | 2 + 256 |
| latest 5, last written in the oldest chunk | 100,001 | 2 + 1 | 2 + 1 | 2 + 4 | 2 + 16 | 2 + 64 | 2 + 256 |
| every, last written in the oldest chunk | 100,001 | 2 + 1 | 2 + 1 | 2 + 4 | 2 + 16 | 2 + 64 | 2 + 256 |

## Results: building

Store build time so far, and the time to write and mark every pair from a listing already taken (the first map also lists each chunk):

| Shape | Chunks | store so far | index.db | map of 1 | map of 4 | map of 16 | map of 64 | map of 256 |
|---|---|---|---|---|---|---|---|---|
| churn | 1,000 | 2.67 s | 79.51 ms | 649.92 ms | 357.94 ms | 395.95 ms | 507.07 ms | 899.73 ms |
| churn | 10,000 | 34.00 s | 850.23 ms | 6.17 s | 3.39 s | 3.54 s | 4.33 s | 4.88 s |
| churn | 100,000 | 354.08 s | 8.64 s | 112.57 s | 33.18 s | 33.30 s | 35.30 s | 42.55 s |
| archive | 1,000 | 2.61 s | 107.16 ms | 693.02 ms | 406.68 ms | 418.89 ms | 517.41 ms | 1.34 s |
| archive | 10,000 | 40.40 s | 1.42 s | 7.31 s | 4.12 s | 4.11 s | 4.68 s | 5.36 s |
| archive | 100,000 | 362.50 s | 24.91 s | 145.48 s | 47.81 s | 42.88 s | 42.61 s | 47.94 s |
| mixed | 1,000 | 2.75 s | 106.63 ms | 698.89 ms | 389.41 ms | 458.41 ms | 538.55 ms | 916.09 ms |
| mixed | 10,000 | 50.02 s | 1.32 s | 7.19 s | 4.07 s | 4.09 s | 4.62 s | 5.51 s |
| mixed | 100,000 | 377.09 s | 21.75 s | 143.47 s | 47.22 s | 42.16 s | 42.18 s | 47.77 s |

## Conclusion

- **Today a lookup by stable id reads back through the chunks.** The latest version of a thing
  last written in the oldest of 100,000 chunks took 72 to 77 s cold. So did the latest five of a
  thing with fewer than five versions, wherever it was written: newest N cannot stop before it
  holds N rows.
- **With every chunk marked, a lookup reads the chunks that hold the thing and the active one**,
  whatever the number of chunks: two data chunks for a thing written once. Through index.db
  that took 0.3 to 0.6 ms cold at every size, one search. Through a map in a hyper table it
  costs the map chunks asked, about 0.4 ms each cold: 0.8 ms with one map chunk, 1.7 ms with 4,
  5 to 7 ms with 16, 24 to 30 ms with 64, 101 to 118 ms with 256.
- **Warm, a map chunk costs about 0.02 ms while the chunks a read touches fit the 64
  connections a thread keeps.** With 64 map chunks at 1,000 data chunks, warm was 1.6 ms; at
  100,000, the 64 map chunks and two data chunks did not fit, every read reopened them, and warm
  was cold (22 ms).
- **A thing in nearly every chunk** (churn, and mixed's hot things): today newest N already stops
  early (0.5 to 1 ms). A map chunk as sketched, its value indexed alone, hands back every pair
  of the value before the read can take the newest: with all 100,000 of a churn thing's pairs
  in one map chunk the latest version took 64 ms, over 256 map chunks 0.9 ms. index.db streams
  the pairs newest first along its (value, top, chunk) key and took 0.3 ms; a map chunk keyed
  the same way would too.
- **Every version of a thing in many chunks** costs the chunks that hold it: a hot thing in 43%
  of 100,000 chunks, 22 s against 65 s today; a churn thing in every chunk, no saving.
- **A read must be able to stop before asking a map chunk.** Before each map chunk the read hands
  the executor a stand-in with no file whose reach is the newest key that map chunk can name, so
  newest N stops there once it holds N newer rows. Without it, the latest version of a thing
  written a moment ago asked all 256 map chunks (110 ms); with it, 0.7 ms, as today.
- **So the map makes a lookup by stable id independent of the table's chunks, and dependent on
  the map's own.** A map in a hyper table wants few chunks, keyed (value, top, chunk), well
  under a thread's connections; one table in index.db needs no such care.
