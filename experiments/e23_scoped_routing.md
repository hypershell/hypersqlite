# E23: routing for a role whose scope hides rows

Recorded by `experiments/e23_scoped_routing.py` on 2026-12-13.

## Question

A role whose scope reads a column other than the key takes an aggregate's route from the time
window: the routing rule counts every row of the window's chunks, however few of them the scope
keeps. On E21's points where the split or the whole query in DuckDB won with no scope, does that
route still win under an owner scope that keeps about 1% or 10% of each chunk's rows, with the
scope column indexed and not? If these roles gain nothing from DuckDB, sending their aggregates
to SQLite alone would cost nothing.

## Method

E21's stores, built again with two tables holding the same rows: sealed chunks of 1,000, 10,000
and 100,000 rows one minute apart with fresh replicas, and a live chunk of as many rows. The
owner column is a `Stat` in both tables and indexed in one. Owners are drawn with weights 1, 10
and 89 (three others), so a scope `owner == 'p1'` keeps about 1% of the rows and
`owner == 'p10'` about 10%. Two roles, one for each scope, on both tables. The query is E21's: a
count, sum and mean of a REAL column grouped by status, over the newest c sealed chunks and the
live one (E21, part 3) or the newest c sealed chunks alone (E21, part 1), at E21's points where
the split, or DuckDB forced, won. The live chunk is always kept, so the route the role takes is
the split in both; with the window ending before the live chunk, its SQLite part reads no row.
Each through `RoleStore.all`, as the role routes it and forced onto SQLite, under the default
rule (250,000 rows + 0 a chunk) and 4 workers. Median of 7 after
one warm-up; both routes checked to give the same counts.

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

## Results: the window reaches the live chunk (ms)

| rows a chunk | sealed chunks | rows in the window | scope keeps | owner indexed | rows kept | route | SQLite alone | route from the window | SQLite / route |
|---|---|---|---|---|---|---|---|---|---|
| 1,000 | 256 | 257,000 | 1% | no | 2,543 | split | 109.3 | 71.8 | 1.52 |
| 1,000 | 256 | 257,000 | 10% | no | 25,726 | split | 111.7 | 73.1 | 1.53 |
| 1,000 | 256 | 257,000 | 1% | yes | 2,543 | split | 79.3 | 73.1 | 1.09 |
| 1,000 | 256 | 257,000 | 10% | yes | 25,726 | split | 85.7 | 71.3 | 1.20 |
| 1,000 | 512 | 513,000 | 1% | no | 5,087 | split | 265.4 | 135.9 | 1.95 |
| 1,000 | 512 | 513,000 | 10% | no | 51,385 | split | 268.6 | 140.2 | 1.92 |
| 1,000 | 512 | 513,000 | 1% | yes | 5,087 | split | 201.8 | 134.0 | 1.51 |
| 1,000 | 512 | 513,000 | 10% | yes | 51,385 | split | 202.7 | 132.9 | 1.53 |
| 10,000 | 128 | 1,290,000 | 1% | no | 12,878 | split | 59.6 | 45.3 | 1.31 |
| 10,000 | 128 | 1,290,000 | 10% | no | 128,796 | split | 61.0 | 45.3 | 1.35 |
| 10,000 | 128 | 1,290,000 | 1% | yes | 12,878 | split | 35.1 | 45.4 | 0.77 |
| 10,000 | 128 | 1,290,000 | 10% | yes | 128,796 | split | 39.4 | 46.2 | 0.85 |
| 100,000 | 4 | 500,000 | 1% | no | 4,884 | split | 31.0 | 27.8 | 1.11 |
| 100,000 | 4 | 500,000 | 10% | no | 50,182 | split | 31.1 | 27.9 | 1.11 |
| 100,000 | 4 | 500,000 | 1% | yes | 4,884 | split | 2.9 | 14.2 | 0.20 |
| 100,000 | 4 | 500,000 | 10% | yes | 50,182 | split | 9.8 | 18.3 | 0.54 |
| 100,000 | 8 | 900,000 | 1% | no | 8,835 | split | 47.1 | 28.9 | 1.63 |
| 100,000 | 8 | 900,000 | 10% | no | 90,126 | split | 48.6 | 29.7 | 1.64 |
| 100,000 | 8 | 900,000 | 1% | yes | 8,835 | split | 4.7 | 15.8 | 0.29 |
| 100,000 | 8 | 900,000 | 10% | yes | 90,126 | split | 15.0 | 20.2 | 0.74 |
| 100,000 | 16 | 1,700,000 | 1% | no | 16,830 | split | 79.9 | 32.8 | 2.44 |
| 100,000 | 16 | 1,700,000 | 10% | no | 170,188 | split | 82.0 | 33.7 | 2.44 |
| 100,000 | 16 | 1,700,000 | 1% | yes | 16,830 | split | 8.2 | 18.6 | 0.44 |
| 100,000 | 16 | 1,700,000 | 10% | yes | 170,188 | split | 25.6 | 23.5 | 1.09 |
| 100,000 | 32 | 3,300,000 | 1% | no | 32,571 | split | 146.5 | 37.0 | 3.96 |
| 100,000 | 32 | 3,300,000 | 10% | no | 330,372 | split | 149.7 | 39.8 | 3.76 |
| 100,000 | 32 | 3,300,000 | 1% | yes | 32,571 | split | 15.3 | 24.4 | 0.63 |
| 100,000 | 32 | 3,300,000 | 10% | yes | 330,372 | split | 46.1 | 28.9 | 1.59 |

## Results: the window ends before the live chunk (ms)

| rows a chunk | sealed chunks | rows in the window | scope keeps | owner indexed | rows kept | route | SQLite alone | route from the window | SQLite / route |
|---|---|---|---|---|---|---|---|---|---|
| 1,000 | 256 | 256,000 | 1% | no | 2,526 | split | 102.1 | 71.7 | 1.42 |
| 1,000 | 256 | 256,000 | 10% | no | 25,623 | split | 108.4 | 73.3 | 1.48 |
| 1,000 | 256 | 256,000 | 1% | yes | 2,526 | split | 83.1 | 71.1 | 1.17 |
| 1,000 | 256 | 256,000 | 10% | yes | 25,623 | split | 88.4 | 77.7 | 1.14 |
| 1,000 | 512 | 512,000 | 1% | no | 5,070 | split | 232.3 | 133.1 | 1.75 |
| 1,000 | 512 | 512,000 | 10% | no | 51,282 | split | 231.2 | 136.1 | 1.70 |
| 1,000 | 512 | 512,000 | 1% | yes | 5,070 | split | 187.7 | 132.5 | 1.42 |
| 1,000 | 512 | 512,000 | 10% | yes | 51,282 | split | 206.8 | 130.9 | 1.58 |
| 10,000 | 128 | 1,280,000 | 1% | no | 12,775 | split | 54.0 | 44.5 | 1.21 |
| 10,000 | 128 | 1,280,000 | 10% | no | 127,793 | split | 54.5 | 46.1 | 1.18 |
| 10,000 | 128 | 1,280,000 | 1% | yes | 12,775 | split | 37.0 | 44.7 | 0.83 |
| 10,000 | 128 | 1,280,000 | 10% | yes | 127,793 | split | 40.1 | 47.1 | 0.85 |
| 100,000 | 4 | 400,000 | 1% | no | 3,943 | split | 8.6 | 13.4 | 0.64 |
| 100,000 | 4 | 400,000 | 10% | no | 40,070 | split | 9.7 | 13.7 | 0.71 |
| 100,000 | 4 | 400,000 | 1% | yes | 3,943 | split | 2.7 | 14.4 | 0.19 |
| 100,000 | 4 | 400,000 | 10% | yes | 40,070 | split | 8.4 | 16.1 | 0.52 |
| 100,000 | 8 | 800,000 | 1% | no | 7,894 | split | 16.3 | 15.0 | 1.09 |
| 100,000 | 8 | 800,000 | 10% | no | 80,014 | split | 19.6 | 15.2 | 1.29 |
| 100,000 | 8 | 800,000 | 1% | yes | 7,894 | split | 4.5 | 15.9 | 0.29 |
| 100,000 | 8 | 800,000 | 10% | yes | 80,014 | split | 13.8 | 18.6 | 0.74 |
| 100,000 | 16 | 1,600,000 | 1% | no | 15,889 | split | 32.5 | 17.5 | 1.85 |
| 100,000 | 16 | 1,600,000 | 10% | no | 160,076 | split | 39.0 | 18.7 | 2.08 |
| 100,000 | 16 | 1,600,000 | 1% | yes | 15,889 | split | 8.0 | 19.2 | 0.42 |
| 100,000 | 16 | 1,600,000 | 10% | yes | 160,076 | split | 24.6 | 21.6 | 1.14 |
| 100,000 | 32 | 3,200,000 | 1% | no | 31,630 | split | 65.0 | 23.8 | 2.73 |
| 100,000 | 32 | 3,200,000 | 10% | no | 320,260 | split | 77.1 | 25.2 | 3.06 |
| 100,000 | 32 | 3,200,000 | 1% | yes | 31,630 | split | 15.1 | 24.8 | 0.61 |
| 100,000 | 32 | 3,200,000 | 10% | yes | 320,260 | split | 45.5 | 28.2 | 1.62 |

## Reading

The route is the split at every point: the rule counts every row of the window's chunks, and
the live chunk is always kept. Whether that pays depends on the scope column far more than on
the share the scope keeps.

**Owner not indexed.** The route from the window beats SQLite alone at 26 of 28 points: 1.1 to
1.95 times with chunks of 1,000 and 10,000 rows, and up to 3.96 times at 32 chunks of 100,000
(37 against 147 ms). SQLite reads every row of every chunk to apply the scope; DuckDB reads the
two columns it needs. The two losses are the smallest window of large chunks ending before the
live chunk, 4 chunks of 100,000 rows (0.64 and 0.71: 13 against 9 ms), where DuckDB's start
costs more than it saves.

**Owner indexed.** SQLite alone reads only the rows the scope keeps. At 1% it wins at every
point with chunks of 10,000 or 100,000 rows, by up to 5.3 times (2.7 against 14.4 ms at 4
chunks of 100,000); at 10% it wins up to 8 chunks of 100,000 and at 128 of 10,000, and loses
from 16 chunks of 100,000 (1.1 to 1.6 times). With chunks of 1,000 rows the route still wins,
1.1 to 1.6 times: per-chunk costs dominate there, not rows.

So sending these roles' aggregates to SQLite alone is not free: on a scope column without an
index it costs up to four times at the largest windows. Taking the route from the window is not
free either: with an indexed, selective scope it sends to DuckDB queries that SQLite answers in
a few milliseconds. The rule cannot weigh the scope's share without counting the rows it keeps,
and that count would follow rows the role cannot see. Whether the scope column is indexed is
part of the schema, though, and leaks nothing: a rule that kept a row-scoped role on SQLite when
its scope's columns are indexed would have taken the better route at 42 of these 56 points.
Two runs on a quiet machine agree within a few percent at every point.
