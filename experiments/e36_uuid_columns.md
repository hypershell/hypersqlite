# E36: a uuid7 Stat column, read by and inserted unless

Recorded by `experiments/e36_uuid_columns.py` on 2026-12-19.

## Question

Does a `Stat` column of uuid7 values prune reads by `==`, `isin` and ranges as the key does, and
does the DuckDB route give the same rows? What does `insert_many(rows, unless=column)` cost at
10^3 and 10^4 chunks, for a batch all new and a batch all present, and how many chunks does it
read?

## Method

One table rotated each minute, 100 rows a chunk, with two `Stat[UUID, Indexed]` columns:
`uid`, made by another store a few seconds before the row arrives (up to `E36_UID_LAG`), and
`task`, made when the work was first asked for, up to `E36_TASK_LAG` before. So each chunk's
bounds on `uid` hold a narrow run of values, and on `task` a wide one.

Reads (`db.all`), counted in chunks the plan reads, cold and warm, the same rows asked of the
DuckDB route (from the chunks' replicas): `==`, `isin` of ten values in one chunk and of ten
spread over the table, `>` of the newest 1%, `between` ten minutes, `<=` the oldest 1%.

Inserts of 1,000 rows (`E36_BATCH`): all new, without `unless` and with it; all present, made
from the rows of the newest ten chunks (a batch sent again) and from rows anywhere in the table.
Counted in chunks read for the lookup (ChunkRef.read), and timed around the call.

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

## Reads by a uuid7 column

| Chunks | Read | Rows | Chunks read | Cold | Warm | DuckDB same rows |
|---|---|---|---|---|---|---|
| 1,000 | uid == | 1 | 2 | 2.29 ms | 234 µs | yes |
| 1,000 | uid isin, 10 in one chunk | 10 | 2 | 603 µs | 411 µs | yes |
| 1,000 | uid isin, 10 spread | 10 | 11 | 3.98 ms | 667 µs | yes |
| 1,000 | uid > newest 1% | 999 | 11 | 7.08 ms | 3.28 ms | yes |
| 1,000 | uid between 10 min | 1,000 | 11 | 6.45 ms | 3.44 ms | yes |
| 1,000 | uid <= oldest 1% | 1,001 | 12 | 7.20 ms | 3.17 ms | yes |
| 1,000 | task == | 1 | 59 | 20.20 ms | 1.44 ms | yes |
| 1,000 | task isin, 10 in one chunk | 10 | 94 | 45.47 ms | 14.59 ms | yes |
| 10,000 | uid == | 1 | 2 | 2.90 ms | 1.52 ms | yes |
| 10,000 | uid isin, 10 in one chunk | 10 | 2 | 3.21 ms | 3.07 ms | yes |
| 10,000 | uid isin, 10 spread | 10 | 11 | 8.36 ms | 3.58 ms | yes |
| 10,000 | uid > newest 1% | 9,999 | 101 | 105.47 ms | 40.92 ms | yes |
| 10,000 | uid between 10 min | 1,000 | 11 | 12.64 ms | 4.50 ms | yes |
| 10,000 | uid <= oldest 1% | 10,001 | 102 | 80.31 ms | 51.32 ms | yes |
| 10,000 | task == | 1 | 60 | 32.24 ms | 2.80 ms | yes |
| 10,000 | task isin, 10 in one chunk | 10 | 115 | 55.79 ms | 27.32 ms | yes |

## Insert unless present

| Chunks | Batch of 1,000 | First | Median | Rows/s | Chunks read |
|---|---|---|---|---|---|
| 1,000 | all new, no unless | 8.37 ms | 8.49 ms | 117,803 | 0 |
| 1,000 | all new, unless=uid | 10.72 ms | 10.95 ms | 91,292 | 0 |
| 1,000 | all present, the newest 10 chunks | 7.51 ms | 6.70 ms | 149,304 | 10 |
| 1,000 | all present, anywhere | 383.20 ms | 385.30 ms | 2,595 | 638 |
| 10,000 | all new, no unless | 8.39 ms | 8.41 ms | 118,941 | 0 |
| 10,000 | all new, unless=uid | 11.62 ms | 11.62 ms | 86,088 | 0 |
| 10,000 | all present, the newest 10 chunks | 8.71 ms | 7.97 ms | 125,447 | 10 |
| 10,000 | all present, anywhere | 605.67 ms | 614.28 ms | 1,628 | 949 |

## Conclusion

- **A uuid7 `Stat` column prunes as the key does, when its values are made near the time their
  rows arrive.** `uid`, made up to 30 s before its row, read 2 chunks for `==` and for `isin` of
  ten values in one chunk (the chunk and the active one), 11 for ten values spread over the
  table, and 11 for a ten-minute `between`, at 10^3 and at 10^4 chunks alike: 1.5 to 3 ms warm at
  10^4. A range reads the chunks its values span: the newest or oldest 1% of 10^4 chunks is 101.
- **A value made long before its row spreads over the chunks of that span.** `task`, made up to
  an hour before, read 59 to 60 one-minute chunks for `==`, and 94 to 115 for ten values of one
  chunk: still flat in the table's size, but the span of the lag, not one chunk. A column whose
  values arrive far apart in time, or are looked up across the whole history, wants `Mapped`
  (E29), which names the chunks that hold a value whatever their span.
- **The DuckDB route gave the same rows for every read.**
- **Insert unless present costs a probe of the active chunk and the chunks whose bounds hold a
  value.** A batch of 1,000 new uids read no sealed chunk and wrote at 86,000 to 91,000 rows/s,
  against 118,000 without `unless`. The same batch sent again, from the newest ten chunks, read
  those ten and wrote nothing in 7 to 8 ms. 1,000 present uids from anywhere in the table read
  a chunk for nearly every value (638 of 10^3 chunks, 949 of 10^4) and took 0.39 s and 0.61 s:
  each value costs the chunk that holds it, never every chunk.
