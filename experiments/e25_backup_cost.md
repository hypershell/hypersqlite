# E25: what a backup costs

Recorded by `experiments/e25_backup_cost.py` on 2026-12-16.

## Question

what a backup costs: the first, a second with nothing changed, and one after a seal;
how much of each is `index.db`; what a restore costs; and how long the window is in which rows
written after the index copy may still land in the backup.

## Method

A store with one hyper table, rotated hourly, holds 24 sealed chunks of 50,000 rows each, with fresh
Parquet replicas, and an active chunk of 25,000 rows; an ordinary table holds 5,000 rows. Three
backups go to a directory on the same disk: the first; a second with nothing changed; and a third
after the hour turned, 25,000 rows went to the new hour's chunk, and the old active chunk was
sealed. The newest is then verified in full and restored into a new folder, and `check` runs on the
restored store. Requests are calls to the target: an S3 target makes the same calls, one HTTP
request each (a listing of up to 1,000 keys is one request), so the request count carries over to S3
while the times do not. One run.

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

## Results: three backups

| backup | time | sealed chunks | live | objects put | requests | written | of which index.db | gap |
|---|---|---|---|---|---|---|---|---|
| first | 619.38 ms | 24 (0 named again) | 1 | 50 | 58 | 50.3 MiB | 68.6 KiB (0%) | 5.0 ms |
| nothing changed | 17.95 ms | 24 (24 named again) | 1 | 2 | 12 | 829.8 KiB | 68.7 KiB (8%) | 5.0 ms |
| after one seal | 30.90 ms | 25 (24 named again) | 1 | 3 | 12 | 1.5 MiB | 68.8 KiB (4%) | 5.3 ms |

## Results: sizes and the restore

| measure | value |
|---|---|
| site on disk | 220.8 MiB |
| index.db on disk, with its WAL | 1.4 MiB |
| chunk files with their WAL, smallest to largest | 2.7 MiB to 8.4 MiB |
| target after three backups | 52.6 MiB |
| largest object | 1.5 MiB (0.0288% of 5 GiB) |
| verify, full, newest | 211.07 ms, ok=True |
| restore | 366.46 ms, 26 chunks, 51.0 MiB read |
| check after restore | 141.42 ms, clean=True |
| hyper rows, source and restored | 1,250,000 and 1,250,000 |
| ordinary rows restored | 5,000 of 5,000 |

## Conclusion

**Incremental as designed.** The first backup writes every sealed chunk once, compressed, with its
replica; on 1.25 million rows in 24 chunks that is about 50 MiB: 36 MiB of zstd copies from 128 MiB
of chunk files, and 14 MiB of replicas, stored as they are. (The site measured 221 MiB on disk while
open, with its WAL files.) A second with nothing changed puts two objects and the manifest in 12
requests, under 1 MiB: index.db, the active chunk, nothing else. A backup after a seal adds that one
chunk and its replica.

**index.db is the fixed cost of each run,** and it grows with the ordinary tables, not the hyper
ones. With 5,000 ordinary rows it is 69 KiB compressed, 8% of a no-change run; run again with
`E25_NODES=200000`, it is 2.5 MiB and 77% of a no-change run (5% of the first). The active chunk is
the other recurring cost, and it is bounded by the rotation.

**The window for later rows is milliseconds.** From the index copy to the last live chunk's copy
took about 5 ms: rows written to a live chunk in that window may be in the backup, rows written
after it are not. On S3 the gap does not grow, since the live chunks are copied locally before
anything is uploaded.

**Restore and check.** The newest backup restored in about 0.36 s (51 MiB read, 26 chunks) and
`check` was clean on it in 0.14 s, with every row back. A full verify reads every object and took
0.2 s. These times are a local disk; on S3 they are bounded by the transfer, one request per object.

**One request per object is far from its limit.** The largest object was 1.5 MiB, under 0.03% of the
5 GiB one request takes; a chunk would need some 20 billion bytes of rows before its compressed copy
reached it. `db backup` prints the largest object of each run against the limit.

**zstd level 3,** from E24: ratio 3.86 at about 440 MB/s on a task chunk; level 6 gains 9% in size
for 2.6 times the time, and the replicas, already zstd, are not compressed again.
