# E30: backups of a mapped table

Recorded by `experiments/e30_map_backup.py` on 2026-12-16.

## Question

E25's three backups with a mapped table, against the same rows with no map; and what a
restore keeps of the map: its pairs, the marks, and what the next pass writes again.

## Method

E25's store, each event of a job: 24 sealed hourly chunks of 50,000 rows with fresh replicas, an active chunk of 25,000, and an ordinary table of 5,000 rows. 5,000 new jobs an hour; four events in five are of a job of the hour, the rest of the last hour's. Run twice: `job: Mapped[UUID]` (the map's own rotation the default, 64M, so its pairs sit in its active chunk), and `job: Indexed[UUID]`. Mapped, the pass runs before the first backup and after the seal. Three backups to a directory as in E25; the newest restored and checked; then the restored store's marks, its map's pairs against the source's, a pass, and every event of 20 jobs with maps on and off. One run.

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

**no map**

| backup | time | sealed chunks | live | objects put | requests | written | of which index.db |
|---|---|---|---|---|---|---|---|
| first | 907.76 ms | 24 (0 named again) | 1 | 50 | 58 | 76.9 MiB | 69.0 KiB |
| nothing changed | 24.75 ms | 24 (24 named again) | 1 | 2 | 12 | 1.3 MiB | 69.1 KiB |
| after one seal | 43.50 ms | 25 (24 named again) | 1 | 3 | 12 | 2.5 MiB | 69.3 KiB |

**mapped**

| backup | time | sealed chunks | live | objects put | requests | written | of which index.db |
|---|---|---|---|---|---|---|---|
| first | 1.05 s | 24 (0 named again) | 2 | 51 | 61 | 86.9 MiB | 69.9 KiB |
| nothing changed | 148.53 ms | 24 (24 named again) | 2 | 3 | 15 | 11.3 MiB | 70.0 KiB |
| after one seal | 173.59 ms | 25 (24 named again) | 2 | 4 | 15 | 12.8 MiB | 70.1 KiB |

## Results: the map and the restore

| measure | no map | mapped |
|---|---|---|
| site on disk | 337.8 MiB | 374.6 MiB |
| of which the map | — | 36.5 MiB |
| target after three backups | 80.7 MiB | 111.0 MiB |
| the pass before the first backup, and after the seal | — | 3.99 s and 211.00 ms |
| map chunks, by state | — | 1 active |
| pairs (distinct) | — | 227,549 (227,549) |
| restore | 474.60 ms | 498.84 ms |
| check after restore | True | True |
| sealed chunks marked, source | — | 25 of 25 |
| sealed chunks marked, restored | — | 25 of 25 |
| pairs restored the same | — | True |
| the first pass after restore | — | 0 chunks in 167 µs; pairs 227,549 to 227,549 (227,549 distinct) |
| 20 jobs, every event, maps on and off | — | the same |

## Conclusion

- **Every backup carries the map's active chunk whole.** Here every pair (227,549, 36.5 MiB on
  disk) sat in the map's active chunk, as it does until the map reaches its rotation (64M by
  default). A backup with nothing changed put 11.3 MiB against 1.3 MiB with no map, and one after a
  seal 12.8 MiB against 2.5 MiB: the active map chunk, compressed, each time. The first backup
  grew by 10 MiB (87 against 77 MiB), the target after three by 30 MiB. Once a map chunk seals it
  is stored once, like any chunk; a smaller `map_rotate` bounds what every backup carries, at the
  cost of more map chunks for a lookup to ask (E29).
- **Restore keeps the map and its marks.** Every sealed chunk was stored and named again, so
  restore kept its version and its mark: all 25 marked after restore, the same pairs, and the
  first pass after it had nothing to do. `check` was clean, and every event of 20 jobs matched
  the read with maps off. A chunk copied live (active, closing or dirty at the backup) comes back
  with a new version, so its mark lapses and the next pass writes its pairs again.
- **The pass** wrote 24 chunks of 50,000 events (about 9,500 pairs each) in 4.0 s before the
  first backup, and the one chunk sealed later in 0.2 s.
- The backup's time grew with the active map chunk too: 0.15 s with nothing changed against
  0.02 s, the copy and compression of 36 MiB.
