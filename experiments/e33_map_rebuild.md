# E33: a map after rebuild_index and a lost index.db

Recorded by `experiments/e33_map_rebuild.py` on 2026-12-16.

## Question

what a map holds after `rebuild_index` and after a lost index.db: its pairs, the marks,
what a lookup reads before the next pass, and what that pass writes again.

## Method

E27's mixed shape in the library's store, `thing: Mapped[UUID]`: 2,000 sealed chunks of 8 versions and an active one, every chunk mapped, the map in 8 chunks. Each case starts from a copy of that store. **Data rows lost**: 10% of the sealed chunks' tracking rows deleted from index.db, then `rebuild_index('version')`. **Map rows lost**: the same for the map's own tracking rows. **index.db lost**: index.db and its WAL deleted, a store opened with no model, `rebuild_index('version')`, then the store opened with the model. In each, the map's chunks and pairs, the sealed chunks marked, what the latest version of a thing last written in the oldest chunk and of a hot thing reads (data chunks + map chunks asked), and every version of the things against the same store with maps off; after the rebuild, and after the next pass. One run.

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

## Results

| Case | Map chunks | Pairs held (distinct) | Sealed chunks marked | Latest version: data chunks + map chunks (oldest, hot) | Every version of 22 things, against maps off |
|---|---|---|---|---|---|
| data rows lost: before | 9 | 15,505 (15,505) | 2,000 of 2,000 | 2 + 9, 2 + 2 | the same |
| data rows lost: after rebuild_index (118.48 ms) | 9 | 15,505 (15,505) | 1,800 of 2,000 | 202 + 9, 2 + 2 | the same |
| data rows lost: after the next pass (200 chunks, 99.10 ms) | 9 | 17,060 (15,505) | 2,000 of 2,000 | 2 + 9, 2 + 2 | the same |
| map rows lost: before | 9 | 15,505 (15,505) | 2,000 of 2,000 | 2 + 9, 2 + 2 | the same |
| map rows lost: after rebuild_index (39.20 ms) | 9 | 15,505 (15,505) | 2,000 of 2,000 | 2 + 9, 2 + 2 | the same |
| map rows lost: after the next pass (0 chunks, 65 µs) | 9 | 15,505 (15,505) | 2,000 of 2,000 | 2 + 9, 2 + 2 | the same |
| index.db lost: after rebuild_index (739.34 ms) | 1 | 0 (0) | 0 of 2,000 | 2001 + 1, 3 + 1 | the same |
| index.db lost: after the next pass (2,000 chunks, 1.04 s) | 1 | 15,505 (15,505) | 2,000 of 2,000 | 2 + 1, 2 + 1 | the same |

## Conclusion

- **Tracking rows lost, then `rebuild_index`:** the 200 chunks registered again have no mark, so
  a lookup reads each of them (202 data chunks instead of 2) until the next pass, which writes
  their pairs again: 17,060 pairs held for 15,505 distinct. Answers the same throughout.
- **The map's own tracking rows lost:** `rebuild_index` of the table rebuilds its map with it;
  the map's chunks come back, every mark still holds, and nothing is written again.
- **index.db lost:** the marks went with it, so the map starts again: its old files are queued for
  deletion and a new, empty map is made. Until the next pass a lookup reads every chunk (2,001),
  as without a map; the pass then wrote each chunk's pairs once (15,505, none twice) in 1.0 s.
- In every case the answers matched the store with maps off: the map can be lost, rebuilt or
  started again without a wrong row, only slower reads until the next pass.
