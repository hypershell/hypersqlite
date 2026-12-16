# E31: the map's pass after a seal

Recorded by `experiments/e31_map_pass.py` on 2026-12-16.

## Question

the library's pass after a seal, for chunks of 100,000 versions in E26's three shapes:
listing a chunk's distinct values, writing its pairs to the map (synced), marking it, and the
locks each step holds; against the same pass with the pairs' commits not synced.

## Method

E26's shapes in the library's store: `thing: Mapped[UUID]`, a 256-byte body, 4 sealed chunks of 100,000 versions and an active one. **Churn**, 100 things; **archive**, a new thing for every version but one in sixteen; **mixed**, a quarter from ten hot things, the rest cold things written once or twice. The map was emptied and every chunk written again, one chunk a pass (medians over the chunks), then all 4 in one pass. The pass commits at most 10,000 pairs or 256 chunks at a time, each commit synced (`synchronous = FULL`, `fullfsync`), then marks those chunks in one index.db transaction. **Not synced** is the same pass with its commits at `synchronous = NORMAL`, the library's default elsewhere, to show what the sync costs. Listing is a read-only connection to the chunk and its distinct values through the column's index; writing, each commit of pairs, while the map's active chunk is locked (the map's own writer, no other); marking, each index.db transaction. One run.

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

## Results: one chunk a pass

| Shape | Pairs commits | Pairs a chunk | Pass | Listing | Writing, in commits | Longest commit (map chunk locked) | Marking (index.db locked) |
|---|---|---|---|---|---|---|---|
| churn | synced | 100 | 14.65 ms | 3.53 ms | 10.08 ms in 1 | 10.08 ms | 75 µs |
| churn | not synced | 100 | 4.67 ms | 3.10 ms | 1.07 ms in 1 | 1.07 ms | 59 µs |
| archive | synced | 95,005 | 2.04 s | 22.23 ms | 2.01 s in 1 | 2.01 s | 109 µs |
| archive | not synced | 95,005 | 2.01 s | 22.37 ms | 1.99 s in 1 | 1.99 s | 96 µs |
| mixed | synced | 61,641 | 1.36 s | 16.24 ms | 1.34 s in 1 | 1.34 s | 112 µs |
| mixed | not synced | 61,641 | 1.34 s | 16.48 ms | 1.32 s in 1 | 1.32 s | 90 µs |

## Results: 4 chunks in one pass

| Shape | Pairs commits | Pass | Commits | Longest commit (map chunk locked) | Marking (index.db locked) |
|---|---|---|---|---|---|
| churn | synced | 23.83 ms | 1 | 9.87 ms | 84 µs |
| churn | not synced | 18.29 ms | 1 | 5.70 ms | 64 µs |
| archive | synced | 7.90 s | 4 | 2.12 s | 419 µs |
| archive | not synced | 7.91 s | 4 | 2.12 s | 394 µs |
| mixed | synced | 5.03 s | 4 | 1.39 s | 398 µs |
| mixed | not synced | 4.94 s | 4 | 1.36 s | 331 µs |

## Conclusion

- **Writing the pairs is the pass's cost: about 21 µs a pair.** A chunk of 100,000 archive
  versions (95,005 pairs) took 2.0 s, a mixed one (61,641) 1.3 s, a churn one (100 pairs) 15 ms.
  Each pair is a row of the map's chunk with a minted id, an index on the value and the `top`
  bounds kept by triggers. E26's prototype measured 17 µs.
- **Listing a chunk's distinct values is cheap:** 3.5 ms (churn) to 22 ms (archive), one read
  of the column's index.
- **The sync costs little beside the writing:** about 9 ms a commit (churn: 15 ms synced against
  5 ms not); on a chunk of 95,000 pairs it is lost in the 2 s of writing.
- **Locks.** The commit of a chunk's pairs holds the map's active chunk for as long as it writes
  (2 s for an archive chunk; a chunk's pairs are never split between commits), but only the map's
  own pass writes there, so no reader or writer of the table waits on it. Marking holds index.db
  for about 0.1 ms a commit, whatever the number of pairs.
- Four chunks in one pass cost four times one, in four commits of one chunk each (each over
  10,000 pairs).
