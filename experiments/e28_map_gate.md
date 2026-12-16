# E28: the gate of a chunk map

Recorded by `experiments/e28_map_gate.py` on 2026-12-16.

## Question

Does the gate keep a lookup through a chunk map the same as the read without it, in rows and order, through each case that could make the map wrong?

## Method

The prototype in `chunk_map.py` on one store of the mixed shape: 200 sealed
chunks of 8 versions, a quarter from four hot things, one in sixteen with no thing, the rest
new things or later versions of earlier ones; grace one hour on an injected clock. Two maps of
the same pairs: a hyper table (rotated after each pass, so passes land in new map chunks) and
one table in index.db (written in the transaction that sets the mark). Each case compares the
latest version, the latest five and every version of the four hot things, the things the case
touched and a sample of 40 others with today's read: `db.all(Version.where(Version.thing
== x).newest(n))`, the column indexed, no map. A wrong answer is any difference in rows or order.

The threaded case uses two stores on one site, as two processes would: one seals closing
chunks, runs a write cycle on a sealed chunk that rewrites a row with the same values (its
version moves on, so its mark goes stale), and runs the pass, over and over; the other reads
the hot things through both maps and compares each answer with the answer taken before the
threads started (no thing changes, so it may not change).

The threaded case found a fault in the engine, outside any map: a new chunk's file appeared
before its table did, so a read in another connection could fail with `no such table` (map
chunks are made while reads run). The engine now makes a new chunk whole under a hidden name and
links it into place (`docs/layout.md`, A chunk); this run is on that engine.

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

| Case | Reads | Wrong, hyper | Wrong, index.db | Note |
|---|---|---|---|---|
| every chunk marked | 132 | 0 | 0 |  |
| a stop between the pairs and the mark | 132 | 0 | 0 | 6 chunks sealed, their pairs written, none marked |
| a stop part way through one chunk's pairs | 132 | 0 | 0 | half of one chunk's values written to the hyper map, no mark |
| the pass run again | 132 | 0 | 0 | 10 chunks marked; 48 pairs in the hyper map written twice |
| writes into sealed chunks, before the next pass | 150 | 0 | 0 | a thing moved to a new value in 5 sealed chunks, one set to NULL, one deleted: 7 marks stale |
| the same, after the next pass | 150 | 0 | 0 |  |
| drop_before, files kept for grace | 132 | 0 | 0 | 50 chunks dropped. Without confirming each named chunk against the tracking table: 35 and 35 of 132 answers wrong |
| drop_before, after grace and gc | 132 | 0 | 0 |  |
| tracking rows lost, then rebuild_index | 132 | 0 | 0 | 10 chunks registered again, unmarked; every other mark kept |
| the same, after the next pass | 132 | 0 | 0 | 168 pairs written twice so far |
| index.db lost, rebuilt, before the next pass | 132 | 0 | 0 | 160 chunks registered again, every one unmarked: read as today; the pairs in index.db are gone |
| the same, after the next pass | 132 | 0 | 0 | 1,187 pairs written again into each map; 1,187 of them duplicates in the hyper map |
| seals, writes and passes while another thread reads | 120 | 0 | 0 | 10 s: 40 seals, 924 write cycles on sealed chunks, 924 passes while reads ran |

`Version.thing == None` is `is_null()`: 5 rows, read as today; the map holds no pair for NULL and cannot serve it.

## Conclusion

- **The gate held in every case, for both designs, once one rule was added: a read takes a
  chunk the map names only while the table still tracks it.** `drop_before` leaves a dropped
  chunk's file in place until grace has passed, and a pair that names it reads rows the table
  no longer holds: without the check, 35 of 132 answers were wrong. The check is one search of
  the tracking table's primary key for each chunk named.
- **Pairs before the mark, the mark by compare-and-set, and no pruning without a current mark**
  covered the rest with no further code: a stop before the mark or part way through the pairs
  leaves the chunk unmarked, so read; a write into a sealed chunk moves its version on, so its
  mark goes stale and it is read until the next pass marks it again.
- **Pairs written twice cost bytes, not answers.** A hyper map keeps each copy; index.db's
  primary key drops them.
- **`rebuild_index` keeps every tracking row it finds, and its mark.** Only a chunk it registers
  again loses its mark. Losing index.db loses every mark and, in the index.db design, every
  pair: every chunk is read until the pass has run again, and a hyper map then holds every pair
  twice.
- **NULL has no pair.** `== None` is `is_null()`, which the map cannot serve: it is read as today.
