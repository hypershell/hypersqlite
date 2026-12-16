# E26: what a chunk map costs

Recorded by `experiments/e26_map_size.py` on 2026-12-16.

## Question

What does a chunk map cost in bytes, in work after each seal, and in every backup? Its pairs in a hyper table of their own, or in one table in index.db?

## Method

`Version(Hyper)` with `thing: Indexed[UUID]` (the stable id) and a body of 256
random bytes. Three shapes: **churn**, 100 things; **archive**, every version a new thing but
one in sixteen, a later version of an earlier one; **mixed**, a quarter of the versions from ten
hot things, the rest cold things written once or twice. Per shape and chunk size
(1,000, 10,000, 100,000 versions), a store of 4 sealed chunks and an active
one. The prototype's pass (`chunk_map.py`) lists each sealed chunk's distinct values through its
index and writes them: into a hyper table (`value: Indexed[UUID]`, `chunk: Col[UUID]`,
`top: Stat[UUID]`, keyed by its minted uuid7 `id` like every hyper table), then sealed; and into
one WITHOUT ROWID table in index.db keyed (value, top, chunk), written in the transaction that
sets the mark. Bytes as stored are the sealed map chunk's file, and the pairs table of
index.db copied alone into a vacuumed file, which is also what a map chunk laid out the same
way (WITHOUT ROWID, keyed (value, top, chunk)) would hold; packed is zstd level 3, as a
backup stores them. The map's share of the data is bytes as stored.

Backups: one store of the mixed shape, 24 sealed chunks of 20,000 versions
and an active chunk of 10,000, copied four times: no map, pairs in index.db, pairs
in a hyper table rotated at 64M, and at 4M. On each, E25's three backups to a directory: the
first, a second with nothing changed, and a third after the active chunk sealed (and the pass
wrote its pairs). Replicas left out.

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

## Results: size

Pairs against versions; bytes a pair costs, as stored / packed; the data, as stored / packed; the map against the data as stored, hyper / index.db.

| Shape | Versions a chunk | Pairs of versions | Hyper, bytes a pair | index.db (or a map chunk keyed so), bytes a pair | Data | Map of data |
|---|---|---|---|---|---|---|
| churn | 1,000 | 400 of 4,000 (0.10) | 236 / 39 | 82 / 7 | 1.9 MiB / 1.4 MiB | 4.6% / 1.6% |
| churn | 10,000 | 400 of 40,000 (0.01) | 236 / 38 | 82 / 7 | 17.9 MiB / 13.7 MiB | 0.5% / 0.2% |
| churn | 100,000 | 400 of 400,000 (0.00) | 236 / 39 | 82 / 7 | 178.2 MiB / 135.2 MiB | 0.1% / 0.0% |
| archive | 1,000 | 3,886 of 4,000 (0.97) | 138 / 42 | 57 / 17 | 1.9 MiB / 1.5 MiB | 26.3% / 10.8% |
| archive | 10,000 | 38,975 of 40,000 (0.97) | 131 / 52 | 56 / 17 | 17.8 MiB / 15.0 MiB | 27.3% / 11.6% |
| archive | 100,000 | 380,022 of 400,000 (0.95) | 132 / 55 | 55 / 17 | 177.5 MiB / 151.0 MiB | 27.0% / 11.3% |
| mixed | 1,000 | 2,593 of 4,000 (0.65) | 144 / 40 | 58 / 15 | 1.9 MiB / 1.4 MiB | 18.3% / 7.4% |
| mixed | 10,000 | 25,487 of 40,000 (0.64) | 131 / 46 | 56 / 15 | 17.9 MiB / 14.6 MiB | 17.8% / 7.6% |
| mixed | 100,000 | 246,567 of 400,000 (0.62) | 132 / 53 | 55 / 15 | 177.6 MiB / 146.5 MiB | 17.5% / 7.3% |

Where a pair's bytes go in a hyper map chunk (largest chunks):

| Shape | table | key index | value index |
|---|---|---|---|
| churn | 92 (53%) | 41 (24%) | 41 (24%) |
| archive | 76 (58%) | 29 (22%) | 28 (21%) |
| mixed | 76 (57%) | 29 (22%) | 28 (21%) |

## Results: after a seal

Medians over the sealed chunks: listing one chunk's distinct values, and the time the write of its pairs holds a lock (the map's active chunk, or index.db).

| Shape | Versions a chunk | Pairs a chunk | List distinct | Hyper: pairs written (map chunk locked) | Hyper: mark (index.db locked) | index.db: pairs and mark (index.db locked) |
|---|---|---|---|---|---|---|
| churn | 1,000 | 100 | 248 µs | 1.41 ms | 90 µs | 245 µs |
| churn | 10,000 | 100 | 497 µs | 1.38 ms | 81 µs | 229 µs |
| churn | 100,000 | 100 | 2.87 ms | 1.36 ms | 59 µs | 210 µs |
| archive | 1,000 | 982 | 434 µs | 11.07 ms | 93 µs | 1.42 ms |
| archive | 10,000 | 9,846 | 2.69 ms | 110.60 ms | 107 µs | 13.80 ms |
| archive | 100,000 | 95,392 | 24.34 ms | 1.63 s | 175 µs | 145.72 ms |
| mixed | 1,000 | 674 | 376 µs | 7.56 ms | 88 µs | 962 µs |
| mixed | 10,000 | 6,626 | 1.99 ms | 73.33 ms | 114 µs | 9.44 ms |
| mixed | 100,000 | 64,502 | 17.53 ms | 954.37 ms | 115 µs | 90.56 ms |

## Results: backups

| Design | Backup | Objects put | Written | of which index.db | of which map chunks |
|---|---|---|---|---|---|
| none | first | 26 | 143.3 MiB | 3.9 KiB (0%) | — |
| none | nothing changed | 2 | 2.9 MiB | 4.0 KiB (0%) | — |
| none | after one seal | 3 | 5.9 MiB | 4.1 KiB (0%) | — |
| index.db | first | 26 | 149.1 MiB | 5.7 MiB (4%) | — |
| index.db | nothing changed | 2 | 8.6 MiB | 5.7 MiB (66%) | — |
| index.db | after one seal | 3 | 11.7 MiB | 5.8 MiB (50%) | — |
| hyper, 64M | first | 27 | 160.8 MiB | 5.2 KiB (0%) | 17.4 MiB |
| hyper, 64M | nothing changed | 3 | 20.4 MiB | 5.3 KiB (0%) | 17.4 MiB |
| hyper, 64M | after one seal | 4 | 23.7 MiB | 5.4 KiB (0%) | 17.8 MiB |
| hyper, 4M | first | 36 | 159.6 MiB | 6.0 KiB (0%) | 16.2 MiB |
| hyper, 4M | nothing changed | 3 | 3.5 MiB | 6.1 KiB (0%) | 565.9 KiB |
| hyper, 4M | after one seal | 4 | 6.8 MiB | 6.2 KiB (0%) | 965.0 KiB |

## Results: the pull

Each pair of figures is for a map chunk as sketched (keyed by a minted id, the value indexed) / keyed (value, top, chunk) without a rowid, as the index.db table is. From the largest chunks above: a pair costs 53 bytes packed in a map chunk and 15 in index.db; asking one map chunk costs 189 µs cold and 22 µs warm, and one search of index.db 3 µs cold.

| Pairs | Map chunk rotated at | Map chunks | Asking every one, cold | Asking every one, warm | Map in every backup (half an active chunk, packed) | Pairs in index.db, in every backup (packed) |
|---|---|---|---|---|---|---|
| 1,000,000 | 4M | 32 / 14 | 6.06 ms / 2.65 ms | 705 µs / 308 µs | 816.5 KiB / 571.8 KiB | 14.8 MiB |
| 1,000,000 | 16M | 8 / 4 | 1.51 ms / 757 µs | 176 µs / 88 µs | 3.2 MiB / 2.2 MiB | 14.8 MiB |
| 1,000,000 | 64M | 2 / 1 | 379 µs / 189 µs | 44 µs / 22 µs | 12.8 MiB / 7.4 MiB | 14.8 MiB |
| 1,000,000 | 256M | 1 / 1 | 189 µs / 189 µs | 22 µs / 22 µs | 25.2 MiB / 7.4 MiB | 14.8 MiB |
| 10,000,000 | 4M | 316 / 133 | 59.84 ms / 25.18 ms | 6.96 ms / 2.93 ms | 816.5 KiB / 571.8 KiB | 147.6 MiB |
| 10,000,000 | 16M | 79 / 34 | 14.96 ms / 6.44 ms | 1.74 ms / 749 µs | 3.2 MiB / 2.2 MiB | 147.6 MiB |
| 10,000,000 | 64M | 20 / 9 | 3.79 ms / 1.70 ms | 440 µs / 198 µs | 12.8 MiB / 8.9 MiB | 147.6 MiB |
| 10,000,000 | 256M | 5 / 3 | 947 µs / 568 µs | 110 µs / 66 µs | 51.0 MiB / 35.7 MiB | 147.6 MiB |
| 100,000,000 | 4M | 3,158 / 1,322 | 597.98 ms / 250.33 ms | 69.54 ms / 29.11 ms | 816.5 KiB / 571.8 KiB | 1.4 GiB |
| 100,000,000 | 16M | 790 / 331 | 149.59 ms / 62.68 ms | 17.40 ms / 7.29 ms | 3.2 MiB / 2.2 MiB | 1.4 GiB |
| 100,000,000 | 64M | 198 / 83 | 37.49 ms / 15.72 ms | 4.36 ms / 1.83 ms | 12.8 MiB / 8.9 MiB | 1.4 GiB |
| 100,000,000 | 256M | 50 / 21 | 9.47 ms / 3.98 ms | 1.10 ms / 462 µs | 51.0 MiB / 35.7 MiB | 1.4 GiB |

## Conclusion

- **Pairs against versions depend on the shape.** Churn: the things times the chunks, a tenth of
  the versions in chunks of 1,000 and almost none in chunks of 100,000. Archive: nearly one a
  version (0.95 to 0.97). Mixed: about two thirds.
- **A pair as sketched costs 131 to 236 bytes stored and 38 to 55 packed**, and 43% of it sits in
  two indexes: the minted key's, which no lookup uses, and the value's. Keyed (value, top,
  chunk) without a rowid, as the index.db table is, a pair costs 55 to 82 bytes stored and 7 to
  17 packed. Beside versions with 256-byte bodies, an archive map is 27% of the data as
  sketched and 11% keyed so.
- **After a seal,** listing a chunk's distinct values through its index took 2.9 ms (churn) to
  24 ms (archive) for 100,000 versions. Writing them took 1.6 s for 95,000 pairs into the map's
  active chunk as typed rows, holding that chunk's write lock (reads go on, in WAL), and 146 ms
  into index.db with the mark, holding index.db's write lock, which rotations, seals and every
  ordinary write wait on. The mark alone holds it for 0.06 to 0.18 ms.
- **Backups.** In index.db, 246,567 pairs added 5.7 MiB to every backup: two thirds of one with
  nothing changed (8.6 MiB against 2.9 MiB with no map), and it grows with every pair. In a
  hyper table rotated at 64M the whole map was still one active chunk, so every backup carried
  all of it (17.4 MiB), more than index.db: until a map outgrows its first chunk it costs a
  backup what index.db does, or more as sketched. Rotated at 4M, a backup carried the active map
  chunk alone (0.6 to 1 MiB); the sealed ones were stored once.
- **The pull.** A map chunk's size trades the map chunks a lookup asks against the bytes every
  backup carries. Keyed (value, top, chunk), 10 million pairs at 64M are 9 map chunks: 1.7 ms
  cold to ask every one, and about 9 MiB of map in every backup, against 148 MiB for the same
  pairs in index.db. At 100 million pairs 64M gives 83 map chunks, past the 64 connections a
  thread keeps (E27): merging sealed map chunks, or a larger size, is needed before a map
  reaches about 50 chunks.
