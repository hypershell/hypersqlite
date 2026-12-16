# E24: copies for a backup

Recorded by `experiments/e24_backup_copies.py` on 2026-12-16.

## Question

A backup copies `index.db` and each chunk with SQLite's backup API, compresses the copy with
zstd, and names a sealed chunk's object by its id, its version and a hash of its content. Three
questions decide the design:

A. **Same bytes.** Two backup-API copies of one chunk at one version, taken at different
   moments (quiet, after the source's WAL is checkpointed, with a reader open on the source,
   after other chunks were written): are they byte-identical? If so, a run with no parent finds
   an object already uploaded by hashing its own copy, and uploads nothing. The copy's header
   is read too: page size, journal mode, auto-vacuum.
B. **zstd level.** Ratio and speed of each level on a sealed chunk of the task fixture, on an
   `index.db` with a few thousand tracking rows, and on a Parquet replica (already zstd).
C. **Sealed under the copy.** `index.db` is copied while a chunk is active; then the chunk is
   rotated and sealed; then the chunk is copied. Put back naively, the index says `active` and
   the file says `sealed`. What does an insert do, and does unsealing the file fix it?

## Method

**A.** A site with one hyper table (`task`, the fixture's columns) gets 20,000
rows in its active chunk, which is rotated and sealed; one write cycle on the sealed chunk then
updates about 1% of its rows, so the chunk has a version past 0 and frames in its WAL. The chunk is
copied seven times with the stdlib backup API (`Connection.backup`, the source opened `mode=ro`):
with the write cycle's frames still in the WAL; again with nothing changed; while a second
connection holds a read transaction on the source; after a `wal_checkpoint(TRUNCATE)` of the
source; after a row lands in another chunk; and twice by `hypersqlite.replica.snapshot`, which also
sets the copy's journal mode to DELETE. Each copy's sha256 is compared with the first's, and the
first's 100-byte header is read.

**B.** A 200,000-row task chunk from the shared fixture, copied by the backup API; an `index.db`
copy from a site whose tracking table holds 5,000 sealed rows with bounds on three stats columns;
and that chunk's zstd Parquet replica. Each file is compressed in memory with the standard
library's `compression.zstd` (`ZstdFile`, written in 1 MiB pieces) at each level, then read back in
1 MiB pieces. One run per level: time to pack and to unpack, and the ratio.

**C.** A site with one row in its active chunk. `index.db` is copied; the chunk is rotated and
sealed (grace 0); then the chunk is copied. The two copies are put in a new folder as they are
("naive"), opened as a site, and a writer inserts one row; `check` runs. In a second folder the
chunk copy is first unsealed (its `_bounds` triggers and table dropped, `_meta.state` set back to
`active`), then the same insert runs, the chunk is rotated and sealed, and `check` runs.

## Environment

| Item | Value |
|---|---|
| CPU | Apple M2 Pro (10 cores) |
| OS | Darwin 27.2.0 (arm64) |
| Storage | local NVMe SSD |
| Python | 3.14.6 |
| SQLite (stdlib sqlite3) | 3.53.1 |
| DuckDB | 2.0.1 |
| DuckDB sqlite extension | ce0987fda4 |
| SQLite (bundled in the DuckDB sqlite extension) | 3.38.1 |

## Results

### A. Two copies of one chunk version

| Copy | Bytes | sha256 (first 16) | Same bytes as the first |
|---|---|---|---|
| first copy, WAL frames pending | 1,675,264 | 0c0e6ac9efad0c85 | yes |
| again, quiet | 1,675,264 | 0c0e6ac9efad0c85 | yes |
| with a reader holding a snapshot | 1,675,264 | 0c0e6ac9efad0c85 | yes |
| after the source is checkpointed | 1,675,264 | 0c0e6ac9efad0c85 | yes |
| after another chunk is written | 1,675,264 | 0c0e6ac9efad0c85 | yes |
| snapshot() (journal mode set to DELETE) | 1,675,264 | c78c3e2a88dce312 | no, bytes [18, 19, 27, 95] |
| snapshot() again | 1,675,264 | c78c3e2a88dce312 | no, bytes [18, 19, 27, 95] |

- page size: 4096
- write/read version: 2/2
- change counter: 1
- auto-vacuum (largest root page, incremental): (8, 1)
- version-valid-for: 1
- snapshot() copy page size: 4096
- snapshot() copy write/read version: 1/1
- snapshot() copy change counter: 2
- snapshot() copy auto-vacuum (largest root page, incremental): (8, 1)
- snapshot() copy version-valid-for: 2
- plain copy opens with journal_mode = wal, auto_vacuum = 2
- source opens with journal_mode = wal, auto_vacuum = 2

### B. zstd levels

| File | Level | Size | Packed | Ratio | Pack time | Pack MB/s | Unpack MB/s |
|---|---|---|---|---|---|---|---|
| chunk | 1 | 29.9 MiB | 8.5 MiB | 3.51 | 44.83 ms | 700 | 1,660 |
| chunk | 3 | 29.9 MiB | 7.8 MiB | 3.86 | 70.78 ms | 443 | 1,598 |
| chunk | 6 | 29.9 MiB | 7.1 MiB | 4.22 | 186.05 ms | 169 | 1,709 |
| chunk | 9 | 29.9 MiB | 7.0 MiB | 4.29 | 292.08 ms | 107 | 1,626 |
| chunk | 12 | 29.9 MiB | 6.9 MiB | 4.33 | 721.63 ms | 43 | 1,588 |
| chunk | 19 | 29.9 MiB | 6.3 MiB | 4.76 | 7.88 s | 4 | 1,499 |
| index.db, 5,000 tracking rows | 1 | 1.7 MiB | 440.7 KiB | 4.02 | 2.64 ms | 687 | 1,649 |
| index.db, 5,000 tracking rows | 3 | 1.7 MiB | 417.9 KiB | 4.24 | 2.97 ms | 611 | 1,629 |
| index.db, 5,000 tracking rows | 6 | 1.7 MiB | 382.8 KiB | 4.63 | 7.53 ms | 241 | 2,026 |
| index.db, 5,000 tracking rows | 9 | 1.7 MiB | 383.0 KiB | 4.63 | 11.74 ms | 155 | 1,973 |
| index.db, 5,000 tracking rows | 12 | 1.7 MiB | 382.7 KiB | 4.63 | 21.23 ms | 85 | 1,936 |
| index.db, 5,000 tracking rows | 19 | 1.7 MiB | 347.0 KiB | 5.11 | 198.83 ms | 9 | 1,829 |
| replica | 1 | 4.1 MiB | 4.1 MiB | 1.00 | 2.87 ms | 1,504 | 6,172 |
| replica | 3 | 4.1 MiB | 4.1 MiB | 1.00 | 3.19 ms | 1,354 | 5,653 |
| replica | 6 | 4.1 MiB | 4.1 MiB | 1.00 | 3.41 ms | 1,268 | 5,635 |
| replica | 9 | 4.1 MiB | 4.1 MiB | 1.00 | 3.92 ms | 1,100 | 5,920 |
| replica | 12 | 4.1 MiB | 4.1 MiB | 1.00 | 5.28 ms | 817 | 5,592 |
| replica | 19 | 4.1 MiB | 4.1 MiB | 1.00 | 191.32 ms | 23 | 5,012 |

### C. A chunk sealed between the index copy and its own copy

- the index copy says 'active'; the chunk copy says 'sealed'
- naive restore: the insert fails after 816 µs: could not find a writable active chunk for 'task'
- naive restore: check ok = True
- unsealed restore: the insert lands; rotated and sealed 1; 2 rows recorded; check ok = True

## Conclusion

**Copies of one version are the same bytes.** Five backup-API copies of one chunk
version, taken quiet, with WAL frames pending, with a reader open, after a checkpoint and after
another chunk was written, are byte-identical. The backup API copies page images, and the header it
writes holds nothing that moves: the copy keeps the source's WAL marks (2/2), its page size and its
incremental auto-vacuum, with a change counter of 1. `snapshot()` changes the journal mode and so
four header bytes, but two of its copies agree with each other too. So a hash of the plain copy
names the content: a run with no parent copies and hashes each sealed chunk, finds the object it
would write already in the target, and uploads nothing. Only a different SQLite library (which
writes its version into the header) would make a new copy differ, and then the run uploads a second
object under a second name, which is still right.

**zstd level 3.** On the chunk, level 1 packs 3.5 to 1 at 670 MB/s, level 3 packs 3.9 to 1 at 440
MB/s, level 6 packs 4.2 to 1 at 170 MB/s, and level 19 packs 4.8 to 1 at 4 MB/s. Unpacking runs at
about 1,600 MB/s at every level. Level 3 stores 9% less than level 1 and still packs faster than
most links upload, while level 6 saves another 9% at a third of the speed, about the speed of a
fast link. `index.db` behaves the same way. The replica is already zstd inside, so no level gains
anything: replicas go to the target unchanged.

**A chunk sealed under the copy breaks a naive restore, and `check` does not see it.** The index
copy says `active` and the chunk copy says `sealed`; every insert then rolls back on the sealed
file and the writer gives up ("could not find a writable active chunk"), while `check` reports the
table sound, since it reads sealed chunks only. Unsealing the file, so that it agrees with the
index copy, fixes it: the insert lands, and the chunk rotates and seals again as usual. A restore
therefore makes every live chunk's file agree with its row in the index copy.
