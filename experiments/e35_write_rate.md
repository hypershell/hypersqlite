# E35: the batched write rate

Recorded by `experiments/e35_write_rate.py` on 2026-12-22.

## Question

How many rows a second does one process append through `insert_many`, by batch size? Does it hold as the table grows to 10^7 rows and beyond? What does each marker cost, what do more writers give, and how far is it from the same rows into one plain SQLite file?

## Method

One model, the widest row of an application that appends a row for each finished task: four
uuid7 columns that name things (`Stat`, `Indexed`), an outcome of six values (`Stat`,
`Indexed`), an exit status, a command of about 150 bytes and its arguments of about 100, and two
times. The table rotates at 256 MiB. Every rate is rows a second through `insert_many`, timed
around the call alone (the rows are built before it), against the same rows into one plain
SQLite file with the same table and indexes (the DDL is read from a chunk the library made).

Phases (`E35_PHASES`, default all four):

- `batch`: an empty table; batches of 1 to 10,000; markers as given, with no `Indexed` (bounds
  only) and with no `Stat` (an index only); the library and the plain file; at SQLite's default
  `synchronous` (FULL) and at NORMAL.
- `grow`: one table filled to `E35_GROW` rows in batches of 1,000, the rate kept for every
  `E35_SLAB` rows; at each power of ten from 10^6, the batch sizes again on the grown table.
  Then the plain file, the same way. Each is removed before the next is made.
- `writers`: 1, 2, 4 and 8 processes for `E35_SECONDS_W` seconds, batches of 1,000: all on one
  table, and each process cycling over three tables a batch at a time. The plain file beside it
  (one table). Each process builds four batches before the clock starts and sends them in turn
  (the store mints every key; the plain file's rows get fresh keys each time).
- `rows`: reports what each row and table took on disk at the end of `grow`.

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

## Results at de99aa1: rows a second by batch size

| Batch | full (default) | no Indexed (default) | no Stat (default) | plain SQLite (default) | full (normal) | plain SQLite (normal) |
|---|---|---|---|---|---|---|
| 1 | 4,232 | 5,519 | 4,316 | 12,401 | 4,732 | 15,979 |
| 10 | 15,698 | 30,636 | 15,873 | 36,669 | 16,512 | 39,158 |
| 100 | 19,820 | 64,838 | 19,901 | 74,581 | 19,776 | 73,686 |
| 1,000 | 20,834 | 70,437 | 20,501 | 134,465 | 20,507 | 136,752 |
| 10,000 | 20,948 | 55,305 | 20,141 | 156,835 | 20,232 | 163,711 |

## Results at de99aa1: as the table grows

**library**, batches of 1,000, the rate of each 1,000,000, every 1,000,000 rows:

| Rows in the table | Rows a second |
|---|---|
| 1,000,000 | 19,887 |
| 2,155,939 | 19,927 |
| 3,155,939 | 19,906 |
| 4,155,939 | 19,769 |
| 5,155,939 | 19,783 |
| 6,155,939 | 19,704 |
| 7,155,939 | 19,659 |
| 8,155,939 | 19,921 |
| 9,155,939 | 19,793 |
| 10,000,939 | 19,780 |
| 10,000,939 | 19,780 |

**library**, by batch size on the grown table:

| Rows in the table | 1 | 10 | 100 | 1,000 | 10,000 |
|---|---|---|---|---|---|
| 1,000,000 | 4,059 | 14,457 | 18,916 | 20,070 | 19,737 |
| 10,000,000 | 4,022 | 14,614 | 19,079 | 19,734 | 19,691 |

10,156,414 rows in 26 file(s), 6.4 GiB (676 bytes a row).

**plain SQLite**, batches of 1,000, the rate of each 1,000,000, every 1,000,000 rows:

| Rows in the table | Rows a second |
|---|---|
| 1,000,000 | 131,775 |
| 2,770,762 | 118,454 |
| 3,770,762 | 117,965 |
| 4,770,762 | 117,850 |
| 5,770,762 | 118,026 |
| 6,770,762 | 116,495 |
| 7,770,762 | 116,387 |
| 8,770,762 | 115,568 |
| 9,770,762 | 115,520 |
| 10,000,762 | 111,059 |
| 10,000,762 | 111,059 |

**plain SQLite**, by batch size on the grown table:

| Rows in the table | 1 | 10 | 100 | 1,000 | 10,000 |
|---|---|---|---|---|---|
| 1,000,000 | 11,411 | 32,506 | 63,919 | 122,280 | 152,147 |
| 10,000,000 | 11,296 | 32,344 | 60,923 | 114,298 | 140,411 |

10,728,944 rows in 1 file(s), 6.8 GiB (677 bytes a row).

## Results at de99aa1: writers in separate processes, batches of 1,000

| Target | 1 writer(s) | 2 writer(s) | 4 writer(s) | 8 writer(s) |
|---|---|---|---|---|
| library, 1 table(s) | 18,675 | 20,745 | 20,518 | 21,654 |
| library, 3 table(s) | 20,605 | 31,643 | 39,093 | 38,291 |
| plain SQLite | 52,327 | 76,770 | 84,743 | 103,664 |

## Results at 590e0ec: rows a second by batch size

| Batch | full (default) | no Indexed (default) | no Stat (default) | plain SQLite (default) | full (normal) | plain SQLite (normal) |
|---|---|---|---|---|---|---|
| 1 | 5,001 | 6,309 | 5,083 | 12,158 | 5,643 | 15,472 |
| 10 | 20,194 | 34,166 | 20,555 | 35,723 | 21,818 | 39,380 |
| 100 | 41,829 | 77,349 | 41,778 | 73,124 | 42,190 | 73,126 |
| 1,000 | 59,845 | 84,451 | 59,794 | 136,278 | 59,586 | 136,911 |
| 10,000 | 61,944 | 79,605 | 61,733 | 162,369 | 61,220 | 162,863 |

## Results at 590e0ec: as the table grows

**library**, batches of 1,000, the rate of each 1,000,000, shown every 5,000,000 rows:

| Rows in the table | Rows a second |
|---|---|
| 1,000,000 | 59,050 |
| 6,376,511 | 58,346 |
| 11,743,022 | 58,794 |
| 16,743,022 | 58,516 |
| 21,743,022 | 58,338 |
| 26,743,022 | 57,358 |
| 31,743,022 | 56,850 |
| 36,743,022 | 57,212 |
| 41,743,022 | 57,078 |
| 46,743,022 | 57,622 |
| 51,743,022 | 57,126 |
| 56,743,022 | 57,845 |
| 61,743,022 | 56,833 |
| 66,743,022 | 56,210 |
| 71,743,022 | 57,074 |
| 76,743,022 | 56,289 |
| 81,743,022 | 56,178 |
| 86,743,022 | 54,998 |
| 91,743,022 | 55,397 |
| 96,743,022 | 56,947 |
| 100,000,022 | 56,911 |

**library**, by batch size on the grown table:

| Rows in the table | 1 | 10 | 100 | 1,000 | 10,000 |
|---|---|---|---|---|---|
| 1,000,000 | 4,805 | 19,497 | 39,380 | 59,405 | 62,060 |
| 10,000,000 | 4,680 | 19,671 | 40,313 | 57,989 | 59,414 |
| 100,000,000 | 4,739 | 19,158 | 39,286 | 59,418 | 60,166 |

100,375,421 rows in 253 file(s), 63.2 GiB (676 bytes a row).

**plain SQLite**, batches of 1,000, the rate of each 1,000,000, shown every 4,000,000 rows:

| Rows in the table | Rows a second |
|---|---|
| 1,000,000 | 131,327 |
| 5,765,123 | 117,599 |
| 9,765,123 | 115,463 |
| 14,486,031 | 115,415 |
| 18,486,031 | 113,848 |
| 22,486,031 | 112,212 |
| 26,486,031 | 114,576 |
| 30,486,031 | 112,290 |
| 34,486,031 | 114,617 |
| 38,486,031 | 114,600 |
| 42,486,031 | 113,967 |
| 46,486,031 | 112,800 |
| 50,486,031 | 113,333 |
| 54,486,031 | 113,163 |
| 58,486,031 | 113,454 |
| 62,486,031 | 106,272 |
| 66,486,031 | 106,422 |
| 70,486,031 | 102,555 |
| 74,486,031 | 100,495 |
| 78,486,031 | 105,586 |
| 82,486,031 | 107,920 |
| 86,486,031 | 104,052 |
| 90,486,031 | 99,853 |
| 94,486,031 | 101,480 |
| 98,486,031 | 100,769 |
| 100,000,031 | 101,068 |

**plain SQLite**, by batch size on the grown table:

| Rows in the table | 1 | 10 | 100 | 1,000 | 10,000 |
|---|---|---|---|---|---|
| 1,000,000 | 11,511 | 33,311 | 64,200 | 122,738 | 146,684 |
| 10,000,000 | 11,149 | 31,403 | 59,895 | 112,477 | 144,989 |
| 100,000,000 | 11,335 | 24,046 | 57,780 | 97,738 | 125,987 |

100,642,441 rows in 1 file(s), 63.9 GiB (682 bytes a row).

## Results at 590e0ec: writers in separate processes, batches of 1,000

| Target | 1 writer(s) | 2 writer(s) | 4 writer(s) | 8 writer(s) |
|---|---|---|---|---|
| library, 1 table(s) | 40,135 | 55,369 | 59,234 | 65,816 |
| library, 3 table(s) | 50,625 | 85,785 | 134,624 | 171,020 |
| plain SQLite | 51,693 | 76,282 | 90,100 | 101,865 |

## Results at auto-off: rows a second by batch size

| Batch | full (default) | no Indexed (default) | no Stat (default) | plain SQLite (default) | full (normal) | plain SQLite (normal) |
|---|---|---|---|---|---|---|
| 1 | 4,918 | 6,242 | 4,871 | 11,779 | 5,388 | 15,445 |
| 1,000 | 58,871 | 85,518 | 58,894 | 130,101 | 59,289 | 130,565 |

## Results at auto-off2: rows a second by batch size

| Batch | full (default) | no Indexed (default) | no Stat (default) | plain SQLite (default) | full (normal) | plain SQLite (normal) |
|---|---|---|---|---|---|---|
| 1 | 4,907 | 6,204 | 4,850 | 11,907 | 5,358 | 15,483 |
| 1,000 | 59,380 | 85,789 | 59,433 | 130,572 | 59,408 | 131,077 |

## Results at auto-on: rows a second by batch size

| Batch | full (default) | no Indexed (default) | no Stat (default) | plain SQLite (default) | full (normal) | plain SQLite (normal) |
|---|---|---|---|---|---|---|
| 1 | 4,853 | 6,112 | 4,869 | 11,892 | 5,353 | 15,659 |
| 1,000 | 59,371 | 85,652 | 59,322 | 129,850 | 59,271 | 130,563 |

## Results at auto-on1s: rows a second by batch size

| Batch | full (default) | no Indexed (default) | no Stat (default) | plain SQLite (default) | full (normal) | plain SQLite (normal) |
|---|---|---|---|---|---|---|
| 1 | 4,889 | 6,161 | 4,874 | 11,952 | 5,373 | 15,610 |
| 1,000 | 59,166 | 84,964 | 59,176 | 129,879 | 59,209 | 130,463 |

## Results at auto-on2: rows a second by batch size

| Batch | full (default) | no Indexed (default) | no Stat (default) | plain SQLite (default) | full (normal) | plain SQLite (normal) |
|---|---|---|---|---|---|---|
| 1 | 4,844 | 6,217 | 4,864 | 11,791 | 5,359 | 15,543 |
| 1,000 | 59,096 | 85,290 | 58,995 | 130,091 | 59,194 | 131,237 |

## Sync settings and a loss of power

Both the library's chunks and the plain file are in WAL mode at SQLite's default `synchronous`
(FULL), the library's default: each commit syncs the WAL before it returns, so a committed
batch survives a process crash and, where the sync reaches the disk, a loss of power. At NORMAL
the WAL is synced only at a checkpoint: a process crash loses nothing, and a loss of power may
take the batches committed since the last checkpoint, never leaving the file inconsistent.
NORMAL gained the library 1% or less at batches of 100 and more (8% at 10, 13% at one), and
the plain file under 1% at 100 and more (10% at 10, 27% at one): past small batches the sync
is not what a batch waits for. On macOS a sync is `fsync`, which does not flush the
drive's own cache (`fullfsync` is off), so there a loss of power can take recent batches even
at FULL; on Linux `fsync` reaches the disk. The numbers here are macOS's.

## Conclusion

- **The library's ceiling was a trigger, not SQLite.** Before the change (`de99aa1`) one process
  plateaued at about 21,000 rows a second from batches of 100 up, with or without `Stat`, while
  the same table without `Indexed` reached 70,000 and the plain file 135,000 to 157,000. The
  write guard armed a TEMP trigger on every insert, and any trigger on a table makes SQLite keep
  a statement journal for each statement, which with several indexes writes most of the pages
  twice (measured apart while finding the cause: a plain file with the same five indexes took
  180,000 rows a second without a trigger and 28,000 with one that never fires). The typed
  inserts now check keys in Python and arm none.
- **After (`590e0ec`), batches of 1,000 and 10,000 run at 60,000 and 62,000 rows a second, three
  times before**: 5,000 at a batch of one (a sync per commit), 20,000 at 10, 42,000 at 100. The
  plain file is still about twice that; the rest is the library's own work per row in Python
  (minting the key in commit order, encoding the row, checking it).
- **The rate holds as the table grows.** 59,000 rows a second at 10^6 rows, 58,000 at 10^7, and
  54,000 to 58,000 all the way to 10^8 (100 million rows in 253 chunks of 256 MiB, 63 GiB, 676
  bytes a row); the sweep by batch size at 10^8 is the one at 10^6. One plain file slows as its
  indexes deepen: 131,000 at 10^6, 116,000 at 10^7, 100,000 at 10^8.
- **Markers.** `Stat` costs an insert nothing (bounds are taken at the seal). `Indexed` on five
  columns is the difference between 84,000 and 60,000 rows a second at batches of 1,000.
- **More writers.** On one table, writers share the active chunk's write lock: 40,000 rows a
  second for one, 55,000 for two, 59,000 for four, 66,000 for eight (19,000 to 22,000 before).
  Spread over three tables they write side by side: 51,000, 86,000, 135,000 and 171,000 (21,000
  to 39,000 before), past the plain file's 52,000 to 104,000 into one file. One writer here
  ran at 40,000 against 60,000 in the batch phase, and the plain file at 52,000 against 136,000,
  before and after the change alike; why a fresh process for five seconds runs slower was not
  pinned down, so this phase's rates compare numbers of writers with each other, not with the
  phases above.
- **Automatic maintenance costs an insert about 1% at most.** The labels `auto-off`, `auto-off2`
  (`HYPERSQLITE_AUTO_MAINTAIN=0`), `auto-on`, `auto-on2` (the default) and `auto-on1s`
  (`E35_EVERY=1`) ran the batch phase at batches of 1 and 1,000, 10 seconds a point. On, each
  fresh table's first insert started one pass; with a pass due every second, 11 to 15 passes ran
  during each point. Batches of 1,000 with five indexes: 58,900 and 59,400 rows a second off,
  59,400 and 59,100 on, 59,200 with a pass every second, all within the 0.9% two runs of one
  setting differ by. Single rows: 4,920 and 4,910 off, 4,850 and 4,840 on, 4,890 with a pass
  every second; on is about 1% under in both runs, the look each insert takes at the clock. The
  passes here have little to do (the tables are small and never rotate), so these are the cost
  of looking and of starting passes. What a pass that seals and warms costs a writer beside it is
  E12's: 6% for a thread on the extension route, 4% for a subprocess on the streaming route.
