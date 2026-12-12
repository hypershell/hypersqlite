# The open questions, as the "tables" proposal answers them

Each answer gives the position, the reason from the evidence, and what it costs. The experiment
numbers refer to `experiments/eN_*.md`.

## 1. Id routing

**Route by arrival. The library mints ids. A supplied id is accepted if it lies within the table's
id tolerance (default 5 minutes) of the active chunk's span; otherwise the whole batch is refused.**

Every row goes to the active chunk. The library mints keys as uuid7 at the store's clock:
`insert` mints for rows that lack a key, `batch` registers `new_id()` as an SQL function, and
`table.new_id()` serves code that needs the key before the insert. An application may still supply
a key. On leaving a batch, the library reads the smallest and largest key the batch inserted (one
range query on the rowid) and raises `IdRangeError` if one is older than the active chunk's start
minus the tolerance, or newer than now plus the tolerance. The tolerance is a per-table policy
(`id_tolerance`).

Why arrival:

- Rotation is correct under contention exactly because every writer appends to the one active
  chunk (E4: eight writer processes, every row found once, never two active chunks). Route by id
  would send a late row to a sealed chunk (a dirty cycle per insert: about 800 µs a context against
  54 µs on an open connection, E6) or to an archived one, where an insert becomes a rewrite of the
  whole Parquet file. An insert must never cost a rewrite.
- Overlapping id ranges are safe because pruning never trusts a chunk's name, only its recorded
  bounds. The key always carries stats, every chunk's id range is recorded at seal, and plans,
  `update`, `drop_before` (which trims straddlers) and `Plan.latest` (which skips a chunk only by
  its recorded newest key) all work from those bounds.

Why a tolerance at all, if overlap is safe: overlap costs pruning. A row with a day-old id in
today's chunk widens that chunk's id range to a day, and every time-range read over that day keeps
it. The tolerance keeps overlap to minutes, so `ts(id)` stays close to arrival time and time-range
plans stay tight. Five minutes covers a batch built just before a rotation (seconds), clock skew
between hosts running NTP (milliseconds), and a client that retries a failed submission
(minutes). It refuses the case that should not take this path: loading history. Historical data
goes into an ordinary table first and is made hyper (its rows move into the first chunk), or the
tolerance is raised for the duration of the load with `set_policy`.

Cost: two indexed reads per batch. A supplied-id workload with large skew must raise the
tolerance and accept looser pruning. The check reads only rows inserted in the batch (by rowid), so
a batch that also `UPDATE`s a row to an out-of-range key is not caught.

## 2. Which columns carry stats

**Every column, by default. `make_hyper(..., no_stats=[...])` opts columns out. The key always
carries stats.**

The cost is small and paid off the write path; the pruning is free and needs no foresight.

- Inserts never pay. Rows go to the active chunk, which has no triggers; triggers are installed at
  seal.
- Sealing pays one scan. E7 computes every column's bounds in one statement: 0.47 µs per row for 7
  columns against 0.27 µs for 4 (468 ms against 266 ms for a 1M-row chunk; 2.4 s against 1.3 s at
  5M rows, a 755 MiB chunk). That is a few tenths of a microsecond per row per column, once per
  chunk, in the maintainer. Columns declared `NOT NULL` skip the NULL count, and the key comes from
  its index in microseconds.
- Updates to sealed chunks pay only for the columns they change. The triggers are `AFTER UPDATE OF
  column`, so a stats column that an `UPDATE` does not name costs nothing. E6: touching 1 column
  against 3 ran 44,005 against 42,639 updates per second (10,000 per context, 1M rows), and the
  dirty-cycle overhead dominates small contexts either way (820 µs against 762 µs without bounds
  work).
- The tracking table gains three columns per stats column, one row per chunk: bytes, not rows.
- Pruning is one SQL query over the tracking rows, whatever the number of stats columns.

The alternative, opt-in, fails silently: a predicate on a column without stats is correct but
prunes nothing, and the application finds out from latency. With every column carrying stats, the
first read that filters on `exit_code` prunes without anyone having planned for it.

Where the default is weak, honestly:

- **Columns that change after insert.** Bounds only widen (triggers widen, nothing shrinks), so a
  sealed chunk's bounds cover every value its rows have *ever* held since the seal. A lifecycle
  column such as `status` (`queued`, `running`, `done`, `failed`) sealed while tasks were queued
  ends up with bounds from `done` to `running`, which still admit `queued`: a read for queued tasks
  keeps every such chunk forever. Pruning on the *final* states works (`exit_code > 0` in
  `examples/task_queue.py` prunes 5 of 8 chunks, because chunks without failures record exit codes
  `0` to `0`). Archiving does not tighten bounds today; it should (one scan, E7), see `cost.md`.
- **Free text** (`command` in the examples) costs scan time at seal and prunes almost nothing.
  That is what `no_stats` is for; the examples opt it out.
- **Wide tables.** Three tracking columns per stats column against SQLite's 2,000-column limit caps
  stats at about 660 columns.
- **Collated `TEXT` columns** are left out with a warning until the engine supports them (10).
- **Not measured:** two triggers per stats column make each sealed chunk's schema longer, and every
  open of a chunk parses it. E6 measured triggers on 1 and 3 columns, not 20.

## 3. Size rotation

**Rotate on the live size from pragmas. No `VACUUM`.**

E5: `(page_count - freelist_count) * page_size` costs two pragmas and no I/O, and ran 6.3% to 7.6%
above the post-`VACUUM` size. `VACUUM` cost 0.7 s and twice the compacted size in extra disk per
150 MiB chunk to recover those 6%. `os.stat` is wrong (the WAL can reach hundreds of MiB behind a
reader, E2). A size policy is therefore a *live*-size policy: `'64K'` means 64 KiB in use, checked
before each batch, and documented as such. A user aiming at a sealed size multiplies by about 0.94.
Compaction at seal buys nothing for chunks that will be archived, since Parquet is written from the
rows, not the pages.

## 4. One rotation policy per table

Settled: a size or a schedule, never both. `make_hyper(rotation=...)` takes one CmdKit `Rotation`
text (`'64K'`, `'@hourly'`); `set_policy(rotation=...)` changes it for the next rotation.

## 5. The archive policy

**`archive_age`: archive a clean sealed chunk once its newest row is older than this age. One
duration per table, or `None` for never.**

"Newest row" is the chunk's recorded maximum key, so the age is the data's age, not the time since
sealing. Reasons:

- It says what users mean: "keep the last two hours in SQLite". The example's `archive_age='2h'`
  reads that way.
- It does not depend on when maintenance ran. Seal time is when a maintainer got to the chunk: if
  maintenance was down for a day, every chunk is sealed at once and a seal-age policy delays all of
  them by another full age. `rebuild_index` also sets the seal time to now, restarting that clock.
  The key's maximum is in the chunk itself (its `_bounds`, or the Parquet statistics) and survives
  a rebuild.
- It needs nothing new in the files: the key always carries stats.

Not a schedule: a schedule says when maintenance runs, which is the maintainer's business (`db
maintain` from cron, or the thread's interval), not which chunks are due. Not a count of live
chunks: the count depends on ingest rate, so the line between SQLite and Parquet would move with
load, and the same query would be fast one day and slow the next. Disk limits are a retention
question, answered by `drop_before`.

Cost: an application whose rows keep changing must set `archive_age` beyond the longest time a row
changes (for a task queue, the longest task plus a margin); otherwise `update` raises
`ArchivedChunkError`. That failure is loud, not silent. A dirty chunk is never archived (engine).

The engine's `archive_after` counts from the seal; the prototype keeps `archive_age` in a table of
its own and archives by the key's maximum (an engine gap, `cost.md`).

## 6. Who runs maintenance by default

**A background thread in every long-running process that writes, under a lease in `index.db`, with
`db maintain` for cron and everything else.**

`Store(..., maintain='auto')` (the default) starts a thread the first time the store writes. The
thread has its own connections (the engine's index connection must not be shared by two threads
mid-transaction), waits one interval (default 60 s), and then each interval tries the `maintain`
lease: if free, expired, or already its own, it holds it (for five intervals, renewed each pass)
and rotates what is due, seals, archives by `archive_age`, and collects deferred files. One process
is the maintainer at a time; when it dies, another takes over within five intervals. The thread
stops at `close()` and at interpreter exit, giving the lease back.

Why: someone must seal and archive, and an idle schedule table needs someone to rotate it. A
process that writes is alive when data is arriving, which is when the work exists, and a writing
service rarely has a cron entry beside it. The lease keeps many such processes from duplicating
work; correctness does not depend on it (E4: rotation is correct with eight writers racing).
`db maintain` (one pass, or `--loop`) serves deployments that prefer cron or systemd, and processes
that only read; an application with its own task system calls `store.maintain()` from it.
`MaintainedDatabase --no-maintain` turns the thread off where cron does the job.

Costs: maintenance work (sealing scans, Parquet writes: 0.54 s for a 5M-row chunk, E8) runs inside
an application process, on a thread, competing with it. A short script that writes once starts a
thread that rarely does anything, because the first pass waits an interval. A process killed
outright during an archive leaves a staged or unregistered file, which `check` reports as an orphan.
Readers that never write never maintain: a read-only deployment needs `db maintain`.

## 7. The read engine

**SQLite is the one read dialect. Archived chunks are loaded into SQLite, with DuckDB reading only
Parquet files and pushing down what it safely can.**

E1: DuckDB's sqlite extension never pushes a key filter into SQLite (a point lookup 1.12 s against
4 µs). E2: in one process, DuckDB opening a SQLite file that stdlib `sqlite3` has open drops
SQLite's locks, loses committed writes and breaks snapshots; its parallel scan of a live chunk mixes
snapshots. So DuckDB never opens a SQLite file (the engine as built), and the application writes one
dialect for every chunk. An archived chunk is read by DuckDB from Parquet, filtered by row-group
statistics and the pushed-down predicate (E3: a 1% id range read 2 of 98 row groups), and loaded
into an in-memory SQLite table with types from the recorded schema (E8).

Cost: a read that needs most of a large archived chunk loads most of it into memory, and per-chunk
aggregation runs in SQLite, slower than DuckDB would aggregate Parquet natively. If that matters
later, an opt-in path can hand DuckDB the Parquet files of a plan for DuckDB-dialect SQL without
ever touching SQLite files; nothing in this interface prevents it.

## 8. Raw SQL on a tracking table through the index connection

**Allowed, and warned about at prepare time with `TrackingTableWarning`.**

How: the index connection the library hands out (`store.index`) carries an SQLite authorizer. When
a statement reads or writes a hyper table's name in `main` (which on `index.db` is its tracking
table) or any library table, the authorizer issues a warning, once per prepared statement, pointing
at the application's line. Writes get the word "writes" in the message. Every read connection a
plan opens carries the same authorizer for `idx.<hyper table>`, where an innocent-looking join to
`idx.task` would read tracking rows instead of tasks. The authorizer runs when a statement is
prepared, not per row; Python's statement cache means a repeated statement is checked once.

Why not refuse: operators need the tracking rows for diagnosis and surgery (`examples/operations.py`
breaks a bound and deletes tracking rows on purpose, to show `check` and `rebuild_index`), and a
refusal would need SQL parsing to tell a deliberate read from an accidental one. Why not silence: a
query on `task` through `index.db` that returns chunk rows instead of tasks is the most natural
mistake a newcomer can make with this layout.

Also: a table handle checks on every write whether its table has become hyper, so a handle made
before `make_hyper` never writes into the tracking table afterwards.

Limits: a connection the application opens to `index.db` itself has no authorizer. SQLite reports
`count(*) FROM idx.task` without a schema name, so on read connections that one form is missed.

## 9. Python floor

**3.14.** Stdlib `uuid.uuid7()` mints monotonic keys within a process, which the library relies on,
and CmdKit v3, which the `db` commands use, already needs 3.14. Cost: deployments on older Pythons
cannot use the library.

## 10. Collated `TEXT` columns as stats columns

**Supported, by declaring each bound column with the same collation as its source column.**

With stats on every column, refusing collated columns would refuse whole tables or silently drop
their text columns. And the bound comparison must match the row comparison: under `NOCASE`, `name =
'abc'` matches `'ABC'`, so a bound compared in `BINARY` would prune a chunk that holds a match. The
engine already gives bound columns the source column's affinity for the same reason (`BOUND_TYPES`
in `catalog.py`); collation is the other half.

What the engine must change:

- `make_hyper` refuses any `TEXT` stats column when `COLLATE` appears anywhere in the `CREATE
  TABLE`, even on another column. It must read each column's collation instead.
- `tracking_ddl` declares `name_min` and `name_max` as `TEXT COLLATE <same>`; pruning SQL then
  compares in that collation without change.
- `check`'s `_outside` compares stored and actual bounds with plain parameters; it must compare
  through the bound columns (or with an explicit `COLLATE`).
- Bounds computed by SQLite (`compute_bounds`, `min()` and `max()` on the column) already use the
  column's collation. The triggers compare `NEW.col` with `lo` in `_bounds`, an untyped column;
  whether the column's collation applies there must be tested, and an explicit `COLLATE` written
  into the trigger if not.
- Bounds computed by DuckDB from Parquet (`parquet_bounds`, used by `rebuild_index`) are binary.
  For a collated column they must be computed in SQLite after loading, or the column left
  unbounded (always a candidate) until it is.
- `parquet_sql` takes one `collated` flag for the whole table; it must be per column, so a collated
  column is never pushed down to DuckDB while others still are.

Until then the prototype leaves collated `TEXT` columns out of the default stats, with a warning.

## 11. Repairing a dirty chunk while a writer may be live

**Claims that record their owner. Repair recomputes bounds only for chunks whose claims all belong
to dead processes, and sets the dirty count to the number of live claims, never blindly to zero.**

Each write to a closing, sealed or archived chunk records a claim (table, chunk, host, process id,
a per-store token, start time) in the same index transaction as `dirty + 1`, and deletes it in the
same transaction as `dirty - 1`. A crashed writer leaves both behind. `check(repair=True)` looks at
each dirty chunk's claims: on this host a claim is dead if its process id no longer exists; a
reused process id reads as alive, which only delays a repair. A claim from another host cannot be
probed, so it counts as live until it is older than a stale age (one hour in the prototype); `db
check --repair` run on the owner's host settles it at once.

Why not "repair only under the maintenance lease after a stale age": E6 shows the dirty count is
what keeps a crashed write correct (the chunk stays a candidate until repaired), and E6 also notes
that `check(repair=True)` zeroes the count, which would clear a live writer's. A stale age alone
must either wait longer than any write context can last, which the library cannot know (an
application can hold a context for minutes), or risk exactly that. A claim answers the question
exactly on one host, which is the usual deployment: SQLite's locking is not to be trusted on network
filesystems anyway.

`examples/operations.py` shows both cases: a child process killed inside `update` leaves the chunk
dirty and is repaired, while a live `update` in the running process makes repair refuse.

Cost: one row written and deleted per write context to a non-active chunk, inside transactions that
already happen. The prototype cannot put the claim in the engine's transaction, so it writes the
claim in its own (two more index transactions per `update`), and the engine's repair is all chunks
or none: the prototype refuses the whole table while any dirty chunk has a live claim. Both are
engine changes listed in `cost.md`.
