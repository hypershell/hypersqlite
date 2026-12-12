# The open questions, answered for the "store" proposal

Each answer gives the position, the reason from the evidence (`experiments/eN_*.md`) or from
the examples, and what it costs.

## 1. Id routing

**Route by arrival. The library mints ids. A supplied id is accepted if its time is within the
table's `grace` of the span from the active chunk's start to now.**

Where new rows go. Every new row goes to the active chunk, whatever its id. The alternative,
routing to the chunk the id names, would reopen closed chunks for late rows. A write to a
sealed chunk takes the dirty cycle: E6 measured about 820 µs for a one-row context, against
54 µs on the active chunk's open connection. A write to an archived chunk is a full rewrite
(24 ms against 0.14 ms in the event stream example, and it grows with the chunk). E4 showed the
single active chunk is the path the engine makes fast and correct under 8 writer processes.
Routing by arrival keeps every insert on that path.

Routing by arrival is correct as the engine is built. Live chunks are always in every plan. A
sealed chunk's key range is computed from its rows at seal (from the primary-key index, in
microseconds, E7), not assumed from its name. So overlapping id ranges never make a plan miss
a row.

Who mints. The store mints a uuid7 when the record is written (`db.write` or `db.insert` with
`id=None`), and sets it on the record. Minted at arrival, an id's time is the arrival time. Then
chunk ranges barely overlap and time-range plans stay tight (the task queue's ten-minute window
read 4 of 8 chunks). uuid7 order agrees in Python, SQLite, DuckDB and Parquet (E3), so the
minted id is a usable time key everywhere.

The tolerance. Supplied ids exist for producers that mint upstream (an idempotent retry, a batch
built just before a rotation). They are accepted from the active chunk's start minus `grace` to
now plus `grace` (default 60 s), and refused with `IdRangeError` otherwise. Three reasons:

- `grace` already means "how late a write may arrive" for a closed chunk. One knob for one idea.
- The engine does not enforce a unique key across chunks: each chunk has its own primary key. A
  bounded window lets the store check a supplied id against the few chunks that could hold it
  (the live ones and at most a couple of sealed ones), each by primary key in microseconds.
  Without a window, that check would reach archived chunks and load them through DuckDB.
- An id ahead of now would be "newest" until the clock caught up, breaking `latest` reads and
  time windows. The upper limit stops that.

Costs. Chunk ranges overlap by up to `grace`, so a key-ordered read across chunks needs
`plan.merged` (concatenating in plan order is wrong), and `plan.latest` must use recorded maxima,
not chunk order. The duplicate check for supplied ids has a race: two processes inserting the
same supplied id at a rotation can both pass it. Minted ids do not have that problem. There is no
path for loading historical data with old ids; that needs a separate bulk-load design.

## 2. Which columns carry stats

**Opt-in per column. The key always has them.**

A column's bounds prune only when its values cluster by chunk: a time-correlated value, or a
rare one. In the task queue, `status` holds `done` and `failed` (or `queued` and `running`) in
every chunk, so its min and max never exclude a chunk; `exit_code = 1` pruned 6 of 8 chunks
because failures came in one stretch. In the event stream, `mag < 12` pruned 4 of 6 chunks.
Stats on every column pay on every column for pruning that only some can deliver:

- the triggers that keep a sealed chunk's bounds fire per row and per stats column (E6: 44,005
  updates/s with one column against 42,639 with three, at 10,000 updates per context);
- the seal scan grows with the column count (E7: 0.27 µs per row for 4 columns, 0.47 µs for 7);
- the tracking table gains three columns per stats column, and every plan's SQL reads them.

The person who knows the query pattern picks the columns. Cost: a column left out prunes
nothing. That is slower, never wrong. Adding a stats column later needs an engine call that does
not exist yet (it would compute bounds for every sealed chunk); see cost.md.

## 3. Size rotation

**On the live size from pragmas, `(page_count - freelist_count) * page_size`, as built.**

E5: the live size sits 6 to 8% above the size after `VACUUM` and costs two pragmas, no I/O.
`VACUUM` costs about 0.7 s and twice the chunk in temporary disk per 150 MiB chunk. File size
from `os.stat` overstated small chunks by up to 30% (the WAL) and can grow without limit
behind a long reader (E2). A user who wants sealed chunks of a given size sets the rotation
about 6% higher. Compacting at seal with `VACUUM INTO` (E5: 2.3 times faster than `VACUUM`) is
a possible later step, outside this proposal.

## 4. One rotation policy per table

*Settled.* A size or a schedule, never both: `rotation='64K'` or `rotation='@hourly'`, read by
CmdKit's `Rotation`, which is one or the other. `db.make_hyper` takes one value, so there is
nothing to combine.

## 5. The archive policy

**`archive_after`: an age, measured from when the chunk was sealed. `archive_after='2h'`.
`None` (the default) never archives.**

What must be true before a chunk is archived is that its rows have stopped changing, because a
change afterwards is a rewrite of the whole chunk. Applications know that as a length of time:
tasks finish within hours, alert scores are revised within minutes. An age says that directly.

- A count of live chunks does not. Under a size rotation a chunk spans whatever time its rows
  took to arrive, so "keep three live chunks" is minutes in a burst and days when quiet.
- Measured from seal, not from the data's time. With routing by arrival, a chunk's id range is
  not when it stopped taking writes; its seal time is (closing plus grace). If maintenance stops
  for a while, chunks seal late and so archive late: late is the safe direction.
- A schedule adds nothing: `db maintain` already runs on cron, and archives what is due when it
  runs.
- The engine already records `archive_after` this way, so this answer costs no engine work.

Cost. The age does not notice that a sealed chunk is still being updated: the archive skips a
chunk only while a write is in flight (dirty > 0). Too short a policy shows up as
`ArchivedChunkError` in the application, which is loud. A "quiet for" policy (no writes for a
duration) would be better for the task queue, but needs the engine to record each chunk's last
write.

## 6. Who runs maintenance by default

**A `db maintain` command from cron. `db.maintain()` for applications with their own scheduler.
One maintainer at a time by a lease in `index.db`.**

This is a library, not a server: no process is sure to be running. Cron runs whether or not the
application does, so seals, archives and file deletion happen during a quiet night too. A thread
in every long-running process would make N processes compete for the lease every interval, and
would stop when the process does. Maintenance also does real work that should not share a
request thread: a seal scans the chunk (E7: seconds for 5M rows), an archive converts it (E8:
about 0.5 s for a 5M-row chunk). An application with its own task system schedules
`db.maintain()` as a task.

`db maintain` takes the lease (default 10 minutes, the longest a dead maintainer can block the
next), returns at once with status 0 if someone else holds it, then rotates idle scheduled
chunks (otherwise an hourly chunk with no inserts would stay active forever), seals, archives,
repairs stale dirty chunks, and deletes queued files.

Cost: one crontab line the operator must install. Without it, chunks never seal. That stays
correct (closing chunks are in every plan) but nothing prunes and nothing archives; `db info`
shows the closing chunks piling up.

## 7. The read engine

**SQLite, one dialect for every chunk, as built.**

Every chunk is read through stdlib `sqlite3`. A SQLite chunk is opened read-only in place. An
archived chunk is read by DuckDB from Parquet, with the plan's predicate pushed down (row groups
prune on the id, E3), and the matching rows are loaded into an in-memory SQLite table with the
types recorded from the `STRICT` schema (E8: exact round trip). The application's SQL runs
unchanged on either.

DuckDB on live chunks is ruled out by evidence: its sqlite extension never pushes a key filter
into SQLite, so a point lookup reads the whole chunk (E1: 1.12 s against 4 µs). In the same
process as stdlib connections it drops SQLite's locks: a read snapshot broke, and a writer's
commit failed and lost its 1,000 rows (E2). One dialect keeps "chunks are chunks": the application writes one query.

Cost: a scan over many archived chunks moves their matching rows through Python into memory
and aggregates single-threaded per chunk (`plan.map` runs chunks in parallel threads). A split
(DuckDB SQL on Parquet chunks only) could come later as an option without changing plans or
chunks, but it would mean two dialects in application code.

## 8. Raw SQL naming a hyper table on the index connection

**Writes refused, reads allowed.**

`db.index()` hands out a connection with a SQLite authorizer that refuses `INSERT`, `UPDATE`,
`DELETE`, `DROP`, `ALTER`, and index or trigger changes on any hyper table's name (its tracking
table) and on the library's own tables. A write there can make recorded bounds lie, and then
plans prune chunks that hold matching rows: silent wrong answers. That is worth refusing
loudly. Reads are harmless and useful (a dashboard of chunk counts and sizes). A warning on
every read would be noise. The authorizer runs when a statement is prepared, costs nothing at
run time, and cannot be talked around through that connection.

Cost. The error is SQLite's generic `not authorized`. A program that opens `index.db` with its
own `sqlite3` connection can still write anything; the operations example does exactly that,
and `db check` finds the broken bound and `db check --repair` fixes it. Reading `task` on the
index connection returns chunk rows, not tasks, which surprises at first.

## 9. Python floor

**3.14.** Stdlib `uuid.uuid7()` mints monotonic ids within a process, and CmdKit v3 already
requires 3.14. The prototype also uses `itertools.batched`, PEP 695 type parameters and
`typing.dataclass_transform`, all older than 3.14. Nothing argues for going lower.

## 10. Collated TEXT columns as stats columns

**Refused, as built.**

Bounds are compared in the tracking table with `BINARY` collation. For a `NOCASE` column,
`'B' < 'a'` in binary but not in the column's own order, so a bound check could prune a chunk
that holds a matching row: a wrong answer, silently. Supporting it means declaring the bound
columns with the same collation, never pushing a collated comparison into Parquet (whose
min/max statistics are binary), and testing every operator under every collation. Refusing is
cheap and loud, and lifting it later breaks nobody. The engine's refusal is coarser than needed
(any `COLLATE` in the table refuses every `TEXT` stats column); that is acceptable for now.

## 11. Repairing a dirty chunk while a writer may be live

**Only under the maintenance lease, and only after the chunk has stayed dirty longer than a
stale age (default 1 hour).**

E6: a crash leaves the chunk dirty, and every plan keeps a dirty chunk, so the only cost of
leaving it is speed. Clearing the count of a writer that is still live is a correctness bug:
its release takes the count to -1, the next writer's dirty cycle brings it to 0 while that
writer is mid-write, and plans then prune on bounds that may not cover its rows. Waiting costs
little; guessing wrong costs wrong answers. So wait far longer than any write context (E6's are
milliseconds).

Claims that record their owner were considered and rejected. Every dirty cycle would write its
owner into `index.db`; E6 found that the per-context index transactions are already the main
cost of small writes. And an owner on another host cannot be checked for liveness from here (a
process id means nothing across machines sharing a file system). Time works across hosts. The
lease stops two repairers racing each other.

Wrong bounds on a chunk (not a dirty count) are repaired at once by `check --repair`: the
bounds are recomputed and copied into `index.db`, which is safe even with a live writer,
because its own copy-back only widens them.

Engine gap: the engine records no time with the dirty count. The prototype keeps its own record
of when maintenance first saw each chunk dirty, which cannot see a count that dropped to zero
and rose again between runs. The real library needs a `dirty_since` column, set when the count
goes from 0 to 1 and cleared when it returns to 0.
