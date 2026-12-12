# The open questions, answered for the "functions" proposal

Each answer gives the position, the reason from the evidence (`experiments/eN_*.md`) or from the
examples, and what it costs. Numbers marked "prototype" were measured on this folder's
`proto.py` on one machine with a warm cache; they are for orientation, not a benchmark.

## 1. Id routing

**Route by id. Each chunk owns the ids from its own id up to the next chunk's id. A row whose
id is older than the active chunk goes to the chunk that owns it: a closing or sealed chunk is
reopened under the dirty cycle; an archived chunk refuses it with `ArchivedChunkError`, writing
nothing, so the caller decides whether to `rewrite`. The library mints ids (`new_id(conn)`, at
the connection's clock); supplied uuid7s are accepted freely in the past, and up to `grace`
ahead of the clock.**

How it works. Inserts go to the active chunk inside `BEGIN IMMEDIATE`, as in the engine. Before
the block commits, the library looks for rows below the active chunk's id (one primary-key range
probe, empty in the common case) and moves them to the chunks their ids name. Those rows can only
be the block's own: every committed row of the active chunk is at or above its id. So the move
never duplicates a committed row. If any target is archived, the whole block rolls back.

What it buys:

- **Chunk ranges do not overlap.** Under routing by arrival, a late row with last week's id sits
  in today's chunk; once sealed, that chunk's recorded id range reaches back to last week, and
  every time-range plan for last week keeps it, for good. One bad producer (or a `uuid4` key)
  widens the active chunk to cover nearly everything. Under routing by id a chunk's recorded id
  range stays inside the range it owns, so time-window plans stay tight however late data
  arrives (the task queue's ten-minute window read 3 of 7 chunks).
- **Chunk order is key order** (to the millisecond of a rotation). The task queue's window read
  concatenates chunks in plan order and gets id order without a merge. `newest` read 1 of 6
  chunks for the latest 10 alerts. Under arrival both need a merge across chunks, because
  ranges overlap by up to `grace`.
- **A unique key across chunks, for free.** A repeated id lands in the chunk that already holds
  it and fails on that chunk's primary key. A producer retrying a batch after a crash gets
  `IntegrityError`, not silent duplicates. Routing by arrival needs an explicit cross-chunk
  probe for that, bounded by a time window, and racy at a rotation.
- **The archive policy becomes a statement about rows** (question 5): "rows whose ids are older
  than two hours are frozen" is exact, because no row older than that can be in a live chunk.
- **Locating a row needs no stats.** The owning chunk is one lookup in the tracking table.
  `updating` still probes (bounds plus a primary-key lookup per candidate, as built), but with
  ranges apart the candidates are the live chunks and one sealed chunk.

What it costs:

- **Late rows are slower.** A late row into a sealed chunk takes the dirty cycle: two `index.db`
  transactions and the chunk's triggers. E6 measured 820 µs for a one-row context on a fresh
  connection against 54 µs on a persistent one. With the engine's cached connections the
  prototype measured about 330 µs for a one-row `inserting` block whose row is routed to a
  sealed chunk, against 75 µs for an ordinary one (and 70 µs for the engine's writer alone, so
  the routing check costs about 5 µs per block when nothing is late).
- **Late rows into archived chunks are refused.** That is loud, and it is the point: the caller
  chooses between dropping the row and paying for a `rewrite` (about 24 ms for a 3,300-row
  chunk in the event stream example, growing with the chunk). It does mean a producer of late
  data must handle `ArchivedChunkError`, and must know how late its data can be relative to
  `archive_after`.
- **A block whose rows span chunks is not atomic.** Each target chunk commits on its own, then
  the active chunk. A failure in between leaves the routed rows written; a retry then fails on
  their primary key, which is at least loud.
- **History older than the first chunk piles into the oldest chunk.** Routing never creates a
  chunk in the past, and only the active chunk rotates. Loading a year of history into a table
  made today puts all of it into one chunk. That needs an engine call to register a chunk for a
  past range (cost.md, engine gaps). The same rule means rows inserted with ids older than a
  `drop_before` cutoff land in the oldest remaining chunk.
- **The upper edge is not exact.** Two things put a row in a chunk above the next chunk's id:
  rows inserted in the same millisecond as the rotation (the engine names a size-rotated chunk
  with random low bits), and supplied ids ahead of the clock inserted before a rotation. Plans
  do not care (they use recorded bounds). `route` looks one chunk back for a miss, `newest` uses
  recorded maxima, and the archive policy is off by at most `grace`. A reader that concatenates
  chunks and needs strict order must sort rows from a rotation's millisecond.
- With a frozen test clock, every size rotation splits the batch minted in its millisecond
  (about half the rows go to the closing chunk by the dirty cycle). The task queue example
  shows it: its chunks hold row counts that are not multiples of 100. Harmless, but visible;
  with a moving clock only rows minted in the rotation's own millisecond are affected.

Who mints, and how far a supplied id may be. The library mints (`new_id(conn)` is stdlib
`uuid.uuid7()` on the real clock, so ids are monotonic within the process; uuid7 order agrees in
Python, SQLite, DuckDB and Parquet, E3). Supplied ids in the past are accepted without limit,
because the chunk they belong to is always known and each goes there: there is no reason to
refuse them, and refusing would leave late producers with no path. Ids ahead of the clock are
accepted up to `grace` (default 60 s), for clock skew between hosts and small clock steps, and
refused beyond (`IdRangeError`): an id far ahead would sit in the active chunk and break the
upper edge of every later range.

## 2. Which columns carry stats

**Opt-in per column. The key always has them.**

Bounds prune only where values cluster by chunk. In the task queue, `status` holds `done` and
`failed` in every chunk, so its range never excludes one; `exit_code = 1` kept 1 of 6 sealed
chunks because failures came in one stretch. In the event stream, `mag < 12` kept 1 of 5 closed
chunks. Every stats column costs on every write and seal: per-row triggers per column on sealed
chunks (E6: 44,005 updates/s with one column against 42,639 with three), a wider seal scan (E7:
0.27 µs per row for 4 columns, 0.47 µs for 7), three tracking columns each. The person who knows
the queries picks the columns; a column left out prunes nothing, which is slower, never wrong.
Routing by id does not need stats at all: ranges come from chunk ids.

## 3. Size rotation

**On the live size from pragmas, as built.** E5: `(page_count - freelist_count) * page_size`
sits 6 to 8% above the post-`VACUUM` size, costs two pragmas, and needs no I/O. `VACUUM` costs
about 0.7 s and twice the chunk in temporary disk per 150 MiB chunk, and `os.stat` overstates by
up to 30% because of the WAL. Set the rotation about 6% higher to aim at a sealed size.

## 4. One rotation policy per table

*Settled.* `rotation='64K'` or `rotation='@hourly'`, one value, read by CmdKit's `Rotation`.
The keyword is a noun (the table's setting) so that it does not collide with the verb
`hypersqlite.rotate(conn, table)` (the action).

## 5. The archive policy

**`archive_after`: an age of data. A sealed, clean chunk is archived once every id its range can
hold is older than `archive_after`, that is, once the next chunk's id is that old.
`archive_after='2h'`. `None` (the default) never archives.**

Why an age of data. Under routing by id a chunk's range is the set of ids it can ever hold, so
the policy reads as a rule about rows: rows whose ids are more than two hours old are frozen.
That is the rule a producer of late data needs, because the same cutoff tells it which late
rows will be refused. An age measured from seal (the engine's current rule) depends on when
maintenance happened to run, and says nothing a producer can check.

- A count of live chunks changes meaning with load under size rotation (minutes in a burst,
  days when quiet).
- A schedule adds nothing to an age: `maintain` runs on whatever schedule the application has.
- The event stream archived the 00:00 to 03:00 chunks at 06:00, and the 04:00 chunk stayed
  sealed. Under an hourly rotation the two rules differ only by grace; under size rotation they
  can differ by the whole span of a chunk.

Costs. The age does not notice that a sealed chunk is still being updated: archiving skips a
chunk only while a write is in flight (dirty > 0), and a policy shorter than the time rows keep
changing shows up as `ArchivedChunkError` in production, loud but late. If maintenance stops
for a day, the first pass afterwards archives everything due at once. The engine stores
`archive_after` with its own meaning (age since seal); this layer reuses the column with its
own rule, so the engine's `archive_due` must not be called (an engine change, cost.md). A chunk
can hold ids up to `grace` past its range (question 1), so its newest row may be up to `grace`
younger than `archive_after` when it is archived.

## 6. Who runs maintenance by default

**No one, by default. The application calls `hypersqlite.maintain(conn)` from whatever scheduler
it already has; the `db maintain` command is that call, for cron or an operator. One maintainer
at a time, by a lease in `index.db`.**

A library has no process of its own. The applications this is for already schedule things:
a task server has a loop, a pipeline has a workflow engine, a service has a timer, and every
host has cron. Picking one for them adds a moving part they did not choose. A background thread
in every process makes N processes compete for the lease every interval, stops when the process
does, and puts seconds of work (a seal scan, E7; an archive, E8) inside a process that may be
serving requests. A function is the smallest unit that every scheduler can call. `db maintain`
gives cron users the same call without writing code.

The lease is needed, not only tidy: two archivers working on the same chunk at once can delete
its Parquet file (an engine gap, cost.md). `maintain` takes the lease `maintain` (default 10
minutes, the longest a dead maintainer can block the next) and returns `None` at once if another
holds it. A direct `archive(conn)` call does not take it.

Cost: if nobody wires it up, nothing seals or archives. Reads stay correct (live chunks are in
every plan) and get slower; `info` shows the closing chunks piling up. It is one line in the
application's scheduler, but it is a line someone must write.

## 7. The read engine

**SQLite, one dialect for every chunk, as built.** A SQLite chunk is opened read-only in place;
an archived chunk is read by DuckDB from Parquet with the plan's predicate pushed down (row
groups prune on the id, E3) and loaded into an in-memory SQLite table with types from the
recorded `STRICT` schema (E8: exact). DuckDB never opens a SQLite file: its sqlite extension
reads a whole chunk for a point lookup (E1: 1.12 s against 4 µs) and breaks SQLite's locks in a
process that also uses stdlib connections (E2: a broken snapshot, a lost commit). One dialect is
also what makes "chunks are chunks" true for the application's SQL. Cost: archived chunks pass
their matching rows through Python, single-threaded per chunk; the event stream's window read
uses a thread pool over chunks, which works because each chunk read opens its own connection
(opening and loading are one thread at a time, because of an engine gap listed in cost.md).

## 8. Raw SQL naming a hyper table on the index connection

**Allowed, and documented as the discovery interface. `explain` says so.**

The connection is the application's own `sqlite3` connection, by the design of this proposal.
`SELECT * FROM task` on it lists the chunks with their state, format, dirty count, rows and
bounds, and that is the most direct way to see a site: no extra API to learn, and any SQLite
tool shows the same thing. Refusing writes with an authorizer would mean the library installs
a hook on a connection it handed to the user as plain stdlib, and it would still not stop any
other connection (the operations example breaks a bound and deletes the tracking rows through
plain SQL; `check` and `rebuild` put both right).

Cost: the name confusion is real and silent. On `conn`, `task` means the tracking table:
`SELECT count(*) FROM task` counts chunks, and `DELETE FROM task WHERE id < ?`, written to
delete old tasks, unregisters chunks, whose rows then vanish from every read until `rebuild`.
A write that narrows a bound makes plans skip rows until `check(repair=True)`. The reference
says this plainly; it cannot prevent it. A later engine change could give tracking tables their
own names (`_chunks_task`), which would remove the confusion without refusing anything.

## 9. Python floor

**3.14.** Stdlib `uuid.uuid7()` (monotonic within a process) and CmdKit v3 both need it. The
prototype also uses PEP 695 `type` aliases and `typing.overload`, both older.

## 10. Collated TEXT columns as stats columns

**Refused for now, as built.** Bounds are compared with `BINARY` collation in the tracking table
and in Parquet statistics. For a `NOCASE` column, `'B' < 'a'` in binary but not in the column's
order, so a bound check could prune a chunk holding a matching row, silently. Supporting it
means collated bound columns, no collated pushdown into Parquet, and tests of every operator
under every collation. Refusing is loud and can be lifted later without breaking anyone.

## 11. Repairing a dirty chunk while a writer may be live

**Only by an explicit `check(conn, repair=True)`, run by an operator when no writer is live.
`maintain` never clears a dirty count. `db check --repair` refuses to run without `--yes`, the
operator's word that the writers are stopped.**

E6: a crash leaves the chunk dirty, and every plan keeps a dirty chunk, so leaving it costs
speed only. Clearing a live writer's count is a correctness bug: its release takes the count to
-1, the next writer's cycle brings it to 0 while that writer is mid-write, and plans then prune
on bounds that may not cover its rows. Nothing the engine records can tell a crashed writer's
count from a live one (no owner, no time). Claims that record their owner add an `index.db`
write per dirty cycle (E6: those transactions are already the main cost of small writes) and
cannot check liveness across hosts. A stale age (the store proposal's choice) needs an engine
column and is still a guess. The operator, who knows whether the writers are stopped, is the
only party that knows for sure.

Cost: a crashed writer's chunk stays dirty, read by every plan and never archived, until someone
runs the repair, and for a service that runs all day that means a pause of its writers. `info`
and `check` report dirty chunks, so it is visible; it is not automatic.
