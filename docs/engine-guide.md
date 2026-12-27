> **The engine beneath the typed surface.** This guide describes `hypersqlite.tables`, the layer the typed surface ([guide.md](guide.md)) runs on: chunks, plans and raw SQL on each chunk. Whether this layer is public is not ruled; its names may change.

# The engine: a user guide to `hypersqlite.tables`

This guide explains how HyperSQLite stores rows, then how to write, read, analyse and look after
a store through the engine. The [engine reference](engine-reference.md) lists every call. [layout.md](layout.md) describes the
files on disk.

## The model

A **store** is a directory. Its `index.db` is an ordinary SQLite database: you create your tables
there with plain SQL, and any table can stay ordinary for good.

A **hyper table** is a `STRICT` table whose primary key is a single `BLOB` column holding a UUIDv7
(the default name is `id`). Once you make a table hyper, its rows live in **chunks**: SQLite files
in a folder named after the table, each named by a UUIDv7. `index.db` keeps one **tracking row** per
chunk, in a table with the hyper table's own name.

A chunk moves through three states:

- **active** takes inserts. There is exactly one active chunk per table.
- **closing** has been rotated out: no insert reaches it. It waits a grace period (`grace`,
  default 60 s) before it is sealed, so the changes that follow soon after rows arrive (a status
  set when a task ends) land before its bounds are computed. A seal computes them exactly; after
  it they only widen.
- **sealed** has had its bounds computed. For every stats column, the chunk records the minimum,
  the maximum and the number of NULLs. Triggers keep those bounds covering the rows if the chunk
  is written again.

The active chunk **rotates** by one policy, either a size (`'512MB'`, the chunk's live size from
SQLite's page counts) or a schedule (`'@hourly'`, `'0 0 * * *'`), never both. An insert that finds
its chunk due rotates it first. A schedule table that receives no inserts rotates when maintenance
runs.

**Stats are opt-in.** Name the columns you filter by: `make_hyper('@daily', stats=['status',
'exit_code'])`. The key always has stats. Each stats column adds three columns to the tracking
table and one aggregate to the work of sealing a chunk. A predicate on a column without stats is
allowed, but it prunes nothing, and `plan.explain()` says so.

Every chunk keeps its `.db` for life. For analytics, a sealed chunk can also have a **replica**, a
Parquet copy built from one version of the chunk and kept beside it (`{id}.v{version}.pq`). See
[Analytics](#analytics-duckdb).

## Ids and where rows go

**The library mints ids.** `table.insert(rows)` gives every row without a key a fresh UUIDv7 at the
store's clock and returns the keys in order. Ids minted within one millisecond come out in order.
Inside `table.batch()`, `new_id()` is an SQL function that does the same.

**Rows are routed by arrival.** Every insert goes to the active chunk, whatever its id says. So an
id supplied by the application must be close to now. The table's `id_tolerance` (default five
minutes) is the limit. Every key a batch inserts or changes must be a 16-byte UUIDv7 no further from
now than that; one that is not raises `IdRangeError`, and the batch is rolled back whole. An update
context (`table.update`, `update_many`) changes rows in place: it refuses inserts and key changes,
unless the block itself issues `ROLLBACK` (a limit, below). The tolerance lets a client that minted ids a moment ago, or a slightly skewed
clock, insert normally. It keeps every chunk's id range close to its time span, which is what
time-range reads prune on. Importing history with old ids is not supported in this release.

Chunk ranges therefore overlap by up to the tolerance. Plans never assume they don't: a chunk is
kept or pruned by its recorded bounds, and `plan.latest` checks those bounds rather than chunk
order.

## Writing

```python
ids = tasks.insert({'command': cmd, 'status': 'queued'} for cmd in commands)

with tasks.batch() as conn:  # your own SQL, on the active chunk
    conn.executemany("INSERT INTO task (id, command, status) VALUES (new_id(), ?, 'queued')", rows)

with tasks.update(task_id) as conn:  # the chunk that holds the row, however old
    conn.execute("UPDATE task SET status = 'running' WHERE id = ?", (task_id.bytes,))

for conn, hits in tasks.update_many(finished):  # one transaction per chunk
    conn.executemany("UPDATE task SET status = 'done' WHERE id = ?", [(h,) for h in hits])
```

Statements in a batch reach only the active chunk. To change rows by id, use `update` or
`update_many`. They find the chunk that holds each row, and `update_many` locates every id before
it writes anything.

**Writing to a sealed or closing chunk** goes through the *dirty cycle*. The chunk's tracking row
is marked dirty, with a claim naming your process, for the length of the transaction, so every plan
keeps it. Triggers widen the chunk's bounds to cover the change. On commit, the widened bounds are
copied to the index and the chunk's `version` goes up, which makes its replica stale. This is
correct and cheap: well under a millisecond per transaction (E6). Group many rows of one chunk into
one transaction, which is what `update_many` does. Bounds only widen on this path, so a chunk
rewritten often prunes less until its replica is rebuilt, which recomputes its bounds exactly.

## Reading with plans

A **plan** is the set of chunks a predicate may match. You hand it SQL for one chunk, with
`{where}` where the plan's predicate goes:

```python
failed = tasks.plan(tasks.c.exit_code > 0)
for row in failed.query('SELECT id, command FROM task WHERE {where} ORDER BY id'):
    ...
```

Predicates are built from `table.c` (or `hypersqlite.predicate.Col`) with comparisons, `between`, `isin`,
`is_null`, `not_null`, `id.time_between(start, end)`, and `&`, `|` and `~`. Pruning runs in SQL
against `index.db`, so SQLite's own comparison rules decide which chunks are kept.

**The plan's view.** Every chunk connection a plan opens (`plan.query`, `merge`, `latest`, `map`,
`with chunk as conn`) carries a TEMP view named like the table, holding the plan's rows, so
`SELECT ... FROM task ...` reads only them, with the plans SQLite makes on the table itself
(E11). The predicate's values are read through a function, never written into the view's SQL.
`{where}` stays, and a template still needs it. Two limits: the view holds only the table's
bare name, so `main.task` is every row of the chunk; and write contexts use the table itself.
Under no scope the engine sets no guard: a scope, and the guard that holds reads to it, belong
to the typed store ([reference](reference.md#scope)).

### The read contract

**The SQL you run on a chunk must imply the plan's predicate.** The plan left out chunks that
cannot hold rows matching it. If your SQL asks for other rows as well, the rows in the pruned
chunks are silently missing. The library holds you to this where it can:

- A template must contain `{where}`, or it is refused.
- The predicate goes in parentheses, and you AND your own conditions onto it:
  `WHERE {where} AND client = :c`. Never `WHERE {where} OR ...`.
- Parameters are named (`:c`). A positional `?` is refused, because it could not be merged safely
  with the plan's own parameters.
- `{where:t}` qualifies the predicate's columns with an alias, for joins. Ordinary tables in
  `index.db` are attached to every chunk as `idx`.

What the library cannot check, your tests can:

- `plan.verify(template)` runs one query with pruning and without, and raises `PlanMismatchError`
  if the rows differ.
- **Test mode** turns pruning off for every plan, so results must not change. Run your test suite
  with `HYPERSQLITE_TEST_MODE=1`, or open the store with `Store(path, test_mode=True)`. A suite that
  passes both ways is not relying on pruning to filter rows.

### Combining results

`query` runs the template on each kept chunk in turn and chains the rows, so an aggregate comes
back once per chunk. Sum the counts, or sum the sums and the counts for a mean.

- `merge` gives one order across chunks. The template must `ORDER BY` the merge key.
- `latest(n, ...)` gives the newest rows and reads as few chunks as their bounds allow.
- `map(fn)` runs a function on every chunk in threads.

Each chunk is read through its own read-only connection. A plan is consistent per chunk, not one
point in time across chunks.

## Analytics: `.duckdb()`

```python
with tasks.duckdb() as duck:
    duck.execute('SELECT status, count(*) FROM task GROUP BY status').fetchall()

window = alerts.plan(alerts.c.id.time_between(start, end))
with window.duckdb() as duck:  # the view holds exactly the window's rows
    duck.execute('SELECT source, avg(mag) FROM alert GROUP BY source').fetchall()
    print(duck.explain())

with store.duckdb(tasks.plan(tasks.c.status == 'failed'), store.table('client')) as duck:
    duck.execute('SELECT host, count(*) FROM task JOIN client ON client = name GROUP BY host')
```

A session is one DuckDB connection with one view per table, named after the table. The SQL is
DuckDB's: the key is a `UUID`, and `uuid_extract_timestamp(id)` gives its time. Ordinary tables
named in the session are copied into it.

How a session is built:

1. **The plan prunes first.** Only the chunks it kept take part.
2. **A sealed chunk uses its replica**, built or rebuilt first if it is missing or stale. A replica
   is *fresh* when the chunk is sealed, no write cycle holds it, and the replica was built from the
   chunk's current version. Replicas are kept, so an old chunk pays for its replica once.
3. **A live chunk** (active, closing, or held by a writer) is copied for this session only, in one
   step, so the copy is one point in time. The copy is removed when the session closes.
4. **The view carries the plan's predicate**, written in DuckDB SQL, so it holds exactly the plan's
   rows. A predicate DuckDB would not evaluate exactly as SQLite does is refused with
   `NotExactError` before anything is built. This happens, for example, when you compare a TEXT
   column with a number, or an INTEGER column with a fraction. Such a predicate still works in
   `plan.query`, except on [offloaded](guide.md#offload-old-chunks-only-in-the-backup-target)
   chunks, which DuckDB alone reads.

`live=False` builds nothing. Existing replicas are used as they are, stale ones included, and
chunks without one are left out. Use it for dashboards that can lag. `duck.explain()` says, chunk
by chunk, which replica was used, refreshed, copied, stale or left out.

**Keep replicas current ahead of time** with the `columnar_after` policy. A sealed chunk whose
newest row is older than this age gets its replica at the next maintenance pass. With no policy
(the default), replicas are built only when a session needs them. The age counts from the newest
row, not from the seal.

**What writes to old rows cost now.** Changing a row in a chunk with a replica is an ordinary
update. It marks the replica stale, and the next live session rebuilds the replica, which takes
about a second and a half for a five-million-row chunk (E10). A table whose old rows change all the
time is better served by plans than by replicas.

Building a replica uses DuckDB's `sqlite` extension when it can find it, in the directory named by
`Store(extension_directory=...)` or by `HYPERSQLITE_DUCKDB_EXTENSIONS`. Nothing is ever installed.
Without the extension, rows stream through Python, which is correct but about 13 times slower.
Compute nodes without internet need the extension installed into a shared directory beforehand.

## Maintenance

Someone has to rotate idle schedule tables, seal closing chunks, warm replicas and delete files
whose grace has passed. That is one **maintenance pass**:

```python
store.maintain()  # returns what it did, or None if another process holds the lease
```

A pass runs under a **lease** in `index.db`, so one process maintains a store at a time. A lease
whose holder died lapses after five minutes. A pass renews it as it goes, between chunks, so a long
pass keeps it, and stops if another process has taken it over. A process that finds the lease held
elsewhere skips without taking a write lock.

**By default a store maintains itself.** After an insert into a hyper table commits, the insert
looks at when the next pass is due. Most inserts compare the clock with a time the process keeps,
and read nothing. Once that time has passed, the insert reads the `maintain` lease row in
`index.db`, where the last pass recorded the next due time as it ended. If a pass is due and the
lease is free, the insert takes the lease itself, starts a thread for one pass and returns. The
thread runs the same pass as `store.maintain()`, renews the lease as it goes, records the next due
time (its end plus the interval), gives the lease back and exits.

- Every process reads that one due time, so at most one pass runs per interval across all of
  them. The interval is 60 seconds, or what `set_auto_maintain(True, every=...)` sets. A pass run
  by hand records the next due time too.
- An insert never waits for a pass. A flag in the process keeps a second insert from starting a
  second thread while one runs. The library keeps no standing thread: one lives only while its
  pass runs. `insert_many` looks once per call.
- Where DuckDB's sqlite extension is missing, the pass runs in a Python subprocess, as streaming
  rows through Python in a thread stalls the inserts (E12). Where no subprocess can start (a
  frozen program), the thread runs the pass without warming replicas, and so does a store opened
  with a clock of its own, which a subprocess could not share. A store held with
  `exclusive=True` runs its pass in the thread, since no other process may open it, and warms
  only with the extension.
- An insert never waits for index.db's write lock to look for a pass: while another writer holds
  it, the insert looks again a second later.
- A process forked while a pass runs starts its own passes; the parent's pass is not its own.
- The thread is a daemon. When the store closes, or the process exits, the pass stops between
  chunks, gives the lease back and records the next due time; at exit the process waits up to
  five seconds for that. A pass in a subprocess carries on after the store closes. A pass that is
  killed leaves its work where a crash would: the next pass finishes it, and no reader sees a
  wrong row meanwhile.
- A pass never raises into an insert. What it could not do is on the lease row's `error`, which
  `store.auto_maintain()` and `db auto` show, and on the `hypersqlite.maintain` logger.
- A pass started by an insert stays local: it never makes a backup, offloads a chunk or touches
  the network.

**Turning it off.** `store.set_auto_maintain(False)`, or `db auto off`, turns it off for every
process that opens the store. Then `db maintain` from cron or a Kubernetes CronJob, or
`store.maintain()` from the application, takes it over: from its main loop, or from a CmdKit
command using the `MaintainedDatabase` mixin (`self.maintain()` runs a pass at most once a
minute). Rotation stays on the insert path either way. `HYPERSQLITE_AUTO_MAINTAIN=0` turns it off
in one process only, as a test suite may want.

**On a network filesystem it is off.** The lease relies on SQLite's file locking across
processes, which a network filesystem may not keep. A process that finds the store on one (NFS,
SMB, Lustre, GPFS, BeeGFS, Ceph and kin) starts no pass, unless it holds the store with
`exclusive=True`. Run one maintainer there, with `db maintain`. `db auto` says why a process
starts none.

### The `db` commands

Mount `hypersqlite.commands.DatabaseCommand` in your CmdKit application, as you would CmdKit's
`ConfigCommand`:

```console
$ pipeline db info
$ pipeline db maintain                      # one pass; --loop for a long-running maintainer
$ pipeline db check --repair
$ pipeline db warm alert                    # build the replicas columnar_after makes due
$ pipeline db drop alert --before 2026-01-01 --yes
$ pipeline db rebuild alert
$ pipeline db backup                        # one backup to backup.target
```

The site directory is the application's `database.path` setting, by default `db` in the program's
lib directory. `db backup`, `db backups`, `db verify`, `db restore` and `db probe` back the site up
to `backup.target` and restore it from there ([guide](guide.md#backup-and-restore),
[layout](layout.md#a-backup-target)). `db offload`, `db restore-chunk` and `db retarget` leave old
chunks only in that target and bring them back
([guide](guide.md#offload-old-chunks-only-in-the-backup-target)).

### Retention

`table.drop_before(when)` removes every row whose id is older than `when`. Sealed chunks wholly
before it are unregistered in one transaction, and their files are deleted after grace. Rows are
deleted from the chunks that straddle the cutoff. An offloaded chunk wholly before it is
unregistered too, and its objects stay in the target; one that straddles it is kept whole.

### Checking and repair

`table.check()` verifies that each sealed chunk's recorded bounds cover its rows, and reports:

- orphan and missing files;
- chunks left dirty;
- claims whose process has exited.

`check(repair=True)` clears only the claims it can tell are stale: their process on this host has
exited, or the dirty count exceeds the chunk's claims. In the same `index.db` transaction it gives
each such chunk the bounds its file records and a new version, so its replica goes stale. A sealed
chunk whose bounds are still wrong is recomputed exactly. Claims held by live processes and by
other hosts are left alone.

`table.rebuild_index()` re-registers chunk files that `index.db` has lost. It reads each `.db`
file's own record of its table, state and bounds, and restores the table's registration from the
newest chunk if `index.db` lost that too.

## The application's connection to `index.db`

`store.index` is yours, for DDL, ordinary tables and joins. It may read anything, including the
tracking rows. It may not write them: writes and DDL that touch a hyper table's tracking rows or the
library's own tables (`_hyper`, `_deferred`, `_lease`, `_claim`) fail with
`sqlite3.DatabaseError: not authorized`. The check goes by name in every attached database except
`temp`, so attaching `index.db` or a chunk under another name does not get around it.

## Limits in this release

- One host, local filesystem (see the README).
- TEXT columns with a collation cannot carry stats.
- A hyper table cannot have triggers of its own.
- Which columns carry stats is fixed when the table is made hyper.
- Importing history with old ids is not supported.
- A key is unique within a chunk, not across chunks. Inserting a supplied id again after the chunk
  that holds it has rotated stores a second row with that key.
- Indexes are fixed when the table is made hyper: `store.index` refuses `CREATE INDEX` on a hyper
  table, and new chunks copy the recorded indexes.
- The check on keys in raw SQL is armed inside the transaction. A block of `update`,
  `update_many` or `batch()` that issues `ROLLBACK` itself undoes it, and the statements after
  that run unchecked, outside any transaction: an insert, a key changed, or a key out of
  tolerance lands. End such a block by raising instead. The typed inserts check every key
  themselves, and are not touched by this.
- Closing a store while a read is still going in another thread (a `newest(n)`, or a generator
  of the engine's that walks the chunks) makes the read's next step raise
  `sqlite3.ProgrammingError`.
- Every process that writes a store runs one release, `0.1.0a2` or later: `0.1.0a1` mints keys
  before it takes the chunk's lock and rotates in one step, so the commit order of keys breaks.
