> **Provisional:** the files and tables are settled; the id guard (invariant 7) may change with the supplied-id question. See [interfaces/scenarios.md](../interfaces/scenarios.md).

# On disk, and the guarantees between the files

What a store directory holds, and the invariants the library keeps between `index.db`, the chunk
files and the replicas. This is for operators, for tools, and for anyone reviewing the design. You
need none of it to use the library.

```text
site/
  index.db                       ordinary tables, the library's tables, one tracking table per hyper table
  task/                          one folder per hyper table
    019b8d3a-3200-79ed-….db      a chunk (its .db is there for life: a stub once it is offloaded)
    019b8d3a-3200-79ed-….v3.pq   a replica of that chunk, built from version 3
  _map_task_job/                 the map of a Mapped column (task.job): a hyper table of the library's
  .tmp-019b…/                    a DuckDB session's private snapshots (removed when it closes)
  .duckdb-…/                     DuckDB's spill directory for this process
  .held                          the process that holds the store alone (exclusive=True), while it does
```

## index.db

The application's ordinary tables, plus:

| Table | Holds |
|---|---|
| `_hyper` | One row per hyper table: key, rotation, stats columns, grace, `columnar_after`, `offload_after`, `id_tolerance`, schema version, the recorded `CREATE TABLE` and `CREATE INDEX` statements, and when it was made hyper. |
| `<table>` | The tracking table, named after the hyper table. One row per chunk (described below). A partial unique index allows exactly one `active` row. Other indexes find the live chunks, the dirty ones, and the chunks that can hold a key (E20). |
| `_deferred` | Files to delete once their grace has passed: superseded replicas and dropped chunks. |
| `_stub` | Offloaded chunks whose file is not yet replaced by its stub: the path, the table, the chunk, and the time after which `gc` does it. |
| `_claim` | One row per write context holding a closing or sealed chunk: table, chunk, host, process id, start time. |
| `_lease` | Named leases (`maintain`, and `backup` while a backup runs): owner and expiry, and on the `maintain` row the time the next pass is due (`due`) and what the last pass could not do (`error`). A lease given back keeps its row, with no owner and an expiry in 1970. |
| `_backup` | Backup bookkeeping: `parent`, the name and manifest id of the backup this site made, or was restored from, last; and `offload`, the address of the target that holds the offloaded chunks, once there is one: a directory's path, or an endpoint, region, bucket, prefix, addressing and `ca_file`. Never a key. |
| `_map` | One row per map: the map's table (`_map_{table}_{column}`), the table and column it maps, and the column of the table's tracking rows that holds the mark. |
| `_map_{table}_{column}` | A map's tracking table: the map is a hyper table, registered in `_hyper` like any other. |
| `_format` | The format stamp: one row (below). |
| `_setting` | The store's settings, by key: `auto_maintain` (`on` or `off`) and `maintain_every` (seconds). No row means the default (on, 60). |

A tracking row has these columns:

- `id`: the chunk's UUIDv7.
- `state`: `active`, `closing` or `sealed`.
- `version`: the number of write cycles since the seal. Every cycle counts, committed or not.
- `replica`: the version the kept replica was built from, or NULL.
- `dirty`: the number of open write cycles.
- `rows`, `bytes`: set at the seal.
- `created`, `closing`, `sealed`, `replicated`: times.
- For each stats column `c`: `c_min`, `c_max` and `c_nulls`. Bound columns take the declared type
  of their source column, so `c_min < ?` converts its parameter exactly as `c < ?` does on the rows.
- `reach`: the largest key maximum of any chunk whose key minimum is at or before this one's. Two
  triggers keep it whenever key bounds are written. It never decreases in key-minimum order, so a
  key lookup searches one short stretch of an index on the key minimum, and newest N reads sealed
  chunks by `reach` descending and stops early. Both stay flat as chunks grow (E20).
- `offloaded`: NULL, or for an offloaded chunk the record of where its rows are, as JSON: the
  backup that vouched for it (`manifest`, its name, and `id`), the `version` its objects hold, and
  the two objects, `object` (the chunk's file, compressed) and `replica` (its Parquet replica),
  each with its key, its size in the target, and the sha256 and length of its content. A chunk
  is offloaded exactly when this is not NULL ([below](#an-offloaded-chunk)).
- For each `Mapped` column `c`, the mark `c_map`: the version of the chunk its pairs were written
  from, NULL until then. A partial index holds the sealed, clean chunks whose mark is not their
  version, so the pass finds them, and a read finds the chunks the map cannot vouch for, without
  reading every row.

A table made by an earlier release has no `_map` table until it is opened (it is created empty
then, with the other library tables), and no mark column; neither is added to a table with no
`Mapped` column.

### The format stamp

`_format` holds one row: `format`, the highest store format any writer of the store has used;
`reads`, the lowest format a reader must know to read the store; `release`, the release of the
library that last raised it; and `stamped`, when. A store with no row, as `0.1.0a1` and
`0.1.0a2` leave it, is format 1.

| Format | `reads` | What it adds |
|---|---|---|
| 1 | 1 | The layout of `0.1.0a1` and `0.1.0a2`, and of every store with no offloaded chunk. |
| 2 | 2 | A sealed chunk may be offloaded: a stub under its name, its rows only in the target. |

This release knows format 2, and gives a store format 1: the transaction that offloads its first
chunk raises the stamp to 2, and nothing before it does. So a store that never offloads stays at
format 1, and `0.1.0a2` uses it as before.

- **At open,** a release whose format is higher than the stamp (or that finds none) raises it in
  the open's own write transaction, the one that creates any library table missing. Nothing
  lowers it.
- **A stamp above what a release writes** makes it read only: it opens the store and reads every
  row, and refuses every write of its own (`FormatError`): inserts, updates and deletes, the
  application's tables in `index.db` included, maintenance, rotation, backup, rebuild, repair,
  `gc`, a lease, a change of policy or of who holds a role. Its connections to `index.db` are
  set `query_only`, so a write it does not ask about fails too. A DuckDB read snapshots a chunk
  whose replica is stale, and records no replica.
- **A stamp whose `reads` is above what a release knows** is not opened at all (`FormatError`).
- **A change of format** is a change to what a writer puts in `index.db` or a chunk file that a
  release of the format before would read or write wrongly. It raises the format; one that
  release would also read wrongly raises `reads` with it. A change an older release passes over
  safely, a new table or column it never reads, or a value it ignores, raises neither.

Each chunk records in `_meta` the format of the release that made it, `format` (none in a chunk
made by `0.1.0a1` or `0.1.0a2`: format 1). A release that writes a chunk in a newer format raises
its `format` first. `rebuild_index` refuses a chunk whose `format` is above the format it
writes, so a store whose `index.db` was lost is rebuilt only by a release that knows every
chunk, and its new `index.db` is stamped at open. A backup copies `index.db` whole, the stamp
with it, and a restore opens the copy as any release opens a store: one that cannot write its
format refuses the restore.

`0.1.0a1` and `0.1.0a2` read no stamp. They open, read and write a store this release has
written as before, and leave its stamp as it is.

This release adds `_lease.due`, `_lease.error`, `_setting`, `_stub`, `_hyper.offload_after` and
each tracking table's `offloaded` column at open; none of them raises the format. `0.1.0a2` passes
over them all: it reads no setting, and its lease replaces or deletes
the `maintain` row, so the due time and the last error go with it. The next insert under this
release then finds a pass due: one early pass, no more.

## A chunk

A chunk is an ordinary SQLite database in WAL mode with `auto_vacuum = INCREMENTAL`. It holds:

- **The table**, under its own name, created from the recorded DDL, with its indexes.
- **`_meta`**: its table, its chunk id, its state, the schema version, the store format of the
  release that made it (`format`, above), and the table's whole registration as JSON. `rebuild_index` can restore `_hyper` from the newest chunk, and it
  registers only files whose registration matches the table's (a file from an earlier `make_hyper`
  of the same name is left out). A re-registered chunk gets a version past any replica file found
  for it. The state is the chunk's own: `active` from its making, `closing` from the first step
  of its rotation (invariant 1), and `sealed` from its seal. A writer reads it under the chunk's
  write lock and writes only to a chunk whose own state is `active`.
- **`floor`** in `_meta`, in some active chunks: a key its own keys go above. A rotation writes it
  into the new chunk's file, before the chunk is registered, when the new chunk's id is not above
  the old chunk's newest key, and the value is that key; `rebuild_index` does the same for the
  active chunk it makes, with the newest key of the chunks it finds. It is never lowered. A
  writer reads it, with the chunk's own id and its newest row, when it mints a key (invariant 7).
  A chunk made by `0.1.0a1` has none: the keys minted in it go above its newest row.
- **`_bounds`** (sealed chunks): per stats column, the minimum, maximum and NULL count.
- **Triggers** (sealed chunks): after each insert, and after each update of a stats column, they
  widen `_bounds` to cover the new value. They never narrow them.

A new chunk's file is made whole under a hidden name in the table's folder
(`.{uuid}.db.{random}.creating`), with its table, indexes and `_meta`, then linked to its own
name, and the folder synced where the filesystem allows it (the rule for every folder the library
syncs). A reader sees no file, which reads as an empty chunk, or a whole one, never a file without
its table. If two processes make the same chunk, the first link wins and the other uses that
file. On a filesystem without hard links the file is made in place, and a reader may still meet
it before its table. `check` does not count a file being made as an orphan. One left by a
process that died before the link holds no rows and may be deleted. One left by a process that
died after the link, before it removed the hidden name, is a second name of the chunk's file and
holds its rows: `check(repair=True)` removes it, and `gc` removes it with the chunk's file. Each
removes a hidden name only when it is the same file as the chunk's, so never while its maker may
still be at work.

## An offloaded chunk

An offloaded chunk's rows are in one place, the backup target, in the two objects its tracking row
records. Its file is replaced by a **stub**, a small SQLite file under the same name, so that a
rebuild can find the chunk, and so that no release takes it for an empty one:

- `_meta` holds what every chunk's does, with `state` = `offloaded` and `format` = 2, and `rows`,
  `bytes`, `version`, the `offloaded` record and `target`, the target's address (never a key).
- `_bounds` holds the chunk's recorded bounds.
- Under the table's name is a view over a table that does not exist, whose name is the message:
  any SQL on it fails with `no such table: main.chunk 019b8d3a-… is offloaded: …`.

Its local replica is replaced too, by a **marker**: one line of text under the replica's name. It is
there for `0.1.0a1` and `0.1.0a2`, which leave a chunk with no replica out of
`duckdb(live=False)`, and raise on a file that is no Parquet.

The chunk's row stays `sealed` and clean, with its rows, bounds, version, `replica` and marks, so
plans prune it as before. From the first one, the tracking table has a trigger, `{table}_offloaded`, that
refuses a claim on an offloaded chunk and a change to its version, whichever release asks.

**A drop, step by step** (`offload`, under the `backup` lease, so not beside a backup):

1. *The proof.* It reads the site's own last backup's manifest, and lists both objects at their
   sizes. It downloads both, whole, and checks each against the manifest's sha256: a listing
   does not show a damaged object. It checks that the first is this chunk's file, by its sha256 or
   else row by row, and that the replica holds exactly the same rows. Then DuckDB reads the replica
   in the target, as a query will. Nothing in the site is written, except a scratch folder
   `.offload-*`, removed at the end, and by the next backup or offload if the process died.
2. *The drop.* One `index.db` transaction: if the chunk is still sealed, clean and at the proven
   version, and the lease still held, it sets `offloaded`, records the target's address, raises
   the stamp, makes the trigger, and queues the chunk in `_stub` for the table's `grace` from
   now. From its commit, reads go to the target and writes are refused.
3. *The swap.* `gc`, once grace has passed, under `index.db`'s write lock: it moves the file's WAL
   into the file, writes the stub under a hidden name (`.{chunk}.db.{random}.staged`), flushes
   it, renames it over the file, renames the marker over the local replica, and takes the chunk
   off `_stub`. A chunk a reader still holds open in WAL waits for the next pass.

**What a process killed there leaves:**

| Killed | State | What finishes it |
|---|---|---|
| in the proof | the chunk is local, as before | the next `offload` |
| after the drop, before the swap | offloaded, its file still here; `check` counts it as waiting | the next `gc` |
| in the swap, before the rename | the same, and perhaps a `.staged` file | the next `gc` |
| after the rename, before the queue's row goes | offloaded, its stub in place, its local replica or the marker beside it | the next `gc` writes the marker if it is missing, and takes the row off |

At every one of them the rows are in the target, and until the rename in the file here too.
There is never a moment with no file under the chunk's name.

**`restore_chunk`** runs under the same lease. If the chunk's file has not been replaced yet, one
transaction makes it local again. Otherwise it downloads the chunk's file (not its replica) into
`.offload-*`, checks it against the record's size and sha256 and the tracking row's count and
bounds, and then, in one `index.db` transaction, clears `offloaded` and renames the file over the
stub. The marker goes, and a replica is built again when one is due; a local replica that `gc` had
not reached is kept. Killed before the commit, the chunk is offloaded still, with either its stub
or its own file under its name. `check` lists one that lacks its stub or its marker and has no place
in the queue, `check(repair=True)` queues it for `gc`, and calling
`restore_chunk` again finishes it. The objects stay in the target.

**`retarget`** changes the recorded address in one transaction, once every offloaded chunk's
objects are listed at the new address at their recorded sizes and DuckDB has read one replica of
each table there. That finds a missing or a cut-off object, not one damaged at its full size:
with `full=True` it downloads every object and checks its sha256. It queues every stub in the same transaction, then rewrites them with the new
address; one it did not reach, `gc` does. A read asks `index.db` for the address, never the stub.

**If `index.db` is lost,** `rebuild_index` registers a stub as a sealed, offloaded chunk with
the bounds, rows, version and record it carries, raises the stamp to 2, and records the newest
stub's address. It asks nothing of the target. The marks of the table's maps are lost with
`index.db`, so a read through a map always reads that chunk, until it is brought back and marked.

**If `index.db` is put back from a copy older than a drop,** it records as local a chunk whose
file is a stub. A read of that chunk raises, `check` lists it under `stubs`, and a backup is refused,
since it would store the stub as the chunk. `rebuild_index` sets it right: it registers the chunk
from its stub.

**`0.1.0a1` and `0.1.0a2`** know no stub. On a store with an offloaded chunk, a read or a write
that reaches it raises: `get`, a keyed read, an aggregate on either engine, `set`, a delete. So does
the read of a table through the DuckDB hatch, with `live=False` as without. Their `check` raises
too, with the chunk in its message, and says nothing of the chunks after it. Their `maintain`
passes over the chunk, and their `drop_before` drops an offloaded chunk that is wholly older than
the cutoff, and raises `IntegrityError` on one that straddles it. A read that
prunes the chunk is right. A backup `0.1.0a2` makes of such a store holds the stub in the
chunk's place: this release trusts nothing in it (its manifest has no `release`), and does not
offload on its word. Every process on the store must run a release that knows format 2.

## A map

A map is a hyper table of the library's own, `_map_{table}_{column}`, with its own folder: `id`
(minted), `value` (a value of the column, with the column's type, indexed in every map chunk),
`chunk` (a sealed chunk of the table that holds it) and `top` (that chunk's largest key, a stats
column, so each sealed map chunk records the newest chunk it may name). Its chunks are ordinary
chunks: they rotate (at the table's `map_rotate`, `64M` by default), seal with no grace (only
the maintenance pass writes them), and are backed up, restored and checked like any chunk. No
listing of tables shows a map, the engine's `table()` refuses its name, and the authorizer on
`store.index` refuses writes to its tracking rows and to `_map`.

The pass (`map_due`, a step of `maintain` after the seal), for each sealed, clean chunk whose
mark is not its version: read the chunk's distinct values of the column from its index, insert
them as pairs into the map's active chunk on a connection with `synchronous = FULL` and
`fullfsync` (so a committed pair is on disk), a commit for every 10,000 pairs or 256 chunks
(whichever comes first; a chunk's pairs are never split), then set those chunks' marks in one
`index.db` transaction, each by compare-and-set:
`UPDATE ... SET c_map = version WHERE id = ? AND version = ? AND state = 'sealed' AND dirty = 0`.
A chunk written, dropped or reopened meanwhile is left unmarked, and the next pass takes it
again. A pass that stops between the pairs and the mark leaves pairs with no mark: the next pass
writes them again, and the map holds both copies.

A read through the map takes, in one read of `index.db`, the active, closing and dirty chunks,
the sealed chunks whose mark is not their version, and the map's chunks with their bounds on
`top`. It reads the first two lists whole. It asks the map's chunks for the value, newest bound
first, and reads each chunk they name only while the table's tracking table still holds it (a
dropped chunk's file stays until grace has passed, and still holds its rows). Newest N merges
the three by largest key, and meets a stand-in before each map chunk with a bound: a reach and
nothing else, so it stops there once it holds N rows newer than anything that map chunk can name.

## A replica

A replica is a zstd Parquet file, `{chunk}.v{version}.pq`, beside the chunk, with rows in key
order. It is built from a private copy of the chunk taken in one step with SQLite's backup API, so
it is one point in time, and that copy is converted by DuckDB's `sqlite` extension (or by streaming
rows through Python). Its key-value metadata names the table, the chunk, the version, the schema
version and the registration.

## Invariants

1. **One active chunk per table, and a rotation in two steps.** `index.db` names one active
   chunk per table, and a rotation changes it in two steps, each under one lock, never one lock
   inside the other:
   1. Under the active chunk's own write lock, its `_meta` state becomes `closing`. From then on
      no writer commits to it, so its newest key is final.
   2. Under `index.db`'s write lock, if `index.db` still names the chunk active and its `_meta`
      still says `closing`, its newest key is read, the new chunk is made (with that key as its
      `floor` where its id is not above it), and in the same transaction the old chunk becomes
      `closing` and the new one `active`. If the new chunk's id is already registered, the step
      is refused, and the old chunk's state goes back to `active` under the same lock.

   A rotation stopped between the steps (a process killed, an error) leaves a chunk that
   `index.db` names active and its `_meta` calls `closing`: nothing is lost, and no row can land
   in it. The next process to write the table finds it so and finishes the rotation itself, as
   does `rotate`, and a maintenance pass once the chunk is due.
2. **A chunk's recorded bounds cover its rows** whenever it is sealed and not dirty. At the seal
   they are exact, computed in one scan. After that, the triggers widen `_bounds` inside each write
   transaction, and the release step copies them to the tracking row. A refresh of a rewritten
   chunk recomputes them exactly from its snapshot, and records them only if the version is
   unchanged.
3. **A plan keeps every chunk whose bounds are not known**: every active, closing or dirty chunk.
   Pruning reads only sealed, clean rows of the tracking table, in SQL, so SQLite's comparison rules
   decide.
4. **The dirty cycle.** A write to a closing or sealed chunk runs in three steps:
   1. In one `index.db` transaction it increments `dirty` and inserts a `_claim` row with the
      process's host and pid.
   2. It writes the chunk in its own transaction.
   3. In one `index.db` transaction it copies `_bounds`, decrements `dirty`, deletes the claim and
      increments `version`. The version moves even if the write rolled back, because the body may
      have committed on its own; a needless replica rebuild is cheap, a stale replica read as fresh
      is wrong.

   If the last step fails, it is tried once more with the bounds read from the chunk file. If that
   fails too, or the process dies between the first and last steps, `dirty` stays raised and the
   claim stays behind. Every plan keeps the chunk. Once the process is gone, `check --repair`
   deletes the claim, lowers `dirty`, copies the file's `_bounds` and increments `version`, all in
   one `index.db` transaction.
5. **A replica is fresh** when `state = 'sealed'`, `dirty = 0` and `replica = version`. A refresh
   reads the version, copies the chunk, checks the version again, builds the file, and records
   `replica = version` only where the version is still the same (compare-and-set). The replica it
   supersedes is queued in `_deferred`. A write that overlaps a refresh therefore never gets
   recorded as fresh.
6. **Files are deleted only after grace.** Dropped chunks and superseded replicas go to
   `_deferred` with a time, and `gc` deletes them after that time, so a reader that planned just
   before the change can finish. An offloaded chunk's file is replaced, never deleted, after the
   same wait.
7. **Keys in commit order, within `id_tolerance` of now.** A writer mints keys inside its write
   transaction on the active chunk, under the chunk's write lock, each above the newest of the
   chunk's newest key, its `floor` and its id. With rotation in two steps (invariant 1), a key
   minted in a later commit is greater than every key inserted into the table before it. Every inserted
   key must be a 16-byte UUIDv7, no older than the tolerance before the batch began and no newer
   than the later of the tolerance after the clock at that moment and the key after the last one
   minted. The typed inserts (`insert`, `insert_many`) pass every key to the writer, which checks
   it in Python before the row is written. Raw SQL in the engine's `batch()` is checked by TEMP
   triggers on the chunk's connection, armed inside the transaction and dropped after it, for
   every inserted and every changed key. A key that fails ends the batch, and nothing of it is
   kept. In an update context the same triggers refuse every insert and every key change, since
   an update changes rows in place. The triggers are armed inside the transaction, so a
   `ROLLBACK` issued inside an update context, or inside `batch()`, undoes them, and the
   statements after it in the block are not checked.
8. **The application's `index.db` connection cannot write bookkeeping.** An SQLite authorizer on
   `store.index` refuses inserts, updates, deletes and DDL on tracking tables and library tables.
9. **A mark is never set before its pairs are on disk.** The pass commits a chunk's pairs on a
   connection that syncs every commit, then marks the chunk in `index.db`. A power loss the mark
   survives, the pairs survive. A backup copies `index.db` before any chunk, so a mark it holds
   was set after its pairs were committed to a map chunk the same backup copies.
10. **A read through a map keeps every chunk the map cannot vouch for**: active, closing, dirty,
    and sealed with a mark that is not its version. A chunk the map names is read only while the
    table tracks it.
11. **A map is started again when its marks are lost.** `rebuild_index` rebuilds a table's maps
    with it; a chunk it registers again has no mark, so it is read until the next pass writes its
    pairs again. If `index.db` was lost, and with it every mark, a map whose folder is on disk is
    made afresh: its old files are queued for deletion, and the passes write each sealed chunk's
    pairs once. A map folder whose name another table's folder could also have made (table `a`,
    column `b_c`; table `a_b`, column `c`) is left alone, since no file says whose it is: that
    table reads as without its map.
12. **A chunk is dropped only when the target is proven to hold it.** Every step of the proof
    ([above](#an-offloaded-chunk)) holds before the drop's transaction, which checks again that
    the chunk has not been written since.
13. **An offloaded chunk is never left out of an answer.** A plan that keeps one reads it from the
    target or raises `OffloadError`; there is no result without it.

## Concurrency

- Many processes on one host may share a store, through SQLite's WAL locking. Every process that
  writes it runs `0.1.0a2` or later: `0.1.0a1` mints keys before it takes the chunk's lock and
  rotates in one step, so a row it commits can sort before one committed earlier, and it writes
  to a chunk another writer has closed.
- Writes to one chunk are serialized by SQLite, and keys are minted under that lock.
- `index.db` transactions are short and use `BEGIN IMMEDIATE`.
- A writer process keeps a per-thread cache of open chunk connections.
- Each thread uses its own connection to `index.db`.
- `maintain` runs under the lease, so at most one maintenance pass runs at a time, and it renews
  the lease after each table. The single steps (`rotate_due`, `seal_due`, `warm_due`, `gc`) do not
  take the lease. Writers and readers never need it. A pass renews the lease between chunks, and
  a process that finds it held elsewhere reads that without taking the write lock.
- A backup runs under its own lease, `backup`, renewed before each copy and each object, so one
  backup of a site runs at a time. `gc` deletes nothing while that lease is live (below).
- Automatic maintenance: an insert that finds a pass due takes the `maintain` lease and starts
  one. A pass records `due` on the lease row as it ends, and every process reads it before it
  tries for the lease, so at most one pass runs per interval, whatever the number of processes.
  A pass offloads nothing: `offload` runs when it is called.
  It relies on SQLite's file locking, so a process that finds the store on a network filesystem
  starts no pass, and one maintainer runs there.

## A store one process holds

A store opened with `exclusive=True` opens every database with SQLite's `unix-excl` VFS, so its
locks are kept in the process and no `-shm` file is made beside any database. The holder takes
`index.db`'s write lock at open and keeps it until it closes. It then writes `.held` in the store
folder: one line of JSON with the host, the process id and the time it took the store. The file
names the holder for the message another process gets when it is refused; the lock, not the
file, keeps that process out. The holder deletes `.held` when its last open of the store closes.
A holder that dies leaves the file behind: the next process that opens the store, held or not,
passes it by once no process holds the lock, and the next holder writes its own over it.

## A backup target

A backup goes to a second target: a directory, or a prefix in a bucket on an S3-compatible store.
The layout is the same in both:

```text
target/
  chunks/task/019b8d3a-….v3-9f2c1a7e5b0d4c11.db.zst   a sealed chunk at version 3, stored once
  chunks/task/019b8d3a-….v3-41d0c2b8e6a9f702.pq       its replica, unchanged (optional)
  backups/2026-12-15T18-00-00Z/
    index.db.zst                                    this backup's copy of index.db
    live/task/019b9f10-….db.zst                     chunks under a write, for this backup only
    manifest.json                                   written last: every object, its size, checksum
```

- **A shared object,** `chunks/{table}/{chunk}.v{version}-{hash}.db.zst`, is one chunk at one
  version: a copy made with SQLite's backup API, compressed with zstd at level 3. `{hash}` is the
  first 16 hex digits of the copy's sha256. Two copies of one chunk version are the same bytes
  (E24), so the name follows from the content, and two lines of a site that reach one version with
  different rows (after a restore from an older backup) get two names. A replica,
  `chunks/{table}/{chunk}.v{version}-{hash}.pq`, is the local file uploaded unchanged, its hash
  taken over the file.
- **A backup,** `backups/{stamp}/`, is named for its UTC time, to the second. A run takes the
  first second, from now on, under which the target holds nothing.
- **`index.db.zst`** is the backup's copy of `index.db`, taken first, with the backup API. It is the
  only copy of the ordinary tables, and it decides what the backup holds.
- **`live/{table}/{chunk}.db.zst`** holds every chunk the index copy records that is not stored as
  a shared object: active, closing, sealed with `dirty > 0`, and sealed but written between the
  index copy and the chunk's own copy. It belongs to that backup alone. An active chunk that has
  no file yet (no row has reached it) has no object.
- **`manifest.json`** lists every object the backup needs: for each, its key, its size in the
  target, and the sha256 and length of its content (decompressed, for a `.zst`). It names the
  index copy, each table's chunks with their state, version and objects, its parent, and the
  `release` that made it. An offloaded chunk's entry has `offloaded`: true. A backup exists once
  its manifest does.

The rules a backup keeps:

1. **Passive and write-once.** A backup never rewrites or deletes an object; a key that exists
   is never written again. A shared object found already in the target (put by an earlier run
   that died, or by a backup the site no longer counts as its parent) is named, not uploaded.
2. **The manifest is last.** It is put only after every object it names has been found in the
   target, by listing, at its size. A run that dies leaves objects under its own stamp with no
   manifest: nothing reads them, and every earlier backup restores as before.
3. **The index copy decides.** A chunk the copy records as sealed, with `dirty = 0`, at version
   `v`, is copied; if its tracking row still says exactly that after the copy, the copy is
   version `v` and goes under `chunks/`. Otherwise it goes under the backup's `live/`. The live
   and dirty chunks are copied straight after the index, before anything is uploaded, so the
   rows a restore may hold beyond the index copy span as short a time as the engine allows.
4. **Reuse goes through the parent.** A chunk the parent backup's manifest names at the same
   version is named again without being copied. The parent is the backup this site made, or
   was restored from, last, kept in `_backup` with its manifest's id; a manifest that is gone, or
   has another id, is no parent, and the run copies and hashes every sealed chunk instead.
   Objects are never matched by their `{chunk}.v{version}-` prefix alone.
5. **Every file the index copy names stays until it is copied.** `gc` deletes nothing while the
   `backup` lease is live. It reads the lease and its list in one transaction, so a list read
   before a backup began holds only files unregistered before that backup's index copy.
6. **No transaction across the network.** A copy holds a read transaction on one file while it
   copies; nothing holds an `index.db` transaction while it talks to the target.
7. **An offloaded chunk is named, never copied.** Its objects are in the target already, so a
   backup names the two its record gives, and confirms them by listing like every other. A store
   with offloaded chunks is therefore backed up only to the target that holds them; any other
   is refused, since that backup would lack their rows. The parent of such a store must be a
   backup whose manifest has a `release`: one without was made by `0.1.0a2`, which may have
   stored a stub as a chunk.

On an S3-compatible store each key lives under the target's prefix, and each object is one
`PUT` (no multipart), so one object is at most 5 GiB. Every `PUT` carries the content's sha256
for the store to check, and every download is checked against the manifest. The target's
listing (`ListObjectsV2`) is what confirms each object at its size before the manifest goes up.

A restore downloads every object into a hidden folder inside the target folder and checks each
one against the manifest before using it. Then it makes the site the engine's own:

- An offloaded chunk stays offloaded: its two objects are confirmed in the target at their
  sizes (not read: `verify(full=True)` does that), its stub and marker are written, and the site records the target it was restored from as the address.
  With `bring_back=True` both are downloaded, and the chunk is local.
- It deletes every `_claim`, `_lease`, `_deferred` and `_stub` row, whatever host wrote it, so the first
  insert finds a pass due. It keeps `_setting`.
- Every chunk from `live/` gets `dirty = 0`. A sealed one gets its bounds recomputed from its
  rows, a new version, and no replica. An active or closing one whose file was sealed after the
  index copy is unsealed, so the file agrees with its row (E24); maintenance seals it again.
- Every shared chunk keeps its version, so the next backup names its object again, and its
  `replica` column says whether its replica was restored.
- Every chunk file is in WAL mode with incremental auto-vacuum, and a sealed one has its
  triggers; `_backup` names the restored backup as the parent.

`check` must then be clean on every table. Only then do the table folders move into place, and
`index.db` last, linked so that it never replaces a site made meanwhile.
