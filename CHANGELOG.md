# Changelog

All notable changes to HyperSQLite are listed here, newest first. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and versions follow
[PEP 440](https://peps.python.org/pep-0440/). Until 1.0, an alpha's interfaces may change.

## Unreleased

### Added

- **A format stamp in `index.db`.** A one-row table, `_format`, records the highest store format
  any writer has used and the lowest a reader must know, and each new chunk records the format
  it was made in. A release raises the stamp when it opens a store of an older format, and
  never lowers it. A release that finds a newer format opens the store read only and raises
  `FormatError` on every write, naming both formats; if a reader must know the newer format, it
  does not open the store. A backup and a restore carry the stamp, and `db rebuild` refuses a
  chunk of a newer format. A store with no stamp opens as before, as format 1, and is stamped.
  `0.1.0a1` and `0.1.0a2` read no stamp: they open and write a store this release has written
  as before.
- **A read view on every engine plan's chunk connection.** `plan.query`, `merge`, `latest`, `map`
  and `with chunk as conn` give a connection whose TEMP view, named like the table, holds the
  plan's rows: SQL that names the table reads only them, with the same plans (E11). `{where}`
  stays, and `main.<table>` is the table itself. A template that ORs its own condition onto
  `{where}` now reads only the plan's rows, where it read others and `verify` caught it.
- **A guard under a scope.** On a scoped store and a role's, every SQLite connection a read uses
  carries the scope's view and an authorizer that lets a statement read the table only through
  it, and refuses everything else a read does not need: no statement on the connection returns
  a row outside the scope, by any name. The scope's values are read through a function, never
  written into SQL. The view is set before every read, and a connection under a scope is never
  shared with a read under none. DuckDB has no authorizer: its reads keep the scope in their SQL,
  as before. Costs and the read-back of hostile values are in E39.

- **Automatic maintenance.** A store maintains itself by default. An insert into a hyper table
  that finds a pass due takes the `maintain` lease, starts a thread for one pass, the same as
  `maintain()`, and returns at once. The pass records the next due time on the lease row as it
  ends, so at most one pass runs per interval (60 s unless `every` sets another) across every
  process, and the library keeps no standing thread. Without DuckDB's sqlite extension the pass
  runs in a subprocess. `set_auto_maintain(False)` or `db auto off` turns it off for the store,
  `HYPERSQLITE_AUTO_MAINTAIN=0` for one process, and a store on a network filesystem starts no
  pass. What a pass could not do goes to the lease row, `auto_maintain()`, `db auto` and the
  `hypersqlite.maintain` logger, never to the insert. Write rates with it on and off are in E35.
  `_lease` gains `due` and `error`, and `_setting` is new: `0.1.0a2` passes over them, and its
  lease writes drop the due time, which costs one early pass.
- **Offload: old chunks only in the backup target.** `db.offload(target)`, or `db offload`, takes
  the sealed chunks past the table's new `offload_after` (an age, or `'24 chunks'` to keep the
  newest 24), once the store's last backup is proven to hold each, and frees their files here.
  Queries read them where they rest, a directory or an S3 bucket, through DuckDB, with the same
  rows in the same order on every route. From then on the target holds the only copy of those
  rows. A write to one, or a read when the target cannot be reached, raises the new `OffloadError`:
  nothing is answered without them.
  `db.restore_chunk` brings one back, and `db.retarget` records where a moved target is, checking
  the content of every object there with `full=True`. The
  [guide](docs/guide.md#offload-old-chunks-only-in-the-backup-target) says what to protect,
  which key each call needs, and which calls start to raise.
- **`Store(credentials=, max_remote_chunks=, extension_directory=)`**: the keys S3 is read with
  (or `HYPERSQLITE_S3_ACCESS_KEY` and `HYPERSQLITE_S3_SECRET_KEY`), a limit on the offloaded chunks
  one query reads, and where DuckDB finds its extensions.
- **Commands:** `db offload`, `db restore-chunk`, `db retarget`, `db restore --bring-back`, and
  `db extensions DIR`, which installs DuckDB's `sqlite` and `httpfs` extensions into a directory.
  The library installs neither on its own; only an S3 target needs `httpfs`.
- **Store format 2.** A store takes it with its first offloaded chunk, and not before.
  `0.1.0a1` and `0.1.0a2` raise on every read that needs an offloaded chunk, and read the rest.
  **Every process on such a store must run this release or later.** A store that never offloads
  stays at format 1, and they use it as before.
- **E40:** what a read of offloaded chunks costs and asks for, through the library.

### Changed

- **Infinite floats and booleans in a condition have an exact DuckDB form**, so such a query may
  go to DuckDB, and the engine's `.duckdb()` no longer refuses it with `NotExactError`.
- **A sealed chunk whose file is gone raises `HyperError`** when it is read, naming the chunk and
  its rows, where it read as empty.
- **A backup's manifest names the release that made it.**
- **A read after a key with another condition walks the key.** A read ordered by the key, with a
  limit, a bound on the key where it starts and a condition on another column, read every row of
  that column's value in a chunk and sorted them, even when no row lay past the bound: a
  reader's idle poll with an equality on an indexed column took ten times the poll without it
  (E38). Such a read now walks the key's index in each chunk where fewer than 4,096 rows lie past
  the bound, and leaves the choice to SQLite in the others, so a read the column's index serves
  better keeps it. The rows are the same; nothing on disk changes.

### Fixed

- **A store under a folder named like `n=5` read wrong values on DuckDB** if its table had a column
  of that name, and gained a column if it had none: DuckDB took the folder's name for a partition
  of the replicas. Every query it ran was affected, with no error; SQLite's reads were right.

## 0.1.0a2 - 2026-12-20

### Upgrading

- **Every process that writes a store must run this version or later.** An older one rotates
  without closing the chunk, and that breaks the commit order. `0.1.0a1` mints a key before it
  takes the chunk's lock, so a row it commits can sort before one committed earlier, and a
  reader that follows a cursor misses it. It rotates in one step, so a writer still in the old
  chunk commits rows that sort after the new chunk's first rows. And it writes to a chunk this
  version has closed in the middle of a rotation. Stop every writer, then start them again on
  this version.
- A store made by `0.1.0a1` opens and reads as before, with nothing to do by hand: the first key
  this version mints is above every key in the store's active chunk. `0.1.0a1` can still open
  and read a store this version has written, so a process left on it fails nothing, and breaks
  the order as above.

### Added

- **Keys in commit order.** A key the library mints for a hyper table is taken inside the
  write's lock on the active chunk, above every key the table holds: within a table, for every
  process and thread, a row committed later has a greater key, across rotations too. A reader
  that follows a cursor (`Model.where(Model.id > cursor).oldest(n)`) sees every row once, and
  `newest(n)` is the last n rows written. A key is still a uuid7 at the store's clock; when the
  clock is behind the newest key, the new one is the next above it. Keys given to the engine
  are outside the order.
- **Insert unless present.** `insert_many(rows, unless=Model.column)` writes only the rows whose
  value of a `Stat`, `Indexed`, never-`None` column no row of the table holds, in any chunk, and
  returns them. The lookup reads the active chunk under the write's lock, so two processes
  sending the same value write it once, and of the other chunks only those whose bounds hold a
  value (E36). The engine's `table.insert(rows, unless=name)` is the same.
- **`bool` columns.** `Col[bool]`, `Stat[bool]` and `bool | None`, stored as INTEGER 0 or 1 and
  read back as bool on SQLite, DuckDB and through the server. A condition on a bool column takes
  a bool, as one on an int column refuses one.
- **A store one process holds.** `Store(path, exclusive=True)` holds the store for one process
  until it closes: another process is refused at once, naming the holder. Inside the process,
  threads, the awaitable store, maintenance, replicas and backups work as before.
  `experiments/exclusive_check.py` checks the mode on a given filesystem: writes, a kill, a
  reopen and `check()`, in rounds.
- **E35:** the batched write rate by batch size, to 10^8 rows, by marker and by writers, against
  one plain SQLite file, before and after the change below.
- **E36:** reads by a uuid7 `Stat` column and inserts unless present, at 10^3 and 10^4 chunks.
- **The guide: `Stat` or `Mapped`** for a column of ids, by how close its values are made to
  their rows' time.
- **Maps for lookups by a stable id** (`Mapped[T]`). A hyper table's `Mapped` column is indexed
  in every chunk and mapped: the library keeps a hyper table of its own holding, for each value,
  the sealed chunks that hold it, written by `maintain` after each seal and synced before the
  chunk is marked. A read of rows (`first`, `all`, `newest`) with the column equal to one value,
  alone or under `&`, from the store or a role with no row scope on the model, reads only the
  chunks the map names and those it cannot vouch for yet, and gives the same rows in the same
  order as without it. `map_rotate=` sets the map's rotation (default `64M`); `Store(maps=False)`
  or `db.maps = False` reads without the maps. No listing shows a map; check, backup, restore
  and `rebuild_index` cover it. A table without a `Mapped` column is unchanged. A TEXT column of
  a table that uses `COLLATE` is not mapped yet.
- **A list of values through a map.** `isin` on a `Mapped` column prunes where `==` does, and
  each map chunk is asked once for the whole list; `newest(n)` of a list is the newest n rows
  among its values. A condition holding more than 10,000 values in all reads without it, as
  does `|` of equalities (write `isin`). Of two items the map could take, it takes the one
  with fewer values.
- **Possible later features** (`docs/later.md`): compaction, a store rewritten to its settings
  through backup and restore, recorded as an unscheduled idea.
- **The guide: what is current.** A section shows a head pointer on the application's own
  table and a `parent` column on each version: a listing of what is current from `index.db`
  alone, a conflict between two writers found when read, a writer that refuses one, and the
  repair after a crash between a version and its pointer. Its example runs in the suite.
- **E34:** the latest version of each of many things, one lookup at a time or one list read,
  through 1, 16 and 64 map chunks and with maps off.
- **E29 to E33:** a lookup through a map against the read without it, backups of a mapped table,
  the pass after a seal, what a map grows by, and what it holds after `rebuild_index`.
- **Backup and restore** (`hypersqlite.backup`). `db.backup(target)` copies a store to a
  second target, a directory, under a lease of its own. Backups are incremental and passive: a
  sealed chunk is stored once, named by its id, its version and a hash of its content, and later
  backups name it again; each backup adds its own copy of `index.db`, the chunks still being
  written, and a manifest written last. Nothing in the target is ever rewritten or deleted.
  `backups`, `verify` (sizes, or every byte with `full=True`), `restore` (into an empty folder
  only; the store appears only when it is whole and checks clean) and `probe`. `Target` is the
  protocol an application's own target implements; `Directory` and `S3` are built in.
- **An S3 target** (`hypersqlite.backup.S3`, `s3://bucket/prefix` in `backup.target`): AWS S3
  or any S3-compatible store, on the standard library alone. Signature Version 4 with static
  keys, path or virtual addressing, TLS always verified (a private authority as a PEM file),
  bounded retries for what may pass on a second try, one request per object up to 5 GiB.
  Tested in CI against a real S3-compatible server on the loopback address.
- **Commands:** `db backup`, `db backups`, `db verify`, `db restore` and `db probe`, with the
  `backup` settings (`BackupSettings`): `target`, `replicas`, and for S3 `endpoint`, `region`,
  `access_key`, `secret_key`, `addressing` and `ca_file`.
- **E24:** copies of one chunk version are the same bytes; the zstd level; a chunk sealed during
  a backup.
- **E25:** what a backup and a restore cost: bytes, requests, the share of `index.db`, and
  the window in which later rows may land in a backup.

### Changed

- **Inserts are about three times faster on a table with several indexes.** The typed inserts
  check keys in Python and arm no trigger: any trigger made SQLite journal each statement,
  which held a table with five indexes to about 21,000 rows a second at any batch size. Now
  batches of 1,000 append 60,000 rows a second, flat to 10^8 rows (E35). Raw SQL in the
  engine's `batch()` is still checked by the trigger.
- `maintain()` and `check()` name a map by its table and column, `task (map of thing)`, as the
  `db` commands do, never by the name of the map's own table.
- `gc` deletes nothing while a backup of the store runs.
- `index.db` gains a `_backup` table for the backup this store made, or was restored from,
  last. An existing store gets it when it next opens; nothing is needed by hand.
- `rebuild_index` forgets the store's last backup when it registers a chunk again, since
  versions restart; the next backup copies every sealed chunk.

### Fixed

- **`newest(n)` without a map could repeat a row or miss one** while another connection wrote:
  a chunk sealed during the read came up twice; one a write cycle opened during it, or one whose
  reach a seal raised (where key ranges overlap), was not read at all. The walk now reads
  `index.db` in one read transaction, on a connection of its own, until it stops; the guide
  says what a read promises while others write, and what it costs. In test mode the walk
  reads the tracking table at once, so one left open holds nothing on the thread's connection.
  `0.1.0a1` has the fault.
- **`update_many` did not refuse an insert or a key change,** as `update` did and the engine
  guide said it would; a key moved during a read could be missed by `newest(n)`. It now raises
  `update`'s `HyperError`, at the statement, on an active chunk and on a sealed one, through
  the connection or a cursor made on it; so does `update`, which raised it at the end of its
  context. `0.1.0a1` has the fault.
- **A process killed while it made a chunk, after the link,** left the hidden name as a second
  name of the chunk's file, holding its rows, and nothing removed it. `gc` removes it with the
  chunk's file, and `check(repair=True)` at once; either only when it is the same file as the
  chunk's, never while its maker may still be at work.
- **Making a chunk on a filesystem that refuses to sync a folder** failed. A chunk's folder is
  now synced as a backup's is, where the filesystem allows it.
- **A restore killed before `index.db` was in place** left table folders that the next restore
  refused only as "not empty". It now names what the folder holds and what to do, also after
  a store opened there with no models made an `index.db`.
- **A store opened with its models after `index.db` was lost** registered each hyper table
  afresh, and `rebuild_index` then left every old chunk out as another registration's: the rows
  stayed on disk but out of the store. Opening now refuses, before anything is registered, when
  a hyper table's folder holds chunks with rows that `index.db` does not register, and the error
  names `db rebuild`. Where there is no `index.db`, it refuses before making one, so it leaves
  nothing behind. A `make_hyper` killed while it copied a table's rows leaves a chunk whose rows
  `index.db` still holds; that loses nothing, and `make_hyper` again goes ahead, as in
  `0.1.0a1`, which has the fault this entry fixes but not this refusal.
  `db rebuild` opens the store without the application's models and restores
  such a table from its folder; `Store.rebuild_index(name)` on the tables layer does the same.
  The guide says what to do after a lost `index.db`.
- **A list of about 1,000 values or more on the key or a `Stat` column** raised
  `Expression tree is too large`: the search of `index.db` by bounds joined the values in one
  chain of ORs, as deep as the list. Any list, and any long run of `|` or `&`, is now joined as a
  tree of short chains, the same condition no more than about 140 deep, so any list SQLite binds
  reads (16,381 values on the key or a `Stat` column, 32,766 on another). The reference gives the
  longest list one read takes, and the guide's listing by `head` reads a longer one in parts.
- **A read could fail with `no such table`** while another connection made a new chunk's file:
  the file existed before its table did. A new chunk is now made whole under a hidden name and
  linked to its own name, so a reader sees no file or a whole one (`docs/layout.md`, A chunk).

## 0.1.0a1 - 2026-12-15

The first working release. Everything below is new since `0.0.0a0`.

### The typed surface

- **Models.** A msgspec model class is the table, the row and the wire type at once. `Table` is an
  ordinary table in `index.db`; `Hyper` is a hyper table, chunked by time on its uuid7 key, with
  `rotate` (by time or size), `grace` and `columnar_after`. Columns are declared as `Key`,
  `Stat` (bounds recorded per sealed chunk, so conditions on it prune chunks), `Col`, `Indexed`
  and `Ref`, with `NULL`, `MINT` and `default`.
- **Store.** `Store(path, *models)` opens or creates a store: a directory with `index.db` and the
  chunk files. A hyper row's id is always minted, in order, under a lock.
- **Writing.** `insert` and `insert_many`; `set`, `set_where` and `set_many`; `delete`,
  `delete_many` and `delete_where`. The bulk calls return a `WriteReport` with the rows written,
  the chunks touched and what failed. `transaction()` makes one block of ordinary-table writes,
  all or nothing.
- **Reading.** `get` reads one row by key. `all` and `first` take typed queries built from the
  model's columns: `where` (with conditions such as `Task.id.since('1h')`), `newest`, `page`,
  `group`, `agg` (`count`, `sum`, `avg`, `min`, `max`, `median`, `quantile`,
  `count_distinct`) and `into` a model of your own. `explain` shows the plan.
- **The planner.** It decides which chunks to read from their recorded bounds, what to run on
  each and how to combine the parts. Large aggregates go to DuckDB over the Parquet replicas of
  fresh sealed chunks and to SQLite for every other chunk (the split plan), with DuckDB's
  threads capped. Every route gives the same answer.
- **Scoped stores.** `db.scoped(condition)` narrows a store for one caller: reads are filtered,
  writes are checked and inserts are stamped.
- **The hatch.** `db.duck(t'...')` runs DuckDB SQL written as a t-string, with models and queries
  as relations and values bound.
- **Awaiting.** `hypersqlite.aio.Store` has the same names, awaited.
- **Ids.** `id_time` and `id_floor` read and make uuid7 bounds; the minter steps past the last id
  by a random amount.
- **Test mode.** `HYPERSQLITE_TEST_MODE=1`, or `Store(path, test_mode=True)`, turns pruning off,
  so a suite that passes both ways shows that pruning never drops a row.

### Roles and the Server

- **Roles.** `Role`, `Roles`, `See` and `Budget` say what an identity may read and change, with
  row scopes, grants for writes and deletes, and budgets on the chunks, rows and bytes a plan may
  keep. `db.as_role` gives a narrowed store in-process. A role whose scope hides rows never
  chooses a key, counts its budget over its own time window, gets a narrowed plan and route, and
  gets a `RoleReport` from a bulk write, which names no chunk.
- **The Server** (`hypersqlite[server]`). Generated routes for each model over authenticated
  HTTP, built on Litestar, with identity tokens signed by the application's key.
  `DELETE /{table}/{key}` deletes one row.
- **Commands.** `serve`, `role` and `token`, for a CmdKit application.

### The engine

- **Chunks.** Each hyper table keeps its rows in time-ordered SQLite chunk files named by a
  uuid7, tracked in `index.db` with per-column bounds for each sealed chunk. Chunks rotate by
  time or size, seal after grace and keep their `.db` file as the source of truth.
- **Replicas.** Sealed chunks get Parquet replicas that DuckDB reads, converted through DuckDB's
  sqlite extension when an extension directory is set (`HYPERSQLITE_DUCKDB_EXTENSIONS`) and by
  streaming rows otherwise. The library never installs or autoloads an extension.
- **Maintenance.** `db.maintain()` rotates, seals, builds due replicas and collects files under a
  lease, so one process at a time does it. `drop_before` drops old rows; `check` and
  `check(repair=True)` find and clear stale claims and wrong bounds; `rebuild_index` restores
  lost registrations.
- **The `db` command.** `info`, `chunks`, `check`, `maintain`, `rotate`, `seal`, `warm`, `gc`,
  `drop` and `rebuild`, for a CmdKit application.
- **`hypersqlite.tables`.** The engine beneath the typed surface, with its own guide and
  reference.

### Known limits

- One host, on a local filesystem: SQLite's WAL mode needs shared memory.
- A key is unique within a chunk, not across chunks.
- Which columns carry stats, and a hyper table's indexes, are fixed when the table is made hyper.
- Importing history with old ids is not supported.

## 0.0.0a0

- Reserves the name on PyPI. An empty package.
