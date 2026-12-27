> **The engine beneath the typed surface.** Every call of `hypersqlite.tables`, the layer the typed surface ([reference.md](reference.md)) runs on. Whether this layer is public is not ruled; its names may change.

# Engine reference: `hypersqlite.tables`

Every call of the engine, with its signature, what it does, and what it raises. The
[engine guide](engine-guide.md) explains the model. Everything below is importable from
`hypersqlite.tables` (`Col` from `hypersqlite.predicate`, the errors from `hypersqlite`), except
the commands, which live in `hypersqlite.commands`.

Conventions:

- A *duration* is text (`'90s'`, `'5m'`, `'2h'`), a number of seconds, or a `timedelta`.
- A *row id* is a `uuid.UUID`, its 16 bytes, or its text form. Ids are stored as 16-byte `BLOB`s.
  The library returns `uuid.UUID` and accepts any of the three.
- Connections are stdlib `sqlite3` connections in autocommit mode. A *write connection* is handed
  out inside a transaction that the library commits on a clean exit and rolls back on an exception.
  A *read connection* is read-only, has `ts(id)` registered (a key's time as text), and has
  `index.db` attached as `idx`.

## Store

```python
Store(
    path,
    *,
    clock=None,
    test_mode=None,
    busy_timeout=30.0,
    extension_directory=None,
    exclusive=False,
    credentials=None,
)
```

Opens the site directory `path`, creating it if needed.

- `clock`: a function returning an aware `datetime`, used for minting ids, rotation, grace, the
  `columnar_after` age and leases. The default is the system clock in UTC. Tests inject one.
- `test_mode`: when true, plans never prune. The default is true if `HYPERSQLITE_TEST_MODE` is set
  to anything but empty or `0`.
- `busy_timeout`: seconds to wait for a lock held by another connection.
- `extension_directory`: where DuckDB finds its `sqlite` extension, which builds replicas, and
  `httpfs`, which reads offloaded chunks in an S3 target. The default is
  `HYPERSQLITE_DUCKDB_EXTENSIONS`. Without `sqlite`, rows stream through Python; without `httpfs`,
  a read of such a chunk raises `OffloadError`.
- `credentials`: a function that returns the `(access key, secret key)` an S3 target's offloaded
  chunks are read with. The default is `HYPERSQLITE_S3_ACCESS_KEY` and `HYPERSQLITE_S3_SECRET_KEY`.
- `exclusive`: hold the site for this process alone until `close()`. Every database of the site
  is opened with SQLite's `unix-excl` VFS: locks stay in the process and no `-shm` file is made.
  `index.db`'s write lock is taken at open and a file `.held` records the holder (host, pid,
  time). Another process that opens the site, held or not, gets `HyperError` at once, naming the
  holder; one that opens it held while another process has it open gets `HyperError` too,
  saying so. A `.held` whose holder is gone is passed by, and replaced by the next holder. A
  process opens a site in one mode only (`ValueError`). DuckDB reads only the Parquet replicas and private copies of live chunks, so
  it takes no lock on the site.

A `Store` is a context manager. `close()` closes its connections.

| Member | Behaviour |
|---|---|
| `store.index` | The application's connection to `index.db`. Reads anything. Writes and DDL on tracking rows or library tables raise `sqlite3.DatabaseError` (not authorized), in any attached database but `temp`. |
| `store.table(name) -> Table` | A handle on a table in `index.db`, ordinary or hyper. Raises `KeyError` if there is none. Handles are cached. |
| `store.tables() -> list[str]` | Every application table in `index.db`, sorted. Library tables are left out. |
| `store.new_id() -> UUID` | A fresh uuid7 at the store's clock. Ids minted within one millisecond increase. Minted outside a write, it is not in a table's commit order (`table.insert`). |
| `store.maintain(*, keep_lease=False) -> dict \| None` | One maintenance pass under the `maintain` lease. For each hyper table it rotates what is due, seals what grace allows and warms the replicas `columnar_after` makes due, then it collects deferred files. For a table with maps it writes their pairs for the chunks sealed since (`'mapped'`, the chunks marked), after the seal. Returns `{table: {'rotated', 'sealed', 'warmed'}, 'gc': [...]}` (with `'mapped'` for a table with maps, and each map among the tables, named by its table and column: `'task (map of thing)'`), or `None` if another process holds the lease. A step that fails is listed under the table's `'errors'` and the pass goes on. The lease is renewed between chunks within a step and after each table; if another process took it over, the pass stops and the report has `'lease_lost': True`. With `keep_lease`, the lease is kept for the next pass and lapses five minutes after the last one. |
| `store.set_auto_maintain(on, *, every=None)` | Turns the store's automatic maintenance on (the default) or off, for every process that opens it, and sets the least time from the end of one pass to the start of the next (`every`: seconds, a `timedelta` or text such as `'5m'`; default 60 s; it applies from the next pass's end). Recorded in `index.db`. Off, `db maintain` or `maintain()` takes it over; rotation stays on the insert path. `ValueError` for `every` of zero or less. |
| `store.auto_maintain() -> dict` | `on` (the switch), `every` (seconds), `due` (when the next pass may start, or None), `error` (what the last pass could not do, or None), `off_here` (why this process starts no pass: the environment, a network filesystem or a newer format; None if it starts them) and `running` (a pass this process started is running). |
| `store.lease(name='maintain', *, keep=False)` | Context manager yielding whether this store now holds the named lease. The lease is taken if it is free, has lapsed, or is already ours, and it is given back on exit unless `keep`. A lease held elsewhere is reported without taking `index.db`'s write lock. |
| `store.check(*, repair=False) -> dict[str, CheckReport]` | `Table.check` for every hyper table, maps included, each named by its table and column (`'task (map of thing)'`), as `maintain` names it. |
| `store.gc() -> list[Path]` | Deletes deferred files whose grace has passed: superseded replicas and dropped chunks. Puts an offloaded chunk's stub in its file's place, after the same wait. Does nothing while a backup of the site runs. |
| `store.backup(target, *, replicas=True) -> BackupReport \| None` | One backup of the site to `target`: a directory by its path, or a `hypersqlite.backup.Target`. Runs under the `backup` lease; `None` while another backup holds it. `replicas=False` leaves the Parquet replicas out. See [Backup](#backup-hypersqlitebackup). |
| `store.offload(target, table=None) -> OffloadReport \| None` | Leaves the sealed chunks past their table's `offload_after` only in `target`, once the site's last backup there is proven to hold each. Under the `backup` lease; `None` while another holds it. See the [guide](guide.md#offload-old-chunks-only-in-the-backup-target) and [layout](layout.md#an-offloaded-chunk). |
| `store.restore_chunk(table, chunk, target=None) -> bool \| None` | Brings one offloaded chunk's file back. `True` once it is local; `None` while the `backup` lease is held elsewhere. |
| `store.retarget(target, *, full=False) -> RetargetReport \| None` | Records the new address of the target that holds the offloaded chunks, once their objects are found there at their sizes, or with `full=True` downloaded and checked. Copies nothing. |
| `store.duckdb(*sources, live=True, tables=()) -> DuckSession` | One DuckDB session over several plans or tables, a view each. Ordinary tables in `sources` or `tables` are copied in. |
| `store.info() -> list[dict]` | `Table.info()` for every table. `describe(info)` renders it as text. |
| `store.test_mode` | Whether plans prune. |
| `store.site` | The engine underneath (`hypersqlite.site.Site`), for tools and tests. Its connections are the library's own. |

## Table

A handle on one table in `index.db`. It works the same before and after the table is made hyper.

### Description

| Member | Behaviour |
|---|---|
| `table.name`, `table.columns` | The name, and the column names in order. |
| `table.is_hyper` | Whether the table is hyper. |
| `table.c` | The columns, for predicates: `tasks.c.status`, or `tasks.c['status']`. An unknown name raises at once. |
| `table.key` | A hyper table's key column, or an ordinary table's single-column primary key. |
| `table.policy -> Policy \| None` | `rotation` (a CmdKit `Rotation`), `stats` (the key first), `grace`, `columnar_after` (may be `None`), `id_tolerance` (both in seconds) and `offload_after` (`None`, or as text: seconds, or `N chunks`). `None` for an ordinary table. |

### Making a table hyper

```python
table.make_hyper(rotation, *, stats=(), columnar_after=None, offload_after=None, id_tolerance='5m', grace='60s', maps=None) -> Policy
```

Moves the table's rows into its first chunk in one transaction. From then on, `index.db` holds the
table's tracking rows under the same name.

- `rotation`: a size (`'64K'`, `'512MB'`, the active chunk's live size) or a schedule (`'@hourly'`,
  `'0 * * * *'`), as CmdKit's `Rotation` reads it. A schedule names each new chunk by its scheduled
  time.
- `stats`: the columns whose bounds sealed chunks record, so predicates on them prune. The key
  always has stats.
- `columnar_after`: warm a sealed chunk's replica once its newest row is this old. `None` means
  replicas are built only on demand.
- `offload_after`: the sealed chunks `store.offload` may take: those whose newest row is this old,
  or with `'24 chunks'` all but the newest 24. It needs `columnar_after`, and an age must be longer
  than it. `None` means none.
- `id_tolerance`: how far from now an inserted id may lie.
- `grace`: how long a closing chunk waits before it is sealed, and how long a superseded file waits
  before it is deleted.
- `maps`: `{column: rotation}`, the columns to keep a map for (`hypersqlite.maps`, as `Mapped`
  does), each a `BLOB`, `TEXT` or `INTEGER` column other than the key with an index of its own,
  and each map's rotation. The maps are made in the same transaction as the table.

Raises `ValueError` in these cases:
- the table is not `STRICT`;
- it lacks a single-column `BLOB` primary key named `id`;
- it has triggers;
- it is already hyper;
- `stats` names an unknown column, or a TEXT column of a table that uses `COLLATE`;
- `maps` names an unknown column, the key, a `REAL` column, a column with no index of its own, or
  a TEXT column of a table that uses `COLLATE`.

Raises `HyperError` if a map's name is another map's: the map of table `a`, column `b_c`, and of
table `a_b`, column `c`, are both `_map_a_b_c`, and the second is refused.

```python
table.set_policy(*, rotation=None, columnar_after=False, offload_after=False, id_tolerance=None) -> Policy
```

Changes policies. Each one governs only what happens next. `columnar_after=None` turns warming off,
and `offload_after=None` offloading: neither changes a chunk already offloaded.
Leaving an argument out changes nothing. Which columns carry stats cannot change.

### Writing

| Call | Behaviour |
|---|---|
| `table.new_id() -> UUID` | As `store.new_id()`. |
| `table.insert(rows, *, check=None, unless=None) -> list[UUID \| None] \| None` | Inserts mappings from column name to value in one transaction, running `INSERT INTO t (...) VALUES (...)` once per distinct set of keys. On a hyper table it mints a key for each row without one and returns every row's key in order. A minted key is taken inside the transaction, above every key the table holds, so minted keys are in the order their rows commit, for every process; a key a row gives is checked against the tolerance only. `check` is called with the keys of the rows to be written, before any is written; raising there writes nothing. `unless` (a column name) writes only the rows whose value of that column no row of the table holds, and the first of several in the call that share one; a skipped row's key is `None`. The column must keep bounds, have its own index and be NOT NULL (else `ValueError`, before anything is read); the active chunk is read under its write lock, so two writers never both write a value. On an ordinary table it returns `None` (`unless` is a `ValueError`). Raises `ValueError` for an unknown column, `IdRangeError` for an id outside the tolerance, and whatever `sqlite3` raises. On any error, nothing from the call is kept. |
| `with table.batch() as conn` | A write transaction for your own SQL. On a hyper table this is the active chunk inside `BEGIN IMMEDIATE`, after a rotation if one was due, with `new_id()` as an SQL function that mints in commit order, above every key the table holds. A trigger checks every key the batch writes. An inserted id outside the tolerance raises `IdRangeError` and rolls back the batch. On an ordinary table it is `store.index` inside `BEGIN IMMEDIATE`. |
| `with table.update(row_id) as conn` | A write transaction on the chunk that holds the row. A closing or sealed chunk goes through the dirty cycle (a claim, widened bounds, a version bump, a stale replica). Raises `KeyError` if no chunk holds the row. Rows change in place: an insert or a key change raises `HyperError` at the statement. |
| `for conn, ids in table.update_many(row_ids)` | One write transaction per chunk, yielding the chunk's connection and the 16-byte ids it holds. Every id is found first. An unknown id raises `KeyError` and nothing changes. Each chunk commits when the loop moves on, and leaving early rolls back only the chunk in hand. As in `update`, an insert or a key change raises `HyperError` at the statement. |

### Reading

```python
table.plan(predicate=None, *, prune=None) -> Plan
```

Returns the chunks that may hold matching rows. A chunk is kept if it is active, closing or dirty,
or if its recorded bounds may match. With `prune=False`, or in test mode, every chunk is kept. On an
ordinary table, the plan has one chunk: `index.db`. Raises `ValueError` for an unknown column.

`table.duckdb(*, live=True, tables=())` is `table.plan().duckdb(...)`.

#### Predicates

| Expression | Meaning |
|---|---|
| `c.x == v`, `!=`, `<`, `<=`, `>`, `>=` | comparison with a value (not `None`) |
| `c.x.between(a, b)` | `a <= x <= b` |
| `c.x.isin(values)` | `x IN (...)` |
| `c.x.is_null()`, `c.x.not_null()` | NULL tests |
| `c.id.time_between(start, end)` | on the key: rows minted from `start` up to, but not including, `end` |
| `p & q`, `p \| q`, `~p` | and, or, not |
| `column.stats` | whether the column carries stats, so it can prune |

### Operations

| Call | Behaviour |
|---|---|
| `table.rotate() -> UUID` | Closes the active chunk now and starts a new one. |
| `table.rotate_due() -> bool` | Rotates if the policy says the chunk is due. |
| `table.seal_due() -> list[UUID]` | Seals closing chunks whose grace has passed. |
| `table.refresh(chunk_id) -> Path \| None` | Builds a sealed, clean chunk's replica if it has no fresh one. Returns `None` if the chunk is not eligible, or if it was written while the replica was being built. |
| `table.warm_due() -> list[UUID]` | Builds the replicas `columnar_after` makes due. |
| `table.check(*, repair=False) -> CheckReport` | See below. |
| `table.drop_before(when) -> DropReport` | Removes every row whose id is older than `when`. Returns `report.dropped` (chunks unregistered whole) `report.trimmed` (rows deleted, by chunk) and `report.kept` (offloaded chunks that straddle `when`, kept whole). |
| `table.rebuild_index() -> list[UUID]` | Registers chunk files the tracking rows have lost, restoring the table's registration from a chunk if needed. It rebuilds the table's maps with it, and makes afresh a map whose folder is on disk but which `index.db` does not register (`index.db` was lost, with every mark: [layout](layout.md#invariants)). |
| `table.info() -> dict` | For a hyper table: policies, chunk counts by state, fresh replicas, rows and bytes recorded for closed chunks, and dirty chunks. For an ordinary table: its row count. |

`CheckReport` fields:
- `bad_bounds`: (chunk, column, why) for each sealed chunk whose recorded bounds miss its rows;
- `orphans`: files no chunk accounts for;
- `missing`: chunks whose file is gone;
- `dirty`: chunks dirty after any repair;
- `stale_claims`: claims whose process on this host has exited;
- `unclaimed`: chunks whose dirty count exceeds their claims;
- `offloaded`: how many chunks have their rows only in the target (`verify` checks those there);
  `unswapped`: of them, those whose file waits for `gc` to replace it, which is no fault;
- `unstubbed`: offloaded chunks that lack their stub or their marker, with no place in `gc`'s queue
  (repair queues them);
- `stubs`: chunks recorded as local whose file is a stub (`index.db` is older than the files:
  `rebuild_index` registers them);
- `repaired`: what repair fixed;
- `ok`: true if nothing above is wrong.

With `repair=True`, stale claims and unclaimed dirty counts are cleared, and files left half made by
a process that died are removed. In the same
transaction each such chunk gets the bounds its file records and a new version. A sealed chunk whose
bounds are still wrong is then recomputed exactly.

## Plan

| Member | Behaviour |
|---|---|
| `plan.chunks`, `iter(plan)`, `len(plan)` | The kept chunks, oldest first. |
| `plan.considered`, `plan.pruned` | Chunks in the table, and how many were left out. |
| `plan.predicate`, `plan.prune`, `plan.chunks_read` | What the plan was made with, and how many chunks the helpers have opened. |
| `plan.where(alias=None) -> (str, dict)` | The predicate on one chunk's rows, in SQLite, with named parameters `:_w0`, `:_w1`, and so on. |
| `plan.explain() -> str` | The predicate and the pruning SQL, the chunks considered, kept and pruned, then every kept chunk with its state, version, dirty count and replica, then the predicate's columns that carry no stats. |
| `plan.duckdb(*, live=True, tables=()) -> DuckSession` | A session whose view holds exactly this plan's rows. |

### Templates

The helpers below take a *template*: SQL for one chunk, with `{where}` in its `WHERE` clause.
`{where:t}` qualifies the predicate's columns with the alias `t`. The template must contain
`{where}` and use named parameters only, and parameter names starting with `_w` belong to the plan.
A template that breaks these rules raises `ValueError`. AND your conditions onto `{where}` and never
OR them. The library cannot check that, but `verify` and test mode can.

| Helper | Behaviour |
|---|---|
| `plan.query(template, params=None, *, newest_first=False)` | Runs the template on each kept chunk in turn and chains the rows. One chunk is open at a time. |
| `plan.merge(template, params=None, *, key=itemgetter(0), reverse=False)` | Rows in one order across chunks. Each chunk's rows must come in key order, or `ValueError` is raised. Every kept chunk is held open at once. |
| `plan.latest(n, template, params=None, *, key=itemgetter(0)) -> list` | The `n` rows with the newest keys, newest first. The template must `ORDER BY` the key `DESC`. Chunks whose recorded newest key is older than the `n`th row found are skipped. `n = 0` returns `[]`. |
| `plan.map(fn, *, workers=None) -> list` | `fn(conn, chunk)` on every kept chunk in threads, each with its own connection. Results come back in chunk order. |
| `plan.verify(template, params=None) -> int` | Runs the template pruned and unpruned and compares the rows as multisets. Returns the row count, or raises `PlanMismatchError`. |

## Chunk

| Member | Behaviour |
|---|---|
| `with chunk as conn` | A read connection to the chunk's `.db`, or to `index.db` for an ordinary table. A TEMP view named like the table holds the plan's rows: the bare name reads them, `main.<table>` the table itself. |
| `chunk.open()` | The same connection without the context manager. The caller closes it. |
| `chunk.where`, `chunk.params`, `chunk.render(template, params=None)` | The plan's predicate, and a template filled in with it. |
| `chunk.id`, `chunk.state` | The chunk's id, and `active`, `closing` or `sealed` (`ordinary` for `index.db`). |
| `chunk.upper` | The chunk's recorded newest key if it is sealed and clean, else `None`. |
| `chunk.ref` | The engine's view of the chunk: `version`, `replica`, `fresh`, `key_min`, `key_max`. |

## DuckSession

What `.duckdb()` returns: a context manager holding one DuckDB connection.

| Member | Behaviour |
|---|---|
| `duck.execute(sql, params=None)`, `duck.sql(sql)` | DuckDB SQL over the session's views and copies. |
| `duck.explain() -> str` | Per table: the view's filter, then each chunk's source (`replica`, `refreshed`, `snapshot`, `stale replica`, `left out`). |
| `duck.sources` | The same, as `Source(table, chunk, state, verdict, path)` records. |
| `duck.close()` | Closes the connection and removes the session's snapshots. |

Building a session raises `NotExactError` if a plan's predicate cannot be written exactly in DuckDB
SQL. Nothing is built in that case.

## Errors

| Name | Raised when |
|---|---|
| `HyperError` | Base class of the library's errors. Also raised for a chunk that changed under an operation. |
| `IdRangeError` | An inserted id lay further from now than the table's `id_tolerance`. The transaction is rolled back. |
| `PlanMismatchError` | `Plan.verify` found different rows with pruning on and off. |
| `NotExactError` | `.duckdb()` was given a predicate DuckDB would not evaluate exactly as SQLite does. |
| `OffloadError` | An offloaded chunk was needed as a file (a write, `plan.query`, `map`, `with chunk as conn`), or could not be read in the target: no `httpfs`, no keys, or no answer. The message says which. |
| `FormatError` | The store's format stamp is newer than this release writes, and something tried to write it; or a reader must know a newer format, and the store was opened (see [layout](layout.md), "The format stamp"). |
| `KeyError` | An unknown table, or a row id no chunk holds. |
| `ValueError` | An unknown column, a bad template, rows out of the order a helper needs, or a bad policy. |
| `sqlite3.DatabaseError` (not authorized) | `store.index` tried to write a tracking row or a library table. |

## The `db` commands (`hypersqlite.commands`)

An application lists `DatabaseCommand` among its commands (`DbCommand` is the same group, by
its earlier name). The site is the application's
`database.path` setting (`<PREFIX>_DATABASE_PATH` in the environment), by default `db` in the
program's lib directory. `maintain`, `seal` and `warm` take the maintenance lease, and exit with
status 75 if another process holds it.

| Command | Behaviour | Exit status |
|---|---|---|
| `db info` | Each table: hyper or ordinary, its policies, chunk counts and fresh replicas. | 0 |
| `db chunks TABLE` | Each chunk, oldest first: id, state, rows (or `live`), the time its keys span, its replica (fresh, stale or none) or `offloaded`. | 0 |
| `db check [TABLE ...] [--repair]` | `Table.check`, one line per problem, or `ok`; each table's maps too, as `TABLE (map of COLUMN)`. | 65 if anything is left wrong |
| `db maintain [--loop] [--interval 60s]` | One pass, or a pass every interval until interrupted. | 75 if the lease is held elsewhere |
| `db auto [on\|off] [--every 60s]` | Show the store's automatic maintenance (on or off, the interval, when the next pass is due, the last pass's error, and why this process would start none), or set it for every process. `--every` goes with `on`. | 2 for anything but on or off |
| `db rotate TABLE` | Rotate now. | 0 |
| `db seal [TABLE ...]` | Seal what is due. | 75 without the lease |
| `db warm [TABLE ...] [--chunk ID]` | Build the replicas that are due, or one chunk's (for one table). | 75 without the lease, 1 if the chunk is not sealed and clean |
| `db gc` | Collect deferred files, and put stubs in the place of offloaded chunks' files. | 0 |
| `db drop TABLE --before TIME [--yes]` | Without `--yes`, say how many chunks may hold older rows. With it, run `drop_before`. | 0 |
| `db rebuild TABLE` | `rebuild_index`. | 0 |
| `db backup` | One backup to `backup.target`. | 75 if another backup holds the lease, 65 if the run fails |
| `db backups` | The backups in `backup.target`, newest first. | 0 |
| `db verify [NAME] [--full]` | `verify`: one line per object missing or wrong, or `ok`. | 65 if anything is missing or wrong |
| `db restore [NAME] [--bring-back]` | `restore` into `database.path`, which must hold no site; the site is not opened first. `--bring-back` downloads offloaded chunks too. | 65 if it cannot |
| `db offload [TABLE ...]` | `offload` to `backup.target`: one line per chunk left, and why. | 75 while a backup runs, 65 if it cannot, 2 for a table with no `offload_after` |
| `db restore-chunk TABLE CHUNK` | `restore_chunk`, with the `backup` settings' keys if `backup.target` is set, else the reader's. | 75 while a backup runs, 65 if it cannot |
| `db retarget [--full]` | `retarget` to `backup.target`. `--full` downloads every object and checks its content. | 75 while a backup runs, 65 if an object is not there or not whole |
| `db extensions DIR [--repository ADDRESS]` | Install DuckDB's `sqlite` and `httpfs` extensions into `DIR`. The one command that installs anything. | 69 if it cannot |
| `db probe` | `probe`: one line per call. | 69 if put, head, list or get fails |

Unknown or non-hyper table names exit with status 2. When the application's class declares
`models`, a model's name may stand for its table, and the site opens with the typed store, which
creates the models' tables. `ServeCommand`, `RoleCommand` and `TokenCommand` are in
[server.md](server.md).

### Mixins for the application's own commands

| Mixin | Gives |
|---|---|
| `Database` | The settings `database.path` and `database.timeout`, and `self.store`, opened on first use and closed when the command ends. With `models` on the application's class, `self.db` is the typed store over them (with its `roles`), and `self.store` is its engine. `Database.database_clock` is a class attribute that tests set to inject a clock. |
| `BackupSettings` | The settings `backup.target` (a directory, or `s3://bucket/prefix`), `backup.replicas` (default true), and for an S3 target `backup.endpoint` (empty: AWS in `backup.region`), `backup.region` (default `us-east-1`), `backup.access_key`, `backup.secret_key` (best given as `<PREFIX>_BACKUP_ACCESS_KEY` and `<PREFIX>_BACKUP_SECRET_KEY` in the environment), `backup.addressing` (`path` or `virtual`) and `backup.ca_file`. `self.backup_to()` is the target they name; a missing key or a bad value is a configuration error (status 78). |
| `MaintainedDatabase` | For a store whose automatic maintenance is off. Everything in `Database`, plus `--no-maintain` and `database.maintain_every` (default 60 s). `self.maintain()` runs a maintenance pass under the lease at most once per interval and returns what it did, or `None`. Call it from the command's own loop. A kept lease is given back when the command ends. With automatic maintenance on it does no harm: its pass and an insert's never overlap, and its kept lease holds the insert's off until it lapses or is given back. |

```python
class Serve(Application, MaintainedDatabase):
    """Accept tasks and record them."""

    name = 'serve'

    def run(self) -> None:
        tasks = self.store.table('task')
        for batch in incoming():
            tasks.insert(batch)
            self.maintain()
```

## Backup (`hypersqlite.backup`)

Backup and restore to a second target. The layout and its rules are in [layout.md](layout.md).

| Name | Behaviour |
|---|---|
| `backups(target) -> list[Backup]` | The backups with a manifest, newest first. `Backup.name` is the stamp; `Backup.time` its UTC time. |
| `verify(target, name=None, *, full=False) -> VerifyReport` | Checks one backup (default: the newest) against its manifest: every object present at its size, and with `full` every object read and its content's sha256 compared. `VerifyReport` has `name`, `objects`, `missing`, `wrong_size`, `wrong_checksum` and `ok`. |
| `restore(target, path, name=None, *, bring_back=False) -> RestoreReport` | Restores the newest backup, or the named one, into `path`, which must not exist, be empty, or hold only `lost+found`. Raises `BackupError` for a path holding a site or anything else, a missing backup, or an object missing or failing its checksum; the path is then left as it was. `RestoreReport` has `name`, `path`, `chunks`, `live`, `replicas`, `bytes` (read) and `seconds`. |
| `probe(target) -> ProbeReport` | Puts one small object under `probe/`, then heads, lists and gets it, and deletes it if it may. `ProbeReport` has `put`, `head`, `list`, `get`, `delete`, `errors` (by call) and `ok` (all but delete worked). |
| `Target` | The protocol backup and restore talk to: `put(key, source)`, `get(key, into)`, `head(key) -> int \| None`, `list(prefix)` (keys and sizes) and `delete(key)`. `put` is all or nothing; `get` of a missing key raises `FileNotFoundError`. |
| `Directory(path)` | A target in a directory: one file per key, put through a hidden file that is flushed and renamed into place. |
| `S3(bucket, *, prefix='', endpoint='', region='us-east-1', access_key, secret_key, addressing='path', ca_file=None, timeout=60, retries=5, backoff=0.5, max_object=5 GiB, page_size=1000)` | A target under a prefix in a bucket on an S3-compatible store, on the standard library alone: Signature Version 4 with static keys, one request per object (no multipart), `ListObjectsV2` paged by `page_size`. `endpoint` is `https://host[:port]`, or `http://` for a server on the loopback address only; empty means AWS in `region`. TLS is always verified, against the system's authorities or the PEM file `ca_file`. A request that may pass on a second try (a dropped connection, a short body, 408, 429, 5xx, `SlowDown` and kin) is retried up to `retries` times with exponential backoff; any other answer is final at once. `put` sends the content's sha256 for the store to check, and refuses a file over `max_object` with `ObjectTooLarge`, naming the key. A refusal of the keys is `PermissionError`; other failures are `S3Error` (an `OSError` with `status` and `code`). `requests` counts the HTTP requests made. The secret is in no `repr`, message or report, and the object cannot be pickled. Also `hypersqlite.s3.S3`. |
| `BackupReport` | What one backup did: `name`, `parent`, `shared` (sealed chunks under `chunks/`), `reused` (of those, named again from the parent), `found` (copied and hashed, already in the target), `uploaded`, `live`, `replicas`, `written` (bytes put), `index_bytes`, `requests` (calls to the target; for S3, the HTTP requests), `gap` (seconds from the index copy to the last live copy), `largest` and `largest_key` (the largest object the backup names, by stored size), `limit` (the largest object the target takes in one request, or None) and `seconds`. |
| `BackupError` | A backup, verify or restore that cannot go on. A subclass of `HyperError`. |

`db.backup` on the typed store and its awaitable twin are the same call. A scoped store
refuses it with `ScopeError`, and no role reaches it.
