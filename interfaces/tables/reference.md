# Reference: the "tables" interface

Every public primitive, with its signature, what it does, and what it raises. The prototype in
`proto.py` implements all of it over the engine; the `db` commands are in `commands.py`. Where the
prototype fills a gap in the engine, the entry says so and `cost.md` lists the gap.

Conventions used throughout:

- A *duration* is text (`'90s'`, `'5m'`, `'2h'`), a number of seconds, or a `timedelta`.
- A *row id* is a `uuid.UUID`, its 16 bytes, or its text form. Ids stored in tables are 16-byte
  `BLOB`s; the library returns `uuid.UUID` and accepts any of the three.
- *Connections* are stdlib `sqlite3` connections in autocommit mode. A *write connection* is handed
  out inside a transaction the library commits on a clean exit and rolls back on an exception. A
  *read connection* is read-only, has `ts(id)` registered, and has `index.db` attached as `idx`.

## Store

```python
Store(path, *, clock=None, test_mode=None, maintain='auto', interval='60s', busy_timeout=30.0)
```

Open the site directory `path` (`index.db` plus one folder per hyper table), creating it if needed.

- `clock`: a function returning an aware `datetime`. Used for minting ids, rotation, grace,
  archive age and leases. Default: the system clock in UTC. Tests inject one.
- `test_mode`: when true, every plan keeps every chunk and `Plan.latest` reads every chunk. Default:
  true if the environment variable `HYPERSQLITE_TEST_MODE` is set to anything but `0` or empty.
- `maintain`: `'auto'` starts the background maintenance thread the first time this store writes
  (insert, batch, update); `True` starts it at once; `False` never. See `start_maintenance`.
- `interval`: time between maintenance passes. The lease lasts five intervals.
- `busy_timeout`: seconds to wait for a lock held by another connection.

A `Store` is a context manager; `close()` stops the maintenance thread, closes every connection and
removes the store's private DuckDB spill directory.

| Member | Behaviour |
|---|---|
| `store.index` | The application's connection to `index.db`: for DDL, ordinary tables, and joins. It carries an authorizer that warns (`TrackingTableWarning`) when a statement reads or writes a hyper table's tracking rows or a library table (`_hyper`, `_deferred`, `_lease`, `_policy`, `_claim`). The warning comes once per statement, at prepare time. |
| `store.table(name) -> Table` | A handle on a table in `index.db`, ordinary or hyper. Raises `KeyError` if there is no such table. Handles are cached per store. |
| `store.tables() -> list[str]` | Every application table in `index.db` (library tables left out), sorted. |
| `store.new_id() -> UUID` | A fresh uuid7 at the store's clock. Ids from one store increase, as stdlib `uuid.uuid7()` does within a process. |
| `store.maintain(*, keep_lease=False) -> dict \| None` | One maintenance pass over every hyper table, under the `maintain` lease: rotate what is due (`Table.rotate_due`), seal what is due, archive what the archive policy says, then collect deferred files. Returns what it did per table plus `'gc'`, or `None` if another process holds the lease. |
| `store.start_maintenance(interval=None)` | Start the background thread: it opens its own connections, waits one interval, then calls `maintain(keep_lease=True)` every interval until `close()` or `stop_maintenance()`. It holds the lease between passes so one process stays the maintainer; another takes over when the lease expires. A pass that loses a race with a writer is skipped with a warning. The thread is stopped at interpreter exit (`atexit`); a process killed outright leaves at worst an orphan file, which `check` reports. |
| `store.stop_maintenance()` | Stop the thread after its current pass and give the lease back. |
| `store.lease(name='maintain', *, keep=False)` | Context manager yielding whether this store now holds the named lease in `index.db`. The lease is taken if free, expired, or already ours; it is given back on exit unless `keep`. |
| `store.check(*, repair=False) -> dict[str, CheckReport]` | `Table.check` for every hyper table. |
| `store.gc() -> list[Path]` | Delete files queued for deletion (archived `.db` files, dropped chunks) whose grace has passed. |
| `store.info() -> list[dict]` | `Table.info()` for every table. `describe(info) -> str` renders it as text. |
| `store.test_mode` | Whether this store is in test mode. |

## Table

A handle on one table in `index.db`. It works the same way before and after the table is made
hyper; every call checks which it is, so a handle made before `make_hyper` never writes into the
tracking table afterwards.

### Description

| Member | Behaviour |
|---|---|
| `table.name` | The table name. |
| `table.is_hyper -> bool` | Whether the table is registered as hyper. |
| `table.columns -> tuple[str, ...]` | Column names, in order (from the recorded `CREATE TABLE` for a hyper table). |
| `table.c` | The columns, for building predicates: `tasks.c.status`, or `tasks.c['status']` for a name Python cannot spell. An unknown name raises `AttributeError` (or `KeyError`) at once, rather than producing a predicate that prunes nothing. |
| `table.key -> str \| None` | The key column of a hyper table; the primary key of an ordinary one, if it has a single one. |
| `table.policy -> Policy \| None` | A hyper table's policies (`None` for an ordinary table): `rotation` (a CmdKit `Rotation`), `stats` (column names, the key first), `grace`, `archive_age`, `id_tolerance` (both seconds; `archive_age` may be `None`). |

### Marking hyper

```python
table.make_hyper(rotation, *, no_stats=(), archive_age=None, id_tolerance='5m', grace='60s') -> Policy
```

Turn this ordinary `STRICT` table into a hyper table. Its rows move into the first chunk in one
transaction; from then on `index.db` holds the table's tracking rows under the same name.

- `rotation`: one policy, a size or a schedule, as CmdKit's `Rotation` reads it: `'64K'`, `'512MB'`,
  `'@hourly'`, `'0 * * * *'`. A size is the active chunk's *live* size from SQLite's pragmas
  (`(page_count - freelist_count) * page_size`), checked before each batch. A schedule closes the
  active chunk at each scheduled time; the new chunk's id is that time.
- `no_stats`: columns that do **not** carry stats. Every other column does: sealed and archived
  chunks record its minimum, maximum and NULL count, and plans prune on them. The key always
  carries stats. Until the engine supports collations (see `questions.md`, 10), `TEXT` columns of a
  table that uses `COLLATE` are left out with a warning.
- `archive_age`: archive a clean sealed chunk once its newest row (its recorded maximum key) is
  older than this. `None`: never archive.
- `id_tolerance`: how far a supplied id may lie outside the active chunk's span (see `insert`).
- `grace`: how long a closed chunk waits before it is sealed, and how long a replaced file waits
  before it is deleted, so readers that planned before the change can finish.

Raises `ValueError` if the table is not `STRICT`, lacks a single-column `BLOB` primary key named as
the key, has triggers, is already hyper, or `no_stats` names an unknown column. Each stats column
adds three columns to the tracking table, and SQLite allows 2,000, so a table wider than about 660
columns needs `no_stats` (the real library checks this before it moves any row).

```python
table.set_policy(*, rotation=None, archive_age=False, id_tolerance=None) -> Policy
```

Change policies. Each governs only what happens next (the next rotation, the next archive pass, the
next batch). `archive_age=None` turns archiving off; leaving it out changes nothing. Which columns
carry stats cannot be changed after `make_hyper`.

### Writing

Ids are minted by the library. Rows go to the active chunk, whatever their id says (route by
arrival); a chunk's recorded id range may overlap its neighbours' by up to the id tolerance.

```python
table.new_id() -> UUID
```

A fresh uuid7 at the store's clock (the same as `store.new_id()`).

```python
table.insert(rows: Iterable[Mapping[str, Any]]) -> list[UUID] | None
```

Insert rows given as mappings from column name to value, in one transaction. For each distinct set
of keys it runs exactly `INSERT INTO t ("a", "b", ...) VALUES (?, ?, ...)` with `executemany`. On a
hyper table it mints the key for every row without one and returns every row's key, in input order;
on an ordinary table it returns `None`. Nothing else: no defaults, no conversions beyond `sqlite3`'s,
no `ON CONFLICT`, no `RETURNING`.

Raises `ValueError` if a mapping names a column the table lacks, `IdRangeError` as for `batch`, and
whatever `sqlite3` raises for the statement (`IntegrityError` for a duplicate key or a `NOT NULL`
violation). On any error no row of the call is inserted.

```python
with table.batch() as conn:
    ...
```

A write transaction for the application's own SQL. On a hyper table, `conn` is the active chunk's
connection inside `BEGIN IMMEDIATE`, after a rotation if one was due; the table has its usual name.
`new_id()` is registered as an SQL function, so `INSERT INTO task (id, ...) VALUES (new_id(), ...)`
mints in SQL. On a clean exit the library reads the smallest and largest key inserted in the batch
and raises `IdRangeError` (rolling the whole batch back) if any falls before the active chunk began
minus the tolerance, or after now plus the tolerance. On an ordinary table, `conn` is `store.index`
inside `BEGIN IMMEDIATE`.

The active chunk's connection does not attach `index.db`; join ordinary tables when reading.
Statements in a batch reach only the active chunk: an `UPDATE` or `DELETE` there leaves rows in
older chunks alone. Use `update` and `update_many` to change rows by id.

```python
with table.update(row_id) as conn:
    ...
```

A write transaction on the chunk that holds the row. The application writes its own `UPDATE`
(normally `... WHERE id = ?`). On the active chunk this is a plain transaction. On a closing or
sealed chunk it runs under the engine's dirty cycle: the chunk's `dirty` count goes up in `index.db`
for the duration (so every plan keeps the chunk), triggers widen the chunk's recorded bounds, and on
exit the widened bounds are copied into the tracking row and the count goes down. While the context
is open the library records a *claim* naming this process (host, pid, a per-store token), so that a
repair never mistakes a live writer for a crashed one.

Raises `KeyError` if no chunk holds the row and `ArchivedChunkError` if only an archived chunk can
hold it. An archived row is changed only with `rewrite`. On an ordinary table, `conn` is
`store.index` in a transaction, after checking the primary key exists.

```python
for conn, ids in table.update_many(row_ids):
    ...
```

The same for many rows: one write transaction per chunk, yielding the chunk's connection and the ids
(16-byte blobs) it holds. Every id is located before anything is written: an unknown id raises
`KeyError`, an archived one `ArchivedChunkError`, and nothing changes. Each chunk commits when the
loop moves on; leaving the loop early (or raising) rolls back the chunk in hand and keeps the ones
already done. Grouping by chunk matters for sealed chunks: most of a one-row write context's cost
is the context itself (E6: about 800 µs per context against 54 µs per row on an open connection).

```python
with table.rewrite(row_id) as conn:
    ...
```

**Rewrite the archived chunk that holds the row.** The library claims the chunk (refusing with
`ChunkBusyError` if another rewrite holds it), loads *every row of the chunk* from Parquet into a
private SQLite file built from the recorded schema, and yields a write connection to it inside a
transaction. On a clean exit it computes fresh bounds, writes a whole new Parquet file, swaps it in,
and records the bounds. On an error the old file and bounds stand. While the rewrite runs, every
plan keeps the chunk.

Updating an archived chunk is possible, through this call and only through it. It is orders of
magnitude slower than updating a SQLite chunk, because it reads and writes the entire chunk to
change one row: in `examples/event_stream.py` one row of a 2,500-row chunk took about 23 ms against
0.5 ms for the same update on a sealed SQLite chunk, and the cost grows with the chunk (E8: loading
a 5M-row chunk back into SQLite takes 6 to 10 s and writing its Parquet 0.5 s, against under a
millisecond for a dirty-cycle update, E6). It is for corrections and retention, never a way to
treat active data. If rows still change, raise `archive_age` until they have stopped changing
before their chunk is archived.

Raises `KeyError` if no archived chunk holds the row.

### Reading

```python
table.plan(predicate=None, *, prune=None) -> Plan
```

The chunks that may hold rows matching `predicate`, chosen by one query on the tracking rows. A
chunk is kept if it is active or closing, or dirty, or if its recorded bounds may match. In test
mode (or with `prune=False`) every chunk is kept. On an ordinary table the plan has one chunk,
`index.db` itself, so the same read code works before and after `make_hyper`.

Raises `ValueError` if the predicate names a column the table lacks.

#### Predicates

Built from `table.c` (or `hypersqlite.Col(name)`), combined with `&`, `|` and `~`:

| Expression | Meaning |
|---|---|
| `c.x == v`, `!=`, `<`, `<=`, `>`, `>=` | comparison with a value (never `None`) |
| `c.x.between(a, b)` | `a <= x <= b` |
| `c.x.isin(values)` | `x IN (...)` |
| `c.x.is_null()`, `c.x.not_null()` | NULL tests |
| `c.id.time_between(start, end)` | on the key: rows minted from `start` up to (not including) `end` |
| `column.stats` | whether the column carries stats, so it can prune |

A predicate on a column without stats is allowed; it prunes nothing, and `explain` says so.

## Plan

| Member | Behaviour |
|---|---|
| `plan.chunks`, `iter(plan)`, `len(plan)` | The kept chunks (`Chunk`), oldest chunk id first. |
| `plan.considered`, `plan.pruned` | Chunks in the table, and how many were left out. |
| `plan.predicate`, `plan.prune` | What the plan was made with. |
| `plan.chunks_read` | Chunks the helpers below have opened so far (for `explain`-style checks). |
| `plan.where(alias=None) -> (str, dict)` | The predicate on one chunk's rows, SQLite dialect, with named parameters `:_w0`, `:_w1`, ... Column names are qualified with `alias` if given. |
| `plan.explain() -> str` | The predicate, the pruning SQL and its parameters, test mode or not, every chunk with its state, format, dirty count and verdict, and the predicate's columns that carry no stats. |

### Templates

The read helpers take an application SQL *template*: a query on one chunk, with `{where}` where the
plan's predicate goes. `{where:t}` qualifies the predicate's columns with the alias `t`, for joins.
The library substitutes the predicate in parentheses and merges its parameters with the
application's. Rules:

- The template must contain `{where}`, else `ValueError`.
- Parameters must be named (`:name`) and given as a mapping; a `?` outside a string literal raises
  `ValueError`, because positional parameters cannot be merged safely. Names starting with `_w`
  belong to the plan (`ValueError`).
- `{where}` must be ANDed into the top level of the `WHERE` clause: `WHERE {where} AND ...`. The
  library cannot check this. `WHERE {where} OR ...` reads rows the plan did not promise, and
  returns different rows with pruning on and off; `verify` and test mode find that.
- In a template the table has its usual name, ordinary tables are reached as `idx.<name>`, and
  `ts(id)` gives a key's time as text.

| Helper | Behaviour |
|---|---|
| `plan.query(template, params=None, *, newest_first=False) -> Iterator[tuple]` | Run the template on each kept chunk in turn (oldest first, or newest first) and chain the rows. Rows within one chunk are in the template's order; across chunks they are not merged. Aggregates come back once per chunk, to be combined by the application (sum the counts, sum the sums and counts for a mean). The iterator keeps one chunk open at a time; consume it or close it. |
| `plan.merge(template, params=None, *, key=itemgetter(0), reverse=False) -> Iterator[tuple]` | Rows in one order across chunks (`heapq.merge`). The template must `ORDER BY` the same key in each chunk; a chunk whose rows come out of order raises `ValueError` when the bad row is reached. Holds every kept chunk open at once, archived ones loaded in memory. |
| `plan.latest(n, template, params=None, *, key=itemgetter(0)) -> list[tuple]` | The `n` rows with the newest keys, newest first. The template must `ORDER BY` the key `DESC`, else `ValueError` when it shows. Chunks are read newest first, stopping each one at its first row older than the `n`-th found, and a chunk is skipped when its recorded newest key is older than that row. Because overlap between chunks is checked by bounds, not assumed away, the answer is exact under route by arrival. Test mode reads every chunk. |
| `plan.map(fn, *, workers=None) -> list` | `fn(conn, chunk)` on every kept chunk in a thread pool, each call with its own read connection; results in chunk order. Inside `fn`, `chunk.render(template, params)` gives the SQL and parameters. |
| `plan.verify(template, params=None) -> int` | Run the template pruned and unpruned and compare the rows as multisets. Returns the row count, or raises `PlanMismatchError` with the counts on each side. For tests: it reads every chunk. |

## Chunk

One kept chunk of a plan. Application code never branches on the format.

| Member | Behaviour |
|---|---|
| `with chunk as conn:` | A read connection on the chunk's rows. A SQLite chunk is opened read-only in place. An archived (Parquet) chunk is loaded into a private in-memory SQLite database; DuckDB reads the file and pushes down what it safely can of the plan's predicate, so only rows that may match are loaded (E3). Run the full predicate (`chunk.where`) on the result either way. |
| `chunk.where`, `chunk.params` | The plan's predicate for this chunk's rows, and its named parameters. |
| `chunk.render(template, params=None) -> (str, dict)` | The template with `{where}` filled in, and the merged parameters. |
| `chunk.id`, `chunk.state`, `chunk.format` | The chunk's id, `active`/`closing`/`sealed`/`archived` (`ordinary` for `index.db`), and `sqlite`/`parquet`. |
| `chunk.upper` | The chunk's recorded newest key, if it is sealed or archived and clean; else `None`. |
| `chunk.open() -> sqlite3.Connection` | The same connection without the context manager; the caller closes it. |

A plan is a snapshot of the tracking rows, not of the data. Rows inserted after the plan into a
kept active chunk are seen if that chunk is read later; rows that land in a chunk created after the
plan are not. A chunk archived after the plan is still read from its `.db` until grace has passed;
after that, opening it raises `HyperError` ("plan again").

## Operations on a table

| Call | Behaviour |
|---|---|
| `table.rotate() -> UUID` | Close the active chunk now, whatever the policy, and start a new one; returns its id. |
| `table.rotate_due() -> bool` | Rotate if the policy says the active chunk is due, whether or not a writer is inserting (an idle schedule table otherwise keeps its chunk open). The prototype uses engine internals here. |
| `table.seal_due() -> list[UUID]` | Seal every closing chunk whose grace has passed: one scan computes every stats column's bounds (E7), triggers are installed, the bounds are recorded. |
| `table.archive(chunk_id) -> Path` | Convert one clean sealed chunk to Parquet now, whatever the policy. `HyperError` if it is not sealed and clean; `ArchivedChunkError` if it is already archived. |
| `table.archive_due() -> list[UUID]` | Archive every clean sealed chunk whose newest row is older than `archive_age`. A chunk that changed meanwhile is left for the next pass. |
| `table.check(*, repair=False) -> CheckReport` | Verify each sealed chunk's recorded bounds against its rows, and report orphan files, missing files and dirty chunks (`report.ok` if none). With `repair`, recompute bounds for broken and dirty chunks, but only if no process that claimed one of them may still be running; otherwise nothing is repaired and `report.busy` lists the live owners. Claims from this host are checked by process id (a reused pid only ever reads as alive, so the error is on the safe side); claims from another host count as live for an hour. |
| `table.drop_before(when) -> DropReport` | Remove every row whose id is older than `when`. Sealed and archived chunks wholly before it are unregistered in one transaction and their files collected after grace; rows are deleted from the chunks that straddle it (an archived straddler through a rewrite). `report.dropped`, `report.trimmed` (rows by chunk), `report.skipped` (archived chunks another rewrite held). |
| `table.rebuild_index() -> list[UUID]` | Register chunk files the tracking rows have lost, from the files themselves: state and bounds from a `.db` file's own `_meta` and `_bounds`, fresh bounds from a Parquet file. Files queued for deletion are not chunks. If no chunk is active afterwards, a new one is registered. |
| `table.info() -> dict` | For a hyper table: policies, chunk counts by state, rows and bytes recorded for closed chunks, dirty chunks. For an ordinary table: its row count. |

## Errors and warnings

| Name | Raised when |
|---|---|
| `HyperError` | Base class of the library's errors; also a chunk that changed under an operation, or a plan read after its chunk was archived and collected. |
| `ArchivedChunkError` | A write through `update`, `update_many` or `archive` was aimed at an archived chunk. |
| `ChunkBusyError` | `rewrite` could not claim the chunk (another rewrite holds it, or it is not archived). |
| `IdRangeError` | A batch inserted an id outside the table's id tolerance. The batch is rolled back. |
| `PlanMismatchError` | `Plan.verify` found different rows with pruning on and off. |
| `TrackingTableWarning` | A statement on `store.index` (or `idx.` on a read connection) touched tracking rows or a library table. |
| `KeyError` | An unknown table, or a row id no chunk holds. |
| `ValueError` | An unknown column, a malformed template, rows out of the order a helper needs, a bad policy. |

## The `db` commands (CmdKit v3)

An application lists `DbCommand` among its commands, as it lists CmdKit's `ConfigCommand`. The
group needs nothing else: the site directory is the setting `database.path` of the application above
it (`<PREFIX>_DATABASE_PATH` in the environment), by default `db` in the program's lib directory
(`self.context.default.lib`). `maintain`, `seal` and `archive` take the site's maintenance lease,
so they never duplicate a background maintainer's work, and exit with status 75 when another process
holds it. `rotate`, `drop`, `rebuild` and `gc` are single engine operations that are correct
alongside a maintainer, and take no lease.

| Command | Behaviour | Exit status |
|---|---|---|
| `db info` | Each table: hyper or ordinary, policies, chunk counts. | 0 |
| `db check [TABLE ...] [--repair]` | `Table.check` for the named hyper tables (default all). Prints one line per problem, `ok` otherwise. | 65 if anything is left wrong |
| `db maintain [--loop] [--interval 60s]` | One maintenance pass under the lease, or a pass every interval until interrupted (for cron, systemd, or a process that never writes). | 75 if the lease is held elsewhere |
| `db rotate TABLE` | Rotate the active chunk now. | 0 |
| `db seal [TABLE ...]` | Seal what is due. | 75 without the lease |
| `db archive [TABLE ...] [--chunk ID]` | Archive what is due, or one named chunk (one table). | 75 without the lease |
| `db gc` | Collect deferred files. | 0 |
| `db drop TABLE --before TIME [--yes]` | Without `--yes`, say how many chunks may hold older rows; with it, `drop_before`. `TIME` is read by CmdKit's `DateTime`, UTC unless it says otherwise. | 0 |
| `db rebuild TABLE` | `rebuild_index`. | 0 |

Unknown or non-hyper table names exit with status 2.

### Mixins for the application's own commands

| Mixin | Gives |
|---|---|
| `Database` | Settings `database.path` and `database.timeout`; `self.store`, opened on first use (without maintenance) and closed when the command finishes (on its `exit_stack`). For short commands: submit, query, report. |
| `MaintainedDatabase` | Everything in `Database`, plus `--no-maintain` (`database.maintain`) and `database.maintain_interval`; `self.store` starts the background maintenance thread unless maintenance is turned off. For long-running commands: servers, consumers. |

```python
class Serve(Application, MaintainedDatabase):
    """Accept tasks and record them."""

    name = 'serve'

    def run(self) -> None:
        tasks = self.store.table('task')
        for batch in incoming():
            tasks.insert(batch)
```

`Database.database_clock` is a class attribute tests set to inject a clock.
