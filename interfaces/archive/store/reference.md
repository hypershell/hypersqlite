# Reference: the "store" proposal

Every public name, its signature and what it does. Times are aware datetimes (naive ones are
read as UTC). Lengths of time are text (`'90s'`, `'2h'`), seconds, or a `timedelta`. Errors are
listed with each call; the classes are at the end.

## Module

### `hypersqlite.open(path, *, create=True, clock=None, prune=None, busy_timeout=30.0, extension_directory=None) -> Store`

Open the site in directory `path`, creating the directory and `index.db` if `create` is true
(otherwise `FileNotFoundError` when there is no site). `clock` is a function returning the time,
for tests and simulations; ids are then minted at its time. `prune=None` reads the environment
variable `HYPERSQLITE_PRUNE` (`off`, `no` or `0` turns pruning off: test mode). `busy_timeout`
is how long any lock wait may last before `sqlite3.OperationalError`. `extension_directory` is
handed to DuckDB, which never installs or downloads anything. The store is a context manager;
leaving it closes every connection it opened.

### `class hypersqlite.Record`

Base class for a record. The subclass becomes a keyword-only dataclass:

```python
class Alert(hypersqlite.Record, table='alert', key='id'):
    id: uuid.UUID | None = None
    source: str
    mag: float
    score: float | None = None
```

- `table` names the table (default: the class name in lower case). `key` names the key field
  (default `id`). Both are kept as `Alert.__table__` and `Alert.__key__`.
- The key field must exist and default to `None`: `None` means "not written yet". Otherwise
  `TypeError` when the class is defined.
- At class level every field is a `Column` (`Alert.mag < 12` is a predicate). On an instance it
  is the instance's value. This is done with a non-data descriptor installed after the dataclass
  is built: the dataclass sees ordinary defaults, and an instance's own attribute takes
  precedence over the class's descriptor. No metaclass is involved, so a record can still
  inherit from other classes. Type checkers see the class through `dataclass_transform` and so
  read `Alert.mag` as a `float`; see cost.md.
- Records are not tied to a store, hold no connection, and are never loaded or saved by the
  library. They are values.

### `class hypersqlite.Column`

A column, at class level of a record. Comparisons build predicates for `plan`:
`==`, `!=`, `<`, `<=`, `>`, `>=`, `.between(low, high)`, `.isin(values)`, `.is_null()`,
`.not_null()`, and on the key `.time_between(start, end)` (`id_floor(start) <= id <
id_floor(end)`). Combine predicates with `&`, `|` and `~`. Compare with `None` through
`is_null()`; `== None` raises `ValueError`.

### `hypersqlite.values(record) -> dict[str, object]`

The record's fields by name, for named parameters (`:name`) in your SQL. A `uuid.UUID` becomes
its 16 bytes; everything else is passed through. Extra keys are harmless: `sqlite3` reads only
the names the statement uses.

### `hypersqlite.records(kind, cursor, names=()) -> list[kind]`

Records of class `kind` from rows whose column names match its fields (taken from
`cursor.description`, or from `names`). A 16-byte key becomes a `uuid.UUID`. A column that is
not a field raises `TypeError` from the dataclass.

### `hypersqlite.id_floor(when) -> uuid.UUID` and `hypersqlite.id_time(id) -> datetime`

The smallest uuid7 at a time, and the time in a uuid7 (to the millisecond). For time ranges on
the key in your own SQL: `WHERE id >= ?` with `id_floor(start).bytes`.

## Store: index.db

### `db.index(*, write=True)` — context manager yielding `sqlite3.Connection`

A transaction on `index.db`, for your ordinary tables (the `client` table of the task queue, a
configuration table, anything that is not hyper). `write=True` begins `IMMEDIATE` and commits
on a clean exit; `write=False` begins a read transaction. Errors roll back.

The connection refuses (SQLite's `not authorized`, a `sqlite3.DatabaseError`) any `INSERT`,
`UPDATE`, `DELETE`, `DROP`, `ALTER`, or index or trigger change on a hyper table's name or on a
library table (`_hyper`, `_deferred`, `_lease`, `_dirty_seen`). Reading them is allowed. Note
that a hyper table's name in `index.db` is its **tracking table**: `SELECT * FROM task` here
returns one row per chunk (state, format, bounds), not tasks.

Hold the write transaction briefly: while it is open, no writer in any process can rotate a
chunk or start a write to a closed chunk.

### `db.make_hyper(record, *, rotation, stats=(), archive_after=None, grace='60s') -> HyperInfo`

Turn an ordinary `STRICT` table in `index.db` into a hyper table, moving its rows into the first
chunk. `record` is a record class (or a table name). The table must have a single `BLOB` primary
key named as the record's key, no triggers, and columns with exactly the record's field names
(`ValueError` otherwise).

- `rotation`: a size (`'64K'`, `'512MB'`) or a schedule (`'@hourly'`, `'*/15 * * * *'`), text
  that CmdKit's `Rotation` reads. A size is the live size of the chunk (pages in use), checked
  when an insert begins. A schedule closes the chunk at the first scheduled time after it began.
- `stats`: columns (`Task.exit_code` or `'exit_code'`) whose min, max and NULL count are kept
  per chunk once it is sealed, and used to prune plans. The key always has them. A `TEXT` column
  in a table that uses `COLLATE` anywhere is refused (`ValueError`).
- `archive_after`: how long after sealing a chunk becomes Parquet (`None`: never).
- `grace`: how long a closed chunk keeps taking late writes before it is sealed; also the
  tolerance for supplied ids (see `insert`).

## Store: writing

All write contexts commit on a clean exit and roll back on an exception. Inside them, updating
the key column is refused (`not authorized`).

### `db.write(record)` — context manager yielding `sqlite3.Connection`

- `record.id is None`: a new record. The store mints a uuid7 (at the store clock's time) and
  sets it on the record before your block runs, then hands you the **active chunk** inside
  `BEGIN IMMEDIATE`. Same as `db.insert([record])`. If the block raises, the id is set back to
  `None`.
- `record.id` set: an existing record. The store finds the chunk that holds that id (bounds in
  `index.db`, then a primary-key lookup in each candidate chunk) and hands you a write
  connection to it. On a closed or sealed chunk this is the engine's dirty cycle: the chunk is
  marked dirty in `index.db`, your writes run, its bounds are copied back, dirty is cleared.
  Plans keep a dirty chunk whatever its bounds.

Raises `KeyError` if no chunk holds the id, and `ArchivedChunkError` if only an archived chunk
can hold it. Your SQL decides what is written: the store does not check that you touched only
this record.

### `db.insert(records)` — context manager yielding `sqlite3.Connection`

One transaction on the active chunk for a batch of new records of one class (`TypeError`
otherwise). Records whose key is `None` get minted ids. Records that already carry an id are
**supplied ids**, accepted when:

- the id is a uuid7, and its time lies between the active chunk's start minus `grace` and now
  plus `grace` (`IdRangeError` otherwise), and
- no other chunk that may hold that id does (`sqlite3.IntegrityError`, as SQLite would raise
  for a repeat within one chunk). The window above keeps this check to the live chunks and at
  most a few sealed ones.

Rows go where they arrive (the active chunk) whatever their id, so chunk id ranges can overlap.
That is correct for every plan, because a chunk's real range is recorded when it is sealed.
If the insert finds the active chunk due for rotation, it rotates first.

### `db.update(records) -> list[Batch]`

Existing records of one class grouped by the chunk that holds them. Every id is located first:
an id in no chunk raises `KeyError`, ids in archived chunks raise `ArchivedChunkError`, and in
either case nothing has been written. Each `Batch` is then its own transaction:

```python
for batch in db.update(tasks):
    with batch as conn:
        conn.executemany(SQL, [hypersqlite.values(t) for t in batch.records])
```

`batch.records` are the records in that chunk; `batch.chunk` is its id. There is no transaction
across chunks: if the third batch fails, the first two stay written.

### `db.rewrite(record)` — context manager yielding `sqlite3.Connection`

Change a row in an **archived** chunk. The store finds the archived chunk holding the record's
id, claims it (`ChunkBusyError` if another rewrite holds it), loads all of its rows
from Parquet into a private SQLite file, and hands you a write connection to that file. On a
clean exit it writes a new Parquet file, swaps it in, and records fresh bounds; on an error the
old file stays and nothing changes. While claimed, every plan keeps the chunk.

**Updating an archived chunk is possible through this call, and only through it. It rewrites
the whole chunk, so it is orders of magnitude slower than updating a SQLite chunk (the event
stream example: 24 ms against 0.14 ms on a chunk of about 3,300 small rows, and it grows with
the chunk). It is meant for rare corrections. It is no way to treat active data: if rows still
change, set `archive_after` longer than the time they keep changing.**

Raises `KeyError` if no archived chunk holds the id.

## Store: reading

### `db.plan(record, predicate=None, *, prune=None) -> Plan`

The chunks of `record`'s table that may hold rows matching `predicate`, oldest chunk first.
Chosen in SQL against `index.db`: a chunk is kept if it is live (active or closing), dirty, or
its recorded bounds may match. A predicate on a column without stats prunes nothing.
`prune=False` keeps every chunk; `None` takes the store's setting (see `test_mode`).

The plan is a snapshot. A chunk sealed or archived after planning still reads correctly (an
archived chunk's old SQLite file stays for `grace`). A chunk created after planning is not in
the plan.

### `db.test_mode()` — context manager

Plans made inside keep every chunk. Everything else is unchanged, including `chunk.where`. The
point is to run a read both ways and compare: a difference means your SQL does not imply the
plan's predicate (see cost.md). `HYPERSQLITE_PRUNE=off` does the same for a whole process.

### `class Plan`

- `iter(plan)`, `len(plan)`, `plan.chunks`: the `Chunk`s.
- `plan.explain() -> str`: the predicate, the pruning SQL and parameters, and every chunk of the
  table with its state, format, dirty count, and whether it was kept or pruned.
- `plan.opened`: how many chunk connections the plan has opened so far.
- `plan.map(fn, *, workers=None) -> list`: `fn(conn, chunk)` for every chunk, in a thread pool
  (`workers` threads, default as `ThreadPoolExecutor`), results in chunk order. For per-chunk
  partial results (counts, sums) that you combine.
- `plan.merged(fetch, *, key=row[0], reverse=False) -> Iterator`: `fetch(conn, chunk)` returns
  each chunk's rows already ordered by `key`; the merge yields all rows in `key` order. Needed
  because chunk id ranges overlap: concatenating chunks in plan order is not key order. Every
  chunk of the plan stays open until the iterator is exhausted or closed.
- `plan.latest(n, fetch, *, key=row[0]) -> list`: the `n` rows with the largest key, newest
  first. `fetch(conn, chunk)` returns a chunk's newest rows (`ORDER BY id DESC LIMIT n`). Live
  and dirty chunks are read first, then sealed ones in order of their recorded key maximum; it
  stops when that maximum is below the `n`-th key found. `key` must return the key as 16 bytes,
  as it comes from SQLite.

### `class Chunk`

- `with chunk as conn:` a read-only `sqlite3.Connection` holding the chunk's rows under the
  table's usual name, with `index.db` attached read-only as `idx` and the SQL function `ts(id)`
  (the key's time as ISO text) registered. A SQLite chunk is opened in place; an archived chunk
  is loaded from Parquet into memory, only the rows the plan's predicate may match. Your SQL is
  the same either way. Closed on leaving the block. One `with` at a time per chunk object.
- `chunk.where`, `chunk.params`: the plan's predicate as SQLite SQL on the chunk's rows, with
  `?` placeholders, to `AND` onto your own `WHERE`. Column names are not qualified: when you
  join, filter in a subquery (`FROM (SELECT * FROM task WHERE {chunk.where}) AS t JOIN ...`).
  With no predicate it is `TRUE`.
- `chunk.id`, `chunk.state` (`active`, `closing`, `sealed`, `archived`): for diagnostics only.
  Your code should not branch on them.

## Store: operations

Each takes a record class or a table name; `None` means every hyper table.

| Call | Does | Returns |
|---|---|---|
| `db.rotate(record)` | Close the active chunk now, whatever the policy. | the new chunk's id |
| `db.seal(record=None)` | Seal every closing chunk whose grace has passed: compute bounds in one scan, install the triggers that keep them. | `{table: [chunk ids]}` |
| `db.archive(record=None)` | Convert every clean sealed chunk sealed more than `archive_after` ago to Parquet; queue its SQLite file for deletion after grace. | `{table: [chunk ids]}` |
| `db.gc()` | Delete queued files whose grace has passed. | paths removed |
| `db.drop_before(record, when)` | Remove every row older than `when`: chunks wholly before it are unregistered and their files queued; rows are deleted from chunks that straddle it (a straddling archived chunk is rewritten). | `DropReport` (`dropped`, `trimmed`, `skipped`) |
| `db.rebuild(record)` | Register chunk files that the tracking table has lost, from the files' own metadata and bounds. | chunk ids added |
| `db.check(record=None, *, repair=False, stale_after='1h')` | Verify sealed chunks' recorded bounds against their rows; report orphan files, missing files and dirty chunks. See below. | `{table: CheckReport}` |
| `db.maintain(*, lease='10m', stale_after='1h')` | One maintenance pass under the lease. See below. | `Maintenance`, or `None` if another maintainer holds the lease |
| `db.lease(name='maintain', ttl='10m')` | Context manager holding a named lease in `index.db`. | raises `LeaseHeldError` if another store holds it |
| `db.info()` | Every hyper table: policy, chunks by state, rows, bytes on disk, time span. | text |
| `db.tables()` | Names of the hyper tables. | list |

**`check(repair=True)`** runs under the maintenance lease. It recomputes the bounds of every
chunk whose recorded bounds are wrong and copies them into `index.db`; that is safe while a
writer is live, because a live writer's own copy-back only widens them. It clears a dirty count
only for chunks that have been seen dirty, at every look, for longer than `stale_after`: a
count that old is taken to be a crashed writer's. A dirty chunk costs speed, never correctness
(every plan reads it), so the wait is cheap and clearing a live writer's count is not.

**`maintain()`** takes the lease `maintain` (or returns `None` at once), then for every hyper
table: rotates the active chunk if its policy says it is due even though nothing has been
inserted (an idle hourly chunk), seals what is due, archives what is due, and repairs chunks
dirty for longer than `stale_after`; then it deletes queued files. It does not run the full
bounds check, which reads every sealed chunk. The lease lasts `lease` if the process dies
holding it. `Maintenance` has `rotated`, `sealed`, `archived`, `repaired`, `removed`.

## Errors

| Class | Raised when |
|---|---|
| `HyperError` | Base class of the library's own errors. |
| `ArchivedChunkError` | A write, or a batch update, aims at a row in an archived chunk. Use `rewrite`. |
| `ChunkBusyError` | `rewrite` cannot claim the chunk: another rewrite holds it. |
| `IdRangeError` | A supplied id is not a uuid7, or its time is outside the active chunk's start minus grace to now plus grace. |
| `LeaseHeldError` | `lease` is held by another store. (`maintain` returns `None` instead.) |
| `KeyError` | No chunk holds the id given to `write`, `update` or `rewrite`; or no such hyper table. |
| `sqlite3.IntegrityError` | A supplied id already exists in another chunk, or any constraint of your schema. |
| `sqlite3.DatabaseError: not authorized` | A write to a tracking or library table on `db.index()`, or an update of the key column in a write context. |
| `sqlite3.OperationalError` | A lock wait passed `busy_timeout`, or your SQL is wrong. |
| `ValueError` | `make_hyper` refuses the table or its options; a predicate compares with `None`. |

## Threads and processes

Open one store per thread that writes. The store's own `index.db` connection for your tables and
its insert writers are per thread, but the engine's site keeps one `index.db` connection that
its update and maintenance paths use for their transactions, so two threads writing through one
store can collide (an engine gap, listed in cost.md). `plan.map` is safe: its threads only read.
Several processes may open the same site and write at once (one
active chunk file, serialized by its lock; E4). Do not open a chunk file with DuckDB's `sqlite`
extension in a process that also uses the store (E2).

## The `db` commands (CmdKit v3)

`hypersqlite.commands` holds a command group and a mixin, built like CmdKit's `ConfigCommand`:
an application lists `DBCommand` among its commands and it takes everything else from the
application above it.

### `class Database(Options, section='database')` — mixin

| Setting | Key / environment | Default | Meaning |
|---|---|---|---|
| `database_path` | `database.path` / `<PREFIX>_DATABASE_PATH` | `context.default.lib / 'db'` | the site directory |
| `database_timeout` | `database.timeout` / `<PREFIX>_DATABASE_TIMEOUT` | `30s` | lock wait limit |

`self.db` is the store, opened on first use (`create=False`, so a mistyped path fails instead
of making an empty site) and closed through the command's `exit_stack`. Mix it into any command
of the application that needs the store; the `db` commands mix it in themselves, so the setting
is part of the application's configuration schema whether or not the application uses it.

### `class DBCommand(ApplicationGroup)` — `name = 'db'`

| Command | Arguments and options | Does | Exit |
|---|---|---|---|
| `db maintain` | `--lease TTL` (10m), `--stale-after AGE` (1h), `-v` | `db.maintain()`; prints what it did when something was done (always with `-v`). If another maintainer holds the lease, does nothing. | 0 |
| `db rotate TABLE` | | `db.rotate(TABLE)`; prints the new chunk id. | 0 |
| `db seal [TABLE...]` | | `db.seal()` per table. | 0 |
| `db archive [TABLE...]` | | `db.archive()` per table. | 0 |
| `db gc` | | `db.gc()`. | 0 |
| `db check [TABLE...]` | `--repair`, `--stale-after AGE` (1h) | `db.check()`; prints bad bounds, orphans, missing, dirty, repaired. | 1 if a problem remains |
| `db drop TABLE --before TIME` | `--yes` | `db.drop_before()`. `TIME` is CmdKit's `DateTime` (`2026-01-01`, `30 days ago`; local time unless a zone is given). Without `--yes`, refuses. | 2 without `--yes` |
| `db rebuild TABLE` | | `db.rebuild(TABLE)`. | 0 |
| `db info` | | `db.info()`. | 0 |

Every command also has CmdKit's `-h` and `--manual`. In the commands that take several tables, a
name that is not a hyper table is a usage error (exit 2). Library errors propagate to CmdKit's error handling; a real package would
map `HyperError` to `ExitStatus.FAILURE` and a lock timeout to `ExitStatus.TEMPORARY` in
`exceptions`.

A crontab line for the default maintenance:

```
*/5 * * * *  th db maintain
```
