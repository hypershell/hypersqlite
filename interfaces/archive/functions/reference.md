# Reference: the "functions" proposal

Every public name, its signature and what it does. Every function takes the connection first.
Times are aware datetimes (naive ones are read as UTC). Lengths of time are text (`'90s'`,
`'2h'`), seconds, or a `timedelta`. An id is a `uuid.UUID`, its 16 bytes, or its text. Errors
are listed with each call; the classes are at the end.

## The connection

### `hypersqlite.connect(path, *, create=True, clock=None, prune=None, timeout=30.0, extension_directory=None) -> Connection`

Open the site in directory `path` and return a connection to its `index.db`. With `create`
the directory and the library's own tables are made if missing; otherwise a missing site is
`FileNotFoundError`.

- `clock`: a function returning the time, for tests and simulations. Ids are minted at its
  time, rotations, seals and archives follow it. `None` is the real clock.
- `prune`: `False` makes every plan keep every chunk (test mode). `None` reads
  `HYPERSQLITE_PRUNE` (`off`, `no` or `0` turn pruning off).
- `timeout`: how long any lock wait may last before `sqlite3.OperationalError`. It is the
  stdlib `timeout` and also the busy timeout of every chunk connection.
- `extension_directory`: handed to DuckDB, which never installs or downloads anything.

### `class hypersqlite.Connection(sqlite3.Connection)`

What `connect` returns. It **is** a stdlib connection on `index.db`, in the stdlib's default
transaction mode: plain SQL on your ordinary tables works as with any `sqlite3` connection, and
`with conn:` commits or rolls back (it does not close). It adds:

- the site's per-process state, made on first use and released by `conn.close()`: the engine's
  own connection to `index.db`, one writer per hyper table (each with its own `index.db`
  connection), a per-thread cache of open chunk write connections (32), and a DuckDB
  connection for Parquet with its temporary directory;
- attributes `site_path`, `clock`, `prune`, `timeout`, `extension_directory`, which you may set.

Code that only takes a connection factory can make one directly:
`sqlite3.connect('/data/queue/index.db', factory=hypersqlite.Connection)`.

Why a subclass, and not a weak map from plain connections to state: the state must be closed
with the connection (chunk connections and a DuckDB temporary directory), and only an override
of `close()` sees that moment; and the site directory must be known, which a plain connection
does not say reliably. The cost is that a connection made by `sqlite3.connect(path)` without
the factory is refused by every function with `TypeError`.

Rules every function keeps:

- **One connection per thread**, as the stdlib enforces (`check_same_thread`). The state lives
  on the connection, so two threads never share a writer, a chunk cache or an engine
  transaction. A thread pool that reads chunks of one plan is fine: chunk reads open their own
  connections and do not touch `conn`.
- **No open transaction on `conn`.** Every function refuses, with `HyperError`, to run while
  `conn` has a transaction open (`conn.in_transaction`): commit or roll back first. It would
  otherwise wait on its own lock for `timeout` seconds.
- **No write to `index.db` inside a chunk block.** If `conn` has a transaction open when a write
  block (`inserting`, `updating`, `writing`, `rewrite`) ends, that transaction is rolled back,
  the block is rolled back too, and `HyperError` is raised.

### Raw SQL on a hyper table's name

After `make_hyper`, the hyper table's name on `conn` is its **tracking table**, one row per
chunk: `id` (the chunk's id, the start of its id range), `state` (`active`, `closing`,
`sealed`, `archived`), `format` (`sqlite`, `parquet`), `dirty`, `rows`, `bytes`, `created`,
`closing`, `sealed`, `archived`, and `<column>_min`, `<column>_max`, `<column>_nulls` for each
stats column. Reading it is the supported way to look at the chunks (`explain` says so):

```python
conn.execute('SELECT state, count(*), sum(rows) FROM task GROUP BY state').fetchall()
```

Writing it is allowed (it is your connection) and is how you break the site: a narrowed bound
makes plans skip rows (found by `check`, fixed by `check(repair=True)`), a deleted row makes a
chunk vanish from every read (restored by `rebuild`). `SELECT count(*) FROM task` on `conn`
counts chunks, not tasks; `DELETE FROM task WHERE ...` deletes chunk registrations, not tasks.

## Tables and ids

### `hypersqlite.make_hyper(conn, table, *, rotation, stats=(), archive_after=None, grace='60s') -> HyperInfo`

Turn an ordinary `STRICT` table in `index.db` into a hyper table, moving its rows into the
first chunk. The table needs a single `BLOB` primary key (the key, a uuid7) and no triggers.

- `rotation`: a size (`'64K'`, `'512MB'`) or a schedule (`'@hourly'`, `'*/15 * * * *'`), as
  CmdKit's `Rotation` reads it. A size is the chunk's live size (pages in use), checked when an
  insert begins. A schedule closes the chunk at the first scheduled time after it began.
- `stats`: columns whose min, max and NULL count are kept per sealed chunk and used to prune
  plans. The key always has them. A `TEXT` column in a table that uses `COLLATE` anywhere is
  refused (`ValueError`).
- `archive_after`: an age of data. A sealed chunk is archived once every id its range can hold
  is older than this: once the next chunk's id is `archive_after` old. `None`: never.
- `grace`: how long a closed chunk keeps taking writes before it may be sealed; also how far
  ahead of the clock a supplied id may be.

Raises `ValueError` if the table is missing, not `STRICT`, already hyper, has triggers, or
the key or a stats column does not fit.

### `hypersqlite.new_id(conn, when=None) -> uuid.UUID`

A fresh uuid7 at the connection's clock (stdlib `uuid.uuid7()` when the clock is real), or at
`when`. Pass `.bytes` as the key.

### `hypersqlite.id_floor(when) -> uuid.UUID`, `hypersqlite.id_time(id) -> datetime`

The smallest uuid7 at a time, and the time in a uuid7 (to the millisecond). In your own SQL:
`WHERE id >= ?` with `id_floor(start).bytes`. `ts(id)` does the same inside SQL.

### `hypersqlite.col(name) -> Col`

A column for predicates: `==`, `!=`, `<`, `<=`, `>`, `>=`, `.between(low, high)`,
`.isin(values)`, `.is_null()`, `.not_null()`, and on the key
`.time_between(start, end)` (`id_floor(start) <= id < id_floor(end)`). Combine with `&`, `|`,
`~`. Compare with `None` through `is_null()`; `== None` raises `ValueError`.

### `hypersqlite.chunk_of(conn, table, id) -> Span`

The chunk whose id range names `id`. Works for a row's id whether or not the row exists, and
for a chunk's own id (a chunk id lies in its own range). `Span` has `id`, `state`, `format`,
`dirty`, and `end` (the next chunk's id, `None` for the active chunk).

**Ranges.** Chunk *c* owns the ids from `c.id` up to the next chunk's id. The oldest chunk also
owns everything older; the active chunk everything newer, up to `grace` ahead of the clock. The
lower edge is exact. The upper edge can be overrun in two ways: rows inserted in the same
millisecond as the rotation that closed the chunk, and supplied ids ahead of the clock (at most
`grace`) inserted before it. Plans never depend on ranges (they use recorded bounds); routing,
`route`, `newest` and the archive policy allow for the overrun.

## Writing

Every write block commits on a clean exit and rolls back on an exception. Before it commits,
the rows it leaves must lie in the chunk's range (two primary-key probes); otherwise
`IdRangeError`, and nothing is written. Your SQL decides what is written: the library does not
check that you touched only the rows you meant.

### `hypersqlite.inserting(conn, table)` — context manager yielding `sqlite3.Connection`

The **active chunk**, inside `BEGIN IMMEDIATE`. If the policy says the active chunk is due, it
is rotated first. Insert any rows, with minted or supplied ids. Before the block commits:

1. A row whose id is more than `grace` ahead of the clock: `IdRangeError`, nothing written.
2. Rows whose id is older than the active chunk are routed by id. Each goes to the chunk whose
   range names it. If any of those chunks is archived, `ArchivedChunkError` is raised with
   `error.chunks` (the archived chunks) and `error.ids` (the rows), and nothing is written.
   Otherwise each target chunk takes its rows in its own transaction (the dirty cycle for a
   closing or sealed chunk: about 330 µs for a one-row block against 75 µs on the active chunk,
   measured on the prototype), then the active chunk commits without them.
3. A repeated id lands in the same chunk as the first and fails on that chunk's primary key
   (`sqlite3.IntegrityError`). Ids are unique across chunks this way, except within the
   millisecond of a rotation.

A block whose rows fall in several chunks is one transaction per chunk, not one in all: if the
active chunk's commit fails after routed rows were written, those stay written, and a retry
fails on their primary key.

### `hypersqlite.updating(conn, table, id)` — context manager yielding `sqlite3.Connection`

A write connection on the chunk that holds the row with this id. The library finds it from the
recorded bounds and a primary-key probe of each candidate (with ranges kept apart, that is the
live chunks and one sealed chunk). On the active chunk: `BEGIN IMMEDIATE`. On a closing or
sealed chunk: the dirty cycle (dirty + 1 in `index.db`, your writes, bounds copied back,
dirty - 1); plans keep a dirty chunk whatever its bounds.

Raises `KeyError` if no chunk holds the id, `ArchivedChunkError` if only an archived chunk can.

### `hypersqlite.route(conn, table, ids) -> dict[uuid.UUID, list[bytes]]`

Existing rows grouped by the chunk that holds them, oldest chunk first: chunk id to the keys
(16 bytes). Read-only. One `index.db` query gives the ranges; one primary-key probe per chunk
confirms each group (a row from a rotation's millisecond is looked for in the chunk before).
Raises `ArchivedChunkError` (with `chunks` and `ids`) if any id is in an archived chunk, or
`KeyError` if any is in none, before you write anything. Then write each group:

```python
for chunk_id, ids in hypersqlite.route(conn, 'task', task_ids).items():
    with hypersqlite.writing(conn, 'task', chunk_id) as chunk:
        chunk.executemany('UPDATE task SET status = ? WHERE id = ?', [('done', i) for i in ids])
```

Each group is its own transaction; a failure in the third leaves the first two written. A
chunk archived between `route` and `writing` raises `ArchivedChunkError` there.

### `hypersqlite.writing(conn, table, id)` — context manager yielding `sqlite3.Connection`

A write connection on the chunk whose range names `id` (a chunk id from `route`, or any row
id), under that chunk's write path: `BEGIN IMMEDIATE` on the active chunk, the dirty cycle on
a closing or sealed one. Raises `ArchivedChunkError` for an archived chunk. This is also how
to insert late rows into one known chunk directly.

### `hypersqlite.rewrite(conn, table, id)` — context manager yielding `sqlite3.Connection`

Change an **archived** chunk: the one whose range names `id` (a row's id, which need not
exist yet, or the chunk's id from `error.chunks`). The chunk is claimed (`ChunkBusyError` if
another rewrite holds it or it is not archived), all its rows are loaded from Parquet into a
private SQLite file, and you get a write connection to that file. On a clean exit a new Parquet
file replaces the old one and fresh bounds are recorded; on an error the old file stays. While
claimed, every plan keeps the chunk.

**Updating an archived chunk is possible through this call, and only through it. It rewrites
the whole chunk, so it is orders of magnitude slower than updating a SQLite chunk (the event
stream example: about 24 ms against 0.3 ms, on a chunk of about 3,300 small rows, and it grows
with the chunk). It is for rare corrections and late rows you decide to keep. It is no way to
treat active data: if rows still change, or still arrive late, set `archive_after` longer than
that.**

## Reading

### `hypersqlite.plan(conn, table, predicate=None, *, prune=None) -> Plan`

The chunks of `table` that may hold rows matching `predicate`, oldest first, chosen in SQL on
`index.db`: a chunk is kept if it is live (active or closing), dirty, or its recorded bounds
may match. A predicate on a column without stats prunes nothing. `prune=False` keeps every
chunk; `None` takes the connection's setting. The plan is a snapshot: a chunk sealed or
archived later still reads correctly (an archived chunk's old file stays for `grace`); a chunk
created later is not in it.

### `class Plan(Sequence[Chunk])`

`iter(plan)`, `len(plan)`, `plan[i]`, `reversed(plan)`; `plan.table`, `plan.predicate`,
`plan.considered` (chunks in the table). Chunks come in key order: every row of a chunk is
older than every row of a later chunk, except rows from the millisecond of a rotation (and ids
supplied ahead of the clock), so concatenating chunk results in plan order gives key order to
that precision.

### `class Chunk`

- `with chunk as c:` a read-only `sqlite3.Connection` with the chunk's rows under the table's
  usual name, `index.db` attached read-only as `idx`, and `ts(id)` registered. A SQLite chunk is
  opened in place; an archived chunk is loaded from Parquet into memory, only the rows the
  plan's predicate may match. The same SQL runs on either. Closed on leaving the block. Each
  `with` opens its own connection, so chunks may be read in threads; the opening itself (and
  the loading of an archived chunk) is one thread at a time, because of an engine gap.
- `chunk.where`, `chunk.params`: the plan's predicate as SQLite SQL on the rows, with `?`
  placeholders, to `AND` onto your `WHERE`. Column names are unqualified: when you join,
  filter in a subquery (`FROM (SELECT * FROM task WHERE {chunk.where}) AS t JOIN ...`).
  `TRUE` with no predicate.
- `chunk.id`, `chunk.state`: for diagnostics. Do not branch on them.

### `hypersqlite.explain(conn, table, predicate=None, *, prune=None) -> str`

What `plan` would do: the predicate, the pruning SQL and parameters, every chunk with its state,
format, dirty count and verdict, the `chunk.where` it hands out, and a reminder that the
tracking table (`SELECT * FROM task` on `conn`) shows the same chunks.

### `hypersqlite.newest(conn, table, n, fetch, predicate=None) -> list`

The `n` rows with the largest key, newest first. `fetch(c, chunk)` returns one chunk's newest
rows, key first, newest first (`... WHERE {chunk.where} ORDER BY id DESC LIMIT n`). Live and
dirty chunks are read first; then sealed and archived ones in order of their recorded key
maximum (read from the tracking table), stopping once that maximum is below the `n`-th key
found. Exact whatever the overrun at chunk edges; with routing by id it usually reads one or
two chunks.

## Operations

`table=None` means every hyper table; those return `{table: result}`.

| Function | Does | Returns |
|---|---|---|
| `tables(conn)` | Names of the hyper tables. | list |
| `rotate(conn, table)` | Close the active chunk now, whatever the policy. | new chunk id |
| `seal(conn, table=None)` | Seal every closing chunk whose grace has passed: bounds in one scan, triggers that keep them. | `{table: [ids]}` |
| `archive(conn, table=None)` | Convert to Parquet every clean sealed chunk whose whole range is older than `archive_after`; queue its SQLite file for deletion. A chunk written to meanwhile is skipped. | `{table: [ids]}` |
| `gc(conn)` | Delete queued files whose grace has passed. | paths |
| `drop_before(conn, table, when)` | Remove every row older than `when`: chunks wholly before it are unregistered and queued for deletion; rows are deleted from a chunk that straddles it (an archived one is rewritten). Rows inserted later with older ids are not refused: they go to the oldest chunk left. | `DropReport` (`dropped`, `trimmed`, `skipped`) |
| `rebuild(conn, table)` | Register chunk files the tracking table has lost, from the files' own metadata and bounds. Ranges follow from the chunk ids, so routing needs nothing else. | ids added |
| `check(conn, table=None, *, repair=False)` | Verify sealed chunks' recorded bounds against their rows; report orphan files, missing files, dirty chunks. See below. | `{table: CheckReport}` |
| `maintain(conn, *, lease='10m')` | One maintenance pass under a lease. See below. | `Maintenance`, or `None` if another holds the lease |
| `info(conn)` | Every hyper table: policy, chunks by state, dirty count, rows, bytes on disk, first id. | text |

**`maintain(conn)`** takes the lease `maintain` in `index.db` (returning `None` at once if
another maintainer holds it), then for every hyper table rotates the active chunk if its policy
is due though nothing was inserted (an idle hourly chunk), seals what is due, archives what is
due, and finally deletes queued files. The lease lasts `lease` if the process dies holding it.
`Maintenance` has `rotated`, `sealed`, `archived`, `removed`. **Nothing calls it for you.** Call
it from the scheduler the application already has; `db maintain` is this call. It never clears
a dirty count.

**`check(conn, repair=True)`** recomputes the bounds of every sealed chunk whose recorded bounds
are wrong or that is dirty, copies them into `index.db`, and **sets the dirty count of every
sealed and archived chunk to 0** (a closing chunk's count is reported, not cleared). It cannot
tell a crashed writer's count from a live writer's.
**Run it only when no writer is live anywhere** (stop the application's writers first). Run
while a writer is live, it can let a plan prune a chunk that holds matching rows: silent wrong
answers. A dirty chunk left alone costs speed, never correctness.

**Two archivers at once are not safe** (see cost.md): call `archive` only where `maintain`
is not running, or only through `maintain`.

## Errors

| Class | Raised when |
|---|---|
| `HyperError` | Base class. Also: a function called while `conn` has a transaction open; a write to `index.db` inside a chunk block. |
| `ArchivedChunkError` | A write aims at an archived chunk: `updating`, `writing`, `route`, or an `inserting` block with ids older than the active chunk that fall in one. Has `chunks` and `ids` when raised by routing. Use `rewrite`. |
| `ChunkBusyError` | `rewrite` cannot claim the chunk: another rewrite holds it, or it is not archived. |
| `IdRangeError` | An id is more than `grace` ahead of the clock, or a write block leaves a row outside its chunk's range (an updated key, a wrong chunk). |
| `KeyError` | No chunk holds the id given to `updating` or `route`; or not a hyper table. |
| `TypeError` | The connection was not made by `connect` or with `factory=Connection`. |
| `sqlite3.IntegrityError` | A repeated id (it lands in the chunk that already holds it), or any constraint of your schema. |
| `sqlite3.OperationalError` | A lock wait passed `timeout`, or your SQL is wrong. |
| `ValueError` | `make_hyper` refuses the table or its options; a predicate compares with `None`. |

## Processes

Several processes may open the same site and write at once: one active chunk file, serialized
by its lock (E4). Do not open a chunk file with DuckDB's `sqlite` extension in a process that
also uses this library (E2).

## The `db` commands (CmdKit v3)

`hypersqlite.commands` holds a command group and a mixin, built like CmdKit's `ConfigCommand`:
an application lists `DBCommand` among its commands, and the group takes its configuration,
environment prefix and data directory from the application above it.

### `class Database(Options, section='database')` — mixin

| Setting | Key / environment | Default | Meaning |
|---|---|---|---|
| `database_path` | `database.path` / `<PREFIX>_DATABASE_PATH` | `context.default.lib / 'db'` | the site directory |
| `database_timeout` | `database.timeout` / `<PREFIX>_DATABASE_TIMEOUT` | `30s` | lock wait limit |

`self.db` is a `hypersqlite.Connection`, opened on first use with `create=False` (a mistyped
path fails instead of making an empty site) and closed through the command's `exit_stack`. Mix
it into any command of the application that needs the site, and call the functions on it:
`hypersqlite.plan(self.db, 'task', ...)`. The `db` commands mix it in themselves, so the
settings are part of the application's configuration schema either way.

### `class DBCommand(ApplicationGroup)` — `name = 'db'`

| Command | Arguments and options | Calls | Exit |
|---|---|---|---|
| `db maintain` | `--lease TTL` (10m), `-v` | `maintain(conn)`; prints what it did when something was done (always with `-v`). If another maintainer holds the lease, does nothing. | 0 |
| `db rotate TABLE` | | `rotate(conn, TABLE)`; prints the new chunk id. | 0 |
| `db seal [TABLE...]` | | `seal(conn, table)` for each. | 0 |
| `db archive [TABLE...]` | | `archive(conn, table)` for each. | 0 |
| `db gc` | | `gc(conn)`. | 0 |
| `db check [TABLE...]` | `--repair`, `--yes` | `check(conn, table, repair=...)`; prints bad bounds, orphans, missing, dirty, repaired. `--repair` without `--yes` (the operator's word that no writer is running) is refused. | 1 if a problem remains, 2 for `--repair` without `--yes` |
| `db drop TABLE --before TIME` | `--yes` | `drop_before(conn, TABLE, TIME)`. `TIME` is CmdKit's `DateTime` (local time unless a zone is given). Without `--yes`, refuses. | 2 without `--yes` |
| `db rebuild TABLE` | | `rebuild(conn, TABLE)`. | 0 |
| `db info` | | `info(conn)`. | 0 |

Every command has CmdKit's `-h` and `--manual`. A name that is not a hyper table is a usage
error (exit 2). Library errors reach CmdKit's error handling; a real package would map
`HyperError` to `ExitStatus.FAILURE` and a lock timeout to `ExitStatus.TEMPORARY` in
`exceptions`.

Cron is one scheduler among others for `db maintain`:

```
*/5 * * * *  th db maintain
```
