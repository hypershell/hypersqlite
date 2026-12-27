# Reference

Every public name, with its signature, what it does and what it raises. The [guide](guide.md)
explains the model. Everything below is importable from `hypersqlite`. The engine beneath has
its own [reference](engine-reference.md).

## Models

```python
class Host(Table):  # an ordinary table, in index.db
    name: Key[str]
    rack: Col[str]


class Task(Hyper, rotate='@hourly', grace='0s'):
    owner: Stat[str]
    status: Stat[str, Indexed]
    host: Ref[Host | None] = NULL
    exit_code: Col[int | None] = NULL
    duration: Col[float | None] = NULL
    args: Col[str] = default('')
```

A model is a `msgspec.Struct` subclass: the table (a STRICT `CREATE TABLE`), the row a query
returns and the type a service encodes. Fields are keyword-only on every model.

`Table` is an ordinary table and needs one `Key[...]` column. `Hyper` is a hyper table: its key is
`id: Key[UUID] = MINT`, declared by the base. Column types are `str`, `int`, `float`, `bool`,
`bytes`, `UUID` and `datetime`, each optionally `| None`. A `datetime` is stored as ISO text,
in UTC when the value is aware, so the text orders as the instants do, and conditions bind
their values the same way. A `bool` is stored as INTEGER 0 or 1 and read back as `False` or
`True` on every route.

| Class keyword | Meaning |
|---|---|
| `table='name'` | the table name (default: the class name, lower case) |
| `rotate='@hourly'` or `rotate='64M'` | a schedule or a size (required on a `Hyper`) |
| `grace='60s'` | how long a closing chunk waits before it seals |
| `columnar_after='2h'` | build a Parquet replica once a chunk's newest row is this old |
| `offload_after='90d'` or `'24 chunks'` | which sealed chunks `db.offload` may leave only in the backup target: those whose newest row is this old, or all but the newest 24. Needs `columnar_after`, and an age must be longer than it |
| `id_tolerance='5m'` | how far from now an id given to the engine's `table.insert` or `table.batch()` may lie; the typed `insert` always mints a hyper row's id |
| `map_rotate='64M'` | the rotation of the maps of the model's `Mapped` columns (a `Hyper` only; default `64M`) |

msgspec's own class keywords (`frozen=`, `rename=`, ...) pass through. A table name starting
`_map_` is the library's, and refused.

A `Mapped` column's map is made with its table, in the same transaction, and kept by
`db.maintain()`: after a chunk seals, the next pass records the chunk's distinct values in the
map, synced to disk, then marks the chunk. A read of rows (`first`, `all`, `newest`) whose
condition holds the column `==` one value or `isin` a list of them, alone or under `&`, from the
store or a role with no row scope on the model, reads the chunks the map names and every chunk it
cannot vouch for: the active, closing and dirty chunks, and the sealed ones not marked since their
last write. Each map chunk is asked once for the whole list. It gives the same rows, in the same
order, as the read without the map. Every other query reads as without it: `~col.isin(...)`, `|`
of equalities, `== None`, and a condition holding more than 10,000 values in all (fewer where
SQLite binds fewer than 32,766 in one statement), which reads as without the map so that SQLite's
limits refuse it, or not, as they would there. An empty list asks no map chunk,
and a list holding `None` is a `TypeError` when built. Of two items the map could take (two
`Mapped` columns, or `==` and `isin` on one), it takes the one with fewer distinct values, the
first on a tie. A table made without a map gains none when its model gains `Mapped`, and keeps its
map when its model loses it ([guide](guide.md#versions-under-a-stable-id-mapped)).

### Markers

| Marker | Column | To a checker, on the class / on a row |
|---|---|---|
| `Key[T]` | the primary key | `KeyColumn[T]` on a `Hyper`, else `Column[T]` / `T` |
| `Stat[T]` | bounds (min, max, NULL count) per sealed chunk: prunes | `Column[T]` / `T` |
| `Indexed[T]` | an index in every chunk, no bounds | `Column[T]` / `T` |
| `Stat[T, Indexed]` | both | `Column[T]` / `T` |
| `Mapped[T]` | on a `Hyper`: an index in every chunk, and a map of the sealed chunks that hold each value, so a read of rows by one value, or a list of them, reads only those (below). `T` is `UUID`, `str`, `int` or `bytes`, optionally `\| None`; not the key | `Column[T]` / `T` |
| `Stat[T, Mapped]`, `Col[T, Mapped]` | `Mapped`, as a flag | `Column[T]` / `T` |
| `Col[T]` | a column a query may name | `Column[T]` / `T` |
| `Ref[M]`, `Ref[M \| None]` | holds a key of the ordinary table `M`; what `join(M)` follows. No `REFERENCES` is emitted: a delete leaves the rows that point to it | `Column[Any]` / `Any` |
| none (`note: str`) | stored and decoded; a column at run time only | `str` / `str` |

### Defaults

| Default | Use |
|---|---|
| `= MINT` | a key the library mints on insert (the nil UUID, typed Any) |
| `= NULL` | a nullable marked column (None, typed Any) |
| `= default(x)` | any other default of a marked column (`x`, typed Any) |
| `= x` | an unmarked column |

## Conditions

`Task.status` is a `Column[str]`. Comparing it builds a `Where`:

| Form | Condition |
|---|---|
| `col == v`, `!=`, `<`, `<=`, `>`, `>=` | `v` must be a `T`: checked by the checker and when built (NaN, a bool for an int and an int for a bool are refused) |
| `col == None`, `col != None`, `col.is_null()`, `col.not_null()` | NULL tests |
| `col.between(lo, hi)`, `col.isin(values)` | `lo <= col <= hi`; `col IN (...)` |
| `col.startswith(prefix)` | text columns only: `prefix <= col < after(prefix)`, where `after` advances the last character by one code point (past the surrogates; a last U+10FFFF is dropped and the one before advanced; none past U+10FFFF alone). `''` is `col IS NOT NULL` |
| `a & b`, `a \| b`, `~a` | and, or, not. `a and b` raises TypeError |
| `Task.id.since(ago)`, `Task.id.window(start, end)` | a time window on a `Hyper` key: CmdKit lengths (`'2h'`), `timedelta` or `datetime`, resolved against the store's clock when the query is planned |

**The longest list.** SQLite binds a limited number of values in one statement: 32,766 from
version 3.32, 999 before. A read binds each value of a list once on the rows, and on the key or a
`Stat` column twice more, to search `index.db` by each chunk's bounds. So a read with no other
condition takes a list of up to 32,766 values on another column, and up to 16,381 on the key or a
`Stat` column (497 where SQLite binds 999); a longer one raises `sqlite3.OperationalError` ("too
many SQL variables"), with a map or without. Whatever else the read binds counts too: another
condition, a page's cursor or a store's scope leaves room for a list a little shorter. A read
that goes to DuckDB binds the list there and takes a longer one. Read a longer list in parts
([guide](guide.md#what-is-current-a-head-pointer-and-a-parent-column)). SQLite's time to plan
that search grows with the square of the list: about 0.02 s for 1,000 values on the key and
4.6 s for 16,000 on a laptop, so parts of a few thousand read sooner.

`col.to(v)` is an assignment for `set` (typed). `col.asc()`, `col.desc()` are orders; a bare
column orders ascending.

## Aggregates

| Function | Result | Runs |
|---|---|---|
| `count()`, `count(col)` | `int` | per chunk, then summed |
| `sum(col)` | the column's type, or None | per chunk, then summed (`math.fsum` for REAL); an integer overflow in a chunk reruns the query in DuckDB |
| `avg(col)` | `float \| None` | per chunk as a sum and a count |
| `min(col)`, `max(col)` | the column's type | per chunk, then reduced |
| `median(col)`, `count_distinct(col)`, `quantile(col, q)` | `float \| None`, `int` | the whole query in DuckDB over replicas |

## Queries

`Model.where(cond)` starts a `Query[Model]`; `Model.where()` is every row; `Model.newest(n)` is
short for `Model.where().newest(n)`. Each method returns a new query.

| Method | Effect |
|---|---|
| `.where(cond)` | and a condition (on the model's columns, or the joined table's) |
| `.order(*orders)` | order; the key is appended, so a limit keeps the same rows on every route |
| `.limit(n)` | the first n |
| `.newest(n)`, `.oldest(n)` | by key, newest first or oldest first: on a `Hyper`, the last or first rows committed (below) |
| `.page(Page(after=key, size=50))` | the rows older than `after`, newest first (a uuid7 cursor) |

**Keys in commit order.** A `Hyper` key the library mints is a uuid7 at the store's clock, and
within a table it is also in commit order, for every process and thread that writes it: once a
read returns key K, no row of the table commits later with a key at or below K. A reader that
asks `Model.where(Model.id > cursor).oldest(n)` and moves its cursor to the last key it got sees
every row once, across rotations. When the clock is behind the newest key, the new key is the
next one above it, so a key may name a time a little after its row was written; such a key is
the library's own, and is never refused for lying beyond `id_tolerance`. The promise
covers `insert`, `insert_many`, the awaitable store, a role's store and `new_id()` in the
engine's `table.batch()`; a key given to the engine (`table.insert` with an id, or raw SQL in a
batch) is checked against `id_tolerance` only, and may fall below the newest.

**A read after a key.** A read ordered by the key, with a limit, a bound on the key at the end
it starts from (`id > cursor` for `oldest`, `id < cursor` for `newest` and `page`) and another
condition, walks the key's own index in each chunk where fewer than 4,096 rows lie past the
bound, and leaves the choice of index to SQLite in the others. A cursor's poll with an equality
on an indexed column then costs what it costs without the equality, where SQLite alone would
read and sort every row of that value in the chunk; a read the column's index serves better (a
rare value, many rows past the cursor) keeps the column's index. The rows are the same either
way. `explain()` says so on the schedule's line ("the key walked where under 4,096 rows pass its
bound"), and E38 has the figures.
| `.join(Host)` | an inner join through the model's `Ref[Host]` (one join, to an ordinary table) |
| `.group(*cols)` | group by |
| `.agg(name=aggregate, ...)` | aggregates: a `Query[dict[str, Any]]`; a group, `min` or `max` of a `UUID` or `datetime` column comes back as that type on every route |
| `.into(Row)` | rows as `Row`, a Struct whose names and types match what the query yields: a `Query[Row]`; TypeError if they do not |

## Store

```python
Store(
    path,
    *models,
    clock=None,
    workers=4,
    parallel_rows=10_000,
    duck_rows=250_000,
    duck_rows_per_chunk=0,
    connections=64,
    scoped_duck_rows=None,
    roles=None,
    busy_timeout=30.0,
    test_mode=None,
    maps=True,
    exclusive=False,
    credentials=None,
    max_remote_chunks=None,
    extension_directory=None,
)
```

Opens (or creates) the site at `path` and creates what is missing for each model: the table,
the hyper policy, the stats and the indexes. `clock` (a callable returning an aware datetime)
replaces the wall clock for rotation, ids and windows. `workers` is the most threads a query
uses: the pool for partial aggregates, which runs when a plan keeps two or more chunks averaging
`parallel_rows` rows, and DuckDB's own threads. A distributive aggregate reads the sealed
chunks it keeps that have fresh replicas in DuckDB when their rows exceed `duck_rows +
duck_rows_per_chunk × those chunks`, as one statement of partials, and every other chunk as
SQLite partials (a split plan); with no other chunk, the whole query runs in DuckDB. For a role
whose scope reads a column other than the key, the rule is applied to the chunks of the query's
time window instead ([server.md](server.md)); each part still reads only the chunks the plan keeps.
A condition with no exact DuckDB form keeps every chunk on SQLite. `duck_rows=None` turns that
off. `connections` bounds the read connections each thread keeps. `scoped_duck_rows` lets a scoped store's `duck()` run, copying at
most that many rows (None: a scoped store refuses the hatch). `roles` are the application's
roles, for `as_role`. `busy_timeout` is how long, in seconds, to wait for a lock another process
holds. `test_mode` (default: `HYPERSQLITE_TEST_MODE`) turns pruning off, maps included.
`maps=False` reads every query without the maps of `Mapped` columns, which maintenance still
keeps: the same rows, in the same order. `db.maps` is the same switch on an open store.
`exclusive=True` holds the store for this process alone, from open to close: another process
that opens it, either way, gets a `HyperError` at once that names the holder, and one that holds
it refuses to open a store another process has open. Threads, the awaitable store,
maintenance, replicas and backups work as before. A process opens a store in one mode only
([guide](guide.md#a-store-one-process-holds)). `credentials` is a function that returns the
`(access key, secret key)` offloaded chunks in an S3 target are read with, called when one is
first read (default: `HYPERSQLITE_S3_ACCESS_KEY` and `HYPERSQLITE_S3_SECRET_KEY`); a key that can
only read is enough, and best. `max_remote_chunks` refuses, with `OffloadError`, a query that would
read more offloaded chunks than that (None: no limit). `extension_directory` is where DuckDB finds
its `sqlite` and `httpfs` extensions (default: `HYPERSQLITE_DUCKDB_EXTENSIONS`).

| Call | Returns |
|---|---|
| `db.get(Model, key)` | the row, or None |
| `db.all(query, engine=None)` | `list[R]`; `engine='duckdb'` forces the DuckDB route, `'sqlite'` refuses a whole-query aggregate |
| `db.first(query)` | `R \| None`; reading stops at the first row |
| `db.plan(query)` | a `Planned`: `route` (`sqlite`, `duckdb` or `split`), `schedule`, `fragments` (the SQLite chunks), `duck_chunks` (a split's fresh replicas), `predicate`, `routed` (why it went to DuckDB), `explain()` |
| `db.explain(query)` | the route, the schedule, the predicate and the chunks kept |
| `db.insert(row)`, `db.insert(Model, data)` | one row: the row back, a MINT key minted; `data` is a mapping or a Struct, and a column left out takes the scope's equality, else the model's default. A sequence is a TypeError that names `insert_many`. A hyper row's id is always minted: a row that gives one is a TypeError, and nothing is written |
| `db.insert_many(rows)`, `db.insert_many(Model, [data, ...])` | rows of one model in one transaction: the rows back in order, MINT keys minted; an empty sequence returns `[]`. A batch with one hyper row that gives its id is refused whole |
| `db.insert_many(rows, unless=Model.col)` | on a `Hyper`: only the rows whose value of `col` no row of the table holds, in any chunk, and the first of those a call gives twice; the rows written come back, in order, keys minted. `col` is the model's, `Stat` and `Indexed`, not the key and never `None`; any other is a TypeError when the call is made, before anything is read. A scoped store raises ScopeError. Two processes writing the same value at once write it once |
| `db.set(Model, key, *assigns, **values)` | the updated row, or None when no row has the key |
| `db.set_many(Model, {key: values, ...})` | a `WriteReport`; `values` is a mapping or a list of `.to()` assignments. Every row is checked and every key found before the first write; one transaction on an ordinary table, one per chunk on a hyper table, in order, stopping at the first failure |
| `db.set_where(query, *assigns, **values)` | a `WriteReport`: one transaction per chunk with a row to set, in order (a chunk with none is not touched); stops at the first failure |
| `db.delete(Model, key)` | True when a row went, False when no row has the key (or its chunk was dropped by `drop_before` while the call ran, as `set` answers None) |
| `db.delete_many(Model, keys)` | a `WriteReport`, as `set_many` |
| `db.delete_where(query, *, all=False)` | a `WriteReport`: the rows a plain `where()` query matches, one transaction per chunk, in order; a chunk with no match is not touched. No condition needs `all=True` |
| `db.transaction()` | a block over ordinary tables, `with db.transaction() as tx:` (below) |
| `db.scoped(*conditions)` | the same store, narrowed: each condition (one model's columns) ANDed into reads of its model and checked on writes |
| `db.duck(t'...', into=None)` | DuckDB SQL as a t-string (below): tuples, or `into` Structs |
| `db.aio` | the same store, awaitable (`hypersqlite.aio.Store`) |
| `db.as_role(name, who)` | a `RoleStore`: the store as role `name` sees it for identity `who` ([server.md](server.md)); ScopeError for an unknown role |
| `db.members` | the membership table: `add(iss, sub, role)`, `drop(iss, sub, role=None)`, `of(iss, sub)`, `all()` |
| `db.maintain(keep_lease=False)` | one maintenance pass (None: another process holds the lease): what it did, by table, with a map named by its table and column, `'task (map of thing)'`, as `db maintain` and `db check` name it |
| `db.set_auto_maintain(on, *, every=None)` | the store's automatic maintenance on (the default) or off, for every process that opens it, and the least time between passes (default 60 s); a scoped store raises ScopeError ([engine guide](engine-guide.md#maintenance)) |
| `db.auto_maintain()` | a dict: `on`, `every`, `due` (the next pass), `error` (the last pass's), `off_here` (why this process starts none) and `running` |
| `db.backup(target, *, replicas=True)` | one backup to a directory (by its path) or a `hypersqlite.backup.Target`: a `BackupReport`, or None while another backup runs; a scoped store raises ScopeError ([guide](guide.md#backup-and-restore), [engine reference](engine-reference.md#backup-hypersqlitebackup)) |
| `db.offload(target, model=None)` | leaves the sealed chunks past their `offload_after` (of one model, or all) only in `target`, each once the store's last backup there is proven to hold it: an `OffloadReport` (`backup`, `offloaded` as `(table, chunk)`, `skipped` as `Skipped(table, chunk, why)`, `queued`, `bytes` to be freed here), or None while a backup runs. `OffloadError` if the store's offloaded chunks are in another target, or this one cannot be read; `ValueError` for a model with no `offload_after`; a scoped store raises ScopeError ([guide](guide.md#offload-old-chunks-only-in-the-backup-target)) |
| `db.restore_chunk(model, chunk, target=None)` | brings one offloaded chunk's file back, checked, to be read and written here: True once it is local (also if it was), None while a backup runs. `target` reads it with that target's keys, not the store's own. `KeyError` for no such chunk, `OffloadError` if the target cannot give it whole; a scoped store raises ScopeError |
| `db.retarget(target, *, full=False)` | records where the target that holds the offloaded chunks is now, once every one's objects are found there at their sizes, or with `full=True` downloaded and their content checked: a `RetargetReport` (`target` in words, `chunks`, `full`, `backup`: whether the last backup is there too), or None while a backup runs. Copies and deletes nothing; `OffloadError`, and nothing changed, if any object is not there or not whole; a scoped store raises ScopeError |
| `db.create(Model)` | create a model's table if missing |
| `db.close()` | close the pool, every read connection and the engine; also `with Store(...) as db` |

`WriteReport` has `rows` (changed or deleted), `chunks` (committed, in order), `failed`
(`{chunk: error}`), `missing` (the keys given that had no row, or whose row the scope hides)
and `complete` (nothing failed). A delete in a sealed chunk recounts its rows and leaves its
replica stale until maintenance rebuilds it; an open chunk's count is read live, and recorded
when it seals.

`RoleReport` is what a role with a row scope on the model (its own, or the scoped store's it was
made from) gets from `set_many`, `set_where`,
`delete_many` and `delete_where` instead: `rows`, `missing` and `complete` as above, and
`failed` as `{position: error type}`, the position counted from 0 in the order the writes
commit (on an ordinary table, 0). It has no chunk ids and no error text. The store, a scoped
store and a role with no row scope on the model, from an unscoped store, get `WriteReport`.

### Transactions

| In a block `tx` | Does |
|---|---|
| open | takes index.db's write lock (`BEGIN IMMEDIATE`); others wait up to `busy_timeout` |
| a clean exit | commits |
| any exception | rolls back and re-raises |
| a call that fails | undoes only itself (a savepoint); the block goes on if the error is caught |
| an error after which SQLite ends the whole transaction (a trigger's `RAISE(ROLLBACK)`, a full disk) | the call's own error rises; the block is lost: every later call, and a clean exit, raises `TransactionError`, and nothing in it lands |
| reads of ordinary tables | in the block, seeing its own writes |
| reads of hyper tables | outside it, on committed data |
| a write to a hyper table | `TransactionError`, nothing written |
| a read that needs DuckDB, or joins a hyper table to an ordinary one | `TransactionError` |
| `transaction()` inside a block | `TransactionError`: blocks do not nest |
| through the store itself, from the same thread or task: a write, `members.add`/`drop`, `create`, a read that needs DuckDB, `duck`, `maintain`, `close` | `TransactionError`, at once (it would wait on the block's own lock) |
| a task or thread started inside the block | not the holder: it waits for the lock as any other |
| `duck`, `maintain`, `close`, `aio`, `members`, `create` on `tx` | `TransactionError` |
| any call after the block ends | `TransactionError` |

The scoped store, the role store and the awaitable store open the same block. The awaitable
one (`async with db.transaction() as tx`) holds one connection from open to close, and its
calls take turns on it. A cancel while it waits for the lock rolls back the block that opens
later; a cancel while it commits lets the commit finish, and the `CancelledError` carries a
note that it committed.

### Planner

| Query | Per chunk (SQLite) | Combine | Schedule |
|---|---|---|---|
| rows | same SQL | concatenate | calling thread, in order; a limit stops early |
| rows, ordered | same SQL, ORDER BY | k-way merge | calling thread |
| newest(n) | top n by key | first n by key | calling thread, newest first, stops early |
| rows by a `Mapped` column `==` one value or `isin` a list | as above, on the chunks the map names and those it cannot vouch for | as above | as above; newest N stops before a map chunk that can name nothing newer |
| get(key) | point lookup | first hit | calling thread, newest chunk first |
| count, sum, min, max, avg | partials | reduce | the pool for 2+ chunks averaging `parallel_rows`, else the calling thread; past the routing rule, the fresh replicas as one DuckDB statement of partials first (a split), or the whole query in DuckDB when every chunk is fresh |
| group | partial groups | merge by group | as above |
| join to an ordinary table | join, `index.db` attached | concatenate | calling thread |
| median, count_distinct, quantile | none | none | the whole query in DuckDB |

DuckDB runs with `workers` threads, on the planner's route as everywhere else.

### Scope

| On a scoped store | Does |
|---|---|
| reads, `get` | the scope ANDed in, and on SQLite read through the scope's guarded view; a hidden row is missing (None) |
| a join to a scoped model | ScopeError |
| `insert(row)` | a scope equality on a column left at its default is stamped; a row outside the scope raises ScopeError |
| `insert(Model, data)` | a column left out takes the scope's equality on it; left out under any other scope, ScopeError |
| `set` | None for a hidden row; ScopeError, nothing changed, when the row would leave the scope |
| `set_where` | rows in scope only; ScopeError when it sets a column the scope reads |
| `set_many` | a hidden key is in `missing`; ScopeError when it sets a column the scope reads |
| `delete`, `delete_many`, `delete_where` | rows in scope only: a hidden key is False, or in `missing` |
| `transaction()` | a block on the scoped store |
| `duck()` | ScopeError unless the store has `scoped_duck_rows`, and when the scoped rows exceed it |

**The guard.** On a scoped store (and a role's), every SQLite connection a read of a scoped model
uses carries a TEMP view named like the table, `SELECT * FROM main.<table> WHERE <scope>`, and
an authorizer. The scope's values never enter the SQL text: the view reads them through a
function over values held in Python, so a quote, a NUL byte or a long value in a caller's
identity reads back exactly; text that is not valid UTF-8 has no SQLite value, and the read
raises (E39). The library sets the view before every read on the connection, and a connection
under a scope is never used by a read without one. The authorizer allows a statement to:

- read the table in `main` only through the library's own view of the scope, and read the
  views. SQLite tells the authorizer the innermost view or CTE a read comes through, and a CTE
  can take any name a statement writes, so the scope's view takes a name made at random once
  per process, which no statement on the connection can read; the table's bare name is a view
  over it;
- read a table in `idx` (or `main`, for an ordinary model) only when the read's join names it;
- select, call a function other than `load_extension`, and recurse.

It refuses the rest: `main.<table>` by any spelling, in a subquery, a CTE, a join or a count;
making or dropping a view, a trigger or a table; `ATTACH` and `DETACH`; every `PRAGMA` and
pragma function; the chunk's `_meta`, SQLite's schema and statistics tables, `dbstat`,
`sqlite_dbpage` and table-valued functions such as `json_each`; transactions; `VACUUM`,
`ANALYZE` and `REINDEX`. If setting the view fails, the connection holds no view and the guard
refuses every read of the table until the next read sets it. A key walk (above) reads under a
scope through a second view of the same rows that walks the key's index. The few statements
the library runs past the guard (making the views, and a key walk's count of the rows past its
bound) carry the same random mark in their text: Python keeps prepared statements by their text
and runs a kept one without asking the authorizer again, so no other SQL can replay them.

What it does not cover: DuckDB has no authorizer. A read the planner routes to DuckDB carries the
scope in its SQL, and the hatch copies a scoped store's rows before its SQL runs (below). No
SQLite read of a scoped store takes SQL from the application, so the guard is a backstop
against a read path that forgets the scope, and against SQL run on a guarded connection
itself. Writes (`set`, `set_where`, `delete`) use the table in their own transaction, as before,
and keep the scope in their statements; inside a block, reads of ordinary tables run on the
block's write connection, with the scope in their SQL and no guard. A role's budget counts the
rows a query would read before the scope is applied, so a refusal tells a caller a little about
rows it cannot see. A process that holds the store can open its files and read anything: the
guard holds the library's own connections, not the files.

### The hatch

`db.duck(template, *, into=None)` takes a t-string of DuckDB SQL:

| Interpolated | Becomes |
|---|---|
| a model, or a `where()` query | a relation holding exactly its rows, pruned, with the scope applied |
| a column | its quoted name |
| a t-string | part of the SQL |
| any other value | a bound parameter |

A plain `str`, a conversion (`{x!r}`) or a format spec is refused, as is a query with an order,
a limit, a join or an aggregate (shape the rows in the SQL). `into` must name exactly the
result's columns. On a scoped store the rows are copied into temporary tables and DuckDB's file
access and configuration are locked.

### Awaiting

`hypersqlite.aio.Store(path, *models, **options)`, or `Store(sync_store)`, or `db.aio`: the same
methods, awaited (`scoped` returns an awaitable store at once; `transaction()` is `async
with`). `sync` is the store beneath.
`async with` closes it.

### Roles

`Roles(default=None, **roles)` names the application's roles. `Role(models, budget=Budget())`
maps each model to a `See(columns=None, where=None, update=(), insert=(), delete=False)`. `Budget(chunks=None,
rows=None, bytes=None)` bounds a query's kept chunks, rows and bytes; for a role whose scope reads
a column other than the key they are counted on the query's time window, the bounds on the key
widened to whole milliseconds, and for a scope on the key alone a chunk the scope cuts is
counted by its bounds on the key alone. For either, a chunk under a write is counted by the
bounds on the key it recorded. An aggregate's route follows the same count. `bytes=` counts a
hyper table's chunk files; an ordinary table counts one chunk, its rows, and no bytes. `Who(iss, sub, claims={})` is a verified
identity. A `RoleStore` has `all`, `first`, `get`, `plan`, `explain`, `insert`, `insert_many`,
`set`, `set_many`, `set_where`, `delete`, `delete_many`, `delete_where`, `transaction()`, `schema()`, `see(Model)`, `readable(Model)` and `row_type(Model)` (the role's
projection Struct). For a role with a row scope, `plan()` returns a `RolePlan` (in `hypersqlite.roles`):
`query`, `operator`, `predicate`, `chunks` (how many its budget counts), `windowed`, `run()` and
`explain()`, with no chunk ids, files, bounds, route, or count of rows or bytes; its bulk writes
return a `RoleReport` (above). What a role can and cannot learn is in [server.md](server.md). `hypersqlite.server` holds `router`, `Server`, `Auth`, `sign`, `make_key` and
the handler markers. All of it is in [server.md](server.md).

## Errors

| Error | When |
|---|---|
| `TypeError` | a value of the wrong type, an `into` that does not fit, `and` between conditions, a write to a key, an id given for a hyper row, a column the model lacks |
| `ValueError` | a negative limit, a quantile outside 0..1, a whole-query aggregate forced onto SQLite |
| `ScopeError` | a write that would leave a row outside a scoped store's scope; a scoped hatch without `scoped_duck_rows`, or past it; a join to a scoped model; a hidden column, a model or write a role does not have (a `HyperError` and a `PermissionError`) |
| `TransactionError` | a hyper write, a DuckDB read or a nested block inside `transaction()`; through the store, from the thread or task holding a block, anything that would wait on its lock; a call on a block that has ended or that SQLite ended (a `HyperError`) |
| `BudgetError` | a query that keeps more chunks, rows or bytes than its role's budget, refused before it runs (a `ScopeError`); for a role with a row scope on the model it names the budget and its limit, not the count |
| `FormatError` | a write to a store whose format is newer than this release writes (it still reads it); an open of one a reader must know a newer format to read. The message names both formats and the release that wrote the store: upgrade to it (a `HyperError`) |
| `OffloadError` | a read that needs an offloaded chunk and cannot reach it (the target, its keys or DuckDB's `httpfs`, which the message names), a write to a row in one, a query past `max_remote_chunks`, or an `offload`, `restore_chunk` or `retarget` that cannot go on (a `HyperError`) |
| `HyperError`, `IdRangeError`, `NotExactError`, `PlanMismatchError` | from the engine: see its [reference](engine-reference.md) |
