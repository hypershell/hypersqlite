# HyperSQLite user guide

This guide explains how HyperSQLite stores rows, then how to declare models, write, read and look
after a store. The [reference](reference.md) lists every name. [layout.md](layout.md) describes the
files on disk. The engine beneath the typed surface has its own [guide](engine-guide.md).

## The model

A **store** is a directory. Its `index.db` is an ordinary SQLite database, which holds your
ordinary tables and the library's own records. A **hyper** table keeps its rows in chunk files
instead: each chunk is a SQLite database in a folder named after the table, named by a UUIDv7. A
hyper table's key is a uuid7 `id` the library mints, so keys sort by time and every chunk holds a
stretch of time.

One chunk is **active** and takes the inserts. It **rotates** by schedule (`'@hourly'`) or by size
(`'64M'`): it becomes **closing**, and after a grace period **sealed**. A sealed chunk's bounds
(the minimum, maximum and NULL count of each column you mark `Stat`) are recorded in `index.db`,
so a query reads only the chunks that can hold a match. Sealed chunks can also get a Parquet
**replica**, which DuckDB reads for the aggregates SQLite cannot split per chunk. The SQLite chunk
stays the source of truth.

You never write SQL for this. A **model**, a `msgspec.Struct` subclass, is the table, the row a
query returns and the type you send over the wire. Queries are built from its typed columns, and
the planner decides which chunks to read, what to run on each, how to combine the parts, and when
the whole query goes to DuckDB instead.

## Models

```python
from hypersqlite import NULL, Col, Hyper, Indexed, Key, Ref, Stat, Store, Table, default


class Host(Table):  # ordinary: lives in index.db
    name: Key[str]
    rack: Col[str]


class Task(Hyper, rotate='@hourly', grace='60s'):  # hyper: chunked by its uuid7 key `id`
    owner: Stat[str]  # bounds per chunk: conditions on it prune chunks
    status: Stat[str, Indexed]  # bounds, and an index in every chunk
    host: Ref[Host | None] = NULL  # holds a Host key; what a join follows
    exit_code: Col[int | None] = NULL
    duration: Col[float | None] = NULL
    args: Col[str] = default('')


db = Store('data/site', Host, Task)  # creates what is missing: STRICT tables, the hyper policy
```

Mark every column a query names. `Task.status` is then, to pyright and mypy, a `Column[str]`
on the class and a `str` on a row, so a wrong name or a wrong type in a query is caught before
it runs (E13). An unmarked field (`note: str`) is stored and decoded all the same, but a checker
sees a `str` on the class, not a column.

Defaults: `= NULL` for a nullable marked column, `= default(x)` for any other value, and `=
MINT` for a key the library mints (a `Hyper` declares `id: Key[UUID] = MINT` for you). A checker
refuses `= None` or `= ''` on a marked field, which is why the three helpers exist.

Class keywords carry the hyper policy in CmdKit's string forms: `rotate=` (a schedule or a
size), `grace=` (how long a closing chunk waits before it seals), `columnar_after=` (build a
replica once a chunk's newest row is this old), `offload_after=` (which sealed chunks
`db.offload` may leave [only in the backup target](#offload-old-chunks-only-in-the-backup-target))
and `id_tolerance=` (how far from now an id given to the engine's `table.insert` or
`table.batch()` may be). `table=` names the table
(default: the class name, lower case).

A hyper table's `id` is always minted. `insert` and `insert_many` refuse a row that gives one,
with `TypeError`, before anything is written: a key is unique only within its chunk, so an id
given twice could land twice. The engine below still takes an id within `id_tolerance` of now.

**Keys are in commit order.** A minted key is a uuid7 at the store's clock, taken inside the
write's lock on the active chunk, above the newest key the table holds. So within a table, for
every process and thread that writes it, a row committed later has a greater key: `newest(n)` is
the last n rows written, and a reader that follows a cursor sees every row once.

```python
rows = db.all(Task.where(Task.id > cursor).oldest(1000))  # what came after the last one read
cursor = rows[-1].id if rows else cursor
```

A cursor with another condition, `(Task.id > cursor) & (Task.queue == 'gpu')` on an indexed
column, reads only the rows past the cursor while few lie there, so a reader that polls an idle
table pays what it pays without the condition ([reference](reference.md#queries)).

A rotation carries the order over: a new chunk's keys start above the old chunk's newest. When
the clock is behind that key (stepped back, or a host's clock behind another's), the new key is
the next one above it, so a key may name a time a little after its row was written, however far
behind the clock is. A key given
to the engine directly is checked against `id_tolerance` alone, and is outside the order.

Column types are `str`, `int`, `float`, `bool`, `bytes`, `UUID` and `datetime`, each optionally
`| None` ([reference](reference.md#models)).

## Writing

| | One row | Many, handed over | Many, by condition |
|---|---|---|---|
| insert | `insert(row)` | `insert_many(rows)` | |
| set | `set(Model, key, ...)` | `set_many(Model, {key: values})` | `set_where(query, ...)` |
| delete | `delete(Model, key)` | `delete_many(Model, keys)` | `delete_where(query)` |

```python
task = db.insert(Task(owner='ada', status='queued'))  # the row back, its id minted
batch = db.insert_many([Task(owner='ada', status='queued') for _ in range(100)])  # one transaction
db.set(Task, task.id, status='completed', exit_code=0)  # the updated row, or None
db.set(Task, task.id, Task.status.to('completed'))  # the same, checked by the checker
db.set_many(Task, {a: {'status': 'completed'}, b: [Task.status.to('failed')]})
db.set_where(Task.where(Task.status == 'running'), status='lost')
db.delete(Task, task.id)  # True when a row went
db.delete_many(Task, keys)
db.delete_where(Task.where(Task.status == 'lost'))
```

Inserts go to the active chunk. `set` and `delete` find the row's chunk by key: a lookup that
stays flat as chunks grow (E20). A row whose chunk `drop_before` removes while the call runs
counts as no row: `delete` answers False, as `set` answers None. A write to a sealed chunk runs
the engine's update cycle, so plans keep that chunk until the write is done and its bounds are
copied back. A delete there also recounts the chunk's rows, and leaves its replica stale until maintenance rebuilds it. The
store never reads a stale replica, so a deleted row never comes back through one (the engine's
`duckdb(live=False)` reads replicas as they are, stale ones included). A chunk emptied by deletes stays until
retention drops it.

The bulk calls return a `WriteReport` (`rows`, `chunks`, `failed`, `missing`, `complete`). On an
ordinary table each is one transaction. On a hyper table each chunk commits in turn, in the
calling thread, and the first failure stops the call: the chunks before it stay committed, and
the report says which. Assignments are constants, so running the same call again changes only
what is still to change (E17). A key with no row is listed in `missing`, not raised. 64 keys
through `set_many` cost a twelfth to an eighteenth of 64 `set` calls (E22). A role with a row
scope on the model gets a `RoleReport` instead: the same `rows`, `missing` and `complete`, a failure keyed by
its position with the error's type alone, and no chunk ids ([server.md](server.md)).

**Insert unless present.** `db.insert_many(rows, unless=Task.uid)` writes only the rows whose
`uid` no row of the table holds yet, and the first of any the call gives twice, and returns the
rows written, keys minted. It is the receiving half of a copy between stores, where a batch may
arrive twice. The column must be `Stat` and `Indexed` and never `None`, or the call is refused
before anything is read. The active chunk is read under the write's lock, so two processes that
send the same value at once write it once; of the other chunks, only those whose bounds on the
column hold one of the values are read. A batch of new uuid7 values reads no sealed chunk, the
same batch sent again reads the chunks it went to, and values from anywhere in the table cost
about a chunk each (E36: 1,000 new rows at 86,000 rows/s against 118,000 without `unless`; the
same 1,000 sent again in 8 ms; 1,000 present from anywhere in 10,000 chunks, 0.6 s).

`Ref` holds a key but emits no `REFERENCES`: a delete leaves the rows that point to it, and a
join simply stops finding them.

### Transactions

`db.transaction()` is a block of writes to ordinary tables that land together or not at all:

```python
with db.transaction() as tx:
    tx.set(Host, 'n01', rack='r2')
    tx.insert(Host(name='n09', rack='r2'))
    tx.all(Host.where(Host.rack == 'r2'))  # both: a read in the block sees its writes
```

It takes index.db's write lock when it opens, commits on a clean exit, and rolls back and
re-raises on any exception. Other writers wait for it, up to `busy_timeout`, so keep it to
milliseconds. A call that fails inside it undoes only itself: catch the error and the block
goes on, or let it rise and nothing lands. Some errors make SQLite end the whole transaction
(a trigger's `RAISE(ROLLBACK)`, a full disk): the call's own error rises, the block is lost
with every write in it, and every later call, and the block's exit, raises `TransactionError`.

Hyper tables stand outside the block. A write to one through `tx` raises `TransactionError`
before anything is written, and a read of one sees committed data. A read through `tx` that
needs DuckDB, or that joins a hyper table to an ordinary one, raises too, because it could not
see the block's writes. Blocks do not nest. While one is open, anything through `db` itself,
from the same thread or task, that would wait on the block's own lock raises at once: a write,
a change to `members`, `create`, a read that needs DuckDB, `duck`, `maintain` and `close`.
Write through `tx`. A task or thread started inside the block is not its holder: it waits for
the lock as any other does. The block has no `duck`, `maintain`, `close`, `members` or
`create`, and the Server's generated routes never open one. In ten writes, a block saves about a fifth of the time; it is for atomicity, not
speed (E22).

### Four cases

**A bundle of results comes back.** Write it with one `set_many`, keyed by the rows it
changes. A retry is the same call: rows already changed are changed to the same values, and the
report's `failed` says whether anything is left. An insert is not repeatable this way, since a
second `insert_many` mints new keys: insert first, and write the results with `set_many`.

**A hyper write and an ordinary write belong together.** They cannot share a transaction, so
write the hyper row first, in a form that can be repeated, and let the block be the commit
point. Here a `Lease` table names the host each running task holds, and `Host` has a
`state` column:

```python
db.set(Task, key, status='completed', exit_code=0)  # 1. repeatable: the same values again
with db.transaction() as tx:  # 2. the commit point
    lease = tx.get(Lease, key)
    if lease is not None:  # None: a retry of a finish that already landed
        tx.delete(Lease, key)
        tx.set(Host, lease.host, state='idle')
```

A retry runs both steps again: the task gets the same values, and the block finds no lease and
writes nothing. A failure between the steps leaves a finished task still holding its lease,
which the retry releases. Anything that asks whether the task is done asks the lease.

**A request handler.** Read without a block, and do everything slow first: other services,
parsing, checks. Then open one block for the writes, and never await another service inside
it, since every writer waits while it is open. Read again inside the block whatever the writes
depend on, because the first reads may be stale by then:

```python
async def finish(db: hypersqlite.aio.Store, key: UUID, result: Result) -> None:
    task = await db.get(Task, key)  # outside: committed data, no lock
    if task is None:
        raise NotFoundException()
    await db.set(Task, key, status=result.status, exit_code=result.code)  # repeatable
    async with db.transaction() as tx:  # one block, nothing else awaited in it
        lease = await tx.get(Lease, key)
        if lease is not None:
            await tx.delete(Lease, key)
            await tx.set(Host, lease.host, state='idle')
```

A retried request does the same as a retry above. An awaited block holds one connection from
open to close, its calls take turns on it, and two handlers' blocks never share one.

**Shedding history.** For retention, drop whole chunks: `db.engine.table('task').drop_before(when)`
or the `db drop` command ([engine guide](engine-guide.md)) unregisters the sealed chunks older
than `when` in one transaction and deletes their files after grace, far cheaper than deleting
their rows; only the chunks that straddle `when` have rows deleted. For everything else (one owner's rows, rows written by mistake), use the deletes.
Both can be run again: a second run finds only what the first left. `delete_where` with no
condition deletes every row, so it asks for `all=True`.

## Reading

```python
db.get(Task, key)  # Task | None
db.all(Task.where(Task.status == 'failed').newest(100))  # list[Task]
db.first(Task.where(Task.owner == 'ada').order(Task.id))  # Task | None
db.all(Task.where(Task.args.startswith('--seed')))
db.all(Task.where(Task.id.since('2h') & (Task.exit_code != 0)))
```

A condition compares a column with values of its type: `==`, `!=`, `<`, `<=`, `>`, `>=`,
`between`, `isin`, `startswith` (text), `is_null`, and `== None`; combine conditions with `&`,
`|` and `~` (`and` and `or` raise). `Task.id.since('2h')` and `Task.id.window('6h', '2h')` are
time windows on the key, resolved against the store's clock when the query runs.

A query is an immutable value: `.where()`, `.order()`, `.limit()`, `.newest(n)`, `.oldest(n)`,
`.page(Page(after=key, size=50))`, `.join(Host)` (through the model's `Ref[Host]`), `.group()`,
`.agg()` and `.into()` each return a new one.

```python
import msgspec

from hypersqlite import avg, count


class StatusStats(msgspec.Struct):
    status: str
    n: int
    mean: float | None


db.all(
    Task.where(Task.id.since('2h'))
    .group(Task.status)
    .agg(n=count(), mean=avg(Task.duration))
    .into(StatusStats)
)  # list[StatusStats]
```

`into` types the rows: a Struct whose field names and types match what the query yields,
checked when `into` is called. Without it, aggregate rows are dicts.

## How a query runs

1. **Prune.** The condition (with time windows resolved) goes to `index.db`, which keeps the
   chunks whose recorded bounds may match. Live and dirty chunks are always kept. A condition on
   the key is a few index searches, whatever the number of chunks (E20).
2. **Split.** Each kept chunk runs the same SQL; the parts are combined: concatenated, merged in
   order, cut at a limit, or reduced (an average as a sum and a count).
3. **Schedule.** Rows, newest N, `get` and every write run in the calling thread, chunk after
   chunk, stopping as soon as they can: `first` and a limit stop at the rows they need, and
   newest N stops once no chunk left can hold a newer key. Only the per-chunk partials of an
   aggregate use the pool, and only when the plan keeps two or more chunks averaging
   `parallel_rows` rows (by default 10,000; the pool holds at most `workers` threads, by default
   4). Threads fetching rows hand the GIL back and forth on every row and run slower together,
   and small chunks gain nothing from the pool (E15, E20).
4. **Route.** `median`, `count_distinct` and `quantile` have no per-chunk part: the whole query
   runs in DuckDB over the chunks' Parquet replicas. A distributive aggregate splits: the
   sealed chunks it keeps that have fresh replicas run as one DuckDB statement of partials when
   they hold more than `duck_rows + duck_rows_per_chunk × chunks` rows (by default 250,000, and
   nothing a chunk), and every other chunk it keeps (the live chunk, a dirty one, one whose
   replica is stale) runs as SQLite partials; the partials combine as above. DuckDB costs about
   13 ms to start and a few nanoseconds a row, SQLite a fraction of a microsecond a row (E20,
   E21). Every plan keeps a table's active chunk (its rows have no recorded bounds yet), so on a
   table being written the split is the route; with no chunk left over, the whole query goes to
   DuckDB. The two parts run one after the other, each within `workers` threads. The DuckDB part
   reads the same predicate as the SQLite part, the store's scope included; a condition with no
   exact DuckDB form (an infinite bound, say) keeps every chunk on SQLite, as does a chunk dropped
   between the plan and its run. An integer sum that overflows in one chunk's partial runs again
   in DuckDB, whose sum is exact. A float sum or mean that meets both infinities is NULL on
   every route, as SQLite gives it.
   `db.all(query, engine='duckdb')` forces the whole query into DuckDB, `engine='sqlite'` keeps a
   distributive aggregate off it.

`db.explain(query)` shows the route (`sqlite`, `duckdb`, or `split`), the schedule, the predicate
and the chunks kept; for a split, why, how many chunks each part reads, and the DuckDB
partials.

**While others write.** A read asks `index.db` which chunks to read in one read transaction, so
what other processes seal, rotate or write meanwhile cannot make it repeat a row or miss one.
Newest N without a map reads `index.db` a page at a time as it goes, and holds that transaction
until it stops: a seal that raises the reach of chunks it has not yet read (where key ranges
overlap) changes nothing it sees. Each chunk's rows are read as the chunk stands when the read
reaches it, so a row another process changes during the read comes back as it was or as it is.
A chunk made after the read began is not read, and one dropped during it gives no rows. The cost:
`index.db` cannot be checkpointed past a read's snapshot, so a checkpoint waits for the walk and
the write-ahead log grows until the read ends.

Each thread keeps at most `connections` read connections to chunk files (64 by default), the
least recently used closed first, and they close when the thread ends. A query holds them for
the first `connections` chunks it reads and opens the rest for one read each, so a query over
more chunks than that never closes a connection just before its next use (E21). A `get` costs
about 0.1 ms on a chunk whose connection is open and about 0.45 ms on one that is not (E20).

## Versions under a stable id: `Mapped`

A store of versions keeps one row for each version of a thing, under the thing's stable id, and
never changes a row. A lookup by the id ("the latest version of this artifact", "its last five",
"every version") cannot be pruned by the key's bounds: the versions of one thing are spread over
the whole table's time, so without help newest N reads back through the chunks, newest first,
until it has its rows. For a thing last written in the oldest of 10⁵ chunks, that is every chunk:
over a minute (E27).

```python
from uuid import UUID

from hypersqlite import Col, Hyper, Key, Mapped, Store, Table


class Artifact(Table):  # ordinary: the stable id you assign, by its locator
    locator: Key[str]
    id: Col[UUID]


class Version(Hyper, rotate='64M'):  # one row per version
    artifact: Mapped[UUID]  # indexed in every chunk, and mapped
    body: Col[bytes]


latest = db.first(Version.where(Version.artifact == art.id).newest(1))
history = db.all(Version.where(Version.artifact == art.id).newest(1000))
```

`Mapped[T]` is `Indexed[T]` and a map: for each value, the sealed chunks that hold it. The map
is a hyper table of the library's own, one row for each distinct value in each sealed chunk, and
`db.maintain()` writes it: after a chunk seals, the next pass lists the chunk's distinct values
from its own index and records them. A read of rows whose condition holds the column equal to
one value then reads only the chunks the map names, and every chunk the map cannot vouch for yet
(the active chunk, a closing one, one written since it sealed, one sealed since the last pass).
The rows are the same, in the same order, as without the map. `Mapped` takes `UUID`, `str`,
`int` and `bytes`, and may be nullable; it is a flag too, as `Stat[T, Mapped]`.

**When it prunes.** `first`, `all` and `newest` of rows, with the mapped column `==` one value
or `isin` a list of them, alone or under `&` with anything else, from the store or a role with no
row scope on the model. A list asks each map chunk once for all its values, and `newest(n)` of a
list is the newest n rows among the listed values, as without the map. Every other query reads as
it would without the map: `~isin`, any other operator, `== None` (the map holds no NULL), `|`
(even of equalities on the mapped column: write `isin`), an aggregate, a join, a write by
condition (`set_where`, `delete_where`), a scoped store, a role with a row scope, and a condition
holding more than 10,000 values in all, which reads as it would without the map (the
[reference](reference.md#conditions) gives the longest list one read takes). `db.explain(query)`
says `through the map of artifact` when it prunes.

**What it costs.** The map is its own hyper table: its chunks rotate at `64M` unless the model
sets `map_rotate=`, and its bytes are backed up like any chunk's, so a backup carries the map's
active chunk and each sealed map chunk once. A pair takes about 130 bytes on disk (E26). Until
the map's first chunk reaches its rotation, every backup copies that whole active chunk: 10 MiB
compressed a backup for a map of 230,000 pairs (E30); a smaller `map_rotate` bounds it, at the
cost of more map chunks to ask. The pass after a seal reads the chunk's distinct values and writes
them, synced to disk before the chunk is marked: about 20 µs a value (E31: 2 s for a chunk of
95,000 distinct values). A change to a sealed chunk makes the next pass write all its values
again, beside the ones it wrote before (E32). A lookup asks the map's chunks newest first and stops
as soon as it can: the latest version of a thing written a moment ago asks only the map's active
chunk, and a thing whose versions are all in the oldest chunk asks each, about 0.4 ms a map chunk
cold (E29: 1 ms through one map chunk at 100,000 chunks, against 75 s without the map). So a few
large map chunks are cheaper to look up than many small ones, and dearer to back up while they
are being written. The exception is a value written into nearly every chunk: without the map,
newest N of it stops after a few chunks; through the map, it first takes every pair of the value
from the map chunk that names its newest chunk, so the larger that map chunk, the slower (E29:
the latest five of a value in each of 100,000 chunks, 0.7 ms without the map, 62 ms through one
map chunk, 2 ms through 64). Map such a column only if most of its values are written rarely, or
read it with `db.maps = False`. A list (`isin`) asks each map chunk once for all its values, so
it costs about what one lookup costs in map chunks, plus the data chunks its values are in
([below](#what-is-current-a-head-pointer-and-a-parent-column), E34).

`Store(path, ..., maps=False)`, or `db.maps = False` on an open store, reads every query without
the maps (maintenance still keeps them): the same rows, read the way they would be without them.
Test mode (below) turns them off as well.

A table gets its maps when it is made. A model that later gains `Mapped` on an existing table
gets no map, and one that loses it keeps the map its table was made with: as for every other
difference between a model and its table, the table's registration wins.

**`Stat` or `Mapped`.** A chunk's bounds on a `Stat` column prune as well as the values follow
the rows' time. A uuid7 made a moment before its row is written (the id another store gave a
row, a request id) falls in one chunk's bounds, so `==`, `isin` and ranges on it read a chunk or
two, as on the key: 2 chunks of 10,000 for `==` (E36). A value made long before its row (the id
of the work a row reports on, asked for an hour earlier) lies inside the bounds of every chunk
of that hour, and each is read: 60 one-minute chunks in E36, whatever the table's size. A value
whose rows arrive far apart, or that is looked up across the whole history, wants `Mapped`,
which names the chunks that hold it. Text and numbers that repeat across the history (a status,
an exit code) prune by `Stat` only where a chunk holds none of the value.

## What is current: a head pointer and a `parent` column

Through the map, the latest version of one thing costs about a millisecond however old it is
(E29), so the library keeps no pointer to it. Two things the map does not give: a listing of
what is current, read from `index.db` with no chunk opened, and a way to see that two writers
each made a version from the same one. Both are the application's, on the surface as it stands:
a `head` column on its own ordinary table, and a `parent` column on each version.

```python
from uuid import UUID, uuid4

from hypersqlite import Col, Hyper, Key, Mapped, Store, Table


class Artifact(Table):  # yours, ordinary, in index.db
    locator: Key[str]
    id: Col[UUID]  # the stable id
    head: Col[UUID | None]  # the key of its latest version: a copy, for listings


class Version(Hyper, rotate='64M'):
    artifact: Mapped[UUID]
    parent: Col[UUID | None]  # the version this one was made from
    body: Col[bytes]


def save(db, art, body):
    """The version first, then the pointer."""
    version = db.insert(Version(artifact=art.id, parent=art.head, body=body))
    db.set(Artifact, art.locator, head=version.id)
    return version


def save_unless_moved(db, art, parent, body):
    """The same, refused if another writer moved the pointer since `parent` was read."""
    version = db.insert(Version(artifact=art.id, parent=parent, body=body))
    moved = db.set_where(
        Artifact.where((Artifact.locator == art.locator) & (Artifact.head == parent)),
        head=version.id,
    )
    if moved.rows:
        return version
    db.delete(Version, version.id)  # refused: the pointer had moved
    return None


def conflicts(db, art):
    """Versions made from one parent: each group is a conflict, and none of them is lost."""
    made = {}
    for version in db.all(Version.where(Version.artifact == art.id)):
        made.setdefault(version.parent, []).append(version)
    return [versions for versions in made.values() if len(versions) > 1]


def repair(db, art):
    """After a crash between a version and its pointer: the map's latest version is the truth."""
    latest = db.first(Version.where(Version.artifact == art.id).newest(1))
    if latest is not None and latest.id != art.head:
        db.set(Artifact, art.locator, head=latest.id)


db = Store('data/site', Artifact, Version)
page = db.insert(Artifact(locator='wiki://project/home', id=uuid4(), head=None))
save(db, page, b'first draft')
page = db.get(Artifact, page.locator)
mine = save(db, page, b'my edit')
theirs = save(db, page, b'their edit')  # from the same head: both kept, the pointer names theirs
assert conflicts(db, page) == [[mine, theirs]]

current = db.all(Artifact.where(Artifact.locator.startswith('wiki://project/')))
heads = db.all(Version.where(Version.id.isin([art.head for art in current if art.head])))
assert [version.body for version in heads] == [b'their edit']
db.close()
```

`head` is a copy of what the map answers, kept for listings: `current` reads `index.db` alone,
and the versions it names are then read by key in one query, which the key's bounds prune to the
chunks that hold them. (`isin` on the key, not on `artifact`: a list read through the map gives
every version of each thing, not the latest of each.) One read takes up to 16,381 keys (497 where
SQLite binds 999 values in a statement: [reference](reference.md#conditions)), and SQLite takes
time to plan a long list, growing with its square: 0.02 s for 1,000 keys, 4.6 s for 16,000. A
longer listing, or a faster one, reads in parts:

```python
keys = [art.head for art in current if art.head]
heads = []
for start in range(0, len(keys), 1_000):
    heads += db.all(Version.where(Version.id.isin(keys[start : start + 1_000])))
```

It holds the same versions as one read, in key order within each part. The latest version by
the map is the truth. `save` writes the version and then the pointer. They are in two files, and
`db.transaction()` does not cover a hyper table, so a crash between them leaves a version the
pointer does not name; `repair` compares `head` with the map's answer and moves it. Run it over
what a writer was saving when it stopped, or over every `Artifact` after a crash.

`parent` lets two writers both succeed. Two `save` calls that started from the same `head` make
two versions with the same `parent`: the pointer names whichever set it last, both versions are
kept, and `conflicts` finds them when the versions are read. It costs no write to `index.db`.

A writer that must refuse a conflict instead moves the pointer only if it still names the
version the writer started from, as `save_unless_moved` does: `set_where` on an ordinary table is
one transaction, so the comparison and the set are one step, and `moved.rows` says which way it
went. The version is written before the check, so a refused one is deleted after it; a crash
between the two leaves it as a sibling, which `conflicts` finds. With such writers, `repair`
should move `head` only to a version made from it (`latest.parent == art.head`), since the
newest version may be one that was refused.

What each costs: `head` is one more write to `index.db` for every version, under its one writer,
where a version alone writes only to the table's active chunk; `parent` is one more column. Use
neither when the application asks only for the latest version of one thing, or its history, at a
time: the map alone gives those.

Without a `head`, the latest version of each of many things is one list read through the map,
keeping the newest of each:

```python
latest = {}
for version in db.all(Version.where(Version.artifact.isin(ids))):
    if version.artifact not in latest or version.id > latest[version.artifact].id:
        latest[version.artifact] = version
```

It asks each map chunk once, where a lookup at a time asks them all again for each thing, and it
reads every version of each listed thing, so it suits things with few versions. For the latest
version of each of 1,000 things written once or twice, long ago: 136 to 199 ms as one list
through 1 to 64 map chunks, against 0.3 s, 0.5 s and 19 s a lookup at a time through 1, 16 and
64; for 10 things, 1.3 to 18 ms against 3.6 to 186 ms; the same at 1,000 chunks and 100,000
(E34). With maps off, the list read reads every chunk once, and a lookup at a time reads back
through them for each thing.

## Scoped stores

`db.scoped(condition, ...)` is the same store, narrowed: each condition holds one model's columns
and is ANDed into every read of that model, and checked on every write. Conditions add up, and
the narrowed store shares the engine (closing it closes nothing).

```python
mine = db.scoped(Task.owner == 'ada')
mine.all(Task.where(Task.status == 'failed'))  # ada's failed tasks only
mine.get(Task, key)  # None when the row is someone else's
mine.insert(Task, {'status': 'queued'})  # owner stamped: 'ada'
mine.set(Task, key, owner='grace')  # ScopeError: the row would leave the scope
```

- **Reads.** The scope prunes like any condition. A row it hides is missing: `get` answers
  None, `set` changes nothing, `delete` answers False, and the bulk calls list it in
  `missing`. A join to a model the store scopes is refused.
- **The guard.** Every SQLite connection a scoped read uses carries a TEMP view named like the
  table, holding the scope's rows, and an authorizer that lets a statement read the table only
  through that view: by any name, the table itself (`main.task`), a subquery, a CTE, a count,
  no statement on the connection returns a row outside the scope. The library sets the view
  before every read, so a held connection never answers with the last caller's scope. No
  SQLite read of a scoped store takes SQL from the application: the guard is a backstop
  against a read path that forgets the scope. DuckDB has no authorizer: a read routed there
  carries the scope in its SQL, and the hatch copies a scoped store's rows before its SQL runs
  ([reference](reference.md#scope), E39).
- **Inserts.** `insert(Task, data)` builds the row from a mapping or a Struct (a request body,
  say): a column left out takes the scope's equality on it (`Task.owner == 'ada'` stamps
  `'ada'`), else the model's default. Only an equality stamps: a column left out under any other
  scope (`Task.owner.isin([...])`) refuses with ScopeError. A row given whole is checked, and a
  column left at its default is stamped. A row outside the scope refuses.
- **Sets.** `set` refuses, inside its transaction, a change that takes the row out of the scope.
  `set_where` changes only rows in scope and refuses to set a column the scope reads.
- **Blocks.** `mine.transaction()` is a block on the scoped store: every call in it keeps
  the scope.

## The hatch: DuckDB SQL

`db.duck(t'...')` runs DuckDB SQL written as a template string. An interpolated model or
`where()` query names a relation holding exactly its rows (pruned, with the store's scope
applied); any other value is bound as a parameter; an interpolated column is its quoted name.
A plain string is refused: only a t-string keeps values out of the SQL text.

```python
class HostP50(msgspec.Struct):
    host: str | None
    p50: float | None


since = '6h'
db.duck(
    t"""
    SELECT {Task.host} AS host, median({Task.duration}) AS p50
    FROM {Task.where(Task.id.since(since))} GROUP BY host ORDER BY host
""",
    into=HostP50,
)
```

On a scoped store the hatch is refused unless the store was made with `scoped_duck_rows=N`. Then
the scoped rows are counted first and more than N refuse (they are never cut short), copied into
temporary tables, the engine's own relations dropped, and DuckDB's file access switched off and
its configuration locked: the SQL cannot reach a row around the scope by name or by file
(E18, E19). DuckDB runs with at most `workers` threads.

## Awaiting

`hypersqlite.aio.Store` has the same names and arguments, awaited: `await db.all(query)`,
`await db.insert(Task, data)`, `await db.duck(t'...')`. Open one with
`hypersqlite.aio.Store(path, Task)` or take `db.aio` from a store. Each call makes one hop off the
event loop to a thread and runs there as the sync call does. `async with db.transaction() as
tx:` is the block, awaited: it holds one connection from open to close, and gathered calls in
it take turns. A cancel while the block waits for its lock rolls back the block that opens
later. A cancel while it commits lets the commit finish, so the `CancelledError` that rises
carries a note that the transaction committed.

## Roles and the Server

A role says what one kind of caller may read and change: per model, the columns it reads, a
scope on its rows (a condition, or a function of the caller's identity), and the columns it may
update and insert. `db.as_role('owner', who)` is the store as that role sees it for one
identity: the scope applied, hidden columns out of the grammar, rows projected to what it
reads, its budget kept. The optional Server serves the same over HTTP, with tokens verified and
membership kept in index.db. Both are in [server.md](server.md).

## The rules that keep answers the same everywhere

Every query must give the same rows on SQLite chunks, on DuckDB replicas and on one plain SQLite
file (E16). The grammar holds only what makes that true:

- No arithmetic and no LIKE: there is nothing for the two engines to evaluate differently.
  `startswith` is a range on the text's bytes (`prefix <= value < next`), which both compare the
  same way and which prunes on bounds like any comparison.
- Values are typed to the column: a `str` against an INTEGER column is refused when the
  condition is built.
- Orders state where NULLs go (first ascending, last descending, as SQLite does), and the key
  breaks ties, so a limit keeps the same rows on every route.
- Floats are summed with compensation on both routes; they agree within 1e-9, not to the bit.

## Looking after a store

A store looks after itself. A maintenance pass rotates what is due, seals what grace allows,
writes the maps of the chunks sealed since its last pass (`Mapped`, above), builds the replicas
`columnar_after` makes due and deletes files whose grace has passed, under a lease, so only one
process at a time does it. An insert into a hyper table starts one when it is due, at most once a
minute across every process that opens the store, in a thread of its own, and returns at once.
`db.maintain()` runs one now. `db.set_auto_maintain(False)`, or `db auto off`, hands the passes
to the `db maintain` command from cron. On a network filesystem a process starts none, and one
maintainer runs ([engine guide](engine-guide.md#maintenance)).

**Test mode** turns pruning off, maps included, so every chunk is read: set
`HYPERSQLITE_TEST_MODE=1` or open `Store(path, test_mode=True)`. A suite that passes both ways shows that pruning never drops a row.

One host: many processes may share a store, with many readers and one writer at a time per
chunk, on a local filesystem. Every process that writes it runs `0.1.0a2` or later. `0.1.0a1`
takes a key before the chunk's lock and rotates without closing the chunk, so its rows can sort
before rows committed earlier, and a reader that follows a cursor misses them. It still opens
and reads the store, so nothing warns of it: upgrade every writer at once.

**A store of a newer format.** `index.db` records the store's format, raised by each release
that writes a newer one, and never lowered ([layout](layout.md), "The format stamp"). A release
that finds a newer format than it writes opens the store read only: every read works, and every
write raises `FormatError`, naming the store's format, the one this release writes, and the
release that wrote the store. Upgrade the library to that release or later; nothing on disk
needs changing. A store takes format 2 with its first offloaded chunk, and stays at 1 until then. If the newer format also changed how rows are read, the open itself raises
`FormatError`. `0.1.0a1` and `0.1.0a2` read no format, so the refusal binds only the releases
after them.

**After a lost `index.db`.** Each chunk records its table, its state, its bounds and the table's
registration, so the hyper tables come back from their folders; the ordinary tables lived in
`index.db` alone, and come back only from a backup. A store opened with its models where
`index.db` is gone refuses, before it registers anything, for each hyper table whose folder holds
chunks with rows: registered afresh, the table would hold none of them. Run `db rebuild TABLE`
for each hyper table first (it opens the store without the models), or in Python:

```python
with Store('data/site') as bare:  # no models
    for table in ('task',):
        bare.engine.rebuild_index(table)
```

Then open the store as before. Each restored table's chunks have new versions, so the next backup
copies every sealed chunk once, and its maps start again from their next pass.

## A store one process holds

`Store(path, ..., exclusive=True)` holds the store for one process, from open to close. Another
process that opens it, held or not, is refused at once with a `HyperError` that names the
process that holds it; it never waits and reads no row. A process that holds a store refuses to
open one another process has open. Inside the process, everything works as before: threads, the
awaitable store, maintenance, replicas and backups. SQLite then keeps its locks in the process
alone and needs no shared-memory file beside each database. A process opens a store in one mode
only. A holder that dies leaves nothing to clear on a local filesystem: its locks go with it,
and the next open takes the store.

## Backup and restore

A backup copies a store to a second place, a directory or a bucket on an S3-compatible store,
and a restore makes a new store from one.

```python
from hypersqlite.backup import backups, restore, verify

report = db.backup('/mnt/backups/tasks')  # a directory, by its path
for item in backups('/mnt/backups/tasks'):  # newest first
    print(item.name)  # its UTC time: 2026-12-15T18-00-00Z
verify('/mnt/backups/tasks')  # the newest: every object there at its size
verify('/mnt/backups/tasks', full=True)  # every byte read and checked
restore('/mnt/backups/tasks', 'data/restored')  # the newest, into an empty folder
```

**Backups are incremental.** A sealed chunk is stored once, under a name made of its id, its
version and a hash of its content, and every later backup that holds it names that one object
again without copying it. Each backup also stores its own copy of `index.db`, which holds your
ordinary tables and the chunks' bookkeeping, and copies of the chunks still being written. So
every backup is complete by itself, and a restore needs only that one. Each run pays for a whole
`index.db`, compressed, plus whatever changed since the last backup.

**A backup runs when you call it:** `db.backup(target)`, or `db backup` from cron. Maintenance
never starts one, and nothing runs on a schedule. One backup of a store runs at a time, under a
lease: another answers None (`db backup` exits with status 75). While one runs, the files that
maintenance would delete wait for it. `db.backup(target, replicas=False)` leaves the sealed
chunks' Parquet replicas out; a restore then builds them again when a session needs them.

**What a restore gives back.** A backup's first step is a copy of `index.db`, and that moment
is the backup's point in time:

- every row of your ordinary tables as it stood at that moment;
- every row of a hyper table written before it;
- possibly some rows of a hyper table written after it, up to the moment that row's chunk was
  copied, a moment later. Rows written after that are not in the backup.

A restore goes only into an empty folder: one that does not exist yet, an empty one, or a fresh
volume holding only `lost+found`. It downloads into a hidden folder inside it, checks every
object against the backup's manifest, and makes the store the library's own: no process of the
old store holds anything in it. It checks every table, and only then does the store appear,
`index.db` last. Until then there is no store at that path, and a restore that fails leaves the
folder as it found it. A restore killed after it moved the table folders into place, before
`index.db`, leaves those folders and no store: the next restore refuses, naming what the folder
holds, and so does a store opened there. Move what the folder holds aside (the backup still
holds the tables) and restore again.

**The commands and settings.** `DatabaseCommand` has `backup`, `backups`, `verify`, `restore`
and `probe`, which read the `backup` settings:

```console
$ tasks db probe                   # check the target before first use
$ tasks db backup                  # one backup to backup.target
$ tasks db backups                 # list them, newest first
$ tasks db verify [NAME] [--full]  # the newest, or the one named
$ tasks db restore [NAME]          # into database.path, which must hold no store
```

```toml
[backup]
target = "/mnt/backups/tasks"      # a directory
replicas = true
```

**A bucket.** A target `s3://bucket/prefix` is a prefix in a bucket on AWS S3 or any
S3-compatible store. The library talks to it itself, with no other package, using a static
access key and secret key:

```python
import os

from hypersqlite.backup import S3

bucket = S3(
    'backups',
    prefix='tasks',
    endpoint='https://s3.example.org',  # leave it out for AWS
    region='us-east-1',
    access_key=os.environ['TASKS_BACKUP_ACCESS_KEY'],
    secret_key=os.environ['TASKS_BACKUP_SECRET_KEY'],
)
db.backup(bucket)
```

```toml
[backup]
target = "s3://backups/tasks"
endpoint = "https://s3.example.org"  # empty: AWS, in the region
region = "us-east-1"
addressing = "path"                  # or "virtual": https://backups.s3.example.org/...
ca_file = ""                         # a PEM file, for a store with a private authority
```

Keep the keys out of files: `TASKS_BACKUP_ACCESS_KEY` and `TASKS_BACKUP_SECRET_KEY` in the
environment set them. The secret never appears in a report, a message or `db info`. TLS
certificates are always verified; plain `http://` is accepted only for a server on the same
host. Each object goes up in one request, so an object over 5 GiB is refused, naming it:
`db backup` prints the largest object of each run against that limit.

**For operators.**

- A backup needs to put, get, head and list objects in the target. It never deletes, so a
  target that refuses deletes is fine; `db probe` says which calls work. On S3 that is
  `s3:PutObject`, `s3:GetObject` and `s3:ListBucket` on the bucket and prefix; leave
  `s3:DeleteObject` out.
- Objects under `chunks/` are shared by many backups, and may be the only copy of offloaded
  rows ([below](#offload-old-chunks-only-in-the-backup-target)). Never give them an expiry by age.
- Nothing prunes old backups yet. A backup's own folder, `backups/NAME/`, is used by that backup
  alone; an object under `chunks/` may be named by any backup.
- A run that fails leaves objects under its own `backups/NAME/` with no `manifest.json`. That
  is not a backup: nothing reads it and `backups()` does not list it.
- A target, or a prefix in a bucket, serves one store. Two stores backing up to one prefix, such
  as a restored copy running beside its original, could pick the same name in the same second;
  give each its own prefix.

The layout of a target, and the rules a backup keeps, are in [layout.md](layout.md).

## Offload: old chunks only in the backup target

A backup already holds every sealed chunk, with its Parquet replica. **Offloading** a chunk
deletes the copy here and reads it there: the disk holds the recent chunks, the target holds
them all, and a query still answers from both.

> **From then on the target holds the only copy of those rows.** Deleting an object under
> `chunks/`, or giving that prefix an expiry rule, deletes rows of the live store. Protect the
> target as you would the store: versioning or a second copy of the bucket, and no delete
> permission for the application.

```python
class Task(Hyper, rotate='@daily', columnar_after='2d', offload_after='90d'): ...


with Store('data/site', Task, credentials=reader_keys) as db:
    db.backup(bucket)  # first: a chunk is offloaded only if the last backup holds it
    report = db.offload(bucket)
    for left in report.skipped:
        print(left.table, left.chunk, left.why)
```

```console
$ tasks db backup && tasks db offload    # from cron
$ tasks db chunks task                   # which chunks are offloaded
$ tasks db restore-chunk task CHUNK      # bring one back
```

**What is offloaded, and when.** `offload_after` says which sealed chunks may go: an age
(`'90d'`, of the chunk's newest row) or a count (`'24 chunks'`: all but the newest 24). It moves
nothing by itself, and neither does maintenance: only `db.offload(target)` or `db offload` does. It
needs `columnar_after`, since a chunk is read there from its replica. A store has one target
for offloaded chunks, the one it is backed up to: a directory or an S3 bucket.

**A chunk goes only on proof.** `offload` takes no chunk on trust. For each it checks that the
store's own last backup names it at the version it has now, downloads both of its objects and
checks their content, compares the rows in them with the rows here, and has DuckDB read the
replica there. So an offload downloads about what the backup of those chunks uploaded. A
chunk that fails any of it stays, and `report.skipped` says why. The commonest reason is a row
changed since the backup: back up again, and the next run takes it. The files here are freed
after the table's `grace`, at the next maintenance pass or `db gc`.

**Reading.** `get`, `first`, `all`, `newest`, pages, aggregates, joins, exports and `db.duck` answer
as before, with the same rows in the same order; DuckDB reads the offloaded chunks a query keeps
where they rest. Bounds and maps are here still, so a query that prunes a chunk makes no request
for it. `explain()` says how many offloaded chunks a query reads, and their size.
A read of the target takes network round trips, not disk reads, so:

- `Store(max_remote_chunks=20)` refuses a query that would read more offloaded chunks than that.
- A role's `budget` counts an offloaded chunk at its replica's size.
- Inside `db.transaction()` a read of the target holds the store's write lock until it is done, so
  other writers wait for the network. Read old rows before the block.
- A condition with no bound on the key or a `Stat` column reads every offloaded chunk.
- Newest first with a limit stops at the first chunks that fill it. Oldest first with a limit
  asks every offloaded chunk the condition keeps, so bound it by the key.
- A chunk's first read makes about two requests to an S3 target and may fetch its whole replica;
  while the store stays open, a later one makes one, to see that the object is unchanged (E40).

**What starts to raise.** Nothing is ever answered without the offloaded rows. These raise where
they worked before:

| Call | On a chunk that is offloaded |
|---|---|
| `set`, `set_where`, `set_many`, `delete`, `delete_where` | `OffloadError` if a row they would change is in it; nothing is written. `restore_chunk` first. |
| `insert_many(rows, unless=column)` | `OffloadError` if the column's bounds say the values may be in it. |
| Any read, while the target is out of reach, the keys are missing or refused, or DuckDB has no `httpfs` | `OffloadError`, saying which. |
| A query past `max_remote_chunks` | `OffloadError`. |
| `engine='sqlite'`, and the engine's own SQL on a chunk (`plan.query`, `map`, `with chunk as conn`) | `OffloadError`: there is no SQLite file. |
| Grouping, ordering or taking the minimum of a `TEXT` column with a collation, or a condition on one | `NotExactError`: DuckDB compares it otherwise. |

A condition the typed store builds always has an exact form in DuckDB, except on a column with a
collation. `drop_before` drops an offloaded chunk that is wholly older than the cutoff, and
leaves its objects in the target. One that straddles the cutoff is kept whole, and named in the
report's `kept`. Over HTTP, the Server answers 503 (or 400 for a condition DuckDB cannot read
exactly) and says only that the rows are archived; its log says which chunks.

**Keys for an S3 target.** The store records the target's address, never a key. Keys are asked
for when a chunk is first read there, held in memory for that connection, and put in no file,
log, error or plan. Each call needs its own:

| Call | Key | Needs |
|---|---|---|
| Queries, `restore_chunk` | the reader's: `Store(credentials=function)`, which returns `(access key, secret key)`, or `HYPERSQLITE_S3_ACCESS_KEY` and `HYPERSQLITE_S3_SECRET_KEY` | `s3:GetObject` on the prefix |
| `offload`, `retarget` | the target's own, as for `backup`; and the reader's if it is set, which the proof reads with | `s3:GetObject`, `s3:ListBucket` |
| `backup` | the target's own | `s3:PutObject`, `s3:GetObject`, `s3:ListBucket` |

**Give the store a key that can only read.** Every process that queries holds it. A key that can
write or delete there puts the only copy of the rows at the mercy of any of them. The library
holds application SQL (`db.duck`) away from the target in any case: it runs on rows copied
in, with the keys gone and DuckDB's access to files and the network shut off. If its relations
hold offloaded rows, it can read no file of its own either, scoped or not, and it is held to
queries and to statements on tables of its own: `COPY`, `ATTACH`, `EXPORT`, `SET`, `PREPARE` and the
like raise `OffloadError`.

**What a scoped caller can tell.** On a scoped store, or for a role, an error says only that
some rows are in the backup target and could not be read. The bucket, the address and the
chunks go to the `hypersqlite.remote` log. Whether such a read asks the target at all depends on
the caller's scope and on the times it asks about, to the millisecond, never on the exact key or
value it gave, so a refusal does not say that a row it may not see is there. Two things still
differ for such a caller: how long a read takes, and a read that fails because one single
object is damaged or missing.

**DuckDB's `httpfs` extension** reads an S3 target; a directory needs none. The library never
installs it. On a host with network, once, `tasks db extensions DIR` installs `sqlite` and `httpfs`
into a directory. Give that to the store, `Store(extension_directory=DIR)` or
`HYPERSQLITE_DUCKDB_EXTENSIONS=DIR`, and copy it to hosts with no network (one directory per
platform and DuckDB version).

**Bringing a chunk back.** `db.restore_chunk(Task, chunk)` downloads the chunk's file, checks it
and puts it in place: it is then read and written here. It is offloaded again by a later
`offload` once it is backed up as it is, if `offload_after` still lets it go; for one to
keep, raise `offload_after` or turn it off.

**If the target moves.** Copy the objects to the new place yourself, under the same keys, then
call `db.retarget(new, full=True)` or `db retarget --full`. It downloads every offloaded chunk's
objects there and checks their content, then changes the recorded address, or changes nothing.
Without `full` it checks only that they are there at their sizes, which does not show a bad copy.
It copies and deletes nothing. Keep the old objects until a full one has succeeded.

**Backups and restores.** Back up as before, to the same target: a backup names the offloaded
objects and copies none. Another target is refused, since that backup would not hold every
row. A restore leaves offloaded chunks offloaded, read from the target it restored from, and
checks that their objects are there at their sizes, not what is in them;
`restore(..., bring_back=True)`, or `db restore --bring-back`, downloads and checks them too. Two stores then
read the same objects, which is safe, as neither deletes any. `verify(target, full=True)` reads
every object and checks its content; run it on a schedule. It alone finds an object damaged after
its chunk was offloaded: a query may read such a one with no error and give wrong values, since
DuckDB does not notice every damaged byte in a Parquet file.

**After a lost `index.db`,** `db rebuild` finds offloaded chunks too: each left a small file in
its place that records its bounds and its objects. Do the same after putting `index.db` back
from a copy older than an offload: until then a read of those chunks raises, and a backup is
refused.

**Every process on the store must run this release or later.** `0.1.0a1` and `0.1.0a2` do not
know offloaded chunks. They read the other chunks rightly, and raise on every call that needs an
offloaded one (`no such table: main.chunk … is offloaded`, or from DuckDB `No magic bytes
found`); they never answer without it. A
backup `0.1.0a2` makes of such a store does not hold the offloaded rows: do not let one run.
A store that has never offloaded a chunk stays in the older format, and they use it as before.
