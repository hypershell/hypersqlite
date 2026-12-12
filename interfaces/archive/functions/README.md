# HyperSQLite, the "functions" proposal

> **Addendum (replica ruling).** Every chunk now keeps its `.db`, and Parquet is a replica behind `.duckdb()`. [replicas.md](replicas.md) supersedes what this proposal says about archiving, `ArchivedChunkError`, `rewrite` and question 5.

No store object and no record classes. `hypersqlite.connect(path)` returns a connection to the
site's `index.db`: a `sqlite3.Connection`, opened, used and closed the way you already use one.
Everything else is a module-level function that takes that connection first, as `sqlite3`'s own
idiom would have it:

```python
conn = hypersqlite.connect('/data/queue')
hypersqlite.make_hyper(conn, 'task', rotation='64K', stats=['exit_code'])

with hypersqlite.inserting(conn, 'task') as chunk:
    chunk.executemany(INSERT, rows)

for chunk in hypersqlite.plan(conn, 'task', col('exit_code') > 0):
    with chunk as c:
        c.execute(f'SELECT ... FROM task WHERE {chunk.where}', chunk.params)
```

The library never writes your `SELECT`, `INSERT` or `UPDATE`. It picks the file, holds the
right locks and transaction, mints ids, routes each row to the chunk its id names, and renders
the plan's predicate for you to `AND` onto your own SQL.

Files here: [reference.md](reference.md) (every function), [questions.md](questions.md) (the
open questions), [cost.md](cost.md) (what it costs and what it cannot catch), `proto.py` and
`commands.py` (a prototype over the engine), and `examples/` (the three worked examples; all
three run against the prototype, the `db` commands included).

## Open a site and make a table

```python
import hypersqlite
from hypersqlite import col

conn = hypersqlite.connect('/data/queue')  # a directory; created if missing

with conn:  # stdlib: a transaction, committed on a clean exit
    conn.execute("""CREATE TABLE task (
        id BLOB PRIMARY KEY, command TEXT NOT NULL, client TEXT NOT NULL,
        status TEXT NOT NULL, submitted TEXT NOT NULL, finished TEXT, exit_code INTEGER
    ) STRICT""")
    conn.execute('CREATE TABLE client (name TEXT PRIMARY KEY, host TEXT NOT NULL) STRICT')

hypersqlite.make_hyper(conn, 'task', rotation='64K', stats=['exit_code'])
```

Ordinary tables (`client`) stay in `index.db`, and you use them with plain SQL on `conn`.
`rotation` is a size (`64K`, `512MB`) or a schedule (`@hourly`, `0 * * * *`), never both.
`stats` lists the columns whose min, max and NULL count are kept per chunk for pruning; the key
always has them. With `archive_after='2h'`, maintenance converts a chunk to Parquet once every
id it can hold is two hours old.

After `make_hyper`, the name `task` on `conn` is the **tracking table**: one row per chunk, with
its state and bounds. `SELECT * FROM task` on `conn` is how you look at the chunks. Your tasks
are in the chunk files, reached through the functions below.

## Insert

```python
rows = [
    {
        'id': hypersqlite.new_id(conn).bytes,
        'command': 'run.sh 1',
        'client': 'alpha',
        'submitted': '2026-03-02T09:00:00Z',
    },
]
with hypersqlite.inserting(conn, 'task') as chunk:  # the active chunk, BEGIN IMMEDIATE
    chunk.executemany(
        'INSERT INTO task (id, command, client, status, submitted) '
        "VALUES (:id, :command, :client, 'queued', :submitted)",
        rows,
    )
```

`new_id(conn)` mints a uuid7 at the connection's clock. You may also supply your own uuid7s.
**Rows go to the chunk their id names.** Each chunk owns the ids from its own id up to the next
chunk's id. A row whose id is older than the active chunk (a producer that was offline, a
replay) is moved, before the block commits, to the chunk that owns it: a sealed chunk takes it
through the dirty cycle, and an archived chunk refuses it with `ArchivedChunkError`, writing
nothing, so you decide whether to `rewrite` that chunk.

## Update

```python
with hypersqlite.updating(conn, 'task', task_id) as chunk:  # the chunk holding the row
    chunk.execute("UPDATE task SET status = 'running' WHERE id = ?", (task_id,))

for chunk_id, ids in hypersqlite.route(conn, 'task', task_ids).items():  # grouped by chunk
    with hypersqlite.writing(conn, 'task', chunk_id) as chunk:
        chunk.executemany('UPDATE task SET status = ? WHERE id = ?', [('done', i) for i in ids])
```

A row in an archived (Parquet) chunk raises `ArchivedChunkError`. Changing it takes the explicit
`hypersqlite.rewrite(conn, 'task', task_id)`, which rewrites the whole chunk and is no way to
treat live data.

## Read

```python
failed = (col('status') == 'failed') & (col('exit_code') == 1)
for chunk in hypersqlite.plan(conn, 'task', failed):
    with chunk as c:  # read-only sqlite3, whatever the chunk's format
        rows = c.execute(
            f'SELECT t.id, h.host FROM (SELECT * FROM task WHERE {chunk.where}) AS t '
            'JOIN idx.client AS h ON h.name = t.client',
            chunk.params,
        ).fetchall()
print(hypersqlite.explain(conn, 'task', failed))
```

A plan holds the chunks whose recorded bounds may match, oldest first. Each chunk opens as a
read-only SQLite connection with `index.db` attached as `idx` and `ts(id)` registered.
**Always `AND` `chunk.where` onto your SQL**: a chunk the plan left out may hold rows your SQL
would match if your SQL is broader than the predicate.

Because rows are routed by id, chunk order is key order (to the millisecond of a rotation):
chunks read in plan order give rows in id order. `hypersqlite.newest(conn, 'task', 10, fetch)`
returns the newest rows, reading as few chunks as it can. For test mode pass `prune=False` to
`plan`, or to `connect`, or set `HYPERSQLITE_PRUNE=off`, and compare.

## Look after it

There is no default maintainer. Call `hypersqlite.maintain(conn)` from the scheduler your
application already has (cron, a timer, a task queue, a loop in your server). One pass rotates
idle chunks, seals, archives and deletes old files, one maintainer at a time by a lease. It never
clears a dirty count: a chunk a crashed writer left dirty stays dirty (read by every plan, never
archived) until an operator, with every writer stopped, runs `hypersqlite.check(conn,
repair=True)`.

The `db` commands mount in a CmdKit application; each one is one function:

```python
from hypersqlite.commands import Database, DBCommand


class Server(Application, Database):  # self.db is a hypersqlite connection
    ...


class TaskHeron(ApplicationGroup):
    """Run tasks from a shared queue."""

    name = 'th'
    commands = (Server, Client, DBCommand)
```

```console
$ th db maintain                 # hypersqlite.maintain(conn), e.g. from cron
$ th db check --repair --yes     # writers stopped
$ th db drop task --before 2026-01-01 --yes
$ th db info
```

Close the connection when done (`conn.close()`); as with `sqlite3`, `with conn:` is a
transaction, not a close. Use one connection per thread.
