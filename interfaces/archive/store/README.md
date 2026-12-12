# HyperSQLite, the "store" proposal

> **Addendum (replica ruling).** Every chunk now keeps its `.db`, and Parquet is a replica behind `.duckdb()`. [replicas.md](replicas.md) supersedes what this proposal says about archiving, `ArchivedChunkError`, `rewrite` and question 5.

One object, the store, stands for a site. Records are plain dataclasses that know their table.
Every read and write is a `with` block that hands you a stdlib `sqlite3` connection to the
right file, and you write the SQL. This is the shape of the original sketch:

```python
with db.write(task) as conn:
    conn.execute(...)

for chunk in db.plan(Result, Result.something > 42):
    with chunk as conn:
        conn.execute(...)
```

The library never writes your `SELECT`, `INSERT` or `UPDATE`. It picks the file, holds the
right locks and transaction, mints ids, and renders the plan's predicate for you to `AND` onto
your own SQL.

Files here: [reference.md](reference.md) (every primitive), [questions.md](questions.md) (the
open questions), [cost.md](cost.md) (what it costs and what it cannot catch), `proto.py` and
`commands.py` (a prototype over the engine), and `examples/` (the three worked examples, all of
which run against the prototype).

## Open a site and make a table

```python
import uuid
import hypersqlite


class Task(hypersqlite.Record, table='task'):
    id: uuid.UUID | None = None  # the key: None until the store mints it
    command: str
    client: str
    status: str = 'queued'
    submitted: str
    finished: str | None = None
    exit_code: int | None = None


db = hypersqlite.open('/data/queue')  # a directory; created if missing

with db.index() as conn:  # a transaction on index.db
    conn.execute("""CREATE TABLE task (
        id BLOB PRIMARY KEY, command TEXT NOT NULL, client TEXT NOT NULL,
        status TEXT NOT NULL, submitted TEXT NOT NULL, finished TEXT, exit_code INTEGER
    ) STRICT""")

db.make_hyper(Task, rotation='64K', stats=[Task.exit_code])
```

`Record` makes the class a keyword-only dataclass. At class level each field is a column, so
`Task.exit_code == 1` is a predicate; on an instance it is the value. The key field must default
to `None`.

`rotation` is a size (`64K`, `512MB`) or a schedule (`@hourly`, `0 * * * *`), never both.
`stats` lists the columns whose min, max and NULL count are kept per chunk, for pruning; the key
always has them. With `archive_after='2h'`, maintenance converts a chunk to Parquet two hours
after it is sealed.

## Insert

```python
task = Task(command='run.sh 1', client='alpha', submitted='2026-03-02T09:00:00Z')
with db.write(task) as conn:  # no id: the store mints one and sets task.id
    conn.execute(
        'INSERT INTO task VALUES (:id, :command, :client, :status, '
        ':submitted, :finished, :exit_code)',
        hypersqlite.values(task),
    )

with db.insert(batch) as conn:  # many new records, one transaction
    conn.executemany(INSERT, [hypersqlite.values(t) for t in batch])
```

New rows always go to the active chunk. `hypersqlite.values(record)` is the record's fields as
a dict for named parameters, with the UUID key as 16 bytes.

## Update

```python
task.status = 'running'
with db.write(task) as conn:  # has an id: the chunk that holds it
    conn.execute('UPDATE task SET status = :status WHERE id = :id', hypersqlite.values(task))

for batch in db.update(tasks):  # many records, grouped by chunk
    with batch as conn:
        conn.executemany(SET_STATUS, [hypersqlite.values(t) for t in batch.records])
```

A row in an archived (Parquet) chunk raises `ArchivedChunkError`. Changing it takes the
explicit `db.rewrite(record)`, which rewrites the whole chunk and is no way to treat live data.

## Read

```python
plan = db.plan(Task, (Task.status == 'failed') & (Task.exit_code == 1))
for chunk in plan:
    with chunk as conn:
        rows = conn.execute(
            f'SELECT t.id, c.host FROM (SELECT * FROM task WHERE {chunk.where}) AS t '
            'JOIN idx.client AS c ON c.name = t.client',
            chunk.params,
        ).fetchall()
print(plan.explain())
```

The plan holds the chunks whose recorded bounds may match. Each chunk is a read-only SQLite
connection whatever its format, with `index.db` attached as `idx` and `ts(id)` registered.
**Always `AND` `chunk.where` onto your SQL.** A chunk the plan left out may hold rows your SQL
would match if your SQL is broader than the predicate; `chunk.where` makes the two agree.

Helpers on a plan: `plan.latest(n, fetch)` (newest first, stops early), `plan.merged(fetch)`
(rows in key order across chunks), `plan.map(fn)` (one call per chunk, in threads).

Test mode: `with db.test_mode():` (or `HYPERSQLITE_PRUNE=off`) keeps every chunk in every plan.
Run a read both ways in your tests and compare.

## Look after it

Run `db maintain` from cron every few minutes: it rotates idle chunks, seals, archives, repairs
chunks a crashed writer left dirty, and deletes old files, one maintainer at a time. An
application that prefers its own scheduler calls `db.maintain()`. The `db` commands mount in a
CmdKit application:

```python
from hypersqlite.commands import Database, DBCommand


class Server(Application, Database):  # self.db is the store, opened on first use
    ...


class TaskHeron(ApplicationGroup):
    """Run tasks from a shared queue."""

    name = 'th'
    commands = (Server, Client, DBCommand)
```

```console
$ th db maintain
$ th db check --repair
$ th db drop task --before 2026-01-01 --yes
$ th db info
```
