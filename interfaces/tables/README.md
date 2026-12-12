# HyperSQLite: the "tables" interface

> **Addendum (replica ruling).** Every chunk now keeps its `.db`, and Parquet is a replica behind `.duckdb()`. [replicas.md](replicas.md) supersedes what this proposal says about archiving, `ArchivedChunkError`, `rewrite` and question 5. The prototype has since become the library (`src/hypersqlite/tables.py` and `commands.py`), with the gate's rulings applied: stats are opt-in (`stats=[...]`, not `no_stats`), `columnar_after` replaces `archive_age`, writes to tracking rows are refused rather than warned, and there is no background maintenance thread. The worked examples are in `examples/` at the top of the repo. This folder is the phase 2 proposal as the gate read it.

A table handle carries everything about one table: its columns, its policies, its writes and its
plans. There are no record classes and no query builder. You write SQL; the handle tells you which
chunks to run it on and puts the plan's predicate into it.

This folder is a proposal. `proto.py` is a thin prototype over the engine that runs every example
here; `commands.py` is the `db` command group on CmdKit v3. The reference is `reference.md`, the
answers to the open questions are `questions.md`, and the costs are `cost.md`.

## Quickstart

```python
import hypersqlite

store = hypersqlite.Store('data/site')  # a directory: index.db plus chunk folders
store.index.executescript("""
    CREATE TABLE client (name TEXT PRIMARY KEY, host TEXT NOT NULL, registered TEXT NOT NULL) STRICT;
    CREATE TABLE task (
        id BLOB PRIMARY KEY, command TEXT NOT NULL, client TEXT NOT NULL,
        status TEXT NOT NULL, submitted TEXT NOT NULL, finished TEXT, exit_code INTEGER
    ) STRICT;
""")
```

### Mark a table hyper

```python
tasks = store.table('task')
tasks.make_hyper('64K', no_stats=['command'])
```

Rotation is CmdKit's `Rotation` text: a size (`'64K'`, `'512MB'`, the active chunk's live size) or
a schedule (`'@hourly'`, `'0 * * * *'`). Every column carries stats (minimum, maximum, NULL count
per sealed chunk) unless you opt it out; free text such as `command` prunes nothing, so it is left
out here. Add `archive_age='30d'` to turn chunks into Parquet once their newest row is 30 days old.

`clients = store.table('client')` is a handle too. An ordinary table works through the same calls
(`insert`, `batch`, `update`, `plan`), so code written before a table becomes hyper keeps working.

### Insert

```python
ids = tasks.insert(
    {'command': 'simulate --seed 1', 'client': 'c1', 'status': 'queued', 'submitted': now}
    for now in timestamps
)
```

The library mints each row's id (uuid7) and returns them. Rows always go to the active chunk. For
your own SQL, take the active chunk's connection; `new_id()` is an SQL function there:

```python
with tasks.batch() as conn:
    conn.executemany(
        'INSERT INTO task (id, command, client, status, submitted) '
        "VALUES (new_id(), ?, ?, 'queued', ?)",
        rows,
    )
```

You may supply ids yourself; one more than five minutes outside the active chunk's span (the
table's `id_tolerance`) refuses the whole batch with `IdRangeError`.

### Update by id

```python
with tasks.update(task_id) as conn:
    conn.execute("UPDATE task SET status = 'running' WHERE id = ?", (task_id.bytes,))

for conn, ids in tasks.update_many(finished_ids):  # one transaction per chunk
    conn.executemany(
        "UPDATE task SET status = 'done', exit_code = 0 WHERE id = ?", [(i,) for i in ids]
    )
```

An id in an archived (Parquet) chunk raises `ArchivedChunkError`. Changing an archived row takes
`tasks.rewrite(task_id)`, which rewrites the whole chunk: it is for corrections, never for active
data (see the reference).

### Read

Make a plan from a predicate, then hand it a query on one chunk with `{where}` where the plan's
predicate goes:

```python
failed = tasks.plan(tasks.c.exit_code > 0)

rows = failed.query(
    'SELECT t.id, t.command, c.host FROM task AS t JOIN idx.client AS c ON c.name = t.client '
    'WHERE {where:t} ORDER BY t.id'
)
```

The plan keeps only chunks whose recorded bounds may match, plus any that are still live. The
query runs on each kept chunk in turn; ordinary tables in `index.db` are `idx.<name>`; parameters
are named (`:since`). Results come back chunk by chunk, so combine aggregates yourself (sum the
counts). For order across chunks use `merge`; for the newest rows, `latest`:

```python
recent = tasks.plan().latest(10, 'SELECT id, status FROM task WHERE {where} ORDER BY id DESC')
window = tasks.plan(tasks.c.id.time_between(start, end))
in_order = window.merge('SELECT id, submitted FROM task WHERE {where} ORDER BY id')
print(failed.explain())
```

If you need the connections themselves, iterate the plan:

```python
for chunk in failed:
    with chunk as conn:
        sql, params = chunk.render('SELECT count(*) FROM task WHERE {where}')
        total += conn.execute(sql, params).fetchone()[0]
```

### Test mode

Run your tests with `HYPERSQLITE_TEST_MODE=1` (or `Store(..., test_mode=True)`): every plan keeps
every chunk, so results must not change. `plan.verify(template)` runs one query both ways and fails
if they differ.

### Operations

A long-running process that writes maintains the site in a background thread (rotate what is due,
seal, archive, collect old files), one process at a time under a lease in `index.db`. Elsewhere,
mount the `db` commands in your CmdKit application and run `db maintain` from cron:

```python
from hypersqlite.commands import DbCommand


class Pipeline(ApplicationGroup):
    """Run the pipeline."""

    name = 'pipeline'
    commands = (Serve, Submit, DbCommand, ConfigCommand)
```

```console
$ pipeline db info
$ pipeline db check --repair
$ pipeline db drop alert --before 2026-01-01 --yes
```

From code: `tasks.rotate()`, `tasks.seal_due()`, `tasks.archive_due()`, `store.gc()`,
`store.check(repair=True)`, `tasks.drop_before(when)`, `tasks.rebuild_index()`, `store.info()`.

## The examples

```sh
.venv/bin/python interfaces/tables/examples/task_queue.py
.venv/bin/python interfaces/tables/examples/event_stream.py
.venv/bin/python interfaces/tables/examples/operations.py
```

All three run against the prototype, in a fresh temporary directory, and check their results
against a plain single-file SQLite database given the same writes. `operations.py` also runs the
`db` commands, mounted in a small CmdKit application.

## Choices this proposal makes, and why

### Columns live in `table.c`

`tasks.c.status` returns a column that builds predicates (`tasks.c.exit_code > 0`,
`tasks.c.id.time_between(a, b)`). A separate namespace, not attributes on the handle, because a
column may be named `update` or `plan`; `tasks.c['class']` reaches names Python cannot spell. The
namespace knows the table's columns, so a typo fails at once with the list of real names. With a
bare `Col('stauts')` the mistake surfaces later, as an SQL error in the first chunk, and a column
without stats would prune nothing, silently. `tasks.c.exit_code.stats` says whether a column can
prune.

### `insert(rows)` is in, and it is not an ORM

`insert` takes mappings and runs exactly `INSERT INTO t (keys) VALUES (?, ...)` with
`executemany`, one statement per distinct key set, in one transaction, after checking the keys are
columns. That is the statement every application writes by hand; the library only spells the column
list. It earns its place for two reasons: on a hyper table the library must mint ids and check
supplied ones against the tolerance, which needs to see the keys, and it makes the common case one
line.

The line it does not cross: the library never writes SQL that reads, updates or deletes rows on
the application's behalf, never returns objects, never maps types beyond `sqlite3`, and knows
nothing of relations. There is no `update(dict)`, no `select`, no `upsert`, no defaults. The risk is
that `insert` invites requests for the rest; the answer stays no, because every one of those
needs a query language, and the application already has SQL.

### Reads: templates first, chunks underneath

The plan offers both. `plan.query(template)` is the main path: the application writes a query on
one chunk with `{where}` in it, and the library fills in the predicate and merges parameters.
`for chunk in plan: with chunk as conn:` hands out the connections, with `chunk.where`,
`chunk.params` and `chunk.render(template)`, for work that is not one query (several statements per
chunk, temporary tables, streaming into something else). `merge`, `latest`, `map` and `verify` are
built on templates.

What each makes easy to get wrong:

- **Chunks:** the application must remember to AND `chunk.where` into every statement, and bind
  its parameters alongside its own. Forgetting it gives every row of every kept chunk, or a
  parameter mismatch. Positional parameters make merging error-prone.
- **Templates:** forgetting `{where}` is caught (`ValueError`), and so are positional parameters.
  What is not caught is `{where}` placed where it does not constrain the result (`... OR {where}`,
  inside a subquery); `verify` and test mode find it.
- **Both:** results come back per chunk. A per-chunk `LIMIT`, `ORDER BY`, mean, or `DISTINCT` is not
  a global one. `merge` and `latest` cover order and "newest N"; aggregates are combined by the
  application (sum counts; sum sums and counts for means). `cost.md` lists these.

Templates are first because they turn the one rule the application must follow ("your chunk SQL
must imply the plan's predicate") into one visible token in the SQL, and let the library check the
rest.

### The helpers

- `merge` uses `heapq.merge` over per-chunk cursors in the template's order, and refuses rows that
  arrive out of that order. It holds every kept chunk open at once.
- `latest(n)` reads chunks newest first and skips any chunk whose recorded newest key is older than
  the n-th row found so far. Because it checks bounds rather than assuming chunks do not overlap,
  it stays exact under route by arrival. In `examples/event_stream.py` it reads 2 of 7 chunks.
- `map(fn)` runs `fn(conn, chunk)` per chunk in a thread pool, each with its own connection, so
  applications do not share connections across threads to get parallel reads.
- `verify(template)` is the test-mode comparison for one query.
