# Comparing the three proposals

Three proposals, all running the same three worked examples against prototypes over the same
engine: [store](archive/store/README.md), [tables](tables/README.md) and [functions](archive/functions/README.md).
Each answers the open questions in its own `questions.md`. This page sets them side by side and
recommends one. The proposals' *shape* (how code looks) and their *answers* to the open questions
are separate choices: any answer below can go with any shape.

## The shapes

| | store | tables | functions |
|---|---|---|---|
| Entry point | `db = hypersqlite.open(path)` | `store = hypersqlite.Store(path)`, `tasks = store.table('task')` | `conn = hypersqlite.connect(path)`, a `sqlite3.Connection` subclass |
| What names a table | a dataclass that knows its table (`class Task(hypersqlite.Record, table='task')`) | a handle per table, for ordinary tables too | a string argument to module functions |
| Columns for predicates | `Task.exit_code` (a descriptor on the record class) | `tasks.c.exit_code` | `col('exit_code')` |
| Insert | `with db.write(task) as conn:` mints `task.id`; `with db.insert(batch)` | `tasks.insert(mappings)` builds only `INSERT … VALUES (?, …)`; `with tasks.batch() as conn` for your own SQL | `with hypersqlite.inserting(conn, 'task') as chunk:` |
| Update one row | `with db.write(task) as conn:` routes by the record's id | `with tasks.update(id) as conn:` | `with hypersqlite.updating(conn, 'task', id) as chunk:` |
| Read | `for chunk in db.plan(Task, pred): with chunk as conn:` and AND `chunk.where` | `plan.query('… WHERE {where:t} …')` runs a template per chunk; iterating chunks underneath | `for chunk in hypersqlite.plan(conn, 'task', pred): with chunk as c:` and AND `chunk.where` |
| A join to `index.db` | filter in a subquery, then join `idx.client` | `{where:t}` qualifies the predicate with the alias | filter in a subquery, then join |
| Test mode | `db.test_mode()` or `HYPERSQLITE_PRUNE=off` | `Store(test_mode=True)` or `HYPERSQLITE_TEST_MODE`; `plan.verify(template)` runs both ways and compares | `prune=False` or `HYPERSQLITE_PRUNE` |
| `db` commands | a CmdKit v3 group and a `Database` mixin; they run | the same, plus `MaintainedDatabase`; they run | the same; `self.db` is the connection; they run |
| Library code on top of the engine (estimate) | about 1,350 lines | about 1,500, and about 400 in the engine | about 1,260 |

The failed-task read from example 1 in each, to compare line for line:

```python
# store
for chunk in db.plan(Task, Task.exit_code == 1):
    with chunk as conn:
        found += conn.execute(
            'SELECT t.id, t.command, c.host '
            f'FROM (SELECT * FROM task WHERE {chunk.where}) AS t '
            'JOIN idx.client AS c ON c.name = t.client',
            chunk.params,
        ).fetchall()

# tables
found = tasks.plan(tasks.c.exit_code > 0).query(
    'SELECT t.id, t.command, c.host FROM task AS t JOIN idx.client AS c ON c.name = t.client '
    'WHERE {where:t}'
)

# functions
for chunk in hypersqlite.plan(conn, 'task', col('exit_code') > 0):
    with chunk as c:
        found += c.execute(
            'SELECT t.id, t.command, c.host '
            f'FROM (SELECT * FROM task WHERE {chunk.where}) AS t '
            'JOIN idx.client AS c ON c.name = t.client',
            chunk.params,
        ).fetchall()
```

## What can go wrong silently

Every proposal shares the one hazard that matters most: **chunk SQL that doesn't imply the plan's
predicate loses rows from pruned chunks, with no error** (each `cost.md` has it first). They differ
in how easy that is to commit, and each has a hazard of its own.

| | store | tables | functions |
|---|---|---|---|
| Forgetting the plan's predicate | easy: `chunk.where` is a string the SQL must include | hard: `query` refuses a template without `{where}` (though `WHERE {where} OR …` still gets through) | easy, as in store |
| Its own silent hazard | reusing a record object turns an insert into an update; SQL inside `db.write(task)` can touch more than that record | stats on every column by default prune nothing on columns that change after insert, and cost a trigger per column | on the user's own connection the table's name means the tracking table: `DELETE FROM task WHERE id < ?`, written to purge old tasks, unregisters chunks |
| Type checkers | read `Task.exit_code == 1` as a `bool`; strict code needs a helper or an ignore | no issue | no issue |
| Threads | one store per writing thread | one store per writing thread; the maintenance thread needs its own | one connection per thread, which `sqlite3` already enforces |

The test mode in every proposal catches a missing predicate, and only when the test data has rows
on both sides of it in a **sealed** chunk the plan would prune. It doesn't catch ordering mistakes,
write-side mistakes, locking or deployment problems.

## The open questions, side by side

| # | Question | store | tables | functions | Recommendation |
|---|---|---|---|---|---|
| 1 | Id routing | by arrival; library mints; supplied ids within `grace` of now | by arrival; library mints; supplied ids within 5 min | **by id**: a late row goes to the sealed chunk its id names, refused into an archived one; supplied ids free | **by arrival**, library-minted, a small tolerance. Inserts cost the same whatever the id (by id: 330 µs against 75 µs when a row reopens a sealed chunk), and the catalog's id ranges keep lookups exact. By id is sound (the functions prototype proves it) and keeps "the name tells you where the row is" literal; choose it if that matters more |
| 2 | Stats columns | opt-in | **every column**, opt-out | opt-in | **opt-in**. E6 and E7 show the cost is small, but a column that changes after insert (task status) prunes nothing, and opt-in keeps the cost where the benefit is |
| 3 | Size rotation | live size | live size | live size | **live size** (E5: 6–8% above post-VACUUM size; VACUUM costs time and twice the disk) |
| 5 | Archive policy | `archive_after`, age since seal | `archive_age`, age of the chunk's newest row | `archive_after`, age of every id the chunk can hold | **age of the newest row** (rebuilding the index resets seal times; the data's age doesn't). Name it `archive_after='30d'` |
| 6 | Default maintainer | `db maintain` from cron, plus a callable | a background thread under a lease, plus the command | none: `maintain(conn)` from the application's scheduler | **the command and a callable, under a lease**; a thread can come later |
| 7 | Read engine | SQLite the one dialect | same | same | **SQLite the one dialect** (E1, E2). DuckDB only reads and writes Parquet; the sqlite extension isn't needed at all |
| 8 | Raw SQL on a tracking table | writes refused on the handed-out index connection, reads allowed | allowed, warned by an authorizer | allowed: it is the discovery interface | **refuse writes, allow reads** (the functions proposal shows the silent cost of allowing them). See also question 12 |
| 9 | Python floor | 3.14 | 3.14 | 3.14 | **3.14** |
| 10 | Collated stats columns | refused | supported (bound columns take the collation; about 120 engine lines) | refused for now | **refused for now** |
| 11 | Repair while a writer may be live | only under the lease after a stale age | dirty claims that record their owner | only by an operator, with no writer live | **claims that record their owner**, which the engine needs anyway |

Two new questions from building the proposals:

12. **The tracking table's name.** The design settles that the table keeps its name in `index.db`
    as the tracking table. On any raw connection, `SELECT count(*) FROM task` then counts chunks and
    `DELETE FROM task …` unregisters them. Keep the name and refuse writes (question 8), or give
    tracking tables their own names (`_chunks_task`), which changes a settled item.
13. **Loading history.** All three accept ids only near now (or, by id, only into existing
    chunks). Importing old records with their own ids needs a path that registers a chunk for a past
    id range. Is that in scope for the first release?

## Recommendation

**Tables, with the store's write form for single records as an optional layer later.**

- Its reads are the safest of the three. `plan.query` refuses a template without `{where}`, so the
  one silent hazard every proposal shares becomes hard to commit, and `{where:t}` makes joins
  read like ordinary SQL instead of a subquery. `plan.verify` turns the test mode into one call.
- A handle works the same on an ordinary table and a hyper table, so code written before a table
  becomes hyper (HyperShell's task table today) keeps working when it does.
- It needs no record classes, so no metaclass or descriptor tricks and no type-checker friction,
  and nothing in it can turn an insert into an update. The store's `db.write(record)` is the most
  pleasant form for one record; it can sit on top of handles later without changing them.
- The functions shape is the most familiar, but handing the user the raw index connection makes
  the tracking-table name a trap (question 12), and every call repeats the connection and the
  table name.

With it, the answers in the last column above: route by arrival, stats opt-in (not the tables
proposal's every-column default), live size, archive by the newest row's age, the command plus a
callable under a lease, SQLite the one dialect, tracking-table writes refused, collations
refused, claims with owners.

## What phase 3 adds to the engine, whichever is chosen

Every prototype worked around the same gaps: a public `rotate_due` (an idle schedule table never
rotates); the lease; dirty claims with owners and per-chunk repair; bounds carried on plans (for
`latest` with overlapping chunks); tighter bounds recomputed at archive; checking archived chunks'
bounds; a copy of the registration in each chunk's `_meta` and Parquet metadata, so
`rebuild_index` works without `index.db`; a size rotation's new chunk named after the old
chunk's largest id; and one index connection per thread. The functions proposal also found two
races, now fixed in the engine: a losing archiver unlinked the winner's file, and threaded reads
shared one index connection.

## Addendum: after the replica ruling

Every chunk keeps its `.db`, and Parquet is a replica behind `.duckdb()` ([replicas.md](replicas.md)).
The recommendation stays **tables**. The ruling changes these lines above:

- **Question 7 is settled.** SQLite owns every `.db`. DuckDB appears only behind `.duckdb()`.
- **Question 5 becomes a warming policy.** The proposed name is `columnar_after`, measured by the
  age of the newest row. A stale replica is refreshed on demand, so the policy no longer guards
  correctness, and a setting that is too short costs a refresh, not an error. Replicas built for
  sealed chunks are kept.
- **Question 1 narrows.** With nothing frozen, routing by id no longer refuses late rows. They
  land in the old chunk through the dirty cycle. Routing by arrival is still the recommendation:
  a late row then costs one write to the active chunk, not a dirty cycle on a sealed one, a
  widened bound and a stale replica. But the case against routing by id is now cost, not
  failure.
- **The silent hazard does not reach `.duckdb()`.** A session's view holds exactly the plan's
  rows, with the predicate in DuckDB SQL. A predicate DuckDB would not evaluate as SQLite does is
  refused (`NotExactError`).
- **Proposed: drop the `archived` state.** With `version` and `replica` on the tracking row, "has
  a fresh replica" is `replica = version`. A state for it would go stale on the next update. A
  chunk is active, closing or sealed.

For the engine gaps listed above, phase 3 now drops the rewrite path, `ArchivedChunkError`,
loading Parquet into SQLite, and "checking archived chunks' bounds". It adds the `version` and
`replica` columns bumped by the dirty cycle, replica files `{id}.v{version}.pq` with superseded
versions sent to `_deferred`, the backup-then-convert refresh (E10) with streaming as the
fallback, per-session snapshots of live chunks, `.duckdb()` itself, and the warming pass in
maintenance.
