# Cost of the "store" proposal

## Library code on top of the engine

The engine (`src/hypersqlite/`) is about 2,450 lines. The prototype here is 607 non-blank lines
in `proto.py` (docstrings included) and 181 in `commands.py`. It runs all three examples, but
it skips validation, thread safety and error mapping that the real layer needs, and it reaches
into the engine's private methods in four places.

| Piece | Prototype | Full layer, estimate |
|---|---|---|
| `Record`, `Column`, `values`, `records` | 60 | 150 |
| `open`, `Store`, the guarded `index()` connection | 90 | 150 |
| Writes: `write`, `insert` (minting, tolerance, duplicate check), `update` batches, `rewrite`, the key-column guard | 160 | 300 |
| Reads: `Plan`, `Chunk`, `map`, `merged`, `latest`, test mode | 110 | 200 |
| Operations: `maintain`, lease, stale-dirty repair, `check`, `info` | 190 | 250 |
| `db` commands and the `Database` mixin | 181 | 300 |
| **Total** | **about 790** | **about 1,350** |

Tests for that layer: about 1,500 to 2,000 lines more (each write path against archived,
sealed, closing and active chunks; the tolerance edges; the lease; the commands).

The engine needs these additions, about 350 to 400 lines. The prototype works around each one.

| Engine gap | What the prototype does instead |
|---|---|
| No public `rotate_due(table)`: an idle scheduled chunk rotates only when something is inserted. | `maintain` calls the engine writer's private `_refresh`, `_due`, `_rotate`. |
| No `dirty_since`: a dirty count carries no time, so "stale" cannot be told apart from "busy". | Keeps a `_dirty_seen` table of when maintenance first saw each chunk dirty. It cannot see a count that dropped to 0 and rose again between runs. |
| `check(repair=True)` clears every dirty count, live or not, and has no per-chunk repair. | `_repair` recomputes one chunk's bounds itself (using the private `_chunk_row` and `_duckdb`), clearing dirty only when stale. |
| `check` verifies sealed chunks only, not archived chunks' recorded bounds against their Parquet file. | Nothing. |
| The `_lease` table exists, with no code using it. | `Store.lease` implements it. |
| No lookup of many ids at once, and no unique key across chunks. | `update` and the supplied-id check probe each candidate chunk with `IN (...)`. |
| `Site` keeps one `index.db` connection that its write paths use for transactions, so two threads writing through one site can collide. | Documented: one store per writing thread. |
| `Site.info(table)` is the registration only. | `Store.info` counts and measures chunks itself. |
| No way to add a stats column after `make_hyper`. | Nothing. |
| `row_sql` renders column names unqualified. | Documented: filter the hyper table in a subquery before joining. |

## What application code can still get wrong

The library cannot parse the application's SQL, so it cannot check that the SQL does what the
plan assumes. Concretely:

1. **SQL broader than the plan's predicate, without `chunk.where`.** The plan is
   `db.plan(Task, Task.exit_code == 1)`, and the SQL in each chunk is `WHERE status = 'failed'`
   without `AND {chunk.where}`. Suppose a stretch of tasks all failed with exit code 2, filling
   a chunk whose recorded `exit_code` range is `[2, 2]`. The plan prunes that chunk, so those
   failed tasks are missing from the answer, silently. `AND {chunk.where}` makes it correct whatever the SQL. This is the
   main hazard of the whole design (and of every proposal that lets the application write the
   chunk SQL).
2. **Assuming chunk order is key order.** Rows route by arrival, so chunk id ranges overlap by
   up to `grace`. Reading chunks in plan order and concatenating gives rows slightly out of key
   order at every chunk boundary; stopping after the first chunk with enough rows gives a wrong
   "latest N". `plan.merged` and `plan.latest` handle it; nothing forces their use.
3. **A `latest` fetch that does not return the chunk's newest rows** (`LIMIT 10` without
   `ORDER BY id DESC`). The helper sorts what it is given; it cannot know what was left out.
4. **Write SQL that touches more than the record.** Inside `db.write(task)`,
   `UPDATE task SET status = 'cancelled' WHERE client = 'alpha'` changes that client's tasks in
   one chunk only. It looks like a table-wide update and is not. The library refuses only an
   update of the key column.
5. **Inserting ids the store did not see.** Inside `db.insert(batch)`, the SQL can insert any
   row, with any id. Only the ids of the records passed in are minted or checked. A `uuid4`
   key (not time-ordered) lands in the active chunk, widens its recorded id range to cover
   almost everything, and makes time-range plans keep that chunk forever. Nothing reports it.
6. **Reusing a record object.** After `db.write(task)` sets `task.id`, writing the same object
   again is an update. Code that reuses one object to insert many rows gets `KeyError`s (loud)
   or, if its SQL is an `UPDATE`, overwrites the first row (silent).
7. **Long transactions on `index.db`.** A `with db.index():` block left open (a slow loop
   inside it) holds the index write lock: no process can rotate a chunk or start a write to a
   closed chunk until it ends. Other writers then fail with `database is locked` after
   `busy_timeout`. The same holds, per chunk, for a long write context on the active chunk.
8. **An archive policy shorter than the time rows keep changing.** Updates then raise
   `ArchivedChunkError` in production, days after deployment. It is loud, but late.
9. **Expecting a batch update to be atomic.** `db.update(records)` is one transaction per
   chunk; a failure in the third batch leaves the first two written.
10. **One store shared by threads that write** (the engine gap above): `cannot start a
    transaction within a transaction`, loud.
11. **DuckDB's `sqlite` extension on a chunk file in the same process** (E2): broken snapshots
    and a failed commit. The library never does this, and cannot stop the application doing it.
12. **Type checkers.** Under `dataclass_transform`, a checker reads `Task.exit_code` as
    `int | None`, so `Task.exit_code == 1` looks like a `bool`, and passing it to `plan` is
    flagged. Code that type-checks strictly needs `# type: ignore` there, or a helper such as
    `hypersqlite.col(Task.exit_code)` that a real package would add. A misspelt column fails at
    import time (`AttributeError`), so runtime safety is fine.
13. **Not running maintenance.** Without `db maintain`, nothing seals or archives. Reads stay
    correct and get slower; `db info` shows closing chunks accumulating.

Loud on its own, and so not on the list: joining without a subquery when the other table has a
column of the same name (`ambiguous column name`), updating the key (`not authorized`), writing
to a tracking table through `db.index()` (`not authorized`), writing to an archived row
(`ArchivedChunkError`), a supplied id far from now (`IdRangeError`), a repeated supplied id
(`IntegrityError`).

## What the test mode catches

`with db.test_mode():` (or `HYPERSQLITE_PRUNE=off`) makes every plan keep every chunk and
changes nothing else. A test runs each read twice, pruned and not, and compares, as the task
queue example does for its failed-task join.

It catches item 1, and only when the test data contains a row that the application's SQL
matches, the plan's predicate does not, and that sits in a chunk the plan prunes. In practice
that means test data spread over several **sealed** chunks (a tiny rotation such as `64K`, then
`db.seal()` after the grace has passed), with values on both sides of the predicate. Live chunks
are never pruned, so a test that never seals proves nothing.

It does not catch items 2 to 13. Ordering bugs (2, 3) give the same wrong answer in both modes.
Write-side mistakes (4 to 6, 9) are not reads. Locking, policy and deployment problems (7, 8, 10,
11, 13) do not show in a single-threaded test. It also says nothing about speed: a predicate
on a column without stats prunes nothing in either mode, which `plan.explain()` shows and the
comparison does not. Wrong bounds in `index.db` (a bug, or an outside program) are found by
`db check`, not by the test mode.
