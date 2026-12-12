# Cost of the "tables" proposal

Three costs: the library code this design implies on top of the engine, what application code
can still get wrong that the library cannot catch, and what the test mode catches.

## Library code

The prototype (`proto.py`) is 976 lines, 768 of them code (docstrings, comments and blank lines
left out); the `db` commands (`commands.py`) are 348 lines, 189 of them code. Together they run all
three worked examples. They skip what a library cannot: retries after races, argument validation,
per-chunk repair, claims inside the engine's transactions, configuration, and edge cases.

Estimate for the full layer, in code lines, on top of the engine as built:

| Part | Lines | Notes |
|---|---|---|
| `Store`, `Table`, columns, policies, `make_hyper` and `set_policy` | 200 | policy columns move into `_hyper` |
| Writes: `insert`, `batch` with the id check, `update`, `update_many`, `rewrite` | 250 | a batched row locator for `update_many` |
| Plans: `Plan`, `Chunk`, template rendering and its checks, `query`, `merge`, `latest`, `map`, `verify`, `explain`, test mode | 350 | |
| Maintenance: lease, thread lifecycle, the pass, archive by data age | 250 | |
| The authorizer and its warning | 40 | |
| `info` and its text form | 80 | |
| `db` commands and mixins | 300 | |
| Errors, settings, glue | 60 | |
| **Layer total** | **about 1,500** | |
| Engine changes (listed below) | about 400 | claims and per-chunk repair 150, collations 120, `rotate_due` 40, bounds on plans 30, policy columns 30, tightening bounds at archive 30 |
| Tests | about 1,500 to 2,000 | the layer's own, plus property tests of the helpers against a plain table |

So about 1,900 lines of library code, plus tests of about the same size.

### Engine gaps found while building the prototype

The prototype never edits the engine. Each gap below is filled in `proto.py` (marked
`ENGINE GAP`) or noted as a sketch.

1. **No id policy.** The engine accepts any key into the active chunk. The tolerance check is
   built in the prototype's `batch`; `_hyper` has no column for `id_tolerance`, so the prototype
   keeps it, and `archive_age`, in a `_policy` table of its own.
2. **`archive_after` counts from the seal.** The engine's `archive_due` uses the seal time, which
   `rebuild_index` resets to now. The prototype archives by the key's recorded maximum instead.
3. **No public `rotate_due`.** Only a writer's insert rotates, so an idle schedule table keeps its
   active chunk open, and it is never sealed or archived. The prototype calls `Writer` internals.
4. **The `_lease` table has no code.** The prototype implements the lease.
5. **The dirty count has no owner, and repair zeroes it.** `check(repair=True)` repairs every
   broken or dirty chunk of a table or none, and sets `dirty = 0` unconditionally (E6 notes this).
   Claims must be written in the `dirty + 1` and `dirty - 1` transactions, and repair must go per
   chunk and set `dirty` to the count of live claims. The prototype writes claims in separate
   transactions (two more per `update`) and refuses a whole table's repair while any dirty chunk has
   a live claim. The engine's own writes (`drop_before` through `write_chunk`, `rewrite`) record no
   claims in the prototype.
6. **Collations.** `make_hyper` refuses every `TEXT` stats column if `COLLATE` appears anywhere in
   the table, and several places compare bounds in `BINARY`; `questions.md` (10) lists the changes.
   The prototype leaves collated `TEXT` columns without stats.
7. **Plans do not carry bounds.** `ChunkRef` has no key maximum; `Plan.latest` needs it to skip
   chunks. The prototype reads it from the tracking table.
8. **One index connection per site, shared by threads.** Opening a chunk for reading uses it, so
   `Plan.map` serializes the opens (the queries still run in parallel), and the maintenance thread
   opens a `Site` of its own. A per-thread index connection for reads would fix both.
9. **Archiving keeps widened bounds.** Bounds only widen after the seal, and `archive` records no
   new ones, so a lifecycle column's loose bounds outlive the changes that loosened them. Archiving
   already reads every row; recomputing exact bounds there costs one scan (E7).
10. **Chunk ids are not monotonic within a millisecond.** `new_id(when)` fills the low bits at
   random, so size-rotated chunks minted in the same millisecond (seen with a frozen test clock) do
   not sort in creation order. Nothing here depends on that order for correctness; `latest` checks
   bounds, not order.
11. **`make_hyper` moves the chunk file into place before it writes the catalog.** A failure in
   the catalog step (such as too many tracking columns) leaves an orphan chunk file.
12. **A plan read after its chunk is archived and collected** raises `HyperError` ("plan again").
   The helpers could plan again themselves; the prototype does not.

## What application code can still get wrong

The library writes no SQL for the application's reads; it fills in `{where}`. These mistakes give
wrong answers or slow ones, and the library cannot see them.

**Templates that do not imply the predicate.** `WHERE status = 'failed' OR {where}`, or `{where}`
inside a subquery, reads rows the plan never promised, so the answer changes with pruning: rows in
pruned chunks are missed. The library checks only that `{where}` is present and parameters are
named. `verify` and test mode find it when the test data puts matching rows in prunable chunks.

**Combining per-chunk results wrongly.** `query` returns each chunk's rows in turn. The application
must combine them:

- a mean as the mean of per-chunk means (correct: sum the sums and the counts, as
  `examples/event_stream.py` does);
- `LIMIT 10` through `query`, which gives ten rows per chunk, not ten (use `latest`, or `merge` and
  stop);
- `ORDER BY` through `query`, which orders within chunks only (use `merge`);
- `count(DISTINCT x)` summed over chunks, which counts a value once per chunk it appears in;
- a `GROUP BY` combined by overwriting instead of adding.

Test mode does not catch these: the answer is wrong the same way with pruning on and off, because
chunks with no matching rows contribute nothing to either.

**Joining two hyper tables.** A chunk connection holds one chunk of one hyper table; `idx.other`
names the other's tracking rows (warned, on read connections). The application must plan the
second table itself, for example by collecting keys from the first and planning the second with
`isin`. Nothing joins hyper tables for it.

**Writes that reach too far or not far enough.**

- An `UPDATE` without `WHERE id = ?` inside `update(id)` changes every row of that chunk.
- An `UPDATE ... WHERE client = 'c1'` inside `batch()` changes rows in the active chunk only; rows in
  older chunks stay as they were. The interface offers no update by predicate across chunks, on
  purpose (it would reach archived chunks); the application plans the ids and uses `update_many`.
- Updating a key moves a row in time; the bounds widen to cover it, and the row stays in its chunk.
- A write context held open for long blocks other writers of that chunk, keeps the chunk in every
  plan (dirty), and keeps repair waiting (a live claim).

**Policies that contradict the workload.** An `archive_age` shorter than the time rows keep
changing makes `update` raise `ArchivedChunkError` in production (loud). An `id_tolerance` raised
for a load and never lowered loosens time-range pruning for good (quiet).

**Reading as if a plan were a snapshot.** A plan fixes the chunk list, not the data. A long read
across many chunks sees each chunk as of the moment it opens it; rows that land in a chunk created
after the plan are not seen.

**Types in the application's own parameters.** The plan binds keys as 16-byte blobs; an
application that binds a `uuid.UUID` gets a `sqlite3` error (loud), and one that binds the key's
text form gets no rows (quiet).

What the library does catch: unknown columns in predicates (at once, through `table.c` or `plan`),
templates without `{where}`, positional parameters, rows out of order in `merge` and `latest`, ids
outside the tolerance, writes aimed at archived chunks, raw SQL on tracking rows (warned), and a
stale handle writing to a table that has become hyper.

## What the test mode catches

Test mode (`Store(..., test_mode=True)` or `HYPERSQLITE_TEST_MODE=1`) makes every plan keep every
chunk and makes `latest` read every chunk. `Plan.verify` runs one template both ways and compares.

It catches:

- templates that do not imply the plan's predicate, when the data puts a matching row in a chunk
  pruning would drop;
- bounds that fail to cover their rows (an engine bug, or tracking rows edited by hand), on any read
  whose rows fall outside the recorded bounds;
- mistakes in `latest`'s skipping, since test mode reads everything.

It does not catch:

- wrong combination of per-chunk results (above): wrong in both modes alike;
- missing pruning: test mode hides it. Assert on `plan.pruned` or read `explain()` instead (the
  task-queue example asserts that the failed-task plan prunes);
- anything about archived chunks unless the test data has them: use an injected clock and a short
  `archive_age`, as `examples/event_stream.py` does;
- concurrency: writers racing readers, a plan read after its chunk is collected, a maintainer and
  a writer at once;
- the application's write SQL;
- collation mismatches, while collated columns carry no stats.

`verify` reads every chunk and runs the query twice, so it belongs in tests, not in production code.
