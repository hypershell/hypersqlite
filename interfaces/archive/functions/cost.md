# Cost of the "functions" proposal

## Library code on top of the engine

The engine (`src/hypersqlite/`) is about 2,450 lines. The prototype here is 597 non-blank lines
in `proto.py` (docstrings, imports and `__all__` included) and 183 in `commands.py`. It runs all
three examples and the `db` commands, but it skips argument validation, error mapping and the
tests the real layer needs, and it reaches into the engine's private methods in one place
(`maintain` uses the writer's `_refresh`, `_due` and `_rotate`).

| Piece | Prototype | Full layer, estimate |
|---|---|---|
| `connect`, `Connection` (state on the subclass, close, the transaction guards) | 80 | 130 |
| Tables and ids: `make_hyper`, `new_id`, `col`, ranges, `chunk_of` | 50 | 80 |
| Writes: `inserting` with routing by id, `updating`, `writing`, `route`, `rewrite`, range checks | 160 | 300 |
| Reads: `plan`, `Chunk`, `explain`, `newest`, test mode | 100 | 160 |
| Operations: `maintain` and its lease, `seal`, `archive` (data-age policy), `check`, `info` | 140 | 230 |
| Imports, `__all__`, module docs | 70 | 80 |
| `db` commands and the `Database` mixin | 183 | 280 |
| **Total** | **about 780** | **about 1,260** |

Tests for that layer: about 1,500 to 2,000 lines more. Routing by id needs its own: late rows
into each chunk state, a block that spans several chunks and fails in each place, ids at a
rotation's millisecond, ids ahead of the clock at the `grace` edge, the oldest chunk, and the
range check on every write path.

There is little to the functions themselves. Most of the layer is routing (about a third of the
write code) and the guards that make a plain `sqlite3.Connection` safe to hand out.

## Engine gaps

The store proposal's [cost.md](../store/cost.md) lists ten. These apply here too: no public
`rotate_due` (the one private use above); `check(repair=True)` clears dirty counts it cannot
judge (this proposal makes that the operator's explicit act instead of working around it); no
check of archived chunks' recorded bounds; the unused `_lease` table (implemented here as in
the store); no way to add a stats column after `make_hyper`; `row_sql` renders unqualified
names (filter in a subquery before joining); `Site.info` has no counts (`info` reads the
tracking table itself). Two of the store's do not: `dirty_since` (nothing here repairs on a
timer) and the site's one `index.db` connection shared by writing threads (here every thread
has its own connection, so its own site).

New gaps found while building this one, about 250 lines of engine work:

| Engine gap | Effect | What the prototype does |
|---|---|---|
| **Two archivers on one chunk can delete its Parquet file.** `Site.archive` checks the chunk's state before it takes the chunk's lock. A second archiver that waited on the lock writes the same target path, fails the `index.db` flip (the first already flipped it), and its error path unlinks the target, which is now the first archiver's registered file. Found by reading `site.py`; reproduced by replaying the interleaving on two `Site`s (the second reads the state before the first flips it): the tracking row said `archived`, and the `.pq` file was gone. | Data loss: the tracking row says archived, the file is gone. | `maintain` holds a lease, so two maintainers never archive at once. A direct `archive(conn)` beside a running `maintain` is not protected; the reference says so. The fix is to re-check the state under the chunk's lock and never unlink a target that is registered. |
| **`ChunkRef.read` looks the table up on the site's one `index.db` connection.** Two threads opening chunks of one plan at once break each other's statements. Seen in the event stream example as `TypeError` from `load_hyper` (a `None` where JSON was expected), about one run in three. The store proposal's `plan.map` has the same exposure. | Intermittent errors (or wrong rows from a reused statement) when reading chunks in threads. | `Chunk.__enter__` takes a per-connection lock while opening, so archived chunks load one at a time; the queries then run in parallel. The fix is to carry `HyperInfo` on the plan, or a per-thread catalog connection. |
| **A size rotation names the new chunk `new_id(now)`, with random low bits.** | Under routing by id, rows minted in the rotation's millisecond split between the old and new chunk (about half take the dirty cycle), and the old chunk can hold ids above the new chunk's id. | Nothing; `route` looks one chunk back for a miss, `newest` uses recorded maxima. The fix is to name the new chunk at `max(id_floor(now), old chunk's largest id + 1)`: one primary-key lookup under the lock it already holds. |
| **No way to register a chunk for a past id range.** | Routing never creates chunks in the past, so history older than the first chunk all goes into the oldest chunk, which never rotates. | Nothing. Needs `register_chunk(table, start)` for backfill. |
| **No retention watermark.** `drop_before` records nothing. | A row inserted later with an id older than the cutoff lands in the oldest remaining chunk: dropped history can come back. | Nothing. A recorded watermark would let routing refuse it. |
| **`archive_after` has one meaning in the engine** (age since seal, in `Site.archive_due`). | This proposal's policy (age of data, from the end of the chunk's range) reuses the column with another rule. | `archive` implements its own rule and never calls `archive_due`. The engine should take the rule, or store a policy name. |
| **`ArchivedChunkError` carries no fields.** | The caller of a refused late insert cannot tell which chunk to rewrite. | Sets `chunks` and `ids` on the instance. |
| **`Site.update` does not say which chunk it chose.** | The range check after an update needs the chunk. | Reads the chunk id from the file's own `_meta` table. |
| **A plan carries no bounds.** | `newest` needs each chunk's key maximum. | Reads them from the tracking table (the discovery interface, used by the library itself). |
| **The engine opens its own `index.db` connections.** | Each user connection means `2 + (hyper tables written)` connections to `index.db` (yours, the site's, one per writer), plus up to 32 cached chunk connections per thread. | Nothing; it is a cost of every thread opening its own connection. |

## What application code can still get wrong

The library cannot parse the application's SQL. Concretely:

1. **SQL broader than the plan's predicate, without `chunk.where`.** The plan is
   `plan(conn, 'task', col('exit_code') == 1)` and the chunk SQL says `WHERE status = 'failed'`
   without `AND {chunk.where}`. Tasks that failed with exit code 2 in a chunk whose recorded
   `exit_code` range is `[2, 2]` are missing from the answer, silently. This is the main hazard
   of every proposal that lets the application write chunk SQL.
2. **Treating the hyper table's name on `conn` as the table.** On the connection the
   application already uses for everything else, `task` is the tracking table.
   `conn.execute('SELECT count(*) FROM task')` returns the number of chunks (7 or 8 in the task queue example, not 3,000).
   `conn.execute('DELETE FROM task WHERE id < ?', (cutoff,))`, written to purge old tasks,
   unregisters every chunk named before the cutoff: those tasks vanish from every read, their
   files become orphans, and nothing complains until `check` (orphans) or someone notices.
   `rebuild` restores them. This is the price of handing out the raw connection (question 8),
   and the one hazard this proposal adds over the store proposal. `UPDATE task SET status = ...`
   fails loudly (no such column), which helps only for updates.
3. **Writing tracking rows on purpose.** A "fix" that narrows `mag_min` makes plans skip rows
   until `check(repair=True)`. Allowed by design; found by `check`.
4. **Late data at volume.** A producer that replays a day of backlog with the original ids pays
   the dirty cycle per block per old chunk (about 330 µs against 75 µs for a one-row block on
   the prototype), holds `index.db` write transactions while doing it, and gets
   `ArchivedChunkError` for anything past `archive_after`. Loud, but late: it shows the first
   time the backlog is older than the policy.
5. **Expecting a multi-chunk block to be atomic.** An `inserting` block with late rows in three
   old chunks is four transactions. A failure after the first three leaves them written; the
   retry fails with `IntegrityError` on those rows (loud), and naive retry code that ignores
   `IntegrityError` drops the rest of the batch (silent). The same holds for `route` followed
   by `writing`.
6. **Relying on strict key order across chunks.** Concatenating chunk results is key order to
   the millisecond of a rotation (and to `grace` for ids supplied ahead of the clock). A reader
   that pages through rows by "last id seen" across chunk boundaries can repeat or skip rows
   from that millisecond. `newest` is exact; nothing forces its use.
7. **Non-uuid7 keys.** A `uuid4` key has random leading bits. Nearly all (any whose first byte
   is above that of today's uuid7s) read as far ahead of the clock and are refused
   (`IdRangeError`, loud). The few that read as past times go to whatever old chunk's range they
   name, reopening a sealed chunk or failing on an archived one, and the error does not say
   "this is not a uuid7" (a real layer should check the version bits).
8. **Inserting rows older than a `drop_before` cutoff** brings dropped history back into the
   oldest chunk (engine gap above). Silent.
9. **Not calling `maintain`.** There is no default maintainer. Nothing seals or archives; reads
   stay correct and get slower; closing chunks pile up in `info`. Silent until it is slow.
10. **Calling `archive(conn)` directly while `maintain` runs elsewhere** can delete an archived
    file (engine gap above). Silent data loss, found later as a missing file. Calling only
    `maintain` avoids it.
11. **`check(repair=True)` with a writer live.** It clears a live writer's dirty count; a later
    plan can prune a chunk holding matching rows. Silent. The function's documentation and the
    command's required `--yes` are the only guard.
12. **Many threads, many connections.** One connection per thread is the stdlib rule and the
    state lives on it, so 16 threads hold 16 sites: 16 DuckDB connections, up to 512 cached
    chunk connections, several `index.db` connections each. "Too many open files" is possible
    on a busy server. Loud.
13. **Forgetting `conn.close()`.** As with `sqlite3`, `with conn:` is a transaction, not a close.
    An unclosed connection keeps its chunk connections open until garbage collection, and a
    process that used DuckDB can leave its `.duckdb-*` scratch folder in the site directory.
14. **Long blocks.** A slow loop inside `inserting` holds the active chunk's write lock: every
    other writer waits, then fails with `database is locked` after `timeout`.
15. **An archive policy shorter than the time rows keep changing.** Updates and late inserts
    then raise `ArchivedChunkError` in production, days after deployment.
16. **DuckDB's `sqlite` extension on a chunk file in the same process** (E2): broken snapshots and
    a lost commit. The library never does this and cannot stop the application doing it.

Loud on their own, and so not on the list: a function called with a transaction open on `conn`
(`HyperError` at once, instead of waiting on its own lock), a write to `index.db` inside a chunk
block (`HyperError`, both rolled back), a connection not made by `connect` (`TypeError`), a key
updated out of its chunk's range (`IdRangeError`), an id more than `grace` ahead of the clock
(`IdRangeError`), a repeated id (`IntegrityError`, because it lands in the same chunk as the
first), a write to an archived row (`ArchivedChunkError`), sharing a connection across threads
(the stdlib's `ProgrammingError`).

## What the test mode catches

`plan(..., prune=False)`, `connect(..., prune=False)` or `HYPERSQLITE_PRUNE=off` makes every
plan keep every chunk and changes nothing else (`chunk.where` included). A test runs each read
both ways and compares, as the task queue example does for its failed-task join.

It catches item 1, and only when the test data has a row that the application's SQL matches,
the predicate does not, and that sits in a chunk the plan prunes. That means test data spread
over several **sealed** chunks (a tiny rotation such as `64K`, then `seal` after the grace has
passed), with values on both sides of the predicate. Live chunks are never pruned, so a test
that never seals proves nothing.

It does not catch items 2 to 16. Item 2 gives the same wrong count in both modes (the tracking
table is not a plan). Ordering (6) is the same in both modes. Write-side and routing mistakes
(4, 5, 7, 8) are not reads. Deployment and concurrency problems (9 to 15) do not show in a
single-threaded test. It says nothing about speed: a predicate on a column without stats prunes
nothing in either mode, which `explain` shows and the comparison does not. Wrong bounds in
`index.db` are found by `check`, not by the test mode.

What a test can add cheaply for routing: insert a row with a supplied id inside a sealed chunk's
range and assert `chunk_of` names that chunk and a plan on that id finds it there, as the task
queue example does at its end.
