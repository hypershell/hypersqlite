# Experiments

Each experiment is a script and the result it recorded: `eN_name.py` writes `eN_name.md` beside it.
They answer the questions the design leaves to evidence, and the interface proposals cite them.

Run one from the repository root:

```sh
uv run python experiments/e1_pushdown.py
```

Data goes under a scratch directory on local disk: `$HYPERSQLITE_SCRATCH`, or a fresh temporary
directory when that is unset. DuckDB loads its `sqlite` extension from
`$HYPERSQLITE_DUCKDB_EXTENSIONS` when set, and never installs anything on its own.

E1–E3, E5, E7–E10 and E11 use stdlib `sqlite3`, `duckdb` and `hypothesis` directly (E11 borrows
the library's chunk URI and SQL functions); E4, E6 and E12 measure the library itself. E13–E19 belong to the ORM exploration round: they use the prototype in `interfaces/orm/orm_proto/`
(not the API) and the `orm` dependency group (`uv sync --group orm`). Shared helpers (scratch space, DuckDB connections that never install or autoload,
the task-chunk fixture, timing, result writing) live in `_common.py`. E26–E28 probe a chunk map
for lookups by a stable id in an append-only store of versions: they use the prototype in
`chunk_map.py` (not the API), built on the library. E29–E34 measure the map the library builds
for a `Mapped` column; their shared store and helpers are in `_maps.py`. Large fixtures are built
once under `$HYPERSQLITE_SCRATCH/fixtures/` and reused; delete that directory to rebuild them.
`HYPERSQLITE_STORAGE` sets the disk description printed in each result's environment table.
Paths under the scratch directory appear as `$SCRATCH` in the results.

| Script | Question | Size knob |
|---|---|---|
| `e1_pushdown.py` | Does DuckDB's sqlite extension push predicates into SQLite and use its indexes? | `E1_ROWS` |
| `e2_concurrency.py` | A writer and a long DuckDB scan on one WAL chunk, in two processes and in one | `E2_ROWS`, `E2_SOAK`, `E2_PARTS` |
| `e3_uuid_order.py` | Do uuid7 order and comparison agree across Python, SQLite, DuckDB and Parquet? | `E3_EXAMPLES` |
| `e4_rotation.py` | Rotation under contention: N writer processes, size and schedule policies | `E4_PROCS`, `E4_SECONDS`, `E4_REPEATS`, `E4_MINUTE`, `E4_SIZE` |
| `e5_size.py` | Which size measure to rotate on; cost of `VACUUM` and `incremental_vacuum` | `E5_ROWS` |
| `e6_stats.py` | Keeping a sealed chunk's bounds: triggers against recompute on exit; crash safety | `E6_ROWS`, `E6_BUDGET`, `E6_PASSES`, `E6_CRASH_ROWS` |
| `e7_bounds.py` | Cost of per-column min, max and NULL count at seal | `E7_ROWS` |
| `e8_conversion.py` | SQLite to Parquet and back; type inference; one view over both | `E8_ROWS` |
| `e9_offline.py` | Loading the sqlite extension with no network | |
| `e10_replicas.py` | Parquet replicas: refreshing a live chunk by each route, many chunks in parallel, one view over 50 | `E10_LIVE_ROWS`, `E10_REPEATS`, `E10_CHUNKS`, `E10_CHUNK_ROWS`, `E10_PROCS`, `E10_FILES`, `E10_VIEW_ROWS` |
| `e11_temp_view.py` | Can a TEMP view per chunk connection hide the table and carry the plan's predicate? Index use, cost, literal rendering | `E11_ROWS`, `E11_CHECK_ROWS`, `E11_PAIRS`, `E11_OPENS`, `E11_VALUES` |
| `e12_maintenance_thread.py` | Does refreshing replicas in a thread of the writing process stall its inserts? | `E12_CHUNKS`, `E12_CHUNK_ROWS`, `E12_SECONDS`, `E12_BATCH` |
| `e13_typed_columns.py` | Can a msgspec.Struct model type its class attribute as an expression for pyright and mypy, at no cost to msgspec? | `E13_NUMBER` |
| `e14_rows_into_structs.py` | The cheapest path from a chunk cursor to a list of Structs, and its time under the GIL | `E14_SIZES`, `E14_BUSY_ROWS`, `E14_BATCH` |
| `e15_chunk_executor.py` | The chunk executor at 1–8 workers: scans, partial aggregates, newest N, get; its cost to a writer; the asyncio bridge; the free-threaded build | `E15_ACTIVE_ROWS`, `E15_BATCH`, `E15_CALLS`, `E15_CHUNKS`, `E15_CHUNK_ROWS`, `E15_KEYS`, `E15_RENDER`, `E15_REPEAT`, `E15_SECONDS`, `E15_WORKERS` |
| `e16_operator_rules.py` | Do the planner's operator rules agree with one SQLite file, on SQLite chunks and on DuckDB replicas? Where do the engines disagree? | `E16_EXAMPLES`, `E16_HOURS`, `E16_PER_HOUR` |
| `e17_known_updates.py` | Updates that name their values: bounds widened before the write; a bulk set broken part-way | `E17_UPDATES`, `E17_PER_HOUR` |
| `e18_scope_service.py` | The scope from a JWT through five Litestar routes: does it reach every path, can a caller get around it, what does it cost? | `E18_REQUESTS` |
| `e19_hatch_tstrings.py` | Raw DuckDB SQL as a t-string: can a value reach the SQL text, or the SQL reach rows around a scope? What does it cost? | `E19_PER_HOUR`, `E19_HOURS`, `E19_RUNS`, `E19_EXAMPLES` |
| `e20_scale.py` | At 10^3 to 10^5 chunks: do `get` and `set` by key stay constant? Where do SQLite partials and DuckDB replicas cross, and where does a pool pay? | `E20_CHECKPOINTS`, `E20_SMALL_ROWS`, `E20_KEYS`, `E20_SETS`, `E20_RUNS`, `E20_SIZES` |
| `e21_routing.py` | With DuckDB's threads capped at the store's maximum, where do SQLite partials and DuckDB cross, and what are the routing rule's numbers? What would a split plan gain on a window that reaches the live chunk, and what does the split as built do? | `E21_SIZES`, `E21_RUNS` |
| `e22_write_grid.py` | What do `set_many` and the block save over one-row calls? What does a delete in a sealed chunk cost against a set? | `E22_SIZES`, `E22_RUNS`, `E22_CALLS` |
| `e23_scoped_routing.py` | For a role whose scope hides rows, the aggregate's route comes from the time window: on E21's points where DuckDB won, does it still win under an owner scope keeping 1% or 10% of the rows, with the scope column indexed and not? | `E23_POINTS`, `E23_RUNS` |
| `e24_backup_copies.py` | For a backup: are two backup-API copies of one chunk version the same bytes? Which zstd level? What does a naive restore of a chunk sealed during the copy do? | `E24_ROWS`, `E24_LEVELS` |
| `e25_backup_cost.py` | What does a backup cost: the first, one with nothing changed, one after a seal (time, bytes, requests, the share of `index.db`)? What do a restore and `check` after it cost, and how long is the window in which later rows may land in a backup? | `E25_CHUNKS`, `E25_ROWS`, `E25_NODES` |
| `e26_map_size.py` | What does a chunk map cost: pairs against versions, bytes a pair as stored and packed, the work after a seal and the lock it holds, what every backup carries; and the trade between the size of a map chunk, the map chunks a lookup asks, and backup bytes? Pairs in a hyper table and in `index.db` | `E26_SIZES`, `E26_CHUNKS`, `E26_BODY`, `E26_BACKUP_CHUNKS`, `E26_BACKUP_ROWS`, `E26_SHAPES` |
| `e27_map_lookups.py` | At 10^3 to 10^5 chunks, a lookup by stable id (the latest version, the latest five, every version) through a map of 1 to 256 chunks or one table in `index.db`, against today's read of an indexed column; cold and warm | `E27_CHECKPOINTS`, `E27_ROWS`, `E27_MAPS`, `E27_REPS`, `E27_SLOW`, `E27_SHAPES`, `E27_REPORT` |
| `e28_map_gate.py` | Does a chunk map's gate keep every answer the same as the read without it: a stop before the mark, writes into sealed chunks, `drop_before`, seals during reads, `rebuild_index`, a lost `index.db`? | `E28_CHUNKS`, `E28_ROWS`, `E28_SAMPLE`, `E28_SOAK` |
| `e29_map_lookups.py` | Built into the library, what does a lookup by a mapped column cost at 10^3 and 10^5 chunks through a map of 1 to 256 chunks, cold and warm, against the same store with maps off; are the answers the same? | `E29_CHECKPOINTS`, `E29_MAPS`, `E29_REPS`, `E29_SLOW`, `E29_SHAPES`, `E29_REPORT` |
| `e30_map_backup.py` | E25's three backups with a mapped table against the same rows with no map; after a restore, are the map's pairs and marks kept, and what does the next pass write? | `E30_CHUNKS`, `E30_ROWS`, `E30_JOBS`, `E30_NODES` |
| `e31_map_pass.py` | The pass after a seal for chunks of 100,000 versions: listing, writing the pairs (synced), marking, and the locks each holds; and what the sync costs | `E31_ROWS`, `E31_CHUNKS`, `E31_BODY`, `E31_SHAPES` |
| `e32_map_growth.py` | What does a map grow by when rows change in sealed chunks, and what would a pass that skipped pairs already held save? | `E32_CHUNKS`, `E32_ROWS`, `E32_ROUNDS`, `E32_TOUCH`, `E32_EDITS`, `E32_SHAPES` |
| `e33_map_rebuild.py` | What does a map hold after `rebuild_index` and after a lost `index.db`, what does a lookup read before the next pass, and what does that pass write again? | `E33_CHUNKS`, `E33_MAPS`, `E33_LOST` |
| `e34_map_lists.py` | For the latest version of each of many things, what does one list read through the map save over a lookup at a time, and what do both cost with maps off? | `E34_CHECKPOINTS`, `E34_MAPS`, `E34_COUNTS`, `E34_OFF_BUDGET` |

| `e35_write_rate.py` | How many rows a second does `insert_many` append, by batch size, as a table grows to 10^8 rows, by marker and by writers, against one plain SQLite file; before and after a change, by label | `E35_PHASES`, `E35_SECONDS`, `E35_SIZES`, `E35_GROW`, `E35_SLAB`, `E35_WRITERS`, `E35_SECONDS_W`, `E35_LABEL`, `E35_FIRST`, `E35_REPORT` |
| `e36_uuid_columns.py` | Does a `Stat` column of uuid7 values prune `==`, `isin` and ranges at 10^3 and 10^4 chunks, with the same rows on DuckDB, and what does an insert unless present cost and read? | `E36_CHECKPOINTS`, `E36_ROWS`, `E36_BATCH`, `E36_REPS`, `E36_UID_LAG`, `E36_TASK_LAG`, `E36_REPORT` |
| `e37_offload_probes.py` | Can DuckDB read a sealed chunk's replica from the backup target it rests in, what does `httpfs` take, what does a remote read cost and ask for, and can DuckDB be held to the target under a scope? | `E37_ROWS`, `E37_REPS`, `E37_S3_ENDPOINT`, `E37_S3_BUCKET`, `E37_S3_ACCESS_KEY`, `E37_S3_SECRET_KEY`, `E37_EXTENSIONS` |
| `e38_key_walk.py` | Does a read after a key with an equality on an indexed column, the idle poll of a reader that follows a table, cost what it costs without the equality, and does a read the column's index serves better keep it? | `E38_ROWS`, `E38_REPS` |
| `e39_read_guard.py` | Under a scope, does a value a caller controls read back exactly through the guarded view, and what does the guard cost a held connection, a chunk open and a change of scope? | `E39_ROWS`, `E39_REPS` |
| `e40_offloaded_reads.py` | Through the library, what does each kind of read cost and ask of the target with half of a store's chunks offloaded, to a directory and to an S3-compatible server, beside every chunk local, and are the rows the same? | `E40_ROWS`, `E40_CHUNKS`, `E40_REPS`, `E40_S3_ENDPOINT`, `E40_S3_BUCKET`, `E40_S3_ACCESS_KEY`, `E40_S3_SECRET_KEY` |

`exclusive_check.py` is not an experiment but a check to run on a filesystem before the
one-process mode (`exclusive=True`) is used there: writes, a kill, a reopen and `check()`, in
rounds (`uv run python experiments/exclusive_check.py PATH [ROUNDS] [SECONDS]`).

`e3_uuid_order.py` is also a property test: `.venv/bin/pytest experiments/e3_uuid_order.py`.
