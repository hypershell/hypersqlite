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

E1–E3, E5 and E7–E10 use stdlib `sqlite3`, `duckdb` and `hypothesis` directly; E4 and E6 measure
the library itself and import `hypersqlite`. Shared helpers (scratch space, DuckDB connections that never install or autoload,
the task-chunk fixture, timing, result writing) live in `_common.py`. Large fixtures are built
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

`e3_uuid_order.py` is also a property test: `.venv/bin/pytest experiments/e3_uuid_order.py`.
