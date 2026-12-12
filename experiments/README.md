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
