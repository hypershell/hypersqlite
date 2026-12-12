> **Provisional:** the API shown here is under review: names, signatures, row types and read and write forms may change with the interface rulings (all axes). See [interfaces/scenarios.md](interfaces/scenarios.md).

# HyperSQLite

SQLite with time-chunked hyper tables, and Parquet replicas of sealed chunks for analytics.

HyperSQLite is a Python library, not a server. A database is a directory. Its `index.db` holds
your ordinary tables. Each *hyper* table keeps its rows in time-ordered SQLite chunk files named
by a UUIDv7, and the index records per-column bounds for each sealed chunk, so a read visits only
the chunks that can match. The active chunk rotates by size or by schedule. For analytics, sealed
chunks get Parquet replicas that DuckDB queries behind `.duckdb()`. The SQLite chunk stays the
source of truth.

**Status:** a design spike (`0.0.0a0` on PyPI only reserves the name). The library here runs and
is tested, but the API may still change, and there is no release yet.

```python
import hypersqlite

store = hypersqlite.Store('data/site')
store.index.execute(
    'CREATE TABLE task (id BLOB PRIMARY KEY, status TEXT NOT NULL, exit_code INTEGER) STRICT'
)
tasks = store.table('task')
tasks.make_hyper('@daily', stats=['exit_code'], columnar_after='7d')

ids = tasks.insert({'status': 'queued'} for _ in range(100))  # the library mints uuid7 ids
with tasks.update(ids[0]) as conn:
    conn.execute("UPDATE task SET status = 'done', exit_code = 0 WHERE id = ?", (ids[0].bytes,))

failed = tasks.plan(tasks.c.exit_code > 0)  # keeps only chunks whose bounds may match
rows = list(failed.query('SELECT id, status FROM task WHERE {where} ORDER BY id'))

with tasks.duckdb() as duck:  # DuckDB SQL over every row, through Parquet replicas
    duck.execute('SELECT status, count(*) FROM task GROUP BY status').fetchall()

store.maintain()  # rotate, seal, warm replicas, collect files (or `db maintain` from cron)
```

## Documentation

- [docs/guide.md](docs/guide.md) is the user guide. It covers the concepts and how to write,
  read, analyse and operate a store, and lists the rules that keep reads correct.
- [docs/reference.md](docs/reference.md) covers every public call, its arguments and what it
  raises, plus the `db` commands.
- [docs/layout.md](docs/layout.md) describes the files on disk and the guarantees the library
  keeps between them.
- [examples/](examples/) holds three worked examples: a task queue, an event stream and
  operations. Each checks its answers against a plain SQLite database.
- [experiments/](experiments/) holds the measurements behind the design (E1 to E10), each with
  its script.
- [interfaces/](interfaces/) holds the interface proposals that preceded the library, kept as
  the record of the choice.

## Requirements

- Python 3.14 or newer.
- DuckDB 2.0 (installed with the package).
- CmdKit 3.0 (installed with the package): rotation and duration types, and the `db` commands.
- One host. Many processes may share a store, with many readers and one writer at a time per
  chunk, on a local filesystem. SQLite's WAL mode needs shared memory, so a store must not be
  shared across hosts over a network filesystem.

Apache-2.0.
