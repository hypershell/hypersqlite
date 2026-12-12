# On disk, and the guarantees between the files

What a store directory holds, and the invariants the library keeps between `index.db`, the chunk
files and the replicas. This is for operators, for tools, and for anyone reviewing the design. You
need none of it to use the library.

```text
site/
  index.db                       ordinary tables, the library's tables, one tracking table per hyper table
  task/                          one folder per hyper table
    019b8d3a-3200-79ed-….db      a chunk (every chunk keeps its .db for life)
    019b8d3a-3200-79ed-….v3.pq   a replica of that chunk, built from version 3
  .tmp-019b…/                    a DuckDB session's private snapshots (removed when it closes)
  .duckdb-…/                     DuckDB's spill directory for this process
```

## index.db

The application's ordinary tables, plus:

| Table | Holds |
|---|---|
| `_hyper` | One row per hyper table: key, rotation, stats columns, grace, `columnar_after`, `id_tolerance`, schema version, the recorded `CREATE TABLE` and `CREATE INDEX` statements, and when it was made hyper. |
| `<table>` | The tracking table, named after the hyper table. One row per chunk (described below). A partial unique index allows exactly one `active` row. |
| `_deferred` | Files to delete once their grace has passed: superseded replicas and dropped chunks. |
| `_claim` | One row per write context holding a closing or sealed chunk: table, chunk, host, process id, start time. |
| `_lease` | Named leases (`maintain`): owner and expiry. |

A tracking row has these columns:

- `id`: the chunk's UUIDv7.
- `state`: `active`, `closing` or `sealed`.
- `version`: the number of committed write cycles since the seal.
- `replica`: the version the kept replica was built from, or NULL.
- `dirty`: the number of open write cycles.
- `rows`, `bytes`: set at the seal.
- `created`, `closing`, `sealed`, `replicated`: times.
- For each stats column `c`: `c_min`, `c_max` and `c_nulls`. Bound columns take the declared type
  of their source column, so `c_min < ?` converts its parameter exactly as `c < ?` does on the rows.

## A chunk

A chunk is an ordinary SQLite database in WAL mode with `auto_vacuum = INCREMENTAL`. It holds:

- **The table**, under its own name, created from the recorded DDL, with its indexes.
- **`_meta`**: its table, its chunk id, its state, the schema version, and the table's whole
  registration as JSON. `rebuild_index` can restore `_hyper` from the newest chunk.
- **`_bounds`** (sealed chunks): per stats column, the minimum, maximum and NULL count.
- **Triggers** (sealed chunks): after each insert, and after each update of a stats column, they
  widen `_bounds` to cover the new value. They never narrow them.

## A replica

A replica is a zstd Parquet file, `{chunk}.v{version}.pq`, beside the chunk, with rows in key
order. It is built from a private copy of the chunk taken in one step with SQLite's backup API, so
it is one point in time, and that copy is converted by DuckDB's `sqlite` extension (or by streaming
rows through Python). Its key-value metadata names the table, the chunk, the version, the schema
version and the registration.

## Invariants

1. **One active chunk per table.** A rotation swaps `active` to `closing` and registers the new
   chunk in one `index.db` transaction.
2. **A chunk's recorded bounds cover its rows** whenever it is sealed and not dirty. At the seal
   they are exact, computed in one scan. After that, the triggers widen `_bounds` inside each write
   transaction, and the release step copies them to the tracking row. A refresh of a rewritten
   chunk recomputes them exactly from its snapshot, and records them only if the version is
   unchanged.
3. **A plan keeps every chunk whose bounds are not known**: every active, closing or dirty chunk.
   Pruning reads only sealed, clean rows of the tracking table, in SQL, so SQLite's comparison rules
   decide.
4. **The dirty cycle.** A write to a closing or sealed chunk runs in three steps:
   1. In one `index.db` transaction it increments `dirty` and inserts a `_claim` row with the
      process's host and pid.
   2. It writes the chunk in its own transaction.
   3. In one `index.db` transaction it copies `_bounds`, decrements `dirty`, deletes the claim and,
      if the write committed, increments `version`.

   A process that dies between the first and last steps leaves `dirty` raised and its claim
   behind. Every plan keeps the chunk, and `check --repair` clears the claim once the process is
   gone.
5. **A replica is fresh** when `state = 'sealed'`, `dirty = 0` and `replica = version`. A refresh
   reads the version, copies the chunk, checks the version again, builds the file, and records
   `replica = version` only where the version is still the same (compare-and-set). The replica it
   supersedes is queued in `_deferred`. A write that overlaps a refresh therefore never gets
   recorded as fresh.
6. **Files are deleted only after grace.** Dropped chunks and superseded replicas go to
   `_deferred` with a time, and `gc` deletes them after that time, so a reader that planned just
   before the change can finish.
7. **Inserted ids lie within `id_tolerance` of now.** A TEMP trigger on the active chunk's
   connection compares each new key with a window, during `Writer.insert` only, and aborts the
   statement if the key falls outside it.
8. **The application's `index.db` connection cannot write bookkeeping.** An SQLite authorizer on
   `store.index` refuses inserts, updates, deletes and DDL on tracking tables and library tables.

## Concurrency

- Many processes on one host may share a store, through SQLite's WAL locking.
- Writes to one chunk are serialized by SQLite.
- `index.db` transactions are short and use `BEGIN IMMEDIATE`.
- A writer process keeps a per-thread cache of open chunk connections.
- Each thread uses its own connection to `index.db`.
- Maintenance runs under the lease, so at most one process seals, warms and collects at a time.
  Writers and readers never need the lease.
