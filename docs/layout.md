> **Provisional:** the files and tables are settled; the id guard (invariant 7) and the maintenance lease may change with the supplied-id question and the maintenance default (axis 10). See [interfaces/scenarios.md](../interfaces/scenarios.md).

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
| `<table>` | The tracking table, named after the hyper table. One row per chunk (described below). A partial unique index allows exactly one `active` row. Other indexes find the live chunks, the dirty ones, and the chunks that can hold a key (E20). |
| `_deferred` | Files to delete once their grace has passed: superseded replicas and dropped chunks. |
| `_claim` | One row per write context holding a closing or sealed chunk: table, chunk, host, process id, start time. |
| `_lease` | Named leases (`maintain`): owner and expiry. |

A tracking row has these columns:

- `id`: the chunk's UUIDv7.
- `state`: `active`, `closing` or `sealed`.
- `version`: the number of write cycles since the seal. Every cycle counts, committed or not.
- `replica`: the version the kept replica was built from, or NULL.
- `dirty`: the number of open write cycles.
- `rows`, `bytes`: set at the seal.
- `created`, `closing`, `sealed`, `replicated`: times.
- For each stats column `c`: `c_min`, `c_max` and `c_nulls`. Bound columns take the declared type
  of their source column, so `c_min < ?` converts its parameter exactly as `c < ?` does on the rows.
- `reach`: the largest key maximum of any chunk whose key minimum is at or before this one's. Two
  triggers keep it whenever key bounds are written. It never decreases in key-minimum order, so a
  key lookup searches one short stretch of an index on the key minimum, and newest N reads sealed
  chunks by `reach` descending and stops early. Both stay flat as chunks grow (E20).

## A chunk

A chunk is an ordinary SQLite database in WAL mode with `auto_vacuum = INCREMENTAL`. It holds:

- **The table**, under its own name, created from the recorded DDL, with its indexes.
- **`_meta`**: its table, its chunk id, its state, the schema version, and the table's whole
  registration as JSON. `rebuild_index` can restore `_hyper` from the newest chunk, and it
  registers only files whose registration matches the table's (a file from an earlier `make_hyper`
  of the same name is left out). A re-registered chunk gets a version past any replica file found
  for it.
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
   3. In one `index.db` transaction it copies `_bounds`, decrements `dirty`, deletes the claim and
      increments `version`. The version moves even if the write rolled back, because the body may
      have committed on its own; a needless replica rebuild is cheap, a stale replica read as fresh
      is wrong.

   If the last step fails, it is tried once more with the bounds read from the chunk file. If that
   fails too, or the process dies between the first and last steps, `dirty` stays raised and the
   claim stays behind. Every plan keeps the chunk. Once the process is gone, `check --repair`
   deletes the claim, lowers `dirty`, copies the file's `_bounds` and increments `version`, all in
   one `index.db` transaction.
5. **A replica is fresh** when `state = 'sealed'`, `dirty = 0` and `replica = version`. A refresh
   reads the version, copies the chunk, checks the version again, builds the file, and records
   `replica = version` only where the version is still the same (compare-and-set). The replica it
   supersedes is queued in `_deferred`. A write that overlaps a refresh therefore never gets
   recorded as fresh.
6. **Files are deleted only after grace.** Dropped chunks and superseded replicas go to
   `_deferred` with a time, and `gc` deletes them after that time, so a reader that planned just
   before the change can finish.
7. **Inserted ids lie within `id_tolerance` of now.** During `Writer.insert`, TEMP triggers on the
   active chunk's connection check every inserted key and every changed key: it must be a 16-byte
   UUIDv7, no older than the tolerance before the batch began and no newer than the tolerance after
   the clock at that moment. A key that fails aborts the transaction. In an update context the same
   triggers refuse every insert and every key change, since an update changes rows in place.
8. **The application's `index.db` connection cannot write bookkeeping.** An SQLite authorizer on
   `store.index` refuses inserts, updates, deletes and DDL on tracking tables and library tables.

## Concurrency

- Many processes on one host may share a store, through SQLite's WAL locking.
- Writes to one chunk are serialized by SQLite.
- `index.db` transactions are short and use `BEGIN IMMEDIATE`.
- A writer process keeps a per-thread cache of open chunk connections.
- Each thread uses its own connection to `index.db`.
- `maintain` runs under the lease, so at most one maintenance pass runs at a time, and it renews
  the lease after each table. The single steps (`rotate_due`, `seal_due`, `warm_due`, `gc`) do not
  take the lease. Writers and readers never need it. A pass renews the lease between chunks, and
  a process that finds it held elsewhere reads that without taking the write lock.
- Ruled, not yet built (2026-12-12): automatic maintenance triggered by inserts. `_lease` gains a
  column for the next due time, written when a pass ends and read by every process before it
  tries for the lease, so at most one pass runs per interval. It relies on
  SQLite's file locking, so on a network filesystem it is turned off and one maintainer runs.
