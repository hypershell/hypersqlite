# Addendum: the kept .db and `.duckdb()`, common to all three proposals

Added after the gate, with the design's replica ruling. Every chunk keeps its `.db` for life:
it is the copy of record. Parquet is a replica that the library builds beside it, an
optimization for large analytical queries. Each proposal's own `replicas.md` puts this into
its shape: [store](archive/store/replicas.md), [tables](tables/replicas.md),
[functions](archive/functions/replicas.md). Where the addendum and the earlier pages disagree, the
addendum wins.

## What the ruling removes

- **Archived chunks as a separate kind.** Every plan read and every write goes to the `.db`
  through `sqlite3`, whether or not a replica exists. An "archived" chunk is now just a sealed
  chunk that has a replica.
- **`ArchivedChunkError`, the soft lock, and `rewrite` (thaw, edit, freeze).** Updating an old
  row is an ordinary update of a sealed chunk. It goes through the dirty cycle, which bumps the
  chunk's `version` and leaves its replica stale.
- **Loading Parquet back into SQLite.** Plans never read a replica. The warning that rewriting
  archived chunks is slow goes with it.
- **The `archived` state (proposed).** With `version` and `replica` on the tracking row, "has a
  fresh replica" is `replica = version`. A state for it would go stale on the next update. A
  chunk is active, closing or sealed, and `explain()` and `info()` show its replica.

## The two surfaces

| | Plans | `.duckdb()` |
|---|---|---|
| Dialect | SQLite, as everywhere else in the library | DuckDB's, labelled as such |
| Reads | each chunk's `.db`, one chunk at a time | one view per hyper table over Parquet |
| Serves | lookups, application logic, anything that writes back | analytics over many chunks |
| E10, 5M rows | point lookup by id: 3 µs | full aggregate over 50 replicas: 18 ms (sqlite3: 1.64 s) |

History is "mostly lookups but at times analytics". Lookups go through plans. Through the
50-replica view, a point lookup took 4.5 ms; through `sqlite3` it took 3 µs.

## How a session works

1. **The index prunes first.** A session is built from the chunks a plan kept. A session built
   from a table without a predicate covers every chunk.
2. **A view holds exactly the plan's rows.** The plan's predicate is written into the view as a
   DuckDB filter, so a query needs no `WHERE` of its own. Without that filter, kept chunks would
   contribute rows outside the predicate while pruned chunks contributed none: the plans' silent
   hazard, moved to a new surface. Only predicates DuckDB evaluates exactly as SQLite does are
   written into the view. Those are the same values the engine already pushes down into Parquet:
   matching storage class, no collation. Any other predicate raises `NotExactError`, and those
   rows are read through the plan instead.
3. **Missing and stale replicas are refreshed just in time.** A chunk without a fresh replica is
   refreshed in place, live chunks included (`live=True`, the default). That way the default
   answer never quietly omits the newest rows. With `live=False`, only existing replicas are
   used. `explain()` lists every chunk as from a replica, refreshed, or left out.
4. **Replicas of sealed chunks are kept.** They live beside the `.db` as `{id}.v{version}.pq`,
   so the next session reuses them. A superseded version goes to `_deferred` for `gc`. Active
   and closing chunks change while you look, so their snapshots belong to one session: they go
   under `{site}/.tmp-{uuid7}/` and are removed when the session closes.
5. **Ordinary tables are copied in on request** (`tables=[...]`). DuckDB may not open
   `index.db` in a process that holds it through `sqlite3` (E2).
6. **No global snapshot.** Each replica is a consistent read of its own chunk. As with plans, a
   session is not one point in time across chunks.

## The refresh route (E10)

The library copies a chunk with stdlib's backup API: one step, one read transaction, about
1.1 s for 755 MiB. The copy goes to a private file, and DuckDB's sqlite extension converts that
copy in the same process with a parallel scan. On a live 5M-row chunk with a writer committing
270 times a second, this route took 1.75 s, and every replica was one point in time. No
`sqlite3` connection holds the copy, so E2's one-process lock hazard cannot arise. The copy does
not change, so DuckDB may scan it in parallel.

The other routes measured:

| Route | Live 5M-row chunk | One point in time | Writer's WAL after |
|---|---|---|---|
| backup, then the extension on the copy (chosen) | 1.75 s | 3 of 3 | about 115 MiB |
| the extension on the `.db`, single-thread scan, in a subprocess | 2.91 s | 3 of 3 | about 290 MiB |
| the extension on the `.db`, parallel scan (control) | 0.84 s | 0 of 3 | about 50 MiB |
| `sqlite3` streams rows into DuckDB | 22.98 s | 3 of 3 | 2.4 GiB |

Streaming is limited by DuckDB binding Python lists, about 0.5 µs a value. It stays as the
fallback when the extension cannot load. The cost of the chosen route: the sqlite extension
ships with the library (E9 loads it from a local directory without a network), plus a
temporary copy the size of the `.db`.

Several chunks are refreshed in one process. Backups run in threads, and conversions run on
DuckDB's own thread pool: 16 sealed chunks (8M rows) took 2.05 s in one process. Four processes
did no better than 1.27 s.

## Costs

- DuckDB and its sqlite extension become dependencies of any site that uses `.duckdb()`. Plans
  do not need them.
- A query on the live chunk pays for its refresh each time: about 1.75 s per 5M rows, less for
  smaller chunks. `live=False` avoids it, at the price of leaving those rows out.
- Disk: one replica per sealed chunk (13% of the `.db` in zstd, E8), plus a temporary copy
  during a refresh.

## Prototype, then the library

The phase 2 prototype of this session (`duck_session.py`, run by example 2 in each proposal at
d500c0d) is now the library's: [`hypersqlite.duck`](../src/hypersqlite/duck.py), behind
`Site.duckdb()` and the tables prototype's `.duckdb()`. It has the `version` column, kept
replicas and their reuse, the backup route (E10) with the streaming fallback, refresh in a thread
pool, and `columnar_after` warming. `tests/test_duckdb.py` checks that a view equals the plan's
rows for predicates with `AND`, `OR`, `NOT`, `IN` and `NULL`, and that an inexact predicate is
refused before anything is built; `tests/test_replicas.py` covers refresh, staleness, deferral
and warming.
