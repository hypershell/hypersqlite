# Interface proposals

HyperSQLite's engine works (see `src/hypersqlite/` and `experiments/`), but its public interface
is not chosen yet. This folder holds the candidates, each written as the documentation a user would
read, so they can be compared line for line before any of them becomes final code.

> **Chosen: [tables](tables/README.md)**, at the interface gate (2026-12-12), with the
> recommendations in [comparison.md](comparison.md) on every open question. It is now the
> library; its documentation is in [../docs/](../docs/guide.md). The store and functions proposals are kept for the record in
> [archive/](archive/README.md) and are no longer maintained.

> **Surface under review.** The engine stays; the surface's names, signatures, row types and
> read and write forms are open again before the build goes further. [scenarios.md](scenarios.md)
> codes nine scenarios and five server routes every open way, most of them runnable.

> **ORM exploration (prototype, not the API).** [orm/](orm/README.md) is a fourth set: typed
> `msgspec.Struct` models, a closed query grammar with a planner, a scope from a request's JWT and
> a t-string hatch to DuckDB, on the same engine, with the nine scenarios and five routes recoded
> on it. Experiments E13–E19 are its evidence.

Every proposal sits on the same engine and keeps the same principles:

- A library, not a server. The application plans its reads against files other programs can open.
- No ORM. Applications write their own SQL.
- No general query planner. The library hands out the chunks a predicate can match, and the
  application takes part in the plan *correctly*: its chunk SQL must imply the plan's predicate.
- Chunks are chunks: application code never branches on whether a chunk is SQLite or Parquet.

> **Addendum (replica ruling).** After the gate, the design settled how reads work. Every chunk
> keeps its `.db`, and Parquet is a library-managed replica behind an explicit `.duckdb()` surface
> in DuckDB's own SQL. [replicas.md](replicas.md) covers what that removes and how a session
> works, and E10 measures it. Each proposal has its own `replicas.md` with the shape, example 2's
> analytics and question 5 revised.

## What each proposal contains

```
interfaces/<name>/
  README.md        quickstart: open a site, mark a table hyper, insert, read, update
  reference.md     every public primitive: signature and behaviour
  examples/        the three worked examples below, as scripts
  questions.md     how this proposal answers each open question
  cost.md          library code it implies; what application code can still get wrong; what the
                   test mode catches
  proto.py         a thin prototype over the engine, enough to run the examples
```

An example that runs against the prototype says so at its top; one that cannot yet (a `db` command,
say) is marked **sketch** and shows the intended code.

## The worked examples

All three use the same schemas and steps in every proposal, so they compare line for line. Data is
invented. Rotation limits are tiny so that a few thousand rows make several chunks.

### 1. A task queue

```sql
CREATE TABLE client (name TEXT PRIMARY KEY, host TEXT NOT NULL, registered TEXT NOT NULL) STRICT;
CREATE TABLE task (
    id BLOB PRIMARY KEY,          -- uuid7, minted by the library
    command TEXT NOT NULL,
    client TEXT NOT NULL,         -- joins client.name, which stays in index.db
    status TEXT NOT NULL,         -- 'queued' -> 'running' -> 'done' or 'failed'
    submitted TEXT NOT NULL,
    finished TEXT,
    exit_code INTEGER
) STRICT;
```

1. Open a new site, create both tables, insert three clients, mark `task` hyper with a size
   rotation of `64K` and stats on `exit_code` (and on `status`, if the proposal keeps stats on
   every column).
2. Insert 3,000 tasks in batches of 100, ids minted by the library.
3. Move every task through `running` to `done` (exit code 0) or `failed` (exit code 1, about one
   in twenty), updating each row by id three times in all. Seal the closed chunks before the last
   round, so some updates land in sealed chunks.
4. Read: the count by status; tasks submitted in a ten-minute window (a time range on the id);
   failed tasks joined to their client's host.
5. Show `explain` for the failed-task read.

### 2. An append-mostly event stream

```sql
CREATE TABLE alert (
    id BLOB PRIMARY KEY,
    source TEXT NOT NULL,
    ra REAL NOT NULL,
    dec REAL NOT NULL,
    mag REAL NOT NULL,
    score REAL
) STRICT;
```

1. Mark `alert` hyper with a schedule rotation of `@hourly`, stats on `mag`, and archiving of
   chunks older than two hours. The example drives an injected clock through six hours.
2. Insert 20,000 alerts in batches of 500 across those hours.
3. Archive the chunks that are due, so the oldest are Parquet.
4. Read: the latest 10 alerts (newest first, stopping early); the mean `mag` per `source` over a
   window that spans live and archived chunks; alerts brighter than `mag < 12` anywhere.
5. Rewrite one archived alert's `score` once, through the explicit rewrite call, and show that the
   plain update path refuses it.

### 3. Operations

From code, and from the `db` commands an application mounts (CmdKit v3; sketches until phase 3):

1. Rotate the active chunk now; seal what is due; archive what is due; garbage-collect deferred
   files.
2. `check` every hyper table, break a bound on purpose, see `check` report it, repair it.
3. Drop data before a date: unlink whole chunks entirely before it and delete rows from the one
   chunk that straddles it.
4. Delete `index.db`'s tracking rows and rebuild them from the chunk files.
5. Show `info` for the site.

## The open questions

Each proposal answers every one, and may answer them differently. The numbers are used in the gate.

1. **Id routing.** A row whose id is older than the active chunk (a supplied id, a batch built
   before a rotation): does it go to the active chunk (route by arrival; a chunk's id range is
   recorded and ranges may overlap) or to the chunk its id names (route by id; may reopen a sealed
   or archived chunk)? Who mints ids, and how far from the active chunk's start is a supplied id
   accepted?
2. **Which columns carry stats:** every column, or opt-in per column (the key always)?
3. **Size rotation:** on the live size from pragmas, or `VACUUM` first and rotate only if still
   over? (E5.)
4. *Settled:* one rotation policy per table, a size or a schedule, never both.
5. **The archive policy:** its name and shape (an age, a schedule, a count of live chunks).
6. **Who runs maintenance by default:** a `db maintain` command from cron, a thread in a
   long-running process, or the application's own task system; one maintainer at a time by lease.
7. **The read engine:** DuckDB for every read, or a split. (E1, E2.)
8. **Raw SQL naming a hyper table on the index connection,** which reads its tracking table:
   allowed, warned, or refused for writes.
9. **Python floor:** 3.14 (stdlib `uuid.uuid7()`; CmdKit v3 already needs it).
10. **Collated TEXT columns as stats columns** (new from the spike): refused, or supported by giving
    the bound columns the same collation.
11. **Repairing a dirty chunk while a writer may be live** (new, E6): `check --repair` cannot tell a
    crashed writer's dirty count from a live one. Claims that record their owner, or repair only
    under the maintenance lease after a stale age?

## The evidence so far

| | Result | Bears on |
|---|---|---|
| E1 | DuckDB's sqlite extension never pushes a key filter into SQLite: a point lookup reads the whole chunk (1.12 s against 4 µs) | 7 |
| E2 | DuckDB beside stdlib `sqlite3` in one process breaks SQLite's locking; its parallel scan of a live chunk mixes snapshots | 7 |
| E3 | uuid7 order agrees in Python, SQLite, DuckDB and Parquet; Parquet row groups prune on id | 1, 7 |
| E4 | Rotation stays correct with 8 writer processes; the re-check under the lock prevents double rotations | 4 |
| E5 | Live size from pragmas sits 6–8% above the post-VACUUM size; `VACUUM` costs time and twice the disk | 3 |
| E6 | Triggers keep a sealed chunk's bounds within 7% of doing no bounds work; crashes leave chunks scanned | 2, 11 |
| E7 | One scan computes every bound at seal; indexes for bounds cost more than they save | 2 |
| E8 | Parquet round-trips exactly; types must come from the recorded STRICT schema | 7 |
| E9 | DuckDB's sqlite extension loads offline from a local directory | 7 |

The comparison across proposals, and the recommendation, are in [comparison.md](comparison.md).
