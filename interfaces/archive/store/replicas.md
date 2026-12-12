# Addendum: the kept .db and `.duckdb()` in the store proposal

Every chunk keeps its `.db`, and Parquet is a replica behind `.duckdb()`. The mechanics, the
refresh route and the measurements are common to the three proposals:
[../../replicas.md](../../replicas.md). This page covers what changes in store's shape. Where it and
the pages before it disagree, this page wins.

## What changes in this proposal

- `db.write(record)` works for a record in any chunk, however old. An old record's chunk is
  sealed, so the write goes through the dirty cycle and marks the chunk's replica stale.
  `ArchivedChunkError` and `db.rewrite(record)` are gone.
- `chunk.state` is `active`, `closing` or `sealed`. Whether a chunk has a replica, and how fresh
  it is, shows in `explain()` and `db.info()`, not in the state.
- `archive_after=` becomes `columnar_after=` (question 5 below). `db maintain` builds the replicas
  that policy makes due, instead of converting chunks.
- In example 2, step 5 becomes an ordinary `db.write(alert)`. The "write refused" line and the
  slower rewrite path go away.

## Quickstart: `.duckdb()`

```python
# Every alert, sealed and live chunks alike, in one DuckDB statement over a view named alert.
with db.duckdb(Alert) as duck:
    duck.execute('SELECT source, count(*), avg(mag) FROM alert GROUP BY source').fetchall()

# Exactly a plan's rows: the view carries the plan's predicate, so the query has no WHERE.
window = db.plan(Alert, Alert.id.time_between(low, high))
with window.duckdb(live=False, tables=['survey']) as duck:
    print(duck.explain())  # which chunks came from a replica, were refreshed, or were left out
```

`db.duckdb(*of)` takes record types (every row of each) or plans (exactly their rows), one view
each. `plan.duckdb()` is the same for one plan. The SQL inside is DuckDB's: the id is a `UUID`,
and `uuid_extract_timestamp(id)` gives its time. "Nobody writes DuckDB SQL believing it's
SQLite." Records stay on the SQLite side: `hypersqlite.records(Alert, ...)` reads plan rows,
not DuckDB rows.

## Example 2, the analytics part

Step 6 of [examples/event_stream.py](examples/event_stream.py), checked against the oracle:

```python
with window.duckdb() as duck:
    got = duck.execute(
        'SELECT source, avg(mag), count(*) FROM alert GROUP BY source ORDER BY source'
    ).fetchall()
    print(duck.explain().splitlines()[0])

with db.duckdb(Alert) as duck:
    by_hour = duck.execute(HOURLY, [start_ms]).fetchall()  # every alert by hour of its id

with db.duckdb(Alert, live=False) as duck:
    (cached,) = duck.execute('SELECT count(*) FROM alert').fetchone()
```

```text
alert: 5 chunks in the plan; 2 from a replica, 3 refreshed, 0 left out; view filter: ("id" >= '019cac2a-…'::UUID AND "id" < '019caccf-…'::UUID)
alerts by hour: 0h 3500, 1h 3500, 2h 3000, 3h 3500, 4h 3500, 5h 3000
live=False: 10000 alerts; alert: 6 chunks in the plan; 3 from a replica, 0 refreshed, 3 left out; view filter: TRUE
```

Step 4b computes the same window means with partial sums per chunk in threads and Python adding
them up: about twenty lines. Here it is one `GROUP BY`. The plan path stays the way to read rows
back as `Alert` records and to write them.

## Question 5, revised: the replica-warming policy

**`columnar_after`: build a sealed chunk's replica ahead of time once its newest row is older
than this age. `columnar_after='2h'`. `None` (the default) builds replicas only when `.duckdb()`
needs them.**

The earlier answer (`archive_after`, an age since seal) had to guard correctness: after
archiving, a change meant rewriting the whole chunk, so the age had to outlast every update.
That reason is gone. A replica that goes stale is refreshed the next time a session needs it, so
a policy set too short costs one refresh, not an error. What remains is warming: making the first
analytical query fast.

- **Age of the newest row, not time since seal.** The newest row is the chunk's recorded maximum
  key. It says what users mean ("the last two hours change; older data is for analysis"), and it
  survives `rebuild_index`, which resets seal times. Under routing by arrival, a chunk's newest id
  is about when it stopped taking writes, so the two rules differ by about the grace window.
- **Replicas `.duckdb()` builds for sealed chunks are kept**, beside the `.db` as
  `{id}.v{version}.pq`. Disk is not the constraint, and the next session reuses them. So with no
  policy at all, the first analytical query over old chunks pays for their replicas once.
- **The name changes.** Nothing is archived any more: nothing moves, nothing is frozen, the `.db`
  stays. `columnar_after` says what happens.
- **Who builds them:** whoever runs maintenance (question 6, unchanged): `db maintain` from cron,
  or the opt-in thread.

Cost: a sealed chunk that keeps changing (the task queue's long tasks) gets a fresh `version` on
each update. Every warm replica of it goes stale and is rebuilt on the next query or maintenance
pass. That costs time, not correctness. Each rebuild costs about a third of a second per million
rows (E10).
