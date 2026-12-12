# Addendum: the kept .db and `.duckdb()` in the tables proposal

Every chunk keeps its `.db`, and Parquet is a replica behind `.duckdb()`. The mechanics, the
refresh route and the measurements are common to the three proposals:
[../replicas.md](../replicas.md). This page covers what changes in tables' shape. Where it and
the pages before it disagree, this page wins.

## What changes in this proposal

- `table.update(id)` works for a row in any chunk, however old. An old row's chunk is sealed, so
  the update goes through the dirty cycle and marks the chunk's replica stale. `ArchivedChunkError`
  and `table.rewrite(id)` are gone.
- `chunk.format` is always `sqlite`. Every chunk a plan yields is a `.db`, so `plan.query()`,
  `plan.map()` and the other helpers read the same way for every chunk. The archived-chunk loading
  path and its "pass the predicate so less loads" advice go away.
- `archive_age=` becomes `columnar_after=` (question 5 below). `table.archive_due()` becomes
  `table.warm_due()`, which builds the replicas that policy makes due.
- In example 2, step 5 becomes an ordinary `alerts.update(target)`, timed like any sealed-chunk
  update.

## Quickstart: `.duckdb()`

```python
# Every alert, sealed and live chunks alike, in one DuckDB statement over a view named alert.
with alerts.duckdb() as duck:
    duck.execute('SELECT source, count(*), avg(mag) FROM alert GROUP BY source').fetchall()

# Exactly a plan's rows: the view carries the plan's predicate, so the query has no {where}.
window = alerts.plan(alerts.c.id.time_between(low, high))
with window.duckdb(live=False) as duck:
    print(duck.explain())  # which chunks came from a replica, were refreshed, or were left out

# Several tables in one session; an ordinary table (client) arrives as a copy.
with store.duckdb(tasks.plan(tasks.c.status == 'failed'), clients) as duck:
    duck.execute(
        'SELECT c.host, count(*) FROM task t JOIN client c ON t.client = c.name GROUP BY c.host'
    ).fetchall()
```

A handle works the same on ordinary and hyper tables. `clients.duckdb()` copies the ordinary
table into the session, and `tasks.duckdb()` views the hyper one, so code written before `task`
became hyper keeps working here too. The SQL inside is DuckDB's: the id is a `UUID`,
`uuid_extract_timestamp(id)` gives its time, and the plan's `{where}` placeholder does not apply.
The view already holds the plan's rows.

## Example 2, the analytics part

Step 6 of [examples/event_stream.py](examples/event_stream.py), checked against the oracle:

```python
with window.duckdb() as duck:
    got = duck.execute(
        'SELECT source, avg(mag), count(*) FROM alert GROUP BY source ORDER BY source'
    ).fetchall()
    print(duck.explain().splitlines()[0])

with alerts.duckdb() as duck:
    by_hour = duck.execute(HOURLY, [start_ms]).fetchall()  # every alert by hour of its id

with alerts.duckdb(live=False) as duck:
    (cached,) = duck.execute('SELECT count(*) FROM alert').fetchone()
```

```text
alert: 4 chunks in the plan; 1 from a replica, 3 refreshed, 0 left out; view filter: ("id" >= '019ca772-…'::UUID AND "id" < '019ca7df-…'::UUID)
alerts by hour: 0h 3500, 1h 3500, 2h 3000, 3h 3500, 4h 3500, 5h 3000
live=False: 13500 alerts; alert: 7 chunks in the plan; 4 from a replica, 0 refreshed, 3 left out; view filter: TRUE
```

Step 4b gets the same window means from a `{where}` template run per chunk in threads, with
Python combining the partial sums. Here it is one `GROUP BY`. Plans stay the way to read rows
the application acts on.

## Question 5, revised: the replica-warming policy

**`columnar_after`: build a sealed chunk's replica ahead of time once its newest row is older
than this age. One duration per table, `columnar_after='30d'`, or `None` (the default): replicas
are built only when `.duckdb()` needs them.**

The rule is the same as the earlier `archive_age`, the age of the chunk's newest row. What it
guards is not. Before, it drew the line after which `update` raised, so it had to outlast every
change to a row. Now a replica that goes stale is refreshed the next time a session needs it. A
policy set too short costs a refresh, not an error, and the advice to set it past the longest
task goes away.

- **Age of the newest row**, for the earlier reasons: it says what users mean, it does not depend
  on when maintenance ran, and it survives `rebuild_index`.
- **Replicas `.duckdb()` builds for sealed chunks are kept**, beside the `.db` as
  `{id}.v{version}.pq`, and reused while fresh. So even with no policy, an old chunk pays for its
  replica once, at the first analytical query that needs it.
- **The name changes.** Nothing is archived: nothing moves, nothing is frozen, the `.db` stays.
  `columnar_after` says what happens.
- **Who builds them:** the maintainer of question 6, unchanged (`db maintain` from cron, or the
  thread), through `warm_due()`.

The engine gap in `cost.md` about `archive_age` closes with the engine change in phase 3. The
policy is recorded once per table, and the engine applies it by the key's maximum.
