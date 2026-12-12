# Addendum: the kept .db and `duckdb()` in the functions proposal

Every chunk keeps its `.db`, and Parquet is a replica behind `duckdb()`. The mechanics, the
refresh route and the measurements are common to the three proposals:
[../../replicas.md](../../replicas.md). This page covers what changes in functions' shape. Where it
and the pages before it disagree, this page wins.

## What changes in this proposal

- `updating(conn, table, id)` and `writing(...)` work for a row in any chunk, however old. An
  old row's chunk is sealed, so the write goes through the dirty cycle and marks the chunk's
  replica stale. `ArchivedChunkError` and `rewrite(...)` are gone.
- **Routing by id loses its refusal.** A late row whose id falls in an old chunk is now an
  ordinary write into that sealed chunk, through the dirty cycle, the same as an update. Before,
  it was refused because that chunk was frozen. The archive cutoff was the producer's rule for
  which late rows would fail. With nothing frozen there is no such rule, and every late row
  lands. That removes the main cost question 1 listed against routing by id. The remaining cost
  is that writes to old chunks keep their bounds widening and their replicas going stale.
- `archive_after=` becomes `columnar_after=` (question 5 below). `archive(conn)` becomes
  `warm(conn)`, which builds the replicas that policy makes due.
- In example 2, step 5 becomes an ordinary `updating(...)`. The late insert after it lands in
  the old chunk instead of being refused.

## Quickstart: `duckdb()`

```python
# Every alert, sealed and live chunks alike, in one DuckDB statement over a view named alert.
with hypersqlite.duckdb(conn, 'alert') as duck:
    duck.execute('SELECT source, count(*), avg(mag) FROM alert GROUP BY source').fetchall()

# Exactly a plan's rows: the view carries the plan's predicate, so the query has no WHERE.
bright = hypersqlite.plan(conn, 'alert', col('mag') < 12)
with hypersqlite.duckdb(conn, bright, live=False, tables=['survey']) as duck:
    print(duck.explain())  # which chunks came from a replica, were refreshed, or were left out
```

`duckdb(conn, *sources)` takes table names (every row) or plans (exactly their rows), one view
each. Ordinary tables named in `tables=` are copied into the session. It returns a DuckDB
session, not a `sqlite3.Connection`, deliberately: everything else in this proposal is a
`sqlite3.Connection` and SQLite SQL. This is the one function whose SQL is DuckDB's: the id is a
`UUID`, and `uuid_extract_timestamp(id)` gives its time.

## Example 2, the analytics part

Step 6 of [examples/event_stream.py](examples/event_stream.py), checked against the oracle:

```python
with hypersqlite.duckdb(conn, window) as duck:
    got = duck.execute(
        'SELECT source, avg(mag), count(*) FROM alert GROUP BY source ORDER BY source'
    ).fetchall()
    print(duck.explain().splitlines()[0])

with hypersqlite.duckdb(conn, 'alert') as duck:
    by_hour = duck.execute(HOURLY, [start_ms]).fetchall()  # every alert by hour of its id

with hypersqlite.duckdb(conn, 'alert', live=False) as duck:
    (cached,) = duck.execute('SELECT count(*) FROM alert').fetchone()
```

```text
alert: 5 chunks in the plan; 3 from a replica, 2 refreshed, 0 left out; view filter: ("id" >= '019cac2a-…'::UUID AND "id" < '019caccf-…'::UUID)
alerts by hour: 0h 3500, 1h 3500, 2h 3000, 3h 3500, 4h 3500, 5h 3000
live=False: 13500 alerts; alert: 7 chunks in the plan; 4 from a replica, 0 refreshed, 3 left out; view filter: TRUE
```

Step 4b gets the same window means with a thread pool over chunks and partial sums added up in
Python. Here it is one `GROUP BY`.

## Question 5, revised: the replica-warming policy

**`columnar_after`: build a sealed chunk's replica ahead of time once every id its range can hold
is older than this age (once the next chunk's id is that old). `columnar_after='2h'`. `None`
(the default) builds replicas only when `duckdb()` needs them.**

The earlier `archive_after` used the same age of data. It also served as the producer's cutoff:
rows with older ids would be refused. That role is gone, because nothing is frozen and late rows
land. What remains is warming. A replica that goes stale (an update, or a late row arriving in an
old chunk) is refreshed the next time a session needs it. So a policy set too short costs a
refresh, not an error.

- **Age of data by range**, as before. Under routing by id, a chunk's range is fixed, so "every
  id it can hold is old" is checkable from the index alone.
- **Replicas `duckdb()` builds for sealed chunks are kept**, beside the `.db` as
  `{id}.v{version}.pq`, and reused while fresh. With no policy at all, an old chunk pays for its
  replica once.
- **The name changes.** Nothing is archived: nothing moves, nothing is frozen, the `.db` stays.
  `columnar_after` says what happens.
- **Who builds them:** `maintain(conn)`, as in question 6, unchanged, through `warm(conn)`.

Cost: with routing by id, late rows go on landing in old chunks for as long as producers send
them, and each one makes that chunk's replica stale. A producer that replays a day of history
causes a day of chunks to be refreshed at the next analytical query. That costs time, about a
third of a second per million rows (E10), and nothing else.
