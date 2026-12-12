# E11: a predicate-carrying TEMP view per chunk connection

Recorded by `experiments/e11_temp_view.py` on 2026-12-12.

## Question

Can a TEMP view named like the table, on each read-only chunk connection, hide the table and carry the plan's predicate, so application SQL needs no `{where}`? What does it cost per chunk opened, does SQLite still use the indexes, and can the predicate's values be rendered into the view exactly? Forms: `template` (today: `{where}` with bound parameters), `literal` (values as SQL literals), `function` (a deterministic `_hsq_p(i)`), `table` (a TEMP table read by scalar subqueries).

## A. Does the view hide the table?

On a 100,000-row chunk.

| Check | Result |
|---|---|
| rows in the chunk | 100,000 |
| unqualified `task` after the view (rows) | 25,000 |
| the predicate run directly on `main.task` | 25,000 |
| `main.task` still reaches the table | 100,000 |
| `PRAGMA table_info(task)` columns | id, status, submitted, exit_code, duration, host, args |
| temp.sqlite_schema type of `task` | view |
| a write through the view | refused: cannot modify task because it is a view |
| re-scoped to 10 rows (DROP + CREATE) | 10 rows, 40 µs |

## Environment

| Item | Value |
|---|---|
| CPU | Apple M2 Pro (10 cores) |
| OS | Darwin 27.2.0 (arm64) |
| Storage | local disk |
| Python | 3.14.6 |
| SQLite (stdlib sqlite3) | 3.53.1 |
| DuckDB | 2.0.1 |
| DuckDB sqlite extension | ce0987fda4 |
| SQLite (bundled in the DuckDB sqlite extension) | 3.38.1 |

## B. Query plans and timings

On a 1,000,000-row chunk with an index on status; median of 7 warm runs.

| Case | Rows | template | literal | function | table | Same rows |
|---|---|---|---|---|---|---|
| key range 1% · status = failed | 477 | 25.52 ms | 26.10 ms | 25.94 ms | 26.14 ms | yes |
| status = failed · key lookup | 1 | 4 µs | 3 µs | 4 µs | 4 µs | yes |
| status IN (failed, queued) · exit_code > 200 | 10,685 | 48.70 ms | 48.70 ms | 48.71 ms | 48.49 ms | yes |
| key range 10% · newest 10 | 10 | 12 µs | 11 µs | 12 µs | 31.32 ms | yes |
| duration 100..200 · status = running | 0 | 18.86 ms | 18.97 ms | 19.03 ms | 18.89 ms | yes |
| key range 1% · every row | 10,000 | 8.18 ms | 8.18 ms | 8.23 ms | 70.41 ms | yes |

| Case | Form | EXPLAIN QUERY PLAN |
|---|---|---|
| key range 1% · status = failed | template | SEARCH main.task USING INDEX task_status (status=?) |
| key range 1% · status = failed | literal | SEARCH main.task USING INDEX task_status (status=?) |
| key range 1% · status = failed | function | SEARCH main.task USING INDEX task_status (status=?) |
| key range 1% · status = failed | table | SEARCH main.task USING INDEX task_status (status=?); SCALAR SUBQUERY 3; SEARCH temp._hsq_p USING INTEGER PRIMARY KEY (rowid=?); SCALAR SUBQUERY 4; SEARCH temp._hsq_p USING INTEGER PRIMARY KEY (rowid=?) |
| status = failed · key lookup | template | SEARCH main.task USING INDEX sqlite_autoindex_task_1 (id=?) |
| status = failed · key lookup | literal | SEARCH main.task USING INDEX sqlite_autoindex_task_1 (id=?) |
| status = failed · key lookup | function | SEARCH main.task USING INDEX sqlite_autoindex_task_1 (id=?) |
| status = failed · key lookup | table | SEARCH main.task USING INDEX sqlite_autoindex_task_1 (id=?); SCALAR SUBQUERY 3; SEARCH temp._hsq_p USING INTEGER PRIMARY KEY (rowid=?) |
| status IN (failed, queued) · exit_code > 200 | template | SEARCH main.task USING INDEX task_status (status=?) |
| status IN (failed, queued) · exit_code > 200 | literal | SEARCH main.task USING INDEX task_status (status=?) |
| status IN (failed, queued) · exit_code > 200 | function | SEARCH main.task USING INDEX task_status (status=?) |
| status IN (failed, queued) · exit_code > 200 | table | SEARCH main.task USING INDEX task_status (status=?); SCALAR SUBQUERY 3; SEARCH temp._hsq_p USING INTEGER PRIMARY KEY (rowid=?); SCALAR SUBQUERY 4; SEARCH temp._hsq_p USING INTEGER PRIMARY KEY (rowid=?) |
| key range 10% · newest 10 | template | SEARCH main.task USING INDEX sqlite_autoindex_task_1 (id>? AND id<?) |
| key range 10% · newest 10 | literal | SEARCH main.task USING INDEX sqlite_autoindex_task_1 (id>? AND id<?) |
| key range 10% · newest 10 | function | SEARCH main.task USING INDEX sqlite_autoindex_task_1 (id>? AND id<?) |
| key range 10% · newest 10 | table | SCAN main.task USING INDEX sqlite_autoindex_task_1; SCALAR SUBQUERY 3; SEARCH temp._hsq_p USING INTEGER PRIMARY KEY (rowid=?); SCALAR SUBQUERY 4; SEARCH temp._hsq_p USING INTEGER PRIMARY KEY (rowid=?) |
| duration 100..200 · status = running | template | SEARCH main.task USING INDEX task_status (status=?) |
| duration 100..200 · status = running | literal | SEARCH main.task USING INDEX task_status (status=?) |
| duration 100..200 · status = running | function | SEARCH main.task USING INDEX task_status (status=?) |
| duration 100..200 · status = running | table | SEARCH main.task USING INDEX task_status (status=?); SCALAR SUBQUERY 3; SEARCH temp._hsq_p USING INTEGER PRIMARY KEY (rowid=?); SCALAR SUBQUERY 4; SEARCH temp._hsq_p USING INTEGER PRIMARY KEY (rowid=?) |
| key range 1% · every row | template | SEARCH main.task USING INDEX sqlite_autoindex_task_1 (id>? AND id<?) |
| key range 1% · every row | literal | SEARCH main.task USING INDEX sqlite_autoindex_task_1 (id>? AND id<?) |
| key range 1% · every row | function | SEARCH main.task USING INDEX sqlite_autoindex_task_1 (id>? AND id<?) |
| key range 1% · every row | table | SCAN main.task; SCALAR SUBQUERY 3; SEARCH temp._hsq_p USING INTEGER PRIMARY KEY (rowid=?); SCALAR SUBQUERY 4; SEARCH temp._hsq_p USING INTEGER PRIMARY KEY (rowid=?) |

## C. Cost per chunk

Mean of 2,000 rounds on the 1,000,000-row chunk.

| Step | Per chunk |
|---|---|
| open (connect ro, functions, ATTACH idx), close | 153 µs |
| open, one template query, close | 162 µs |
| open, create the view (literal), one query, close | 183 µs |
| open, create the view (function), one query, close | 186 µs |
| open, create the view (table), one query, close | 211 µs |
| re-scope a cached connection (literal), one query | 29 µs |
| re-scope a cached connection (function), one query | 31 µs |
| re-scope a cached connection (table), one query | 47 µs |

## D. Literal rendering

| Type | Values | Read back exactly |
|---|---|---|
| bytes | 25,035 | 25,035 |
| float | 25,389 | 25,389 |
| int | 24,711 | 24,711 |
| str | 24,875 | 24,875 |

## E. Random predicate pairs

| Form | Pairs | Same rows as the template |
|---|---|---|
| literal | 400 | 400 |
| function | 400 | 400 |
| table | 400 | 400 |

## What this decides

- **The view hides the table and keeps SQLite's plans.** With values rendered as literals or read
  through a deterministic function, every case uses the same index as the `{where}` template and
  runs in the same time, and all random pairs return the template's rows. The TEMP-table form
  loses key-range index use (a scan where the others search) and is ruled out.
- **The cost is small.** Creating the view adds roughly 25 µs to a chunk open of about 150 µs.
  Re-scoping a cached connection (DROP and CREATE, then a query) costs about 30 µs, and it resets
  the connection's prepared statements because the schema changed.
- **Literals are exact.** Integers, floats (signed zero, subnormals, infinities), text (quotes,
  NUL, non-ASCII) and blobs all read back with the same value and type as a bound parameter. NaN
  has no SQLite value and is refused before rendering, as binding already turns it into NULL.
- **Limits that stay.** The view scopes only the unqualified name: `main.task` still reaches every
  row, so the scope is a convenience, not a guard. A view is read-only, so write contexts keep the
  table itself. The function form leaves the values in Python, readable only on the connection
  that registered them; the literal form leaves them in `temp.sqlite_schema`.
