# E39: the read view as a guard

Recorded by `experiments/e39_read_guard.py` on 2026-12-22.

## Question

Under a scope, a read connection carries a TEMP view of the table holding the scope's rows and
an authorizer that lets a statement read the table only through it. Do the values a caller
controls read back exactly through the view, and what does the guard cost a scoped read on a
held connection, a chunk open, and a change of scope?

## Method

A hyper table with an `Indexed` text column `owner`, a blob, a float and an integer column,
`rotate='4M'`, `E39_ROWS` rows in batches of 1,000 spread over 50 owners. A scoped store
`db.scoped(Task.owner == ...)` reads through the guarded view; as `0.1.0a2` read it (no view,
no guard, the scope in the statement alone) is the same store with the view left off.

A. Read-back. E11's read-back again, for the values a caller's token may hold: each value is
   stored on some rows, and a scope on it must keep exactly the rows a bound parameter on the
   table finds. Text with a quote, a NUL, non-ASCII, case, the empty string, a long value (1 MB);
   blobs with NUL and high bytes; floats with signed zero, subnormal and infinite values;
   integers at the 64-bit ends. Text that is not valid UTF-8 has no SQLite value: the read must
   fail, and return no row.

B. Cost on a real chunk, the median of `E39_REPS` runs each:

- a `get` by key, on connections already open: unscoped, scoped as `0.1.0a2`, scoped now;
- a cursor's poll (`id > newest`, nothing after it), the same three ways;
- a chunk open with a keyed read and a close: a plain read connection, one with the view and
  guard set (what a scoped read pays on a connection it has not held before);
- setting the view again on a held connection, then a keyed read: new values of the same shape
  (another owner: an assignment), and a scope of another shape (a DROP and a CREATE);
- an engine plan's chunk opened with its view seeded and a keyed read, against the same without
  the view (the engine's reads under no scope).

The store: 200,000 rows in 103 chunks.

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

## A. Read-back

| Column | Value | Scoped rows | Bound on the table | Exact |
|---|---|---|---|---|
| owner | "o'brien" | 207 | 207 | True |
| owner | "''; DROP VIEW task; --" | 206 | 206 | True |
| owner | 'nul\x00byte' | 206 | 206 | True |
| owner | '\x00' | 206 | 206 | True |
| owner | 'ü' | 206 | 206 | True |
| owner | 'Ada' | 206 | 206 | True |
| owner | 'ada' | 206 | 206 | True |
| owner | '' | 207 | 207 | True |
| owner | '1' | 206 | 206 | True |
| owner | 'xxxxxxxxxxxxxxxxxxx… (1,000,000) | 206 | 206 | True |
| tag | b'' | 50001 | 50001 | True |
| tag | b'\x00' | 50000 | 50000 | True |
| tag | b'\x00\xff\x00\xff\x… (16) | 50000 | 50000 | True |
| tag | b'\x00\x01\x02\x03\x… (256) | 50000 | 50000 | True |
| score | 0.0 | 50001 | 50001 | True |
| score | -0.0 | 50001 | 50001 | True |
| score | 5e-324 | 25000 | 25000 | True |
| score | -5e-324 | 25000 | 25000 | True |
| score | inf | 25000 | 25000 | True |
| score | -inf | 25000 | 25000 | True |
| score | 1.7976931348623157e+308 | 25000 | 25000 | True |
| score | 0.1 | 25000 | 25000 | True |
| big | 0 | 40001 | 40001 | True |
| big | -1 | 40000 | 40000 | True |
| big | 9223372036854775807 | 40000 | 40000 | True |
| big | -9223372036854775808 | 40000 | 40000 | True |
| big | 9007199254740993 | 40000 | 40000 | True |
| owner | 'a\udc80' (not UTF-8) | refused (UnicodeEncodeError) | — | True |

## B. Reads on held connections

| Read | Unscoped | Scoped, 0.1.0a2 | Scoped, the guard |
|---|---|---|---|
| get by key, connections open | 128 µs | 138 µs | 142 µs |
| a cursor's poll (nothing after it) | 91 µs | 110 µs | 114 µs |

## C. Opening and setting the view

| Step | Median |
|---|---|
| open, keyed read, close: no view | 140 µs |
| open, view and guard set, keyed read, close | 215 µs |
| held: the same scope, keyed read | 3 µs |
| held: new values of the same shape, keyed read | 3 µs |
| held: a scope of another shape (DROP, CREATE), keyed read | 73 µs |
| engine plan: a chunk open with the plan's view, keyed read | 336 µs |
| engine plan: the same without the view (0.1.0a2) | 296 µs |

## Conclusion

Every value reads back exactly. A scope on each text, blob, float and integer value keeps the rows
a bound parameter finds on the table, and only those: a quote, SQL in the value, a NUL byte, a
lone NUL, a megabyte of text, case and non-ASCII text change nothing, because the values never
enter the view's SQL. `-0.0` keeps the rows of `0.0` too, as a bound parameter does: SQLite's
equality holds them equal. Text that is not valid UTF-8 has no SQLite value, and the read
raises `UnicodeEncodeError` before any row is read.

The guard costs a scoped read little on a held connection: a `get` by key 138 µs as `0.1.0a2`
read it, 142 µs now; a cursor's idle poll 110 µs then and 114 µs now. Setting the view before a
read costs nothing measurable when the scope or its shape is unchanged (3 µs with the keyed read
itself); a scope of another shape remakes the views (the secret one, the bare name over it and
the key walk's), 73 µs with the read. A connection a scoped read has not held before costs
215 µs to open with its views and guard set, against 140 µs for a plain one. An unscoped read
of the typed store carries no view and costs what it did. An engine plan's chunk open with
the plan's view seeded costs 336 µs against 296 µs without it: about the 25 µs E11 found, and
a little more for the function the view reads its values through.
