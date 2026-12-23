# E38: a read after a key, walking the key

Recorded by `experiments/e38_key_walk.py` on 2026-12-22.

## Question

A reader that follows a table by cursor and also asks for one value of an indexed column waits
on SQLite, which takes the column's index and sorts every row of that value in the chunk, even
when nothing follows the cursor. Does walking the key's own index, chosen per chunk by how many
rows lie past the bound, bring that poll down to the cost of a poll without the equality, and
does a read the column's index serves better keep it?

## Method

A table like a task queue's attempts: four `Indexed` columns, `rotate='4M'`, `E38_ROWS` rows in
batches of 1,000, every row of one of 20 submissions (A takes half the rows, a rare one a fiftieth,
the rest spread evenly), then one active chunk filled to about the size of a sealed one. A
reader follows the table by cursor, `where(id > cursor).oldest(1000)`, alone and with
`submission == A`.

Each read is timed with the key walk (the library now) and without it (as `0.1.0a2` planned
it: SQLite picks the index), the median of `E38_REPS` runs, and both must return the same rows:

- the idle poll, the cursor at the newest row: nothing after it;
- a cursor 1,000, 4,000 and 20,000 rows back in the active chunk (a reader catching up);
- the rare submission with no bound on the key (the column's index should serve it);
- the rare submission after a cursor at the start of the active chunk.

The store: 322,000 rows in 14 chunks; the active chunk holds 22,000. The walk is taken in a chunk where fewer than 4,096 rows lie past the bound.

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

## Results

| Read | Condition | Index (0.1.0a2) | Key walk (now) | Same rows |
|---|---|---|---|---|
| idle poll (nothing after the cursor) | alone | 91 µs | 98 µs | True |
| idle poll (nothing after the cursor) | submission == A | 1.05 ms | 120 µs | True |
| cursor 1,000 rows back | alone | 3.13 ms | 3.11 ms | True |
| cursor 1,000 rows back | submission == A | 2.66 ms | 1.68 ms | True |
| cursor 4,000 rows back | alone | 3.07 ms | 3.11 ms | True |
| cursor 4,000 rows back | submission == A | 4.25 ms | 3.29 ms | True |
| cursor 20,000 rows back | alone | 3.04 ms | 3.04 ms | True |
| cursor 20,000 rows back | submission == A | 4.39 ms | 4.47 ms | True |
| rare submission, no bound on the key |  | 10.39 ms | 10.28 ms | True |
| rare submission, cursor at the active chunk |  | 1.46 ms | 1.56 ms | True |

## Conclusion

Yes. The idle poll with `submission == A` took 1.05 ms as `0.1.0a2` planned it, SQLite taking
the column's index and sorting every row of A in the active chunk to find none after the cursor;
walking the key it takes 120 µs, against 98 µs for the same poll without the equality. A reader
catching up gains while the rows past the cursor are few (1,000 back: 2.66 ms to 1.68 ms; 4,000
back: 4.25 ms to 3.29 ms) and is unchanged further back, where more than 4,096 rows lie past the
cursor and SQLite picks (20,000: 4.39 ms against 4.47 ms, within noise).

The reads the column's index serves better keep it: the rare submission with no bound on the key
is never walked (10.39 ms against 10.28 ms), and after a cursor at the start of the active chunk,
where more than 4,096 rows lie past the bound, SQLite still picks (1.46 ms against 1.56 ms, the
cost of the probe). Every read returned the same rows in the same order on both routes.

The rule: a read with an order on the key, a limit, a bound on the key at the side it starts from
and another condition walks the key's index in a chunk where a probe of the key's index counts
fewer than 4,096 rows past the bound; in every other chunk, and for every other read, SQLite
picks as before. The probe reads at most 4,096 entries of the key's index; where it finds too many
rows its cost is what a read pays for nothing, about 0.1 ms in the figures above.
