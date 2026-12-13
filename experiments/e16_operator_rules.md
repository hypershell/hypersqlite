# E16: the operator rules on two engines

Recorded by `experiments/e16_operator_rules.py` on 2026-12-12.

## Question

Do the operator rules (prune, a per-chunk part, a combine, a schedule; or the whole query in DuckDB) give the same answers as one plain SQLite file, on both engines? Where do SQLite and DuckDB disagree, and what removes each disagreement?

## Method

900 task rows over 6 hours, rotated hourly ({'active': 1, 'sealed': 6}), with edge values (text that
differs only in case or accents, emoji, empty strings, negative and very large numbers, NULLs)
and 25 updates in sealed chunks. Hypothesis drew 400 queries from the grammar
(derandomized, so the run repeats). Each ran on the oracle (plain SQL on one SQLite file holding
the same rows), distributed over the chunks, and in DuckDB over the replicas; the whole-query
aggregates ran in DuckDB and in Python over the oracle's rows. Floats agree within a relative
1e-09.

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

## Results: the property

**All 400 examples agreed** on all three routes, 64,389 result rows compared, in 10.0 s. Largest float difference: 7.25e-16 (aggregate: Where((status != 'Queued' AND host >= 'A'))). DuckDB refused 0 predicates as not exact (NotExactError). Pruning kept on average 92% of chunks.

| Query | Examples |
|---|---|
| aggregate | 21 |
| group | 26 |
| join | 32 |
| join, group | 36 |
| newest | 63 |
| rows | 102 |
| rows, ordered | 101 |
| whole query | 19 |

Median time per query, by route (small data: the shape, not the scale):

| Query | Oracle (one file) | Distributed (SQLite chunks) | DuckDB (replicas) |
|---|---|---|---|
| aggregate | 0.14 ms | 0.84 ms | 16.57 ms |
| group | 0.22 ms | 0.93 ms | 16.96 ms |
| join | 0.25 ms | 2.71 ms | 21.19 ms |
| join, group | 0.13 ms | 0.93 ms | 19.46 ms |
| newest | 0.09 ms | 0.34 ms | 16.81 ms |
| rows | 0.27 ms | 3.18 ms | 19.26 ms |
| rows, ordered | 0.20 ms | 2.14 ms | 18.37 ms |
| whole query | 0.18 ms | — | 16.17 ms |

## Results: does the property catch a wrong rule?

Each rule below was broken on purpose (the planner patched for one run) and the same property run again.

| Broken rule | Outcome | Error | Detail |
|---|---|---|---|
| avg as the mean of per-chunk means | caught after 188 examples | AssertionError: distributed differs |   join, group: Where(owner = 'ada') |
| ORDER BY without NULLS FIRST/LAST | caught after 86 examples | AssertionError: duckdb differs |   rows, ordered: Where(owner = 'ada') |
| no key tiebreak under a limit | caught after 96 examples | ExceptionGroup: Hypothesis found 2 distinct failures. (2 sub |  |

## Results: where SQLite and DuckDB disagree

| Case | SQLite | DuckDB |  | Restriction |
|---|---|---|---|---|
| integer division | `(3,)` | `(3.5,)` | **differ** | No arithmetic in the grammar. |
| division by zero | `(None,)` | `(inf,)` | **differ** | No arithmetic in the grammar. |
| text order (case, accents, emoji) | `(' B Z a b z ß é 😀',)` | `(' B Z a b z ß é 😀',)` | agree | None needed: both compare text by bytes (no collation on stats columns; COLLATE refused, NotExactError). |
| LIKE and case | `(1,)` | `(False,)` | **differ** | No LIKE in the grammar. |
| NULL order, ascending | `('NULL a b',)` | `('a b NULL',)` | **differ** | The planner writes NULLS FIRST (ascending) and NULLS LAST (descending) in both dialects. |
| float sum, order and cancellation | `(2.0,)` | `(1.0, 2.0)` | **differ** | DuckDB's fsum (compensated, as SQLite's sum) and math.fsum to combine partials; floats agree within 1e-9, not to the bit. |
| integer sum overflow | `OperationalError: integer overflow` | `(9223372036854775808,)` | **differ** | A per-chunk partial past 2^63 raises in SQLite; the planner would rerun that aggregate in DuckDB (HUGEINT). Not built in the prototype. |
| avg of integers | `(1.5,)` | `(1.5,)` | agree | None needed. |
| comparing an INTEGER column with text | `(1,)` | `(1,)` | agree | Values are typed to the column: Column[int] refuses '5' (checker and run time). |
| comparing an INTEGER column with non-numeric text | `(0,)` | `ConversionException: Conversion Error: Could not convert string 'five' to INT64` | **differ** | Values are typed to the column. |
| integer past 2^53 against a REAL | `(0,)` | `(False,)` | agree | A REAL column takes an int only up to 2^53 in DuckDB (the engine raises NotExactError past it). |
| a boolean value | `('integer',)` | `('BOOLEAN',)` | **differ** | bool values are refused (Column[int] refuses True). |
| median | `(2.0,)` | `(2.0,)` | agree | SQLite 3.53 has median() too, but a median has no per-chunk part: the whole query runs in DuckDB. |
| GROUP BY a NULL key | `(2,)` | `(2,)` | agree | None needed: both make one NULL group. |
| sum of no rows | `(None, 0)` | `(None, 0)` | agree | None needed. |

## Reading

**The grammar holds on both engines.** Every drawn query gave the oracle's answer distributed
over the chunks and in DuckDB over the replicas: filters on every column, the key's time
windows, orders with limits, newest N with its early stop, the five distributive aggregates with
and without groups, the inner join to an ordinary table (with conditions on either side), and
the whole-query aggregates against Python's own answer. Floats agree to about 1e-15 relative,
not to the bit, because a sum's order differs by route. The property has teeth: each of three
rules broken on purpose (avg as a mean of means, ORDER BY without its NULLS clause, no key
tiebreak under a limit) was caught.

**The restrictions that make the engines agree,** one per disagreement in the probe table:

- No arithmetic in the grammar: `7 / 2` is 3 in SQLite and 3.5 in DuckDB, and `1 / 0` is NULL
  against infinity. Columns are compared with values, never computed.
- No LIKE: SQLite's is case-insensitive for ASCII, DuckDB's is not.
- Values typed to the column, checked when the expression is built (and by the checker, E13):
  `'five'` against an INTEGER column is no match in SQLite and an error in DuckDB, a bool is an
  integer in one and a BOOLEAN in the other, NaN is refused, and an int against a REAL column
  only up to 2^53 (the engine's NotExactError past it).
- NULLs placed explicitly: SQLite puts them first ascending, DuckDB last. The planner writes
  `ASC NULLS FIRST` and `DESC NULLS LAST` in both dialects and merges the same way.
- A total order: the key is appended to every ordered query, so a limit keeps the same rows on
  every route.
- Compensated float sums on both sides: SQLite's `sum()` is compensated, DuckDB's is not
  (`1e16 + 1 - 1e16 + 1` is 2 against 1); the DuckDB route uses `fsum` and the combine step
  `math.fsum`.
- Text compares by bytes in both, case and accents included; a COLLATE column is refused for
  DuckDB by the engine already.
- An INTEGER sum past 2^63 raises in a SQLite partial and is exact (HUGEINT) in DuckDB. The
  planner should rerun that aggregate in DuckDB when a partial overflows; not built.

**Routing.** On this data a distributive query took about a millisecond over the chunks and
15 to 20 ms in DuckDB, nearly all of it building the session (replicas checked, the active
chunk snapshotted). So the planner sends a query to DuckDB only when it must (median,
count_distinct, quantile, and in time windows and hyper-to-hyper joins), or when asked.

**Stop condition.** E16 was to stop the round if no useful grammar existed on which the two
engines agree. One exists, and it covers the operator table.
