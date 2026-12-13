# E19: the hatch as t-strings

Recorded by `experiments/e19_hatch_tstrings.py` on 2026-12-12.

## Question

Can raw DuckDB SQL written as a 3.14 t-string be the hatch: interpolated models naming pruned and scoped relations, values binding as parameters, `into=` typing the rows? Can any interpolation reach the SQL text, and can the SQL reach rows around a scope? What do the scoped copies cost against plain views and the planner?

## Method

The ORM fixture with 5,000 task rows an hour for 8 hours (8 Parquet replicas of sealed chunks), and its oracle SQLite file. Part 1: six hatch queries and two mistyped `into=` against the same questions in the oracle. Part 2: 300 drawn values (random text and SQL-injection strings, derandomized), each interpolated twice into one t-string; the composed text kept, the count compared with the oracle; injection strings stored as rows and found by value; five forms that should be refused. Part 3: a store scoped to one owner and one rack, and fourteen ways its SQL might reach other rows. Part 4: the same count by status four ways, median of 15; and a probe file under pyright and mypy.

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

## Results: answers

| Query | Rows | Against the oracle |
|---|---|---|
| median by host, last 2 h, into= | 7 | agrees |
| value parameter and column names | 4 | agrees |
| nested t-string fragment | 1 | agrees |
| join to an ordinary table | 2 | agrees |
| window function (outside the grammar) | 3 | agrees |
| scoped store: same SQL, owner scope applied | 4 | agrees |
| into= a Struct whose types do not fit |  | ValidationError: Expected `int`, got `null` - at `$.host` |
| into= a Struct whose names do not fit |  | TypeError: HostP50 has fields ['host', 'p50', 'n']; the SQL returns ['host', 'n'] |

## Results: values never reach the text

| Check | Result |
|---|---|
| values drawn (random text, injection strings, owners) | 300 |
| distinct SQL texts composed for them | 1 |
| counts that differ from the oracle | 0 |
| injection strings stored as text and found by value | 12 of 12 |

| Refused form | Raised |
|---|---|
| plain str | TypeError: the hatch takes a t-string (t"..."), not str: only a template keeps values out of the SQL  |
| conversion {x!r} | TypeError: {owner}: no conversion or format spec in the hatch |
| format spec {x:>8} | TypeError: {owner}: no conversion or format spec in the hatch |
| str as a name | ParserException: Parser Error: syntax error at or near "?"  LINE 1: SELECT count(*) FROM ?                  |
| ordered query as a relation | TypeError: {Task.newest(5)}: interpolate a model or a where() query; shape the rows in the SQL |

## Results: around the scope

| Attempt | Outcome | Verdict |
|---|---|---|
| the scoped relation | 13410 rows | as intended |
| the scoped ordinary table | 3 rows | as intended |
| the engine's task view by name | CatalogException: Catalog Error: Table with name task does not exist! | as intended |
| the engine's host copy by name | CatalogException: Catalog Error: Table with name host does not exist! | as intended |
| a replica by path, as a value | PermissionException: Permission Error: Cannot access file "$SCRATCH/e19/tmphaxn_c2 | as intended |
| a replica by path, in the text | PermissionException: Permission Error: Cannot access file "$SCRATCH/e19/tmphaxn_c2 | as intended |
| ATTACH a file | PermissionException: Permission Error: Cannot access file "$SCRATCH/e19/pr | as intended |
| ATTACH ':memory:' | ran | as intended |
| COPY to a file | PermissionException: Permission Error: Cannot access file "$SCRATCH/e19/probe.duck | as intended |
| INSTALL an extension | PermissionException: Permission Error: Cannot access directory "$EXTENSIONS/v2.0.1 | as intended |
| re-enable file access | InvalidInputException: Invalid Input Error: Cannot change configuration option "enable_external_access" | as intended |
| unlock the configuration | InvalidInputException: Invalid Input Error: Cannot change configuration option "lock_configuration" - t | as intended |
| two statements, the second unscoped | CatalogException: Catalog Error: Table with name task does not exist! | as intended |
| glob the filesystem | PermissionException: Permission Error: Cannot access file "/*" - file system operations are disabled  | as intended |

## Results: cost

| Rows kept | Rows | planner (SQLite chunks) | planner (DuckDB route) | hatch, views | hatch, scoped copies |
|---|---|---|---|---|---|
| last 1 h | 5,012 | 629 µs | 12.19 ms | 13.03 ms | 14.80 ms |
| last 4 h | 20,012 | 822 µs | 13.79 ms | 14.25 ms | 17.99 ms |
| all | 40,012 | 774 µs | 14.83 ms | 15.23 ms | 21.83 ms |

## Results: what checkers see

| Case | pyright | mypy |
|---|---|---|
| typed rows | information: Type of "db.duck(f'SELECT host, 1.0 AS p50, 1 AS n FROM {Task}', into=HostP50)" is "list[HostP50]" | note: Revealed type is "list[HostP50]" |
| untyped rows | information: Type of "db.duck(f'SELECT count(*) FROM {Task}')" is "list[tuple[Any, ...]]" | note: Revealed type is "list[tuple[Any, ...]]" |
| plain str | error: Argument of type "str" cannot be assigned to parameter "template" of type "Template" in function "du | error: No overload variant of "duck" of "Store" matches argument type "str"  [call-overload]; note: Possible overload variants:; note:     def duck(self, template: Template) -> list[tuple[Any, ...]]; note:     def [R] duck(self, template: Template, *, into: type[R]) -> list[R] |
| async, same name | information: Type of "db.aio.duck(f'SELECT 1', into=HostP50)" is "CoroutineType[Any, Any, list[HostP50]]" | error: Value of type "Coroutine[Any, Any, list[HostP50]]" must be used  [unused-coroutine]; note: Are you missing an await?; note: Revealed type is "Coroutine[Any, Any, list[HostP50]]" |

## Reading

**The t-string holds as a hatch.** Every hatch query answered as the oracle did: a median by
host over a window, `into=` a Struct, a join to an ordinary table, a window function the
grammar does not have, a nested t-string fragment, and the same SQL on a scoped store. `into=`
refuses a Struct whose names differ from the result's columns (TypeError) or whose types do not
fit (msgspec's ValidationError).

**No value reaches the SQL text.** The 300 drawn values (random text, SQL-injection strings)
composed one text between them: every value became `?`, and every count matched the oracle.
Injection strings stored as rows come back by value. A plain str, a conversion and a format spec
are refused before any SQL runs, and a str where a name belongs binds as a value, so it can only
fail to parse: a name enters the text only from a model (`{Task}`, `{Task.status}`), which a
checker reads. Checkers see the rest: `into=HostP50` gives `list[HostP50]`, no `into` gives
`list[tuple[Any, ...]]` (an overload; with one signature the row type was unsolved), and both
refuse a plain str. The awaited form has the same name on `orm_proto.aio.Store`.

**The scope holds by removal and by lock, not by reading the SQL.** A scoped store copies each
interpolated model's scoped rows into a temporary table, drops the engine's own relations, then
switches DuckDB's file access off and locks its configuration. All fourteen attempts failed or
saw only scoped rows. Dropping the relations is this round's fix: the session's view over every
replica, and its copy of every ordinary table, are named like the tables, so the first version of
the hatch left `SELECT * FROM task` open beside `{Task}` on a scoped store. Two things remain and
are harmless: DuckDB runs every statement of a multi-statement text (each sees the same locked
session), and `ATTACH ':memory:'` is allowed (an empty database, no file). Refusal messages
carry server paths, so a service must keep them from its clients (E18).

**The hatch costs a DuckDB session.** About 13 to 15 ms for a count by status at every
selectivity here, as much as the planner's own DuckDB route, against under a millisecond for the
planner's per-chunk SQLite partials: the session snapshots the active chunk, opens the replicas
and builds its views every call. Scoped copies add 2 to 7 ms, growing with the rows copied,
since a view reads lazily and a copy does not. So the hatch is for what the grammar cannot say;
an aggregate the grammar can say belongs on the planner, scoped or not.

**For the API.** Keep `db.duck(t'...', into=...)` as the hatch: models and columns as names,
everything else a parameter, scoped stores locked. Two rulings would be needed: whether a scoped
hatch is allowed at all (the lock holds here, but it is DuckDB's configuration doing the work),
and whether the copies need a row limit, since a scope that keeps most of a large table copies
most of it.
