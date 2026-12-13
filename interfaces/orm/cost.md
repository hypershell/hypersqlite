# Cost of the "orm" exploration

> **Prototype, not the API.** Line counts are the prototype's; a library version would add
> tests, documentation and the cases a prototype leaves out.

## Library code

The prototype is about 2,600 lines over the engine, which it uses unchanged:

| Module | Lines | What it does |
|---|---|---|
| `model.py` | 430 | markers, the metaclass (policy keywords, `kw_only`), DDL, the checker facade |
| `expr.py` | 320 | columns, conditions, time windows, assignments, orders, aggregates, value checks |
| `query.py` | 210 | the immutable query, joins, groups, `into` checks, pages |
| `plan.py` | 490 | pruning, per-chunk SQL in both dialects, combine steps, the DuckDB route, `explain` |
| `execute.py` | 190 | fragments, the thread pool, per-thread connections, schedules, the asyncio bridge |
| `store.py` | 470 | get, all, insert, set, set_where, the scope, the async store |
| `hatch.py` | 170 | t-string composition, scoped relations, the lock |
| `service.py` | 330 | the Litestar plugin: scoped stores, filters, pages, JWT |

The parts that carry the risk are the planner's combine rules and the dialect differences (E16
checks them with a property test and three deliberate mutations), and the checker facade (E13
checks it with probe files under both checkers). A library version would also need:

- `get_many`, and `set_where(chunks=report.failed)` for a retry of only what failed (E17);
- the per-thread connection bound in the executor (E15);
- rows into Structs by the JSON route where it pays (E14), with its limits: REAL written with 15
  digits, no BLOB or infinity through JSON;
- a model-driven `db` command group;
- the engine findings in [questions.md](questions.md), if ruled in.

## What application code can still get wrong

| Mistake | Caught by |
|---|---|
| a misspelled column, on the class or a row | both checkers; AttributeError |
| a wrong-typed value in a condition or `.to()` | both checkers; TypeError when built |
| `a and b` between conditions | not the checkers; `Where.__bool__` raises |
| a misspelled or wrong-typed `set(**values)` | not the checkers; TypeError before the write |
| `= None` or `= ''` on a marked field | both checkers (write `NULL`, `default('')`) |
| a missing None test on `get` or `set` | both checkers |
| an `into=` Struct that does not fit | TypeError when the query is built (hatch: when the rows arrive) |
| a class keyword typo (`rotat=`) | pyright, not mypy; TypeError at class creation |
| an aggregate the engines answer differently | cannot be written: no arithmetic, no LIKE in the grammar |
| a query that reads around the scope | cannot be written in the grammar; the hatch is locked (E18, E19) |
| a heavy query on the planner's DuckDB route or the hatch | `explain` shows the route; nothing refuses it |
| a hatch query whose SQL is wrong | DuckDB, at run time |

What the tables surface asked of the application and this surface takes back: writing chunk SQL
that implies the plan's predicate, converting key bytes, combining per-chunk partials correctly
(avg as a mean of means is the classic), placing NULLs and tiebreaks so a limit agrees across
routes, and scoping every query by hand.

What it costs the application: a model class per table, a marker per column a query names, the
grammar's limits (the hatch for the rest), and msgspec as a dependency.

## What the test mode catches

The engine's test mode turns pruning off in plans, so a query reads every chunk and a wrong
bound cannot hide rows; the prototype passes it through (`Store(..., test_mode=True)`). The
property test of E16 is the stronger check of the planner: it compares every route with one
plain SQLite file. A library version would ship it as part of its own suite, not the
application's.

## Run-time cost against the tables surface

| Operation | ORM | Source |
|---|---|---|
| get by key, pruned | plan about 35 µs plus lookups of 11 to 20 µs | E15 |
| a scoped GET route through HTTP | about 0.8 to 1.1 ms median | E18 |
| a distributive aggregate over the chunks | about 1 ms | E16, E19 |
| the same aggregate in DuckDB, or through the hatch | 13 to 20 ms (the session) | E16, E19 |
| a row read on an instance | msgspec's own speed (6.7 ns) | E13 |
| building a query | 150 to 200 ns per class attribute read | E13 |
| awaiting a call | about 40 µs | E15 |
