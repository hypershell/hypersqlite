# The open questions, as the "orm" exploration answers them

> **Prototype, not the API.** These are the answers the prototype gives and the evidence for
> each; none is a ruling.

## The points the target spelling left open

### One spelling for sync and async calls

Two stores with the same method names: `Store` (sync) and `orm_proto.aio.Store` (awaitable),
which `db.aio` returns and a route receives as `Scoped[Store]`. Code reads the same either way,
with `await` in front on the async store. A checker tells them apart: a missing `await` is an
unused coroutine to mypy, and a stray one is an error to both. Every awaited call is one hop to
the thread pool, about 40 µs (E15). On the default build many awaited calls in flight do not
scale past one (the GIL); on the free-threaded build they do, to about four times (E15). A single
object with both faces (`db.get` sync, `await db.get` async) was not built: a method that
returns either a value or an awaitable cannot be typed honestly.

### What a checker sees for `set(..., **values)`

`**values: Any`: neither checker catches a misspelled name or a wrong-typed value (E13). The
prototype checks both at run time before the write. The typed form reads nearly as well and is
checked by both:

```python
db.set(Task, key, status='completed')  # run-time checks only
db.set(Task, key, Task.status.to('completed'))  # pyright and mypy check it
```

The prototype takes both. A `TypedDict` per model built from the Struct would type the keyword
form, but neither checker can derive one from a class today.

### What `Ref[Host]` is to a checker

`Column[Any]` on the class and `Any` on a row: a checker cannot name the type of Host's key from
`Host` (E13). The run time knows it and checks a value against Host's key type. Spelling the key
type (`Ref[Host, str]`) would be honest; the prototype keeps `Ref[Host]`. A nullable reference is
`Ref[Host | None] = NULL`: written as `Ref[Host] | None`, the class attribute becomes
`Column | None`, which mypy will not take as a condition.

### Insert, and an index without stats

`db.insert(row)` returns the row and `db.insert(rows)` the list, keys minted, in one transaction.
An index without stats is `Indexed[T]`; both is `Stat[T, Indexed]`.

### A key that is absent until minted

`Hyper` declares `id: Key[UUID] = MINT`, the nil UUID typed Any, and models do not redeclare it.
A row is built without an id (`Task(owner=..., status=...)`), the library mints one on insert for
MINT, and the row that comes back carries it. Redeclaring `id: Key[UUID]` with no default is
refused by pyright (an override without the base's default) and makes mypy refuse construction
without an id (E13). `id: UUID | None` would make every read's `task.id` optional.

### What `db.set` returns for a missing key

None, like `db.get`; nothing is written. Under a scope a row the scope hides is missing too, so
another owner's key reads as absent (404, not 403, in E18).

## The scenario sheet's axes, on this surface

| Axis | Tables, recommended or ruled | ORM |
|---|---|---|
| 1. Scoping a chunk query | TEMP view (ruled) | No chunk SQL: the planner writes it. The hatch's scoped relations are temporary tables holding the scoped rows |
| 2. Rows | tuples; `into=` per table and call | Structs always: the model, or `into(Row)` for a shape |
| 3. Lookup by key | `get`, `get_many` | `db.get(Model, key)`; `get_many` not built |
| 4. Update by id | the write context, plus `set` | `db.set` and `db.set_where`; no raw write context |
| 5. Aggregates | `.duckdb()` | partials over the chunks (about 1 ms); DuckDB only for median, count_distinct, quantile (15 to 20 ms, E16) |
| 6. Naming | `store['task']`, `where(...)` | the class is the name: `Task.where(Task.status == ...)` |
| 7. Async | sync in a worker thread | `aio.Store`, same names |
| 8. Who holds a chunk connection | library-held | library-held, per executor thread |
| 9. Insert form | mappings and SQL | Struct rows only |
| 10. Maintenance default | automatic under the lease (ruled) | unchanged: the engine's |

The routes compare the same way: [routes.py](routes.py) beside the scenario sheet's compositions
A and B. Each route is two to four lines, and every one is scoped by the request's token.

## What the evidence says

| | Result |
|---|---|
| E13 | The class-attribute form holds in pyright and mypy with honest types; misspellings and wrong-typed values are caught. Missed: `set(**values)`, `and` between conditions. Instances keep msgspec's speed; class attribute reads cost about 150 to 200 ns |
| E14 | The cheapest way to Structs: one JSON array per chunk decoded by msgspec, 1.09× plain `fetchall`; per-row constructors at a third of that |
| E15 | Parallel pays for partial aggregates (3.2× at 4 workers); rows, newest N and get run faster in the calling thread; 4 workers; the bridge costs about 40 µs |
| E16 | 400 drawn queries agreed on SQLite chunks and DuckDB replicas once the grammar left out arithmetic and LIKE, typed its values and spelled NULL order and a total order |
| E17 | Known values save about a fifth of a sealed-chunk update; a bulk set part-way leaves a report and a safe retry |
| E18 | The JWT scope reached every path of five routes and held against 51 attempts; HTTP adds 0.4 to 0.7 ms |
| E19 | t-strings keep values out of the SQL text; a scoped hatch holds once the engine's own relations are dropped; the hatch costs a DuckDB session (13 to 15 ms) |

## The rulings this surface would need

1. **Whether to adopt the typed surface at all,** beside or instead of tables. It sits on the
   same engine; the tables surface stays the lower layer either way.
2. **The marker set and its defaults:** `Key`, `Stat`, `Indexed`, `Col`, `Ref`, and `NULL`,
   `MINT`, `default(x)` where the target wrote `= None`.
3. **The closed grammar:** no arithmetic, no LIKE, typed values, the five distributive
   aggregates plus median, count_distinct and quantile in DuckDB; anything else goes through the
   hatch.
4. **`set` forms:** keyword values, `.to()` assignments, or both.
5. **The async face:** two stores with the same names (as built), or one.
6. **The scope:** conditions per model on the store, enforced on reads, writes and the hatch;
   whether a scoped hatch is allowed (its safety is DuckDB's locked configuration), and a row
   limit on its copies.
7. **The service glue:** whether `Scoped`, `Filter`, `Page` and the plugin belong in the library,
   in an optional extra, or in application code.
8. **Engine findings, to build or not:** split `dirty` into "bounds unknown" and "replica in
   flux" so known-value writes keep pruning (E17); rerun an aggregate in DuckDB when a SQLite
   partial overflows (E16); bound the executor's connections per thread (E15); stamp scoped
   inserts into a column with no default (E18).
9. **The dependency floor:** msgspec becomes a runtime dependency; Litestar only for the
   service extra.
