# Reference: the "orm" exploration

> **Prototype, not the API.** Every name here is the prototype's (`interfaces/orm/orm_proto/`),
> written as the documentation a user would read so it can be compared with the tables set.

## Models

```python
class Host(Table):  # an ordinary table, in index.db
    name: Key[str]
    rack: Col[str]


class Task(Hyper, rotate='@hourly', grace='0s'):
    owner: Stat[str]
    status: Stat[str, Indexed]
    host: Ref[Host | None] = NULL
    exit_code: Col[int | None] = NULL
    duration: Col[float | None] = NULL
    args: Col[str] = default('')
```

A model is a `msgspec.Struct` subclass: the table (a STRICT `CREATE TABLE`), the row a query
returns and the type a service encodes. Fields are keyword-only on every model (msgspec does not
inherit `kw_only`, so the base's metaclass sets it on each class).

`Table` is an ordinary table; `Hyper` is a hyper table and declares its key, `id: Key[UUID] =
MINT`. Class keywords carry policy in CmdKit's string forms:

| Keyword | Meaning |
|---|---|
| `table='name'` | the table name (default: the class name, lower case) |
| `rotate='@hourly'` or `rotate='64M'` | a schedule or a size: one rotation policy per table |
| `grace='60s'` | how long a closing chunk waits before it seals |
| `columnar_after='2h'` | build a Parquet replica once a chunk's newest row is this old |
| `id_tolerance='5m'` | how far behind the active chunk a supplied id is accepted |

msgspec's own class keywords (`frozen=`, `rename=`, ...) are spelled out on the metaclass, so a
typo is refused by pyright (not by mypy) and at run time.

### Markers

| Marker | Column | To a checker, on the class / on a row |
|---|---|---|
| `Key[T]` | the primary key (`Key[UUID]` on a Hyper, declared by the base) | `KeyColumn[T]` / `T` |
| `Stat[T]` | bounds (min, max, NULL count) per chunk: prunes | `Column[T]` / `T` |
| `Indexed[T]` | an index in every chunk, no bounds | `Column[T]` / `T` |
| `Stat[T, Indexed]` | both | `Column[T]` / `T` |
| `Col[T]` | a plain column a query may name | `Column[T]` / `T` |
| `Ref[M]`, `Ref[M \| None]` | holds a key of ordinary table `M`; what `join(M)` follows | `Column[Any]` / `Any` |
| none (`note: str`) | stored and decoded; an expression at run time only | `str` / `str` |

At run time a marker is `Annotated[T, marker]`, which msgspec decodes as `T`. Under
`TYPE_CHECKING` it is a descriptor whose `__get__` is overloaded for the class and an instance.

### Defaults

| Default | Use |
|---|---|
| `= MINT` | the key, until the library mints it (the nil UUID, typed Any) |
| `= NULL` | a nullable marked column (None, typed Any) |
| `= default(x)` | any other default on a marked column (`x`, typed Any) |
| `= x` | an unmarked column |

A checker reads `= None` or `= ''` on a marked field as assigning a value to the descriptor and
refuses it; the three helpers are typed Any for that reason (E13).

## Expressions

`Task.status` is a `Column[str]`. Comparing it builds a condition, a `Where`:

| Form | Condition |
|---|---|
| `col == v`, `!=`, `<`, `<=`, `>`, `>=` | `v` must be a `T` (checked by the checker and when built; NaN, and a bool for an int, are refused) |
| `col == None`, `col != None`, `col.is_null()`, `col.not_null()` | NULL tests |
| `col.between(lo, hi)`, `col.isin(values)` | ranges and sets |
| `a & b`, `a \| b`, `~a` | and, or, not. `a and b` raises: `Where.__bool__` refuses |
| `Task.id.since('2h')`, `Task.id.window('6h', '2h')` | a time window on a uuid7 key (CmdKit lengths, `timedelta` or `datetime`), resolved to an id range when the query is planned |

There is no arithmetic and no LIKE: the grammar holds only what SQLite and DuckDB answer alike
(E16).

`col.to(v)` is an assignment for `set` (typed). `col.asc()` and `col.desc()` are orders; a bare
column orders ascending.

### Aggregates

| Function | Result | Runs |
|---|---|---|
| `count()`, `count(col)` | `int` | per chunk, then summed |
| `sum(col)` | the column's type | per chunk, then summed (`math.fsum` for REAL) |
| `avg(col)` | `float \| None` | per chunk as sum and count, then divided |
| `min(col)`, `max(col)` | the column's type | per chunk, then reduced |
| `median(col)`, `count_distinct(col)`, `quantile(col, q)` | `float`, `int` | the whole query in DuckDB |

Each refuses a column it cannot take (`avg` of text) to the checker and at run time.

## Queries

`Task.where(cond)` starts a `Query[Task]`; `Task.where()` is every row. A query is immutable:
each method returns a new one.

| Method | Effect |
|---|---|
| `.where(cond)` | and another condition (on the model's columns, or on a joined table's) |
| `.order(*orders)` | order; the key is appended so a limit keeps the same rows on every route |
| `.limit(n)` | the first n |
| `.newest(n)`, `.oldest(n)` | by key, newest first or oldest first |
| `.page(Page(after=key, size=50))` | the rows older than `after`, newest first, `size` of them (a uuid7 cursor) |
| `.join(Host)` | inner join through the model's `Ref[Host]` column |
| `.group(*cols)` | group by |
| `.agg(name=aggregate, ...)` | aggregates: a `Query[dict[str, Any]]` |
| `.into(Row)` | rows as `Row`, a Struct whose field names and types match what the query selects; a `Query[Row]` |

`into` checks names and types when it is called: a field the query does not select, or a type
that cannot hold the column, is a TypeError.

## Store

```python
db = Store(path, *models, clock=None, workers=4, test_mode=None)
```

Opens (or creates) the site and creates what is missing for each model: its table, the hyper
policy, stats and indexes.

| Call | Returns |
|---|---|
| `db.get(Model, key)` | the row, or None. A hyper key reads chunks newest first and stops at the first hit |
| `db.all(query, engine=None)` | `list[R]`. `engine='duckdb'` forces the DuckDB route |
| `db.first(query)` | `R \| None` |
| `db.explain(query)` | the route, the schedule, the chunks kept and the per-chunk SQL |
| `db.insert(row)`, `db.insert(rows)` | the row or rows back, keys minted for MINT; one transaction |
| `db.set(Model, key, *assigns, **values)` | the updated row, or None when no row has the key or the scope hides it |
| `db.set_where(query, *assigns, **values)` | a `SetReport(rows, chunks, failed, complete)`; one transaction per chunk, in parallel |
| `db.duck(t'...', into=None)` | raw DuckDB SQL (see the hatch); `list[tuple[Any, ...]]`, or `list[R]` with `into=R` |
| `db.scoped(*conds)` | the same store, narrowed |
| `db.aio` | the same store, awaitable |
| `db.close()` | |

Writes to a sealed chunk run the engine's update cycle (claim, write, release); an insert goes to
the active chunk. `set` and `set_where` take constants only, so a retry after a partial failure
gives the same rows (E17).

### Planner

| Query | Per chunk (SQLite) | Combine | Schedule |
|---|---|---|---|
| rows | same SQL | concatenate | in order, calling thread |
| rows, ordered | same SQL, ORDER BY | k-way merge | in order, calling thread |
| rows, ordered, limit | top N | k-way merge, first N | in order, calling thread |
| newest(n) | top N by key | first N by key | newest chunk first, stop early |
| get(key) | point lookup | first hit | newest chunk first, stop |
| count, sum, min, max, avg | partials | reduce | parallel |
| group | partial groups | merge by group key | parallel |
| join to an ordinary table | join, `index.db` attached | concatenate | in order, calling thread |
| median, count_distinct, quantile | none | none | the whole query in DuckDB |

Chunks are pruned on the index first (key range, Stat bounds); a dirty chunk is always kept.
Orders carry an explicit `NULLS FIRST` / `NULLS LAST` and the key as tiebreaker on both routes.
Row fragments run in the calling thread because sqlite3 hands the GIL back on every row and
threads fetching rows convoy (E15); partial aggregates return a few rows each and run on the
pool.

### Async

`orm_proto.aio.Store` (what `db.aio` returns) has the same methods with the same names, each
awaitable: every call is one hop to the executor's thread pool (about 40 µs, E15). One spelling
serves both: a sync caller holds `Store`, an async caller holds `aio.Store`, and the checker
tells the two apart (`await` on the sync store, or none on the async one, is an error).

### Scope

`db.scoped(Task.owner == 'ada', Host.rack == 'r1')` narrows the store; each condition names one
model. Then:

- reads, `get` and the hatch see only rows the conditions hold for;
- `set` on a row the scope hides returns None; a change that would take a row out of scope is a
  `ScopeError` and changes nothing; `set_where` refuses to assign a scoped column;
- an insert gets the scope's equalities stamped into columns left at their default, and a row
  out of scope is a `ScopeError`.

## The hatch

```python
db.duck(
    t'SELECT host, median(duration) AS p50 FROM {Task.where(Task.id.since("6h"))} GROUP BY host',
    into=HostP50,
)
```

| Interpolated | Becomes |
|---|---|
| a model, or a `where()` query | a relation holding exactly its rows: pruned, its condition and the scope applied |
| a column (`{Task.status}`) | its quoted name |
| a t-string | part of the SQL (fragments compose) |
| anything else | a `?` parameter |

A plain `str`, a conversion (`{x!r}`) and a format spec (`{x:>8}`) are refused: only a template
keeps values out of the text. On an unscoped store the relations are views over the replicas. On
a scoped store the rows are copied into temporary tables, the engine's own relations dropped, and
DuckDB's file access switched off and its configuration locked before the SQL runs (E18, E19).

## Service (Litestar)

```python
app = Litestar(ROUTES, plugins=[Service(store, secret=key, scope=by_owner)])
```

| Marker | A handler receives |
|---|---|
| `Scoped[Store]` | the request's store, scoped by `scope(claims)` for its verified JWT (`aio.Store`; `Scoped[orm_proto.Store]` gives the sync one) |
| `Filter[Task]` | a condition from the query string: `col=v` on Stat and Indexed columns (repeated: IN), `since=` on the key; any other key is a 400 |
| `Page[Task]` | a `Page` from `?after=&size=` (validated by Litestar, in OpenAPI) |
| `Claims` | the verified token |

`ScopeError` answers 403; a filter error 400. Tokens are HS256 with `exp` and `sub` required.

## Errors

| Error | When |
|---|---|
| `TypeError` | a value of the wrong type in an expression, an `into` that does not fit, a plain `str` to the hatch, `and` between conditions |
| `ScopeError` | a write that would leave the scope |
| msgspec `ValidationError` | a hatch row `into=` cannot hold |
| the engine's errors | as in the tables set (`ChunkBusyError`, `NotExactError`, ...) |

## Commands

Not prototyped in this round. The engine's `db` commands work on the tables a model creates,
unchanged; a model-driven group (models named instead of tables) is left for a later round, and
no CmdKit change was found to be needed for what this round built.
