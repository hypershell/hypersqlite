# HyperSQLite: the "orm" exploration

> **Adopted, then built.** The typed surface was ruled the interface on 2026-12-12 and is built
> in `src/hypersqlite` (see [docs/guide.md](../../docs/guide.md)); this folder stays as the record
> of the exploration, and its prototype is not the API. As written then: nothing here was adopted,
> and the library's surface in `src/hypersqlite` was unchanged. This folder is one round of evidence for a typed surface over
> the same engine: `msgspec.Struct` models, typed expressions in a closed grammar, a planner over
> that grammar, a thread-pool executor that is also the asyncio bridge, a scope from a request's
> claims, and raw DuckDB SQL as a t-string hatch. It sits beside the [tables](../tables/README.md)
> set so the two can be compared line for line.

A model class is the table, the row and the wire type at once. You never write SQL for what the
grammar can say: you build a query from typed columns, and the planner decides which chunks to
read, what to run on each, how to combine the parts, and whether to send the whole query to
DuckDB instead. For what the grammar cannot say, there is raw DuckDB SQL as a t-string over the
same pruned, scoped rows.

- [reference.md](reference.md): every primitive, its signature and behaviour.
- [questions.md](questions.md): the points left open by the target spelling, the scenario
  sheet's axes, and the rulings this surface would need.
- [cost.md](cost.md): the library code it implies, what application code can still get wrong,
  and what the checkers and the test mode catch.
- [examples/scenarios.py](examples/scenarios.py): the nine scenarios, checked against an oracle;
  [routes.py](routes.py): the five server routes, checked by E18.
- `orm_proto/`: the prototype. Experiments E13–E19 in [../../experiments/](../../experiments/README.md).

```sh
uv sync --group orm                                   # msgspec, Litestar, the checkers
uv run --group orm python interfaces/orm/examples/scenarios.py
```

## Quickstart

```python
from uuid import UUID

import msgspec

from orm_proto import NULL, Col, Hyper, Key, Ref, Stat, Store, Table, avg, count, default


class Host(Table):  # ordinary: lives in index.db
    name: Key[str]
    rack: Col[str]


class Task(Hyper, rotate='@hourly'):  # hyper: chunked by its uuid7 key `id`
    owner: Stat[str]  # bounds tracked per chunk: prunes
    status: Stat[str]
    host: Ref[Host | None] = NULL  # holds a Host key; what a join follows
    exit_code: Col[int | None] = NULL
    duration: Col[float | None] = NULL
    args: Col[str] = default('')


db = Store('data/site', Host, Task)  # creates what is missing: STRICT tables, hyper policy
```

`Hyper` declares the key, `id: Key[UUID]`, and the library mints it on insert. Class keywords
carry policy in CmdKit's string forms: `rotate=`, `grace=`, `columnar_after=`, `id_tolerance=`.

### Write

```python
task = db.insert(Task(owner='ada', status='queued'))  # Task, with its minted id
tasks = db.insert([Task(owner='ada', status='queued') for _ in range(100)])  # list[Task]
db.set(Task, task.id, status='completed')  # Task | None (None: no such key)
db.set(Task, task.id, Task.status.to('completed'), Task.exit_code.to(0))  # checked form
report = db.set_where(Task.where(Task.status == 'running'), status='lost')  # SetReport
```

### Read

```python
db.get(Task, key)  # Task | None
db.all(Task.where(Task.status == 'failed').newest(100))  # list[Task]


class StatusStats(msgspec.Struct):
    status: str
    n: int
    mean: float | None


db.all(
    Task.where(Task.id.since('2h'))
    .group(Task.status)
    .agg(n=count(), mean=avg(Task.duration))
    .into(StatusStats)
)  # list[StatusStats]
db.explain(Task.where(Task.status == 'failed').newest(100))  # route, schedule, chunks, SQL
```

### Await

```python
from orm_proto import aio

adb: aio.Store = db.aio  # the same names, awaitable
row = await adb.get(Task, key)
```

### Scope and serve

```python
mine = db.scoped(Task.owner == 'ada')  # reads see only these rows; writes cannot leave them


@get('/tasks')
async def search(db: Scoped[Store], f: Filter[Task], page: Page[Task]) -> list[Task]:
    return await db.all(Task.where(f).page(page))
```

`Scoped`, `Filter` and `Page` come from `orm_proto.service`, a Litestar plugin that scopes each
request's store by its verified JWT ([routes.py](routes.py)).

### The hatch

```python
class HostP50(msgspec.Struct):
    host: str | None
    p50: float | None


db.duck(
    t"""SELECT host, median(duration) AS p50 FROM {Task.where(Task.id.since('6h'))}
            GROUP BY host""",
    into=HostP50,
)  # list[HostP50]
```

An interpolated model or `where()` query is a relation holding exactly its rows (pruned, its
condition and the scope applied); an interpolated column is its quoted name; anything else binds
as a parameter. A plain `str` is refused.

## The target spelling, and where this bends it

The round aimed at one spelling. What runs is that spelling, except where a checker or msgspec
would not hold it; each bend keeps the closest form that does (E13 unless noted).

| Target | Held | Why |
|---|---|---|
| `rack: str` | `rack: Col[str]` | Unmarked, a checker sees `Host.rack` as `str`, not a column. It still works at run time; a column used in a query is marked. |
| `id: Key[UUID]` on `Task` | declared once on `Hyper` as `id: Key[UUID] = MINT` | Redeclared without a default, pyright refuses the override and mypy refuses `Task(...)` without an id. |
| `host: Ref[Host] \| None = None` | `host: Ref[Host \| None] = NULL` | Outside the marker the class attribute is `Column \| None`, so `Task.host == 'n01'` is not a condition to mypy. |
| `duration: float \| None = None` | `duration: Col[float \| None] = NULL` | `= None` on a marked field assigns None to the descriptor type; both checkers refuse it. `NULL` is None typed Any; `default(x)` is the same for any other value. |
| `Page[Task]` in a handler | `orm_proto.service.Page` | `query.Page` is not generic; making it generic lets one name serve both (E18). |
| `db.set(Task, key, status=...)` | as written, plus `Task.status.to(...)` | `**values` is Any to a checker; the `.to()` form is checked by both. |

Everything else in the target runs as written: `Table`, `Hyper, rotate='@hourly'`, `Key`, `Stat`,
`db.get`, `db.all(...where().newest())`, `db.set`, `group().agg().into()`, and the search
handler.
