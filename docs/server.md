# The Server

The Server answers typed queries over authenticated HTTP, as each caller's role allows. It is
not remote SQLite: the wire carries the grammar of the typed surface (conditions on columns, a
page, a key), never SQL, and never DuckDB. It is optional: `pip install 'hypersqlite[server]'`
adds Litestar, PyJWT and Uvicorn, pinned.

- **Roles are code.** The application declares what each role may read and change in each
  model.
- **Membership is data.** Who holds a role is a table in the site's index.db, keyed by the
  identity's issuer and subject, and managed with the `role` command.
- **A token carries an identity, not permissions.** It is verified with a public key or a JWKS
  address, and its `sub` and `iss` are looked up in the membership table.

## A service in one file

[examples/tasks.py](../examples/tasks.py) is a whole service: a model, two roles, the commands,
a route of its own, and the generated API. It is a PEP 723 script, so `uv` runs it with its
dependencies:

```console
$ uv run examples/tasks.py seed 500
inserted 500 tasks
$ uv run examples/tasks.py role add ada owner
ada (tasks): owner granted
$ uv run examples/tasks.py role add grace analyst
grace (tasks): analyst granted
$ TOKEN=$(uv run examples/tasks.py token ada)
made a signing key at .../server-key.pem
$ uv run examples/tasks.py serve
INFO:     Uvicorn running on http://127.0.0.1:8000 (Press CTRL+C to quit)
```

From another terminal:

```console
$ curl -H "Authorization: Bearer $TOKEN" 'http://127.0.0.1:8000/task?status=failed&size=2'
{"id":"01a26db6-dc32-7fdf-b004-737b6bac8889","owner":"ada","status":"failed","duration":587.2,"command":"run --seed 697"}
{"id":"01a26db6-dc32-7fb2-b462-e172cf3856f6","owner":"ada","status":"failed","duration":458.3,"command":"run --seed 920"}
$ curl -H "Authorization: Bearer $TOKEN" 'http://127.0.0.1:8000/summary?since=1d'
[{"status":"completed","n":79},{"status":"failed","n":13},{"status":"queued","n":3},{"status":"running","n":4}]
```

ada's token sees ada's tasks only. A token for grace, an analyst, sees everyone's tasks from
the last 90 days, but only `id`, `status` and `duration`.

The application is a CmdKit group whose class names its models, roles and own routes:

```python
class Tasks(ApplicationGroup):
    """A task service."""

    name = 'tasks'
    models = (Task,)
    roles = ROLES
    routes = (summary,)  # served beside the generated routes
    commands = (ConfigCommand, DatabaseCommand, ServeCommand, RoleCommand, TokenCommand, Seed)
```

## Roles

```python
from hypersqlite import Budget, Role, Roles, See

ROLES = Roles(
    owner=Role(
        {
            Task: See(
                where=lambda who: Task.owner == who.sub,
                update={Task.status, Task.duration},
                insert={Task.command},
                delete=True,
            )
        }
    ),
    analyst=Role(
        {Task: See(columns={Task.id, Task.status, Task.duration}, where=Task.id.since('90d'))},
        budget=Budget(chunks=24 * 90),
    ),
    default='owner',
)
```

A role maps each model it may touch to one `See`. A model the role does not name is invisible
to it.

| `See(...)` | Means | Default |
|---|---|---|
| `columns=` | the columns the role reads; the key is always read | every column |
| `where=` | a condition, or a function from the identity (`who`) to one. It is ANDed into every read, and every write is checked against it (a scope) | every row |
| `update=` | the columns the role may `set` (only columns it reads, never the key) | none |
| `insert=` | the columns the role may give on insert. Any other column takes the scope's equality (`Task.owner == who.sub` stamps the owner) or the model's default. With a scope that reads a column other than the key, the key is not among them and must be one the library mints (`Key[UUID] = MINT`, as every `Hyper` model's is): a TypeError when the role is made, or when `as_role` applies a scope that is a function | none: no inserts |
| `delete=` | whether the role may delete rows in its scope | False |

`See()` alone is every row and column, read only.

**Hidden columns** leave the caller's grammar. A role cannot filter, sort, group or aggregate
on a column it does not read, or name it in `into()` or in a request body. Its rows come back as the role's
projection of the model: a Struct named `TaskView`, with only the columns the role reads. When
the role reads every column, its rows are the model itself.

**Budgets** bound what one query may keep: `Budget(chunks=, rows=, bytes=)`, each optional. For
a role with no scope, the bound is counted on the chunks that the condition keeps, whatever the
route. For a scope on the key alone, likewise, except that a chunk the scope cuts is counted by
its bounds on the key alone (below). For a role whose scope reads any other column
(`Task.owner == who.sub`), it is counted on the query's time window: the chunks that its
conditions on the key keep, the scope's included, widened to whole milliseconds. No other
condition enters that count, so a narrow query (`status=failed`) can be refused where its own
chunks would pass. The plan that runs still prunes on every condition. A search that reads
newest first counts every chunk it may walk, so narrow it with `since=`. For a role with a row
scope, a chunk under a write is counted by the bounds on the key it recorded, not wherever it
lies. `bytes=` counts the size of a hyper table's chunk files. An ordinary table counts
as one chunk and its rows, and no bytes, so a `bytes=` budget never refuses a query on one alone.
A query over the budget is refused before it runs, with `BudgetError` (a `ScopeError`), or 403
over HTTP. For a role with a row scope on the model, the refusal names the budget and its limit,
not the count: `the query is over the rows budget of role 'owner' (100,000)`. A role with no row
scope on it reads the count: `the query keeps 120,000 rows; role 'reader' allows 100,000`. A
`get` by key reads one chunk and is not counted.

**Identity.** `Who(iss=, sub=, claims=)` is a verified identity: its issuer, its subject, and the
token's other claims.

### What a role can learn

A sealed chunk records the first and last key of its rows and the bounds of each `Stat` column,
over every row in it, the rows a role's scope hides included. Whatever follows those records
exactly could tell a role about rows it cannot see. So for a role whose scope reads a column other
than the key:

- **Its budget counts the time window** (above). Whether a query is refused changes only at a
  whole millisecond of the key, never at a hidden row's key or at a value in it. A refusal names
  the budget and its limit, never a count.
- **The route follows the same window.** An aggregate goes to SQLite, to DuckDB whole or to a
  split by the rule above applied to the window's chunks, so the route, and the last bits of a
  float sum (the routes agree within 1e-9, not to the bit), do not move at a hidden key. Each part
  still reads only the chunks every condition keeps. A query that names its engine gets it.
- **It never gives a key.** Its inserts are keyed by the library, so an insert never meets a row
  it cannot see: no 409. No caller gives a hyper row's id at all.
- A hidden row is missing to `get`, `set` and every query: 404 over HTTP, as for a row that is not
  there.

A role with any row scope gets a `RolePlan` from `plan()`: the query, its predicate and how many
chunks its budget counts, with no chunk ids, files, bounds, route, or count of rows or bytes,
since a chunk at the edge of its scope holds rows it cannot see. `explain()` shows the same.

On a model where it has a row scope (its own, or that of the scoped store it was made from), its
bulk writes (`set_where`, `set_many`, `delete_many`, `delete_where`) return a `RoleReport`:
`rows`, `missing` and `complete`, as a `WriteReport` gives them, and `failed`, which keys a
failure by its position (from 0, in the order the writes commit) and gives only the error's
type. It names no chunk: a chunk that rotates on size is named after the largest key in the
chunk before it, which can be a row the role cannot see, and an error's text can name a chunk or
its file. A failure's position says how many chunks were written before it: for `set_where` and
`delete_where`, chunks holding rows the query matches in scope; for `set_many` and
`delete_many`, chunks holding the keys given. On a model it sees with no row scope, a role gets
`WriteReport`.

What such a role can still learn:

- the millisecond of a chunk's first and last row, where its time window's count changes;
- by moving its window, where a window's total passes its limit: a refusal names no count, but
  the bound at which a query starts to be refused says where the window's rows, hidden ones
  included, or its size on disk cross the `rows=` or `bytes=` budget;
- that a narrow query is refused where an exact count would pass it;
- from an aggregate, the window's row count (it sets the route) and whether the window's
  replicas are fresh; DuckDB may run where the plan keeps only a few chunks, costing a few
  milliseconds;
- how long a query takes, which depends on every row it reads;
- for an ordinary table, whether its whole row count, hidden rows included, passes a `rows=`
  budget on it.

A role whose scope reads only the key (`Task.id.since('90d')`) keeps the exact count, but for
the chunks its scope cuts: a chunk with rows on both sides of one of the scope's bounds (or, for
a scope that is not one interval, any chunk it does not keep whole) is counted, and routed, by
its bounds on the key alone, never by its `Stat` bounds, which cover rows the role cannot see.
Every chunk the scope keeps whole is counted exactly. What such a role can still learn:

- whether the rows and bytes of a chunk its scope cuts, hidden ones included, pass the `rows=`
  and `bytes=` budgets;
- that a query counts a cut chunk the exact count would drop;
- whether the chunk at its scope's edge holds any row past the bound, from whether `Stat`
  pruning applies to it;
- and, as for every role, timing, and how many chunks a query keeps.

## In-process: `db.as_role`

```python
db = Store('data/site', Task, roles=ROLES)
view = db.as_role('owner', Who(iss='tasks', sub='ada'))
view.all(Task.where(Task.status == 'failed').newest(10))  # ada's rows
view.insert(Task, {'command': 'run'})  # owner stamped 'ada'
view.set(Task, key, owner='grace')  # ScopeError: owner is not a column the role may set
```

`as_role` returns a `RoleStore` with the store's names: `all`, `first`, `get`, `plan`,
`explain`, `insert`, `insert_many`, `set`, `set_many`, `set_where`, `delete`, `delete_many`,
`delete_where`, `transaction()` (a block with the role applied to every call in it), and
`schema()` (what the role reads and changes). The deletes need `delete=True`, else a
`ScopeError`. A key the scope hides is a key with no row: `delete` says no row went, and
`set_many` and `delete_many` list it in the report's `missing`. The budget counts `set_where`
and `delete_where` as it counts their query, and `set_many` and `delete_many` as the query for
their keys; `get`, `set` and `delete`, by one key, are not counted. For a role
with a row scope on the model, `plan()` returns a `RolePlan` and the bulk writes a `RoleReport`
(above). It has
no hatch, because raw SQL could read a hidden column. The caller vouches for `who` and for its
holding the role: `as_role` does not read the membership table, and the Server checks both.

`db.members` is the membership table: `add(iss, sub, role)`, `drop(iss, sub, role=None)`,
`of(iss, sub)` (the role names held) and `all()`. The table is part of the library: the engine
refuses writes to it from SQL.

## Over HTTP

For each model the roles name, the router serves these routes for the caller's active role:

| Route | Does | Answers |
|---|---|---|
| `GET /{table}` | search: rows newest first, streamed, a page at a time | 200 |
| `GET /{table}/{key}` | the row with this key | 200, or 404 when it is missing or the role's scope hides it |
| `POST /{table}` | insert a JSON object (`insert`), or a list of them in one transaction (`insert_many`) | 201, with the rows as stored; 409 when a key is taken |
| `PATCH /{table}/{key}` | set columns from a JSON object | 200 with the row, or 404 |
| `DELETE /{table}/{key}` | delete the row | 204, or 404 when it is missing, the role's scope hides it, or `drop_before` removed its chunk while the call ran; 403 without the role's delete grant |
| `GET /_schema` | the active role, and for each model it sees: its table, key, columns (name, type, nullable), what it may update and insert, whether it may delete, and its budget | 200 |

**Search.** The query string is the filter:

- `col=value` matches a column the role reads that has stats or an index (`Stat[...]` or
  `Indexed`). Repeat it (`status=failed&status=queued`) for any of several values. An empty
  value is a value: `status=` matches the empty string.
- `since=` takes a length of time (`90s`, `15m`, `2h`, `3d`) or an ISO datetime, on a hyper
  model's key.
- `size=` is the most rows returned (default 50, at most 10,000).
- `after=` is the last key of the previous page.

Anything else is a 400 that lists the filters the role has, so a hidden column cannot be named.

**Formats.** Search rows stream as NDJSON (`application/x-ndjson`), one object a line. A request
that accepts `application/msgpack` gets MessagePack instead: one value a row, back to back. A
search reads its rows a page at a time, so it stops when the client goes away. Single rows are
JSON, or MessagePack on request.

**Status codes:**

- **401:** no bearer token, or one that fails verification (signature, expiry, audience,
  issuer).
- **403:** no membership, a role not held, a model the role does not see, a write the role
  may not make (a column it reads but may not give or set), a value outside its scope, or a
  budget exceeded. A budget's 403 names the budget and its limit; for a role with no row scope
  on the model, it names the count it refused too.
- **409:** an insert into an ordinary table whose key is taken (`conflict: a row with this key
  exists`). Only a role that may give the key meets one: one with no scope, or a scope on the
  key alone, which hides no row with a key it may give. A role whose scope reads any other
  column has its keys minted, and a hyper row's id is always minted.
- **400:** a filter, body or `X-Role` the grammar refuses, or a role that must be named. A body
  names only columns the role reads, and on POST those it may give: any other column, a hyper
  model's key included, is an unknown field, as a column that does not exist is.

- **503:** the request needs rows of an [offloaded](guide.md#offload-old-chunks-only-in-the-backup-target)
  chunk and the backup target cannot be read now, or would change one. A condition DuckDB cannot
  read there exactly is a 400. Both say only that the rows are archived; the
  `hypersqlite.server` log says which chunks and why.

**The active role** is named by the `X-Role` header. Without it, the caller gets the roles'
default if they hold it, else the one role they hold; holding several and no default, they
must name one (400).

## Tokens

By default the application signs its own tokens. `token <subject>` signs one with an Ed25519
key kept at the `server.key` setting: `server-key.pem` in the program's lib directory, made on
first use with mode 600. The token holds `sub`, `iss`, `aud` and `exp` (`--ttl`, default 1h),
and nothing about roles. There is no login endpoint: give the token to its holder.

To accept another issuer's tokens instead, set `server.public_key` (PEM text, or a path to it)
or `server.jwks` (the issuer's JWKS address); `token` is then refused. `server.issuer` and
`server.audience` are the `iss` and `aud` every token must carry. Both default to the program's
name. Keep the key and the settings out of the repository: CmdKit reads them from
configuration files and the environment (`TASKS_SERVER_JWKS=...`).

## The commands

`hypersqlite.commands` holds the groups an application lists:

| Command | Does |
|---|---|
| `DatabaseCommand` (`db`) | `info`, `chunks`, `check`, `maintain`, `rotate`, `seal`, `warm`, `gc`, `drop` and `rebuild`, naming tables by table or model. `db chunks task` lists each chunk: state, rows, the time its keys span, and its replica |
| `ServeCommand` (`serve`) | serves the generated routes and the class's `routes`, in one process on one host, at `server.host` (127.0.0.1) and `server.port` (8000). Override `app()` to build your own Litestar application |
| `RoleCommand` (`role`) | `add <subject> <role>`, `drop <subject> [<role>]` (each takes `--issuer`, default `server.issuer`), `show <role>`, `list` |
| `TokenCommand` (`token`) | `token <subject> [--ttl 1h]`: an identity token signed with the application's own key |

A command of the application's own mixes in `Database` for `self.db`, the typed store over the
application's models with its roles.

## Your own routes

A handler can ask for the caller's narrowed store and the rest of the request's typed parts:

```python
@get('/summary')
async def summary(db: Scoped[RoleStore], where: Filter[Task]) -> list[StatusCount]:
    query = Task.where(where).group(Task.status).agg(n=count()).into(StatusCount)
    return await asyncio.to_thread(db.all, query)
```

| Parameter | Is |
|---|---|
| `Scoped[RoleStore]` | the request's `RoleStore`: its role, its identity, its budget |
| `Filter[Model]` | the query string's condition, in the search grammar (None when there is none) |
| `Page` | a key cursor from `after` and `size` |
| `Claims` | the verified identity (`Who`) of a caller who holds a role here: a token alone is 403 |

A handler that writes reads first, without a block, and does everything slow there: other
services, parsing, checks. Then it opens one block for the writes, in one hop to a thread, so
nothing else is awaited while the block holds index.db's write lock. Whatever the writes
depend on is read again inside the block, because the first reads may be stale by then. Here
`Host` has a `holder` column naming the task that holds it, and `Release` is an ordinary table:

```python
def release(db: RoleStore, name: str, key: UUID) -> bool:
    with db.transaction() as tx:  # the role applies to every call in it
        host = tx.get(Host, name)
        if host is None or host.holder != key:  # gone, or a retry that already landed
            return False
        tx.set(Host, name, holder=None)
        tx.insert(Release(host=name, task=key))
        return True


@post('/release/{name:str}/{key:uuid}')
async def release_host(db: Scoped[RoleStore], name: str, key: UUID) -> bool:
    return await asyncio.to_thread(release, db, name, key)
```

A retried request runs the block again, finds the host released, and writes nothing. The
generated routes never open a block. The [guide](guide.md#four-cases) has the other cases:
a bundle of results, a hyper write that belongs with an ordinary one, and shedding history.

`ServeCommand` wires them for the routes the class lists. In an application of your own, the
`Server` plugin does the same and adds the generated routes:

```python
from hypersqlite.server import Auth, Server, router

auth = Auth(
    audience='tasks', issuer='https://idp.example.org/', jwks='https://idp.example.org/jwks'
)
app = Litestar(route_handlers=[summary], plugins=[Server(db, ROLES, auth=auth)])
# or only the generated routes, beside handlers that need none of the markers:
app = Litestar(route_handlers=[my_routes, router(db, ROLES, auth=auth)])
```

Without `auth=`, `router` and `Server` read `HYPERSQLITE_SERVER_AUDIENCE`,
`HYPERSQLITE_SERVER_ISSUER`, and `HYPERSQLITE_SERVER_PUBLIC_KEY` or `HYPERSQLITE_SERVER_JWKS`.
`Auth(secret=...)` (HS256) exists for tests only.

## Not here, yet

- A typed query endpoint (aggregates and groups over HTTP) and a remote client.
- Arrow responses.
- An audit log or a live tail.

One process serves a site on one host. Aggregates and anything beyond the generated routes
belong in the application's own handlers.
