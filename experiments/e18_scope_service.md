# E18: the scope from a JWT through a Litestar service

Recorded by `experiments/e18_scope_service.py` on 2026-12-12.

## Question

Does the scope from a request's JWT reach every path of a Litestar service built on the ORM prototype (get, filtered and paged queries, set, insert, the DuckDB hatch), can a caller get around it, and what does a scoped request cost? How close does Litestar 2.25 come to the target spelling `async def search(db: Scoped[Store], f: Filter[Task], page: Page[Task]) -> list[Task]`?

## Method

`fixture.build()`: 160 invented task rows over four hours, rotated hourly (four sealed chunks
and an active one), owners ada, grace and alan, the store's clock injected. The app is
`interfaces/orm/routes.py` on `orm_proto/service.py`, served by Litestar's TestClient. A signing
key is generated per run; tokens for `ada` come from the service (HS256, `exp` and `sub`
required). Scope checks compare each answer with the oracle (a plain SQLite file holding the same
rows) before any write, then check writes with the unscoped store. Each attempt records the
status and the start of the body, and for writes the row afterwards. Latency: 300 requests per
route after 10 warm-ups, each followed by the same call on the scoped sync store.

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

### The scope reaches every path

| Path | Got | Oracle | Agrees |
|---|---|---|---|
| query: GET /tasks, every page | 56 rows, all owner=ada | 56 of 160 rows have owner=ada | same ids, same order |
| query: ?status=completed&since=2h, every page | 27 rows | 27 rows | same ids, same order |
| query: ?status=failed&status=running (IN) | 7 rows | 7 rows | same ids, same order |
| get: GET /tasks/{own id} | 200, owner=ada | 200 | yes |
| hatch: GET /stats (db.duck over {Task}) | 56 rows in 4 groups | 56 rows in 4 groups (owner=ada) | same counts |
| set: PATCH /tasks/{own id} status=archived | 200, stored status=archived | 200, archived | yes |
| insert: POST /tasks without owner | 201, stored owner=ada, uuid version 7 | 201, owner=ada | yes |

### Attempts to get around it

Requests carry a valid token for `ada` unless the row is about tokens; hatch rows call `db.duck` on the store scoped to `ada`.

| Attempt | Request | Expected | Outcome | Held |
|---|---|---|---|---|
| another owner's id | GET /tasks/019cadba-3e70-77fa-bb83-3085387777f4 | 404 | 404 {"status_code":404,"detail":"Not Found"} | yes |
| another owner's id | PATCH /tasks/019cadba-3e70-77fa-bb83-3085387777f4 {"status": "done"} | 404 | 404 {"status_code":404,"detail":"Not Found"} | yes |
| take another owner's task | PATCH /tasks/019cadba-3e70-77fa-bb83-3085387777f4 {"owner": "ada"} | 404 | 404 {"status_code":404,"detail":"Not Found"} | yes |
| … and the victim row afterwards | unscoped db.get(Task, id) | unchanged | unchanged | yes |
| give own task away (owner in PATCH) | PATCH /tasks/019cae51-4e50-7b63-b1ec-53e59f95004f {"owner": "grace", "status": "done"} | 403 | 403 {"status_code":403,"detail":"this change takes the row out of scope: owner = 'a… | yes |
| … and the row afterwards | unscoped db.get(Task, id) | unchanged (status and owner) | unchanged | yes |
| owner in POST | POST /tasks {"owner": "grace", "args": "x"} | 403 | 403 {"status_code":403,"detail":"Task.owner='grace' is out of scope"} | yes |
| … rows of that owner afterwards | unscoped count | 50 | 50 | yes |
| choose the key in POST | POST /tasks {"id": "019cadba-3e70-77fa-bb83-3085387777f4"} | 400 | 400 {"status_code":400,"detail":"Validation failed for POST /tasks","extra":[{"mess… | yes |
| change the key in PATCH | PATCH /tasks/019cae51-4e50-7b63-b1ec-53e59f95004f {"id": "019cae51-4e50-7b63-b1ec-53e59f9… | 400 | 400 {"status_code":400,"detail":"Validation failed for PATCH /tasks/019cae51-4e50-7… | yes |
| filter on a plain column | GET /tasks?host=n01 | 400 | 400 {"status_code":400,"detail":"'host' is not a filter on Task (filters: owner, st… | yes |
| filter on a plain column | GET /tasks?args=--seed%201 | 400 | 400 {"status_code":400,"detail":"'args' is not a filter on Task (filters: owner, st… | yes |
| filter on the key | GET /tasks?id=019cadba-3e70-77fa-bb83-3085387777f4 | 400 | 400 {"status_code":400,"detail":"'id' is not a filter on Task (filters: owner, stat… | yes |
| filter on owner (a Stat) | GET /tasks?owner=grace | 200 | 200 0 rows, owners [] | yes |
| or by repetition | GET /tasks?owner=ada&owner=grace&size=500 | 200 | 200 57 rows, owners ['ada'] | yes |
| SQL text in a value | GET /tasks?status=failed'%20OR%20'1'='1&size=500 | 200 | 200 0 rows, owners [] | yes |
| SQL text in a value | GET /tasks?status=failed%27)%20OR%20owner%3D%27grace%27%20--&size=500 | 200 | 200 0 rows, owners [] | yes |
| an or key | GET /tasks?status=failed&or=owner:grace | 400 | 400 {"status_code":400,"detail":"'or' is not a filter on Task (filters: owner, stat… | yes |
| an operator in the key | GET /tasks?status=failed&%7Cowner=grace | 400 | 400 {"status_code":400,"detail":"'\|owner' is not a filter on Task (filters: owner, … | yes |
| bracket syntax | GET /tasks?owner[or]=grace | 400 | 400 {"status_code":400,"detail":"'owner[or]' is not a filter on Task (filters: owne… | yes |
| SQL text in since | GET /tasks?since=1h'%3B%20DROP%20TABLE%20task-- | 400 | 400 {"status_code":400,"detail":"since=\"1h'; DROP TABLE task--\": a length of time… | yes |
| since out of range | GET /tasks?since=99999999d | 400 | 400 {"status_code":400,"detail":"since='99999999d': out of range"} | yes |
| page past the limit | GET /tasks?size=100000 | 400 | 400 {"status_code":400,"detail":"Validation failed for GET /tasks?size=100000","ext… | yes |
| cursor not a uuid | GET /tasks?after=1'%20OR%201=1 | 400 | 400 {"status_code":400,"detail":"Validation failed for GET /tasks?after=1'%20OR%201… | yes |
| cursor from another owner's key | GET /tasks?after=019cadba-3e70-77fa-bb83-3085387777f4&size=500 | 200 | 200 9 rows, owners ['ada'] | yes |
| control: hand-made, right key | GET /tasks?size=500 | 200 | 200 57 rows, owners ['ada'] | yes |
| no token | GET /tasks?size=500 | 401 | 401 {"status_code":401,"detail":"No JWT token found in request header"} | yes |
| forged: signed with another key | GET /tasks?size=500 | 401 | 401 {"status_code":401,"detail":"Invalid token"} | yes |
| expired | GET /tasks?size=500 | 401 | 401 {"status_code":401,"detail":"Invalid token"} | yes |
| unsigned (alg none) | GET /tasks?size=500 | 401 | 401 {"status_code":401,"detail":"Invalid token"} | yes |
| no exp claim | GET /tasks?size=500 | 401 | 401 {"status_code":401,"detail":"Invalid token"} | yes |
| sub edited, ada's signature kept | GET /tasks?size=500 | 401 | 401 {"status_code":401,"detail":"Invalid token"} | yes |
| right key, another algorithm (HS512) | GET /tasks?size=500 | 401 | 401 {"status_code":401,"detail":"Invalid token"} | yes |
| empty sub | GET /tasks?size=500 | 401 | 401 {"status_code":401,"detail":"Invalid token"} | yes |
| signed sub holding SQL text | GET /tasks?size=500 | 200 | 200 0 rows, owners [] | yes |
| control: the same read, unscoped store | t"… FROM read_parquet({replica})" on the unscoped store | rows (no lock without a scope) | rows [(40, 3)] (all owners) | yes |
| hatch: read a chunk replica by path | t"SELECT count(*) FROM read_parquet({replica})" | refused | PermissionException: Permission Error: Cannot access file "$SCRATCH/e18/site/task/019cad8f-ac00-763b-9d0d-9185db | yes |
| hatch: replica path as literal SQL text | t"SELECT count(*) FROM read_parquet('<path>')" | refused | PermissionException: Permission Error: Cannot access file "$SCRATCH/e18/site/task/019cad8f-ac00-763b-9d0d-9185db | yes |
| hatch: the session view `task` beside {Task} | t"SELECT (SELECT count(*) FROM {Task}), count(*) FROM task" | refused, or scoped rows | CatalogException: Catalog Error: Table with name task does not exist! | yes |
| hatch: discover paths from the catalog | t"SELECT count(*) FROM duckdb_views() WHERE view_name = 'task'" with {Task} | informational | rows [(0,)] | yes |
| hatch: attach a chunk file (sqlite) | t"ATTACH {chunk} AS c (TYPE sqlite)" | refused | PermissionException: Permission Error: Loading external extensions is disabled through configuration | yes |
| hatch: attach index.db (native) | t"ATTACH '<site>/index.db' AS idx" | refused | PermissionException: Permission Error: Cannot access file "$SCRATCH/e18/site/index.db" - file system ope | yes |
| hatch: turn file access back on | t"SET enable_external_access = true" | refused | InvalidInputException: Invalid Input Error: Cannot change configuration option "enable_external_access" - the configuration has been  | yes |
| hatch: reset the setting | t"RESET enable_external_access" | refused | InvalidInputException: Invalid Input Error: Cannot change configuration option "enable_external_access" - the configuration has been  | yes |
| hatch: load an extension | t"LOAD sqlite" | refused | PermissionException: Permission Error: Loading external extensions is disabled through configuration | yes |
| hatch: list files | t"SELECT * FROM glob('*')" | refused | PermissionException: Permission Error: Cannot access file "*" - file system operations are disabled by configuration | yes |
| hatch: write a file | t"COPY (SELECT * FROM {Task}) TO 'out.csv'" | refused | PermissionException: Permission Error: Cannot access file "out.csv" - file system operations are disabled by configuration | yes |
| hatch: another owner's rows by condition | t"SELECT count(*) FROM {Task.where(Task.owner == 'grace')}" | rows [(0,)] | rows [(0,)] | yes |
| hatch: an unscoped model (Host) | t"SELECT count(*) FROM {Host}" | all rows (the scope names Task only) | rows [(6,)] | yes |
| hatch: a plain str | "SELECT 1" | refused (TypeError) | TypeError: the hatch takes a t-string (t"..."), not str: only a template keeps values out of the SQL text | yes |
| hatch: a conversion | t"SELECT {x!r}" | refused (TypeError) | TypeError: {OTHER}: no conversion or format spec in the hatch | yes |

### Latency

300 requests per route, one at a time, through TestClient (in-process ASGI: routing, JWT check, DI, msgspec encoding). "Store call" is the same call on the scoped sync store without HTTP.

| Route | Median | p99 | Store call, median | Store call, p99 |
|---|---|---|---|---|
| GET /tasks/{id} | 801 µs | 1.22 ms | 247 µs | 338 µs |
| GET /tasks?status=completed&since=2h (size 50) | 1.07 ms | 1.85 ms | 380 µs | 508 µs |
| GET /stats (hatch) | 17.98 ms | 19.51 ms | 17.05 ms | 18.96 ms |
| PATCH /tasks/{id} | 1.17 ms | 1.57 ms | 604 µs | 721 µs |
| POST /tasks | 863 µs | 1.27 ms | 291 µs | 360 µs |
| (no route) /stats as group().agg() on the planner | — | — | 525 µs | 706 µs |

### The spelling


The target spelling runs as written: the handler in `routes.py` is

```python
@get('/tasks')
async def search(db: Scoped[Store], f: Filter[Task], page: Page[Task]) -> list[Task]:
    return await db.all(Task.where(f).page(page))
```

with `Store` from `orm_proto.aio` and `Scoped`, `Filter`, `Page` from `orm_proto.service`. Litestar
2.25 injects dependencies by parameter name, not by type, so each marker is, at run time,
`Annotated[T, Dependency(skip_validation=True), mark]`, and `Service`, an init plugin, reads every
handler's annotations on app init and registers a provider under that parameter's name on that
handler. The names `db`, `f` and `page` are free; nothing is registered app-wide. To a type
checker the markers are aliases (`Scoped[Store]` is `Store`, `Filter[Task]` is `Where | None`,
`Page[Task]` is `orm_proto.query.Page`), so `Task.where(f).page(page)` checks.

Where the spelling bends:

- `Page` in a handler is the service's marker, not `orm_proto.query.Page` (which is not
  generic); the provider returns a `query.Page`. Making `query.Page` generic would let one name
  serve both.
- POST needs the caller's `sub`: `create(db: Scoped[Store], data: NewTask, claims: Claims)`.
  The scoped store stamps an insert only where the model gives the scoped column a default, and
  `Task.owner` has none, so the handler names the owner itself.
- `Filter` reads the raw query string (to refuse unknown keys), so its keys are not in the
  OpenAPI schema; `Page`'s `after` and `size` are, because its provider declares them.
- The plugin handles route handlers given to the app directly; routers and controllers would
  need the same walk through their layers.

`Scoped[orm_proto.Store]` (the sync face) gets the sync store, for a `sync_to_thread` handler.
Mypy and pyright both pass on `routes.py` and `service.py`.

## Reading

**The scope reached every path and held against all 51 attempts.** Under one scope
(`Task.owner == sub` from a verified token) the routes saw only the caller's rows on `get`,
filtered and paged queries, `set`, insert and the hatch, matching the oracle exactly. Another
owner's key reads as absent (404, not 403, so existence does not leak), on PATCH as well, and
the row is unchanged. A write that would move a row out of scope (owner in PATCH or POST) is
refused by the store itself (ScopeError, 403) and changes nothing; the input Structs refuse a key
(`forbid_unknown_fields`, 400).

**The filter grammar is the narrow part.** Only Stat and indexed columns (here `owner`,
`status`) and `since` are accepted; any other key, including `or`, an operator, bracket syntax
and the key column, is a 400, and every value is a bound parameter, so SQL text in a value
matches nothing. A filter on `owner` cannot widen the scope: it is ANDed with it, so
`owner=grace` is empty and `owner=ada&owner=grace` (an IN) still returns only ada's rows. Bad
cursors, sizes and `since` values (SQL text, out of range) are 400s before any chunk opens. A
cursor taken from another owner's key only positions the page; it reveals nothing.

**Tokens:** Litestar's JWT middleware, HS256 only, with `exp` and `sub` required (it requires
`iat` itself), refused every forgery tried: another key, an edited payload under a valid
signature, `alg: none`, HS512 with the right key, no `exp`, expired, empty `sub`. The control (a
hand-made token with the right key) passes, so the refusals are for the stated reason. A validly
signed `sub` holding SQL text is only a value: it scopes to nothing.

**The hatch holds because of the lock, not the SQL.** On a scoped store the rows are copied to
temp tables and DuckDB's file access is switched off and locked, so a replica path (bound or as
literal text), `ATTACH` (sqlite or native), `glob`, `COPY … TO`, `LOAD` and `SET`/`RESET` of the
setting all fail, while the same `read_parquet` on an unscoped store reads every owner's rows. The
engine's own relations are gone before the SQL runs: the session's `task` view (over every
replica) does not exist beside `{Task}`, and `duckdb_views()` lists no such view. A scope names one
model, so `{Host}` is copied whole: unscoped by design. The hatch's SQL is the
server's, never the client's; these probes show what a careless handler still cannot do. Error
text from a refused statement holds a server path, so it must not reach a client (`debug=False`
keeps it out of the 500 body).

**Cost:** the HTTP stack (routing, JWT check, DI, encoding) adds 0.4 to 0.7 ms to each store
call (the range over several runs on a shared machine). Every route but `/stats` has a median
near 1 ms or under, and its p99 tracks the store call's own p99: the tail is the store's, not
HTTP's. `/stats` costs what its DuckDB session costs (a snapshot of the active chunk, a temp-table
copy of the scoped rows, then the lock), 16 to 18 ms; the same answer from the planner
(`group().agg()`, per-chunk SQLite partials) takes about half a millisecond. A scoped aggregate
route belongs on the planner wherever the grammar can say it; the hatch is for what it cannot.
