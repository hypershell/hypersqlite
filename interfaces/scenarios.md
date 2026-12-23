# Scenario sheet

Nine everyday scenarios and a set of server routes, each coded every way the open surface
questions allow, so the choices can be made by looking at code. Each axis below names its
variants, then shows each scenario it touches in each variant, one after another.

**What runs.** Every variant marked *runs* is code under [`scenarios/`](scenarios/): it runs on
the current library and checks its answer against a plain SQLite oracle that received the same
writes. Variants the library does not have are made real by small prototypes in
[`scenarios/_proto.py`](scenarios/_proto.py); a prototype is not the API. Variants marked
*sketch* do not run, because they need a name or a dependency that does not exist yet (Litestar,
msgspec, `hypersqlite.aio`).

```sh
uv run python interfaces/scenarios/scoping.py   # or rows, lookup, update, aggregates, insert, concurrency
```

**The fixture** ([`scenarios/_fixture.py`](scenarios/_fixture.py)) is a task table:

- `host` is an ordinary table in `index.db`.
- `task` is a hyper table, rotated hourly, with stats on `status` and `host` and an index on
  `status`. It holds four hours of invented rows: four sealed chunks and an active one.

| # | Scenario | Axes that touch it |
|---|---|---|
| 1 | Insert, ordinary table | 7, 9 |
| 2 | Insert, hyper table | 7, 9 |
| 3 | Lookup by key, ordinary table | 2, 3 |
| 4 | Lookup by key, hyper table | 2, 3, 7 |
| 5 | Filter without the key, hyper table | 1, 2, 6, 8 |
| 6 | Join hyper to ordinary | 1, 8 |
| 7 | Aggregate with a predicate | 1, 5 |
| 8 | Update by id | 4, 7 |
| 9 | Newest N | 1, 2 |
| R | Server routes: POST /tasks, GET /tasks/{id}, PATCH /tasks/{id}, GET /tasks?status=&since=, GET /stats | all |

Each axis ends with its evidence and a recommendation. The recommendation is the foreman's
reading of the evidence, and the choice stays open.

---

## Axis 1. Scoping a chunk query

> **Ruled 2026-12-12: B, the predicate-carrying TEMP view, is the read behavior** (literal or
> function form; the TEMP-table form is out). Whether `{where}` stays alongside it is still open.
> Not yet built.

Code: [`scenarios/scoping.py`](scenarios/scoping.py). Evidence: [E11](../experiments/e11_temp_view.md).

- **A · `{where}` template** (runs, today). The application writes `{where}` (or `{where:t}`
  under an alias) into its SQL, and the plan's predicate goes there with bound parameters. A
  template without `{where}` is refused.
- **B · TEMP view** (runs, prototype `ViewPlan`). Each chunk connection gets a TEMP view named
  like the table, whose WHERE holds the plan's predicate with its values rendered as literals.
  The application's plain SQL sees only the plan's rows.

**5. Filter without the key**

```python
# A
plan = task.plan((task.c.status == 'failed') & (task.c.host == 'n03'))
rows = list(plan.query('SELECT id, exit_code FROM task WHERE {where} ORDER BY id'))
```

```python
# B
plan = ViewPlan(task, (task.c.status == 'failed') & (task.c.host == 'n03'))
rows = list(plan.query('SELECT id, exit_code FROM task ORDER BY id'))
```

**6. Join hyper to ordinary** (`host` is reached through `idx`, `index.db` attached read-only)

```python
# A
plan = task.plan(task.c.status == 'failed')
rows = list(
    plan.merge(
        'SELECT t.id, h.rack FROM task AS t JOIN idx.host AS h ON h.name = t.host '
        'WHERE {where:t} ORDER BY t.id'
    )
)
```

```python
# B
plan = ViewPlan(task, task.c.status == 'failed')
rows = list(
    plan.merge(
        'SELECT t.id, h.rack FROM task AS t JOIN idx.host AS h ON h.name = t.host ORDER BY t.id'
    )
)
```

**7. Aggregate per chunk in SQLite** (axis 5 compares this with DuckDB)

```python
# A
plan = task.plan(task.c.id.time_between(now - timedelta(hours=2), now))
template = (
    'SELECT status, count(*), sum(duration) FROM task WHERE {where} AND status != :q '
    'GROUP BY status'
)
parts = plan.map(
    lambda conn, chunk: conn.execute(*chunk.render(template, {'q': 'queued'})).fetchall()
)
```

```python
# B
plan = ViewPlan(task, task.c.id.time_between(now - timedelta(hours=2), now))
sql = 'SELECT status, count(*), sum(duration) FROM task WHERE status != ? GROUP BY status'
parts = plan.map(lambda conn, chunk: conn.execute(sql, ('queued',)).fetchall())
```

**9. Newest N**

```python
# A
rows = task.plan().latest(
    5, 'SELECT id, status FROM task WHERE {where} ORDER BY id DESC LIMIT :n', {'n': 5}
)
```

```python
# B
rows = ViewPlan(task).latest(5, 'SELECT id, status FROM task ORDER BY id DESC LIMIT 5')
```

**Evidence (E11, SQLite 3.53.1, a 1M-row chunk).**

- With literal values, B uses the same index as A in every case, runs in the same time, and
  returns the template's rows in all 400 random predicate pairs. Values read through a
  deterministic function do the same. Values read from a TEMP table lose key-range index use, so
  that form is out.
- Creating the view adds about 25 µs to a chunk open of about 150 µs. Re-scoping a cached
  connection costs about 30 µs, and it resets that connection's prepared statements.
- Literals read back exactly for 100,000 random values plus edge cases: 64-bit integer extremes,
  signed zero, subnormals, infinities, quotes, NUL and non-ASCII text, and blobs. NaN has no
  SQLite value and is refused.
- In B the scope is a convenience, not a guard: `main.task` still reaches every row. A view is
  read-only, so write contexts keep the table. With positional `?` in B the application's
  parameters no longer share a namespace with the plan's.

**Recommendation: B.** It removes the commonest mistake (a missing or unaliased `{where}`)
for about 25 µs a chunk, and plain SQL reads like SQL. `plan.verify` stays, to compare pruned
and unpruned runs.

---

## Axis 2. Rows

Code: [`scenarios/rows.py`](scenarios/rows.py).

- **A · tuples** (runs, today). The key comes back as SQLite stores it, a 16-byte blob.
- **B · `sqlite3.Row`** (runs, prototype row factory). Rows are indexable by name or position.
- **C · `into=`** a dataclass or a msgspec `Struct` (dataclass runs, prototype `into`; Struct
  is a sketch). Fields are filled by column name, and a field typed `uuid.UUID` gets the key as
  a UUID.

**5. Filter without the key** (same plan in each; only the rows differ)

```python
# A
rows = list(plan.query('SELECT * FROM task WHERE {where} ORDER BY id'))
# (b'\x01\x9c...', 'failed', 'n03', 6, 576.9, '--seed 552')
```

```python
# B
rows = query(plan, 'SELECT * FROM task WHERE {where} ORDER BY id', rows=sqlite3.Row)
# row['status'], row[0], dict(row)
```

```python
# C
@dataclass
class Task:
    id: uuid.UUID
    status: str
    host: str | None
    exit_code: int | None
    duration: float | None
    args: str


rows = query(plan, 'SELECT * FROM task WHERE {where} ORDER BY id', rows=into(Task))
# Task(id=UUID('019cad9e-c730-7839-9850-66cc242bb4bd'), status='failed', host='n03', ...)
```

**4. Lookup by key** takes the same `rows=` argument: see axis 3.

**Inside this axis, two smaller choices.**

- *Where `into=` is given:* per call (`plan.query(..., into=Task)`), per table handle
  (`store.table('task', into=Task)`, so every read of it returns `Task`), or both.
- *The key in plain tuples:* bytes, as SQLite stores them (today), or converted to `uuid.UUID`
  on every row, which costs Python work per row.

**Recommendation: A by default, with C given per table handle and per call.** C should take any
callable, so a dataclass, a msgspec `Struct` and a function all work. Keys stay bytes in plain
tuples and become `uuid.UUID` where the target type says so.

---

## Axis 3. Lookup by key

Code: [`scenarios/lookup.py`](scenarios/lookup.py).

- **A · a plan on the key** (runs, today).
- **B · `table.get(key)` and `table.get_many(keys)`** (runs, prototype). `get` returns the row
  or None; `get_many` returns rows in key order and leaves out missing keys.

**3. Ordinary table**

```python
# A, or just SQL on store.index, as for anything in index.db
row = next(host.plan(host.c.name == 'n04').query('SELECT * FROM host WHERE {where}'), None)
row = store.index.execute('SELECT * FROM host WHERE name = ?', ('n04',)).fetchone()
```

```python
# B
row = host.get('n04')
```

**4. Hyper table**

```python
# A
row = next(task.plan(task.c.id == key).query('SELECT * FROM task WHERE {where}'), None)
```

```python
# B
row = task.get(key)  # or task.get(key, into=Task)
rows = task.get_many([k1, k2, k3])
```

**Evidence.** A plan on one key reads 2 of the fixture's 5 chunks: the sealed chunk whose bounds
hold the key, and the active chunk, which has no bounds yet and so is always kept. B cannot avoid
that read, because rows are routed by arrival, but it can stop at the first hit.

**Recommendation: B.** It is the commonest read in a service. Returning None follows `dict.get`;
a `table[key]` that raises `KeyError` could come with it.

---

## Axis 4. Update by id

Code: [`scenarios/update.py`](scenarios/update.py). Scenario 8: mark a task completed.

- **A · the write context alone** (runs, today).
- **B · a write template that binds the id** (runs, prototype `update_row`). `{id}` becomes
  `id = :_id`.
- **C · a mapping, no SQL** (runs, prototype `set_row`).

```python
# A
with task.update(key) as conn:
    conn.execute('UPDATE task SET status = ?, exit_code = ? WHERE id = ?', ('completed', 0, key))
```

```python
# B
task.update_row(
    key,
    'UPDATE task SET status = :status, exit_code = :code WHERE {id}',
    status='completed',
    code=0,
)
```

```python
# C
task.set(key, status='completed', exit_code=0)
```

All three run the same dirty cycle: claim, write, release, version bump. In all three the write
guard refuses inserts and key changes.

**Recommendation: keep A and add C.** A stays for multi-statement changes. C covers the common
single-row update without SQL. B adds a third template syntax (`{id}` beside `{where}`) for
little that A does not already do.

---

## Axis 5. Aggregates

Code: [`scenarios/aggregates.py`](scenarios/aggregates.py). Scenario 7: count and mean duration
by status over the last two hours.

- **A · combined per chunk in Python** (runs).
- **B · the rule "aggregates go to `.duckdb()`"** (runs).

```python
# A
plan = task.plan(task.c.id.time_between(now - timedelta(hours=2), now))
count, total = Counter(), Counter()
for status, n, s in plan.query(
    'SELECT status, count(*), sum(duration) FROM task WHERE {where} GROUP BY status'
):
    count[status] += n
    total[status] += s or 0.0
means = {k: (count[k], total[k] / count[k] if total[k] else None) for k in count}
```

```python
# B
with plan.duckdb() as session:  # one view, `task`, holding exactly the plan's rows
    rows = session.execute(
        'SELECT status, count(*), avg(duration) FROM task GROUP BY status'
    ).fetchall()
```

```python
# B, an ordinary table copied in: a median, which A cannot combine from parts
with task.plan(task.c.status == 'completed').duckdb(tables=['host']) as session:
    rows = session.execute(
        'SELECT h.rack, count(*), median(t.duration) FROM task t '
        'JOIN host h ON h.name = t.host GROUP BY h.rack'
    ).fetchall()
```

**Evidence.** A works only for aggregates that decompose: count, sum, min, max, and a mean
rebuilt from sum and count. A median, a distinct count or a percentile needs every row. B uses
fresh replicas where they exist and snapshots live chunks (E10), and one DuckDB view over 50
replicas plans in milliseconds.

**Recommendation: B as the documented rule.** `plan.map` stays for custom per-chunk work. A
should not get a helper of its own.

---

## Axis 6. Naming (sketch)

How a table is reached, what scopes a read, the column namespace, and marking a table hyper.
Today's names run. The alternatives are sketches, because only the names change.

| Concept | Today | Alternative B | Alternative C |
|---|---|---|---|
| the site | `Store(path)` | `Database(path)` | `connect(path)` |
| reach a table | `store.table('task')` | `store['task']` | `store.task` |
| scope a read | `task.plan(pred)` | `task.where(pred)` | `task.select(pred)` |
| columns | `task.c.status` | `task.col.status` | `Col('status')` only |
| keyword filters | none | `task.where(status='failed')` | `task.filter(status='failed')` |
| time on the key | `task.c.id.time_between(a, b)` | `task.between(a, b)` | `task.since(a)` |
| per-chunk helpers | `query`, `merge`, `latest`, `map` | `rows`, `ordered`, `newest`, `each` | `query(order=..., limit=...)` |
| mark hyper | `task.make_hyper('@hourly', stats=[...])` | `task.hyper(rotate='@hourly', stats=[...])` | `store.create_hyper(ddl, ...)` |

Scenario 5 in each:

```python
# Today
rows = list(
    store.table('task')
    .plan((task.c.status == 'failed') & (task.c.host == 'n03'))
    .query('SELECT id, exit_code FROM task WHERE {where} ORDER BY id')
)
```

```python
# B (with axis 1 B, no {where})
rows = list(
    store['task']
    .where(status='failed', host='n03')
    .rows('SELECT id, exit_code FROM task ORDER BY id')
)
```

```python
# C
rows = list(
    store.task.select(Col('status') == 'failed', Col('host') == 'n03').query(
        'SELECT id, exit_code FROM task', order='id'
    )
)
```

**Notes.**

- `store.task` collides with Store's own attributes (`store.close`, `store.index`), so C needs
  a rule for clashes. `store['task']` has no collision.
- `task.c.status` keeps column names apart from method names. Keyword filters
  (`where(status='failed')`) cover equality only, so expressions still need a column object.
- `plan` names what the object is (the chunks a predicate keeps). `where` and `select` name
  what the user wants.

**Recommendation:** `store['task']`, `where(...)` with keyword equality alongside column
expressions, and the four helpers kept but named for what they return. This axis is mostly
taste.

---

## Axis 7. Async

Code: [`scenarios/concurrency.py`](scenarios/concurrency.py). Scenarios 2, 4 and 8 from an event
loop. The routes below show it in a server.

- **A · sync calls in a worker thread** (runs). This is what Litestar's `sync_to_thread=True`
  does.
- **B · a `hypersqlite.aio` wrapper** (runs, prototype `AsyncTable`). It has the same methods,
  awaited, run in the library's own worker threads.

```python
# A
[key] = await asyncio.to_thread(task.insert, [{'status': 'queued', 'args': '--seed 9'}])
await asyncio.to_thread(task.set, key, status='running', host='n02')
row = await asyncio.to_thread(task.get, key)
```

```python
# B
task = aio.Table(store.table('task'))  # or aio.Store(path).table('task')
[key] = await task.insert([{'status': 'queued', 'args': '--seed 10'}])
await task.set(key, status='running', host='n02')
row = await task.get(key)
```

**Evidence and a constraint.** SQLite work blocks, so B is a thread pool with async names. One
fact binds both variants: a `Table` caches one writer, and threads share it (review finding 7).
Calls from several worker threads at once need a writer per thread. That is an engine fix,
waiting on this axis.

**Recommendation: A, documented, with B later as a thin wrapper if wanted.** Either way, the
writer becomes per thread.

---

## Added axes

The current code shows three more choices that matter to how an application talks to the store.

### Axis 8. Who holds a chunk connection

- **A · a fresh connection per chunk** (today). `with chunk as conn:` opens one and closes it
  at the end of the block (about 150 µs, E11). The application may hold it inside the block.
- **B · the library's per-thread connections, re-scoped per plan** (about 30 µs with axis 1 B,
  E11). The application never holds one. Helpers yield rows, and `with chunk as conn:` lends a
  connection only for the block.

This matters most with axis 1 B, since re-scoping a cached connection costs a fifth of a fresh
open. **Recommendation: B with axis 1 B; otherwise A.**

### Axis 9. The insert form

Code: [`scenarios/insert.py`](scenarios/insert.py).

- **A · mappings** (runs, today). Returns the minted keys.
- **B · SQL in a batch** (runs, today). `new_id()` is an SQL function, and `RETURNING id` works.
- **C · objects** (runs, prototype `insert_objects`). The gate ruled out `db.write(record)`;
  this axis reopens it only if rows come back as objects (axis 2 C).

**1. Ordinary table**

```python
# A
store.table('host').insert([{'name': 'n07', 'rack': 'r2', 'cores': 64}])
```

```python
# B
with store.table('host').batch() as conn:  # a transaction on index.db
    conn.execute('INSERT INTO host VALUES (?, ?, ?)', ('n08', 'r1', 32))
```

**2. Hyper table**

```python
# A
[key] = task.insert([{'status': 'queued', 'args': '--seed 1'}])  # the key is minted
```

```python
# B
with task.batch() as conn:  # the active chunk
    [(key,)] = conn.execute(
        "INSERT INTO task (id, status, args) VALUES (new_id(), 'queued', '--seed 2') RETURNING id"
    ).fetchall()
```

```python
# C
[key] = task.insert([NewTask('queued', '--seed 3')])  # a dataclass; a None key is minted
```

**Recommendation: A and B as today.** Add C only if axis 2 lands on C, so reading and writing
use the same types.

### Axis 10. The maintenance default

> **Ruled 2026-12-12: automatic by default, triggered by inserts, under the lease.** One pass runs
> in a short-lived thread on the extension route, or in a subprocess (inline if that cannot start)
> on the streaming route. There is no standing thread. A store-level switch turns it off for
> `db maintain` from cron or the API. Rotation stays on the insert path. A pass records the next
> due time in a column on `_lease`, which every process reads before trying for the lease, so at
> most one pass runs per interval; the insert takes the lease synchronously, and an in-process
> flag stops a second thread. Built in the release after `0.1.0a2`: the switch is
> `set_auto_maintain` (or `db auto`), and where no subprocess can start, the thread runs the pass
> without warming replicas ([engine guide](../docs/engine-guide.md#maintenance); write rates in
> [E35](../experiments/e35_write_rate.md)).

Rotation of idle tables, sealing, replica warming and garbage collection run where the
application lets them. Evidence: [E12](../experiments/e12_maintenance_thread.md).

- **A · explicit** (today): `store.maintain()` from the application, or `db maintain` from cron.
- **B · a cadence on calls** (today, the `MaintainedDatabase` mixin): a pass at most once per
  interval, run inline on whichever call comes due.
- **C · a thread in the process**, started with the store.
- **D · a subprocess** started with the store.

| Maintenance (E12) | Route | Rows/s | p99 | p99.9 | Max |
|---|---|---|---|---|---|
| none | — | 95,488 | 2.99 ms | 5.01 ms | 8.24 ms |
| thread | extension | 89,662 | 3.41 ms | 5.68 ms | 6.47 ms |
| thread | stream | 45,500 | 10.94 ms | 91.73 ms | 92.97 ms |
| process | extension | 88,825 | 3.61 ms | 5.97 ms | 9.39 ms |
| process | stream | 92,050 | 3.31 ms | 7.67 ms | 10.96 ms |

On DuckDB's extension route, a thread costs the writer what a process costs. On the streaming
route, used where the extension is missing, a thread holds the GIL through every row: the writer
loses half its rate and its p99.9 batch takes about 90 ms. B blocks the call that comes due for
the whole pass.

**Recommendation: A stays the default.** C becomes an option where the extension is present,
and falls back to D where it is not. B's inline pass is the one shape that stalls a request, so
it should go.

---

## Server routes

The five routes, once on today's surface and once on the recommended alternatives. Both are
sketches: Litestar and msgspec are not dependencies, and composition B uses names that do not
exist.

- Composition A, [`scenarios/routes_a_sketch.py`](scenarios/routes_a_sketch.py):
  - `{where}` templates, tuples converted by hand (the key from bytes);
  - plans for lookups, the write context for updates, DuckDB for stats;
  - sync handlers in a worker thread, maintenance from cron.
- Composition B, [`scenarios/routes_b_sketch.py`](scenarios/routes_b_sketch.py):
  - TEMP-view scoping, rows into a `Struct` per table handle;
  - `get` and `set`, DuckDB for stats;
  - `aio`, and a maintenance thread started with the app.

**GET /tasks/{id}**

```python
# A
@get('/tasks/{task_id:uuid}', sync_to_thread=True)
def read(task_id: uuid.UUID) -> dict:
    plan = task.plan(task.c.id == task_id)
    row = next(plan.query('SELECT * FROM task WHERE {where}'), None)
    if row is None:
        raise NotFoundException()
    return as_json(row)  # zip with column names, key bytes -> str(UUID)
```

```python
# B
@get('/tasks/{task_id:uuid}')
async def read(task_id: uuid.UUID) -> Task:
    if (row := await task.get(task_id)) is None:
        raise NotFoundException()
    return row
```

**GET /tasks?status=&since=**

```python
# A
@get('/tasks', sync_to_thread=True)
def search(status: str | None = None, since: datetime | None = None) -> list[dict]:
    predicate = None
    if status is not None:
        predicate = task.c.status == status
    if since is not None:
        window = task.c.id.time_between(since, datetime.now(UTC))
        predicate = window if predicate is None else predicate & window
    rows = task.plan(predicate).latest(
        100, 'SELECT * FROM task WHERE {where} ORDER BY id DESC LIMIT 100'
    )
    return [as_json(row) for row in rows]
```

```python
# B
@get('/tasks')
async def search(status: str | None = None, since: datetime | None = None) -> list[Task]:
    scope = task.where(status=status) if status else task.where()
    if since is not None:
        scope = scope.between(since, datetime.now(UTC))
    return await scope.newest(100, 'SELECT * FROM task ORDER BY id DESC LIMIT 100')
```

**PATCH /tasks/{id}**

```python
# A
@patch('/tasks/{task_id:uuid}', sync_to_thread=True)
def finish(task_id: uuid.UUID, data: dict) -> None:
    try:
        with task.update(task_id) as conn:
            conn.execute(
                'UPDATE task SET status = ?, exit_code = ? WHERE id = ?',
                (data['status'], data.get('exit_code'), task_id.bytes),
            )
    except KeyError:
        raise NotFoundException() from None
```

```python
# B
@patch('/tasks/{task_id:uuid}')
async def finish(task_id: uuid.UUID, data: Finish) -> None:
    if not await task.set(task_id, status=data.status, exit_code=data.exit_code):
        raise NotFoundException()
```

POST /tasks and GET /stats are in the two files. They differ only by axis 7 (`await`) and axis 2
(a `Struct` or a dict).

**Composition C, the ORM exploration** (runs, prototype; not the API):
[`orm/routes.py`](orm/routes.py) on [`orm/`](orm/README.md), every route scoped by the
request's JWT, checked by [E18](../experiments/e18_scope_service.md). The nine scenarios are in
[`orm/examples/scenarios.py`](orm/examples/scenarios.py).

```python
# C
@get('/tasks/{task_id:uuid}')
async def read(db: Scoped[Store], task_id: UUID) -> Task:
    if (row := await db.get(Task, task_id)) is None:
        raise NotFoundException()
    return row


@get('/tasks')
async def search(db: Scoped[Store], f: Filter[Task], page: Page[Task]) -> list[Task]:
    return await db.all(Task.where(f).page(page))


@patch('/tasks/{task_id:uuid}')
async def update(db: Scoped[Store], task_id: UUID, data: TaskPatch) -> Task:
    values = {k: v for k, v in msgspec.structs.asdict(data).items() if v is not UNSET}
    if (row := await db.set(Task, task_id, **values)) is None:
        raise NotFoundException()
    return row
```

---

## The rulings this sheet serves

| Ruling | Axis | Recommended |
|---|---|---|
| chunk query scoping | 1 | TEMP view, literal values |
| row types, `into=` | 2 | tuples by default; `into=` per table and per call |
| `get` | 3 | `get` and `get_many` |
| the update form | 4 | the write context, plus `set(key, **values)` |
| aggregates | 5 | "aggregates go to `.duckdb()`" |
| naming | 6 | `store['task']`, `where(...)`; mostly taste |
| async | 7 | sync in a worker thread, documented; writers per thread |
| connection ownership (added) | 8 | library-held, with axis 1's view |
| insert form (added) | 9 | mappings and SQL; objects only with axis 2 C |
| maintenance default | 10 | explicit; a thread on the extension route as an option |
