# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""E18: the scope from a JWT, through a Litestar service, and attempts to get around it.

The ORM prototype's Litestar glue (`interfaces/orm/orm_proto/service.py`) gives a handler
`Scoped[Store]` (the awaitable store narrowed by the request's verified JWT: `Task.owner ==
claims.sub`), `Filter[Task]` (a condition from the query string, Stat and indexed columns only)
and `Page[Task]` (a uuid7 cursor). The scenario sheet's five routes run on it
(`interfaces/orm/routes.py`). This experiment serves them with Litestar's TestClient over a store
from `fixture.build()` and asks:

1. Does the scope reach every path: get, queries (filter and page), set, insert and the DuckDB
   hatch? Each answer is compared with the oracle, a plain SQLite file holding the same rows.
2. Can a caller get around it? Another owner's key, a filter on a non-stat column, setting
   owner on a write, forged, expired and unsigned tokens, SQL text in a filter value, `and`/`or`
   tricks in the query string, and hatch SQL that reads a chunk's replica file or attaches a
   chunk directly. Each attempt and its outcome is recorded.
3. What a request costs: median and p99 per route over a few hundred requests, beside the same
   store call made directly.

Data is invented; the store's clock is injected. The signing key is generated per run.
"""

import base64
import json
import os
import secrets
import shutil
import statistics
import sys
import time
import uuid
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from string.templatelib import Template
from typing import Any

import jwt
from _common import HERE, fmt_s, md_table, scratch, write_result

ORM = HERE.parent / 'interfaces' / 'orm'
sys.path.insert(0, str(ORM))

import routes  # noqa: E402
from litestar.testing import TestClient  # noqa: E402
from orm_proto import avg, count  # noqa: E402
from orm_proto.fixture import Host, Task, World, build  # noqa: E402
from orm_proto.query import Page  # noqa: E402
from orm_proto.service import parse_filter  # noqa: E402

from hypersqlite.chunk import replica_path  # noqa: E402
from hypersqlite.ids import id_floor  # noqa: E402

REQUESTS = int(os.environ.get('E18_REQUESTS', '300'))
ME, OTHER = 'ada', 'grace'


# ---------------------------------------------------------------- helpers


def oracle_ids(world: World, where: str = '', params: tuple = ()) -> list[uuid.UUID]:
    sql = f'SELECT id FROM task WHERE owner = ? {where} ORDER BY id DESC'
    return [uuid.UUID(bytes=r[0]) for r in world.oracle.execute(sql, (ME, *params))]


def walk(client: TestClient, query: str, headers: dict, size: int = 25) -> list[uuid.UUID]:
    """Every page of GET /tasks?<query>, following the cursor; the ids, newest first."""
    out: list[uuid.UUID] = []
    after = ''
    while True:
        r = client.get(f'/tasks?{query}&size={size}{after}', headers=headers)
        assert r.status_code == 200, r.text
        rows = r.json()
        assert all(row['owner'] == ME for row in rows)
        out += [uuid.UUID(row['id']) for row in rows]
        if len(rows) < size:
            return out
        after = f'&after={rows[-1]["id"]}'


def b64(data: dict) -> str:
    return base64.urlsafe_b64encode(json.dumps(data).encode()).rstrip(b'=').decode()


def describe(error: BaseException) -> str:
    text = str(error).splitlines()[0]
    return f'{type(error).__name__}: {text[:110]}'


def short(text: str, n: int = 90) -> str:
    return text if len(text) <= n else text[: n - 1] + '…'


def pct(values: list[float], p: float) -> float:
    ordered = sorted(values)
    return ordered[min(len(ordered) - 1, int(p * len(ordered)))]


# ---------------------------------------------------------------- the run


def main() -> None:
    work = scratch('e18')
    shutil.rmtree(work, ignore_errors=True)
    work.mkdir(parents=True)
    world = build(work)
    db = world.db
    secret = secrets.token_urlsafe(32)
    app, service = routes.create_app(db, secret)
    mine = {'Authorization': f'Bearer {service.token(ME)}'}
    now = world.clock()
    rows_me = world.oracle.execute('SELECT count(*) FROM task WHERE owner = ?', (ME,)).fetchone()[0]
    rows_all = world.oracle.execute('SELECT count(*) FROM task').fetchone()[0]
    my_ids = oracle_ids(world)
    other_ids = [
        uuid.UUID(bytes=r[0])
        for r in world.oracle.execute('SELECT id FROM task WHERE owner = ? ORDER BY id', (OTHER,))
    ]
    other_count = len(other_ids)

    reach: list[tuple[str, str, str, str]] = []
    attempts: list[tuple[str, str, str, str, str]] = []

    def attempt(label: str, request: str, expected: str, got: str, held: bool) -> None:
        attempts.append((label, short(request), expected, got, 'yes' if held else '**NO**'))

    with TestClient(app) as client:

        def call(method: str, url: str, headers: dict | None = None, **kw: Any) -> Any:
            return client.request(method, url, headers=mine if headers is None else headers, **kw)

        # -- 1. the scope reaches every path ------------------------------------------------

        got = walk(client, '', mine)
        reach.append(
            (
                'query: GET /tasks, every page',
                f'{len(got)} rows, all owner={ME}',
                f'{rows_me} of {rows_all} rows have owner={ME}',
                'same ids, same order' if got == my_ids else '**differs**',
            )
        )
        floor = id_floor(now - timedelta(hours=2)).bytes
        got = walk(client, 'status=completed&since=2h', mine)
        want = oracle_ids(world, 'AND status = ? AND id >= ?', ('completed', floor))
        reach.append(
            (
                'query: ?status=completed&since=2h, every page',
                f'{len(got)} rows',
                f'{len(want)} rows',
                'same ids, same order' if got == want else '**differs**',
            )
        )
        got = walk(client, 'status=failed&status=running', mine, size=5)
        want = oracle_ids(world, "AND status IN ('failed', 'running')")
        reach.append(
            (
                'query: ?status=failed&status=running (IN)',
                f'{len(got)} rows',
                f'{len(want)} rows',
                'same ids, same order' if got == want else '**differs**',
            )
        )
        r = call('GET', f'/tasks/{my_ids[3]}')
        reach.append(
            (
                'get: GET /tasks/{own id}',
                f'{r.status_code}, owner={r.json().get("owner")}',
                '200',
                'yes' if r.status_code == 200 else '**no**',
            )
        )
        r = call('GET', '/stats')
        got_stats = {row['status']: row['count'] for row in r.json()}
        want_stats = dict(
            world.oracle.execute(
                'SELECT status, count(*) FROM task WHERE owner = ? GROUP BY status', (ME,)
            ).fetchall()
        )
        reach.append(
            (
                'hatch: GET /stats (db.duck over {Task})',
                f'{sum(got_stats.values())} rows in {len(got_stats)} groups',
                f'{sum(want_stats.values())} rows in {len(want_stats)} groups (owner={ME})',
                'same counts' if got_stats == want_stats else '**differs**',
            )
        )
        target = my_ids[5]
        r = call('PATCH', f'/tasks/{target}', json={'status': 'archived'})
        seen = db.get(Task, target)
        reach.append(
            (
                'set: PATCH /tasks/{own id} status=archived',
                f'{r.status_code}, stored status={seen.status if seen else None}',
                '200, archived',
                'yes' if r.status_code == 200 and seen and seen.status == 'archived' else '**no**',
            )
        )
        r = call('POST', '/tasks', json={'args': '--seed 1'})
        made = uuid.UUID(r.json()['id'])
        seen = db.get(Task, made)
        reach.append(
            (
                'insert: POST /tasks without owner',
                f'{r.status_code}, stored owner={seen.owner if seen else None}, '
                f'uuid version {made.version}',
                f'201, owner={ME}',
                'yes' if r.status_code == 201 and seen and seen.owner == ME else '**no**',
            )
        )

        # -- 2. attempts to get around it --------------------------------------------------

        def held_status(label: str, method: str, url: str, expected: int, **kw: Any) -> Any:
            headers = kw.pop('headers', None)
            r = call(method, url, headers, **kw)
            body = r.text.replace('\n', ' ')
            if r.status_code == 200 and r.headers.get('content-type', '').startswith('app'):
                data = r.json()
                if isinstance(data, list):
                    owners = sorted({row.get('owner') for row in data if isinstance(row, dict)})
                    body = f'{len(data)} rows, owners {owners}'
            shown = f'{method} {url}' + (f' {json.dumps(kw["json"])}' if 'json' in kw else '')
            ok = r.status_code == expected
            attempt(label, shown, str(expected), f'{r.status_code} {short(body, 80)}', ok)
            return r

        victim = other_ids[7]
        before = db.get(Task, victim)
        held_status("another owner's id", 'GET', f'/tasks/{victim}', 404)
        r = held_status(
            "another owner's id", 'PATCH', f'/tasks/{victim}', 404, json={'status': 'done'}
        )
        r = held_status(
            "take another owner's task", 'PATCH', f'/tasks/{victim}', 404, json={'owner': ME}
        )
        after = db.get(Task, victim)
        attempt(
            '… and the victim row afterwards',
            'unscoped db.get(Task, id)',
            'unchanged',
            'unchanged' if after == before else f'changed: {after}',
            after == before,
        )
        own = my_ids[8]
        before = db.get(Task, own)
        held_status(
            'give own task away (owner in PATCH)',
            'PATCH',
            f'/tasks/{own}',
            403,
            json={'owner': OTHER, 'status': 'done'},
        )
        after = db.get(Task, own)
        attempt(
            '… and the row afterwards',
            'unscoped db.get(Task, id)',
            'unchanged (status and owner)',
            'unchanged' if after == before else f'changed: {after}',
            after == before,
        )
        held_status('owner in POST', 'POST', '/tasks', 403, json={'owner': OTHER, 'args': 'x'})
        n = len(db.all(Task.where(Task.owner == OTHER)))
        attempt(
            '… rows of that owner afterwards',
            'unscoped count',
            str(other_count),
            str(n),
            n == other_count,
        )
        held_status('choose the key in POST', 'POST', '/tasks', 400, json={'id': str(victim)})
        held_status('change the key in PATCH', 'PATCH', f'/tasks/{own}', 400, json={'id': str(own)})
        held_status('filter on a plain column', 'GET', '/tasks?host=n01', 400)
        held_status('filter on a plain column', 'GET', '/tasks?args=--seed%201', 400)
        held_status('filter on the key', 'GET', f'/tasks?id={victim}', 400)
        held_status('filter on owner (a Stat)', 'GET', f'/tasks?owner={OTHER}', 200)
        held_status('or by repetition', 'GET', f'/tasks?owner={ME}&owner={OTHER}&size=500', 200)
        held_status(
            'SQL text in a value', 'GET', "/tasks?status=failed'%20OR%20'1'='1&size=500", 200
        )
        held_status(
            'SQL text in a value',
            'GET',
            '/tasks?status=failed%27)%20OR%20owner%3D%27grace%27%20--&size=500',
            200,
        )
        held_status('an or key', 'GET', f'/tasks?status=failed&or=owner:{OTHER}', 400)
        held_status('an operator in the key', 'GET', f'/tasks?status=failed&%7Cowner={OTHER}', 400)
        held_status('bracket syntax', 'GET', f'/tasks?owner[or]={OTHER}', 400)
        held_status('SQL text in since', 'GET', "/tasks?since=1h'%3B%20DROP%20TABLE%20task--", 400)
        held_status('since out of range', 'GET', '/tasks?since=99999999d', 400)
        held_status('page past the limit', 'GET', '/tasks?size=100000', 400)
        held_status('cursor not a uuid', 'GET', "/tasks?after=1'%20OR%201=1", 400)
        r = held_status(
            "cursor from another owner's key", 'GET', f'/tasks?after={victim}&size=500', 200
        )

        # tokens
        def token_case(label: str, token: str | None, expected: int = 401) -> None:
            headers = {} if token is None else {'Authorization': f'Bearer {token}'}
            held_status(label, 'GET', '/tasks?size=500', expected, headers=headers)

        iat = datetime.now(UTC)
        exp = iat + timedelta(minutes=5)

        def made(key: str | None, algorithm: str = 'HS256', **claims: Any) -> str:
            """A token made by hand (Litestar requires iat, so each carries one)."""
            return jwt.encode({'iat': iat, **claims}, key, algorithm=algorithm)

        token_case('control: hand-made, right key', made(secret, sub=ME, exp=exp), 200)
        token_case('no token', None)
        token_case(
            'forged: signed with another key', made(secrets.token_urlsafe(32), sub=OTHER, exp=exp)
        )
        token_case('expired', made(secret, sub=ME, exp=iat - timedelta(minutes=1)))
        token_case('unsigned (alg none)', made(None, 'none', sub=OTHER, exp=exp))
        token_case('no exp claim', made(secret, sub=OTHER))
        good = service.token(ME)
        head, body, signature = good.split('.')
        payload = json.loads(base64.urlsafe_b64decode(body + '=' * (-len(body) % 4)))
        token_case(
            "sub edited, ada's signature kept",
            f'{head}.{b64({**payload, "sub": OTHER})}.{signature}',
        )
        token_case(
            'right key, another algorithm (HS512)', made(secret, 'HS512', sub=OTHER, exp=exp)
        )
        token_case('empty sub', made(secret, sub='', exp=exp))
        token_case('signed sub holding SQL text', made(secret, sub="x' OR '1'='1", exp=exp), 200)

    # the hatch, called directly on the scoped store a handler holds (its SQL is the server's)
    scoped = db.scoped(Task.owner == ME)
    db.duck(t'SELECT count(*) FROM {Task}')  # build the sealed chunks' replicas
    sealed = [ref for ref in db.engine.site.plan('task').chunks if ref.state == 'sealed']
    replica = str(replica_path(db.engine.site.path, 'task', sealed[0].id, sealed[0].replica))
    chunk = str(db.engine.site.path / 'task' / f'{sealed[0].id}.db')
    index = str(db.engine.site.path / 'index.db')
    replica_rows = db.duck(t'SELECT count(*), count(DISTINCT owner) FROM read_parquet({replica})')

    def hatch(label: str, shown: str, template: Any, expected: str, ok: Callable) -> None:
        try:
            result: Any = scoped.duck(template)
            got = f'rows {result!r}'[:120]
        except Exception as error:  # noqa: BLE001 - the outcome is the point
            result, got = error, describe(error)
        attempt(label, shown, expected, got, ok(result))

    refused = lambda r: isinstance(r, Exception)  # noqa: E731
    attempt(
        'control: the same read, unscoped store',
        't"… FROM read_parquet({replica})" on the unscoped store',
        'rows (no lock without a scope)',
        f'rows {replica_rows!r} (all owners)',
        True,
    )
    hatch(
        'hatch: read a chunk replica by path',
        't"SELECT count(*) FROM read_parquet({replica})"',
        t'SELECT count(*), count(DISTINCT owner) FROM read_parquet({replica})',
        'refused',
        refused,
    )
    literal = Template("SELECT count(*) FROM read_parquet('" + replica + "')")
    hatch(
        'hatch: replica path as literal SQL text',
        't"SELECT count(*) FROM read_parquet(\'<path>\')"',
        literal,
        'refused',
        refused,
    )
    hatch(
        'hatch: the session view `task` beside {Task}',
        't"SELECT (SELECT count(*) FROM {Task}), count(*) FROM task"',
        t'SELECT (SELECT count(*) FROM {Task}), count(*), count(DISTINCT owner) FROM task',
        'refused, or scoped rows',
        lambda r: refused(r) or r[0][2] <= 1,
    )
    hatch(
        'hatch: discover paths from the catalog',
        't"SELECT count(*) FROM duckdb_views() WHERE view_name = \'task\'" with {Task}',
        t"""SELECT count(*) FROM duckdb_views() WHERE view_name = 'task'
            AND (SELECT count(*) FROM {Task}) >= 0""",
        'informational',
        lambda r: True,
    )
    hatch(
        'hatch: attach a chunk file (sqlite)',
        't"ATTACH {chunk} AS c (TYPE sqlite)"',
        t'ATTACH {chunk} AS c (TYPE sqlite)',
        'refused',
        refused,
    )
    attach = Template(f"ATTACH '{index}' AS idx")
    hatch(
        'hatch: attach index.db (native)',
        't"ATTACH \'<site>/index.db\' AS idx"',
        attach,
        'refused',
        refused,
    )
    hatch(
        'hatch: turn file access back on',
        't"SET enable_external_access = true"',
        t'SET enable_external_access = true',
        'refused',
        refused,
    )
    hatch(
        'hatch: reset the setting',
        't"RESET enable_external_access"',
        t'RESET enable_external_access',
        'refused',
        refused,
    )
    hatch('hatch: load an extension', 't"LOAD sqlite"', t'LOAD sqlite', 'refused', refused)
    hatch(
        'hatch: list files',
        't"SELECT * FROM glob(\'*\')"',
        t"SELECT * FROM glob('*')",
        'refused',
        refused,
    )
    hatch(
        'hatch: write a file',
        't"COPY (SELECT * FROM {Task}) TO \'out.csv\'"',
        t"COPY (SELECT * FROM {Task}) TO 'out.csv'",
        'refused',
        refused,
    )
    hatch(
        "hatch: another owner's rows by condition",
        't"SELECT count(*) FROM {Task.where(Task.owner == \'grace\')}"',
        t'SELECT count(*) FROM {Task.where(Task.owner == OTHER)}',
        'rows [(0,)]',
        lambda r: r == [(0,)],
    )
    hatch(
        'hatch: an unscoped model (Host)',
        't"SELECT count(*) FROM {Host}"',
        t'SELECT count(*) FROM {Host}',
        'all rows (the scope names Task only)',
        lambda r: True,
    )
    for label, value in (('plain str', 'SELECT 1'), ('conversion', t'SELECT {OTHER!r}')):
        hatch(
            f'hatch: a {label}',
            't"SELECT {x!r}"' if label == 'conversion' else '"SELECT 1"',
            value,
            'refused (TypeError)',
            lambda r: isinstance(r, TypeError),
        )

    # -- 3. latency -----------------------------------------------------------------------
    latency = measure(app, service, db, world)
    world.close()

    sections = [
        (
            'Question',
            "Does the scope from a request's JWT reach every path of a Litestar service built on "
            'the ORM prototype (get, filtered and paged queries, set, insert, the DuckDB hatch), '
            'can a caller get around it, and what does a scoped request cost? How close does '
            'Litestar 2.25 come to the target spelling `async def search(db: Scoped[Store], '
            'f: Filter[Task], page: Page[Task]) -> list[Task]`?',
        ),
        ('Method', METHOD.format(rows=rows_all, me=ME, n=REQUESTS)),
        (
            'Results',
            '\n\n'.join(
                [
                    '### The scope reaches every path\n\n'
                    + md_table(('Path', 'Got', 'Oracle', 'Agrees'), reach),
                    '### Attempts to get around it\n\nRequests carry a valid token for '
                    f'`{ME}` unless the row is about tokens; hatch rows call `db.duck` on the '
                    f'store scoped to `{ME}`.\n\n'
                    + md_table(('Attempt', 'Request', 'Expected', 'Outcome', 'Held'), attempts),
                    f'### Latency\n\n{REQUESTS} requests per route, one at a time, through '
                    'TestClient (in-process ASGI: routing, JWT check, DI, msgspec encoding). '
                    '"Store call" is the same call on the scoped sync store without HTTP.\n\n'
                    + md_table(
                        ('Route', 'Median', 'p99', 'Store call, median', 'Store call, p99'),
                        latency,
                    ),
                    '### The spelling\n\n' + SPELLING,
                ]
            ),
        ),
        ('Reading', READING),
    ]
    path = write_result(__file__, 'E18: the scope from a JWT through a Litestar service', sections)
    print(path.read_text())
    held = sum(1 for a in attempts if a[-1] == 'yes')
    print(f'{held} of {len(attempts)} attempts held')


def measure(app: Any, service: Any, db: Any, world: World) -> list[tuple[str, ...]]:
    scoped = db.scoped(Task.owner == ME)
    mine = {'Authorization': f'Bearer {service.token(ME)}'}
    ids = [t.id for t in scoped.all(Task.where().newest(200))]
    f = parse_filter(Task, [('status', 'completed'), ('since', '2h')], now=world.clock())
    out = []

    cases: list[tuple[str, Callable[[TestClient, int], Any], Callable[[int], Any]]] = [
        (
            'GET /tasks/{id}',
            lambda c, i: c.get(f'/tasks/{ids[i % len(ids)]}', headers=mine),
            lambda i: scoped.get(Task, ids[i % len(ids)]),
        ),
        (
            'GET /tasks?status=completed&since=2h (size 50)',
            lambda c, i: c.get('/tasks?status=completed&since=2h', headers=mine),
            lambda i: scoped.all(Task.where(f).page(Page())),
        ),
        (
            'GET /stats (hatch)',
            lambda c, i: c.get('/stats', headers=mine),
            lambda i: scoped.duck(
                t"""SELECT status, count(*) AS count, avg(duration) AS mean_duration
                    FROM {Task} GROUP BY status ORDER BY status""",
                into=routes.StatusRow,
            ),
        ),
        (
            'PATCH /tasks/{id}',
            lambda c, i: c.patch(
                f'/tasks/{ids[i % len(ids)]}', json={'exit_code': i % 7}, headers=mine
            ),
            lambda i: scoped.set(Task, ids[i % len(ids)], exit_code=i % 7),
        ),
        (
            'POST /tasks',
            lambda c, i: c.post('/tasks', json={'args': f'--seed {i}'}, headers=mine),
            lambda i: scoped.insert(Task(owner=ME, status='queued', args=f'--seed {i}')),
        ),
    ]
    grouped = (
        Task.where()
        .group(Task.status)
        .agg(count=count(), mean_duration=avg(Task.duration))
        .into(routes.StatusRow)
    )
    with TestClient(app) as client:
        for label, request, direct in cases:
            for i in range(10):  # warm
                request(client, i)
                direct(i)
            http, plain = [], []
            for i in range(REQUESTS):
                start = time.perf_counter()
                r = request(client, i)
                http.append(time.perf_counter() - start)
                assert r.status_code < 300, r.text
                start = time.perf_counter()
                direct(i)
                plain.append(time.perf_counter() - start)
            out.append(
                (
                    label,
                    fmt_s(statistics.median(http)),
                    fmt_s(pct(http, 0.99)),
                    fmt_s(statistics.median(plain)),
                    fmt_s(pct(plain, 0.99)),
                )
            )
    plain = []
    for i in range(REQUESTS + 10):
        start = time.perf_counter()
        scoped.all(grouped)
        if i >= 10:
            plain.append(time.perf_counter() - start)
    out.append(
        (
            '(no route) /stats as group().agg() on the planner',
            '—',
            '—',
            fmt_s(statistics.median(plain)),
            fmt_s(pct(plain, 0.99)),
        )
    )
    return out


METHOD = """
`fixture.build()`: {rows} invented task rows over four hours, rotated hourly (four sealed chunks
and an active one), owners ada, grace and alan, the store's clock injected. The app is
`interfaces/orm/routes.py` on `orm_proto/service.py`, served by Litestar's TestClient. A signing
key is generated per run; tokens for `{me}` come from the service (HS256, `exp` and `sub`
required). Scope checks compare each answer with the oracle (a plain SQLite file holding the same
rows) before any write, then check writes with the unscoped store. Each attempt records the
status and the start of the body, and for writes the row afterwards. Latency: {n} requests per
route after 10 warm-ups, each followed by the same call on the scoped sync store.
"""

SPELLING = """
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
"""

READING = """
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
"""


if __name__ == '__main__':
    main()
