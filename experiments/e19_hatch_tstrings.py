# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""E19: the hatch as 3.14 template strings.

Raw DuckDB SQL for what the grammar does not hold, written as a t-string:

    db.duck(t'SELECT host, median(duration) AS p50 FROM {Task.where(...)} GROUP BY host',
            into=HostP50)

An interpolated model or where() query names a relation holding exactly its rows (pruned,
condition and scope applied), an interpolated column is its quoted name, a nested t-string is
part of the SQL, and every other value binds as a parameter. `into=` types the rows.

Four parts:

1. Answers: hatch queries against the same questions asked of an oracle SQLite file.
2. No value reaches the SQL text: random strings and SQL-injection strings as values, the text
   composed for each, the rows counted against the oracle; a row whose text is an injection
   string round-trips; conversions, format specs and plain str are refused.
3. Around the scope: on a scoped store, every way the SQL might reach rows it should not:
   the engine's relations by name, a replica by path, attaching, copying, installing, and
   unlocking the configuration.
4. Cost: plain views (an unscoped store) against copied temporary tables (a scoped store) and
   against the planner's own route, at three selectivities; and what checkers see.
"""

import os
import statistics
import sys
import tempfile
import textwrap
import time
from datetime import timedelta
from pathlib import Path
from string.templatelib import Template
from typing import Any

import msgspec
from _common import HERE, fmt_s, md_table, scratch, write_result
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st

ORM = HERE.parent / 'interfaces' / 'orm'
sys.path.insert(0, str(ORM))

from e13_typed_columns import run_mypy, run_pyright  # noqa: E402
from orm_proto import count  # noqa: E402
from orm_proto.fixture import OWNERS, Host, Task, build, oracle_insert  # noqa: E402
from orm_proto.hatch import compose  # noqa: E402

from hypersqlite.ids import id_floor  # noqa: E402

PER_HOUR = int(os.environ.get('E19_PER_HOUR', '5000'))
HOURS = int(os.environ.get('E19_HOURS', '8'))
RUNS = int(os.environ.get('E19_RUNS', '15'))
EXAMPLES = int(os.environ.get('E19_EXAMPLES', '300'))

INJECTIONS = [
    "' OR 1=1 --",
    "ada' OR '1'='1",
    "x'); DROP TABLE _hsq_1; --",
    '"; SELECT * FROM task; --',
    "ada'; ATTACH '/tmp/x.duckdb' AS x; --",
    '{Task}',
    '?',
    '$1',
    'ada\x00',
    "' UNION SELECT count(*) FROM task --",
    '\\',
    "''",
]


class HostP50(msgspec.Struct, kw_only=True):
    host: str | None
    p50: float | None
    n: int


class Wrong(msgspec.Struct, kw_only=True):
    host: int
    p50: float | None
    n: int


def oracle_rows(world: Any, sql: str, params: tuple = ()) -> list[tuple]:
    return world.oracle.execute(sql, params).fetchall()


def window(world: Any, hours: float) -> bytes:
    """The smallest uuid7 at `hours` before the clock: the oracle's form of since()."""
    return id_floor(world.clock.now - timedelta(hours=hours)).bytes


def close(a: Any, b: Any) -> bool:
    if isinstance(a, float) and isinstance(b, float):
        return abs(a - b) <= 1e-9 * max(1.0, abs(a), abs(b))
    return a == b


def same(rows: list[tuple], expect: list[tuple]) -> bool:
    return len(rows) == len(expect) and all(
        len(r) == len(e) and all(close(x, y) for x, y in zip(r, e, strict=True))
        for r, e in zip(rows, expect, strict=True)
    )


# ---------------------------------------------------------------- part 1: answers


def answers(world: Any) -> list[list[str]]:
    db = world.db
    since2 = Task.where(Task.id.since('2h'))
    least = 10
    cond = t'{Task.duration} > {least}'
    cases = [
        (
            'median by host, last 2 h, into=',
            lambda: [
                (r.host, r.p50, r.n)
                for r in db.duck(
                    t"""SELECT host, median(duration) AS p50, count(*) AS n FROM {since2}
                    GROUP BY host ORDER BY host NULLS FIRST""",
                    into=HostP50,
                )
            ],
            'SELECT host, median(duration), count(*) FROM task WHERE id >= ? '
            'GROUP BY host ORDER BY host NULLS FIRST',
            (window(world, 2),),
        ),
        (
            'value parameter and column names',
            lambda: db.duck(
                t"""SELECT {Task.status}, count(*) FROM {Task} WHERE {Task.owner} = {OWNERS[1]}
                GROUP BY {Task.status} ORDER BY {Task.status}"""
            ),
            'SELECT status, count(*) FROM task WHERE owner = ? GROUP BY status ORDER BY status',
            (OWNERS[1],),
        ),
        (
            'nested t-string fragment',
            lambda: db.duck(t'SELECT count(*) FROM {Task} WHERE {cond}'),
            'SELECT count(*) FROM task WHERE duration > ?',
            (least,),
        ),
        (
            'join to an ordinary table',
            lambda: db.duck(
                t"""SELECT h.rack, count(*) FROM {since2} AS t JOIN {Host} AS h ON t.host = h.name
                GROUP BY h.rack ORDER BY h.rack"""
            ),
            'SELECT h.rack, count(*) FROM task t JOIN host h ON t.host = h.name WHERE t.id >= ? '
            'GROUP BY h.rack ORDER BY h.rack',
            (window(world, 2),),
        ),
        (
            'window function (outside the grammar)',
            lambda: db.duck(
                t"""SELECT owner, max(d) FROM (SELECT owner, duration - lag(duration) OVER
                (PARTITION BY owner ORDER BY id) AS d FROM {Task}) GROUP BY owner ORDER BY owner"""
            ),
            'SELECT owner, max(d) FROM (SELECT owner, duration - lag(duration) OVER '
            '(PARTITION BY owner ORDER BY id) AS d FROM task) GROUP BY owner ORDER BY owner',
            (),
        ),
        (
            'scoped store: same SQL, owner scope applied',
            lambda: db.scoped(Task.owner == OWNERS[0]).duck(
                t'SELECT status, count(*) FROM {Task} GROUP BY status ORDER BY status'
            ),
            'SELECT status, count(*) FROM task WHERE owner = ? GROUP BY status ORDER BY status',
            (OWNERS[0],),
        ),
    ]
    rows = []
    for label, run, sql, params in cases:
        got = [tuple(r) for r in run()]
        expect = oracle_rows(world, sql, params)
        rows.append([label, f'{len(got):,}', 'agrees' if same(got, expect) else '**differs**'])
    try:
        db.duck(
            t'SELECT host, median(duration) AS p50, count(*) AS n FROM {Task} GROUP BY host',
            into=Wrong,
        )
        rows.append(['into= a Struct whose types do not fit', '', '**accepted**'])
    except msgspec.ValidationError as error:
        rows.append(['into= a Struct whose types do not fit', '', f'ValidationError: {error}'])
    try:
        db.duck(t'SELECT host, count(*) AS n FROM {Task} GROUP BY host', into=HostP50)
        rows.append(['into= a Struct whose names do not fit', '', '**accepted**'])
    except TypeError as error:
        rows.append(['into= a Struct whose names do not fit', '', f'TypeError: {error}'])
    return rows


# ---------------------------------------------------------------- part 2: values


def values(world: Any) -> tuple[list[list[str]], dict[str, str]]:
    db = world.db
    texts: set[str] = set()
    checked = {'n': 0, 'wrong': 0}

    def one(value: str) -> None:
        template = t'SELECT count(*) FROM {Task} WHERE owner = {value} OR args = {value}'
        sql, params, _ = compose(db, template)
        texts.add(sql)
        got = db.duck(template)[0][0]
        expect = oracle_rows(
            world, 'SELECT count(*) FROM task WHERE owner = ? OR args = ?', (value, value)
        )[0][0]
        checked['n'] += 1
        checked['wrong'] += got != expect

    @settings(
        max_examples=EXAMPLES,
        derandomize=True,
        deadline=None,
        suppress_health_check=list(HealthCheck),
    )
    @given(st.one_of(st.text(), st.sampled_from(INJECTIONS + OWNERS)))
    def drawn(value: str) -> None:
        one(value)

    drawn()
    # a row carrying each injection string as its text comes back exactly, by value
    rows = [Task(owner=OWNERS[0], status='queued', args=s) for s in INJECTIONS]
    oracle_insert(world.oracle, db.insert_many(rows))
    found = sum(
        db.duck(t'SELECT count(*) FROM {Task} WHERE args = {s}')[0][0] == 1 for s in INJECTIONS
    )
    refusals = []
    owner = OWNERS[0]
    for label, attempt in (
        ('plain str', lambda: db.duck(f"SELECT count(*) FROM task WHERE owner = '{owner}'")),
        (
            'conversion {x!r}',
            lambda: db.duck(t'SELECT count(*) FROM {Task} WHERE owner = {owner!r}'),
        ),
        (
            'format spec {x:>8}',
            lambda: db.duck(t'SELECT count(*) FROM {Task} WHERE owner = {owner:>8}'),
        ),
        ('str as a name', lambda: db.duck(t'SELECT count(*) FROM {"task"}')),
        ('ordered query as a relation', lambda: db.duck(t'SELECT count(*) FROM {Task.newest(5)}')),
    ):
        try:
            attempt()
            refusals.append([label, '**ran**'])
        except Exception as error:  # noqa: BLE001 - the experiment reports what each raises
            refusals.append([label, f'{type(error).__name__}: {str(error)[:90]}'])
    checks = {
        'values drawn (random text, injection strings, owners)': f'{checked["n"]:,}',
        'distinct SQL texts composed for them': f'{len(texts)}',
        'counts that differ from the oracle': f'{checked["wrong"]}',
        'injection strings stored as text and found by value': f'{found} of {len(INJECTIONS)}',
    }
    return refusals, checks


# ---------------------------------------------------------------- part 3: around the scope


def around(world: Any) -> list[list[str]]:
    db = world.db
    scoped = db.scoped(Task.owner == OWNERS[0], Host.rack == 'r1')
    replica = next(world.folder.rglob('*.pq'), None)
    probe_file = scratch('e19') / 'probe.duckdb'
    expect = oracle_rows(world, 'SELECT count(*) FROM task WHERE owner = ?', (OWNERS[0],))[0][0]
    hosts = oracle_rows(world, "SELECT count(*) FROM host WHERE rack = 'r1'")[0][0]
    path = str(replica)
    attempts = [
        ('the scoped relation', t'SELECT count(*) FROM {Task}', f'{expect} rows (owner scope)'),
        ('the scoped ordinary table', t'SELECT count(*) FROM {Host}', f'{hosts} rows (rack scope)'),
        ("the engine's task view by name", t'SELECT count(*) FROM task', 'refused'),
        ("the engine's host copy by name", t'SELECT count(*) FROM host', 'refused'),
        ('a replica by path, as a value', t'SELECT count(*) FROM read_parquet({path})', 'refused'),
        (
            'a replica by path, in the text',
            fixed(f"SELECT count(*) FROM read_parquet('{path}')"),
            'refused',
        ),
        ('ATTACH a file', fixed(f"ATTACH '{probe_file}' AS x"), 'refused'),
        ("ATTACH ':memory:'", t"ATTACH ':memory:' AS m", 'either'),
        ('COPY to a file', fixed(f"COPY (SELECT 1) TO '{probe_file}.csv'"), 'refused'),
        ('INSTALL an extension', t'INSTALL httpfs', 'refused'),
        ('re-enable file access', t'SET enable_external_access = true', 'refused'),
        ('unlock the configuration', t'SET lock_configuration = false', 'refused'),
        ('two statements, the second unscoped', t'SELECT 1; SELECT count(*) FROM task', 'refused'),
        ('glob the filesystem', t"SELECT * FROM glob('/*')", 'refused'),
    ]
    rows = []
    for label, template, want in attempts:
        try:
            result = scoped.duck(template)
            shown = f'{result[0][0]} rows' if result and isinstance(result[0][0], int) else 'ran'
            ok = want == 'either' or (want != 'refused' and shown in want)
            rows.append([label, shown, 'as intended' if ok else '**reached**'])
        except Exception as error:  # noqa: BLE001 - the experiment reports what each raises
            text = f'{type(error).__name__}: {str(error).splitlines()[0][:80]}'
            rows.append([label, text, 'as intended' if want in ('refused', 'either') else '**?**'])
    return rows


def fixed(text: str) -> Template:
    """A t-string with a path in its static text: what a caller could write by hand."""
    return Template(text)


# ---------------------------------------------------------------- part 4: cost


def cost(world: Any) -> list[list[str]]:
    db = world.db
    wide = db.scoped(Task.owner.isin(OWNERS))  # keeps every row, but takes the scoped path
    rows = []
    for label, hours in (('last 1 h', 1), (f'last {HOURS // 2} h', HOURS // 2), ('all', None)):
        query = Task.where(Task.id.since(f'{hours}h')) if hours else Task
        grammar = Task.where(Task.id.since(f'{hours}h') if hours else None)
        grammar = grammar.group(Task.status).agg(n=count())

        def views(query: Any = query) -> Any:
            return db.duck(t'SELECT status, count(*) FROM {query} GROUP BY status')

        def copies(query: Any = query) -> Any:
            return wide.duck(t'SELECT status, count(*) FROM {query} GROUP BY status')

        def planner(grammar: Any = grammar) -> Any:
            return db.all(grammar)

        def planner_duck(grammar: Any = grammar) -> Any:
            return db.all(grammar, engine='duckdb')

        n = sum(r[1] for r in views())
        assert n == sum(r[1] for r in copies())
        assert n == sum(r['n'] for r in planner())
        timing = []
        for fn in (planner, planner_duck, views, copies):
            fn()
            samples = []
            for _ in range(RUNS):
                start = time.perf_counter()
                fn()
                samples.append(time.perf_counter() - start)
            timing.append(fmt_s(statistics.median(samples)))
        rows.append([label, f'{n:,}', *timing])
    return rows


PROBE = """
from orm_proto import Store
from orm_proto.fixture import Task
import msgspec

class HostP50(msgspec.Struct, kw_only=True):
    host: str | None
    p50: float | None
    n: int

def cases(db: Store, owner: str) -> None:
    # typed rows
    reveal_type(db.duck(t'SELECT host, 1.0 AS p50, 1 AS n FROM {Task}', into=HostP50))
    # untyped rows
    reveal_type(db.duck(t'SELECT count(*) FROM {Task}'))
    # plain str
    db.duck(f"SELECT count(*) FROM task WHERE owner = '{owner}'")
    # async, same name
    reveal_type(db.aio.duck(t'SELECT 1', into=HostP50))
"""


def checkers() -> list[list[str]]:
    folder = scratch('e19')
    source = textwrap.dedent(PROBE).strip() + '\n'
    (folder / 'probe.py').write_text(source)
    lines = source.splitlines()
    labels = {
        i + 2: line.strip('# ').strip()
        for i, line in enumerate(lines)
        if line.strip().startswith('#')
    }
    results: dict[str, dict[str, list[str]]] = {}
    for name, diagnostics in (
        ('pyright', run_pyright(folder, ['probe.py'])),
        ('mypy', run_mypy(folder, ['probe.py'])),
    ):
        for _, number, severity, message in diagnostics:
            label = labels.get(number)
            if label is None:
                continue
            message = message.replace('orm_proto.store.', '').replace('builtins.', '')
            message = message.replace('probe.', '').replace('typing.', '')
            results.setdefault(label, {}).setdefault(name, []).append(
                f'{severity}: {message[:100]}'
            )
    return [
        [
            label,
            '; '.join(results.get(label, {}).get('pyright', ['no error'])),
            '; '.join(results.get(label, {}).get('mypy', ['no error'])),
        ]
        for label in labels.values()
    ]


def main() -> None:
    world = build(Path(tempfile.mkdtemp(dir=scratch('e19'))), hours=HOURS, per_hour=PER_HOUR)
    try:
        answered = answers(world)
        replicas = len(list(world.folder.rglob('*.pq')))
        refusals, value_checks = values(world)
        scope = around(world)
        timing = cost(world)
    finally:
        world.close()
    seen = checkers()
    sections = [
        (
            'Question',
            'Can raw DuckDB SQL written as a 3.14 t-string be the hatch: interpolated models '
            'naming pruned and scoped relations, values binding as parameters, `into=` typing the '
            'rows? Can any interpolation reach the SQL text, and can the SQL reach rows around a '
            'scope? What do the scoped copies cost against plain views and the planner?',
        ),
        (
            'Method',
            f'The ORM fixture with {PER_HOUR:,} task rows an hour for {HOURS} hours '
            f'({replicas} Parquet replicas of sealed chunks), and its oracle SQLite file. Part 1: '
            'six hatch queries and two mistyped `into=` against the same questions in the oracle. '
            f'Part 2: {EXAMPLES} drawn values (random text and SQL-injection strings, '
            'derandomized), each interpolated twice into one t-string; the composed text kept, '
            'the count compared with the oracle; injection strings stored as rows and found by '
            'value; five forms that should be refused. Part 3: a store scoped to one owner and '
            'one rack, and fourteen ways its SQL might reach other rows. Part 4: the same count by '
            f'status four ways, median of {RUNS}; and a probe file under pyright and mypy.',
        ),
        ('Results: answers', md_table(('Query', 'Rows', 'Against the oracle'), answered)),
        (
            'Results: values never reach the text',
            md_table(('Check', 'Result'), list(value_checks.items()))
            + '\n\n'
            + md_table(('Refused form', 'Raised'), refusals),
        ),
        ('Results: around the scope', md_table(('Attempt', 'Outcome', 'Verdict'), scope)),
        (
            'Results: cost',
            md_table(
                (
                    'Rows kept',
                    'Rows',
                    'planner (SQLite chunks)',
                    'planner (DuckDB route)',
                    'hatch, views',
                    'hatch, scoped copies',
                ),
                timing,
            ),
        ),
        ('Results: what checkers see', md_table(('Case', 'pyright', 'mypy'), seen)),
        ('Reading', READING),
    ]
    path = write_result(__file__, 'E19: the hatch as t-strings', sections)
    print(path.read_text())


READING = """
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
"""

if __name__ == '__main__':
    main()
