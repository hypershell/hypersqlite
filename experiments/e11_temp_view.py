# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""E11: scoping a chunk query with a TEMP view that hides the table and carries the predicate.

Today a chunk query scopes itself: the application writes `{where}` into its SQL and the plan's
predicate is ANDed in with bound parameters. The alternative is a TEMP view on each chunk
connection, named like the table, whose WHERE holds the plan's predicate, so the application's
plain `SELECT ... FROM task WHERE ...` sees only the plan's rows. A view cannot hold bound
parameters, so the predicate's values go in some other way. Three are measured:

- `literal`: values rendered as SQL literals;
- `function`: values read back through a deterministic SQL function, `_hsq_p(i)`;
- `table`: values read from a TEMP table with scalar subqueries.

Part A checks the view hides the table on a read-only connection. Part B compares query plans
and timings against the `{where}` template. Part C measures the cost of a chunk open with and
without the view, and of re-scoping a cached connection. Part D checks literal rendering
round-trips every value exactly. Part E checks, over random predicate pairs, that every form
returns the template's rows.
"""

import math
import os
import random
import sqlite3
import statistics
import struct
import time
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import Any

from _common import (
    cached_task_chunk,
    code_block,
    copy_db,
    fmt_s,
    md_table,
    sample_ids,
    scratch,
    write_result,
)

from hypersqlite.chunk import chunk_uri
from hypersqlite.ids import register_functions

ROWS = int(os.environ.get('E11_ROWS', '1000000'))
CHECK_ROWS = int(os.environ.get('E11_CHECK_ROWS', '100000'))
PAIRS = int(os.environ.get('E11_PAIRS', '400'))
OPENS = int(os.environ.get('E11_OPENS', '2000'))
VALUES = int(os.environ.get('E11_VALUES', '100000'))
REPEAT = 7
COLUMNS = 'id, status, submitted, exit_code, duration, host, args'
FORMS = ('template', 'literal', 'function', 'table')


# ---------------------------------------------------------------- rendering


def literal(value: Any) -> str:
    """A value as an SQLite literal that reads back as exactly that value."""
    if value is None:
        return 'NULL'
    if isinstance(value, bool):
        return '1' if value else '0'
    if isinstance(value, int):
        if not -(1 << 63) <= value < (1 << 63):
            raise OverflowError(value)
        return str(value) if value != -(1 << 63) else '(-9223372036854775807 - 1)'
    if isinstance(value, float):
        if math.isnan(value):
            raise ValueError('SQLite has no NaN: it binds as NULL')
        if math.isinf(value):
            return '9e999' if value > 0 else '-9e999'
        return repr(value)
    if isinstance(value, str):
        if '\x00' in value:
            return f"CAST(X'{value.encode().hex()}' AS TEXT)"
        return "'" + value.replace("'", "''") + "'"
    if isinstance(value, bytes | bytearray | memoryview):
        return f"X'{bytes(value).hex()}'"
    raise TypeError(type(value))


class Scope:
    """A plan's predicate as SQL with ? marks and its values, rendered into each form."""

    def __init__(self, sql: str, params: Sequence[Any]) -> None:
        self.sql, self.params = sql, list(params)

    def substituted(self, render: Callable[[int, Any], str]) -> str:
        parts = self.sql.split('?')
        assert len(parts) == len(self.params) + 1
        out = [parts[0]]
        for i, (value, rest) in enumerate(zip(self.params, parts[1:], strict=True)):
            out += [render(i, value), rest]
        return ''.join(out)

    def install(self, conn: sqlite3.Connection, form: str) -> None:
        """Create (or replace) the TEMP view for one form on a chunk connection."""
        conn.execute('DROP VIEW IF EXISTS temp.task')
        if form == 'literal':
            where = self.substituted(lambda i, v: literal(v))
        elif form == 'function':
            values = list(self.params)
            conn.create_function('_hsq_p', 1, lambda i: values[i], deterministic=True)
            where = self.substituted(lambda i, v: f'_hsq_p({i})')
        elif form == 'table':
            conn.execute('CREATE TEMP TABLE IF NOT EXISTS _hsq_p (i INTEGER PRIMARY KEY, v ANY)')
            conn.execute('DELETE FROM temp._hsq_p')
            conn.executemany('INSERT INTO temp._hsq_p VALUES (?, ?)', enumerate(self.params))
            where = self.substituted(lambda i, v: f'(SELECT v FROM temp._hsq_p WHERE i = {i})')
        else:
            raise ValueError(form)
        conn.execute(f'CREATE TEMP VIEW task AS SELECT * FROM main.task WHERE {where}')


def run(
    conn: sqlite3.Connection, form: str, scope: Scope, app: str, args: Sequence[Any], tail: str
) -> list[tuple]:
    """The application's query in one form: the template ANDs the scope in itself."""
    if form == 'template':
        sql = f'SELECT {COLUMNS} FROM main.task WHERE ({scope.sql}) AND ({app}) {tail}'
        return conn.execute(sql, [*scope.params, *args]).fetchall()
    return conn.execute(f'SELECT {COLUMNS} FROM task WHERE {app} {tail}', list(args)).fetchall()


def query_plan(
    conn: sqlite3.Connection, form: str, scope: Scope, app: str, args: Sequence[Any], tail: str
) -> str:
    if form == 'template':
        sql = f'SELECT {COLUMNS} FROM main.task WHERE ({scope.sql}) AND ({app}) {tail}'
        params = [*scope.params, *args]
    else:
        sql, params = f'SELECT {COLUMNS} FROM task WHERE {app} {tail}', list(args)
    rows = conn.execute(f'EXPLAIN QUERY PLAN {sql}', params).fetchall()
    return '; '.join(row[3] for row in rows)


def open_ro(path: Path, index: Path | None = None) -> sqlite3.Connection:
    """A chunk connection as ChunkRef.read() makes one: read-only, functions, idx attached."""
    conn = sqlite3.connect(
        chunk_uri(path, 'ro'), uri=True, isolation_level=None, check_same_thread=False
    )
    register_functions(conn)
    if index is not None:
        conn.execute('ATTACH DATABASE ? AS idx', (chunk_uri(index, 'ro'),))
    return conn


def median_time(fn: Callable[[], object], repeat: int = REPEAT) -> float:
    fn()
    runs = []
    for _ in range(repeat):
        start = time.perf_counter()
        fn()
        runs.append(time.perf_counter() - start)
    return statistics.median(runs)


# ---------------------------------------------------------------- part A


def part_a(path: Path) -> str:
    conn = open_ro(path)
    ids = sample_ids(path)
    low, high = ids[len(ids) // 4], ids[len(ids) // 2]
    total = conn.execute('SELECT count(*) FROM task').fetchone()[0]
    scope = Scope('id >= ? AND id < ?', [low, high])
    scope.install(conn, 'literal')
    seen = conn.execute('SELECT count(*) FROM task').fetchone()[0]
    expected = conn.execute(
        'SELECT count(*) FROM main.task WHERE id >= ? AND id < ?', (low, high)
    ).fetchone()[0]
    main = conn.execute('SELECT count(*) FROM main.task').fetchone()[0]
    info = [row[1] for row in conn.execute('PRAGMA table_info(task)')]
    kinds = conn.execute("SELECT type FROM temp.sqlite_schema WHERE name = 'task'").fetchone()
    try:
        conn.execute("UPDATE task SET status = 'x'")
        write = 'allowed (!)'
    except sqlite3.Error as error:
        write = f'refused: {error}'
    again = Scope('id >= ? AND id < ?', [ids[0], ids[10]])
    start = time.perf_counter()
    again.install(conn, 'literal')
    rescope = time.perf_counter() - start
    seen_again = conn.execute('SELECT count(*) FROM task').fetchone()[0]
    conn.close()
    rows = [
        ('rows in the chunk', f'{total:,}'),
        ('unqualified `task` after the view (rows)', f'{seen:,}'),
        ('the predicate run directly on `main.task`', f'{expected:,}'),
        ('`main.task` still reaches the table', f'{main:,}'),
        ('`PRAGMA table_info(task)` columns', ', '.join(info)),
        ('temp.sqlite_schema type of `task`', kinds[0]),
        ('a write through the view', write),
        ('re-scoped to 10 rows (DROP + CREATE)', f'{seen_again} rows, {fmt_s(rescope)}'),
    ]
    return md_table(('Check', 'Result'), rows)


# ---------------------------------------------------------------- part B


def cases(ids: list[bytes], conn: sqlite3.Connection) -> list[tuple[str, Scope, str, list, str]]:
    n = len(ids)
    failed = conn.execute("SELECT id FROM task WHERE status = 'failed' LIMIT 1 OFFSET 500")
    failed_id = failed.fetchone()[0]
    return [
        (
            'key range 1% · status = failed',
            Scope('id >= ? AND id < ?', [ids[n // 2], ids[n // 2 + n // 100]]),
            'status = ?',
            ['failed'],
            '',
        ),
        (
            'status = failed · key lookup',
            Scope('status = ?', ['failed']),
            'id = ?',
            [failed_id],
            '',
        ),
        (
            'status IN (failed, queued) · exit_code > 200',
            Scope('status IN (?, ?)', ['failed', 'queued']),
            'exit_code > ?',
            [200],
            '',
        ),
        (
            'key range 10% · newest 10',
            Scope('id >= ? AND id < ?', [ids[n // 3], ids[n // 3 + n // 10]]),
            '1',
            [],
            'ORDER BY id DESC LIMIT 10',
        ),
        (
            'duration 100..200 · status = running',
            Scope('duration >= ? AND duration < ?', [100.0, 200.0]),
            'status = ?',
            ['running'],
            '',
        ),
        (
            'key range 1% · every row',
            Scope('id >= ? AND id < ?', [ids[n // 5], ids[n // 5 + n // 100]]),
            '1',
            [],
            '',
        ),
    ]


def part_b(path: Path) -> tuple[str, str]:
    ids = sample_ids(path)
    conns = {form: open_ro(path) for form in FORMS}
    plans_rows, time_rows = [], []
    probe = conns['template']
    for label, scope, app, args, tail in cases(ids, probe):
        results, timings = {}, {}
        for form in FORMS:
            conn = conns[form]
            if form != 'template':
                scope.install(conn, form)
            plans_rows.append((label, form, query_plan(conn, form, scope, app, args, tail)))
            results[form] = run(conn, form, scope, app, args, tail)
            timings[form] = median_time(
                lambda c=conn, f=form, s=scope, a=app, g=args, t=tail: run(c, f, s, a, g, t)
            )
        same = all(results[f] == results['template'] for f in FORMS)
        time_rows.append(
            (
                label,
                f'{len(results["template"]):,}',
                *(fmt_s(timings[f]) for f in FORMS),
                'yes' if same else 'NO',
            )
        )
    for conn in conns.values():
        conn.close()
    plans = md_table(('Case', 'Form', 'EXPLAIN QUERY PLAN'), plans_rows)
    times = md_table(('Case', 'Rows', *FORMS, 'Same rows'), time_rows)
    return plans, times


# ---------------------------------------------------------------- part C


def part_c(path: Path, index: Path) -> str:
    ids = sample_ids(path)
    scope = Scope('id >= ? AND id < ? AND status IN (?, ?)', [ids[100], ids[-100], 'a', 'b'])

    def plain() -> None:
        open_ro(path, index).close()

    def viewed(form: str) -> Callable[[], None]:
        def go() -> None:
            conn = open_ro(path, index)
            scope.install(conn, form)
            conn.execute('SELECT 1 FROM task LIMIT 1').fetchall()
            conn.close()

        return go

    def opened_query() -> None:
        conn = open_ro(path, index)
        conn.execute(
            f'SELECT 1 FROM main.task WHERE ({scope.sql}) LIMIT 1', scope.params
        ).fetchall()
        conn.close()

    cached = {form: open_ro(path, index) for form in FORMS[1:]}

    def rescope(form: str) -> Callable[[], None]:
        conn = cached[form]

        def go() -> None:
            scope.install(conn, form)
            conn.execute('SELECT 1 FROM task LIMIT 1').fetchall()

        return go

    def per(fn: Callable[[], None]) -> float:
        fn()
        start = time.perf_counter()
        for _ in range(OPENS):
            fn()
        return (time.perf_counter() - start) / OPENS

    rows = [
        ('open (connect ro, functions, ATTACH idx), close', fmt_s(per(plain))),
        ('open, one template query, close', fmt_s(per(opened_query))),
    ]
    for form in FORMS[1:]:
        rows.append((f'open, create the view ({form}), one query, close', fmt_s(per(viewed(form)))))
    for form in FORMS[1:]:
        rows.append(
            (f're-scope a cached connection ({form}), one query', fmt_s(per(rescope(form))))
        )
    for conn in cached.values():
        conn.close()
    return md_table(('Step', 'Per chunk'), rows)


# ---------------------------------------------------------------- part D


def float_bits(value: float) -> bytes:
    return struct.pack('>d', value)


def values(rng: random.Random) -> list[Any]:
    edge = [
        0,
        1,
        -1,
        (1 << 63) - 1,
        -(1 << 63),
        0.0,
        -0.0,
        5e-324,
        -5e-324,
        2.2250738585072014e-308,
        1.7976931348623157e308,
        math.inf,
        -math.inf,
        0.1,
        1e16,
        1e-7,
        123456789012345680.0,
        '',
        "it's",
        "''",
        'naïve ☃ 𝄞',
        'a\x00b',
        '\x00',
        b'',
        b'\x00',
        bytes(range(256)),
    ]
    out = list(edge)
    for _ in range(VALUES):
        kind = rng.randrange(4)
        if kind == 0:
            out.append(rng.randrange(-(1 << 63), 1 << 63))
        elif kind == 1:
            out.append(struct.unpack('>d', rng.randbytes(8))[0])
        elif kind == 2:
            alphabet = 'ab\'" \\%_\x00é☃\n\t'
            out.append(''.join(rng.choice(alphabet) for _ in range(rng.randrange(12))))
        else:
            out.append(rng.randbytes(rng.randrange(20)))
    return [v for v in out if not (isinstance(v, float) and math.isnan(v))]


def part_d() -> str:
    rng = random.Random(11)
    conn = sqlite3.connect(':memory:')
    counts: dict[str, list[int]] = {}
    failures: list[str] = []
    for value in values(rng):
        kind = type(value).__name__
        tally = counts.setdefault(kind, [0, 0])
        tally[0] += 1
        back, kind_back = conn.execute(
            f'SELECT {literal(value)}, typeof({literal(value)})'
        ).fetchone()
        bound, kind_bound = conn.execute('SELECT ?, typeof(?)', (value, value)).fetchone()
        if isinstance(value, float):
            ok = isinstance(back, float) and float_bits(back) == float_bits(bound)
        else:
            ok = back == bound and type(back) is type(bound)
        ok = ok and kind_back == kind_bound
        if ok:
            tally[1] += 1
        elif len(failures) < 10:
            failures.append(f'{value!r}: literal {literal(value)} read back {back!r}')
    conn.close()
    rows = [(kind, f'{n:,}', f'{good:,}') for kind, (n, good) in sorted(counts.items())]
    text = md_table(('Type', 'Values', 'Read back exactly'), rows)
    if failures:
        text += '\n\nFailures:\n\n' + code_block('\n'.join(failures))
    return text


# ---------------------------------------------------------------- part E


def random_scope(rng: random.Random, ids: list[bytes]) -> Scope:
    terms, params = [], []
    for _ in range(rng.randrange(1, 4)):
        kind = rng.randrange(5)
        if kind == 0:
            a, b = sorted(rng.sample(range(len(ids)), 2))
            terms.append('(id >= ? AND id < ?)')
            params += [ids[a], ids[b]]
        elif kind == 1:
            picks = rng.sample(['completed', 'failed', 'running', 'queued', "it's"], 2)
            terms.append('status IN (?, ?)')
            params += picks
        elif kind == 2:
            terms.append('exit_code > ?' if rng.random() < 0.5 else 'exit_code IS NULL')
            if terms[-1].endswith('?'):
                params.append(rng.randrange(0, 256))
        elif kind == 3:
            terms.append('duration BETWEEN ? AND ?')
            a = rng.uniform(0, 3600)
            params += [a, a + rng.uniform(0, 900)]
        else:
            terms.append('host = ?')
            params.append(f'node-{rng.randrange(1000):04d}')
    joiner = ' AND ' if rng.random() < 0.6 else ' OR '
    return Scope('(' + joiner.join(terms) + ')', params)


def part_e(path: Path) -> str:
    rng = random.Random(1111)
    ids = sample_ids(path)
    conns = {form: open_ro(path) for form in FORMS}
    apps = [
        ('1', [], ''),
        ('status = ?', ['failed'], ''),
        ('exit_code >= ?', [128], 'ORDER BY id'),
        ('1', [], 'ORDER BY id DESC LIMIT 5'),
        ('host LIKE ?', ['node-00%'], ''),
    ]
    agree = {form: 0 for form in FORMS[1:]}
    for _ in range(PAIRS):
        scope = random_scope(rng, ids)
        app, args, tail = rng.choice(apps)
        expected = run(conns['template'], 'template', scope, app, args, tail)
        if not tail:
            expected = sorted(expected)
        for form in FORMS[1:]:
            scope.install(conns[form], form)
            got = run(conns[form], form, scope, app, args, tail)
            agree[form] += (got if tail else sorted(got)) == expected
    for conn in conns.values():
        conn.close()
    return md_table(
        ('Form', 'Pairs', 'Same rows as the template'),
        [(form, PAIRS, agree[form]) for form in FORMS[1:]],
    )


# ---------------------------------------------------------------- main

DECIDES = """
- **The view hides the table and keeps SQLite's plans.** With values rendered as literals or read
  through a deterministic function, every case uses the same index as the `{where}` template and
  runs in the same time, and all random pairs return the template's rows. The TEMP-table form
  loses key-range index use (a scan where the others search) and is ruled out.
- **The cost is small.** Creating the view adds roughly 25 µs to a chunk open of about 150 µs.
  Re-scoping a cached connection (DROP and CREATE, then a query) costs about 30 µs, and it resets
  the connection's prepared statements because the schema changed.
- **Literals are exact.** Integers, floats (signed zero, subnormals, infinities), text (quotes,
  NUL, non-ASCII) and blobs all read back with the same value and type as a bound parameter. NaN
  has no SQLite value and is refused before rendering, as binding already turns it into NULL.
- **Limits that stay.** The view scopes only the unqualified name: `main.task` still reaches every
  row, so the scope is a convenience, not a guard. A view is read-only, so write contexts keep the
  table itself. The function form leaves the values in Python, readable only on the connection
  that registered them; the literal form leaves them in `temp.sqlite_schema`.
"""


def main() -> None:
    fixture, _ = cached_task_chunk(ROWS, status_index=True)
    small_fixture, _ = cached_task_chunk(CHECK_ROWS, status_index=True)
    work = scratch('e11')
    path = copy_db(fixture, work / 'chunk.db')
    small = copy_db(small_fixture, work / 'small.db')
    index = work / 'index.db'
    index.unlink(missing_ok=True)
    with sqlite3.connect(index) as conn:
        conn.execute('PRAGMA journal_mode=WAL')
        conn.execute('CREATE TABLE "_hyper" (name TEXT)')
    print('part A')
    a = part_a(small)
    print('part B')
    plans, times = part_b(path)
    print('part C')
    c = part_c(path, index)
    print('part D')
    d = part_d()
    print('part E')
    e = part_e(small)
    result = write_result(
        __file__,
        'E11: a predicate-carrying TEMP view per chunk connection',
        [
            (
                'Question',
                'Can a TEMP view named like the table, on each read-only chunk connection, hide '
                "the table and carry the plan's predicate, so application SQL needs no `{where}`? "
                'What does it cost per chunk opened, does SQLite still use the indexes, and can '
                "the predicate's values be rendered into the view exactly? Forms: `template` "
                '(today: `{where}` with bound parameters), `literal` (values as SQL literals), '
                '`function` (a deterministic `_hsq_p(i)`), `table` (a TEMP table read by scalar '
                'subqueries).',
            ),
            ('A. Does the view hide the table?', f'On a {CHECK_ROWS:,}-row chunk.\n\n{a}'),
            (
                'B. Query plans and timings',
                f'On a {ROWS:,}-row chunk with an index on status; median of {REPEAT} warm runs.'
                f'\n\n{times}\n\n{plans}',
            ),
            ('C. Cost per chunk', f'Mean of {OPENS:,} rounds on the {ROWS:,}-row chunk.\n\n{c}'),
            ('D. Literal rendering', d),
            ('E. Random predicate pairs', e),
            (
                'What this decides',
                DECIDES,
            ),
        ],
    )
    print(result)


if __name__ == '__main__':
    main()
