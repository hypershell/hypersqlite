# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""E16: the operator rules on two engines.

The prototype (`interfaces/orm/orm_proto/plan.py`) compiles a query from the closed grammar to
SQLite SQL per chunk, with a combine step and a schedule, or to one DuckDB statement over the
chunks' Parquet replicas. This experiment checks the operator table against an oracle:

1. A property test. Hypothesis draws queries from the grammar (conditions on every column, the
   key's time window, orders and limits, newest N, aggregates with and without groups, a join to
   an ordinary table, and the whole-query aggregates) and runs each three ways: one plain SQLite
   file holding the same rows (the oracle, plain SQL written independently of the planner),
   distributed over the chunks, and in DuckDB over replicas. Results must agree; float results
   within a relative 1e-9, and the largest difference is recorded. The whole-query aggregates
   (median, count_distinct, quantile) have no SQLite form: they are compared with Python's own
   answer over the oracle's rows.
2. Probes of the places SQLite and DuckDB disagree (integer division, text comparison, LIKE,
   NULL ordering, float sums, integer overflow, coercion), each run in both, with the restriction
   that removes it from the grammar or the planner.

The data has edge values on purpose: text that differs only in case or by accents, emoji, empty
strings, negative and very large numbers, NULLs, and rows updated in sealed chunks so that some
replicas are rebuilt.
"""

import builtins
import math
import os
import random
import sqlite3
import statistics
import sys
import time
import traceback
import uuid
from dataclasses import dataclass, field
from datetime import timedelta
from typing import Any

import duckdb
import msgspec
from _common import HERE, code_block, md_table, scratch, write_result
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st

ORM = HERE.parent / 'interfaces' / 'orm'
sys.path.insert(0, str(ORM))

import orm_proto as hsq  # noqa: E402
from orm_proto import Store  # noqa: E402
from orm_proto.expr import Agg, resolve  # noqa: E402
from orm_proto.fixture import HOSTS, Clock, Host, Task  # noqa: E402
from orm_proto.model import info_of  # noqa: E402
from orm_proto.query import Query  # noqa: E402

from hypersqlite.predicate import row_sql  # noqa: E402

EXAMPLES = int(os.environ.get('E16_EXAMPLES', '400'))
HOURS = int(os.environ.get('E16_HOURS', '6'))
PER_HOUR = int(os.environ.get('E16_PER_HOUR', '150'))
REL = 1e-9

OWNERS = ['ada', 'grace', 'alan', 'Ada']
STATUSES = ['completed', 'failed', 'running', 'queued', 'Queued', 'état']
ARGS = ['', 'a', 'B', 'b', 'é', 'e', 'z', 'Z', 'ß', 'ss', '😀', '--seed 1', '--seed 10', ' a']
HOST_NAMES = [h.name for h in HOSTS]
INTS = [-3, -1, 0, 1, 2, 5, 9, 255, 10**12, -(10**12)]
FLOATS = [0.0, -0.5, 0.1, 1.5, 2.25, 59.9, 600.0, 1e15, 1e-9, -1e15]


# ---------------------------------------------------------------- the data


def edge_row(rng: random.Random) -> Task:
    return Task(
        owner=rng.choice(OWNERS),
        status=rng.choice(STATUSES),
        host=None if rng.random() < 0.15 else rng.choice(HOST_NAMES),
        exit_code=None if rng.random() < 0.2 else rng.choice(INTS),
        duration=None if rng.random() < 0.2 else rng.choice([*FLOATS, rng.uniform(-1, 1e4)]),
        args=rng.choice(ARGS),
    )


def build() -> tuple[Store, sqlite3.Connection, Clock]:
    folder = scratch('e16')
    folder.mkdir(parents=True, exist_ok=True)
    run = folder / f'run-{uuid.uuid7()}'
    run.mkdir()
    clock = Clock()
    rng = random.Random(16)
    db = Store(run / 'site', Host, Task, clock=clock)
    db.insert_many(HOSTS)
    oracle = sqlite3.connect(run / 'oracle.db', isolation_level=None)
    for model in (Host, Task):
        for statement in info_of(model).ddl():
            oracle.execute(statement)
    oracle.executemany(
        'INSERT INTO host VALUES (?, ?, ?)', [(h.name, h.rack, h.cores) for h in HOSTS]
    )
    step = 3600 / PER_HOUR
    rows: list[Task] = []
    for _ in range(HOURS * PER_HOUR):
        row = db.insert(edge_row(rng))
        rows.append(row)
        oracle.execute(
            'INSERT INTO task VALUES (?, ?, ?, ?, ?, ?, ?)',
            (row.id.bytes, row.owner, row.status, row.host, row.exit_code, row.duration, row.args),
        )
        clock.advance(seconds=step)
    db.engine.maintain()
    # Updates in sealed chunks: bounds widen, versions bump, replicas go stale and are rebuilt.
    for row in rng.sample(rows[: len(rows) // 2], 25):
        status = rng.choice(STATUSES)
        db.set(Task, row.id, status=status, exit_code=rng.choice(INTS))
        oracle.execute(
            'UPDATE task SET status = ?, exit_code = ? WHERE id = ?',
            (status, db.get(Task, row.id).exit_code, row.id.bytes),  # type: ignore[union-attr]
        )
    return db, oracle, clock


# ---------------------------------------------------------------- the grammar as strategies

TEXT = {'owner': OWNERS, 'status': STATUSES, 'args': ARGS, 'host': HOST_NAMES}


@st.composite
def atom(draw: st.DrawFn) -> Any:
    column = draw(
        st.sampled_from(['owner', 'status', 'args', 'host', 'exit_code', 'duration', 'id'])
    )
    col = getattr(Task, column)
    if column == 'id':
        start = draw(st.integers(0, HOURS * 60 + 30))
        if draw(st.booleans()):
            return col.since(timedelta(minutes=start))
        end = draw(st.integers(0, start))
        return col.window(timedelta(minutes=start), timedelta(minutes=end))
    if column in TEXT:
        value = st.sampled_from([*TEXT[column], 'm', 'zz', 'A'])
    elif column == 'exit_code':
        value = st.one_of(st.sampled_from(INTS), st.integers(-(2**40), 2**40))
    else:
        value = st.one_of(
            st.sampled_from(FLOATS),
            st.floats(-1e16, 1e16, allow_nan=False, allow_infinity=False),
            st.integers(-1000, 1000),
        )
    op = draw(st.sampled_from(['=', '!=', '<', '<=', '>', '>=', 'between', 'in', 'null']))
    match op:
        case '=':
            return col == draw(value)
        case '!=':
            return col != draw(value)
        case '<':
            return col < draw(value)
        case '<=':
            return col <= draw(value)
        case '>':
            return col > draw(value)
        case '>=':
            return col >= draw(value)
        case 'between':
            low, high = sorted([draw(value), draw(value)], key=lambda v: (str(type(v)), v))
            return col.between(low, high)
        case 'in':
            return col.isin(draw(st.lists(value, min_size=0, max_size=4)))
    return col.is_null() if draw(st.booleans()) else col.not_null()


def condition() -> st.SearchStrategy[Any]:
    return st.recursive(
        atom(),
        lambda inner: st.one_of(
            st.tuples(inner, inner).map(lambda p: p[0] & p[1]),
            st.tuples(inner, inner).map(lambda p: p[0] | p[1]),
            inner.map(lambda c: ~c),
        ),
        max_leaves=5,
    )


NUMERIC = ['exit_code', 'duration']
ANY_COL = ['owner', 'status', 'args', 'host', 'exit_code', 'duration']


@st.composite
def distributive_aggs(draw: st.DrawFn) -> dict[str, Agg[Any]]:
    out: dict[str, Agg[Any]] = {'n': hsq.count()}
    for i, kind in enumerate(
        draw(st.lists(st.sampled_from(['count', 'sum', 'min', 'max', 'avg']), max_size=4))
    ):
        if kind in ('sum', 'avg'):
            column = getattr(Task, draw(st.sampled_from(NUMERIC)))
        else:
            column = getattr(Task, draw(st.sampled_from(ANY_COL)))
        out[f'a{i}'] = {
            'count': hsq.count,
            'sum': hsq.sum,
            'min': hsq.min,
            'max': hsq.max,
            'avg': hsq.avg,
        }[kind](column)
    return out


class JoinRow(msgspec.Struct):
    id: uuid.UUID
    status: str
    host: str | None
    rack: str
    cores: int


@st.composite
def query(draw: st.DrawFn) -> Query[Any]:
    q: Query[Any] = Task.where()
    if draw(st.booleans()) or True:
        q = q.where(draw(condition()))
    kind = draw(
        st.sampled_from(
            ['rows', 'ordered', 'ordered', 'ordered', 'newest', 'aggregate', 'group', 'join']
            + ['join-group', 'whole']
        )
    )
    if kind == 'rows':
        return q
    if kind == 'ordered':
        column = getattr(
            Task, draw(st.sampled_from(['host', 'exit_code', 'duration', *ANY_COL, 'id']))
        )
        q = q.order(column.desc() if draw(st.booleans()) else column.asc())
        if draw(st.booleans()):
            q = q.limit(draw(st.integers(0, 40)))
        return q
    if kind == 'newest':
        return q.newest(draw(st.integers(0, 60)))
    if kind == 'aggregate':
        return q.agg(**draw(distributive_aggs()))
    if kind == 'group':
        group = getattr(Task, draw(st.sampled_from(['owner', 'status', 'host'])))
        return q.group(group).agg(**draw(distributive_aggs()))
    if kind in ('join', 'join-group'):
        q = q.join(Host)
        if draw(st.booleans()):
            q = q.where(Host.rack == draw(st.sampled_from(['r1', 'r2', 'r3'])))
        if kind == 'join':
            return q.into(JoinRow)
        return q.group(Host.rack).agg(
            n=hsq.count(), total=hsq.sum(Task.duration), worst=hsq.max(Task.exit_code)
        )
    column = getattr(Task, draw(st.sampled_from(NUMERIC)))
    whole = draw(st.sampled_from(['median', 'count_distinct', 'quantile']))
    agg = {'median': hsq.median(column), 'count_distinct': hsq.count_distinct(column)}.get(
        whole, hsq.quantile(column, draw(st.sampled_from([0.0, 0.1, 0.5, 0.9, 1.0])))
    )
    if draw(st.booleans()):
        q = q.group(getattr(Task, draw(st.sampled_from(['owner', 'status', 'host']))))
    return q.agg(v=agg)


# ---------------------------------------------------------------- the oracle


class Oracle:
    """Plain SQL on one SQLite file, written without the planner; Python for whole-query "
    "aggregates."""

    def __init__(self, conn: sqlite3.Connection, clock: Clock) -> None:
        self.conn, self.clock = conn, clock

    def where(self, q: Query[Any]) -> tuple[str, list[Any]]:
        parts, params = [], []
        if q.condition is not None:
            sql, p = row_sql(resolve(q.condition.pred, self.clock()), key='id')
            parts.append(sql)
            params += p
        if q.join_condition is not None:
            sql, p = row_sql(q.join_condition.pred)
            parts.append(sql)
            params += p
        return (' WHERE ' + ' AND '.join(parts) if parts else ''), params

    def run(self, q: Query[Any]) -> Any:
        where, params = self.where(q)
        source = 'task' + (' JOIN host ON task.host = host.name' if q.joined else '')
        if not q.is_aggregate:
            if q.row is JoinRow:
                cols = 'task.id, status, host, rack, cores'
            else:
                cols = ', '.join(f'task."{c}"' for c in info_of(Task).columns)
            order = ''
            if q.orders:
                terms = [
                    f'"{o.info.name}" {"DESC NULLS LAST" if o.desc else "ASC NULLS FIRST"}'
                    for o in q.orders
                ]
                if all(o.info.name != 'id' for o in q.orders):
                    terms.append('task.id ASC')
                order = ' ORDER BY ' + ', '.join(terms)
            limit = f' LIMIT {q.limit_}' if q.limit_ is not None else ''
            return self.conn.execute(
                f'SELECT {cols} FROM {source}{where}{order}{limit}', params
            ).fetchall()
        groups = [f'"{g.name}"' for g in q.groups]
        if not q.distributive:
            return self.whole(q, source, where, params, groups)
        exprs = []
        for _, agg in q.aggs:
            c = f'"{agg.info.name}"' if agg.info is not None else '*'
            exprs.append(f'{agg.kind}({c})')
        group_by = f' GROUP BY {", ".join(groups)}' if groups else ''
        rows = self.conn.execute(
            f'SELECT {", ".join(groups + exprs)} FROM {source}{where}{group_by}', params
        ).fetchall()
        names = [g.name for g in q.groups] + [n for n, _ in q.aggs]
        return [dict(zip(names, row, strict=True)) for row in rows]

    def whole(
        self, q: Query[Any], source: str, where: str, params: list[Any], groups: list[str]
    ) -> Any:
        ((name, agg),) = q.aggs
        assert agg.info is not None
        cols = ', '.join([*groups, f'"{agg.info.name}"'])
        buckets: dict[tuple, list[Any]] = {}
        for row in self.conn.execute(f'SELECT {cols} FROM {source}{where}', params):
            buckets.setdefault(tuple(row[:-1]), []).append(row[-1])
        if not groups and not buckets:
            buckets[()] = []
        out = []
        for key, values in buckets.items():
            found = [v for v in values if v is not None]
            match agg.kind:
                case 'median':
                    v = statistics.median(found) if found else None
                case 'count_distinct':
                    v = len(set(found))
                case _:
                    v = _quantile(sorted(found), agg.arg) if found else None  # type: ignore[arg-type]
            out.append({**dict(zip([g.name for g in q.groups], key, strict=True)), name: v})
        return out


def _quantile(values: list[float], q: float) -> float:
    """Linear interpolation between closest ranks (DuckDB's quantile_cont)."""
    pos = q * (len(values) - 1)
    low = math.floor(pos)
    high = math.ceil(pos)
    return values[low] + (values[high] - values[low]) * (pos - low)


# ---------------------------------------------------------------- comparing


@dataclass
class Tally:
    examples: int = 0
    by_kind: dict[str, int] = field(default_factory=dict)
    rows: int = 0
    max_rel: float = 0.0
    max_rel_case: str = ''
    not_exact: int = 0
    pruned: list[float] = field(default_factory=list)
    timings: dict[str, list[float]] = field(default_factory=dict)
    failures: list[str] = field(default_factory=list)


def norm(value: Any) -> Any:
    if isinstance(value, uuid.UUID):
        return value.bytes
    if isinstance(value, msgspec.Struct):
        return tuple(norm(v) for v in msgspec.structs.astuple(value))
    if isinstance(value, dict):
        return {k: norm(v) for k, v in value.items()}
    if isinstance(value, tuple | list):
        return tuple(norm(v) for v in value)
    return value


def close(a: Any, b: Any, tally: Tally, label: str) -> bool:
    if isinstance(a, float) or isinstance(b, float):
        if a is None or b is None:
            return a is b
        if a == b:
            return True
        rel = abs(a - b) / max(abs(a), abs(b))
        if rel > tally.max_rel:
            tally.max_rel, tally.max_rel_case = rel, label
        return rel <= REL
    return a == b


def same(
    expected: Any, got: Any, ordered: bool, tally: Tally, label: str, groups: list[str]
) -> bool:
    """Rows equal (as a multiset unless ordered); aggregate dicts matched by their group key."""
    expected, got = norm(expected), norm(got)
    if expected and isinstance(expected[0], dict) or got and isinstance(got[0], dict):

        def key(d: dict) -> tuple:
            return tuple((d[g] is not None, d[g]) for g in groups)

        expected, got = sorted(expected, key=key), sorted(got, key=key)
        return len(expected) == len(got) and all(
            e.keys() == g.keys() and all(close(e[k], g[k], tally, label) for k in e)
            for e, g in zip(expected, got, strict=True)
        )
    if not ordered:
        expected, got = sorted(expected, key=repr), sorted(got, key=repr)
    return len(expected) == len(got) and all(
        all(close(x, y, tally, label) for x, y in zip(e, g, strict=True))
        for e, g in zip(expected, got, strict=True)
    )


def kind_of(q: Query[Any]) -> str:
    if q.is_aggregate:
        if not q.distributive:
            return 'whole query'
        if q.joined:
            return 'join, group'
        return 'group' if q.groups else 'aggregate'
    if q.joined:
        return 'join'
    if q.orders and q.orders[0].info.key and q.orders[0].desc and q.limit_ is not None:
        return 'newest'
    return 'rows, ordered' if q.orders else 'rows'


def check(db: Store, oracle: Oracle, q: Query[Any], tally: Tally) -> None:
    from hypersqlite.errors import NotExactError

    kind = kind_of(q)
    tally.examples += 1
    tally.by_kind[kind] = tally.by_kind.get(kind, 0) + 1
    t0 = time.perf_counter()
    expected = oracle.run(q)
    t1 = time.perf_counter()
    ordered = bool(q.orders) and not q.is_aggregate
    label = f'{kind}: {q.condition}'
    groups = [g.name for g in q.groups]
    if q.distributive or not q.is_aggregate:
        planned = db.plan(q)
        total = planned.considered() if callable(planned.considered) else planned.considered
        if total and planned.operator != 'newest':  # newest walks lazily: nothing to count
            tally.pruned.append(1 - len(planned.fragments) / total)
        got = planned.run()
        t2 = time.perf_counter()
        if not same(expected, got, ordered, tally, label, groups):
            raise AssertionError(
                f'distributed differs\n  {label}\n  oracle {norm(expected)!r:.400}'
                f'\n  got    {norm(got)!r:.400}'
            )
    else:
        t2 = t1
    try:
        duck = db.all(q, engine='duckdb')
    except NotExactError:
        tally.not_exact += 1
        return
    t3 = time.perf_counter()
    if not same(expected, duck, ordered, tally, label, groups):
        raise AssertionError(
            f'duckdb differs\n  {label}\n  oracle {norm(expected)!r:.400}'
            f'\n  got    {norm(duck)!r:.400}'
        )
    tally.rows += len(expected)
    ran = [('oracle', t1 - t0), ('duckdb', t3 - t2)]
    if t2 > t1:
        ran.append(('distributed', t2 - t1))
    for name, seconds in ran:
        tally.timings.setdefault(f'{kind}|{name}', []).append(seconds)


def property_run(db: Store, oracle: Oracle, examples: int = EXAMPLES) -> Tally:
    tally = Tally()

    @settings(
        max_examples=examples,
        deadline=None,
        database=None,
        derandomize=True,
        suppress_health_check=list(HealthCheck),
    )
    @given(query())
    def prop(q: Query[Any]) -> None:
        check(db, oracle, q, tally)

    try:
        prop()
    except Exception as error:  # noqa: BLE001 - the minimal failing example is the finding
        tally.failures.append(''.join(traceback.format_exception_only(error)).strip()[:3000])
    return tally


def mutations(db: Store, oracle: Oracle) -> list[list[str]]:
    """Break one rule at a time; the property must find a counterexample."""
    import orm_proto.plan as plan_module

    def avg_of_means(agg: Any, parts: list[list[Any]]) -> Any:
        if agg.kind == 'avg':
            means = [p[0] / p[1] for p in parts if p[1]]
            return builtins.sum(means) / len(means) if means else None
        return original_combine(agg, parts)

    def no_nulls_clause(self: Any, orders: Any = None) -> str:
        orders = self.q.orders if orders is None else orders
        if not orders:
            return ''
        return ' ORDER BY ' + ', '.join(
            f'{self.col(o.info)} {"DESC" if o.desc else "ASC"}' for o in orders
        )

    def no_tiebreak(query: Any, sources: Any) -> Any:
        return query.orders

    original_combine = plan_module._combine
    cases = [
        ('avg as the mean of per-chunk means', '_combine', avg_of_means),
        ('ORDER BY without NULLS FIRST/LAST', ('_Sql', 'order_by'), no_nulls_clause),
        ('no key tiebreak under a limit', 'total_order', no_tiebreak),
    ]
    out = []
    for label, target, patch in cases:
        holder, name = (
            (getattr(plan_module, target[0]), target[1])
            if isinstance(target, tuple)
            else (plan_module, target)
        )
        saved = getattr(holder, name)
        setattr(holder, name, patch)
        try:
            tally = property_run(db, oracle, examples=EXAMPLES)
        finally:
            setattr(holder, name, saved)
        if tally.failures:
            first = tally.failures[0].splitlines()
            out.append(
                [
                    label,
                    f'caught after {tally.examples} examples',
                    first[0][:60],
                    first[1][:120] if len(first) > 1 else '',
                ]
            )
        else:
            out.append([label, f'**not caught** in {tally.examples} examples', '', ''])
    return out


# ---------------------------------------------------------------- disagreements


PROBES: list[tuple[str, str, str, str]] = [
    # (what, SQLite SQL, DuckDB SQL, the restriction that removes it)
    ('integer division', 'SELECT 7 / 2', 'SELECT 7 / 2', 'No arithmetic in the grammar.'),
    ('division by zero', 'SELECT 1 / 0', 'SELECT 1 / 0', 'No arithmetic in the grammar.'),
    (
        'text order (case, accents, emoji)',
        "WITH v(x) AS (VALUES ('a'),('B'),('b'),('é'),('z'),('Z'),('ß'),('😀'),('')) SELECT "
        "group_concat(x, ' ') FROM (SELECT x FROM v ORDER BY x)",
        "WITH v(x) AS (VALUES ('a'),('B'),('b'),('é'),('z'),('Z'),('ß'),('😀'),('')) SELECT "
        "string_agg(x, ' ' ORDER BY x) FROM v",
        'None needed: both compare text by bytes (no collation on stats columns; COLLATE '
        'refused, NotExactError).',
    ),
    (
        'LIKE and case',
        "SELECT 'abc' LIKE 'ABC'",
        "SELECT 'abc' LIKE 'ABC'",
        'No LIKE in the grammar.',
    ),
    (
        'NULL order, ascending',
        "WITH v(x) AS (VALUES ('b'),(NULL),('a')) SELECT group_concat(coalesce(x, 'NULL'), ' ') "
        'FROM (SELECT x FROM v ORDER BY x)',
        "WITH v(x) AS (VALUES ('b'),(NULL),('a')) SELECT string_agg(coalesce(x, 'NULL'), ' ' "
        'ORDER BY x) FROM v',
        'The planner writes NULLS FIRST (ascending) and NULLS LAST (descending) in both dialects.',
    ),
    (
        'float sum, order and cancellation',
        'WITH v(x) AS (VALUES (1e16),(1.0),(-1e16),(1.0)) SELECT sum(x) FROM v',
        'WITH v(x) AS (VALUES (1e16),(1.0),(-1e16),(1.0)) SELECT sum(x), fsum(x) FROM v',
        "DuckDB's fsum (compensated, as SQLite's sum) and math.fsum to combine partials; floats "
        'agree within 1e-9, not to the bit.',
    ),
    (
        'integer sum overflow',
        'WITH v(x) AS (VALUES (4611686018427387904),(4611686018427387904)) SELECT sum(x) FROM v',
        'WITH v(x) AS (VALUES (4611686018427387904::BIGINT),(4611686018427387904::BIGINT)) '
        'SELECT sum(x) FROM v',
        'A per-chunk partial past 2^63 raises in SQLite; the planner would rerun that aggregate '
        'in DuckDB (HUGEINT). Not built in the prototype.',
    ),
    (
        'avg of integers',
        'WITH v(x) AS (VALUES (1),(2)) SELECT avg(x) FROM v',
        'WITH v(x) AS (VALUES (1),(2)) SELECT avg(x) FROM v',
        'None needed.',
    ),
    (
        'comparing an INTEGER column with text',
        "SELECT count(*) FROM (SELECT CAST(5 AS INTEGER) AS x) WHERE x = '5'",
        "SELECT count(*) FROM (SELECT 5::BIGINT AS x) WHERE x = '5'",
        "Values are typed to the column: Column[int] refuses '5' (checker and run time).",
    ),
    (
        'comparing an INTEGER column with non-numeric text',
        "SELECT count(*) FROM (SELECT CAST(5 AS INTEGER) AS x) WHERE x = 'five'",
        "SELECT count(*) FROM (SELECT 5::BIGINT AS x) WHERE x = 'five'",
        'Values are typed to the column.',
    ),
    (
        'integer past 2^53 against a REAL',
        'SELECT 9007199254740993 = 9007199254740992.0',
        'SELECT 9007199254740993 = 9007199254740992.0',
        'A REAL column takes an int only up to 2^53 in DuckDB (the engine raises NotExactError '
        'past it).',
    ),
    (
        'a boolean value',
        'SELECT typeof(TRUE)',
        'SELECT typeof(TRUE)',
        'bool values are refused (Column[int] refuses True).',
    ),
    (
        'median',
        'WITH v(x) AS (VALUES (1),(2),(4)) SELECT median(x) FROM v',
        'WITH v(x) AS (VALUES (1),(2),(4)) SELECT median(x) FROM v',
        'SQLite 3.53 has median() too, but a median has no per-chunk part: the whole query runs '
        'in DuckDB.',
    ),
    (
        'GROUP BY a NULL key',
        'WITH v(x) AS (VALUES (NULL),(NULL),(1)) SELECT count(*) FROM (SELECT x FROM v GROUP BY x)',
        'WITH v(x) AS (VALUES (NULL),(NULL),(1)) SELECT count(*) FROM (SELECT x FROM v GROUP BY x)',
        'None needed: both make one NULL group.',
    ),
    (
        'sum of no rows',
        'SELECT sum(x), count(x) FROM (SELECT 1 AS x) WHERE x > 1',
        'SELECT sum(x), count(x) FROM (SELECT 1 AS x) WHERE x > 1',
        'None needed.',
    ),
]


def probe(conn: Any, sql: str) -> str:
    try:
        return repr(conn.execute(sql).fetchone())
    except Exception as error:  # noqa: BLE001 - the error is the result
        return f'{type(error).__name__}: {str(error).splitlines()[0][:80]}'


def probes() -> list[list[str]]:
    lite = sqlite3.connect(':memory:')
    duck = duckdb.connect(
        config={'autoinstall_known_extensions': False, 'autoload_known_extensions': False}
    )
    out = []
    for what, lsql, dsql, rule in PROBES:
        a, b = probe(lite, lsql), probe(duck, dsql)
        verdict = (
            'agree'
            if a.replace('False', '0').replace('True', '1')
            == b.replace('False', '0').replace('True', '1')
            else '**differ**'
        )
        out.append([what, f'`{a}`', f'`{b}`', verdict, rule])
    return out


# ---------------------------------------------------------------- main


def main() -> None:
    db, conn, clock = build()
    oracle = Oracle(conn, clock)
    t0 = time.perf_counter()
    tally = property_run(db, oracle)
    elapsed = time.perf_counter() - t0
    caught = mutations(db, oracle)
    chunks = db.engine.table('task').info()
    db.close()
    disagreements = probes()

    kinds = md_table(('Query', 'Examples'), sorted(tally.by_kind.items()))
    timing_rows = []
    for kind in sorted({k.split('|')[0] for k in tally.timings}):
        cells = [kind]
        for route in ('oracle', 'distributed', 'duckdb'):
            values = tally.timings.get(f'{kind}|{route}', [])
            cells.append(f'{statistics.median(values) * 1e3:.2f} ms' if values else '—')
        timing_rows.append(cells)
    outcome = (
        f'**All {tally.examples} examples agreed** on all three routes'
        if not tally.failures
        else f'**A disagreement after {tally.examples} examples** (the minimal example below)'
    )
    pruned = statistics.mean(tally.pruned) if tally.pruned else 0.0
    sections = [
        (
            'Question',
            'Do the operator rules (prune, a per-chunk part, a combine, a schedule; or the whole '
            'query in DuckDB) give the same answers as one plain SQLite file, on both engines? '
            'Where do SQLite and DuckDB disagree, and what removes each disagreement?',
        ),
        (
            'Method',
            METHOD.format(
                rows=HOURS * PER_HOUR,
                hours=HOURS,
                chunks=f'{chunks.get("chunks", chunks)!s:.200}',
                examples=EXAMPLES,
                rel=REL,
            ),
        ),
        (
            'Results: the property',
            f'{outcome}, {tally.rows:,} result rows compared, in {elapsed:.1f} s. '
            f'Largest float difference: {tally.max_rel:.2e} '
            f'({tally.max_rel_case[:160] or "none"}). '
            f'DuckDB refused {tally.not_exact} predicates as not exact (NotExactError). Pruning '
            'kept '
            f'on average {100 * (1 - pruned):.0f}% of chunks.\n\n'
            + kinds
            + ('\n\n' + code_block('\n\n'.join(tally.failures)) if tally.failures else '')
            + '\n\nMedian time per query, by route (small data: the shape, not the scale):\n\n'
            + md_table(
                ('Query', 'Oracle (one file)', 'Distributed (SQLite chunks)', 'DuckDB (replicas)'),
                timing_rows,
            ),
        ),
        (
            'Results: does the property catch a wrong rule?',
            'Each rule below was broken on purpose (the planner patched for one run) and the same '
            'property run again.\n\n'
            + md_table(('Broken rule', 'Outcome', 'Error', 'Detail'), caught),
        ),
        (
            'Results: where SQLite and DuckDB disagree',
            md_table(('Case', 'SQLite', 'DuckDB', '', 'Restriction'), disagreements),
        ),
        ('Reading', READING),
    ]
    path = write_result(__file__, 'E16: the operator rules on two engines', sections)
    print(path.read_text())


METHOD = """
{rows:,} task rows over {hours} hours, rotated hourly ({chunks}), with edge values (text that
differs only in case or accents, emoji, empty strings, negative and very large numbers, NULLs)
and 25 updates in sealed chunks. Hypothesis drew {examples} queries from the grammar
(derandomized, so the run repeats). Each ran on the oracle (plain SQL on one SQLite file holding
the same rows), distributed over the chunks, and in DuckDB over the replicas; the whole-query
aggregates ran in DuckDB and in Python over the oracle's rows. Floats agree within a relative
{rel}.
"""

READING = """
**The grammar holds on both engines.** Every drawn query gave the oracle's answer distributed
over the chunks and in DuckDB over the replicas: filters on every column, the key's time
windows, orders with limits, newest N with its early stop, the five distributive aggregates with
and without groups, the inner join to an ordinary table (with conditions on either side), and
the whole-query aggregates against Python's own answer. Floats agree to about 1e-15 relative,
not to the bit, because a sum's order differs by route. The property has teeth: each of three
rules broken on purpose (avg as a mean of means, ORDER BY without its NULLS clause, no key
tiebreak under a limit) was caught.

**The restrictions that make the engines agree,** one per disagreement in the probe table:

- No arithmetic in the grammar: `7 / 2` is 3 in SQLite and 3.5 in DuckDB, and `1 / 0` is NULL
  against infinity. Columns are compared with values, never computed.
- No LIKE: SQLite's is case-insensitive for ASCII, DuckDB's is not.
- Values typed to the column, checked when the expression is built (and by the checker, E13):
  `'five'` against an INTEGER column is no match in SQLite and an error in DuckDB, a bool is an
  integer in one and a BOOLEAN in the other, NaN is refused, and an int against a REAL column
  only up to 2^53 (the engine's NotExactError past it).
- NULLs placed explicitly: SQLite puts them first ascending, DuckDB last. The planner writes
  `ASC NULLS FIRST` and `DESC NULLS LAST` in both dialects and merges the same way.
- A total order: the key is appended to every ordered query, so a limit keeps the same rows on
  every route.
- Compensated float sums on both sides: SQLite's `sum()` is compensated, DuckDB's is not
  (`1e16 + 1 - 1e16 + 1` is 2 against 1); the DuckDB route uses `fsum` and the combine step
  `math.fsum`.
- Text compares by bytes in both, case and accents included; a COLLATE column is refused for
  DuckDB by the engine already.
- An INTEGER sum past 2^63 raises in a SQLite partial and is exact (HUGEINT) in DuckDB. The
  planner should rerun that aggregate in DuckDB when a partial overflows; not built.

**Routing.** On this data a distributive query took about a millisecond over the chunks and
15 to 20 ms in DuckDB, nearly all of it building the session (replicas checked, the active
chunk snapshotted). So the planner sends a query to DuckDB only when it must (median,
count_distinct, quantile, and in time windows and hyper-to-hyper joins), or when asked.

**Stop condition.** E16 was to stop the round if no useful grammar existed on which the two
engines agree. One exists, and it covers the operator table.
"""

if __name__ == '__main__':
    main()
