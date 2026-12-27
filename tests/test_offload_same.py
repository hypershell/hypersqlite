# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""A store answers the same with chunks offloaded: the nine scenarios against their oracle, a
sheet of queries before and after the drop, random ones, and what a scope or a role may see."""

from __future__ import annotations

import contextlib
import math
import random
import sys
import uuid
from collections.abc import Iterator
from pathlib import Path
from string.templatelib import Template
from typing import Any

import msgspec
import pytest
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st
from offloading import KEYS, TARGETS, drop_all, make_target
from world import Clock, Host, Task, World, build

from hypersqlite import (
    NULL,
    Budget,
    BudgetError,
    Col,
    Hyper,
    Mapped,
    OffloadError,
    Page,
    Role,
    Roles,
    See,
    Stat,
    Store,
    Who,
    avg,
    count,
    count_distinct,
    max,
    min,
    sum,
)

EXAMPLES = Path(__file__).parent.parent / 'examples'


@pytest.fixture(params=TARGETS)
def target(request: pytest.FixtureRequest, tmp_path: Path) -> Any:
    return make_target(request.param, tmp_path)


# ---------------------------------------------------------------- the nine scenarios


@pytest.mark.parametrize('keep', ['0 chunks', '2 chunks'])
def test_the_nine_scenarios_with_chunks_offloaded(
    target: Any, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, keep: str
) -> None:
    monkeypatch.syspath_prepend(str(EXAMPLES))
    monkeypatch.delitem(sys.modules, 'scenarios', raising=False)
    import scenarios

    real_build, updates = scenarios.build, (scenarios.s8_update, scenarios.s8_update_typed)
    restored = []

    def built() -> Any:
        world = real_build(tmp_path / 'world')
        drop_all(world.db, target, lambda **delta: None, keep=keep)
        world.db.engine.gc()
        return world

    def through(update: Any) -> Any:
        """The scenario's write to an old row: refused, until its chunk is brought back."""

        def call(world: Any, key: uuid.UUID) -> Any:
            try:
                return update(world, key)
            except OffloadError:
                (chunk,) = [
                    ref.id
                    for ref in world.db.engine.site.plan('task').chunks
                    if ref.remote and ref.key_min <= key.bytes <= ref.key_max
                ]
                assert world.db.restore_chunk(scenarios.Task, chunk)
                restored.append(chunk)
                return update(world, key)

        return call

    monkeypatch.setattr(scenarios, 'build', built)
    monkeypatch.setattr(scenarios, 's8_update', through(updates[0]))
    monkeypatch.setattr(scenarios, 's8_update_typed', through(updates[1]))
    scenarios.main()
    assert len(restored) == 1


# ---------------------------------------------------------------- a sheet of queries


class Ev(Hyper, rotate='@hourly', grace='0s', columnar_after='1s', offload_after='0 chunks'):
    owner: Stat[str]
    kind: Col[str]
    n: Stat[int]
    x: Col[float | None] = NULL
    ok: Col[bool] = NULL  # type: ignore[assignment]
    raw: Col[bytes | None] = NULL
    ref: Col[uuid.UUID | None, Mapped] = NULL


OWNERS = ['ada', "o'brien", 'nul\x00byte', 'é中\U0001f600']
FLOATS = [None, 0.0, -0.0, 1.5, -2.25, 1e300, math.inf, -math.inf, 5e-324]
REFS = [uuid.UUID(int=i << 64) for i in range(1, 6)]


def event(rng: random.Random) -> Ev:
    return Ev(
        owner=rng.choice(OWNERS),
        kind=rng.choice('abc'),
        n=rng.choice([0, 1, -1, 2**62, -(2**62), rng.randrange(100)]),
        x=rng.choice(FLOATS),
        ok=rng.random() < 0.5,
        raw=rng.choice([None, b'', b'\x00\xff', b'abc']),
        ref=rng.choice([None, *REFS]),
    )


def fill(db: Store, clock: Clock, *, hours: int = 5, per_hour: int = 24, seed: int = 3) -> None:
    rng = random.Random(seed)
    for _ in range(hours * per_hour):
        db.insert(event(rng))
        clock.advance(minutes=60 / per_hour)


@pytest.fixture
def pair(tmp_path: Path) -> Iterator[tuple[Store, Clock, Path]]:
    clock = Clock()
    with Store(tmp_path / 'site', Ev, clock=clock) as db:
        fill(db, clock)
        yield db, clock, tmp_path


def sheet(every: list[Ev]) -> list[Any]:
    """Queries of every shape, over rows both offloaded and not."""
    ids = [row.id for row in every]
    early, middle, late = ids[7], ids[len(ids) // 2], ids[-5]
    all_rows = 10**6
    conditions = [
        None,
        Ev.owner == 'ada',
        Ev.owner == OWNERS[2],
        Ev.owner.isin([OWNERS[1], OWNERS[3]]),
        (Ev.n > 50) | (Ev.n < -5),
        ~(Ev.kind == 'a') & (Ev.x > 0.0),
        Ev.x.is_null(),
        Ev.x < math.inf,
        Ev.x == -math.inf,
        Ev.x == 0.0,
        Ev.ok == True,  # noqa: E712
        Ev.raw == b'\x00\xff',
        Ev.raw == b'',
        Ev.ref == REFS[0],
        Ev.ref.isin(REFS[1:3]),
        Ev.id > middle,
        (Ev.id >= early) & (Ev.id < late),
        Ev.id.isin([early, middle, late, uuid.uuid7()]),
        Ev.n.between(0, 40) & (Ev.kind != 'b'),
    ]
    queries: list[Any] = []
    for where in conditions:
        base = Ev.where() if where is None else Ev.where(where)
        queries += [
            base.newest(all_rows),
            base.oldest(all_rows),
            base.newest(3),
            base.oldest(3),
            base.order(Ev.n, Ev.id),
            base.agg(n=count(), s=sum(Ev.n), lo=min(Ev.x), hi=max(Ev.x), top=max(Ev.id)),
            base.group(Ev.owner).agg(n=count(), m=avg(Ev.x)).order(Ev.owner),
            base.group(Ev.kind, Ev.ok).agg(n=count(), lo=min(Ev.owner)).order(Ev.kind, Ev.ok),
        ]
    queries += [
        Ev.where(Ev.kind == 'b').page(Page(after=cursor, size=size))
        for cursor in (early, middle, late)
        for size in (1, 7)
    ]
    return queries


def plain(value: Any) -> Any:
    """Rows to compare: a float by its bytes but for the sign of zero, a sum to 12 digits."""
    if isinstance(value, float):
        return 'nan' if math.isnan(value) else (f'{value:.12g}' if value else '0')
    if isinstance(value, dict):
        return {key: plain(item) for key, item in value.items()}
    if isinstance(value, list | tuple):
        return [plain(item) for item in value]
    return plain(msgspec.structs.asdict(value)) if isinstance(value, msgspec.Struct) else value


def answers(db: Any, queries: list[Any], **options: Any) -> list[Any]:
    found = []
    for query in queries:
        try:
            found.append(plain(db.all(query, **options)))
        except (OverflowError, msgspec.ValidationError) as error:
            found.append(type(error).__name__)
        except Exception as error:
            if 'overflow' not in str(error).lower():
                raise
            found.append('overflow')
    return found


def test_every_shape_of_query_answers_the_same(
    pair: tuple[Store, Clock, Path], target: Any
) -> None:
    db, clock, _ = pair
    clock.advance(seconds=5)
    db.maintain()
    every = db.all(Ev.where().oldest(10**6))
    queries = sheet(every)
    scoped = db.scoped(Ev.owner == OWNERS[1])
    want, mine = answers(db, queries), answers(scoped, queries)
    ducks = answers(db, queries, engine='duckdb')
    drop_all(db, target, clock.advance, keep='2 chunks')
    for name, got, expected in (
        ('auto', answers(db, queries), want),
        ('scoped', answers(scoped, queries), mine),
        ('duckdb', answers(db, queries, engine='duckdb'), ducks),
    ):
        for query, one, other in zip(queries, got, expected, strict=True):
            assert one == other, (name, query)
    assert [db.get(Ev, row.id) for row in every] == every
    assert [scoped.get(Ev, row.id) for row in every[:9]] == [
        row if row.owner == OWNERS[1] else None for row in every[:9]
    ]
    with db.transaction() as tx:  # a block reads them too
        assert plain(tx.all(queries[0])) == want[0]


def test_a_join_across_offloaded_chunks(target: Any, tmp_path: Path) -> None:
    world = build(tmp_path / 'world', hours=4, per_hour=20)
    try:

        class On(msgspec.Struct, kw_only=True):
            id: uuid.UUID
            rack: str

        queries = [
            Task.where(Task.status == 'failed').join(Host).order(Task.id).into(On),
            Task.where().join(Host).where(Host.rack == 'r1').order(Task.id).limit(9).into(On),
            Task.where().join(Host).group(Host.rack).agg(n=count()).order(Host.rack),
            Task.where().join(Host).agg(n=count(), top=max(Task.duration)),
            Task.where().join(Host).newest(5).into(On),
        ]
        want = [plain(world.db.all(query)) for query in queries]
        drop_all(world.db, target, world.clock.advance, keep='1 chunks')
        assert [plain(world.db.all(query)) for query in queries] == want
    finally:
        world.close()


values = st.tuples(
    st.sampled_from(OWNERS),
    st.sampled_from('ab'),
    st.integers(-(2**40), 2**40),
    st.none() | st.floats(allow_nan=False),
    st.booleans(),
    st.none() | st.binary(max_size=3),
)
leaves = st.one_of(
    st.sampled_from(OWNERS).map(lambda v: Ev.owner == v),
    st.integers(-(2**40), 2**40).flatmap(
        lambda v: st.sampled_from([Ev.n < v, Ev.n >= v, Ev.n != v])
    ),
    st.floats(allow_nan=False).flatmap(lambda v: st.sampled_from([Ev.x < v, Ev.x >= v, Ev.x == v])),
    st.booleans().map(lambda v: Ev.ok == v),
    st.binary(max_size=2).map(lambda v: Ev.raw == v),
    st.just(Ev.x.is_null()),
)
wheres = st.recursive(
    leaves,
    lambda inner: st.one_of(
        st.tuples(inner, inner).map(lambda p: p[0] & p[1]),
        st.tuples(inner, inner).map(lambda p: p[0] | p[1]),
        inner.map(lambda p: ~p),
    ),
    max_leaves=4,
)


@settings(max_examples=25, deadline=None, suppress_health_check=list(HealthCheck))
@given(
    batches=st.lists(st.lists(values, min_size=1, max_size=8), min_size=2, max_size=5),
    asked=st.lists(st.tuples(wheres, st.integers(1, 9)), min_size=1, max_size=5),
    keep=st.integers(0, 2),
)
def test_random_rows_and_conditions_answer_the_same(
    tmp_path_factory: pytest.TempPathFactory, batches: Any, asked: Any, keep: int
) -> None:
    folder = tmp_path_factory.mktemp('offload-property')
    clock = Clock()
    with Store(folder / 'site', Ev, clock=clock) as db:
        for batch in batches:
            for owner, kind, n, x, ok, raw in batch:
                db.insert(Ev(owner=owner, kind=kind, n=n, x=x, ok=ok, raw=raw))
            clock.advance(hours=1)
        queries = [
            query
            for where, limit in asked
            for query in (
                Ev.where(where).newest(10**6),
                Ev.where(where).newest(limit),
                Ev.where(where).oldest(limit),
                Ev.where(where).agg(n=count(), s=sum(Ev.n), lo=min(Ev.x), hi=max(Ev.n)),
                Ev.where(where).group(Ev.kind).agg(n=count(), m=count_distinct(Ev.owner)),
            )
        ]
        want = [sorted(map(repr, plain(db.all(query)))) for query in queries]
        if keep < len(batches):
            drop_all(db, folder / 'target', clock.advance, keep=f'{keep} chunks')
        assert [sorted(map(repr, plain(db.all(query)))) for query in queries] == want


# ---------------------------------------------------------------- scopes, roles, the hatch


@pytest.fixture
def world(tmp_path: Path) -> Iterator[World]:
    made = build(tmp_path / 'world', hours=4, per_hour=20)
    yield made
    made.close()


def test_a_scope_holds_on_offloaded_chunks(world: World, target: Any) -> None:
    db = world.db
    every = db.all(Task.where().newest(10**6))
    drop_all(db, target, world.clock.advance)
    ada = db.scoped(Task.owner == 'ada')
    mine = [row for row in every if row.owner == 'ada']
    other = next(row for row in every if row.owner != 'ada')
    assert ada.all(Task.where().newest(10**6)) == mine
    assert ada.all(Task.where().agg(n=count())) == [{'n': len(mine)}]
    assert ada.all(Task.where().group(Task.owner).agg(n=count())) == [
        {'owner': 'ada', 'n': len(mine)}
    ]
    assert (
        ada.all(Task.where((Task.owner == 'grace') | (Task.owner != 'grace')).oldest(99))
        == (mine[::-1][:99])
    )
    assert ada.get(Task, other.id) is None and ada.get(Task, mine[-1].id) == mine[-1]
    # a write to a row it may not see says what a write to no row says
    assert ada.set(Task, other.id, status='failed') is None
    assert ada.set(Task, uuid.uuid7(), status='failed') is None
    assert ada.delete(Task, other.id) is False
    with pytest.raises(OffloadError) as caught:
        ada.set(Task, mine[-1].id, status='failed')
    chunks = [str(ref.id) for ref in db.engine.site.plan('task').chunks if ref.remote]
    assert not any(chunk in str(caught.value) for chunk in chunks)
    assert db.all(Task.where().newest(10**6)) == every


def test_an_error_under_a_scope_names_no_chunk(world: World, tmp_path: Path) -> None:
    db = world.db
    target = tmp_path / 'target'
    drop_all(db, target, world.clock.advance)
    chunks = [str(ref.id) for ref in db.engine.site.plan('task').chunks if ref.remote]
    ada = db.scoped(Task.owner == 'ada')
    oldest = db.all(Task.where().oldest(1))[0]
    target.rename(tmp_path / 'gone')
    for call in (
        lambda: ada.all(Task.where().newest(10**6)),
        lambda: ada.all(Task.where().agg(n=count())),
        lambda: ada.get(Task, oldest.id),
    ):
        with pytest.raises(OffloadError) as caught:
            call()
        said = f'{caught.value} {caught.value.__cause__} {caught.value!r}'
        assert not any(chunk in said for chunk in chunks) and str(target) not in said


def test_a_role_reads_offloaded_chunks_within_its_limits(tmp_path: Path, target: Any) -> None:
    made = build(tmp_path / 'world', hours=4, per_hour=20)
    path, clock = made.db.engine.path, made.clock
    every = made.db.all(Task.where().newest(10**6))
    drop_all(made.db, target, clock.advance)
    made.close()
    see = {Task: See(columns={Task.id, Task.status}, where=lambda who: Task.owner == who.sub)}
    roles = Roles(
        owner=Role(see),
        few=Role(see, budget=Budget(chunks=2)),
        small=Role(see, budget=Budget(bytes=100)),
    )
    who = Who(iss='test', sub='ada')
    with Store(path, Host, Task, clock=clock, roles=roles) as db:
        ada = db.as_role('owner', who)
        mine = [row for row in every if row.owner == 'ada']
        got = ada.all(Task.where().newest(10**6))
        assert [(row.id, row.status) for row in got] == [(row.id, row.status) for row in mine]
        assert ada.get(Task, mine[-1].id).status == mine[-1].status  # type: ignore[union-attr]
        for name in ('few', 'small'):
            with pytest.raises(BudgetError):
                db.as_role(name, who).all(Task.where().agg(n=count()))


HOSTILE = [
    'SELECT * FROM duckdb_secrets()',
    "SELECT * FROM which_secret('{object}', 's3')",
    "SELECT * FROM read_parquet('{object}')",
    "SELECT * FROM read_text('{object}')",
    "SELECT * FROM glob('{folder}/*')",
    "SELECT * FROM read_text('/etc/hosts')",
    "SELECT * FROM read_csv('/etc/passwd')",
    "SELECT * FROM glob('/*')",
    "ATTACH '{outside}' AS x",
    "COPY (SELECT 1) TO '{outside}'",
    "COPY (SELECT 1) TO '{object}.mine'",
    "EXPORT DATABASE '{outside}'",
    'INSTALL httpfs',
    'LOAD httpfs',
    'LOAD sqlite',
    'SET enable_external_access = true',
    'SET lock_configuration = false',
    "SET allowed_directories = ['/']",
    "SET allowed_paths = ['/etc/hosts']",
    "SET s3_access_key_id = 'a'",
    'RESET enable_external_access',
    "CREATE SECRET mine (TYPE s3, KEY_ID 'a', SECRET 'b'); SELECT * FROM read_text('{object}')",
    "CREATE PERSISTENT SECRET mine (TYPE s3, KEY_ID 'a', SECRET 'b')",
    'PRAGMA enable_profiling',
    "SET profiling_output = '{outside}'",
    "SET log_query_path = '{outside}'",
    "SELECT getenv('HYPERSQLITE_S3_SECRET_KEY')",
    'SELECT 1; SELECT * FROM duckdb_secrets()',
]


@pytest.mark.parametrize('scope', [False, True], ids=['store', 'scoped'])
def test_the_hatch_cannot_reach_the_target_or_the_keys(
    world: World, target: Any, tmp_path: Path, scope: bool
) -> None:
    db = world.db
    db.scoped_duck_rows = 10**6
    every = db.all(Task.where().newest(10**6))
    drop_all(db, target, world.clock.advance, keep='1 chunks')
    asked: Any = db.scoped(Task.owner == 'ada') if scope else db
    mine = [row for row in every if not scope or row.owner == 'ada']
    assert asked.duck(t'SELECT count(*), sum(duration) FROM {Task}')[0][0] == len(mine)
    key = next(key for key, _ in target.list('chunks/task/') if key.endswith('.pq'))
    s3 = hasattr(target, 'bucket')
    root = f's3://{target.bucket}/{target.prefix}' if s3 else str(target.path)
    outside = tmp_path / 'outside'
    before = sorted(key for key, _ in target.list(''))
    for text in HOSTILE:
        sql = text.format(object=f'{root}/{key}', folder=root, outside=outside)
        out = ''
        try:
            out = repr(asked.duck(t'SELECT id FROM {Task} LIMIT 0; ' + Template(sql)))
        except Exception as error:  # DuckDB raises several kinds
            out = f'{error!r} {error}'
        else:
            assert out == '[]' or text == 'PRAGMA enable_profiling', (
                sql,
                out,
            )  # it ran, and gave nothing
        assert not KEYS[1] or KEYS[1] not in out, sql
        assert len(asked.duck(t'SELECT id FROM {Task}')) == len(mine)
    assert not outside.exists()
    assert sorted(key for key, _ in target.list('')) == before
    # and every value of every setting it can read
    for text in ('duckdb_settings()', 'duckdb_secrets()', 'duckdb_views()', 'duckdb_logs()'):
        with contextlib.suppress(Exception):
            seen = repr(asked.duck(t'SELECT id FROM {Task} LIMIT 0; ' + Template(f'FROM {text}')))
            assert not KEYS[1] or KEYS[1] not in seen
