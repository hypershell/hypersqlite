# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""Two column types as an application leans on them: a `Stat` column of uuid7 values prunes as
the key does (they are made in time order, so each chunk's bounds hold a narrow run of them),
and `bool` is a column type, stored as 0 or 1 and read back as False or True."""

import uuid
from datetime import timedelta
from pathlib import Path

import pytest
from conftest import START, Clock

from hypersqlite import NULL, Col, Hyper, Indexed, Stat, Store, count, max, min, sum


class Fact(Hyper, rotate='* * * * *', grace='0s', id_tolerance='2h'):
    uid: Stat[uuid.UUID, Indexed]
    n: Col[int]


@pytest.fixture
def facts(tmp_path: Path, clock: Clock):  # type: ignore[no-untyped-def]
    """Thirty sealed one-minute chunks of five facts each, uids made in order, and the
    active chunk holding one more."""
    db = Store(tmp_path / 'site', Fact, clock=clock)
    made: list[Fact] = []
    for minute in range(30):
        clock.set(START + timedelta(minutes=minute, seconds=1))
        made += db.insert_many([Fact(uid=uuid.uuid7(), n=minute * 5 + i) for i in range(5)])
    clock.set(START + timedelta(minutes=31))
    made.append(db.insert(Fact(uid=uuid.uuid7(), n=150)))
    db.engine.site.seal_due('fact')
    db.maintain()  # replicas, for the DuckDB route
    yield db, made
    db.close()


def chunks(db: Store, query) -> int:  # type: ignore[no-untyped-def]
    return len(db.plan(query).fragments) + db.plan(query).duck_chunks


def test_equality_and_isin_on_a_uuid_stat_read_the_chunk_that_holds_the_value(facts) -> None:  # type: ignore[no-untyped-def]
    db, made = facts
    one = made[62]  # minute 12
    query = Fact.where(Fact.uid == one.uid)
    assert db.all(query) == [one]
    assert len(db.plan(query).fragments) == 2  # its chunk and the active one
    picked = [made[3], made[64], made[121]]  # minutes 0, 12, 24
    query = Fact.where(Fact.uid.isin([f.uid for f in picked]))
    assert sorted(db.all(query), key=lambda f: f.n) == picked
    assert len(db.plan(query).fragments) == 4


def test_ranges_on_a_uuid_column_order_as_uuids_and_prune(facts) -> None:  # type: ignore[no-untyped-def]
    db, made = facts
    first, last = made[50], made[59]  # minutes 10 and 11
    for query, want in (
        (Fact.where(Fact.uid.between(first.uid, last.uid)), made[50:60]),
        (Fact.where((Fact.uid >= first.uid) & (Fact.uid <= last.uid)), made[50:60]),
        (Fact.where((Fact.uid > first.uid) & (Fact.uid < last.uid)), made[51:59]),
    ):
        assert sorted(db.all(query), key=lambda f: f.n) == want
        assert len(db.plan(query).fragments) == 3  # minutes 10 and 11, and the active chunk
    assert sorted(f.uid for f in made) == [f.uid for f in sorted(made, key=lambda f: f.n)]


def test_the_duckdb_route_gives_the_same_rows(facts) -> None:  # type: ignore[no-untyped-def]
    db, made = facts
    first, last = made[50], made[59]
    queries = [
        Fact.where(Fact.uid == made[62].uid),
        Fact.where(Fact.uid.isin([made[3].uid, made[64].uid])),
        Fact.where(Fact.uid.between(first.uid, last.uid)),
        Fact.where(Fact.uid > made[140].uid),
    ]
    for query in queries:
        on_sqlite = sorted(db.all(query, engine='sqlite'), key=lambda f: f.n)
        on_duckdb = sorted(db.all(query, engine='duckdb'), key=lambda f: f.n)
        assert on_sqlite == on_duckdb
        assert on_sqlite


class Run(Hyper, rotate='@daily'):
    last: Col[bool]
    signed: Stat[bool, Indexed]
    checked: Col[bool | None] = NULL


def test_bool_is_stored_as_0_or_1_and_read_back_as_bool(tmp_path: Path) -> None:
    with Store(tmp_path / 'site', Run) as db:
        made = db.insert_many(
            [
                Run(last=True, signed=False),
                Run(last=False, signed=True, checked=True),
                Run(last=False, signed=False, checked=False),
            ]
        )
        rows = db.all(Run.where().oldest(3))
        ddl = db.engine.site.info('run').ddl[0]
        chunk = db.engine.site.plan('run').chunks[0]
        with chunk.read() as conn:
            raw = conn.execute('SELECT last, signed, checked FROM run ORDER BY id').fetchall()
    assert rows == made
    assert [type(r.last) for r in rows] == [bool, bool, bool]
    assert [r.checked for r in rows] == [None, True, False]
    assert '"last" INTEGER NOT NULL' in ddl and '"checked" INTEGER' in ddl
    assert raw == [(1, 0, None), (0, 1, 1), (0, 0, 0)]


def test_conditions_on_bool_agree_on_both_routes(tmp_path: Path, clock: Clock) -> None:
    with Store(tmp_path / 'site', Run, clock=clock) as db:
        for day in range(3):
            clock.set(START + timedelta(days=day, hours=1))
            db.insert_many(
                [
                    Run(
                        last=i % 2 == 0,
                        signed=i % 3 == 0,
                        checked=None if i % 4 == 0 else i % 5 == 0,
                    )
                    for i in range(12)
                ]
            )
        clock.set(START + timedelta(days=3, hours=1))
        db.insert(Run(last=True, signed=True))
        db.engine.site.seal_due('run')
        db.maintain()
        everything = db.all(Run.where())
        for condition, keep in (
            (Run.last == True, lambda r: r.last is True),  # noqa: E712
            (Run.last == False, lambda r: r.last is False),  # noqa: E712
            (Run.signed == True, lambda r: r.signed),  # noqa: E712
            (Run.checked.is_null(), lambda r: r.checked is None),
            (Run.checked == True, lambda r: r.checked is True),  # noqa: E712
            (Run.checked != True, lambda r: r.checked is False),  # noqa: E712
        ):
            want = sorted(r.id for r in everything if keep(r))
            for engine in ('sqlite', 'duckdb'):
                got = db.all(Run.where(condition), engine=engine)
                assert sorted(r.id for r in got) == want, (condition, engine)
                assert all(type(r.last) is bool for r in got)
        totals = db.all(
            Run.where().agg(n=count(), on=sum(Run.signed), low=min(Run.last), high=max(Run.last))
        )
        signed_rows = Run.where(Run.signed == True)  # noqa: E712
        assert len(db.plan(signed_rows).fragments) <= len(db.plan(Run.where()).fragments)
    assert totals == [{'n': 37, 'on': sum_of(everything), 'low': False, 'high': True}]


def sum_of(rows: list[Run]) -> int:
    return len([r for r in rows if r.signed])


def test_a_bool_is_refused_where_an_int_is_asked_and_the_reverse(tmp_path: Path) -> None:
    class Mixed(Hyper, rotate='@daily'):
        flag: Col[bool]
        count: Col[int]

    with pytest.raises(TypeError, match='is INTEGER'):
        Mixed.where(Mixed.count == True)  # noqa: E712
    with pytest.raises(TypeError, match='is a bool'):
        Mixed.where(Mixed.flag == 1)
    with pytest.raises(TypeError, match='is a bool'):
        Mixed.where(Mixed.flag.isin([0, 1]))


def test_a_bool_filter_through_the_server(tmp_path: Path, clock: Clock) -> None:
    from litestar import Litestar
    from litestar.testing import TestClient
    from test_roles import ISSUER, ME
    from test_server import auth, headers, lines

    from hypersqlite.roles import Role, Roles, See
    from hypersqlite.server import router

    roles = Roles(reader=Role({Run: See()}), default='reader')
    with Store(tmp_path / 'site', Run, clock=clock, roles=roles) as db:
        clock.set(START + timedelta(hours=1))
        made = db.insert_many([Run(last=i % 2 == 0, signed=i % 3 == 0) for i in range(9)])
        clock.set(START + timedelta(days=1, hours=1))
        made += db.insert_many([Run(last=True, signed=i == 0) for i in range(3)])
        db.engine.site.seal_due('run')
        db.members.add(ISSUER, ME, 'reader')
        app = Litestar(route_handlers=[router(db, roles, auth=auth())])
        with TestClient(app) as client:
            for text, want in (('true', True), ('1', True), ('FALSE', False), ('0', False)):
                found = client.get('/run', params={'signed': text, 'size': 100}, headers=headers())
                assert found.status_code == 200, found.text
                rows = lines(found.content)
                expected = {str(r.id) for r in made if r.signed is want}
                assert {row['id'] for row in rows} == expected
                assert all(row['signed'] is want and type(row['last']) is bool for row in rows)
            refused = client.get('/run', params={'signed': 'yes'}, headers=headers())
            assert refused.status_code == 400
