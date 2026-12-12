# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""Tests for UUIDv7 helpers."""

import uuid
from datetime import UTC, datetime, timedelta, timezone

import pytest
from conftest import connect
from hypothesis import given
from hypothesis import strategies as st

from hypersqlite.ids import (
    as_blob,
    as_uuid,
    format_time,
    id_floor,
    id_time,
    new_id,
    register_functions,
)

times = st.datetimes(
    min_value=datetime(1970, 1, 1), max_value=datetime(2999, 12, 31), timezones=st.just(UTC)
)


def test_new_id_is_version_7() -> None:
    value = new_id()
    assert value.version == 7
    assert value.variant == uuid.RFC_4122


def test_floor_layout() -> None:
    when = datetime(2026, 1, 1, tzinfo=UTC)
    floor = id_floor(when)
    millis = int(when.timestamp()) * 1000
    assert floor.int >> 80 == millis
    assert floor.version == 7
    assert floor.variant == uuid.RFC_4122
    assert floor.int & ((1 << 76) - 1) & ~(0b11 << 62) == 0  # all other bits zero


def test_floor_naive_is_utc() -> None:
    naive = datetime(2026, 3, 4, 5, 6, 7, 890000)
    assert id_floor(naive) == id_floor(naive.replace(tzinfo=UTC))
    eastern = timezone(timedelta(hours=-5))
    assert id_floor(datetime(2026, 3, 4, 0, 6, 7, 890000, tzinfo=eastern)) == id_floor(naive)


def test_floor_out_of_range() -> None:
    with pytest.raises(ValueError):
        id_floor(datetime(1969, 12, 31, tzinfo=UTC))


@given(times)
def test_floor_round_trip(when: datetime) -> None:
    truncated = when.replace(microsecond=when.microsecond // 1000 * 1000)
    assert id_time(id_floor(when)) == truncated
    assert id_time(id_floor(when)).tzinfo is UTC


@given(times, times)
def test_floor_ordering(first: datetime, second: datetime) -> None:
    a, b = id_floor(first), id_floor(second)
    if first < second:
        assert a <= b
        assert a.bytes <= b.bytes  # BLOB order is time order


def test_new_id_after_floor() -> None:
    before = datetime.now(UTC) - timedelta(milliseconds=1)
    value = new_id()
    assert id_floor(before) <= value
    assert abs(id_time(value) - datetime.now(UTC)) < timedelta(seconds=5)


def test_conversions() -> None:
    value = new_id()
    for form in (value, value.bytes, str(value), str(value).upper()):
        assert as_uuid(form) == value
        assert as_blob(form) == value.bytes
    with pytest.raises(ValueError):
        as_uuid(b'short')
    with pytest.raises(TypeError):
        as_uuid(12)  # type: ignore[arg-type]


def test_ts_function() -> None:
    conn = connect(':memory:')
    register_functions(conn)
    when = datetime(2026, 7, 4, 12, 30, 15, 123456, tzinfo=UTC)
    text = conn.execute('SELECT ts(?)', (id_floor(when).bytes,)).fetchone()[0]
    assert text == '2026-07-04T12:30:15.123Z'
    assert text == format_time(when)
    assert conn.execute('SELECT ts(NULL)').fetchone()[0] is None
