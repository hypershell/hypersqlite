# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""UUIDv7 keys: minting, time floors, conversions, and the SQL ts() function."""

from __future__ import annotations

import secrets
import sqlite3
import threading
import uuid
from collections.abc import Callable
from datetime import UTC, datetime, timedelta

__all__ = [
    'new_id',
    'id_after',
    'id_step',
    'IdMinter',
    'KeyRun',
    'id_floor',
    'id_time',
    'as_blob',
    'as_uuid',
    'register_functions',
    'format_time',
    'parse_time',
]

EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
MILLISECOND = timedelta(milliseconds=1)
VERSION_BITS = 0x7 << 76
VARIANT_BITS = 0b10 << 62

type IdLike = uuid.UUID | bytes | str


def new_id(when: datetime | None = None) -> uuid.UUID:
    """A fresh UUIDv7: stdlib uuid7(), or at a given time with random low bits."""
    if when is None:
        return uuid.uuid7()
    random = secrets.randbits(74)  # 12 bits of rand_a, 62 of rand_b
    return uuid.UUID(int=id_floor(when).int | (random >> 62) << 64 | (random & ((1 << 62) - 1)))


RANDOM_BITS = 74  # rand_a (12) and rand_b (62)
RAND_B = (1 << 62) - 1


def _split(value: uuid.UUID) -> tuple[int, int]:
    """A UUIDv7's milliseconds and its 74 random bits."""
    number = value.int
    return number >> 80, ((number >> 64) & 0xFFF) << 62 | (number & RAND_B)


def _join(millis: int, random: int) -> uuid.UUID:
    return uuid.UUID(
        int=(millis << 80) | VERSION_BITS | (random >> 62) << 64 | VARIANT_BITS | (random & RAND_B)
    )


def id_after(value: IdLike) -> uuid.UUID:
    """The next UUIDv7 after a value: its random bits plus one, carrying into the time."""
    millis, random = _split(as_uuid(value))
    random += 1
    if random >> RANDOM_BITS:
        millis, random = millis + 1, 0
    return _join(millis, random)


STEP_BITS = 48  # the unknown bits between an id the minter steps and the one before it


def id_step(value: IdLike) -> uuid.UUID:
    """A UUIDv7 after a value by a random step of 1 to 2**STEP_BITS, carrying into the time.

    Neighbours minted in one millisecond are then STEP_BITS unknown bits apart: a caller holding
    one id cannot name the id minted before or after it. `id_after` gives the very next id.
    """
    millis, random = _split(as_uuid(value))
    random += 1 + secrets.randbits(STEP_BITS)
    if random >> RANDOM_BITS:
        millis, random = millis + 1, random & ((1 << RANDOM_BITS) - 1)
    return _join(millis, random)


class IdMinter:
    """UUIDv7 keys at a clock, increasing across calls within a millisecond (thread-safe).

    Two ids minted in the same millisecond of the clock come out in order, as stdlib uuid7()
    does: a fresh draw not above the last id is replaced by one a random step above it
    (`id_step`), never the very next id. A clock that moves back (an injected clock in a test)
    is followed, not overridden. The clock is read under the lock, so a draw is never compared
    with an id minted after it.
    """

    def __init__(self, clock: Callable[[], datetime]) -> None:
        self.clock = clock
        self._last: uuid.UUID | None = None
        self._millis: int | None = None  # the clock's millisecond at the last id
        self._lock = threading.Lock()

    def __call__(self) -> uuid.UUID:
        with self._lock:
            fresh = new_id(self.clock())
            millis = _split(fresh)[0]
            last = self._last
            # the clock has not moved back: the last id may have carried past its millisecond
            if (
                last is not None
                and self._millis is not None
                and millis >= self._millis
                and fresh.int <= last.int
            ):
                fresh = id_step(last)
            self._last, self._millis = fresh, millis
        return fresh


class KeyRun:
    """UUIDv7 keys for one write transaction: each above the last, the first above a floor.

    The floor is the newest key the chunk holds (or, for an empty chunk, the newest its
    predecessor held), read under the chunk's write lock. A key is a fresh draw at the clock
    unless that is not above the last key, when it is a random step above it (`id_step`): a
    clock behind the newest key is overridden, never followed. Not thread-safe: a transaction
    belongs to one connection, and a connection to one thread at a time.
    """

    __slots__ = ('_clock', 'last')

    def __init__(self, clock: Callable[[], datetime], floor: IdLike | None) -> None:
        self._clock = clock
        self.last: uuid.UUID | None = None if floor is None else as_uuid(floor)

    def __call__(self) -> uuid.UUID:
        fresh = new_id(self._clock())
        last = self.last
        if last is not None and fresh.int <= last.int:
            fresh = id_step(last)
        self.last = fresh
        return fresh


def _aware(when: datetime) -> datetime:
    """Treat a naive datetime as UTC."""
    return when.replace(tzinfo=UTC) if when.tzinfo is None else when.astimezone(UTC)


def id_floor(when: datetime) -> uuid.UUID:
    """The smallest UUIDv7 at a time (Unix milliseconds; all random bits zero)."""
    millis = (_aware(when) - EPOCH) // MILLISECOND
    if not 0 <= millis < 1 << 48:
        raise ValueError(f'time out of range for a UUIDv7: {when!r}')
    return uuid.UUID(int=(millis << 80) | VERSION_BITS | VARIANT_BITS)


def id_time(value: IdLike) -> datetime:
    """The time in a UUIDv7, aware UTC, to the millisecond."""
    return EPOCH + (as_uuid(value).int >> 80) * MILLISECOND


def as_uuid(value: IdLike) -> uuid.UUID:
    """A UUID from a UUID, 16 bytes, or text."""
    if isinstance(value, uuid.UUID):
        return value
    if isinstance(value, bytes | bytearray | memoryview):
        data = bytes(value)
        if len(data) != 16:
            raise ValueError(f'expected 16 bytes for a UUID, not {len(data)}')
        return uuid.UUID(bytes=data)
    if isinstance(value, str):
        return uuid.UUID(value)
    raise TypeError(f'expected a UUID, 16 bytes, or text, not {type(value).__name__}')


def as_blob(value: IdLike) -> bytes:
    """The 16 bytes of a UUID given as a UUID, 16 bytes, or text."""
    return as_uuid(value).bytes


def datetime_text(value: datetime) -> str:
    """A datetime column's stored text: ISO 8601, in UTC when the value is aware, so the text
    orders as the instants do. Rows and the values conditions bind both go through here."""
    return (value.astimezone(UTC) if value.tzinfo is not None else value).isoformat()


def format_time(when: datetime) -> str:
    """ISO-8601 UTC text with milliseconds and Z (sorts as text in time order)."""
    when = _aware(when)
    return when.strftime('%Y-%m-%dT%H:%M:%S.') + f'{when.microsecond // 1000:03d}Z'


def parse_time(text: str) -> datetime:
    """Read text written by format_time (or any ISO-8601 time) as aware UTC."""
    return _aware(datetime.fromisoformat(text))


def _ts(value: bytes | None) -> str | None:
    """SQL ts(id): the time in a UUIDv7 key as text."""
    if value is None:
        return None
    return format_time(id_time(value))


def register_functions(conn: sqlite3.Connection) -> None:
    """Register the SQL function ts(id) on a connection."""
    conn.create_function('ts', 1, _ts, deterministic=True)
