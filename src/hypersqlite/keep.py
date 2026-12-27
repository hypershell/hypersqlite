# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""`offload_after`: which sealed chunks a table keeps on disk, and which `offload` may take.

    offload_after='90d'          # chunks whose newest row is 90 days old
    offload_after='24 chunks'    # every sealed chunk but the 24 newest, by newest row

It is kept in index.db, and in every chunk's registration, as text: seconds, or `N chunks`.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import timedelta
from typing import Any

from cmdkit.types import TimeDelta

__all__ = ['Keep']

_COUNT = re.compile(r'(\d+)\s*chunks?')


@dataclass(frozen=True)
class Keep:
    """A parsed `offload_after`: an age in seconds, or a count of chunks."""

    seconds: float | None = None
    chunks: int | None = None

    @classmethod
    def parse(cls, value: Any) -> Keep:
        if isinstance(value, str):
            if (found := _COUNT.fullmatch(value.strip())) is not None:
                return cls(chunks=int(found.group(1)))
            try:
                return cls(seconds=float(value))  # as it is recorded
            except ValueError:
                pass
        if isinstance(value, bool) or not isinstance(value, str | int | float | timedelta):
            raise ValueError(f'offload_after is an age or "N chunks", not {value!r}')
        return cls(seconds=TimeDelta(value).total_seconds())

    def text(self) -> str:
        return f'{self.chunks} chunks' if self.chunks is not None else repr(float(self.seconds))  # type: ignore[arg-type]

    def __str__(self) -> str:
        if self.chunks is not None:
            return f'all but the newest {self.chunks} chunks'
        return f'after {timedelta(seconds=self.seconds or 0)}'

    @classmethod
    def checked(cls, value: Any, columnar_after: float | None, table: str) -> str | None:
        """The text to record, refused where a chunk could never be offloaded by it: only a
        chunk with a replica is, and `columnar_after` is what builds them."""
        if value is None:
            return None
        keep = cls.parse(value)
        if columnar_after is None:
            raise ValueError(
                f'{table!r}: offload_after needs columnar_after: an offloaded chunk is read from '
                'its Parquet replica, which columnar_after builds'
            )
        if keep.seconds is not None and keep.seconds <= columnar_after:
            raise ValueError(
                f'{table!r}: offload_after ({timedelta(seconds=keep.seconds)}) must be longer than '
                f'columnar_after ({timedelta(seconds=columnar_after)})'
            )
        return keep.text()
