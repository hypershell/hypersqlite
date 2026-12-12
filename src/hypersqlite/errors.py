# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""Exceptions."""

__all__ = ['HyperError', 'NotExactError', 'LeaseHeldError']


class HyperError(Exception):
    """Base for errors raised by this library."""


class NotExactError(HyperError):
    """A predicate has a part DuckDB would not evaluate exactly as SQLite does."""


class LeaseHeldError(HyperError):
    """Another process holds the maintenance lease."""
