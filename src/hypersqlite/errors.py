# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""Exceptions."""

__all__ = ['HyperError', 'ArchivedChunkError']


class HyperError(Exception):
    """Base for errors raised by this library."""


class ArchivedChunkError(HyperError):
    """A write was aimed at an archived (Parquet) chunk, which is read-only."""
