# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""Shared by the tests of offloaded chunks: targets, and a store with its chunks dropped."""

from __future__ import annotations

import os
import uuid
from collections.abc import Callable
from pathlib import Path
from typing import Any

import duckdb
import pytest

from hypersqlite import Store
from hypersqlite.backup import S3, Directory
from hypersqlite.offload import OffloadReport
from hypersqlite.remote import ACCESS_KEY, SECRET_KEY

ENDPOINT = os.environ.get('HYPERSQLITE_S3_ENDPOINT', '')
KEYS = os.environ.get(ACCESS_KEY, ''), os.environ.get(SECRET_KEY, '')


def has_httpfs() -> bool:
    folder = os.environ.get('HYPERSQLITE_DUCKDB_EXTENSIONS')
    if not folder:
        return False
    with duckdb.connect(config={'extension_directory': folder}) as conn:
        try:
            conn.execute('LOAD httpfs')
        except duckdb.Error:
            return False
    return True


real_server = pytest.mark.skipif(
    not ENDPOINT or not has_httpfs(),
    reason='no S3-compatible server given (HYPERSQLITE_S3_ENDPOINT), or no httpfs extension',
)
TARGETS = ['directory', pytest.param('s3', marks=real_server)]


def s3(prefix: str | None = None, **options: Any) -> S3:
    given = {
        'endpoint': ENDPOINT,
        'region': os.environ.get('HYPERSQLITE_S3_REGION', 'us-east-1'),
        'access_key': KEYS[0],
        'secret_key': KEYS[1],
        **options,
    }
    return S3(
        os.environ.get('HYPERSQLITE_S3_BUCKET', 'hypersqlite-tests'),
        prefix=prefix or f'test-{uuid.uuid4().hex[:12]}',
        **given,
    )


def make_target(kind: str, folder: Path) -> Directory | S3:
    return s3() if kind == 's3' else Directory(folder / 'target')


def policies(db: Store, keep: str = '0 chunks') -> list[str]:
    """Let every sealed chunk go (or all but the newest); returns the hyper tables."""
    tables = [name for name in db.engine.tables() if not name.startswith('_')]
    hyper = [name for name in tables if db.engine.table(name).is_hyper]
    for name in hyper:
        db.engine.table(name).set_policy(columnar_after='1s', offload_after=keep)
    return hyper


def drop_all(
    db: Store,
    target: Any,
    advance: Callable[..., Any],
    *,
    keep: str = '0 chunks',
    gc: bool = True,
) -> OffloadReport:
    """Back a store up and offload every sealed chunk (but the newest that `keep` says), the
    stubs in place when `gc`."""
    policies(db, keep)
    advance(seconds=5)
    db.maintain()
    assert db.backup(target) is not None
    report = db.offload(target)
    assert report is not None and report.offloaded and not report.skipped, report
    if gc:
        advance(days=2)
        db.engine.gc()
        assert all(found.ok and not found.unswapped for found in db.engine.check().values())
    return report


def every(folder: Path) -> bytes:
    """Every byte of every file under a folder, for a search."""
    return b'\n'.join(path.read_bytes() for path in sorted(folder.rglob('*')) if path.is_file())
