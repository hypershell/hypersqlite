# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""Reading an offloaded chunk: its Parquet replica in the backup target, through DuckDB.

An offloaded chunk's rows are in one place, the target its tracking row's record names objects
in. The target's address is in index.db (`_backup`, key `offload`), with never a key beside it.

- **A directory target** is read by its files' paths, on the DuckDB connection every replica is
  read on. It needs no extension and no keys.
- **An S3 target** is read with DuckDB's `httpfs`, loaded from the operator's extension
  directory and never installed, and with the reader's keys: from the store's `credentials`, or
  `HYPERSQLITE_S3_ACCESS_KEY` and `HYPERSQLITE_S3_SECRET_KEY`. The keys live in a TEMP secret of
  one DuckDB instance that each site holds for this, and that runs only the library's SQL. An
  application's SQL runs in an instance of its own, after `shut`.

The server's certificate is always checked over https, against the file the address names or the
system's authorities, and requests go straight to the endpoint, as the backup client's do
(DuckDB would otherwise check no certificate, and follow `HTTP_PROXY`).

Everything that stops a read is an OffloadError that says what is missing: the extension, the
keys, or the target. No query answers without the chunk, and no key is in any message.
"""

from __future__ import annotations

import json
import logging
import math
import os
import sqlite3
import ssl
import threading
import uuid
from collections.abc import Iterable, Iterator, Sequence
from contextlib import closing, contextmanager
from dataclasses import asdict, dataclass
from functools import lru_cache
from pathlib import Path
from typing import TYPE_CHECKING, Any
from urllib.parse import urlsplit

import duckdb

from hypersqlite.catalog import COLLATE, Column, HyperInfo, db_uri, quote, table_columns
from hypersqlite.errors import NotExactError, OffloadError
from hypersqlite.ids import register_functions
from hypersqlite.predicate import Pred, duckdb_filter, key_range
from hypersqlite.replica import _literal, duckdb_connect

if TYPE_CHECKING:
    from hypersqlite.site import ChunkRef, Site

__all__ = [
    'Offloaded',
    'Remote',
    'RemoteRead',
    'as_sqlite',
    'exact',
    'address_of_site',
    'describe',
    'location',
    'names',
    'open_target',
    'shut',
    'ACCESS_KEY',
    'SECRET_KEY',
]

ACCESS_KEY = 'HYPERSQLITE_S3_ACCESS_KEY'
SECRET_KEY = 'HYPERSQLITE_S3_SECRET_KEY'
SECRET = '_hsq_target'  # the name of the TEMP secret
# DuckDB's errors that are the query's own. The library writes every statement that reads the
# target, so any other error there is the target's: out of reach, refused, gone or broken.
OWN = (duckdb.OutOfRangeException, duckdb.OutOfMemoryException, duckdb.InterruptException)
log = logging.getLogger('hypersqlite.remote')


@dataclass(frozen=True)
class Offloaded:
    """The record of an offloaded chunk (its tracking row's `offloaded`, as JSON): the backup
    that proved it, and the objects that hold its rows, each as a manifest gives it (key, size
    in the target, sha256 and length of the content)."""

    manifest: str  # the backup's name
    id: str  # and its manifest's id
    version: int  # the chunk's version the objects hold
    object: dict[str, Any]  # the chunk's own file, packed
    replica: dict[str, Any]  # its Parquet replica
    when: str

    def json(self) -> str:
        return json.dumps(asdict(self), sort_keys=True)

    @staticmethod
    @lru_cache(maxsize=4096)
    def parse(text: str) -> Offloaded:
        return Offloaded(**json.loads(text))

    @property
    def bytes(self) -> int:
        """What a read of the whole replica fetches."""
        return self.replica['size']


def _brief(error: Exception) -> str:
    """DuckDB's own words for an error, without the statement it quotes after them."""
    return str(error).partition('\n')[0].strip().rstrip('.')


# ---------------------------------------------------------------- the address


def address_of_site(site: Site) -> dict[str, Any] | None:
    """The address of the target that holds the site's offloaded chunks, once there is one."""
    row = site.index.execute('SELECT value FROM "_backup" WHERE key = \'offload\'').fetchone()
    return None if row is None else json.loads(row[0])


def describe(address: dict[str, Any]) -> str:
    """An address in words, for a message. It never held a key."""
    if address['kind'] == 'directory':
        return f'the directory {address["path"]}'
    prefix = f'/{address["prefix"]}' if address['prefix'] else ''
    return f's3://{address["bucket"]}{prefix} at {address["endpoint"]}'


def location(address: dict[str, Any], key: str) -> str:
    """What DuckDB reads an object by: a path, or an s3:// name."""
    if address['kind'] == 'directory':
        return str(Path(address['path'], *key.split('/')))
    prefix = f'{address["prefix"]}/' if address['prefix'] else ''
    return f's3://{address["bucket"]}/{prefix}{key}'


def names(chunks: Iterable[uuid.UUID], most: int = 5) -> str:
    """Chunk ids for a message: the first few, and how many more."""
    listed = [str(chunk) for chunk in chunks]
    more = f' and {len(listed) - most} more' if len(listed) > most else ''
    return ', '.join(listed[:most]) + more


# ---------------------------------------------------------------- DuckDB on an S3 target


def given_keys(site: Site) -> bool:
    """Whether a reader of this store was given keys of its own, right or wrong."""
    return site.credentials is not None or bool(
        os.environ.get(ACCESS_KEY) or os.environ.get(SECRET_KEY)
    )


def _keys(site: Site, address: dict[str, Any]) -> tuple[str, str]:
    """The reader's keys, asked for when a connection to the target is made."""
    where = describe(address)
    if site.credentials is not None:
        try:
            access, secret = site.credentials()
        except Exception as error:  # its message is the application's, and may hold a key
            raise OffloadError(
                f'no keys for {where}: the credentials given to the store raised '
                f'{type(error).__name__}'
            ) from None
    else:
        access, secret = os.environ.get(ACCESS_KEY, ''), os.environ.get(SECRET_KEY, '')
    if not access or not secret:
        raise OffloadError(
            f'no keys for {where}, which holds offloaded chunks: give the store credentials=, a '
            f'function that returns (access key, secret key), or set {ACCESS_KEY} and {SECRET_KEY}'
        )
    return access, secret


def _authorities(address: dict[str, Any]) -> str | None:
    """The file of certificate authorities to check the server against."""
    if address['ca_file']:
        return address['ca_file']
    found = ssl.get_default_verify_paths()
    usual = (
        '/etc/ssl/cert.pem',
        '/etc/ssl/certs/ca-certificates.crt',
        '/etc/pki/tls/certs/ca-bundle.crt',
    )
    for path in (found.cafile, found.openssl_cafile, *usual):
        if path and Path(path).exists():
            return path
    return None


def open_target(
    conn: duckdb.DuckDBPyConnection, address: dict[str, Any], keys: tuple[str, str]
) -> None:
    """Make a DuckDB connection's instance able to read an S3 target: `httpfs` loaded, its
    certificate checks on, and the keys in a TEMP secret scoped to the target."""
    try:
        conn.execute('LOAD httpfs')
    except duckdb.Error:
        folder = conn.execute("SELECT current_setting('extension_directory')").fetchone()[0]
        raise OffloadError(
            f'{describe(address)} holds offloaded chunks, and DuckDB has no httpfs extension to '
            f'read them with (extension directory: {folder or "none given"}). Nothing is ever '
            'installed on its own: run `db extensions DIR` on a host with network, and give the '
            'store that directory as extension_directory'
        ) from None
    endpoint = urlsplit(address['endpoint'])
    tls = endpoint.scheme == 'https'
    prefix = f'{address["prefix"]}/' if address['prefix'] else ''
    access, secret = keys
    try:  # GLOBAL: a plain SET holds for one connection, and every read is on a cursor of its own
        conn.execute("SET GLOBAL http_proxy = ''")
        if tls:
            conn.execute('SET GLOBAL enable_server_cert_verification = true')
            if (authorities := _authorities(address)) is not None:
                conn.execute(f'SET GLOBAL ca_cert_file = {_literal(authorities)}')
        conn.execute(
            f'CREATE OR REPLACE TEMPORARY SECRET {SECRET} (TYPE s3, KEY_ID {_literal(access)}, '
            f'SECRET {_literal(secret)}, REGION {_literal(address["region"])}, '
            f'ENDPOINT {_literal(endpoint.netloc)}, '
            f'URL_STYLE {_literal("vhost" if address["addressing"] == "virtual" else "path")}, '
            f'USE_SSL {str(tls).lower()}, SCOPE {_literal(f"s3://{address['bucket']}/{prefix}")})'
        )
    except duckdb.Error as error:  # DuckDB may quote the statement, and so the keys
        raise OffloadError(
            f'DuckDB would not take the settings for {describe(address)} ({type(error).__name__})'
        ) from None


def shut(conn: duckdb.DuckDBPyConnection, readable: Sequence[Path] = ()) -> None:
    """Close a DuckDB instance to everything outside it before an application's SQL runs there:
    the target's keys dropped, no file, network or extension reached (but for `readable`, files
    its views still read), and the configuration locked, so no statement undoes it."""
    conn.execute(f'DROP SECRET IF EXISTS {SECRET}')
    if readable:
        listed = ', '.join(_literal(path) for path in readable)
        conn.execute(f'SET allowed_paths = [{listed}]')
    conn.execute('SET enable_external_access = false')
    conn.execute('SET lock_configuration = true')


def away_error(table: str) -> OffloadError:
    """What a caller with a scope is told where offloaded chunks cannot be read."""
    return OffloadError(f'{table!r} has rows only in the backup target, and it could not be read')


class Remote:
    """A site's way to its offloaded chunks: the address, and for an S3 target the DuckDB
    instance that holds the keys (made at the first read, and made again when the address
    changed or a read failed, so new keys are asked for). It runs only the library's SQL."""

    def __init__(self, site: Site) -> None:
        self.site = site
        self._lock = threading.Lock()
        self._held: tuple[str, duckdb.DuckDBPyConnection] | None = None

    def address(self) -> dict[str, Any]:
        found = address_of_site(self.site)
        if found is None:
            raise OffloadError(
                f'{self.site.path} has offloaded chunks and records no target that holds them: '
                'record it with db.retarget(target)'
            )
        return found

    def connect(self, address: dict[str, Any] | None = None) -> duckdb.DuckDBPyConnection:
        """A cursor that can read the target; the caller closes it."""
        address = self.address() if address is None else address
        if address['kind'] == 'directory':
            return self.site._duckdb()
        named = json.dumps(address, sort_keys=True)
        with self._lock:
            if self._held is None or self._held[0] != named:
                self._drop()
                keys = _keys(self.site, address)
                conn = duckdb_connect(
                    self.site.extension_directory,
                    self.site._duck_temp,
                    threads=self.site.duckdb_threads,
                )
                try:
                    open_target(conn, address, keys)
                except BaseException:
                    conn.close()
                    raise
                self._held = named, conn
            return self._held[1].cursor()

    def prepare(self, conn: duckdb.DuckDBPyConnection, address: dict[str, Any]) -> None:
        """Make a session's own DuckDB instance able to read the target, for as long as it takes
        to copy what it wants: it is `shut` before any other SQL runs there. DuckDB lists the
        files it has read (`duckdb_external_file_cache()`), so it keeps none."""
        conn.execute('SET GLOBAL enable_external_file_cache = false')
        if address['kind'] == 's3':
            open_target(conn, address, _keys(self.site, address))

    def _drop(self) -> None:
        if self._held is not None:
            self._held[1].close()
            self._held = None

    def close(self) -> None:
        with self._lock:
            self._drop()

    @contextmanager
    def reading(
        self,
        table: str,
        chunks: Sequence[uuid.UUID],
        *,
        named: bool = True,
        address: dict[str, Any] | None = None,
    ) -> Iterator[None]:
        """Around a read of offloaded chunks: what stops it is an OffloadError naming the chunks
        and the target. `named=False` (a store with a scope on the table) says neither which
        chunks nor which objects, and nothing of the target: a caller learns nothing of rows
        outside its scope, and the log `hypersqlite.remote` has the reason."""
        try:
            yield
        except OffloadError as error:  # no keys, or no httpfs: it says so
            if named:
                raise
            log.warning('%s: %s', table, error)
            raise away_error(table) from None
        except OWN:
            raise
        except duckdb.Error as error:
            self.close()  # the next read asks for the keys again
            if not named:
                log.warning('%s: offloaded chunks not read: %s', table, _brief(error))
                raise away_error(table) from None
            where = describe(self.address() if address is None else address)
            raise OffloadError(
                f'{table!r}: offloaded chunk{"s" if len(chunks) != 1 else ""} {names(chunks)} '
                f'could not be read from {where}: {_brief(error)}. Nothing is answered without '
                f'{"them" if len(chunks) != 1 else "it"}'
            ) from None

    def holding(
        self,
        info: HyperInfo,
        refs: Sequence[ChunkRef],
        keys: Sequence[bytes],
        *,
        also: str = 'TRUE',
        named: bool = True,
    ) -> list[uuid.UUID]:
        """Of these offloaded chunks, those that hold a row with one of the keys (and `also`, a
        scope's filter): a request to the target, made only for the chunks whose recorded range
        holds a key."""
        found = []
        for ref in refs:
            low, high = ref.key_min, ref.key_max
            if low is None or high is None or not any(low <= key <= high for key in keys):
                continue
            listed = ', '.join(f"'{uuid.UUID(bytes=key)}'::UUID" for key in keys)
            where = f'{quote(info.key)} IN ({listed}) AND ({also})'
            if RemoteRead(self, info, [ref], [quote(info.key)], where, named=named).any():
                found.append(ref.id)
        return found


# ---------------------------------------------------------------- one read


def as_sqlite(value: Any) -> Any:
    """A DuckDB value as SQLite returns it for the same column: UUIDs as their 16 bytes, NaN
    as NULL."""
    if isinstance(value, uuid.UUID):
        return value.bytes
    if isinstance(value, float) and math.isnan(value):
        return None
    return value


def exact(
    info: HyperInfo, pred: Pred | None, chunks: Sequence[uuid.UUID], *, named: bool = True
) -> str:
    """A predicate as an exact DuckDB filter on offloaded chunks' replicas. Where there is none,
    SQLite alone could read them, and it has no file: NotExactError names them and the call that
    brings them back (`named=False`: only that there are some)."""
    try:
        return duckdb_filter(
            pred,
            key=info.key,
            types={column.name: column.type for column in table_columns(info.ddl[0])},
            collated=bool(COLLATE.search(info.ddl[0])),
        )
    except NotExactError as error:
        why = str(error).partition('; read these rows')[0]
        if not named:
            raise NotExactError(
                f'{why}; {info.name!r} has rows only in the backup target, which DuckDB reads'
            ) from None
        raise NotExactError(
            f'{why}, and offloaded chunk{"s" if len(chunks) != 1 else ""} {names(chunks)} of '
            f'{info.name!r} can be read by DuckDB alone: bring them back with '
            f'restore_chunk({info.name!r}, chunk), or change the condition'
        ) from None


WINDOW_ROWS = 65_536  # the fewest rows a first window of a read in key order expects to hold


@dataclass
class RemoteRead:
    """One statement on offloaded chunks' replicas: `columns` (DuckDB SQL over `t`), a filter,
    and what follows it. Plain data until it runs, in any thread; it writes nothing here.

    `walk` is a read in key order with a limit: (descending, limit). DuckDB's top-N reads every
    row group's keys, so the read goes in windows of the chunk's recorded key range, bounded
    on both sides, from the end the rows are wanted from: the row groups outside it are skipped.
    A window that gives too few rows is followed by one four times as wide.
    """

    remote: Remote
    info: HyperInfo
    refs: Sequence[ChunkRef]
    columns: Sequence[str]
    where: str = 'TRUE'
    tail: str = ''  # GROUP BY, ORDER BY, LIMIT
    walk: tuple[bool, int] | None = None
    pred: Pred | None = None  # what `where` renders, for the keys it confines the walk to
    named: bool = True
    # A join to an ordinary table: (columns to fetch, SQLite SQL to run on them), with the rows
    # in a table of their own in memory and index.db attached beside it as `idx`.
    join: tuple[Sequence[Column], str, Sequence[Any]] | None = None

    @property
    def chunks(self) -> list[uuid.UUID]:
        return [ref.id for ref in self.refs]

    @property
    def bytes(self) -> int:
        """What reading these replicas whole would fetch."""
        return sum(ref.offloaded.bytes for ref in self.refs if ref.offloaded is not None)

    def rows(self) -> list[tuple[Any, ...]]:
        """The rows, with values as SQLite would return them."""
        if self.join is not None:
            return self._joined(*self.join)
        with self._source() as (conn, source):
            if self.walk is not None:
                found = self._walked(conn, source, *self.walk)
            else:
                found = conn.execute(self._sql(source, self.columns, self.where)).fetchall()
        return [tuple(as_sqlite(value) for value in row) for row in found]

    def any(self) -> bool:
        """Whether any row passes the filter."""
        with self._source() as (conn, source):
            sql = f'SELECT 1 FROM {source} AS t WHERE {self.where} LIMIT 1'
            return conn.execute(sql).fetchone() is not None

    def touch(self) -> None:
        """Ask the target for the replicas' footers, and nothing else: whether they can be read."""
        with self._source() as (conn, source):
            conn.execute(f'SELECT 1 FROM {source} LIMIT 1').fetchone()

    def _sql(self, source: str, columns: Sequence[str], where: str, tail: str | None = None) -> str:
        return (
            f'SELECT {", ".join(columns)} FROM (SELECT * FROM {source} WHERE {where}) AS t'
            f'{self.tail if tail is None else tail}'
        )

    @contextmanager
    def _source(self) -> Iterator[tuple[duckdb.DuckDBPyConnection, str]]:
        address = self.remote.address()
        listed = ', '.join(
            _literal(location(address, ref.offloaded.replica['key']))
            for ref in self.refs
            if ref.offloaded is not None
        )
        with (
            self.remote.reading(self.info.name, self.chunks, named=self.named, address=address),
            closing(self.remote.connect(address)) as conn,
        ):
            yield conn, f'read_parquet([{listed}], union_by_name = true, hive_partitioning = false)'

    def _walked(
        self, conn: duckdb.DuckDBPyConnection, source: str, down: bool, limit: int
    ) -> list[tuple[Any, ...]]:
        (ref,) = self.refs
        low, high = ref.key_min, ref.key_max
        if low is None or high is None or limit <= 0:
            return []
        asked = key_range(self.pred, self.info.key) or (None, None)
        bottom = int.from_bytes(max(low, asked[0]) if asked[0] is not None else low)
        top = int.from_bytes(min(high, asked[1]) if asked[1] is not None else high)
        whole = int.from_bytes(high) - int.from_bytes(low) + 1
        share = min(1.0, max(WINDOW_ROWS, 4 * limit) / max(ref.rows or 1, 1))
        width = max(1, int(whole * share)) if share < 1.0 else whole
        key = quote(self.info.key)
        out: list[tuple[Any, ...]] = []
        while bottom <= top and len(out) < limit:
            if down:
                first, last = max(bottom, top - width + 1), top
                top = first - 1
            else:
                first, last = bottom, min(top, bottom + width - 1)
                bottom = last + 1
            window = (
                f"{key} >= '{uuid.UUID(int=first)}'::UUID AND "
                f"{key} <= '{uuid.UUID(int=last)}'::UUID AND ({self.where})"
            )
            out += conn.execute(self._sql(source, self.columns, window)).fetchall()
            width *= 4
        return out[:limit]

    def _joined(
        self, columns: Sequence[Column], sql: str, params: Sequence[Any]
    ) -> list[tuple[Any, ...]]:
        with self._source() as (duck, source):
            listed = [f't.{quote(column.name)}' for column in columns]
            rows = [
                tuple(as_sqlite(value) for value in row)
                for row in duck.execute(self._sql(source, listed, self.where, '')).fetchall()
            ]
        index = self.remote.site.path / 'index.db'
        with closing(sqlite3.connect('file::memory:', uri=True, isolation_level=None)) as conn:
            register_functions(conn)
            made = ', '.join(f'{quote(column.name)} {column.type}' for column in columns)
            conn.execute(f'CREATE TABLE {quote(self.info.name)} ({made})')
            conn.execute('ATTACH DATABASE ? AS idx', (db_uri(index, 'ro'),))
            marks = ', '.join('?' * len(columns))
            conn.execute('BEGIN')
            conn.executemany(f'INSERT INTO main.{quote(self.info.name)} VALUES ({marks})', rows)
            conn.execute('COMMIT')
            return conn.execute(sql, params).fetchall()
