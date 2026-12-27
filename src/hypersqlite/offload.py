# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""Offload: sealed chunks whose rows are only in the backup target, and the way back.

    db.backup(target)                       # as ever: the target holds every chunk
    db.offload(target)                      # chunks past `offload_after` keep their rows there
    db.restore_chunk('task', chunk_id)      # one chunk's file again
    db.retarget(target)                     # the operator moved the objects: record where

From a chunk's drop on, the target holds the **only** copy of its rows. A drop therefore takes
nothing on trust. `offload` drops a chunk only when all of this holds, and says why not otherwise:

1. The chunk is sealed and clean, older than its table's `offload_after`, and has a replica at
   its version; every map of the table holds its values.
2. The site's own last backup is in the target, and its manifest names the chunk's file and its
   replica at that version.
3. Both objects are in the target at the manifest's sizes.
4. Both are downloaded, whole, and have the manifest's checksums: what the target gives back is
   what was put there. The size alone would not say so, and nothing else will hold these rows.
5. They hold this chunk: the object is the file here, byte for byte or row for row, and the
   replica has exactly its rows.
6. DuckDB reads that replica in the target, as a query will: its footer, whose row count and
   record of the chunk must be right, and a row.

Then one index.db transaction makes the chunk offloaded, if it is still sealed, clean and at that
version: from its commit, reads go to the target and writes are refused. The file stays for the
table's grace, for reads already planned, and `gc` then puts a stub in its place (hypersqlite.stub).
A process that dies anywhere in this leaves each chunk either local or offloaded, and readable.

Each call here runs under the site's backup lease, and answers None while another holds it.
"""

from __future__ import annotations

import json
import os
import shutil
import sqlite3
import uuid
from collections.abc import Iterable, Iterator
from compression import zstd
from contextlib import closing
from dataclasses import dataclass, field
from datetime import timedelta
from pathlib import Path
from typing import TYPE_CHECKING, Any

import duckdb

from hypersqlite.backup import (
    LEASE,
    LEASE_TTL,
    BackupError,
    Directory,
    Target,
    _digest,
    _Heartbeat,
    _Object,
    _parent,
    _read_manifest,
    _remove_database,
    _unpack,
    address_of,
    alone,
    as_target,
    copy_database,
    same_place,
)
from hypersqlite.catalog import (
    OFFLOADED,
    HyperInfo,
    bound_columns,
    immediate,
    quote,
    raise_stamp,
    read_stamp,
    table_columns,
)
from hypersqlite.catalog import guard_offloaded as guard
from hypersqlite.chunk import (
    chunk_path,
    chunk_uri,
    compute_bounds,
    replica_path,
    sync_folder,
    trigger_ddl,
)
from hypersqlite.errors import HyperError, OffloadError
from hypersqlite.ids import as_uuid, format_time, id_floor
from hypersqlite.keep import Keep
from hypersqlite.maps import maps_of
from hypersqlite.remote import (
    Offloaded,
    _brief,
    _keys,
    address_of_site,
    as_sqlite,
    describe,
    given_keys,
    location,
    names,
    open_target,
)
from hypersqlite.replica import _literal, duckdb_connect
from hypersqlite.s3 import S3
from hypersqlite.stub import is_marker, is_stub, replace_file

if TYPE_CHECKING:
    from hypersqlite.site import Site

__all__ = [
    'OffloadReport',
    'RetargetReport',
    'Skipped',
    'offload',
    'restore_chunk',
    'retarget',
    'target_of',
]


@dataclass(frozen=True)
class Skipped:
    """A chunk past its table's `offload_after` that `offload` left where it is, and why."""

    table: str
    chunk: uuid.UUID
    why: str


@dataclass
class OffloadReport:
    """What one `offload` did."""

    backup: str  # the backup whose manifest vouched for the chunks
    offloaded: list[tuple[str, uuid.UUID]] = field(default_factory=list)
    skipped: list[Skipped] = field(default_factory=list)
    queued: int = 0  # chunks offloaded before whose file nothing waited to replace
    bytes: int = 0  # on disk here, freed once gc puts the stubs in place


@dataclass
class RetargetReport:
    """What `retarget` found at the new address, and recorded."""

    target: str  # the address, in words
    chunks: int = 0  # offloaded chunks, each with its objects there
    full: bool = False  # whether every object was read, and not only listed at its size
    backup: bool = False  # whether the site's last backup is there too


def target_of(site: Site, address: dict[str, Any]) -> Target:
    """The target at a recorded address, with the reader's keys: enough to get objects."""
    if address['kind'] == 'directory':
        return Directory(address['path'])
    access, secret = _keys(site, address)
    where = {key: value for key, value in address.items() if key not in ('kind', 'bucket')}
    return S3(address['bucket'], access_key=access, secret_key=secret, **where)


def _address(target: Target) -> dict[str, Any]:
    try:
        address = address_of(target)
    except ValueError as error:
        raise OffloadError(f'{target!r} cannot hold offloaded chunks: {error}') from None
    if address is None:
        raise OffloadError(
            f'{type(target).__name__} cannot hold offloaded chunks: DuckDB reads them from a '
            'directory or an S3-compatible store'
        )
    return address


def _offloaded(site: Site) -> dict[str, dict[uuid.UUID, Offloaded]]:
    """Every offloaded chunk's record, by table."""
    found = {}
    for table in site.hyper_tables():
        rows = site.index.execute(
            f'SELECT id, offloaded FROM {quote(table)} WHERE offloaded IS NOT NULL ORDER BY id'
        ).fetchall()
        if rows:
            found[table] = {as_uuid(row[0]): Offloaded.parse(row[1]) for row in rows}
    return found


def _rows(conn: sqlite3.Connection, info: HyperInfo) -> Iterator[tuple[Any, ...]]:
    """A chunk's rows by key, from an SQLite file."""
    listed = ', '.join(quote(column.name) for column in table_columns(info.ddl[0]))
    yield from conn.execute(f'SELECT {listed} FROM {quote(info.name)} ORDER BY {quote(info.key)}')


def _replica_rows(
    duck: duckdb.DuckDBPyConnection, where: str, info: HyperInfo
) -> Iterator[tuple[Any, ...]]:
    """A replica's rows by key, with values as SQLite returns them."""
    listed = ', '.join(quote(column.name) for column in table_columns(info.ddl[0]))
    found = duck.execute(f'SELECT {listed} FROM {_parquet(where)} ORDER BY {quote(info.key)}')
    while batch := found.fetchmany(10_000):
        for row in batch:
            yield tuple(as_sqlite(value) for value in row)


def _parquet(where: str) -> str:
    return f'read_parquet({_literal(where)}, hive_partitioning = false)'


def _same(one: Iterable[tuple[Any, ...]], other: Iterable[tuple[Any, ...]]) -> bool:
    try:
        return all(a == b for a, b in zip(one, other, strict=True))
    except ValueError:  # one has more rows
        return False


class _Damaged(OffloadError):
    """An object in the target is not what was stored there."""


class _Work:
    """One call's work on a site, under its backup lease: a target, a private folder, and a
    DuckDB connection that reads the target as a query does."""

    def __init__(self, site: Site, target: Target, address: dict[str, Any], beat: _Heartbeat):
        self.site, self.target, self.address, self.beat = site, target, address, beat
        self.staging = site.path / f'.offload-{uuid.uuid4().hex[:12]}'
        self._duck: duckdb.DuckDBPyConnection | None = None

    def __enter__(self) -> _Work:
        for left in self.site.path.glob('.offload-*'):  # a run that died; this one has the lease
            shutil.rmtree(left, ignore_errors=True)
        self.staging.mkdir()
        return self

    def __exit__(self, *exc: object) -> None:
        if self._duck is not None:
            self._duck.close()
        shutil.rmtree(self.staging, ignore_errors=True)

    def renew(self) -> None:
        if self.beat.lost.is_set() or not self.site.renew(LEASE, ttl=LEASE_TTL):
            raise OffloadError('another process took over the backup lease; this run stopped')

    def duck(self) -> duckdb.DuckDBPyConnection:
        """DuckDB able to read the target, with the keys a reader of this store has; a call
        given a target and no reader's keys reads with the target's own."""
        if self._duck is None:
            conn = duckdb_connect(
                self.site.extension_directory,
                self.site._duck_temp,
                threads=self.site.duckdb_threads,
            )
            try:
                if self.address['kind'] == 's3':
                    if given_keys(self.site) or not isinstance(self.target, S3):
                        keys = _keys(self.site, self.address)
                    else:
                        keys = self.target.keys()
                    open_target(conn, self.address, keys)
            except BaseException:
                conn.close()
                raise
            self._duck = conn
        return self._duck

    def sizes(self, table: str) -> dict[str, int]:
        """Every object of a table's chunks in the target, with its size: one listing."""
        try:
            return dict(self.target.list(f'chunks/{table}/'))
        except OSError as error:
            raise OffloadError(f'{describe(self.address)} could not be listed: {error}') from None

    def fetch(self, item: _Object, into: Path) -> None:
        """An object's content, checked against its record's size and checksum."""
        got = into.with_name(f'{into.name}.got')
        try:
            try:
                self.target.get(item.key, got)
            except OSError as error:
                raise OffloadError(
                    f'{item.key} could not be read from {describe(self.address)}: {error}'
                ) from None
            try:
                found = _unpack(got, into, item.packed)
            except zstd.ZstdError:
                found = '', -1
            if found != (item.sha256, item.bytes):
                raise _Damaged(
                    f'{item.key} in {describe(self.address)} is not what was stored there: its '
                    'content does not match its checksum'
                )
        finally:
            got.unlink(missing_ok=True)

    def footer(self, info: HyperInfo, chunk: uuid.UUID, version: int, key: str) -> int | str:
        """Read a replica in the target as a query will: its row count, or what is wrong."""
        where = _literal(location(self.address, key))
        listed = ', '.join(quote(column.name) for column in table_columns(info.ddl[0]))
        try:
            with closing(self.duck().cursor()) as duck:
                (rows,) = duck.execute(
                    f'SELECT num_rows FROM parquet_file_metadata({where})'
                ).fetchone() or (0,)
                meta = {
                    bytes(name).decode(): bytes(value).decode()
                    for name, value in duck.execute(
                        f'SELECT key, value FROM parquet_kv_metadata({where})'
                    ).fetchall()
                }
                read = duck.execute(
                    f'SELECT {listed} FROM {_parquet(location(self.address, key))} LIMIT 1'
                ).fetchall()
        except duckdb.IOException as error:  # out of reach, or refused: true of every chunk
            raise OffloadError(
                f'DuckDB could not read {key} from {describe(self.address)}: '
                f'{_brief(error)}. Nothing more was offloaded'
            ) from None
        except duckdb.Error as error:
            return f'DuckDB cannot read its replica in the target ({type(error).__name__})'
        if meta.get('table') != info.name or meta.get('chunk') != str(chunk):
            return 'the replica in the target says it is of another chunk'
        if meta.get('version') != str(version):
            return f'the replica in the target says it is of version {meta.get("version")}'
        if rows and not read:
            return 'DuckDB reads no row of its replica in the target'
        return rows


# ---------------------------------------------------------------- the drop


@dataclass
class _Due:
    """A chunk past its table's `offload_after`, as its tracking row stood."""

    id: uuid.UUID
    dirty: int
    version: int
    replica: int | None
    rows: int | None
    bytes: int | None
    bounds: list[Any]
    marks: dict[str, int | None]  # each map's column, and the version its pairs are of


def _due(site: Site, info: HyperInfo) -> list[_Due]:
    """The sealed, local chunks a table's `offload_after` lets go, oldest first."""
    keep = Keep.parse(info.offload_after)
    maps = maps_of(site.index, info.name)
    labels = [label for column in info.stats for label in bound_columns(column)]
    marks = [quote(found.mark) for found in maps]
    high = quote(bound_columns(info.key)[1])
    where, params = "state = 'sealed' AND offloaded IS NULL", []
    if keep.seconds is not None:
        where += f' AND {high} < ?'
        params.append(id_floor(site.clock() - timedelta(seconds=keep.seconds)).bytes)
    found = [
        _Due(
            as_uuid(row[0]),
            *row[1:6],
            bounds=list(row[6 : 6 + len(labels)]),
            marks={
                each.column: mark for each, mark in zip(maps, row[6 + len(labels) :], strict=True)
            },
        )
        for row in site.index.execute(
            f'SELECT {", ".join(["id, dirty, version, replica, rows, bytes", *map(quote, labels)])}'
            f'{"".join(f", {mark}" for mark in marks)} FROM {quote(info.name)} '
            f'WHERE {where} ORDER BY {high}, id',
            params,
        )
    ]
    if keep.chunks is not None:
        newest = {
            as_uuid(row[0])
            for row in site.index.execute(
                f"SELECT id FROM {quote(info.name)} WHERE state = 'sealed' "
                f'ORDER BY {high} DESC, id DESC LIMIT ?',
                (keep.chunks,),
            )
        }
        found = [due for due in found if due.id not in newest]
    return [due for due in found if due.rows]  # a chunk with no rows frees nothing


class _Offload(_Work):
    """One `offload`."""

    def manifest(self) -> tuple[str, str, dict[tuple[str, str, int], dict[str, Any]]]:
        """The site's own last backup: its name, its id, and what it holds of each sealed chunk
        by (table, chunk, version)."""
        where = describe(self.address)
        recorded = _parent(self.site)
        if recorded is None:
            raise OffloadError(
                f'{self.site.path} has no backup to offload to: back it up to {where} first'
            )
        name = recorded['name']
        try:
            manifest = _read_manifest(self.target, name, self.staging)
        except BackupError as error:
            raise OffloadError(
                f'the last backup, {name}, is not in {where}: back up there first ({error})'
            ) from None
        if manifest.get('id') != recorded['id']:
            raise OffloadError(
                f"the backup {name} in {where} is not this store's: back up there first"
            )
        stamp = read_stamp(self.site.index)
        if stamp is not None and stamp.format >= OFFLOADED and 'release' not in manifest:
            raise OffloadError(
                f'the last backup, {name}, was made by a release that does not know offloaded '
                'chunks: back up again with this one'
            )
        chunks = {
            (table, chunk['id'], chunk['version']): chunk
            for table, entries in manifest['tables'].items()
            for chunk in entries
            if chunk['shared'] and not chunk.get('offloaded')
        }
        return name, manifest['id'], chunks

    def prove(
        self, info: HyperInfo, due: _Due, entry: dict[str, Any] | None, held: dict[str, int]
    ) -> str | None:
        """Why the chunk may not be dropped, or None when the target holds every row of it."""
        site = self.site
        if due.dirty:
            return 'a write to it is under way, or was left unfinished (check --repair)'
        if due.replica != due.version:
            return 'it has no Parquet replica of its last version yet (maintain builds it)'
        for column, mark in due.marks.items():
            if mark != due.version:
                return f'the map of {column!r} does not hold it yet (maintain writes it)'
        if entry is None:
            return 'the last backup does not hold its last version: back up again'
        if entry['object'] is None or entry['replica'] is None:
            return 'the last backup holds no replica of it: back up again, with replicas'
        item, copy = _Object.of(entry['object']), _Object.of(entry['replica'])
        for each in (item, copy):
            if (size := held.get(each.key)) != each.size:
                return (
                    f'{each.key} is not in the target at {each.size} bytes (found {size}): back '
                    'up again'
                )
        path = chunk_path(site.path, info.name, due.id)
        file, again = self.staging / 'chunk.db', self.staging / 'object.db'
        replica = self.staging / 'replica.pq'
        for left in (file, again):
            _remove_database(left)
        try:
            copy_database(path, file, busy_timeout=site.busy_timeout)
        except sqlite3.Error as error:
            return f'its file here cannot be read ({error})'
        with closing(sqlite3.connect(chunk_uri(file, 'ro'), uri=True)) as conn:
            if (wrong := self.unsound(conn, info, due.id, due.rows, due.bounds)) is not None:
                return f'its file here {wrong} (check --repair)'
            try:  # read back whole: once the file here goes, these bytes are all there is
                self.fetch(item, again)
                self.fetch(copy, replica)
            except _Damaged as error:
                return f'{error}: delete that object there, and back up again'
            if _digest(file)[0] != item.sha256:  # restored since, or copied by another release
                with closing(sqlite3.connect(chunk_uri(again, 'ro'), uri=True)) as other:
                    if self.unsound(other, info, due.id, due.rows, due.bounds) is not None or (
                        not _same(_rows(conn, info), _rows(other, info))
                    ):
                        return 'the object in the target does not hold the rows of its file here'
            found = self.footer(info, due.id, due.version, copy.key)
            if isinstance(found, str):
                return found
            if found != due.rows:
                return f'its replica in the target has {found} rows, not {due.rows}'
            try:
                with closing(self.duck().cursor()) as duck:
                    if not _same(_rows(conn, info), _replica_rows(duck, str(replica), info)):
                        return 'its replica does not hold the rows of its file'
            except duckdb.Error as error:
                return f'its replica cannot be read ({type(error).__name__})'
        return None

    def unsound(
        self,
        conn: sqlite3.Connection,
        info: HyperInfo,
        chunk: uuid.UUID,
        rows: int | None,
        bounds: list[Any],
    ) -> str | None:
        return _unsound(self.site, conn, info, chunk, rows, bounds)

    def drop(self, info: HyperInfo, due: _Due, record: Offloaded) -> bool:
        """Make a proven chunk offloaded, in one transaction; False if it was written, dropped
        or offloaded meanwhile."""
        site = self.site
        name, now = quote(info.name), site.clock()
        with immediate(site.index):
            if not site.index.execute(
                'SELECT 1 FROM "_lease" WHERE name = ? AND owner = ?', (LEASE, site._owner)
            ).fetchone():
                raise OffloadError('another process took over the backup lease; this run stopped')
            changed = site.index.execute(
                f'UPDATE {name} SET offloaded = ? WHERE id = ? '
                "AND state = 'sealed' AND dirty = 0 AND version = ? AND replica = version "
                'AND offloaded IS NULL',
                (record.json(), due.id.bytes, due.version),
            )
            if changed.rowcount != 1:
                return False
            raise_stamp(site.index, OFFLOADED, OFFLOADED, format_time(now))
            guard(site.index, info.name)
            _record(site.index, self.address, replace=False)
            site._queue_stub(info.name, due.id, now, info.grace)
        site._chunks.discard(chunk_path(site.path, info.name, due.id))
        return True

    def run(self, tables: list[str]) -> OffloadReport:
        site = self.site
        name, ident, entries = self.manifest()
        report = OffloadReport(name)
        for table in tables:
            info = site.info(table)
            report.queued += _requeue(site, info)
            if info.offload_after is None or not (listed := _due(site, info)):
                continue
            held = self.sizes(table)
            for due in listed:
                self.renew()
                entry = entries.get((table, str(due.id), due.version))
                why = self.prove(info, due, entry, held)
                if why is None:
                    assert entry is not None
                    record = Offloaded(
                        name,
                        ident,
                        due.version,
                        entry['object'],
                        entry['replica'],
                        format_time(site.clock()),
                    )
                    self.renew()
                    if self.drop(info, due, record):
                        report.offloaded.append((table, due.id))
                        report.bytes += due.bytes or 0
                        continue
                    why = 'it was written or dropped meanwhile'
                report.skipped.append(Skipped(table, due.id, why))
        return report


def _record(index: sqlite3.Connection, address: dict[str, Any], *, replace: bool) -> None:
    """Inside a transaction: the address that holds the site's offloaded chunks. The first chunk
    of a store records it; from then on only `retarget` replaces it."""
    others = sum(
        index.execute(
            f'SELECT count(*) FROM {quote(row[0])} WHERE offloaded IS NOT NULL'
        ).fetchone()[0]
        for row in index.execute('SELECT name FROM "_hyper"').fetchall()
    )
    if replace or others <= 1:
        index.execute(
            'INSERT OR REPLACE INTO "_backup" (key, value) VALUES (\'offload\', ?)',
            (json.dumps(address, sort_keys=True),),
        )


def _requeue(site: Site, info: HyperInfo) -> int:
    """Queue every offloaded chunk that has neither its stub nor a turn with gc: what a process
    that died while it brought one back can leave."""
    waiting = {row[0] for row in site.index.execute('SELECT path FROM "_stub"')}
    queued = 0
    for (chunk,) in site.index.execute(
        f'SELECT id FROM {quote(info.name)} WHERE offloaded IS NOT NULL'
    ).fetchall():
        path = chunk_path(site.path, info.name, as_uuid(chunk))
        if f'{info.name}/{path.name}' in waiting or is_stub(path, busy_timeout=site.busy_timeout):
            continue
        with immediate(site.index):
            still = site.index.execute(
                f'SELECT 1 FROM {quote(info.name)} WHERE id = ? AND offloaded IS NOT NULL', (chunk,)
            ).fetchone()
            if still:
                site._queue_stub(info.name, as_uuid(chunk), site.clock(), info.grace)
                queued += 1
    return queued


def _unsound(
    site: Site,
    conn: sqlite3.Connection,
    info: HyperInfo,
    chunk: uuid.UUID,
    rows: int | None,
    bounds: list[Any],
) -> str | None:
    """What is wrong with a chunk's file, read whole, against its tracking row."""
    from hypersqlite.site import _belongs

    try:
        meta = dict(conn.execute('SELECT key, value FROM _meta').fetchall())
        if not _belongs(meta, info, chunk) or meta.get('state') != 'sealed':
            return 'does not say it is this chunk, sealed'
        actual, count = compute_bounds(conn, info)
    except sqlite3.Error as error:
        return f'cannot be read ({error})'
    if count != rows:
        return f'has {count} rows, not {rows}'
    if problems := site._bound_problems(info, actual, bounds):
        column, problem = problems[0]
        return f'has {column!r} outside its recorded bounds ({problem})'
    return None


def offload(
    site: Site, target: Target | str | os.PathLike[str], table: str | None = None
) -> OffloadReport | None:
    """Offload every chunk that its table's `offload_after` lets go and that the target is
    proven to hold (of one table, or all). None while a backup of the site runs."""
    site.writes()
    target = as_target(target)
    address = _address(target)
    if table is not None and site.info(table).offload_after is None:
        raise ValueError(f'{table!r} has no offload_after: none of its chunks may be offloaded')
    recorded = address_of_site(site)
    if (held := _offloaded(site)) and not same_place(recorded, address):
        count = sum(map(len, held.values()))
        raise OffloadError(
            f'{count} chunks of this store are in '
            f'{describe(recorded) if recorded else "a target it does not record"}, and a store '
            f'has one target: {describe(address)} is another. If the objects were moved there, '
            'record it with retarget'
        )
    with alone(site) as beat:
        if beat is None:
            return None
        with _Offload(site, target, address, beat) as work:
            return work.run([table] if table is not None else site.hyper_tables())


# ---------------------------------------------------------------- the way back


def restore_chunk(
    site: Site,
    table: str,
    chunk_id: uuid.UUID | bytes | str,
    target: Target | str | os.PathLike[str] | None = None,
) -> bool | None:
    """Bring one offloaded chunk's file back from the target, so that it is read and written
    here again. The object stays in the target.

    The file is downloaded beside the stub, checked against the record's size and checksum and
    the tracking row's count and bounds, and put in the stub's place with the row's change in
    one index.db transaction. A chunk whose file still waits out its grace is read from here,
    and nothing is downloaded. `target` is the store's target with keys of its own; by default
    the recorded address is read with the reader's keys. True once the chunk is local (also if
    it was already); None while a backup of the site runs.
    """
    site.writes()
    info, chunk_id = site.info(table), as_uuid(chunk_id)
    name, path = quote(table), chunk_path(site.path, table, chunk_id)
    labels = [label for column in info.stats for label in bound_columns(column)]
    query = f'SELECT offloaded, rows, {", ".join(map(quote, labels))} FROM {name} WHERE id = ?'
    row = site.index.execute(query, (chunk_id.bytes,)).fetchone()
    if row is None:
        raise KeyError(f'no chunk {chunk_id} in {table!r}')
    with alone(site) as beat:
        if beat is None:
            return None
        row = site.index.execute(query, (chunk_id.bytes,)).fetchone()
        if row is None:
            raise KeyError(f'no chunk {chunk_id} in {table!r}')
        if row[0] is None:
            if is_stub(path, busy_timeout=site.busy_timeout):
                raise OffloadError(
                    f'index.db records chunk {chunk_id} of {table!r} as local, and its file is a '
                    'stub: index.db is older than the files here (put back from a copy?). Run '
                    f'rebuild_index({table!r}), or `db rebuild {table}`, first'
                )
            return True
        record = Offloaded.parse(row[0])
        staged: Path | None = None
        if not _whole(site, path, info, chunk_id, row[1], list(row[2:])):
            address = site.remote.address()
            given = target_of(site, address) if target is None else as_target(target)
            if not same_place(address, _address(given)):
                raise OffloadError(
                    f'the offloaded chunks of this store are in {describe(address)}, '
                    f'not in {given!r}'
                )
            with _Work(site, given, address, beat) as work:
                staged = work.staging / path.name
                work.fetch(_Object.of(record.object), staged)
                with closing(sqlite3.connect(staged, isolation_level=None)) as conn:
                    wrong = _unsound(site, conn, info, chunk_id, row[1], list(row[2:]))
                    if wrong is not None:
                        raise OffloadError(f'{record.object["key"]} {wrong}')
                    for statement in trigger_ddl(info.name, info.stats):
                        conn.execute(statement)
                    conn.execute('PRAGMA journal_mode = DELETE')  # nothing beside it to move
                with staged.open('rb+') as file:
                    os.fsync(file.fileno())
                work.renew()
                _put_back(site, info, chunk_id, record, staged)
        else:
            _put_back(site, info, chunk_id, record, None)
    return True


def _whole(
    site: Site,
    path: Path,
    info: HyperInfo,
    chunk: uuid.UUID,
    rows: int | None,
    bounds: list[Any],
) -> bool:
    """Whether an offloaded chunk's own file is still under its name (gc has not come by)."""
    if not path.exists() or is_stub(path, busy_timeout=site.busy_timeout):
        return False
    with closing(
        sqlite3.connect(chunk_uri(path, 'ro'), uri=True, timeout=site.busy_timeout)
    ) as conn:
        return _unsound(site, conn, info, chunk, rows, bounds) is None


def _put_back(
    site: Site, info: HyperInfo, chunk: uuid.UUID, record: Offloaded, staged: Path | None
) -> None:
    """One transaction: the staged file under the chunk's name (None: its own is still there),
    and its row local."""
    path = chunk_path(site.path, info.name, chunk)
    replica = replica_path(site.path, info.name, chunk, record.version)
    site._chunks.discard(path)
    with immediate(site.index):
        site.index.execute('DELETE FROM "_stub" WHERE path = ?', (f'{info.name}/{path.name}',))
        if is_marker(replica):
            replica.unlink()
        kept = record.version if replica.exists() else None
        changed = site.index.execute(
            f'UPDATE {quote(info.name)} SET offloaded = NULL, replica = ? '
            'WHERE id = ? AND offloaded = ?',
            (kept, chunk.bytes, record.json()),
        )
        if changed.rowcount != 1:
            raise OffloadError(f'chunk {chunk} of {info.name!r} was dropped or changed meanwhile')
        if staged is not None:
            replace_file(staged, path)
        elif is_stub(path, busy_timeout=site.busy_timeout):
            raise HyperError(f'chunk {chunk} of {info.name!r}: its file was replaced meanwhile')
    sync_folder(path.parent)


# ---------------------------------------------------------------- another address


def retarget(
    site: Site, target: Target | str | os.PathLike[str], *, full: bool = False
) -> RetargetReport | None:
    """Record where the target that holds this store's offloaded chunks is now.

    The operator moved or renamed it, and copied the objects under the same keys. Nothing is
    copied or deleted here. The new address is recorded, in one index.db transaction, only once
    every offloaded chunk's two objects are listed there at their recorded sizes (their keys
    carry their content's hash), and DuckDB has read one replica of each table there. A copy that
    went wrong at its full size passes that: with `full`, every object is downloaded too, and
    must have its recorded checksum. Do so before the old objects go. The stubs
    are then written again, since each names the address. The report says whether the store's
    last backup is there too: without it the next backup copies the local chunks again, and
    there is nothing at the new address to restore the store from until then.
    None while a backup of the site runs.
    """
    site.writes()
    target = as_target(target)
    address = _address(target)
    report = RetargetReport(describe(address), full=full)
    with alone(site) as beat:
        if beat is None:
            return None
        with _Work(site, target, address, beat) as work:
            held = _offloaded(site)
            for table, chunks in held.items():
                sizes = work.sizes(table)
                lost = [
                    chunk
                    for chunk, record in chunks.items()
                    if any(
                        sizes.get(o['key']) != o['size'] for o in (record.object, record.replica)
                    )
                ]
                if lost:
                    raise OffloadError(
                        f'{describe(address)} does not hold {len(lost)} of the {len(chunks)} '
                        f'offloaded chunks of {table!r} at their recorded sizes ({names(lost)}): '
                        'the recorded target stays'
                    )
                chunk, record = next(iter(chunks.items()))
                found = work.footer(site.info(table), chunk, record.version, record.replica['key'])
                if isinstance(found, str):
                    raise OffloadError(
                        f'{describe(address)}: chunk {chunk} of {table!r}: {found}. The recorded '
                        'target stays'
                    )
                for record in chunks.values() if full else ():
                    work.renew()
                    for item in (_Object.of(record.object), _Object.of(record.replica)):
                        into = work.staging / 'object'
                        work.fetch(item, into)
                        into.unlink()
                report.chunks += len(chunks)
            if (recorded := _parent(site)) is not None:
                try:
                    manifest = _read_manifest(target, recorded['name'], work.staging)
                    report.backup = manifest.get('id') == recorded['id']
                except BackupError:
                    report.backup = False
            if not held:
                return report
            work.renew()
            stubs = []
            with immediate(site.index):
                _record(site.index, address, replace=True)
                now = site.clock()
                for table, chunks in held.items():
                    for chunk in chunks:
                        path = chunk_path(site.path, table, chunk)
                        if is_stub(path, busy_timeout=site.busy_timeout):  # gc's, if this dies
                            site._queue_stub(table, chunk, now, 0.0)
                            stubs.append((table, chunk))
            for table, chunk in stubs:
                site._swap_stub(table, chunk)
    return report
