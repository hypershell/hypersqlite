# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""Backup and restore of a site to a second target: a directory, or a bucket on an
S3-compatible store.

    report = db.backup('/mnt/backups/tasks')          # a directory target, by its path
    report = db.backup(S3('tasks-backups', ...))      # a bucket
    for item in backups(target): ...                  # newest first
    verify(target)                                    # the newest: every object, at its size
    restore(target, 'site')                           # the newest, into an empty site

The layout, the same in a directory and in a bucket::

    chunks/{table}/{chunk}.v{version}-{hash}.db.zst   a sealed chunk at one version, stored once
    chunks/{table}/{chunk}.v{version}-{hash}.pq       its replica, unchanged
    backups/{stamp}/index.db.zst                      this backup's copy of index.db
    backups/{stamp}/live/{table}/{chunk}.db.zst       chunks under a write, for this backup only
    backups/{stamp}/manifest.json                     written last: every object, size, checksum

A backup is passive. It never rewrites or deletes an object; a key that exists is never written
again; the only index of a backup is its own manifest, and a backup exists once its manifest
does. A run copies index.db first, with SQLite's backup API, and that copy decides what the
backup holds: each chunk it records sealed and clean, at version v, is stored once under
`chunks/` if the chunk still says exactly that after its own copy, and every other chunk goes
under the backup's `live/`. A chunk whose rows are only in the target already
(hypersqlite.offload) is named by its record and never copied, so such a store is backed up to
that one target. Chunks the parent backup (the one this site made, or was restored from, before)
already holds at that version are named again and not copied. Restore downloads into a private
folder, checks every object against the manifest, repairs what a running site leaves behind,
checks every table, and only then moves the site into place, index.db last.

`Target` is all that backup and restore talk to: `Directory` and `S3` implement it, and an
application may pass its own.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import shutil
import sqlite3
import threading
import time
import uuid
from collections.abc import Callable, Iterator
from compression import zstd
from contextlib import closing, contextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import TYPE_CHECKING, Any, Protocol, runtime_checkable

from hypersqlite.catalog import (
    OFFLOADED,
    HyperInfo,
    connect,
    immediate,
    load_hyper,
    open_index,
    quote,
    read_stamp,
)
from hypersqlite.chunk import (
    chunk_path,
    chunk_uri,
    live_size,
    meta_state,
    read_bounds,
    rebound,
    replica_path,
    seal,
    sync_folder,
    trigger_ddl,
)
from hypersqlite.errors import HyperError
from hypersqlite.ids import format_time
from hypersqlite.remote import Offloaded, address_of_site, describe
from hypersqlite.s3 import S3
from hypersqlite.site import BACKUP_LEASE, _bounds_update
from hypersqlite.stub import is_stub, stub_of, write_marker, write_stub

if TYPE_CHECKING:
    from hypersqlite.site import Site

__all__ = [
    'Target',
    'Directory',
    'S3',
    'BackupError',
    'BackupReport',
    'Backup',
    'VerifyReport',
    'RestoreReport',
    'ProbeReport',
    'backups',
    'verify',
    'restore',
    'probe',
    'as_target',
]

FORMAT = 1  # the manifest's format version
LEVEL = 3  # zstd level (E24)
LEASE = BACKUP_LEASE
LEASE_TTL = 900.0  # seconds; renewed before every copy and every object
HASH = 16  # hex digits of the content's sha256 in a shared object's name
BLOCK = 1 << 20  # bytes read or written at a time: nothing is held whole in memory
STAMP = '%Y-%m-%dT%H-%M-%SZ'
INDEX = 'index.db'
MANIFEST = 'manifest.json'


class BackupError(HyperError):
    """A backup, verify or restore that cannot go on; the target is left as it was."""


@runtime_checkable
class Target(Protocol):
    """Where backups go: all that backup and restore talk to.

    Keys are `/`-separated paths. `put` is all or nothing: after it returns the whole object is
    there, and after a failure none of it is. `get` writes an object to a local file and raises
    FileNotFoundError when there is none. `head` is an object's size, or None when absent.
    `list` gives every key under a prefix (a plain string prefix) with its size. No call in
    backup or restore uses `delete`; `probe` uses it on its own object.
    """

    def put(self, key: str, source: Path) -> None: ...
    def get(self, key: str, into: Path) -> None: ...
    def head(self, key: str) -> int | None: ...
    def list(self, prefix: str) -> Iterator[tuple[str, int]]: ...
    def delete(self, key: str) -> None: ...


def _check_key(key: str) -> list[str]:
    parts = key.split('/')
    if not key or any(part in ('', '.', '..') or part.startswith('.') for part in parts):
        raise ValueError(f'not a key: {key!r}')
    return parts


class Directory:
    """A target in a local or mounted directory: one file per key.

    `put` writes a hidden file beside the key, flushes it to disk and renames it into place.
    """

    def __init__(self, path: str | os.PathLike[str]) -> None:
        self.path = Path(path).expanduser()

    def __repr__(self) -> str:
        return f'Directory({str(self.path)!r})'

    def _file(self, key: str) -> Path:
        return self.path.joinpath(*_check_key(key))

    def put(self, key: str, source: Path) -> None:
        final = self._file(key)
        made = [
            folder
            for folder in (final.parent, *final.parent.parents)
            if folder.is_relative_to(self.path) and not folder.exists()
        ]
        final.parent.mkdir(parents=True, exist_ok=True)
        staged = final.with_name(f'.{final.name}.{uuid.uuid4().hex[:12]}.part')
        try:
            with source.open('rb') as reader, staged.open('wb') as writer:
                shutil.copyfileobj(reader, writer, BLOCK)
                writer.flush()
                os.fsync(writer.fileno())
            os.replace(staged, final)
        finally:
            staged.unlink(missing_ok=True)
        sync_folder(final.parent)
        for folder in made:  # a new folder's entry, in its parent, is on disk too
            sync_folder(folder.parent)

    def get(self, key: str, into: Path) -> None:
        with self._file(key).open('rb') as reader, into.open('wb') as writer:
            shutil.copyfileobj(reader, writer, BLOCK)

    def head(self, key: str) -> int | None:
        try:
            found = self._file(key).stat()
        except FileNotFoundError, NotADirectoryError:
            return None
        return found.st_size

    def list(self, prefix: str) -> Iterator[tuple[str, int]]:
        folder = self.path.joinpath(*prefix.split('/')[:-1]) if '/' in prefix else self.path
        if not folder.is_dir():
            return
        found = []
        for root, folders, files in os.walk(folder):
            folders[:] = [name for name in folders if not name.startswith('.')]
            for name in files:
                if name.startswith('.'):
                    continue
                path = Path(root, name)
                key = path.relative_to(self.path).as_posix()
                if key.startswith(prefix):
                    found.append((key, path.stat().st_size))
        yield from sorted(found)

    def delete(self, key: str) -> None:
        self._file(key).unlink(missing_ok=True)


def as_target(target: Target | str | os.PathLike[str]) -> Target:
    """A target from what a caller gives: a Target, or a path (a Directory)."""
    if isinstance(target, str | os.PathLike):
        if str(target).startswith('s3://'):
            raise ValueError('an S3 target is given as S3(bucket, ...), not as a string')
        return Directory(target)
    if not isinstance(target, Target):
        raise TypeError(f'not a backup target: {type(target).__name__}')
    return target


def address_of(target: Target) -> dict[str, Any] | None:
    """A target's address, as index.db records it for offloaded chunks: where it is, and never a
    key. None for a target of the application's own, which DuckDB has no way to read."""
    if isinstance(target, Directory):
        return {'kind': 'directory', 'path': str(target.path.resolve())}
    if isinstance(target, S3):
        return {'kind': 's3', **target.address()}
    return None


def same_place(one: dict[str, Any] | None, other: dict[str, Any] | None) -> bool:
    """Whether two addresses are one place (the file that checks its certificate aside)."""
    if one is None or other is None:
        return False
    return {**one, 'ca_file': None} == {**other, 'ca_file': None}


# ---------------------------------------------------------------- files


def copy_database(source: Path, target: Path, *, busy_timeout: float = 30.0) -> None:
    """Copy a SQLite database with the backup API, in one step (one read transaction).

    Copies of one chunk at one version are the same bytes, so their hash names the content
    (E24). The copy keeps the source's header: its page size, WAL mode and auto-vacuum.
    """
    for suffix in ('', '-journal', '-wal', '-shm'):
        Path(f'{target}{suffix}').unlink(missing_ok=True)
    with closing(sqlite3.connect(chunk_uri(source, 'ro'), uri=True, timeout=busy_timeout)) as src:
        with closing(sqlite3.connect(target)) as dst:
            src.backup(dst)


def _pack(source: Path, target: Path) -> tuple[str, int]:
    """zstd-compress a file; returns the sha256 and the length of its content."""
    digest, size = hashlib.sha256(), 0
    with source.open('rb') as reader, zstd.ZstdFile(target, 'wb', level=LEVEL) as writer:
        while block := reader.read(BLOCK):
            digest.update(block)
            size += len(block)
            writer.write(block)
    return digest.hexdigest(), size


def _digest(path: Path) -> tuple[str, int]:
    """The sha256 and the length of a file."""
    digest, size = hashlib.sha256(), 0
    with path.open('rb') as reader:
        while block := reader.read(BLOCK):
            digest.update(block)
            size += len(block)
    return digest.hexdigest(), size


def _unpack(source: Path, target: Path, packed: bool) -> tuple[str, int]:
    """Write an object's content to a file (decompressed if packed); its sha256 and length."""
    digest, size = hashlib.sha256(), 0
    opener: Callable[[], Any] = (
        (lambda: zstd.ZstdFile(source, 'rb')) if packed else (lambda: source.open('rb'))
    )
    with opener() as reader, target.open('wb') as writer:
        while block := reader.read(BLOCK):
            digest.update(block)
            size += len(block)
            writer.write(block)
        writer.flush()
        os.fsync(writer.fileno())
    return digest.hexdigest(), size


def _remove_database(path: Path) -> None:
    for suffix in ('', '-journal', '-wal', '-shm'):
        Path(f'{path}{suffix}').unlink(missing_ok=True)


# ---------------------------------------------------------------- the manifest


@dataclass(frozen=True)
class _Object:
    """One object a backup needs: its key, its stored size, and its content's checksum."""

    key: str
    size: int  # bytes in the target
    sha256: str  # of the content: decompressed for .zst, the file itself otherwise
    bytes: int  # the content's length

    def entry(self) -> dict[str, Any]:
        return {'key': self.key, 'size': self.size, 'sha256': self.sha256, 'bytes': self.bytes}

    @classmethod
    def of(cls, entry: dict[str, Any]) -> _Object:
        return cls(entry['key'], entry['size'], entry['sha256'], entry['bytes'])

    @property
    def packed(self) -> bool:
        return self.key.endswith('.zst')


@dataclass
class _Chunk:
    """A chunk as the index copy records it, and what the backup holds of it."""

    table: str
    id: uuid.UUID
    state: str
    dirty: int
    version: int
    replica_version: int | None
    shared: bool = False  # under chunks/: sealed, clean, and unchanged by its own copy
    object: _Object | None = None  # None: the chunk had no file yet (an empty live chunk)
    replica: _Object | None = None
    offloaded: Offloaded | None = None  # its rows are only in the target, under these objects

    def entry(self) -> dict[str, Any]:
        return {
            **({'offloaded': True} if self.offloaded is not None else {}),
            'id': str(self.id),
            'state': self.state,
            'version': self.version,
            'shared': self.shared,
            'object': None if self.object is None else self.object.entry(),
            'replica': None if self.replica is None else self.replica.entry(),
        }


def _objects(manifest: dict[str, Any]) -> list[_Object]:
    """Every object a manifest names, the index copy first."""
    found = [_Object.of(manifest['index'])]
    for chunks in manifest['tables'].values():
        for chunk in chunks:
            for kind in ('object', 'replica'):
                if chunk[kind] is not None:
                    found.append(_Object.of(chunk[kind]))
    return found


def _read_manifest(target: Target, name: str, folder: Path) -> dict[str, Any]:
    """A backup's manifest, read through a file in `folder`."""
    path = folder / f'manifest-{uuid.uuid4().hex[:8]}.json'
    try:
        target.get(f'backups/{name}/{MANIFEST}', path)
        manifest = json.loads(path.read_text())
    except FileNotFoundError:
        raise BackupError(f'no backup {name!r} in the target (it has no manifest)') from None
    except ValueError as error:
        raise BackupError(f'backup {name!r} has a manifest that is not JSON: {error}') from None
    finally:
        path.unlink(missing_ok=True)
    if not isinstance(manifest, dict) or manifest.get('format') != FORMAT:
        raise BackupError(
            f'backup {name!r} has manifest format '
            f'{manifest.get("format") if isinstance(manifest, dict) else None!r}; this library '
            f'reads format {FORMAT}'
        )
    _check_names(name, manifest)
    return manifest


_TABLE = re.compile(r'[A-Za-z_][A-Za-z0-9_]*')


def _check_names(name: str, manifest: dict[str, Any]) -> None:
    """The table names and chunk ids a manifest gives are names, never paths."""
    try:
        for table, chunks in manifest['tables'].items():
            if not _TABLE.fullmatch(table):
                raise ValueError(f'table {table!r}')
            for chunk in chunks:
                if str(uuid.UUID(chunk['id'])) != chunk['id'] or not isinstance(
                    chunk['version'], int
                ):
                    raise ValueError(f'chunk {chunk["id"]!r}')
    except (KeyError, TypeError, AttributeError, ValueError) as error:
        raise BackupError(f'backup {name!r} has a manifest that is not sound: {error}') from None


# ---------------------------------------------------------------- reports


@dataclass
class BackupReport:
    """What one backup did: `requests` and `written` count calls to the target and bytes put."""

    name: str
    parent: str | None
    seconds: float = 0.0
    shared: int = 0  # sealed chunks under chunks/, new or reused
    reused: int = 0  # of those, named in the parent's manifest and not copied
    found: int = 0  # copied and hashed, already in the target: not uploaded again
    uploaded: int = 0  # objects put
    live: int = 0  # chunks under this backup's live/
    replicas: int = 0
    offloaded: int = 0  # of the shared, chunks whose rows are only in the target
    written: int = 0  # bytes put
    index_bytes: int = 0  # bytes put for this backup's index.db copy
    requests: int = 0  # calls to the target; for S3, HTTP requests
    gap: float = 0.0  # seconds from the index copy to the last live chunk's copy
    largest: int = 0  # bytes of the largest object the backup names, stored size
    largest_key: str = ''
    limit: int | None = None  # the largest object the target takes in one request, if any


@dataclass(frozen=True)
class Backup:
    """One backup in a target: its name, which is its UTC time."""

    name: str

    @property
    def time(self) -> datetime:
        return datetime.strptime(self.name, STAMP).replace(tzinfo=UTC)


@dataclass
class VerifyReport:
    """What verify() found for one backup."""

    name: str
    full: bool
    objects: int = 0
    missing: list[str] = field(default_factory=list)
    wrong_size: list[str] = field(default_factory=list)
    wrong_checksum: list[str] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return not (self.missing or self.wrong_size or self.wrong_checksum)


@dataclass
class RestoreReport:
    """What restore() made."""

    name: str
    path: Path
    chunks: int = 0
    live: int = 0
    replicas: int = 0
    offloaded: int = 0  # chunks left in the target, their stubs written
    bytes: int = 0  # bytes downloaded
    seconds: float = 0.0


@dataclass
class ProbeReport:
    """Which calls work on a target with the credentials given."""

    put: bool = False
    head: bool = False
    list: bool = False
    get: bool = False
    delete: bool = False
    errors: dict[str, str] = field(default_factory=dict)

    @property
    def ok(self) -> bool:
        """Whether a backup can run there: put, get, head and list work (delete is not needed)."""
        return self.put and self.head and self.list and self.get


class _Counting:
    """A target that counts its calls and the bytes put."""

    def __init__(self, target: Target) -> None:
        self.target = target
        self.requests = 0
        self.written = 0

    def put(self, key: str, source: Path) -> None:
        self.requests += 1
        self.target.put(key, source)
        self.written += source.stat().st_size

    def get(self, key: str, into: Path) -> None:
        self.requests += 1
        self.target.get(key, into)

    def head(self, key: str) -> int | None:
        self.requests += 1
        return self.target.head(key)

    def list(self, prefix: str) -> Iterator[tuple[str, int]]:
        self.requests += 1
        return self.target.list(prefix)

    def delete(self, key: str) -> None:
        self.requests += 1
        self.target.delete(key)


# ---------------------------------------------------------------- backup


def _parent(site: Site) -> dict[str, str] | None:
    row = site.index.execute('SELECT value FROM "_backup" WHERE key = \'parent\'').fetchone()
    return None if row is None else json.loads(row[0])


def _set_parent(index: sqlite3.Connection, name: str, manifest_id: str) -> None:
    with immediate(index):
        index.execute(
            'INSERT OR REPLACE INTO "_backup" (key, value) VALUES (\'parent\', ?)',
            (json.dumps({'name': name, 'id': manifest_id}),),
        )


def _tracking(index: sqlite3.Connection) -> dict[str, list[_Chunk]]:
    """Every chunk of every hyper table, as an index records it."""
    found: dict[str, list[_Chunk]] = {}
    for (table,) in index.execute('SELECT name FROM "_hyper" ORDER BY name').fetchall():
        rows = index.execute(
            f'SELECT id, state, dirty, version, replica, offloaded FROM {quote(table)} ORDER BY id'
        ).fetchall()
        found[table] = [
            _Chunk(
                table,
                uuid.UUID(bytes=row[0]),
                *row[1:5],
                offloaded=None if row[5] is None else Offloaded.parse(row[5]),
            )
            for row in rows
        ]
    return found


class _Run:
    """One backup of a site, under its lease."""

    def __init__(
        self, site: Site, target: _Counting, *, replicas: bool, beat: _Heartbeat | None = None
    ) -> None:
        self.site = site
        self.target = target
        self.replicas = replicas
        self.beat = beat
        self.staging = site.path / f'.backup-{uuid.uuid4().hex[:12]}'

    def renew(self) -> None:
        if (self.beat is not None and self.beat.lost.is_set()) or not self.site.renew(
            LEASE, ttl=LEASE_TTL
        ):
            raise BackupError('another process took over the backup lease; this run stopped')

    def stamp(self) -> str:
        """A name no backup in the target has: now, or the first free second after it."""
        when = self.site.clock().astimezone(UTC).replace(microsecond=0)
        while True:
            name = when.strftime(STAMP)
            if next(iter(self.target.list(f'backups/{name}/')), None) is None:
                return name
            when += timedelta(seconds=1)

    def parent(self) -> tuple[str | None, dict[tuple[str, str, int], dict[str, Any]], dict | None]:
        """The parent's name, its chunks by (table, chunk, version), and its record here.

        A parent whose manifest is gone, or is not the one recorded (another site's backup by
        the same name), is no parent: the run then copies every chunk, and is still right. Nor
        does one made of a store with offloaded chunks by a release that does not know them
        vouch for its chunks: it may have stored a stub under a chunk's name.
        """
        recorded = _parent(self.site)
        if recorded is None:
            return None, {}, None
        try:
            manifest = _read_manifest(self.target, recorded['name'], self.staging)
        except BackupError:
            return None, {}, None
        if manifest.get('id') != recorded['id']:
            return None, {}, None
        stamp = read_stamp(self.site.index)
        if stamp is not None and stamp.format >= OFFLOADED and 'release' not in manifest:
            return recorded['name'], {}, recorded
        chunks = {
            (table, chunk['id'], chunk['version']): chunk
            for table, entries in manifest['tables'].items()
            for chunk in entries
            if chunk['shared']
        }
        return recorded['name'], chunks, recorded

    def put_once(self, key: str, source: Path) -> int:
        """Put an object under a new key; refuse a key that exists (a backup's own objects)."""
        if self.target.head(key) is not None:
            raise BackupError(f'{key} already exists in the target; nothing is written twice')
        self.target.put(key, source)
        return source.stat().st_size

    def held(self, entry: dict[str, Any] | None) -> bool:
        """Whether the target held a manifest's object at its size when this run listed it."""
        return entry is not None and self.present.get(entry['key']) == entry['size']

    def shared(self, chunk: _Chunk, copy: Path) -> None:
        """Store a sealed chunk's copy under chunks/, unless that object is there already."""
        packed = copy.with_name(copy.name + '.zst')
        sha, size = _pack(copy, packed)
        _remove_database(copy)
        key = f'chunks/{chunk.table}/{chunk.id}.v{chunk.version}-{sha[:HASH]}.db.zst'
        stored = self.present.get(key)
        if stored is None:
            self.target.put(key, packed)
            stored = packed.stat().st_size
            self.report.uploaded += 1
        else:
            self.report.found += 1
        packed.unlink()
        chunk.object = _Object(key, stored, sha, size)

    def replica(self, chunk: _Chunk, parent: dict[str, Any] | None) -> None:
        """A fresh replica, as the index copy records it: named again, or uploaded unchanged."""
        if chunk.replica_version != chunk.version:
            return
        if parent is not None and self.held(parent.get('replica')):
            chunk.replica = _Object.of(parent['replica'])
            self.report.replicas += 1
            return
        source = replica_path(self.site.path, chunk.table, chunk.id, chunk.version)
        held = self.staging / f'{chunk.table}.{chunk.id}.pq'
        try:  # a link holds this file even if a refresh replaces the name meanwhile
            os.link(source, held)
        except FileNotFoundError:
            return  # recorded fresh, file gone: the backup holds no replica of it
        except OSError:
            shutil.copyfile(source, held)
        sha, size = _digest(held)
        key = f'chunks/{chunk.table}/{chunk.id}.v{chunk.version}-{sha[:HASH]}.pq'
        stored = self.present.get(key)
        if stored is None:
            self.target.put(key, held)
            stored = size
            self.report.uploaded += 1
        held.unlink()
        chunk.replica = _Object(key, stored, sha, size)
        self.report.replicas += 1

    def run(self) -> BackupReport:
        started = time.monotonic()
        for kind in ('.backup-*', '.offload-*'):  # a run that died; this run holds the lease
            for left in self.site.path.glob(kind):
                shutil.rmtree(left, ignore_errors=True)
        self.staging.mkdir()
        try:
            return self._run(started)
        finally:
            shutil.rmtree(self.staging, ignore_errors=True)

    def _run(self, started: float) -> BackupReport:
        site, target = self.site, self.target
        name = self.stamp()
        parent_name, parent_chunks, parent = self.parent()
        self.report = report = BackupReport(name, parent_name)
        begun = site.clock()

        # 1. index.db, first: its copy decides what this backup holds.
        index_copy = self.staging / INDEX
        copy_database(site.path / INDEX, index_copy, busy_timeout=site.busy_timeout)
        copied_at = time.monotonic()
        with closing(sqlite3.connect(chunk_uri(index_copy, 'ro'), uri=True)) as conn:
            tables = _tracking(conn)
        self.same_target(tables)
        live: list[tuple[_Chunk, Path | None]] = []

        # 2. Every chunk the copy records live or dirty, straight away (the restore gap).
        for chunks in tables.values():
            for chunk in chunks:
                if chunk.state == 'sealed' and not chunk.dirty:
                    continue
                live.append((chunk, self.copy_live(chunk)))
        report.gap = time.monotonic() - copied_at

        # 3. Sealed, clean chunks: named again from the parent, or copied and compared. One
        # listing per table says what the target holds: the parent's object is named again
        # only if it is still there at its size, and a copy is put only if it is not.
        self.present: dict[str, int] = {}
        for table, chunks in tables.items():
            if any(chunk.state == 'sealed' and not chunk.dirty for chunk in chunks):
                self.present.update(target.list(f'chunks/{table}/'))
        for chunks in tables.values():
            for chunk in chunks:
                if chunk.state != 'sealed' or chunk.dirty:
                    continue
                if chunk.offloaded is not None:  # confirmed below, by listing, as the rest are
                    chunk.shared = True
                    chunk.object = _Object.of(chunk.offloaded.object)
                    chunk.replica = _Object.of(chunk.offloaded.replica)
                    report.shared += 1
                    report.reused += 1
                    report.replicas += 1
                    report.offloaded += 1
                    continue
                self.renew()
                known = parent_chunks.get((chunk.table, str(chunk.id), chunk.version))
                if known is not None and self.held(known['object']):
                    chunk.shared = True
                    chunk.object = _Object.of(known['object'])
                    report.reused += 1
                else:
                    copy = self.staging / f'{chunk.table}.{chunk.id}.db'
                    path = chunk_path(site.path, chunk.table, chunk.id)
                    copy_database(path, copy, busy_timeout=site.busy_timeout)
                    _refuse_stub(chunk, copy)
                    try:
                        now = site._chunk_row(chunk.table, chunk.id)
                    except KeyError:  # unregistered since the index copy: keep it as copied
                        now = None
                    if now is None or tuple(now[:3]) != ('sealed', 0, chunk.version):
                        live.append((chunk, copy))  # written since the index copy
                        continue
                    chunk.shared = True
                    self.shared(chunk, copy)
                report.shared += 1
                if self.replicas:
                    self.renew()
                    self.replica(chunk, known)

        # 4. This backup's own objects: the live chunks, then the index copy.
        for chunk, copy in live:
            self.renew()
            report.live += 1
            if copy is None:
                continue  # registered with no file yet: an empty chunk
            packed = copy.with_name(copy.name + '.zst')
            sha, size = _pack(copy, packed)
            _remove_database(copy)
            key = f'backups/{name}/live/{chunk.table}/{chunk.id}.db.zst'
            stored = self.put_once(key, packed)
            report.uploaded += 1
            packed.unlink()
            chunk.object = _Object(key, stored, sha, size)
        self.renew()
        packed = self.staging / f'{INDEX}.zst'
        sha, size = _pack(index_copy, packed)
        _remove_database(index_copy)
        index_key = f'backups/{name}/{INDEX}.zst'
        before = target.written
        stored = self.put_once(index_key, packed)
        report.index_bytes = target.written - before
        report.uploaded += 1
        index_object = _Object(index_key, stored, sha, size)

        # 5. Every object confirmed in the target at its size, then the manifest, last.
        manifest = {
            'format': FORMAT,
            'release': _release(),
            'id': str(uuid.uuid4()),
            'name': name,
            'started': begun.astimezone(UTC).isoformat(),
            'parent': parent,
            'replicas': self.replicas,
            'zstd_level': LEVEL,
            'index': index_object.entry(),
            'tables': {
                table: [chunk.entry() for chunk in chunks] for table, chunks in tables.items()
            },
        }
        largest = max(_objects(manifest), key=lambda item: item.size)
        report.largest, report.largest_key = largest.size, largest.key
        report.limit = getattr(target.target, 'max_object', None)
        self.renew()
        self.confirm(manifest)
        manifest['finished'] = site.clock().astimezone(UTC).isoformat()
        path = self.staging / MANIFEST
        path.write_text(json.dumps(manifest, indent=1) + '\n')
        self.put_once(f'backups/{name}/{MANIFEST}', path)
        _set_parent(site.index, name, manifest['id'])
        report.requests, report.written = target.requests, target.written
        report.seconds = time.monotonic() - started
        return report

    def same_target(self, tables: dict[str, list[_Chunk]]) -> None:
        """Refuse a backup that could not name every row: one to another target than the one
        that holds the store's offloaded chunks."""
        away = sum(1 for chunks in tables.values() for c in chunks if c.offloaded is not None)
        if not away:
            return
        recorded = address_of_site(self.site)
        if not same_place(recorded, address_of(self.target.target)):
            raise BackupError(
                f'{away} chunks of this store have their rows only in '
                f'{describe(recorded) if recorded else "a target it does not record"}: a backup '
                f'to {self.target.target!r} would not hold them. Back up there, bring them back '
                'first (restore_chunk), or, if that target was moved, record where (retarget)'
            )

    def copy_live(self, chunk: _Chunk) -> Path | None:
        """Copy a live or dirty chunk now; None if it has no file yet (an empty chunk)."""
        path = chunk_path(self.site.path, chunk.table, chunk.id)
        copy = self.staging / f'{chunk.table}.{chunk.id}.db'
        try:
            copy_database(path, copy, busy_timeout=self.site.busy_timeout)
        except sqlite3.OperationalError:
            if path.exists():
                raise
            _remove_database(copy)
            return None
        _refuse_stub(chunk, copy)
        return copy

    def confirm(self, manifest: dict[str, Any]) -> None:
        """Every object the manifest names is in the target at its size (by listing)."""
        prefixes = {f'backups/{manifest["name"]}/'}
        prefixes |= {f'chunks/{table}/' for table, chunks in manifest['tables'].items() if chunks}
        stored: dict[str, int] = {}
        for prefix in sorted(prefixes):
            stored.update(self.target.list(prefix))
        for item in _objects(manifest):
            if stored.get(item.key) != item.size:
                raise BackupError(
                    f'{item.key} is not in the target at {item.size} bytes '
                    f'(found {stored.get(item.key)}); no manifest was written'
                )


def run_backup(
    site: Site, target: Target | str | os.PathLike[str], *, replicas: bool = True
) -> BackupReport | None:
    """One backup of a site to a target, under the site's backup lease (None: another holds it)."""
    counted = _Counting(as_target(target))
    with alone(site) as beat:
        if beat is None:
            return None
        before = getattr(counted.target, 'requests', None)
        report = _Run(site, counted, replicas=replicas, beat=beat).run()
    if isinstance(before, int):  # a target that counts its own requests (S3: list pages)
        report.requests = counted.target.requests - before  # type: ignore[attr-defined]
    return report


_running: set[Path] = set()
_running_lock = threading.Lock()


@contextmanager
def alone(site: Site) -> Iterator[_Heartbeat | None]:
    """The site's backup lease, held and renewed for the body, or None if another holds it: for
    a backup, and for every call that must not run beside one."""
    where = site.path.resolve()
    with _running_lock:  # the lease is this site object's; two threads would share it
        mine = where not in _running
        if mine:
            _running.add(where)
    if not mine:
        yield None
        return
    try:
        with site.lease(LEASE, ttl=LEASE_TTL) as held:
            if not held:
                yield None
                return
            with _Heartbeat(site) as beat:
                yield beat
    finally:
        with _running_lock:
            _running.discard(where)


def _refuse_stub(chunk: _Chunk, copy: Path) -> None:
    """A stub where index.db records a chunk's own file: it holds none of the chunk's rows."""
    if is_stub(copy):
        raise BackupError(
            f'index.db records chunk {chunk.id} of {chunk.table!r} as local, and its file is a '
            'stub: its rows are in the backup target it was offloaded to, and this backup would '
            'not hold them. index.db is older than the files here (put back from a copy?): run '
            f'rebuild_index({chunk.table!r}), or `db rebuild {chunk.table}`, first'
        )


def _release() -> str:
    from hypersqlite import __version__

    return __version__


class _Heartbeat:
    """Renew the backup lease from a thread of its own while a run goes on, so one long step
    (a large upload on a slow link) never outlives it. It writes through its own connection to
    index.db, never the site's. `lost` is set if another process took the lease over."""

    def __init__(self, site: Site) -> None:
        self.site = site
        self.lost = threading.Event()
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._beat, name='backup-lease', daemon=True)

    def __enter__(self) -> _Heartbeat:
        self._thread.start()
        return self

    def __exit__(self, *exc: object) -> None:
        self._stop.set()
        self._thread.join()

    def _beat(self) -> None:
        owner, path = self.site._owner, self.site.path / INDEX
        while not self._stop.wait(LEASE_TTL / 5):
            expires = format_time(self.site.clock() + timedelta(seconds=LEASE_TTL))
            try:
                with closing(connect(path, busy_timeout=self.site.busy_timeout, wal=False)) as conn:
                    renewed = conn.execute(
                        'UPDATE "_lease" SET expires = ? WHERE name = ? AND owner = ?',
                        (expires, LEASE, owner),
                    ).rowcount
            except sqlite3.Error:
                continue  # busy past the timeout: the next beat, well inside the expiry
            if renewed != 1:
                self.lost.set()
                return


# ---------------------------------------------------------------- listing and verify


def backups(target: Target | str | os.PathLike[str]) -> list[Backup]:
    """The backups in a target that have a manifest, newest first."""
    target = as_target(target)
    found = []
    for key, _size in target.list('backups/'):
        parts = key.split('/')
        if len(parts) == 3 and parts[2] == MANIFEST:
            try:
                datetime.strptime(parts[1], STAMP)
            except ValueError:
                continue
            found.append(Backup(parts[1]))
    return sorted(found, key=lambda item: item.name, reverse=True)


def _named(target: Target, name: str | None) -> str:
    if name is not None:
        try:
            datetime.strptime(name, STAMP)
        except ValueError:
            raise BackupError(
                f'not a backup name: {name!r} (names look like 2026-12-15T18-00-00Z)'
            ) from None
        return name
    found = backups(target)
    if not found:
        raise BackupError('the target holds no backup')
    return found[0].name


def verify(
    target: Target | str | os.PathLike[str], name: str | None = None, *, full: bool = False
) -> VerifyReport:
    """Check one backup (default: the newest) against its manifest.

    Every object must be in the target at its size; with `full`, every byte is read and each
    object's content checked against its sha256.
    """
    target = as_target(target)
    name = _named(target, name)
    report = VerifyReport(name, full)
    with _scratch() as folder:
        manifest = _read_manifest(target, name, folder)
        objects = _objects(manifest)
        report.objects = len(objects)
        stored: dict[str, int] = {}
        prefixes = {f'backups/{name}/'} | {
            item.key.rsplit('/', 1)[0] + '/' for item in objects if item.key.startswith('chunks/')
        }
        for prefix in sorted(prefixes):
            stored.update(target.list(prefix))
        for item in objects:
            if item.key not in stored:
                report.missing.append(item.key)
            elif stored[item.key] != item.size:
                report.wrong_size.append(item.key)
            elif full:
                got = folder / 'object'
                out = folder / 'content'
                target.get(item.key, got)
                try:
                    sha, size = _unpack(got, out, item.packed)
                except zstd.ZstdError:
                    sha, size = '', -1
                got.unlink(missing_ok=True)
                out.unlink(missing_ok=True)
                if sha != item.sha256 or size != item.bytes:
                    report.wrong_checksum.append(item.key)
    return report


class _scratch:  # noqa: N801 - a context manager used as a function
    """A private temporary folder, removed afterwards."""

    def __enter__(self) -> Path:
        import tempfile

        self.path = Path(tempfile.mkdtemp(prefix='hypersqlite-backup-'))
        return self.path

    def __exit__(self, *exc: object) -> None:
        shutil.rmtree(self.path, ignore_errors=True)


# ---------------------------------------------------------------- restore


def _empty(path: Path) -> bool:
    """Whether a restore may go into `path`: absent, or a folder holding nothing but the
    `lost+found` a fresh volume has."""
    if not path.exists():
        return True
    if not path.is_dir():
        raise BackupError(f'{path} is not a directory')
    return all(
        entry.name == 'lost+found' or entry.name.startswith('.restore-') for entry in path.iterdir()
    )


def _not_empty(path: Path) -> str:
    """Why a restore refuses `path`: what it holds, and, where a restore stopped after it moved
    the table folders into place and before index.db (a hidden .restore-* folder holds that
    index.db still), what to do."""
    held = sorted(
        entry.name + ('/' if entry.is_dir() else '')
        for entry in path.iterdir()
        if entry.name != 'lost+found' and not entry.name.startswith('.restore-')
    )
    shown = ', '.join(held[:6]) + (f' and {len(held) - 6} more' if len(held) > 6 else '')
    message = f'{path} is not empty (it holds {shown}); restore goes only into an empty folder'
    if _half_restored(path):
        message += (
            '. It looks like a restore that did not finish: its table folders are in place and '
            'its index.db is not, so there is no store here. Move what it holds aside (the '
            'backup still holds the tables) and restore again'
        )
    return message


def _half_restored(path: Path) -> bool:
    """A restore stopped after it moved the table folders into place and before index.db: a
    hidden .restore-* folder holds that index.db still, and the folder's own index.db, if any,
    is another file (one that finished and was stopped before its cleanup left the same file
    under both names: a whole store)."""
    own = path / INDEX
    for left in path.glob('.restore-*'):
        staged = left / INDEX
        if staged.exists() and not (own.exists() and os.path.samefile(own, staged)):
            return True
    return False


def _unseal(conn: sqlite3.Connection) -> None:
    """Make a sealed chunk file active again: no bounds, no triggers (its row says live)."""
    with immediate(conn):
        names = conn.execute(
            "SELECT name FROM sqlite_schema WHERE type = 'trigger' "
            "AND name LIKE '\\_bounds\\_%' ESCAPE '\\'"
        ).fetchall()
        for (name,) in names:
            conn.execute(f'DROP TRIGGER {quote(name)}')
        conn.execute('DROP TABLE IF EXISTS _bounds')
        conn.execute("UPDATE _meta SET value = 'active' WHERE key = 'state'")


def restore(
    target: Target | str | os.PathLike[str],
    path: str | os.PathLike[str],
    name: str | None = None,
    *,
    bring_back: bool = False,
) -> RestoreReport:
    """Restore a backup (default: the newest) into `path`, which must hold no site.

    Every object is downloaded into a private folder inside `path` and checked against the
    manifest before it is used. The site is then repaired: no claims, leases or deferred
    files; each chunk from `live/` clean, a sealed one with exact bounds, a new version and no
    replica; each replica column agreeing with the files restored. Every table is checked.
    Only then do the table folders move into place, and index.db last: until it appears
    there is no site at `path`.

    A chunk the backup holds as offloaded stays so: its objects are confirmed in the target at
    their sizes, its stub is written, and the restored site records this target's address for
    it. With `bring_back` it is downloaded as every other is, and the site needs the target no
    more. A target of the application's own, which DuckDB cannot read, needs `bring_back`.
    """
    from hypersqlite.site import Site

    started = time.monotonic()
    target = as_target(target)
    site_path = Path(path).expanduser()
    if (site_path / INDEX).exists():
        if _half_restored(site_path):
            raise BackupError(_not_empty(site_path))
        raise BackupError(f'{site_path} holds a site; restore goes only into an empty one')
    if not _empty(site_path):
        raise BackupError(_not_empty(site_path))
    name = _named(target, name)
    created = not site_path.exists()
    site_path.mkdir(parents=True, exist_ok=True)
    for left in site_path.glob('.restore-*'):  # a restore that died before it was whole
        shutil.rmtree(left, ignore_errors=True)
    staging = site_path / f'.restore-{uuid.uuid4().hex[:12]}'
    staging.mkdir()
    moved: list[Path] = []
    try:
        manifest = _read_manifest(target, name, staging)
        report = RestoreReport(name, site_path)
        report.bytes, away = _download(target, manifest, staging, report, bring_back)
        _repair(staging, manifest, address_of(target), away)
        with Site.open(staging, create=False) as site:
            for table in site.hyper_tables():
                found = site.check(table)
                if not found.ok:
                    raise BackupError(f'restored table {table!r} does not check clean: {found}')
        for table in manifest['tables']:
            if (staging / table).exists():
                (staging / table).rename(site_path / table)
                moved.append(site_path / table)
                sync_folder(site_path / table)
        sync_folder(site_path)
        with closing(sqlite3.connect(staging / INDEX)) as conn:
            conn.execute('PRAGMA wal_checkpoint(TRUNCATE)')
        if Path(f'{staging / INDEX}-wal').exists():  # every connection closed checkpoints
            raise BackupError('the restored index.db is still open elsewhere')
        try:
            os.link(staging / INDEX, site_path / INDEX)  # never over a site made meanwhile
        except FileExistsError:
            raise BackupError(f'a site appeared at {site_path} during the restore') from None
        except OSError:
            if (site_path / INDEX).exists():
                raise BackupError(f'a site appeared at {site_path} during the restore') from None
            (staging / INDEX).rename(site_path / INDEX)
        sync_folder(site_path)
    except BaseException:
        if not (site_path / INDEX).exists():
            for folder in moved:
                shutil.rmtree(folder, ignore_errors=True)
        shutil.rmtree(staging, ignore_errors=True)
        if created and not (site_path / INDEX).exists():
            shutil.rmtree(site_path, ignore_errors=True)
        raise
    shutil.rmtree(staging, ignore_errors=True)
    report.seconds = time.monotonic() - started
    return report


def _records(index: Path) -> dict[tuple[str, str], Offloaded]:
    """The offloaded chunks an index copy records, by table and chunk id."""
    found: dict[tuple[str, str], Offloaded] = {}
    with closing(sqlite3.connect(chunk_uri(index, 'ro'), uri=True)) as conn:
        for (table,) in conn.execute('SELECT name FROM "_hyper"').fetchall():
            columns = {row[1] for row in conn.execute(f'PRAGMA table_info({quote(table)})')}
            if 'offloaded' not in columns:  # a backup an older release made
                continue
            for chunk, record in conn.execute(
                f'SELECT id, offloaded FROM {quote(table)} WHERE offloaded IS NOT NULL'
            ):
                found[table, str(uuid.UUID(bytes=chunk))] = Offloaded.parse(record)
    return found


def _download(
    target: Target,
    manifest: dict[str, Any],
    staging: Path,
    report: RestoreReport,
    bring_back: bool,
) -> tuple[int, set[tuple[str, str]]]:
    """Every object, into the staging folder, each checked against the manifest; and the chunks
    left in the target, as (table, id), their objects confirmed there."""
    got = staging / '.object'
    total = 0

    def fetch(item: _Object, into: Path) -> None:
        nonlocal total
        try:
            target.get(item.key, got)
        except FileNotFoundError:
            raise BackupError(f'{item.key} is missing from the target') from None
        total += got.stat().st_size
        try:
            sha, size = _unpack(got, into, item.packed)
        except zstd.ZstdError as error:
            raise BackupError(f'{item.key} is not a zstd object: {error}') from None
        got.unlink()
        if sha != item.sha256 or size != item.bytes:
            into.unlink(missing_ok=True)
            raise BackupError(f'{item.key} does not match its checksum in the manifest')

    fetch(_Object.of(manifest['index']), staging / INDEX)
    records = _records(staging / INDEX)
    if records and not bring_back and address_of(target) is None:
        raise BackupError(
            f'the backup holds {len(records)} offloaded chunks, and DuckDB cannot read '
            f'{type(target).__name__}: restore with bring_back=True, which downloads them'
        )
    away: set[tuple[str, str]] = set()
    for table, chunks in manifest['tables'].items():
        folder = staging / table
        folder.mkdir()
        for chunk in chunks:
            report.chunks += 1
            report.live += not chunk['shared']
            record = records.get((table, chunk['id']))
            if record is not None and not bring_back:
                for item in (_Object.of(record.object), _Object.of(record.replica)):
                    if (found := target.head(item.key)) != item.size:
                        raise BackupError(
                            f'{item.key} holds the rows of an offloaded chunk, and is not in the '
                            f'target at {item.size} bytes (found {found})'
                        )
                away.add((table, chunk['id']))
                report.offloaded += 1
                continue
            if record is not None:  # the record's objects, whatever release made this backup
                fetch(_Object.of(record.object), folder / f'{chunk["id"]}.db')
                fetch(_Object.of(record.replica), folder / f'{chunk["id"]}.v{record.version}.pq')
                report.replicas += 1
                continue
            if chunk['object'] is not None:
                fetch(_Object.of(chunk['object']), folder / f'{chunk["id"]}.db')
            if chunk['replica'] is not None:
                into = folder / f'{chunk["id"]}.v{chunk["version"]}.pq'
                fetch(_Object.of(chunk['replica']), into)
                report.replicas += 1
    return total, away


def _repair(
    staging: Path,
    manifest: dict[str, Any],
    address: dict[str, Any] | None,
    away: set[tuple[str, str]],
) -> None:
    """Make a downloaded site the engine's own, with no past owners (in the staging folder)."""
    index = open_index(staging / INDEX)
    try:
        with immediate(index):
            for table in ('_claim', '_lease', '_deferred', '_stub'):
                index.execute(f'DELETE FROM {quote(table)}')
            index.execute('DELETE FROM "_backup" WHERE key = \'offload\'')
            if away:  # this target holds them, whatever the backed-up site called it
                index.execute(
                    'INSERT INTO "_backup" (key, value) VALUES (\'offload\', ?)',
                    (json.dumps(address, sort_keys=True),),
                )
        hyper = [row[0] for row in index.execute('SELECT name FROM "_hyper" ORDER BY name')]
        if sorted(hyper) != sorted(manifest['tables']):
            raise BackupError('the manifest and its index copy name different hyper tables')
        for table in hyper:
            info = load_hyper(index, table)
            entries = {chunk['id']: chunk for chunk in manifest['tables'][table]}
            rows = index.execute(
                f'SELECT id, state, version FROM {quote(table)} ORDER BY id'
            ).fetchall()
            if {str(uuid.UUID(bytes=row[0])) for row in rows} != set(entries):
                raise BackupError(f'the manifest and its index copy disagree on {table!r}')
            for chunk_bytes, state, version in rows:
                chunk_id = uuid.UUID(bytes=chunk_bytes)
                entry = entries[str(chunk_id)]
                path = chunk_path(staging, table, chunk_id)
                if (table, str(chunk_id)) in away:
                    assert address is not None
                    stub = stub_of(index, info, chunk_id, address)
                    assert stub is not None
                    write_stub(path, info, stub)
                    write_marker(replica_path(staging, table, chunk_id, version), chunk_id)
                    index.execute(
                        f'UPDATE {quote(table)} SET replica = version WHERE id = ?', (chunk_bytes,)
                    )
                    continue
                if _bring_back(index, table, chunk_id):
                    entry = {**entry, 'shared': True, 'replica': True}
                _repair_chunk(index, info, chunk_id, state, version, entry, path)
        _set_parent(index, manifest['name'], manifest['id'])
    finally:
        index.close()


def _bring_back(index: sqlite3.Connection, table: str, chunk_id: uuid.UUID) -> bool:
    """Record a chunk whose file was downloaded as local; whether it had been offloaded."""
    with immediate(index):
        return (
            index.execute(
                f'UPDATE {quote(table)} SET offloaded = NULL '
                'WHERE id = ? AND offloaded IS NOT NULL',
                (chunk_id.bytes,),
            ).rowcount
            == 1
        )


def _repair_chunk(
    index: sqlite3.Connection,
    info: HyperInfo,
    chunk_id: uuid.UUID,
    state: str,
    version: int,
    entry: dict[str, Any],
    path: Path,
) -> None:
    """One chunk: its file the engine's own, its tracking row agreeing with the file."""
    name = quote(info.name)
    if not path.exists():
        if state == 'sealed':
            raise BackupError(f'sealed chunk {chunk_id} of {info.name!r} has no object')
        with immediate(index):
            index.execute(
                f'UPDATE {name} SET dirty = 0, replica = NULL WHERE id = ?', (chunk_id.bytes,)
            )
        return
    with closing(sqlite3.connect(path, isolation_level=None)) as conn:
        if conn.execute('PRAGMA auto_vacuum').fetchone()[0] != 2:
            raise BackupError(f'chunk {chunk_id} of {info.name!r} is not incremental auto-vacuum')
        conn.execute('PRAGMA journal_mode = WAL')
        sealed_file = meta_state(conn) == 'sealed'
        if entry['shared']:
            replica = entry['replica'] is not None
            with immediate(index):
                index.execute(
                    f'UPDATE {name} SET dirty = 0, replica = ? WHERE id = ?',
                    (version if replica else None, chunk_id.bytes),
                )
            for statement in trigger_ddl(info.name, info.stats):
                conn.execute(statement)
            return
        if state != 'sealed':
            if sealed_file:  # sealed after the index copy: back to what its row says
                _unseal(conn)
            with immediate(index):
                index.execute(
                    f'UPDATE {name} SET dirty = 0, replica = NULL WHERE id = ?', (chunk_id.bytes,)
                )
            return
        if not sealed_file:
            seal(conn, info)
        rebound(conn, info)  # bounds exact, from its rows
        for statement in trigger_ddl(info.name, info.stats):
            conn.execute(statement)
        bounds = read_bounds(conn) or {}
        (rows,) = conn.execute(f'SELECT count(*) FROM {name}').fetchone()
        size = live_size(conn)
        sets, params = _bounds_update(info, bounds)
        with immediate(index):
            index.execute(
                f'UPDATE {name} SET {sets}, dirty = 0, version = ?, replica = NULL, rows = ?, '
                'bytes = ? WHERE id = ?',
                [*params, version + 1, rows, size, chunk_id.bytes],
            )


# ---------------------------------------------------------------- probe


def probe(target: Target | str | os.PathLike[str]) -> ProbeReport:
    """Prove that put, head, list and get work on a target, and say whether delete is allowed.

    Writes one small object of its own under `probe/`, and deletes it if it may.
    """
    target = as_target(target)
    report = ProbeReport()
    key = f'probe/{datetime.now(UTC).strftime(STAMP)}-{uuid.uuid4().hex[:12]}.txt'
    body = f'hypersqlite probe {uuid.uuid4()}\n'.encode()
    with _scratch() as folder:
        source = folder / 'probe.txt'
        source.write_bytes(body)
        back = folder / 'back.txt'

        def put() -> bool:
            target.put(key, source)
            return True

        def get() -> bool:
            target.get(key, back)
            return back.read_bytes() == body

        steps: list[tuple[str, Callable[[], bool]]] = [
            ('put', put),
            ('head', lambda: target.head(key) == len(body)),
            ('list', lambda: (key, len(body)) in list(target.list('probe/'))),
            ('get', get),
        ]
        for label, step in steps:
            try:
                ok = step()
            except Exception as error:  # noqa: BLE001 - every failure is the report's to say
                report.errors[label] = f'{type(error).__name__}: {error}'
                ok = False
            setattr(report, label, ok)
            if label == 'put' and not ok:
                return report
        try:
            target.delete(key)
            report.delete = target.head(key) is None
        except Exception as error:  # noqa: BLE001
            report.errors['delete'] = f'{type(error).__name__}: {error}'
    return report
