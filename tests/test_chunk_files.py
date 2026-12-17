# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""A new chunk's file appears under its name only once its table exists: a reader in another
connection sees no file (an empty chunk) or a whole one, never a file without its table."""

from __future__ import annotations

import errno
import os
import stat
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from hypersqlite import Col, Hyper, Indexed, Store
from hypersqlite import chunk as chunk_module


class Ev(Hyper, rotate='1G', grace='0s'):
    tag: Indexed[str]
    n: Col[int]


def leftovers(folder: Path) -> list[Path]:
    return [path for path in folder.iterdir() if path.name.endswith('.creating')]


def test_a_read_while_a_new_chunk_is_made_finds_no_missing_table(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    writer = Store(tmp_path / 'site', Ev)
    reader = Store(tmp_path / 'site', Ev)  # another connection, as another process would be
    try:
        writer.engine.site.rotate('ev')  # a new active chunk: registered, no file yet
        real = chunk_module.ensure_schema
        seen: list[object] = []
        started = []

        def during(conn, info, chunk_id):  # noqa: ANN001, ANN202
            if not started:  # the writer, building the new chunk's table: the reader reads now
                started.append(True)
                seen.append(reader.all(Ev.where(Ev.tag == 'a').newest(5)))
            return real(conn, info, chunk_id)

        monkeypatch.setattr(chunk_module, 'ensure_schema', during)
        writer.insert(Ev(tag='a', n=1))
        assert seen == [[]]
        assert [ev.n for ev in reader.all(Ev.where(Ev.tag == 'a').newest(5))] == [1]
        assert leftovers(tmp_path / 'site' / 'ev') == []
        assert writer.engine.site.check('ev').ok
    finally:
        reader.close()
        writer.close()


def test_two_connections_making_one_chunk_leave_one_whole_file(tmp_path: Path) -> None:
    first = Store(tmp_path / 'site', Ev)
    second = Store(tmp_path / 'site', Ev)
    try:
        new = first.engine.site.rotate('ev')
        second.engine.site._ensure_file('ev', new)  # the second makes it: the reader's path
        first.insert(Ev(tag='a', n=1))  # the first finds it made
        second.insert(Ev(tag='b', n=2))
        rows = first.all(Ev.where(Ev.n >= 0).newest(5))
        assert sorted(ev.n for ev in rows) == [1, 2]
        assert leftovers(tmp_path / 'site' / 'ev') == []
    finally:
        second.close()
        first.close()


def test_without_hard_links_a_chunk_is_made_in_place(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def no_links(src: object, dst: object) -> None:
        raise OSError(errno.EPERM, 'no hard links here')

    monkeypatch.setattr(os, 'link', no_links)
    with Store(tmp_path / 'site', Ev) as db:
        db.engine.site.rotate('ev')
        db.insert(Ev(tag='a', n=1))
        assert [ev.n for ev in db.all(Ev.where(Ev.tag == 'a').newest(5))] == [1]
        assert leftovers(tmp_path / 'site' / 'ev') == []


def test_check_leaves_a_chunk_being_made_alone(tmp_path: Path) -> None:
    with Store(tmp_path / 'site', Ev) as db:
        db.insert(Ev(tag='a', n=1))
        made = tmp_path / 'site' / 'ev' / '.019b0000-0000-7000-8000-000000000000.db.ab12.creating'
        made.write_bytes(b'')
        report = db.engine.site.check('ev')
        assert report.orphans == []
        assert report.ok


def test_a_filesystem_that_refuses_to_sync_a_folder_still_makes_chunks(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A folder's sync is passed over where the filesystem refuses it, for a chunk's folder as
    for a backup's: one rule (chunk.sync_folder)."""
    real_open, real_fsync = os.open, os.fsync

    def refusing_open(path: object, flags: int, *args: object, **kwargs: object) -> int:
        if flags == os.O_RDONLY and not kwargs and os.path.isdir(path):  # type: ignore[arg-type]
            raise OSError(errno.EACCES, 'no folders opened here')
        return real_open(path, flags, *args, **kwargs)  # type: ignore[arg-type]

    def refusing_fsync(fd: int) -> None:  # of a folder: a file's is still synced
        if stat.S_ISDIR(os.fstat(fd).st_mode):
            raise OSError(errno.EINVAL, 'no fsync of a folder here')
        real_fsync(fd)

    for name, patch in (('open', refusing_open), ('fsync', refusing_fsync)):
        with monkeypatch.context() as patched:
            patched.setattr(os, name, patch)
            with Store(tmp_path / name, Ev) as db:
                db.engine.site.rotate('ev')
                db.insert(Ev(tag='a', n=1))
                assert [ev.n for ev in db.all(Ev.where(Ev.tag == 'a'))] == [1]
                assert db.backup(tmp_path / f'{name}-backups') is not None


def test_a_second_name_left_after_the_link_is_removed_where_safe(tmp_path: Path) -> None:
    """A maker that dies after the link and before it removes the hidden name leaves a second
    name of the chunk's file, holding its rows. check(repair=True) removes it, and gc removes
    it with the chunk; a hidden name that is not the chunk's file, whose maker may be at work
    still, is left alone."""
    with Store(tmp_path / 'site', Ev) as db:
        site = db.engine.site
        db.insert(Ev(tag='a', n=1))
        (chunk,) = (tmp_path / 'site' / 'ev').glob('*.db')
        folder = chunk.parent
        second = folder / f'.{chunk.name}.0a1b2c3d4e5f.creating'
        os.link(chunk, second)
        at_work = folder / f'.{chunk.name}.ffeeddccbbaa.creating'
        at_work.write_bytes(b'')
        report = site.check('ev')
        assert report.ok and report.orphans == [] and report.removed == []
        assert second.exists() and at_work.exists()
        report = site.check('ev', repair=True)
        assert report.removed == [second] and not second.exists() and at_work.exists()
        os.link(chunk, second)  # left again, then the chunk is dropped
        site.rotate('ev')
        db.maintain()
        site.drop_before('ev', datetime.now(UTC) + timedelta(hours=1))
        site.gc()
        assert not chunk.exists() and not second.exists()
        assert at_work.exists()  # not the chunk's file: it holds no rows (layout.md)
        assert [ev.n for ev in db.all(Ev.where(Ev.n >= 0))] == []
