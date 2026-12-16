# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""A new chunk's file appears under its name only once its table exists: a reader in another
connection sees no file (an empty chunk) or a whole one, never a file without its table."""

from __future__ import annotations

import errno
import os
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
