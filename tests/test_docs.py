# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""The README's quickstart, and the guide's example of a head pointer, run as written."""

import os
import re
from pathlib import Path

README = Path(__file__).parent.parent / 'README.md'
GUIDE = Path(__file__).parent.parent / 'docs' / 'guide.md'


def test_readme_quickstart_runs(tmp_path: Path, monkeypatch) -> None:
    code = re.search(r'```python\n(.*?)```', README.read_text(), re.S)
    assert code is not None
    monkeypatch.chdir(tmp_path)
    exec(compile(code.group(1), str(README), 'exec'), {})  # noqa: S102 - our own README
    assert (tmp_path / 'data' / 'site' / 'index.db').exists() and os.listdir(tmp_path / 'data')


def test_guide_head_pointer_example_runs(tmp_path: Path, monkeypatch) -> None:
    text = GUIDE.read_text()
    section = text[text.index('## What is current: a head pointer') :]
    section = section[: section.index('\n## ', 1)]
    code, parts, latest = re.findall(r'```python\n(.*?)```', section, re.S)
    monkeypatch.chdir(tmp_path)
    found: dict = {}
    exec(compile(code, str(GUIDE), 'exec'), found)  # noqa: S102 - our own guide
    db = found['Store']('data/site', found['Artifact'], found['Version'])
    try:
        page = db.get(found['Artifact'], 'wiki://project/home')
        theirs = db.get(found['Version'], page.head)
        assert theirs.body == b'their edit'
        assert found['save_unless_moved'](db, page, theirs.parent, b'stale') is None  # refused
        kept = found['save_unless_moved'](db, page, page.head, b'from the head')
        assert kept is not None and db.get(found['Artifact'], page.locator).head == kept.id
        page = db.get(found['Artifact'], page.locator)
        Version = found['Version']
        lost = db.insert(Version(artifact=page.id, parent=page.head, body=b'no pointer yet'))
        found['repair'](db, page)
        assert db.get(found['Artifact'], page.locator).head == lost.id
        current = db.all(found['Artifact'].where())
        one = db.all(Version.where(Version.id.isin([art.head for art in current])))
        read = {'db': db, 'Version': Version, 'current': current}
        exec(compile(parts, str(GUIDE), 'exec'), read)  # noqa: S102 - a listing in parts
        assert read['heads'] == one == [lost]
        listed = {'db': db, 'Version': Version, 'ids': [page.id]}
        exec(compile(latest, str(GUIDE), 'exec'), listed)  # noqa: S102 - the list read
        assert listed['latest'] == {page.id: lost}
    finally:
        db.close()
