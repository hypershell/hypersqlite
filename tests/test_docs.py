# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""The README's quickstart runs as written."""

import os
import re
from pathlib import Path

README = Path(__file__).parent.parent / 'README.md'


def test_readme_quickstart_runs(tmp_path: Path, monkeypatch) -> None:
    code = re.search(r'```python\n(.*?)```', README.read_text(), re.S)
    assert code is not None
    monkeypatch.chdir(tmp_path)
    exec(compile(code.group(1), str(README), 'exec'), {})  # noqa: S102 - our own README
    assert (tmp_path / 'data' / 'site' / 'index.db').exists() and os.listdir(tmp_path / 'data')
