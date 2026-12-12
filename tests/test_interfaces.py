# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""Every interface proposal's worked examples run against its prototype and exit 0."""

import subprocess
import sys
from pathlib import Path

import pytest

EXAMPLES = sorted((Path(__file__).parent.parent / 'interfaces').glob('*/examples/*.py'))


@pytest.mark.parametrize('script', EXAMPLES, ids=lambda p: f'{p.parent.parent.name}/{p.stem}')
def test_example_runs(script: Path) -> None:
    done = subprocess.run([sys.executable, str(script)], capture_output=True, text=True)
    assert done.returncode == 0, done.stdout[-2000:] + done.stderr[-2000:]
