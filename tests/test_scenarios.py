# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""Every runnable scenario script runs and agrees with its oracle (sketches are left out)."""

import subprocess
import sys
from pathlib import Path

import pytest

FOLDER = Path(__file__).parent.parent / 'interfaces' / 'scenarios'
SCRIPTS = sorted(
    path
    for path in FOLDER.glob('*.py')
    if not path.name.startswith('_') and not path.stem.endswith('_sketch')
)


def test_the_sheet_has_scripts() -> None:
    assert {p.stem for p in SCRIPTS} >= {'scoping', 'rows', 'lookup', 'update', 'aggregates'}


@pytest.mark.parametrize('script', SCRIPTS, ids=lambda p: p.stem)
def test_scenario_runs(script: Path) -> None:
    done = subprocess.run([sys.executable, str(script)], capture_output=True, text=True, cwd=FOLDER)
    assert done.returncode == 0, done.stdout[-2000:] + done.stderr[-2000:]
