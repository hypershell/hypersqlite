# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""Every worked example runs against the package and exits 0 (each checks itself)."""

import json
import os
import socket
import subprocess
import sys
import time
import urllib.request
from pathlib import Path

import pytest

ALL = sorted((Path(__file__).parent.parent / 'examples').glob('*.py'))
EXAMPLES = [p for p in ALL if not p.read_text().startswith('# /// script')]  # programs: below
TASKS = Path(__file__).parent.parent / 'examples' / 'tasks.py'


@pytest.mark.parametrize('script', EXAMPLES, ids=lambda p: p.stem)
def test_example_runs(script: Path) -> None:
    done = subprocess.run([sys.executable, str(script)], capture_output=True, text=True)
    assert done.returncode == 0, done.stdout[-2000:] + done.stderr[-2000:]


def test_the_one_file_service(tmp_path: Path) -> None:
    """examples/tasks.py: seed, grant, sign, serve on a local port, and query it."""
    with socket.socket() as probe:
        probe.bind(('127.0.0.1', 0))
        port = probe.getsockname()[1]
    environ = {
        **os.environ,
        'TASKS_DATABASE_PATH': str(tmp_path / 'site'),
        'TASKS_SERVER_KEY': str(tmp_path / 'server-key.pem'),
        'TASKS_SERVER_PORT': str(port),
    }

    def tasks(*argv: str) -> str:
        done = subprocess.run(
            [sys.executable, str(TASKS), *argv], capture_output=True, text=True, env=environ
        )
        assert done.returncode == 0, done.stdout[-2000:] + done.stderr[-2000:]
        return done.stdout

    assert tasks('seed', '300') == 'inserted 300 tasks\n'
    tasks('role', 'add', 'ada', 'owner')
    tasks('role', 'add', 'grace', 'analyst')
    assert 'task: 1 chunks' in tasks('db', 'chunks', 'task')
    assert 'rows: id >= id(now - 90d)' in tasks('role', 'show', 'analyst')
    ada, grace = tasks('token', 'ada').strip(), tasks('token', 'grace').strip()

    server = subprocess.Popen(
        [sys.executable, str(TASKS), 'serve'],
        env=environ,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )

    def fetch(path: str, token: str) -> bytes:
        headers = {'Authorization': f'Bearer {token}'}
        url = f'http://127.0.0.1:{port}{path}'
        with urllib.request.urlopen(urllib.request.Request(url, headers=headers)) as found:
            return found.read()

    try:
        for _ in range(100):
            try:
                summary = json.loads(fetch('/summary', ada))
                break
            except OSError:
                time.sleep(0.1)
        else:
            raise AssertionError('the server did not answer')
        everyone = json.loads(fetch('/summary', grace))
        assert 0 < sum(r['n'] for r in summary) < sum(r['n'] for r in everyone) == 300
        rows = [json.loads(line) for line in fetch('/task?status=failed&size=3', ada).splitlines()]
        assert len(rows) == 3 and {r['owner'] for r in rows} == {'ada'}
        rows = [json.loads(line) for line in fetch('/task?size=3', grace).splitlines()]
        assert all(r.keys() == {'id', 'status', 'duration'} for r in rows)
    finally:
        server.terminate()
        server.wait(timeout=10)
