# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""A process killed at any line of a drop, of gc putting the stubs in, of a chunk brought back,
or of a change of address leaves every row readable, `check` able to say what is left, and the
same call, run again, able to finish.

Each case is a child of this script: it copies a prepared site, runs one call with a trace that
sends SIGKILL to its own process at the first time a given line is about to run, and a second
child then opens what is left. The script itself opens no DuckDB before it forks.
"""

from __future__ import annotations

import os
import shutil
import signal
import subprocess
import sys
import traceback
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest

CALLS = ['offload', 'gc', 'restore', 'restore-early', 'retarget']
# The functions a kill may fall in: the calls' own, and what they use to write.
WHERE = {
    'offload.py': None,
    'stub.py': None,
    'site.py': {'gc', '_swap_stub', '_stubbed', '_emptied', '_queue_stub', '_defer'},
    'catalog.py': {'raise_stamp', 'guard_offloaded', 'immediate'},
}
# Of these every line is a case. Of the rest, which write nothing a reader sees, one in twelve is,
# or every one with HYPERSQLITE_CRASH_EVERY_LINE set.
WRITES = {
    'drop', '_record', '_put_back', 'replace_file', 'retarget', 'gc', '_swap_stub', '_queue_stub',
    '_defer', 'raise_stamp', 'guard_offloaded', 'immediate',
}  # fmt: skip
WORKERS = min(4, os.cpu_count() or 1)


@pytest.mark.parametrize('call', CALLS)
def test_a_kill_at_every_line(call: str, tmp_path: Path) -> None:
    done = subprocess.run(
        [sys.executable, __file__, call, str(tmp_path)], capture_output=True, text=True
    )
    assert done.returncode == 0, done.stdout[-3000:] + done.stderr[-3000:]
    killed = int(done.stdout.split()[-1])
    assert killed >= 30, done.stdout


# ---------------------------------------------------------------- the child


def open_store(folder: Path, late: float = 0) -> Any:
    from world import Clock, Host, Task

    from hypersqlite import Store

    clock = Clock()
    clock.advance(days=3, hours=late)
    db = Store(folder / 'site', Host, Task, clock=clock)
    db.engine.table('task').set_policy(columnar_after='1s', offload_after='1 chunks')
    return db


def rows(db: Any) -> list[Any]:
    from world import Task

    return db.all(Task.where().newest(10**6))


def prepare(folder: Path, call: str) -> None:
    """A site just before the call: backed up, and for all but `offload` with chunks dropped."""
    from world import build

    world = build(folder, hours=3, per_hour=4)
    world.close()
    db = open_store(folder)
    db.maintain()
    db.backup(folder / 'target')
    if call != 'offload':
        assert len(db.offload(folder / 'target').offloaded) == 2
    if call in ('restore', 'retarget'):
        db.engine.gc()
    if call == 'retarget':
        (folder / 'target').rename(folder / 'moved')
    db.close()


def oldest(db: Any) -> Any:
    return db.engine.site.plan('task').chunks[0].id


def run(folder: Path, call: str) -> None:
    from world import Task

    db = open_store(folder)
    match call:
        case 'offload':
            db.offload(folder / 'target')
        case 'gc':
            db.engine.gc()
        case 'restore' | 'restore-early':
            db.restore_chunk(Task, oldest(db))
        case 'retarget':
            db.retarget(folder / 'moved')
    db.close()


def verify(folder: Path, call: str, want: list[tuple[Any, ...]]) -> None:
    """What the dead process left: every row is read, and the call finishes when run again."""
    from world import Task

    from hypersqlite.chunk import replica_path
    from hypersqlite.remote import address_of_site
    from hypersqlite.stub import is_marker, is_stub

    db = open_store(folder, late=1)  # its lease has lapsed
    site = db.engine.site
    address = address_of_site(site)
    if call == 'retarget' and address and not address['path'].endswith('moved'):
        db.retarget(folder / 'moved')  # until then the address is one with nothing at it
    assert [astuple(row) for row in rows(db)] == want
    found = db.engine.check()['task']
    chunks = site.plan('task').chunks
    away = [ref for ref in chunks if ref.remote]
    assert not (found.missing or found.dirty or found.bad_bounds or found.stubs), found
    assert found.offloaded == len(away)
    left = {
        ref.id
        for ref in away
        if not is_stub(ref.path)
        or not is_marker(replica_path(site.path, 'task', ref.id, ref.version))
    }
    assert left == {*found.unswapped, *found.unstubbed}, found
    assert not found.orphans, found
    match call:
        case 'offload':
            db.offload(folder / 'target')
        case 'restore' | 'restore-early':
            assert db.restore_chunk(Task, oldest(db)) is True
        case 'retarget':
            db.retarget(folder / 'moved')
    db.engine.check(repair=True)
    db.engine.gc()
    found = db.engine.check()['task']
    assert found.ok and not found.unswapped and not found.unstubbed, found
    assert found.offloaded == (1 if call.startswith('restore') else 2)
    assert [astuple(row) for row in rows(db)] == want
    assert not [p for p in (folder / 'site').rglob('.*') if p.name.endswith('.staged')]
    db.close()


def astuple(row: Any) -> tuple[Any, ...]:
    import msgspec

    return msgspec.structs.astuple(row)


def traced(work: Callable[[], None], line: tuple[str, int] | None, seen: list[Any]) -> None:
    """Run work; kill this process when `line` is about to run, or list the lines that do."""

    def local(frame: Any, event: str, arg: Any) -> Any:
        if event == 'line':
            here = (Path(frame.f_code.co_filename).name, frame.f_lineno)
            if here == line:
                os.kill(os.getpid(), signal.SIGKILL)
            here = (*here, frame.f_code.co_name)
            if line is None and here not in seen:
                seen.append(here)
        return local

    def trace(frame: Any, event: str, arg: Any) -> Any:
        path = frame.f_code.co_filename
        if 'hypersqlite' not in path or (name := Path(path).name) not in WHERE:
            return None
        only = WHERE[name]
        return local if only is None or frame.f_code.co_name in only else None

    sys.settrace(trace)
    try:
        work()
    finally:
        sys.settrace(None)


def fork(work: Callable[[], None]) -> int:
    """Run work in a child process; its id."""
    sys.stdout.flush()
    child = os.fork()
    if child == 0:
        status = 1
        try:
            work()
            status = 0
        except BaseException:
            traceback.print_exc()
        finally:
            sys.stdout.flush()
            sys.stderr.flush()
            os._exit(status)
    return child


def ended(child: int) -> int:
    """A child's exit status, or minus the signal that ended it."""
    return os.waitstatus_to_exitcode(os.waitpid(child, 0)[1])


def forked(work: Callable[[], None]) -> int:
    return ended(fork(work))


def main(call: str, folder: Path) -> None:
    import json

    os.environ['HYPERSQLITE_AUTO_MAINTAIN'] = '0'
    made, listed, stored = folder / 'made', folder / 'lines.json', folder / 'rows'
    assert forked(lambda: prepare(made, call)) == 0

    def record() -> None:
        import pickle

        shutil.copytree(made, folder / 'dry')
        seen: list[Any] = []
        traced(lambda: run(folder / 'dry', call), None, seen)
        listed.write_text(json.dumps(seen))
        db = open_store(folder / 'dry')
        stored.write_bytes(pickle.dumps([astuple(row) for row in rows(db)]))
        db.close()

    assert forked(record) == 0
    import pickle

    want = pickle.loads(stored.read_bytes())
    lines = [tuple(line) for line in json.loads(listed.read_text())]
    if not os.environ.get('HYPERSQLITE_CRASH_EVERY_LINE'):
        lines = [line for n, line in enumerate(lines) if line[2] in WRITES or n % 12 == 0]

    def cases(share: int) -> None:
        for number, (*at, name) in list(enumerate(lines))[share::WORKERS]:
            case, line = folder / f'case-{number}', (at[0], at[1])
            shutil.copytree(made, case)
            status = forked(lambda case=case, line=line: traced(lambda: run(case, call), line, []))
            assert status == -signal.SIGKILL, (line, status)
            status = forked(lambda case=case: verify(case, call, want))
            assert status == 0, f'killed at {line}, in {name}: what was left does not hold'
            shutil.rmtree(case)

    workers = [fork(lambda share=share: cases(share)) for share in range(WORKERS)]
    assert [ended(worker) for worker in workers] == [0] * WORKERS
    print(f'{call}: killed at', len(lines))


if __name__ == '__main__':
    main(sys.argv[1], Path(sys.argv[2]))
