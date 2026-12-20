# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""A check of a store opened by one process alone (`exclusive=True`) on a given filesystem.

Not an experiment with a recorded result: a script to run on the filesystem in question (a
network home, a parallel scratch, a project space) before anything is promised there. It makes
a store in the folder named, then, in rounds:

1. **writes**: a child process opens the store with `exclusive=True` and inserts rows in
   batches, through rotations, writing each committed batch's last value to a log after the
   commit returns;
2. **a second process**: while the child holds the store, this process tries to open it both
   ways, and must be refused at once;
3. **a kill**: the child is killed (SIGKILL) at a random moment mid-write;
4. **a reopen**: this process opens the store with `exclusive=True` (timing how long the lock
   takes to come back), reads every row, runs `check()`, and compares: every batch the child
   logged as committed must be there whole, no batch partly, and nothing twice.

It prints one line a round and a summary, and exits 1 on any failure. Usage:

    uv run python experiments/exclusive_check.py /path/on/the/filesystem [rounds] [seconds]

`rounds` (5) is how many kills; `seconds` (10) the most a child writes before it is killed.
The folder `exclusive-check` is made under the path and removed at the end unless a round
failed (it is kept for a look).
"""

import json
import os
import random
import shutil
import signal
import subprocess
import sys
import time
from pathlib import Path

from hypersqlite import Col, Hyper, Indexed, Stat, Store
from hypersqlite.errors import HyperError

CHILD = """
import os, sys
from hypersqlite import Col, Hyper, Indexed, Stat, Store

class Row(Hyper, rotate='1M'):
    batch: Stat[int, Indexed]
    n: Col[int]
    pad: Col[str]

site, log, first = sys.argv[1], sys.argv[2], int(sys.argv[3])
with Store(site, Row, exclusive=True) as db, open(log, 'a') as out:
    print('held', flush=True)
    batch = first
    while True:
        db.insert_many([Row(batch=batch, n=i, pad='x' * 200) for i in range(50)])
        out.write(f'{batch}\\n')
        out.flush()
        os.fsync(out.fileno())
        batch += 1
"""

PROBE = """
import sys, time
from hypersqlite import Col, Hyper, Indexed, Stat, Store
from hypersqlite.errors import HyperError

class Row(Hyper, rotate='1M'):
    batch: Stat[int, Indexed]
    n: Col[int]
    pad: Col[str]

start = time.monotonic()
try:
    Store(sys.argv[1], Row, exclusive=sys.argv[2] == 'exclusive').close()
    print('opened')
except HyperError:
    print(f'refused {time.monotonic() - start:.2f}')
"""


class Row(Hyper, rotate='1M'):
    batch: Stat[int, Indexed]
    n: Col[int]
    pad: Col[str]


def probe(site: Path, mode: str) -> str:
    done = subprocess.run(
        [sys.executable, '-c', PROBE, str(site), mode], capture_output=True, text=True
    )
    return done.stdout.strip() or done.stderr.strip().splitlines()[-1]


def main() -> int:
    base = Path(sys.argv[1])
    rounds = int(sys.argv[2]) if len(sys.argv) > 2 else 5
    seconds = float(sys.argv[3]) if len(sys.argv) > 3 else 10.0
    work = base / 'exclusive-check'
    shutil.rmtree(work, ignore_errors=True)
    work.mkdir(parents=True)
    site, log = work / 'site', work / 'committed.log'
    rng = random.Random()
    failures = []
    results = []
    first = 0
    for round_ in range(1, rounds + 1):
        child = subprocess.Popen(
            [sys.executable, '-c', CHILD, str(site), str(log), str(first)],
            stdout=subprocess.PIPE,
            text=True,
        )
        assert child.stdout is not None
        if child.stdout.readline().strip() != 'held':
            failures.append(f'round {round_}: the child did not open the store')
            child.kill()
            break
        time.sleep(rng.uniform(0.5, 1.0))
        refused = {mode: probe(site, mode) for mode in ('ordinary', 'exclusive')}
        time.sleep(rng.uniform(0, max(0.0, seconds - 1.0)))
        child.send_signal(signal.SIGKILL)
        child.wait()
        logged = [int(line) for line in log.read_text().split()] if log.exists() else []
        started = time.monotonic()
        try:
            with Store(site, Row, exclusive=True) as db:
                held = time.monotonic() - started
                rows = db.all(Row.where())
                report = db.check()
        except HyperError as error:
            failures.append(f'round {round_}: reopen refused: {error}')
            break
        by_batch: dict[int, list[int]] = {}
        for row in rows:
            by_batch.setdefault(row.batch, []).append(row.n)
        partial = [b for b, ns in by_batch.items() if sorted(ns) != list(range(50))]
        missing = [b for b in logged if b not in by_batch]
        line = {
            'round': round_,
            'rows': len(rows),
            'batches': len(by_batch),
            'logged': len(logged),
            'reopen_s': round(held, 3),
            'check_ok': report.ok,
            'second_ordinary': refused['ordinary'],
            'second_exclusive': refused['exclusive'],
            'partial': partial,
            'missing': missing,
        }
        print(json.dumps(line), flush=True)
        results.append(line)
        if partial or missing or not report.ok:
            failures.append(f'round {round_}: partial {partial}, missing {missing}, check {report}')
        for mode, said in refused.items():
            if not said.startswith('refused'):
                failures.append(
                    f'round {round_}: a second process ({mode}) was not refused: {said}'
                )
        first = max(by_batch, default=first) + 1
    print(
        json.dumps(
            {
                'filesystem': str(base),
                'rounds': len(results),
                'failures': failures,
                'shm_files': [str(p) for p in site.rglob('*-shm')],
                'pid': os.getpid(),
            }
        )
    )
    if failures:
        print(f'kept for a look: {work}')
        return 1
    shutil.rmtree(work)
    return 0


if __name__ == '__main__':
    sys.exit(main())
