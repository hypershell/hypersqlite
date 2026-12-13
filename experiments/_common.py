# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""Shared helpers for the experiments: scratch, connections, the task fixture, timing, results.

Most experiments use stdlib `sqlite3`, `duckdb` and `hypothesis` directly; E4 and E6 import
`hypersqlite`. Environment variables:

- `HYPERSQLITE_SCRATCH`: directory for data (a fresh temporary directory when unset).
- `HYPERSQLITE_DUCKDB_EXTENSIONS`: DuckDB `extension_directory` holding the `sqlite` extension.
- `HYPERSQLITE_STORAGE`: a generic description of the disk under the scratch directory.
"""

import contextlib
import datetime
import json
import os
import platform
import random
import shutil
import sqlite3
import statistics
import subprocess
import sys
import tempfile
import time
import uuid
from collections.abc import Callable, Iterable, Iterator, Sequence
from pathlib import Path

import duckdb

HERE = Path(__file__).resolve().parent

TASK_DDL = (
    'CREATE TABLE task (id BLOB PRIMARY KEY, status TEXT NOT NULL, submitted TEXT NOT NULL, '
    'exit_code INTEGER, duration REAL, host TEXT, args TEXT NOT NULL) STRICT'
)
TASK_COLUMNS = ('id', 'status', 'submitted', 'exit_code', 'duration', 'host', 'args')
STATUS_INDEX = 'CREATE INDEX task_status ON task (status)'

# Invented status mix for a finished-heavy task table.
STATUSES = (('completed', 0.90), ('failed', 0.05), ('running', 0.03), ('queued', 0.02))
HOSTS = 1000

_fallback_scratch: Path | None = None


def scratch(name: str) -> Path:
    """A directory for one experiment's data under `$HYPERSQLITE_SCRATCH` (or a temp dir)."""
    global _fallback_scratch
    base = os.environ.get('HYPERSQLITE_SCRATCH')
    if base:
        root = Path(base)
    else:
        if _fallback_scratch is None:
            _fallback_scratch = Path(tempfile.mkdtemp(prefix='hypersqlite-experiments-'))
        root = _fallback_scratch
    path = root / name
    path.mkdir(parents=True, exist_ok=True)
    return path


def extension_dir() -> str | None:
    """DuckDB extension directory from `$HYPERSQLITE_DUCKDB_EXTENSIONS`, if set."""
    return os.environ.get('HYPERSQLITE_DUCKDB_EXTENSIONS') or None


def duck_config(**extra: object) -> dict:
    """DuckDB connection config: never install or autoload anything."""
    config: dict = {'autoinstall_known_extensions': False, 'autoload_known_extensions': False}
    ext = extension_dir()
    if ext:
        config['extension_directory'] = ext
    config.update(extra)
    return config


def duck(database: str = ':memory:', **settings: object) -> duckdb.DuckDBPyConnection:
    """A DuckDB connection with the sqlite extension loaded; `settings` become `SET` statements."""
    con = duckdb.connect(database, config=duck_config())
    con.execute('LOAD sqlite')
    for key, value in settings.items():
        con.execute(f'SET {key} = {sql_literal(value)}')
    return con


def sql_literal(value: object) -> str:
    if isinstance(value, bool):
        return 'true' if value else 'false'
    if isinstance(value, int | float):
        return repr(value)
    return "'" + str(value).replace("'", "''") + "'"


def remove_db(path: Path) -> None:
    """Remove a SQLite database and its sidecar files."""
    for suffix in ('', '-wal', '-shm', '-journal'):
        Path(f'{path}{suffix}').unlink(missing_ok=True)


def connect(path: Path | str, **kwargs: object) -> sqlite3.Connection:
    """A stdlib connection in autocommit mode: transactions are explicit `BEGIN`/`COMMIT`."""
    return sqlite3.connect(path, autocommit=True, **kwargs)


def file_sizes(path: Path) -> dict[str, int]:
    """Bytes on disk of the main file and its WAL (0 when absent)."""
    main = path.stat().st_size if path.exists() else 0
    wal_path = Path(f'{path}-wal')
    wal = wal_path.stat().st_size if wal_path.exists() else 0
    return {'main': main, 'wal': wal}


def live_size(con: sqlite3.Connection) -> int:
    """`(page_count - freelist_count) * page_size` for the main database."""
    pages = con.execute('PRAGMA page_count').fetchone()[0]
    free = con.execute('PRAGMA freelist_count').fetchone()[0]
    size = con.execute('PRAGMA page_size').fetchone()[0]
    return (pages - free) * size


# ---------------------------------------------------------------------------- fixture


def uuid7_ms(raw: bytes) -> int:
    """Milliseconds since the epoch held in the first 48 bits of a uuid7."""
    return int.from_bytes(raw[:6], 'big')


def iso_ms(ms: int) -> str:
    return datetime.datetime.fromtimestamp(ms / 1000, datetime.UTC).isoformat(
        timespec='milliseconds'
    )


def pick_status(rng: random.Random) -> str:
    r = rng.random()
    for status, weight in STATUSES:
        if r < weight:
            return status
        r -= weight
    return STATUSES[0][0]


def task_row(i: int, rng: random.Random, status: str | None = None) -> tuple:
    """One invented task row with a fresh stdlib uuid7 id (16-byte blob)."""
    raw = uuid.uuid7().bytes
    status = status or pick_status(rng)
    done = status in ('completed', 'failed')
    exit_code = (0 if status == 'completed' else rng.randint(1, 255)) if done else None
    duration = round(rng.uniform(0.5, 3600.0), 3) if done else None
    host = f'node-{rng.randrange(HOSTS):04d}' if status != 'queued' else None
    args = f'--input data/{i:08d}.dat --seed {rng.randrange(1 << 31)}'
    return (raw, status, iso_ms(uuid7_ms(raw)), exit_code, duration, host, args)


def task_rows(n: int, seed: int = 42, start: int = 0) -> Iterator[tuple]:
    """`n` task rows in id order (stdlib uuid7 is monotonic within a process)."""
    rng = random.Random(seed)
    for i in range(start, start + n):
        yield task_row(i, rng)


def batched(rows: Iterable[tuple], size: int) -> Iterator[list[tuple]]:
    batch: list[tuple] = []
    for row in rows:
        batch.append(row)
        if len(batch) == size:
            yield batch
            batch = []
    if batch:
        yield batch


def build_task_chunk(path: Path, n: int, *, status_index: bool = False, seed: int = 42) -> None:
    """Write an `n`-row task chunk at `path`, rows inserted in id order, left in WAL mode.

    The bulk load runs with `journal_mode=OFF`; the file is switched to WAL (persistent)
    and checkpointed before return, so the chunk starts with an empty WAL.
    """
    remove_db(path)
    con = connect(path)
    con.execute('PRAGMA journal_mode=OFF')
    con.execute('PRAGMA synchronous=OFF')
    con.execute(TASK_DDL)
    con.execute('BEGIN')
    for batch in batched(task_rows(n, seed), 100_000):
        con.executemany('INSERT INTO task VALUES (?, ?, ?, ?, ?, ?, ?)', batch)
    con.execute('COMMIT')
    if status_index:
        con.execute(STATUS_INDEX)
    con.execute('PRAGMA journal_mode=WAL')
    con.execute('PRAGMA wal_checkpoint(TRUNCATE)')
    con.close()


def cached_task_chunk(n: int, *, status_index: bool = False) -> tuple[Path, bool]:
    """A shared read-only fixture under `scratch('fixtures')`; returns (path, built_now).

    Callers must not write to it: copy it first (`copy_db`) when an experiment modifies a chunk.
    """
    name = f'task-{n}{"-status" if status_index else ""}.db'
    path = scratch('fixtures') / name
    marker = Path(f'{path}.ok')
    if path.exists() and marker.exists():
        return path, False
    marker.unlink(missing_ok=True)
    build_task_chunk(path, n, status_index=status_index)
    marker.write_text('ok\n')
    return path, True


def copy_db(source: Path, target: Path) -> Path:
    remove_db(target)
    shutil.copyfile(source, target)
    return target


def sample_ids(path: Path) -> list[bytes]:
    """All ids of a chunk in order (used to pick lookup keys and range bounds)."""
    con = connect(path)
    try:
        return [row[0] for row in con.execute('SELECT id FROM task ORDER BY id')]
    finally:
        con.close()


# ---------------------------------------------------------------------------- timing


def timed[T](fn: Callable[[], T]) -> tuple[float, T]:
    start = time.perf_counter()
    result = fn()
    return time.perf_counter() - start, result


def bench(fn: Callable[[], object], repeat: int = 5, slow: float = 1.0) -> dict:
    """First run (cold for this connection) and the median of `repeat` further warm runs.

    When the first run takes longer than `slow` seconds the warm repeat drops to 3.
    """
    first, result = timed(fn)
    runs = [timed(fn)[0] for _ in range(repeat if first <= slow else 3)]
    return {
        'first': first,
        'median': statistics.median(runs),
        'min': min(runs),
        'runs': runs,
        'result': result,
    }


def fmt_s(seconds: float) -> str:
    """Seconds with a unit that keeps three significant figures readable."""
    if seconds < 1e-3:
        return f'{seconds * 1e6:.0f} µs'
    if seconds < 1:
        return f'{seconds * 1e3:.2f} ms'
    return f'{seconds:.2f} s'


def fmt_bytes(n: float) -> str:
    for unit in ('B', 'KiB', 'MiB', 'GiB'):
        if abs(n) < 1024 or unit == 'GiB':
            return f'{n:.0f} {unit}' if unit == 'B' else f'{n:.1f} {unit}'
        n /= 1024
    return f'{n:.1f} GiB'


_DEBUG_CHILD = r"""
import json, sys
import duckdb
spec = json.loads(sys.stdin.read())
con = duckdb.connect(config=spec['config'])
con.execute('LOAD sqlite')
for statement in spec['setup']:
    con.execute(statement)
con.execute('SET sqlite_debug_show_queries = true')
params = [bytes.fromhex(p['hex']) if isinstance(p, dict) else p for p in spec['params']]
con.execute(spec['sql'], params).fetchall()
"""


def debug_queries(sql: str, params: Sequence = (), setup: Sequence[str] = ()) -> list[str]:
    """Lines the sqlite extension prints with `sqlite_debug_show_queries` for one query.

    The extension prints them to stderr from native code, so the query runs in a child process
    whose stderr is a pipe.
    """
    spec = {
        'config': duck_config(),
        'setup': list(setup),
        'sql': sql,
        'params': [{'hex': p.hex()} if isinstance(p, bytes) else p for p in params],
    }
    out = subprocess.run(
        [sys.executable, '-c', _DEBUG_CHILD],
        input=json.dumps(spec),
        capture_output=True,
        text=True,
        check=True,
    )
    return out.stderr.splitlines()


def sql_sent_to_sqlite(lines: Sequence[str]) -> list[str]:
    """Data queries DuckDB sent to SQLite, from `debug_queries` output (metadata dropped).

    Remote-pushdown diagnostics are kept, in brackets.
    """
    keep = []
    for line in lines:
        text = line.strip()
        if text.startswith('Remote pushdown:'):
            keep.append(f'[{text}]')
            continue
        if not text.upper().startswith('SELECT') or 'sqlite_master' in text:
            continue
        if 'MIN(rowid)' in text:
            continue
        if text not in keep:
            keep.append(text)
    return keep


def scan_profile(con: duckdb.DuckDBPyConnection, sql: str, params: Sequence = ()) -> list[dict]:
    """`EXPLAIN (ANALYZE, FORMAT json)`: the scan operators with their filters and row counts."""
    raw = con.execute(f'EXPLAIN (ANALYZE, FORMAT json) {sql}', list(params)).fetchall()[0][1]
    found: list[dict] = []

    def walk(node: dict) -> None:
        if node.get('type') == 'TABLE_SCAN' or 'SCAN' in str(node.get('name', '')):
            info = node.get('extra_info', {})
            found.append(
                {
                    'operator': node.get('name'),
                    'filters': info.get('Filters', ''),
                    'rows_out': node.get('intermediate_rows'),
                    'rows_scanned': node.get('rows_scanned'),
                    'row_groups_scanned': node.get('row_groups_scanned'),
                    'row_groups_total': node.get('total_row_groups_to_scan'),
                    'seconds': node.get('timing'),
                }
            )
        for child in node.get('children', []):
            walk(child)

    for op in json.loads(raw).get('operator', []):
        walk(op)
    return found


# ---------------------------------------------------------------------------- environment


def bundled_sqlite_version() -> str:
    """SQLite version compiled into DuckDB's sqlite extension."""
    path = scratch('fixtures') / 'version-probe.db'
    remove_db(path)
    con = connect(path)
    con.execute('CREATE TABLE t (a INTEGER)')
    con.close()
    duck_con = duck()
    try:
        duck_con.execute(f"ATTACH '{path}' AS probe (TYPE sqlite, READ_ONLY)")
        return duck_con.execute(
            "SELECT * FROM sqlite_query('probe', 'SELECT sqlite_version()')"
        ).fetchone()[0]
    finally:
        duck_con.close()
        remove_db(path)


def cpu_model() -> str:
    if sys.platform == 'darwin':
        with contextlib.suppress(OSError, subprocess.SubprocessError):
            out = subprocess.run(
                ['sysctl', '-n', 'machdep.cpu.brand_string'], capture_output=True, text=True
            )
            if out.stdout.strip():
                return out.stdout.strip()
    with contextlib.suppress(OSError):
        for line in Path('/proc/cpuinfo').read_text().splitlines():
            if line.lower().startswith('model name'):
                return line.split(':', 1)[1].strip()
    return platform.processor() or platform.machine()


def environment() -> list[tuple[str, str]]:
    duck_con = duck()
    ext_version = duck_con.execute(
        "SELECT extension_version FROM duckdb_extensions() WHERE extension_name = 'sqlite_scanner'"
    ).fetchone()[0]
    duck_con.close()
    return [
        ('CPU', f'{cpu_model()} ({os.cpu_count()} cores)'),
        ('OS', f'{platform.system()} {platform.release()} ({platform.machine()})'),
        ('Storage', os.environ.get('HYPERSQLITE_STORAGE', 'local disk')),
        ('Python', platform.python_version()),
        ('SQLite (stdlib sqlite3)', sqlite3.sqlite_version),
        ('DuckDB', duckdb.__version__),
        ('DuckDB sqlite extension', ext_version),
        ('SQLite (bundled in the DuckDB sqlite extension)', bundled_sqlite_version()),
    ]


# ---------------------------------------------------------------------------- results


def md_table(headers: Sequence[str], rows: Iterable[Sequence[object]]) -> str:
    def cell(value: object) -> str:
        return str(value).replace('|', '\\|').replace('\n', ' ')

    lines = ['| ' + ' | '.join(headers) + ' |', '|' + '|'.join('---' for _ in headers) + '|']
    lines += ['| ' + ' | '.join(cell(v) for v in row) + ' |' for row in rows]
    return '\n'.join(lines)


def code_block(text: str, lang: str = '') -> str:
    return f'```{lang}\n{text.rstrip()}\n```'


def write_result(script: str, title: str, sections: Sequence[tuple[str, str]]) -> Path:
    """Write `experiments/<script stem>.md` with an environment section after the first one."""
    stem = Path(script).stem
    env = md_table(('Item', 'Value'), environment())
    body = [f'# {title}', '', f'Recorded by `experiments/{stem}.py` on {datetime.date.today()}.']
    for i, (heading, text) in enumerate(sections):
        body += ['', f'## {heading}', '', text.strip()]
        if i == 1:
            body += ['', '## Environment', '', env]
    path = HERE / f'{stem}.md'
    path.write_text(scrub('\n'.join(body) + '\n'))
    return path


def scrub(text: str) -> str:
    """Replace scratch, extension and home paths so results carry no machine-specific paths."""
    roots = [scratch('.').resolve(), scratch('.')]
    for root in sorted(
        {str(r) for r in roots} | {str(r).replace('/private/', '/', 1) for r in roots},
        key=len,
        reverse=True,
    ):
        text = text.replace(root, '$SCRATCH')
    if extensions := os.environ.get('HYPERSQLITE_DUCKDB_EXTENSIONS'):
        real = str(Path(extensions).resolve())
        for root in sorted({extensions, real, real.replace('/private/', '/', 1)}, key=len)[::-1]:
            text = text.replace(root, '$EXTENSIONS')
    return text.replace(str(Path.home()), '~')
