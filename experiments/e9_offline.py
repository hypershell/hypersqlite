# SPDX-FileCopyrightText: 2026 HyperSQLite Developers
# SPDX-License-Identifier: Apache-2.0

"""E9: loading DuckDB's sqlite extension with no network access and nothing installed on the fly."""

import json
import os
import subprocess
import sys
from pathlib import Path

from _common import code_block, connect, extension_dir, md_table, remove_db, scratch, write_result

CHILD = r"""
import json, sys
import duckdb

spec = json.loads(sys.argv[1])
config = {'autoinstall_known_extensions': False,
          'autoload_known_extensions': spec['autoload']}
if spec['extension_directory'] is not None:
    config['extension_directory'] = spec['extension_directory']
out = {'proxy_vars': sorted(k for k in __import__('os').environ if k.lower().endswith('_proxy'))}
try:
    con = duckdb.connect(config=config)
    out['platform'] = con.execute('PRAGMA platform').fetchone()[0]
    out['version'] = duckdb.__version__
    con.execute(spec['statement'])
    out['ok'] = True
    rows = con.execute(
        "SELECT extension_name, loaded, installed, install_path, extension_version, install_mode "
        "FROM duckdb_extensions() WHERE extension_name = 'sqlite_scanner'"
    ).fetchall()
    out['extension'] = [list(map(str, r)) for r in rows]
except Exception as exc:
    out['ok'] = False
    out['error'] = f'{type(exc).__name__}: {exc}'
print(json.dumps(out))
"""


def clean_env() -> dict:
    return {k: v for k, v in os.environ.items() if not k.lower().endswith('_proxy')}


def run_child(statement: str, directory: str | None, autoload: bool = False) -> dict:
    spec = {'statement': statement, 'extension_directory': directory, 'autoload': autoload}
    proc = subprocess.run(
        [sys.executable, '-c', CHILD, json.dumps(spec)],
        env=clean_env(),
        capture_output=True,
        text=True,
        timeout=120,
    )
    if proc.returncode != 0:
        return {'ok': False, 'error': f'child exited {proc.returncode}: {proc.stderr.strip()}'}
    return json.loads(proc.stdout)


def relative(path: str, root: str | None) -> str:
    if root and path.startswith(root):
        return '<extension_directory>' + path[len(root) :]
    return path


def main() -> None:
    work = scratch('e9')
    installed = extension_dir()
    empty = work / 'empty-extensions'
    empty.mkdir(exist_ok=True)
    for leftover in empty.rglob('*'):
        if leftover.is_file():
            leftover.unlink()
    db = work / 'probe.db'
    remove_db(db)
    con = connect(db)
    con.execute('CREATE TABLE t (a INTEGER) STRICT')
    con.execute('INSERT INTO t VALUES (1)')
    con.close()
    attach = f"ATTACH '{db}' AS s (TYPE sqlite, READ_ONLY)"

    cases = [
        ('`LOAD sqlite`', 'installed', installed, False, 'LOAD sqlite'),
        ('`LOAD sqlite`', 'empty', str(empty), False, 'LOAD sqlite'),
        (
            '`ATTACH … (TYPE sqlite)` without LOAD, autoload off',
            'installed',
            installed,
            False,
            attach,
        ),
        (
            '`ATTACH … (TYPE sqlite)` without LOAD, autoload on',
            'installed',
            installed,
            True,
            attach,
        ),
        ('`ATTACH … (TYPE sqlite)` without LOAD, autoload on', 'empty', str(empty), True, attach),
        (
            '`SELECT * FROM sqlite_scan(…)` without LOAD, autoload on',
            'empty',
            str(empty),
            True,
            f"SELECT * FROM sqlite_scan('{db}', 't')",
        ),
    ]
    rows = []
    details = {}
    for label, which, directory, autoload, statement in cases:
        result = run_child(statement, directory, autoload)
        details[(label, which)] = result
        outcome = 'loaded' if result['ok'] else 'failed'
        message = result.get('error', '')
        if result['ok'] and result.get('extension'):
            ext = result['extension'][0]
            message = (
                f'loaded={ext[1]}, installed={ext[2]}, version {ext[4]}, mode {ext[5]}, '
                f'path `{relative(ext[3], installed)}`'
            )
        if installed:
            message = message.replace(installed, '<extension_directory>')
        message = message.replace(str(empty), '<empty directory>').replace(str(db), '<chunk>')
        rows.append((label, which, 'on' if autoload else 'off', outcome, message))

    first = details[('`LOAD sqlite`', 'installed')]
    layout = []
    if installed:
        for f in sorted(Path(installed).rglob('*')):
            if f.is_file():
                layout.append((str(f.relative_to(installed)), f'{f.stat().st_size:,} bytes'))
    sections = [
        ('Question', QUESTION),
        ('Method', METHOD),
        (
            'Results',
            md_table(
                ('Statement', 'extension_directory', 'Autoload', 'Outcome', 'Detail / exact error'),
                rows,
            )
            + f'\n\nProxy variables seen by the child: {first.get("proxy_vars") or "none"}. '
            f'DuckDB {first.get("version")}, platform `{first.get("platform")}`.',
        ),
        (
            'What a deployment must pre-install',
            'Layout of the populated extension directory used here:\n\n'
            + md_table(('Path under extension_directory', 'Size'), layout)
            + '\n\nThe connection settings that keep DuckDB offline:\n\n'
            + code_block(
                'duckdb.connect(config={\n'
                "    'extension_directory': '<extension_directory>',\n"
                "    'autoinstall_known_extensions': False,\n"
                "    'autoload_known_extensions': False,\n"
                '})\n'
                "con.execute('LOAD sqlite')",
                'python',
            ),
        ),
        ('What this decides', DECIDES),
    ]
    print(write_result(__file__, 'E9: loading the sqlite extension offline', sections))


QUESTION = """
With no network, no proxy and DuckDB told never to install or autoload anything, does `LOAD sqlite`
work from a local `extension_directory`? What exactly fails when the directory is empty, and what
must a deployment ship, where?
"""

METHOD = """
Each case runs in a fresh Python subprocess whose environment has every variable ending in
`_proxy` (any case) removed. The child connects with `autoinstall_known_extensions = false`,
`autoload_known_extensions` as listed, and `extension_directory` set either to the pre-populated
directory (`$HYPERSQLITE_DUCKDB_EXTENSIONS`) or to a new empty directory, runs one statement, and
reports `duckdb_extensions()` or the exception text. Paths in the output are replaced by
placeholders. No case asks DuckDB to install anything.
"""

DECIDES = """
**Decided.**

- Offline loading works. With every proxy variable removed and autoinstall and autoload off,
  `LOAD sqlite` loads the extension from the local `extension_directory`
  (`install_mode REPOSITORY`, the signed file from DuckDB's repository).
- With an empty directory, `LOAD sqlite` fails at once with an `IOException` naming the expected
  path and telling you to `INSTALL sqlite`. It does not touch the network, because autoinstall is
  off.
- Surprise: `ATTACH … (TYPE sqlite)` loaded the installed extension even with
  `autoload_known_extensions = false`, so that setting does not stop the storage extension from
  loading. With an empty directory it fails with the same not-found error.
- A deployment must ship `<extension_directory>/v<duckdb version>/<platform>/
  sqlite_scanner.duckdb_extension` (about 43 MB here, with its `.info` file) for each DuckDB
  version and platform it runs. `PRAGMA platform` gives the platform string (`osx_arm64` here). The
  directory path is a connection setting, so it can live anywhere, but it is tied to the exact
  DuckDB version: an upgrade needs a new directory.

**Not decided:** how the file gets onto offline hosts (wheel data, a site directory, a separate
package), and whether the `.info` file is required (not tested on its own).
"""

if __name__ == '__main__':
    main()
