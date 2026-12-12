# E9: loading the sqlite extension offline

Recorded by `experiments/e9_offline.py` on 2026-12-11.

## Question

With no network, no proxy and DuckDB told never to install or autoload anything, does `LOAD sqlite`
work from a local `extension_directory`? What exactly fails when the directory is empty, and what
must a deployment ship, where?

## Method

Each case runs in a fresh Python subprocess whose environment has every variable ending in
`_proxy` (any case) removed. The child connects with `autoinstall_known_extensions = false`,
`autoload_known_extensions` as listed, and `extension_directory` set either to the pre-populated
directory (`$HYPERSQLITE_DUCKDB_EXTENSIONS`) or to a new empty directory, runs one statement, and
reports `duckdb_extensions()` or the exception text. Paths in the output are replaced by
placeholders. No case asks DuckDB to install anything.

## Environment

| Item | Value |
|---|---|
| CPU | Apple M2 Pro (10 cores) |
| OS | Darwin 27.2.0 (arm64) |
| Storage | internal SSD (APFS) |
| Python | 3.14.6 |
| SQLite (stdlib sqlite3) | 3.53.1 |
| DuckDB | 2.0.1 |
| DuckDB sqlite extension | ce0987fda4 |
| SQLite (bundled in the DuckDB sqlite extension) | 3.38.1 |

## Results

| Statement | extension_directory | Autoload | Outcome | Detail / exact error |
|---|---|---|---|---|
| `LOAD sqlite` | installed | off | loaded | loaded=True, installed=True, version ce0987fda4, mode REPOSITORY, path `<extension_directory>/v2.0.1/osx_arm64/sqlite_scanner.duckdb_extension` |
| `LOAD sqlite` | empty | off | failed | IOException: IO Error: Extension "<empty directory>/v2.0.1/osx_arm64/sqlite_scanner.duckdb_extension" not found. Extension "sqlite" is an existing extension.  Install it first using "INSTALL sqlite". |
| `ATTACH … (TYPE sqlite)` without LOAD, autoload off | installed | off | loaded | loaded=True, installed=True, version ce0987fda4, mode REPOSITORY, path `<extension_directory>/v2.0.1/osx_arm64/sqlite_scanner.duckdb_extension` |
| `ATTACH … (TYPE sqlite)` without LOAD, autoload on | installed | on | loaded | loaded=True, installed=True, version ce0987fda4, mode REPOSITORY, path `<extension_directory>/v2.0.1/osx_arm64/sqlite_scanner.duckdb_extension` |
| `ATTACH … (TYPE sqlite)` without LOAD, autoload on | empty | on | failed | IOException: IO Error: Extension "<empty directory>/v2.0.1/osx_arm64/sqlite_scanner.duckdb_extension" not found. Extension "sqlite_scanner" is an existing extension.  Install it first using "INSTALL sqlite_scanner". |
| `SELECT * FROM sqlite_scan(…)` without LOAD, autoload on | empty | on | failed | Error: An error occurred while trying to automatically install the required extension 'sqlite_scanner: Extension "<empty directory>/v2.0.1/osx_arm64/sqlite_scanner.duckdb_extension" not found. Extension "sqlite_scanner" is an existing extension.  Install it first using "INSTALL sqlite_scanner". |

Proxy variables seen by the child: none. DuckDB 2.0.1, platform `osx_arm64`.

## What a deployment must pre-install

Layout of the populated extension directory used here:

| Path under extension_directory | Size |
|---|---|
| v2.0.1/osx_arm64/sqlite_scanner.duckdb_extension | 42,627,254 bytes |
| v2.0.1/osx_arm64/sqlite_scanner.duckdb_extension.info | 250 bytes |

The connection settings that keep DuckDB offline:

```python
duckdb.connect(
    config={
        'extension_directory': '<extension_directory>',
        'autoinstall_known_extensions': False,
        'autoload_known_extensions': False,
    }
)
con.execute('LOAD sqlite')
```

## What this decides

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
