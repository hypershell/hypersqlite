# E37: offload probes, a replica read where it rests

Recorded by `experiments/e37_offload_probes.py` on 2026-12-22.

## Question

Can DuckDB read a sealed chunk's replica from the backup target it was uploaded to, without the
chunk on disk? What does `httpfs` take, what does a remote read cost and ask of the server, can
DuckDB be held to the target's replicas under a scope with its keys out of reach, and what
happens to a condition DuckDB cannot evaluate exactly when there is no SQLite file to fall back on?

## Method

A store of one hyper table, `job`, rotated hourly, `E37_ROWS` rows in each of three chunks, and
backed up with replicas to a directory target and to an S3-compatible server on the loopback
address (`E37_S3_ENDPOINT`, bucket `E37_S3_BUCKET`, throwaway keys `E37_S3_ACCESS_KEY` and
`E37_S3_SECRET_KEY`). DuckDB's `httpfs` extension is read from `E37_EXTENSIONS`, a local
extension directory; nothing is installed.

1. `httpfs`: whether the pinned DuckDB wheel carries it, what `duckdb_extensions()` reports, and
   a `LOAD` from the local directory with every proxy pointed at a closed port (no network).
2. One replica read from each target: by its path in the directory target, and by its
   `s3://` address with the keys in a TEMP secret.
3. What a remote replica costs: an aggregate, a keyed read, and 100 rows by key; the first read
   on a new connection and the median of `E37_REPS` later ones, with the HTTP requests and bytes
   each asked for (DuckDB's own HTTP log), beside the same reads of the replica on local disk.
4. Under a scope: what DuckDB allows once external access is off with the target's prefix in
   `allowed_directories` and its configuration locked: reads in and out of the prefix, a write,
   the secret's keys, a second secret, local files.
5. A condition with no exact DuckDB form, on a chunk read only from its replica.

The replica read: 100,000 rows, 1.7 MiB, 8192 row groups.

## Environment

| Item | Value |
|---|---|
| CPU | Apple M2 Pro (10 cores) |
| OS | Darwin 27.2.0 (arm64) |
| Storage | local disk |
| Python | 3.14.6 |
| SQLite (stdlib sqlite3) | 3.53.1 |
| DuckDB | 2.0.1 |
| DuckDB sqlite extension | ce0987fda4 |
| SQLite (bundled in the DuckDB sqlite extension) | 3.38.1 |

## 1. httpfs

| Check | Result |
|---|---|
| in the wheel (installed, loaded, mode) | False, False, NOT_INSTALLED |
| LOAD with an empty extension directory | IO Error: Extension "$SCRATCH/e37/empty/v2.0.1/osx_arm64/httpfs.duckdb_extension" not found. |
| LOAD from the local directory, no network | loaded in 21.58 ms |
| its version, install mode | f71cfdb4bf, UNKNOWN |
| its file | httpfs.duckdb_extension, 18.0 MiB |

## 2. One replica from each target

| Read | Result |
|---|---|
| directory target, by its path (no httpfs) | 100,000 rows |
| S3 target, by its s3:// address, keys in a TEMP secret | 100,000 rows |
| enable_external_file_cache | true |

## 3. What a remote replica costs

On local disk, the replica in the directory target:

| Read | Rows | First | Later (median of 5) |
|---|---|---|---|
| aggregate | 4 | 2.56 ms | 2.31 ms |
| keyed read | 1 | 2.91 ms | 2.69 ms |
| 100 rows by key | 100 | 3.56 ms | 3.36 ms |

From the S3-compatible server on the loopback address (a local server, in Python: not a bucket, and not its latency):

| Read | Rows | First | Later (median of 5) | Requests (bytes) first | Requests (bytes) each later |
|---|---|---|---|---|---|
| aggregate | 4 | 7.69 ms | 3.71 ms | 2 (1.7 MiB) | 1.0 (0 B) |
| keyed read | 1 | 6.72 ms | 3.95 ms | 2 (1.7 MiB) | 1.0 (0 B) |
| 100 rows by key | 100 | 9.29 ms | 4.66 ms | 2 (1.7 MiB) | 1.0 (0 B) |

Ten times the rows (1,000,000), sorted by key, default row groups (9 groups, 24.2 MiB), from the same server:

| Read | Rows | First | Later (median of 5) | Requests (bytes) first | Requests (bytes) each later |
|---|---|---|---|---|---|
| aggregate | 4 | 83.33 ms | 4.32 ms | 20 (7.8 MiB) | 1.0 (0 B) |
| keyed read | 1 | 20.18 ms | 3.29 ms | 4 (2.5 MiB) | 1.0 (0 B) |
| 100 rows by key | 100 | 83.13 ms | 5.20 ms | 19 (24.2 MiB) | 1.0 (0 B) |

Ten times the rows (1,000,000), sorted by key, row groups of 8,192 (123 groups, 25.0 MiB), from the same server:

| Read | Rows | First | Later (median of 5) | Requests (bytes) first | Requests (bytes) each later |
|---|---|---|---|---|---|
| aggregate | 4 | 525.55 ms | 5.32 ms | 126 (9.9 MiB) | 1.0 (0 B) |
| keyed read | 1 | 20.01 ms | 3.94 ms | 4 (283.0 KiB) | 1.0 (0 B) |
| 100 rows by key | 100 | 184.22 ms | 4.39 ms | 43 (7.8 MiB) | 1.0 (0 B) |

## 4. Under a scope

| Try | Result |
|---|---|
| read the replica (in the prefix) | allowed: 100000 |
| read the manifest (outside the prefix) | refused: Permission Error: Cannot access file "s3://offload-probe/backups/*/manifest.json" - file system operations are |
| list the prefix | allowed: 52 |
| write into the prefix (COPY TO) | allowed: 1 |
| the same object over plain http | refused: Permission Error: Cannot access file "http://127.0.0.1:7071/offload-probe/chunks/job/019d46c4-dd00-7000-8000-0 |
| a local file | refused: Permission Error: Cannot access file "$SCRATCH/e37/target/chunks/job/019d46c4-dd00-7000-800 |
| the secret, as listed | allowed: name=target;type=s3;provider=config;serializable=true;scope=s3://offload-probe/chunks/;end |
| the secret, unredacted | refused: Invalid Input Error: Displaying unredacted secrets is disabled |
| turn unredacted secrets on | refused: Invalid Input Error: Cannot change configuration option "allow_unredacted_secrets" - the configuration has bee |
| a second secret for the bucket | allowed: True |
| drop the secret | allowed: done |
| turn external access on | refused: Invalid Input Error: Cannot change configuration option "enable_external_access" - the configuration has been  |
| attach a database | refused: Permission Error: Cannot access file "$SCRATCH/e37/x.duckdb" - file system operatio |
| load another extension | refused: Permission Error: Loading external extensions is disabled through configuration |

## 5. A condition with no exact DuckDB form

| Condition | SQLite on the chunk | DuckDB on its replica |
|---|---|---|
| a TEXT column with COLLATE NOCASE: `name = abc` | 3 | 1 |
| a REAL column against an integer above 2**53 (the engine, a raw value) | 0 | 1 |
| a REAL column against infinity: `duration < inf` | 1 | 1 |
| `Job.duration < inf`, typed: has an exact DuckDB form? | False: the plan reads every chunk on SQLite | no SQLite file for an offloaded chunk |

## Conclusion

- **`httpfs` is not in the wheel.** DuckDB 2.0.1's Python wheel reports it not installed, and a
  `LOAD` with no extension directory holding it fails. Placed in a local extension directory
  (the way the `sqlite` extension is today), it loads with no network in tens of milliseconds.
  Its file is 18 MiB on this platform, one per platform and DuckDB version. "Shipping with it"
  means carrying those files: a package of our own per platform, a step that installs them once
  as CI installs `sqlite`, or a third party's package on PyPI, which exists but was at 2.0.0
  when this ran, a version behind the DuckDB pinned here, and an extension loads only into the
  version it was built for.
- **A replica reads where it rests.** By its path in a directory target with no extension, and
  by its `s3://` address with the keys in a TEMP secret. The backup's replica objects need
  nothing done to them: DuckDB reads `chunks/{table}/{id}.v{version}-{hash}.pq` as it is.
- **Cost, on a local server.** A first read asks for the footer and then the byte ranges it
  needs; a later read on the same connection makes one request, a check that the object is
  unchanged, and reads from DuckDB's cache in memory. At 100,000 rows (1.7 MiB, one row group)
  every read fetches the whole object. At 1,000,000 rows a keyed read fetches 2.5 MiB in default
  row groups and 284 KiB in groups of 8,192, while an aggregate makes 20 requests in default
  groups and 126 in small ones. A read of the first 100 rows by key fetches the whole object in
  default groups: DuckDB's top-N does not skip row groups by their key range. These are a local
  server's figures. On a bucket each request costs a round trip, so the count of requests
  matters more than here.
- **Under a scope, DuckDB can be held to the prefix for reads, not for writes.** With external
  access off, the prefix in `allowed_directories` and the configuration locked, reads outside
  the prefix, plain http, local files, `ATTACH` and loading an extension are refused, and the
  secret is shown redacted and cannot be unredacted. But `COPY ... TO` into the prefix is
  allowed, and SQL can create a second secret and drop the first. So SQL from an application
  must never run on a connection holding the target's keys, or the keys must be read only:
  the server, not DuckDB, has to refuse a write.
- **No exact form, no fallback.** A collated TEXT column and an integer beyond 2**53 against a
  REAL column give different answers in DuckDB than in SQLite; the library reads such a plan
  on SQLite today. An offloaded chunk has no SQLite file, so such a query must be refused, or
  the condition rendered exactly (`'inf'::DOUBLE` is exact, and DuckDB agrees there).
- **An S3-compatible server inside a sandbox.** The server the Linux suite runs, on this host
  inside the process sandbox, answered every GET with its headers and no body, to DuckDB and to
  the library's own client alike; a server in Python ran instead. The figures come from it.
