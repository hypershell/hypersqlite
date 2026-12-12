# HyperSQLite

SQLite with distributed hyper tables and automatic columnar transition for older chunks.

HyperSQLite is a Python library, not a server. A database is a directory: an `index.db` holds
ordinary tables, and each hyper table's rows live in time-ordered chunk files named by a UUIDv7,
with per-column bounds kept in the index so a query visits only the chunks that can match. The
active chunk rotates by size or by time, and older chunks can be converted to Parquet.

**Status:** planning. This release only reserves the name; it contains no working code yet.

Apache-2.0.
