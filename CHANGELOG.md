# Changes since the last revision of the PR

The last revision of the PR is d403e5bfa9. The series is rebased on a newer
master.

## Sstable naming and versions

- A Parquet sstable is no longer the format `pq` with the version `aa`. It is
  a `mu` sstable of the `big` format whose Data file is named `Data.parquet`
  (`mu-<generation>-big-Data.parquet`). It has no `CompressionInfo.db` and no
  `CRC.db`.
- In the code, its version is `mu_parquet`. File names, the sstables registry,
  and streaming metadata hold the disk version `mu`. A loader resolves the
  version from the name of the Data component in the TOC.
- A table that uses Parquet always writes `mu_parquet`, and the
  `sstable_format` option does not apply to it.

## Data file layout

- The reserved group `_scylla` is gone. Each row-level leaf is the top-level
  field `_scylla_<leaf>`, and each metadata leaf of column `c` is
  `_scylla_<leaf>_<c>`. The leaf `key_empty` is now `keys_empty`.
- A user name that starts with `_scylla` is escaped to `_scylla_x...`. Column
  names can be 27 bytes shorter than before.
- The writer appends each top-level field in the row group where it first gets
  content. The reader finds leaves by their paths, not by their order.
- The default row group size is 1 MiB, not 8 MiB.
- Golden Parquet sstables are in `test/resource/sstables/parquet`. The
  layout is final from this revision on.

## Configuration

- `parquet_writer_memory_fraction` is now a cluster config option, not a
  `scylla.yaml` option. Its scopes are `CLUSTER`, `DATACENTER`, `RACK`, and
  `NODE`. Its range is 0 to 1, and a change applies without a restart.
- New cluster config option `parquet_max_streamed_row_group_size_in_kb`
  (default 2048), at the table, keyspace, and cluster scopes. See "Reads".

## Reads

- Compaction, repair, streaming, view building, and full scans (scrub,
  validation, tools) read each row group of up to 2 MiB whole, from one input
  stream in file order. On object storage, this is one download. Larger row
  groups are read page by page. Such a reader holds up to about three row
  groups.
- These callers mark their reader permits as bulk reads. User range scans,
  including `BYPASS CACHE` scans, do not stream.
- Read-ahead follows what the read does, for every kind of read. Its target
  shrinks when the read drops pages that it fetched ahead.
- A reader that may be fast-forwarded keeps its pages at the end of a range,
  and a skip keeps the pages fetched ahead in the row groups that the new range
  overlaps. Before, both read the same pages again.

## Tools

- `scylla sstable` scrub, upgrade, filter, and split keep the data format of
  their input by default. The new option `--sstable-data-format` (`native` or
  `parquet`) chooses another one. scrub now takes `--sstable-version`.
- `--sstable-version mu_parquet` asks for a Parquet sstable.

## Other behavior

- The volume estimate of the dictionary service counts Parquet sstables again,
  so Alternator's `TableSizeBytes` does not report a Parquet table as empty.
  Sampling still gives no chunks from Parquet Data files.
- The documentation says that downgrading the cluster, and restoring Parquet
  sstables into an older cluster, are not supported.

## Build

- Conan provides Arrow C++ for the tests, so the frozen toolchain needs no
  update. Arrow is optional only with `configure.py --no-conan`.

## Benchmark

- The benchmark ran again on a release build without profile-guided
  optimization. A single-row read now costs 2.7 to 22 times the CPU of `mt`,
  down from 3.8 to 41 times. A full scan now issues fewer read requests than
  `mt`. Before, it issued 1.4 to 4.5 times more.
