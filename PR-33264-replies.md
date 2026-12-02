# PR 33264: proposed replies to Dario's review

Drafts only. Nothing here was posted, and nothing is pushed. The fixes are folded into the commits of the series, so the commit ids below are local and change when the series is pushed. The replies name commits by title.

| # | Thread | Status |
|---|---|---|
| 1 | `sstable_reader.cc:486` range tombstone lost through the cache | Fixed (`6d628c0833`, test in `001e3f98c5`); mx fix in #33902 |
| 2 | `mapping.cc:194` boolean byte lost after a flush | Fixed (`37fc4263de`, `7c187ea0c4`, `001e3f98c5`, `0f5d4d397e`) |
| 3 | `mapping_writer.cc:511` empty list key aborts the node | Fixed (`37fc4263de`, `fa25addb1f`, `9e643e53a6`, tests in `7c187ea0c4` and `001e3f98c5`) |
| 4 | `mapping_reader.cc:169` unknown columns skipped silently | Fixed (`9e643e53a6`, test in `001e3f98c5`) |
| 5 | `writer.cc:850` no row cap on a row group | Fixed (`7aa5a35150`, test in `0505fae990`) |
| 6 | `writer.cc:135` pages above 2 GiB (also Denes's top-level comment) | Fixed as a clean error and documentation (`7aa5a35150`, `4b0d8375f9`, `84d9d52a35`, test in `0505fae990`) |
| 7 | `version.hh:263` `test_index_fast_forwarding_after_eof` lost `mu` | Fixed (`75d6be703f`) |
| 8 | `test_sstable_data_format.py:113` the repair test cannot fail | Fixed (`ba3044c938`) |

---

## 1. `sstables/parquet/sstable_reader.cc:486`: range tombstone lost through the cache

https://github.com/scylladb/scylladb/pull/33264#discussion_r4788506109

> Rows deleted by a range tombstone in an `aa` sstable come back through the row cache. [...] If the rows to read for the slice end before the partition does, we call `consume_partition_end()` here, and it resets `_mf_filter`. The next window then finds no filter in `forward_filter()` and returns without the range tombstone that is still open.

**Status:** Fixed. The `aa` fix is folded into "sstables/parquet: add the sstable reader". Its test, `test_forwarding_under_range_tombstone_open_across_index_blocks`, is folded into "test: add tests of the Parquet sstable reader". The test fails without the fix, takes under 2 seconds in dev mode, and passed 100 of 100 runs. The mx fix is not in this series. It is #33902.

The related SCYLLADB-6972 (`trim_front()`) is fixed in #33903. That fix is in `clustering_ranges_walker`, which both readers use through `mutation_fragment_filter`, so it covers `aa` too.

````markdown
Thanks, fixed. (When a forwarding read reaches the end of its data range with a range tombstone open, the `aa` reader no longer ends the partition. So the next window still finds the filter, and the tombstone.)

I guess Opus copied this behavior from the mx reader. The mx fix is in #33902, and the fix of the related SCYLLADB-6972 is in #33903.
````

## 2. `sstables/parquet/mapping.cc:194`: boolean byte lost after a flush

https://github.com/scylladb/scylladb/pull/33264#discussion_r4788506724

> A boolean cell holds one byte, and CQL accepts any byte there [...] In a partition key, the key and its token change after the flush, as the test shows, while the partition stays on the replicas and at the sstable position of the old token. Perhaps store the byte as it is?

**Status:** Fixed. Still open, outside this PR: a Scylla issue about booleans. `abstract_type::compare()` treats 0x01 and 0x02 as equal, but `abstract_type::equal()` and the compound key shortcut treat them as different. Search for an existing issue before you open one.

````markdown
Fixed as follows: if the boolean is a partition key component, it is now stored like a tinyint (INT32 with the `INT(8)` annotation), so it keeps its byte.
Clustering key components and cells are still stored as BOOLEAN, so they still read back as 0x00 or 0x01. Booleans are compared by value, so only the token, which hashes the raw bytes of the partition key, depends on the byte. (So the `v` column of your reproducer still changes after the flush.)

This is clearly a bug in the CQL specification rather than something desirable.
But I guess the path of least resistance in this case is to comply with the insanity...
````

## 3. `sstables/parquet/mapping_writer.cc:511`: empty list key aborts the node

https://github.com/scylladb/scylladb/pull/33264#discussion_r4788507210

> One CQL statement makes the next flush abort the node. A list element set through `SCYLLA_TIMEUUID_LIST_INDEX` takes the index value as its cell key [...] and an empty timeuuid is a valid value. [...] Perhaps the writer could store an empty list key too?

**Status:** Fixed.

````markdown
Fixed. A list now has empty markers for its keys, as a map with a fixed-width key type already had. (I.e. an empty list key is encoded as 16 zero bytes with the marker cell set).

But again, it's depressing that this is even allowed by the specification. I strongly suspect that this will never occur in practice and everyone would be happier if it was disallowed.
But I guess I have no proof, so I'll just comply.
````

## 4. `sstables/parquet/mapping_reader.cc:169`: unknown columns skipped silently

https://github.com/scylladb/scylladb/pull/33264#discussion_r4788507755

> Cells of a column that the sstable has but the reading schema doesn't are skipped here, with no error. [...] mx refuses them, while `aa` loads them, and the first compaction drops the data of that column for good.

**Status:** Fixed. A column without cells is allowed on purpose. You chose this over an eager check of any unknown column, and over a check in compactions only.

````markdown
Fixed. The `aa` reader now raises the malformed sstable error if the sstable has a column that the schema lacks and has not dropped, and that column has any cells.

It differs from mx in two ways:
- mx raises the error at the first cell of such a column that a read reaches. `aa` makes the check on the file level, so raises the error for any read with the problematic `<sstable, schema>` pair.
- mx also raises the error for a cell of a dropped column that is newer than the drop. `aa` doesn't read the dropped column at all (as it lives elsewhere in the file, and reading it would incur a separate cost), so it doesn't do such a check. 

An unknown column, but without cells, is allowed. In rare circumstances, a replica can read an sstable with a schema version older than the sstable's, for example when the read is concurrent with an `ALTER TABLE ... ADD`. As long as the new column has no cells, it's fine to just ignore it. mx supports this, so `aa` should too.
````

## 5. `sstables/parquet/writer.cc:850`: no row cap on a row group

https://github.com/scylladb/scylladb/pull/33264#discussion_r4788508216

> A row group ends only on its size in bytes, so its row count has no cap. [...] Can this happen? Perhaps also end a row group at a row count, as `max_page_set_rows` does for page sets?

**Status:** Fixed.

````markdown
Probably wouldn't ever happen in practice, but theoretically possible with `parquet_row_group_size_in_kb` near its maximum. Fixed in the new revision: a row group also ends at the first page set boundary at or after 2^30 rows.
````

## 6. `sstables/parquet/writer.cc:135`: pages above 2 GiB

https://github.com/scylladb/scylladb/pull/33264#discussion_r4788508778
Denes's comment on the same limit: https://github.com/scylladb/scylladb/pull/33264#issuecomment-7342423227

> This is the limit @denesb raised [...] and the failure is worse than a flush loop. `bad_use()` is an internal error. [...] Perhaps such an sstable could fall back to the native format, so the flush and the compaction still succeed?

**Status:** Fixed as you chose (option B): a clean error and documentation, no fallback. One reply in Dario's thread answers both. It mentions Denes, so his top-level comment needs no separate reply.

````markdown
For now, I will just let it fail, as a known limitation. (This also answers @denesb's top-level comment.)

In the new revision:
- A page with more than 2016 MiB of levels and values fails the write with `data_page_too_large`, which names the column. It is no longer an internal error.
- The user documentation of Parquet sstables has a new Limitations section.
  It says what a flush and a compaction do with such a row, and how to recover: set `sstable_data_format` of the table to `native`.

A flush that hits the limit still stops the node, because `seal_active_memtable()` retries only out-of-memory and some I/O errors.
````

## 7. `sstables/version.hh:263`: `test_index_fast_forwarding_after_eof` lost `mu`

https://github.com/scylladb/scylladb/pull/33264#discussion_r4788510458

> `test_index_fast_forwarding_after_eof` in `sstable_datafile_test.cc` writes `writable_sstable_versions.back()`. Now that `aa` is at the end of the list, we don't test for `mu` anymore.

**Status:** Fixed.

````markdown
Fixed: the test uses `get_highest_sstable_version()`, the newest version of the `big` format, so it covers `mu` again.
````

## 8. `test/cluster/test_sstable_data_format.py:113`: the repair test cannot fail

https://github.com/scylladb/scylladb/pull/33264#discussion_r4802772080

> The checks after the repair pass whether or not the repair sends anything to the second node [...] Perhaps check that the repair adds a new `pq` Data file on the second node, and read rows 100-149 from the second node alone?

**Status:** Fixed.

````markdown
Right, both checks passed without the repair. Fixed:
- Before the repair, the test checks that the second node holds none of rows 100-149.
- After the repair, it requires a new `pq` Data file on the second node. It reads the node's own data with `SELECT ... FROM MUTATION_FRAGMENTS(ks.t)`, and requires rows 100-149 in the new `pq` files.

Without the repair step, the test now fails.
````
