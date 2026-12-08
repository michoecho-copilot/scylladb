# Proposed replies to the open comments on PR 32081

PR: [scylladb/scylladb#32081](https://github.com/scylladb/scylladb/pull/32081).
Comments fetched on 2026-12-11.

The replies below answer the threads of CodeRabbit's [review of version 3](https://github.com/scylladb/scylladb/pull/32081#pullrequestreview-6291953688).
Every reply refers to version 4 of the series, which is not pushed yet.
Post the replies after the push, so that reviewers can see the changes they describe.
Commit titles are given instead of hashes, because the hashes change when the series is rewritten.

The withdrawn finding of the same review ([comment](https://github.com/scylladb/scylladb/pull/32081#discussion_r4882348159)) needs no reply.

## 1. Alternator cannot resume after a cursor without a clustering key

[Comment](https://github.com/scylladb/scylladb/pull/32081#discussion_r4882319778) on `alternator/serialization.cc`.

Comment by coderabbitai[bot], 2026-12-11.

With `READ_FRONTIERS`, a page can end at the end of a partition, so its cursor has no clustering key. For an Alternator table with a sort key, `LastEvaluatedKey` then has no sort key, and the next request rejects it as `ExclusiveStartKey`.

Notes:
- Confirmed. The old logic has the same problem after a partition which holds only a partition tombstone, which only a CQL `DELETE` can write into an Alternator table.
- A stop before the first clustering row, which the bot also names, comes after a static row. Alternator tables have no static rows.

Proposed reply:

```markdown
Confirmed and fixed in v4, in "service: reconcile a page by the frontiers of the replies".

For a table with a sort key, a cursor without a clustering key now adds the existing `:scylla:paging:region` and `:scylla:paging:weight` attributes to `LastEvaluatedKey`, as for internal tables. So the start and the end of a partition stay distinct. `ExclusiveStartKey` accepts these attributes only without the sort key, and only for the start or the end of a partition. Without them, the sort key is still required. Positions after a row keep the plain key.

Clients see the attributes only in this rare case: a reconciled short page which ends at the end of a partition, or a page which ends after a partition that holds only a partition tombstone written through CQL. A client which passes `LastEvaluatedKey` back unchanged keeps working. The old logic had the second case too.

New test: `test_scan_after_cql_partition_tombstones` in `test/alternator/test_scan.py`.
```

## 2. An indexed read keeps querying after a short result

[Comment](https://github.com/scylladb/scylladb/pull/32081#discussion_r4882319790) on `cql3/statements/select_statement.cc`.

Comment by coderabbitai[bot], 2026-12-11.

When the read which continues a partition returns a row and ends short again, that result ends the page. But the queued read of the remaining ranges still runs, and the page goes on. The merger drops the extra results, and a failure of one of them fails the page.

Proposed reply:

```markdown
Confirmed and fixed in v4, in "service: reconcile a page by the frontiers of the replies". The inner loop now stops when the result is still short, so the outer loop stops too.

New test: `test_partition_key_index_stops_reading_after_short_page` in `test_secondary_index.py`. It counts the base table reads of the first page through the table's read metric. Without the fix, the first page read every partition of the index page.
```

## 3. A failed querier validation aborts the node

[Comment](https://github.com/scylladb/scylladb/pull/32081#discussion_r4882319793) on `replica/querier.cc`.

Comment by coderabbitai[bot], 2026-12-11.

The lookup reactivates the cached reader before it checks whether the querier can serve the page. The check allocates. If it throws, the querier is destroyed with an open reader, which aborts.

Proposed reply:

```markdown
Fixed in v4, in "replica: make a page read with a cached querier equal a page read with a new one", as suggested: on an exception, the lookup closes the querier in the background under `_closing_gate`, like a dropped querier, and rethrows. There is no test, because an allocation failure inside the check is hard to trigger deterministically.
```

## 4. Some tombstones of the first partition of a range are not counted

[Comment](https://github.com/scylladb/scylladb/pull/32081#discussion_r4882319801) on `replica/read_page.hh`.

Comment by coderabbitai[bot], 2026-12-11.

The tombstone limit skips the partition state of the first partition of every range which starts inclusively at a key, also when the range is not a resumed page. A page can then hold more tombstones than the limit.

Notes:
- Checked in the code: `query_result_builder::count_tombstone()` skips only fragments at or before the start of the partition's first clustering range. `storage_proxy::query_singular()` creates one read executor per partition range. The pager makes a keyed, inclusive range start only for the partition which a resumed page continues.

Proposed reply:

```markdown
Not changed in v4. The skip is intentional: "replica: make a page read with a cached querier equal a page read with a new one" skips the partition state which a resumed page sends again, so that a page cannot stop on that state alone. A replica cannot tell a fresh singular range from a resumed one, since both start inclusively at the key.

The loss is small and bounded. At most three fragments of the first partition of such a range are not counted: the partition tombstone, a dead static row, and the range tombstone change at the start of the range. The loss is constant per range, so the limit still bounds the work of a page, and counting fewer fragments cannot stop progress. Also, `storage_proxy::query_singular()` creates one read executor per partition range, so the replica read of an IN query has one range. Range scans start at tokens, and only the first range of a resumed scan has a keyed start.
```

## 5. Copying the frontier can throw before the querier is closed

[Comment](https://github.com/scylladb/scylladb/pull/32081#discussion_r4882319808) on `replica/read_page.hh`.

Comment by coderabbitai[bot], 2026-12-11.

`read_data_page()` copies the frontier outside the path which closes the querier. If the copy throws, the querier is destroyed with an open reader.

Proposed reply:

```markdown
Fixed in v4, in "replica: state how far each reply read", as suggested: the page copies the frontier only if the command asks for one, and a failure of the copy takes the path of a failed read, which closes the querier. There is no test, because an allocation failure in the copy is hard to trigger deterministically.
```

## 6. Zero limits cause an internal error

[Comment](https://github.com/scylladb/scylladb/pull/32081#discussion_r4882319813) on `service/storage_proxy.cc`.

Comment by coderabbitai[bot], 2026-12-11.

A paging state with no remaining rows makes the pager send a zero row limit, with a request for a frontier. The replica then fails the read with an internal error, while master returned an empty page.

Notes:
- Only a crafted paging state has no remaining rows. The base table read of an indexed query sends a zero limit for the same input.

Proposed reply:

```markdown
Confirmed and fixed in v4, in "service: reconcile a page by the frontiers of the replies". A command asks for frontiers only if its row limit, partition limit and per-partition row limit are all positive. Otherwise it takes the old path and returns an empty page, as on master. The rule covers the SERIAL path too, from "paxos: decide the values of a PREPARE phase by the frontiers of the replies".

New test: `test_page_with_zero_remaining_rows` in `large_paging_state_test`, for a plain and an indexed query.
```

## 7. The cleanup of the test does not cover its setup

[Comment](https://github.com/scylladb/scylladb/pull/32081#discussion_r4882319819) on `test/alternator/test_system_tables.py`.

Comment by coderabbitai[bot], 2026-12-11.

If a setup write of `test_static_only_item_after_page_break_over_dead_rows` fails, the cleanup does not run.

Proposed reply:

```markdown
Fixed in v4, in "service: decide a static-only row at the end of its partition": the `try` now starts before the first write.
```

## 8. Skip the test when the server forbids configuration writes

[Comment](https://github.com/scylladb/scylladb/pull/32081#discussion_r4882319825) on `test/alternator/test_system_tables.py`.

Comment by coderabbitai[bot], 2026-12-11.

Against a server with `alternator_allow_system_table_write=false`, the test fails when it lowers the tombstone limit.

Proposed reply:

```markdown
Fixed in v4 as suggested, in "service: decide a static-only row at the end of its partition".
```

## 9. Reject an item on a page which stops inside its partition

[Comment](https://github.com/scylladb/scylladb/pull/32081#discussion_r4882319832) on `test/alternator/test_system_tables.py`.

Comment by coderabbitai[bot], 2026-12-11.

The test checks only the items of all pages together. So it passes if a page which stops inside the partition returns the item early.

Notes:
- The old logic returns the item on that page, so with this check the test fails until the node supports `READ_FRONTIERS`. It is marked `xfail` until "paxos: decide the values of a PREPARE phase by the frontiers of the replies", like the other tests which the old logic fails.

Proposed reply:

```markdown
Fixed in v4, in "service: decide a static-only row at the end of its partition": every page whose `LastEvaluatedKey` lies inside the test partition must return no item of it. The final exactly-once check stays.
```

## 10. A failed check in the querier cache test aborts the test binary

[Comment](https://github.com/scylladb/scylladb/pull/32081#discussion_r4882319840) on `test/boost/querier_cache_test.cc`.

Comment by coderabbitai[bot], 2026-12-11.

If a check of `check_reuse_after_stop_at_last_row()` fails, a querier is destroyed without `close()`, and the test binary aborts.

Proposed reply:

```markdown
Fixed in v4, in "replica: make a page read with a cached querier equal a page read with a new one". The first querier goes into the cache before any check, so the cache closes it. The reused querier is closed by a deferred action.
```

## 11. Add the issue reference to the cluster test

[Comment](https://github.com/scylladb/scylladb/pull/32081#discussion_r4882319848) on `test/cluster/test_secondary_index_paging.py`.

Comment by coderabbitai[bot], 2026-12-11.

The comment of `test_index_limit_after_rows_deleted_on_one_replica` describes a fix but names no issue.

Proposed reply:

```markdown
There is no separate issue for this bug. The series fixes many bugs which its randomized test found, and SCYLLADB-4319, which the cover letter references, covers them. In v4, the comment describes the old behavior as the behavior of the old logic, without READ_FRONTIERS.
```

## 12. Add the issue reference to the cqlpy test

[Comment](https://github.com/scylladb/scylladb/pull/32081#discussion_r4882319854) on `test/cqlpy/test_secondary_index.py`.

Comment by coderabbitai[bot], 2026-12-11.

The comment of `test_partition_key_index_no_static_only_row_after_returned_rows` says "Before the fix" but names no issue.

Notes:
- This bug never existed on master. The test guards the continuation code which the series adds.

Proposed reply:

```markdown
This bug was never released: the test guards the continuation code which this series adds, so there is no issue to reference. In v4, the comment states the failure as a condition: if the continuation asked for static content, the second page would return the row (0, null, 1).
```

## 13. Assert that the stale index entry exists

[Comment](https://github.com/scylladb/scylladb/pull/32081#discussion_r4882319857) on `test/cqlpy/test_secondary_index.py`.

Comment by coderabbitai[bot], 2026-12-11.

The test relies on a one-shot injection to leave an index entry for a deleted row, but does not check that it did.

Proposed reply:

```markdown
Fixed in v4 as suggested, in "service: decide a static-only row at the end of its partition".
```
