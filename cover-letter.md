It turns out that our paging and reconciliation logic has a whole litany of small and unlikely correctness issues. In the right circumstances, results can lose rows, repeat rows, return deleted rows, return a static-only row which should not exist, or fail assertions. For details, see below and look at individual commits. There's too much of them to list the cases in the introduction.

This series adds a randomized test for paging and reconciliation.
Initially, I put this test in a loop of: run the test until failure, let AI analyze the failure, write a fix, restart the test.
This loop got to 38 patches (sic) before the test stopped failing. (And those failures and fixes were pretty much independent, at least in the sense that the test, which was starting from the same seed each time, was failing on a later and later iteration every time, without regressing prior cases).
This series is an attempt to fix those problems in a more principled way, by establishing some invariants.

### Test infrastructure

The first five commits extract some logic to separate functions to make the read path testable, and then add the test:
- The replica's page driver moves into `replica::read_data_page()` and `replica::read_mutation_page()`. The coordinator's page decisions move into `service/read_page_resolution.{hh,cc}`. Neither move changes behavior.
- `test/lib/read_model` computes the complete answer of a SELECT over a small history of writes, independently from the database's read path. It serves as the test oracle.
- `test/lib/paged_read` runs a query through the production CQL layer, pager, coordinator decisions and replica page driver, over simulated replicas which hold various parts of the write history. The harness controls replica placement, page size, limits, cluster features, querier cache evictions, repairs and the order of replies.
- `test_general` in `paged_read_test` draws random cases, checks every page of a read against the model, and shrinks a failing case to C++ expressions which then can be used to replay it.

Later commits add checks to the harness as the new paging rules need them. The fixed test cases named `test_witness*` come from shrunk failures.

### New paging rules

#### 1. A page from a cached querier must equal a page from a fresh querier for the same read command

When a page continued a partition with a cached querier, the replica rebuilt the partition's state (partition tombstone, static row, open range tombstone) and there were subtle bugs for each piece of that rebuilt state. The querier cache could also reuse a reader whose position or ranges did not quite match the next page request.

Now a cached querier has a different resume path: it unpops the saved partition state into its reader. The reader then feeds the compactor the same fragments which a new reader would produce at the resume position. The querier cache also reuses a querier only if the next page starts exactly where its reader stopped, and asks for exactly what the reader's slice has left. This exact check covers the single-shard querier. The shard readers of a multishard range scan (a vnode table on a node with several shards) keep the old position checks, with one addition, see rule 5. Also, only fragments after the page's start count against the tombstone limit, so every page makes progress regardless of how low that limit is. (In practice it is never low enough for this to matter, but it makes the readers more amenable
to testing).

The paged_read_test re-reads every cached-querier page with a new querier and fails if the two results differ.

This rule needs no new cluster-level changes.

#### 2. Matching digests mean that the replicas agree on what makes each returned row live

When the digests of all replicas match, the coordinator returns the data reply without reconciling it.
So matching digests must mean that the replicas agree on the rows of the result.

A row is live if its marker is live, or if any of its cells is live, whether the query selects the cell or not.
The replicas' versions are merged per marker and per cell, by timestamp.
But the digest of a row covered only its key, its tombstone and its selected cells.
So two replicas could return the same row with matching digests, for reasons which cancel out in the merge.
For example, take a query which selects neither of the regular columns v1 and v2.
Replica 0 has v1 with timestamp 1, and a tombstone of v2 with timestamp 4.
Replica 1 has v2 with timestamp 2, and a tombstone of v1 with timestamp 3.
Each replica returns the row, and the digests match. But the merged row is dead.

The static-only row had the same problem.
Normally, when a partition has live static columns, they are emitted (if selected)
as extra columns added to emitted clustering rows.
But when there are no live clustering rows, a special row ("static-only row") with a null
clustering key is emitted instead.
If the query selects no static column, the digest of such a partition covers only the partition key.
The digest also covers the key of a partition which returns nothing, if the replica read a tombstone of that partition.
So one replica could return a static-only row, another could return nothing, and their digests would match.

A new digest algorithm, `xxHash_v2`, fixes this.
It covers everything that `xxHash` covers, in the same order.
After the selected cells of each returned row, it also covers a tag and the first of these which applies:
- nothing, if a selected cell is live;
- the row marker, if it is live;
- the live cells of the row, each with its column (for a collection, its live elements).

In each case, matching digests mean that the replicas have the same reason for the row to be live, and that reason survives the merge.
The static row is covered in the same way when its partition returns it alone.
Only the end of the partition tells whether it does, so the replica hashes the static cells when it reads the static row,
and adds that hash to the digest at the end of the partition.
Dead cells are left out, because replicas purge cell tombstones at different times (by their own repair history, in the `repair` mode of `tombstone_gc`).
If the digest covered them, such replicas would mismatch on every read until their purge times caught up.
The result still carries only the selected columns. A cell usually caches its hash, so an unselected cell costs a hash of 8 bytes.

Replies whose `xxHash` digests differ also have different `xxHash_v2` digests.
So the coordinator reconciles and repairs wherever it did before.
In particular, the digest still covers the key of a partition which returns nothing.

`xxHash_v2` does not cover tombstones of data which the replica read but does not return:
deleted rows, range tombstones and tombstone-only partitions (except their keys, as before).
Cassandra's digest covers them. So a read with matching digests can leave such a tombstone unrepaired.
This series does not change that.

#### 3. Every reply states how far the replica read

The coordinator used to guess how far each replica read from indirect signals:
the last_position field of the data reply, the short-read flag, the row count, the limits,
the last row in the reply. Those guesses were wrong in many cases which would cause several subtle bugs.

Now a replica can explicitly report a frontier (`query::read_frontier`):
the position where its reader stopped, or no position if it reached the end of the requested ranges.
The reply holds all of the replica's data before the frontier.
A mutation reply also lists "skips": partitions which the replica left early because of PER PARTITION LIMIT.
DISTINCT is also now expressed as a per-partition limit of one,
so a coordinator can ask for more rows of one partition of a DISTINCT query.

#### 4. The coordinator combines replica replies up to the common frontier, then resumes from there

When digests differed, the coordinator estimated from row counts whether the merged data was enough to fill a page, and retried with larger limits when it was not. These estimates were wrong in many ways.

Now each reconciliation round takes the common frontier of the replies: the earliest stop (or skip, if after the merge the combined replies don't fulfill the per-partition limit of that partition).
It keeps only the merged data before the common frontier, and computes the repair mutations from it. If the page needs more rows and may not end short, the next round starts from that point. A round now never repeats with larger limits. Progress follows from rule 1, because every replica reads past the start of its page.

When digests match, the coordinator also uses the frontiers. If the earliest stop leaves the page below its limits and the page may not end short (`allow_short_read` slice option is off), or leaves an undecided static-only row, the coordinator treats the result as a mismatch and reconciles.

#### 5. A static-only row decision is delayed to the end of its partition

Whether a partition yields a static-only row, or a DISTINCT row, depends on the whole partition. But a page can stop inside a partition. The replicas and the coordinator treated that stop as the partition's end. A page could return a static-only row, and the next page could return a live row of the same partition. A DISTINCT query could also skip a partition whose first live row came after the cursor.

Now the coordinator returns a row of such a partition only when the data before the common frontier is enough to seal the decision. Otherwise the page returns no row of the partition. The pager records this in a new paging state field, `partition_row_pending`. When it is set, the next page continues the unfinished partition from the cursor. (Before the patch, a DISTINCT query skipped to the next partition instead.) Unless the query restricts the clustering key, the next page also sets `always_return_static_content`, so that the replicas can return the pending static-only row. A saved shard reader of a multishard range scan may have read that partition to its end, and then it cannot return the row. The querier cache drops a saved shard reader for such a page, and new readers serve it.

When digests match and the data reply ends with such an undecided row, a paged read drops the row and ends the page short at the common frontier, as the reconciliation would. Only a read which may not end short, or which does not ask for partition keys, falls back to reconciliation.

#### Quadratic behavior of LIMIT (and PER PARTITION LIMIT and DISTINCT)

A replica stops after a per-partition limit or the row limit, which count only live rows. When another replica deleted those rows, the merge finds them dead. The next round or page can only resume where the earliest replica stopped. So, effectively, each round or page advances by just one LIMIT's worth of rows.
For a plausible example: when one replica has many live rows,
and another replica has a row tombstone for each of those rows,
a `LIMIT 1` query would read a separate page for each row.

So we try to ameliorate it by dynamically changing the replica-side limits. We add an 8-bit "exponent" field to the paging state, for each
of the two limits (per partition and total), which scale the replica-side limit by 2**x.
Each exponent grows by 1 after a round which its limit cut short. It shrinks by 1 after a round which produced at least twice what the page needed.
For the example above, it makes the number of rounds logarithmic
instead of linear.
The row limit grows only up to the page size, to respect it as the client-chosen bound on per-page work.

### SERIAL reads

A SERIAL read runs as a Paxos round. In the PREPARE phase, each replica also reads the values: one replica returns data, the others return digests. If all digests match, `cas()` uses that data. Otherwise it reads the values at QUORUM through `storage_proxy::query()`, which follows the rules above. The rules needed two changes on this path:
- `cas()` passes on what the QUORUM read decided: whether it held back a row under rule 5, and the suggested limit exponents. Before, the pager never asked for the held-back row again, and a paged SERIAL read lost it.
- The PREPARE phase decides its values by frontiers. Before, PREPARE replies carried no frontier, so a reply which stopped short on the tombstone limit could match a reply which read further, and rows were lost. Now the command of a SERIAL read asks for frontiers, and each replica returns the frontier of its read with its promise. If the digests match, the coordinator ends the data at the earliest frontier stop, as in the first round of other reads (rules 3 to 5). If the page may not end there, the round reads at QUORUM. A page which stops on the byte limit on every replica is still served from PREPARE. Conditional writes are not affected: their commands do not ask for frontiers, and their reads do not allow short reads. The QUORUM read gets a copy of the command, because `do_query()` prepares its command for a frontier read in place, and the PREPARE phases of later rounds read with the same command.

The harness runs SERIAL reads of one partition through Paxos rounds, with the same checks as other reads.

### Indexed queries

The base table read of an indexed query reads short pages from `storage_proxy`, but it does not go through the pager. The index code turns each base table page into the paging state of the index view, which cannot express a position inside a base partition. It can move that state only to the last row of the page. With frontiers, the base table read needed two changes:
- A short page which holds no row continues from its cursor. For example, a page can end at the common frontier after rows which the merge finds dead. Before, the index code returned the index view's paging state unchanged, and the next page skipped the base rows after the cursor. This bug predates the series: master loses the rows in the same scenario. Without the feature, it stays.
- A short page whose cursor's partition has a pending static-only row (rule 5) continues that partition, with `always_return_static_content`. It does so only if the read could have returned the row: its clustering ranges select the whole partition, or it asks for static content. Before, the row was lost.

The continuation goes on until the page holds a row and no partition is pending, or until the ranges of the read end. The number of reads in one page is not bounded, and a FIXME says so. A continuation read which returns a row and ends short again ends the page, and the reads queued after it do not run.

### Smaller fixes

These are independent of the rules above:
- `frozen_mutation_consumer_adaptor` no longer feeds range tombstone changes to a consumer which asked to stop. Before, the adaptor could feed the consumer a range tombstone change after it asked to stop, which moved the page's cursor past a live row.
- The pager counts PER PARTITION LIMIT rows of the cursor's partition, not of the page's last partition. Before, a page which ended short without a row of the cursor's partition could make the next page either drop rows within the limit or return rows beyond it.
- `result_view::calculate_last_position()` reacts to a page without a partition with `on_internal_error()` instead of `SCYLLA_ASSERT`.

### Compatibility

Rules 2 to 5 change what replicas send, or how the coordinator interprets it. They apply only when every node has the new `READ_FRONTIERS` cluster feature. Wire changes:
- In `query::result` and the `read_digest` verb, `wire_position` replaces `last_position`. The coordinator interprets it as a last_position (as used by the legacy logic) or as a frontier stop position,
depending on what it asked for.
- `reconcilable_result` gains new fields for the stop position and the list of skips.
- The paging state gets the `partition_row_pending` flag.
- For internal tables read through Alternator, `LastEvaluatedKey` carries that flag in a new attribute, `:scylla:paging:static_row_pending`, when it is set. An older node ignores the attribute.
- For an Alternator table with a sort key, `LastEvaluatedKey` carries the existing attributes `:scylla:paging:region` and `:scylla:paging:weight` when the page's cursor has no clustering key. Before, such a `LastEvaluatedKey` had no sort key, and the next request rejected it. This happens rarely: a reconciled short page which ends at the end of a partition, or a page which ends right after a partition that holds only a partition tombstone written through CQL. The second case exists without the feature too, so this change applies regardless of it. A client which passes `LastEvaluatedKey` back unchanged keeps working. An older node ignores the attributes, and rejects such a key as before.
- The paging state gets two one-byte exponents of the reconciliation's limits. They come from the client, so the coordinator clamps them. Any value gives correct pages, and a forged one costs at most a page of replica reads per round. An older coordinator drops them, which resets the limits to the query's.
- The new digest algorithm is requested only with the feature. The verbs already carry the algorithm.
- The Paxos `promise` gets a versioned field with the frontier of the replica's PREPARE read. The coordinator asks for frontiers in PREPARE only with the feature, so every participant sends the field. A reply without a frontier makes the round read at QUORUM.

Reads of logstor tables keep the old logic, also with the feature. A logstor replica accepts only writes of whole partitions, and the frontier reconciliation repairs parts of partitions.

Without the feature, the coordinator and the pager run the old logic, which is (hopefully) unchanged.
Its known defects stay present in mixed-version clusters.
Rule 1, the smaller fixes and the encoding of Alternator's keyless cursors apply regardless of the feature. The only change made specifically to the old logic converts a `SCYLLA_ASSERT` into an internal error.

### Testing

The randomized test, `test_general`, runs a small number of iterations by default.
In preparation for this series, it was run for millions of iterations.
With `READ_FRONTIERS`, every run must match the model's complete answer. Without it, the test only checks a weaker contract: a run must avoid internal errors other than the known one, and must pass the checks of the replica replies and the repairs.
A run which enables the feature in the middle of a query checks the weaker contract before the upgrade. From the upgrade on, its rows must match the model's answer resumed at the paging state which the old logic left.
The harness sends the replies of the simulated replicas through the IDL, like the read verbs do. `test_multishard_replica` checks the code which reads a range on several shards of a node, `query_data_on_all_shards()` and `query_mutations_on_all_shards()`. It reads random histories from a real node with two shards, and checks every reply and the rows against the model.

The node supports `READ_FRONTIERS` only from the last commit which the feature gates, so that no cluster enables the feature with only part of its code. In the commits before, only `paged_read_test` tests the new logic, because its harness turns the logic on directly. The cqlpy and cluster tests run the old logic there, and a test which the old logic fails is marked `xfail` until then.

There are also a bunch of fixed-scenario tests demonstrating some bugs fixed by each patch, and some tests which check that the limit multiplication does its basic job.
(Note that most of the fixed-scenario test cases have been simply extracted from the (shrunk) failures of the randomized tests, not written from scratch with readability in mind).

The new tests are quick and stable. The figures below were measured at the end of the series, and include the start of the test process.
In dev mode, every new test case takes at most 2 s, except `test_index_limit_after_rows_deleted_on_one_replica`, which takes 7 s.
In debug mode, most cases take about 2 s, mostly to start the test environment. The longest are `test_index_limit_after_rows_deleted_on_one_replica` (13 s), `test_model_matches_unpaged_cql_on_random_histories` (12 s), `test_digest_of_random_replicas` (10 s), `test_client_retries` (7 s), `test_changing_coordinator` (7 s) and `test_general` (6 s).
`--repeat 100 --max-failures 1` over all new tests passed in dev and in debug mode. Each run had 6600 test runs, of which 200 were the expected failures of the two `xfail` tests of SCYLLADB-4057.
The commit messages give the figures of each test.

Each commit of the series builds in dev mode and passes the tests which the series touches.
At the end of the series, the boost, cqlpy and Alternator suites pass in dev mode, and so do the cluster tests of paging, read repair, LWT and tablets.

This is too invasive for backporting. If some of those problems need fixing in past releases, that would need separate narrow patches.
(A few have already been created and merged, for reasons unrelated to this series).

Fixes: SCYLLADB-4319
