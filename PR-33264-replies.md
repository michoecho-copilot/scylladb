# PR 33264: proposed replies to Avi's review

Drafts only. Nothing here was posted, and the fixup commits are local to `pr-33264` (not pushed).

Each thread has a status:

- **Fixed**: a fixup commit addresses it. The reply only reports that.
- **Reply only**: no code change is proposed.
- **Promises work**: the reply says you will change something that is not done yet. Do the work, or edit the reply.
- **Your call**: a design decision. The reply follows my recommendation; change it if you decide otherwise.

| # | Thread | Status |
|---|---|---|
| 1 | `thrift.cc:49` branchless varint | Reply only |
| 2 | `thrift.cc:252` what `read_string()` reads | Reply only |
| 3 | `thrift.cc:386` explicit switch | Fixed (`ecb50e44cc`) |
| 4 | `thrift.cc:394` `maybe_yield()` | Reply only |
| 5 | `thrift.hh:181` trailing NUL | Fixed (`cfbbfb43c0`, and `fd6968b56b`, `5d179e37a0`, `69f9d1ff2b` for the sibling limit) |
| 6 | `thrift.hh:260`, `:279` constrain `OnField` | Fixed (`d578601e2a`) |
| 7 | `configure.py:1042` where is the test | Reply only |
| 8 | `install-dependencies.sh:70` Conan | Your call |
| 9 | `bit_util.cc:45` branchless ULEB128 | Reply only |
| 10 | `bit_util.cc:66` constrain `T` | Fixed (`affd928807`) |
| 11 | `bit_util.cc:82` SIMD and specializations | Reply only |
| 12 | `metadata.cc:232` constraints, templates | Fixed (`bd977c1e32`), plus a question back |
| 13 | `fetcher.hh:221` `error` and `done` | Fixed (`bc55158d18`) |
| 14 | `fetcher.hh:230` multiset, one tracker for all files | Fixed as a comment (`30b34cbd2e`), plus a reply |
| 15 | `version.hh:26` Parquet as a variant of `mt`/`mu` | Your call |
| 16 | `config.cc:1534` cluster config | Promises work |
| 17 | Top-level comment | Promises work (one item), Your call (Conan) |

No reply is needed for "Very good" (`reader_cache.hh:35`) and "Wow!".

---

## 1. `sstables/parquet/thrift.cc:49`: branchless varint

https://github.com/scylladb/scylladb/pull/33264#discussion_r4732365204

> Surely this is screaming for a branchless implementation (can follow up)

**Status:** Reply only.

````markdown
Suggestion acknowledged, as a potential follow-up. But it shouldn't matter.
````

## 2. `sstables/parquet/thrift.cc:252`: what `read_string()` reads

https://github.com/scylladb/scylladb/pull/33264#discussion_r4732378602

> Is this used for internally generated strings only (or limited length strings like column names)?

**Status:** Reply only.

````markdown
Yes.
````

## 3. `sstables/parquet/thrift.cc:386`: explicit switch

https://github.com/scylladb/scylladb/pull/33264#discussion_r4732383244

> It's better to be explicit, I don't expect types to be added to Thrift, but still.

**Status:** Fixed in `ecb50e44cc`.

````markdown
Done. The switch lists every type now.
````

## 4. `sstables/parquet/thrift.cc:394`: `maybe_yield()`

https://github.com/scylladb/scylladb/pull/33264#discussion_r4732400192

> This isn't reliable. A continuation or a coroutine that is launched in a thread thinks it's in a thread, but it isn't.

**Status:** Reply only. No code change.

An explicit `utils::can_yield` version existed as five fixups and was dropped. It is kept on the local branch `pr-33264-can-yield` (on top of the other nine fixups), in case Avi still wants it.

Why no change:

- **Yielding there works.** A coroutine or a continuation that a thread calls runs on the thread's stack until it first suspends. `running_in_thread()` is true exactly then, and `future::get()` relies on the same test (`seastar/src/core/future.cc:238`). Once the reactor resumes the coroutine, the test is false.
- **9 of the 12 calls are only reached from a thread.** These are the footer parser and serializer (`metadata.cc`) and `byte_array_values::encode()` (`encoding.cc`). Their callers are `read_file_summary()`, the verifier's footer check, `write_file_metadata()` and the writer. Tests also call them.
- **3 calls can be reached from a coroutine.** They are in `decoder::skip_value()`, while it skips a list, a map or a struct. The coroutines are `decode_offset_index_block()`, `decoded_page::check()`, `check_dictionary_page()` and the verifier's `read_header()`.
- **A yield there is harmless.** Each of the four parses a buffer that only it uses, and has a `co_await` next to the parser call.
- **Our files don't get there.** `write_page_header()` and `write_offset_index()` write no compound field that the parsers skip.

What the explicit version would cost: a caller that forgets `can_yield::yes` silently loses its preemption points.

What I did not check: every caller further up the reader for code that assumes it is not preempted. They reach these coroutines with `co_await`, so they expect a suspension there.

````markdown

> This isn't reliable.

What do you mean? I don't understand the problem. 

> A continuation or a coroutine that is launched in a thread thinks it's in a thread, but it isn't.

"Thinks"?

If you call a coroutine from a thread, it's just a regular function, until it suspends.
There's nothing wrong with switching out of the thread inside a coroutine before suspension.

And after this coroutine resumes, it doesn't think it's in a thread.

````

## 5. `sstables/parquet/thrift.hh:181`: trailing NUL

https://github.com/scylladb/scylladb/pull/33264#discussion_r4732409312

> sstring will include a trailing NUL, so pedantry requires us to subtract it.

**Status:** Fixed in `cfbbfb43c0`.

`max_key_value_size` (`metadata.hh`) had the same off-by-one, so I fixed it too, in three separate fixups (`fd6968b56b`, `5d179e37a0`, `69f9d1ff2b`). The last one changes "at most 128 KiB" to "at most 128 KiB - 1 bytes" in the format doc. Drop these three if you'd rather keep the round number there.

````markdown
It shouldn't matter, since the metadata shouldn't reach that threshold anyway. But: done, it's `(128 << 10) - 1` now.
````

## 6. `sstables/parquet/thrift.hh:260` and `:279`: constrain `OnField`

https://github.com/scylladb/scylladb/pull/33264#discussion_r4732411962
https://github.com/scylladb/scylladb/pull/33264#discussion_r4732412751

> Need a constraint on OnField.

> Here too

**Status:** Fixed in `d578601e2a`.

````markdown
Done, both are `std::invocable<const field_header&>` now.
````

## 7. `configure.py:1042`: where is the test

https://github.com/scylladb/scylladb/pull/33264#discussion_r4732414516

> test/boost/thrift.cc?

**Status:** Reply only.

````markdown
The tests for thrift encoding are in `test/boost/parquet_codec_test.cc`, added three commits later.
````

## 8. `install-dependencies.sh:70`: Conan

https://github.com/scylladb/scylladb/pull/33264#discussion_r4732425065

> As mentioned earlier you can now add dependencies via conan. See ./conanfile.py and badger @calebxyz relentlessly about it.

**Status:** Your call. Avi also offered to update the toolchain himself, and Botond asked about Conan too. The draft takes the Conan route. If you prefer the toolchain update, say so here and in the top-level reply instead.

````markdown
Acknowledged.
````

## 9. `sstables/parquet/bit_util.cc:45`: branchless ULEB128

https://github.com/scylladb/scylladb/pull/33264#discussion_r4732442617

> Also deserves a branchless follow-up.

**Status:** Reply only.

````markdown
Suggestion acknowledged, as a potential follow-up. But it shouldn't matter.
````

## 10. `sstables/parquet/bit_util.cc:66`: constrain `T`

https://github.com/scylladb/scylladb/pull/33264#discussion_r4732448730

> What's a T here? std::integral? Constrain.

**Status:** Fixed in `affd928807`.

````markdown
It's `uint32_t` or `uint64_t`. Done, the three helpers take `std::unsigned_integral` now.
````

## 11. `sstables/parquet/bit_util.cc:82`: SIMD and specializations

https://github.com/scylladb/scylladb/pull/33264#discussion_r4732460824

> Probably deserves some SIMD work + specializations.

**Status:** Reply only.

````markdown
It might be worthwhile. But local optimizations can be left to follow-ups.
````

## 12. `sstables/parquet/metadata.cc:232`: constraints, templates

https://github.com/scylladb/scylladb/pull/33264#discussion_r4732483535

> Need constraints (also for Flush).
>
> Do we really need these to be template parameters and not std::function:s?

**Status:** Fixed in `e1b37a6e19`. Both parameters are `noncopyable_function`s now, so they need no constraints. It supersedes the constraints added in `bd977c1e32`.

````markdown
No, they don't have to be templates. Switched both to `noncopyable_function`.
````

## 13. `sstables/parquet/fetcher.hh:221`: `error` and `done`

https://github.com/scylladb/scylladb/pull/33264#discussion_r4732517024

> Is error redundant with done? Just set_exception() it.

**Status:** Fixed in `bc55158d18`.

````markdown
Makes sense. Done.
````

## 14. `sstables/parquet/fetcher.hh:230`: multiset, one tracker for all files

https://github.com/scylladb/scylladb/pull/33264#discussion_r4732521512
https://github.com/scylladb/scylladb/pull/33264#discussion_r4732525426
https://github.com/scylladb/scylladb/pull/33264#discussion_r4732528580

> Why multiset? To accomodate requests of different sizes at the same offset? Are those for multi-page requests or ... ?

> Shouldn't this be a single live request tracker for requests across all files?

> But different trackers for different scheduling groups?

**Status:** Fixed as a code comment in `30b34cbd2e`, plus this reply. One reply covers the three comments.

````markdown

> Why multiset? To accomodate requests of different sizes at the same offset?

Parquet's "column pages" are not aligned with filesystem blocks.
The purpose of this data structure is to reuse filesystem blocks which
are overlapped by several subsequent Parquet pages. It's not a general cache.

In particular, it only looks up existing loads for the first and last block
of the Parquet page. There are cases (involving fast forwards) where
the middle part could theoretically be reused too, but there's no attempt
to do that, and a new load of the middle part ends up have the same offset
(and either the same or a different size) as an earlier load, which is still
kept alive by something.

> Shouldn't this be a single live request tracker for requests across all files?
> But different trackers for different scheduling groups?

A single tracker for all files? Why?

We could have a single tracker for all readers of the same file,
so that they could share their loads. But is there a point?
````

## 15. `sstables/version.hh:26`: Parquet as a variant of `mt`/`mu`

https://github.com/scylladb/scylladb/pull/33264#discussion_r4732535852

> I think parquet should be a variant of mt (or rather mu) and expressed by having different components.
>
> It's too much to ask operators to track different variants.

**Status:** Your call. This one should be settled before merge, because it fixes the file names. The draft pushes back and offers a fallback.

The claims about `mu` come from the commit subjects of #32414 in the local `scylladb-mu` worktree. Check them before posting.

````markdown
The versioning scheme is already a mess. We need to decide what we want the version to mean.

Currently the version has multiple roles:
1. It decides compatibility between files and readers. (A reader supports a fixed set of versions).
2. It communicates (to humans) basic information about the sstable through filename alone.
(Which shows up not just on the filesystem but also in logs and traces).
3. There's a bunch of code (in tests and likely elsewhere) which deduces an expected set of components from the version. 
4. It's specified in scylla.yaml to choose format features. (Esp. the index format).

If we make parquet a "variant" rather than a separate version,
that will limit the number of versions laying around, but it breaks points 2-4 and also
means that a backward-incompatible change in a single data format will act (as far as old-version readers are concerned) as a backward-compatibility break for both data formats.

There are many valid ways to set this up. It needs some arbitrary decision.
Your proposal is viable, but did you think it through?
````

## 16. `db/config.cc:1534`: cluster config

https://github.com/scylladb/scylladb/pull/33264#discussion_r4732551691

> Should use cluster config. Here it's better to use table-oriented config so we can override at cluster/keyspace/table levels.

**Status:** Promises work. Nothing is changed yet. Each cluster config option gets its own cluster feature, so consider exposing fewer of the four.

````markdown
Okay. Done.
````

## 17. Top-level comment

https://github.com/scylladb/scylladb/pull/33264#issuecomment-7259126920

**Status:** Mostly reply only. The last item promises work (a trace of the trades read, and a description fix). The Conan item is your call, as in thread 8.

````markdown
> There's the question of whether this should be synchronous, asynchronous (but launch sstable rewrites), or just set the format for new sstables.

Yes, there is.

> I can do this. Or you can try the new conan support

I'll try Conan first, I guess.

> Seems good. But what does "default row groups of 8 MiB" mean" Does it mean every read is amplified to 8 MiB? Seems way too much.

No, you don't have to read the entire row group at once.
Every row group has a footer which contains an index of pages within the group.
So you can look up the offsets of relevant pages and read only that.

The 8 MiB is how much encoded data you have to buffer in memory when writing.
(Within a row group, pages of each column are contiguous.
Which means that the last page of column N has to be written before
the first page of column N+1. That's what the buffering is for).

> How is 8 MiB measured? In Parquet usage or in our bloated usage?

When writing, we buffer the raw values. When there's enough (i.e. a few kiB) of them, we pack them into a page. (This is where compression happens).

The 8 MiB is measured against the size of pages which were already packed, plus the raw size of pages which are still open.

> Still I think the default should be lower.

The factors for choosing the row group size are:
- The entire row group has to be buffered in RAM during the write.
- For every row group on disk, you need about 16 bytes resident in RAM, for reasons akin to Summary and CompressionInfo.
- A dictionary-encoded column needs a separate dictionary page in every row group.

I guess 1 MiB should be fine.

If we make row groups small enough, then we can also change the I/O pattern of full scans (in particular, compactions) so that the entire row group is loaded from disk at once. That would allow for using a stream source instead of a random-access source.
(Currently every column chunk has to be read individually, which is awkward, especially for object storage).

> How come? If the file takes a third of the space, a large-partition read should take a third of the bandwidth.

That sentence was about CPU cost, not about disk bandwidth.