/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

// The write side of the Parquet codec: column writers and the file writer.
//
// The caller declares a schema (schema.hh), appends entries to leaf
// columns, and ends each row. The writer knows Parquet only. It knows
// nothing about CQL types, mutation fragments, or sstables.
//
// File layout:
//
//     PAR1
//     row group 0: in-place chunks in file order, then their OffsetIndexes in the same order
//     row group 1: the same
//     ...
//     late chunks (all null, no OffsetIndex)
//     footer (FileMetaData), footer length (4 bytes, little endian), PAR1
//
// In the footer, ColumnChunk.file_offset is 0, RowGroup.ordinal is the index
// of the row group (only up to 32767, the largest value of the field),
// RowGroup.file_offset is the start of its first in-place chunk, and
// RowGroup.total_compressed_size counts all its chunks, late ones included.
//
// An encrypted file (writer_config::encryption) has the same layout, with
// modular encryption (encryption.hh):
//
// - The magic bytes are `PARE`.
// - Each page header and each OffsetIndex is a GCM module, and each page
//   body a CTR module. Offsets and sizes, in the OffsetIndexes and in the
//   footer, count the modules as they are in the file. The CRC of a page
//   covers its CTR module. `compressed_page_size` is the size of the CTR
//   module, and `uncompressed_page_size` the size of the plaintext before
//   compression.
// - The footer is FileCryptoMetaData (AES_GCM_CTR_V1, aad_file_unique, and
//   the key metadata if there is any), then FileMetaData as a GCM module.
//   The footer length covers both.
// - Every ColumnChunk has ColumnCryptoMetaData ENCRYPTION_WITH_FOOTER_KEY.
// - The AAD of a module of a late chunk has the ordinal of the chunk's own
//   row group.
// - The writer keeps whole units, so the column ordinals in the AADs of a
//   chunk are final when the chunk is written.
// - Arrow decrypts the late chunks, which lie outside the regions of their
//   row groups, because their offsets and sizes are exact.
//
// Units and file order. A unit is a top-level field of the schema: a child
// of the root, with all the leaves under it. The file's schema holds some
// of the units, and some of their leaves (see below). The file order is the
// order of the leaves in the file's schema, and the position of a leaf in
// it is the index of its chunk in every row group (the column ordinal of
// modular encryption). The file order is:
//
// - First, the units that have an always-present leaf, in declaration
//   order. They are in the file from the start.
// - Then the other units, in the order in which they enter the file. A
//   unit enters the file at the end of the row group in which one of its
//   leaves first has content. Units that enter in the same row group are
//   in declaration order.
// - Inside a unit, the leaves are in declaration order, which is the
//   depth-first order of the tree.
//
// With whole units (writer_config::whole_units), all the leaves of a unit
// are in the file from the moment the unit enters it. Units are only
// appended, so the position of a leaf never changes once its unit is in the
// file. Without whole units, a leaf is in the file only once it has content
// (or if it is always present). A leaf that first has content after its
// unit entered the file goes among the leaves of its unit, and moves the
// leaves after it. No part of a file without encryption depends on the
// positions of leaves.
//
// Invariants that a reader may rely on:
//
// - Data pages are Data Page V2, with a CRC (the standard CRC-32 of the page
//   bytes after the header), repetition and definition levels before the
//   values and outside the compressed part. `is_compressed` is false when
//   compression did not shrink the values, or when the values are empty.
// - A dictionary page, if any, is the first page of its chunk, PLAIN, with
//   a CRC. It starts at the chunk's start, and the first data page follows
//   it directly. Every chunk has data pages.
// - Every page starts at a row boundary, and pages of all columns are cut
//   at the same rows (page set boundaries), though a column may skip a cut.
// - A chunk is "in place" if it lies in its row group's region. The
//   in-place chunks of a row group are adjacent and in file order. The
//   first starts where the previous row group's OffsetIndex block ends
//   (after the 4 magic bytes for the first row group). Each next one starts
//   at the end of the previous one's last data page.
// - The OffsetIndex block of a row group directly follows its last in-place
//   chunk. It holds one OffsetIndex per in-place chunk, in the same order,
//   adjacent. A row group without in-place chunks has an empty region.
// - A column "has content" from its first entry that is a value or a null
//   with a definition level above 0. For each column, the chunks in place
//   are those of the row groups from the first one in which the column has
//   content to the last. Earlier chunks of the column are late: they are
//   entirely null (every entry at level 0), lie after the last row group,
//   and have no OffsetIndex. The late chunks are adjacent, in file order
//   and then in row group order, from the end of the last row group's
//   OffsetIndex block to the footer.
// - A column without content in the whole file is not in the file's schema,
//   unless it is declared always present, or the writer keeps whole units
//   and the column's unit is in the file. Such a column has only late
//   chunks.
// - Every chunk records its null count (entries with a definition level
//   below the maximum) in the footer.
// - The footer has no minimum, maximum, or sort order, and there is no
//   ColumnIndex.
//
// The footer length is a 32-bit field, so a footer above 4 GiB fails the
// write with footer_too_large. The footer holds about 100 bytes for each
// chunk, so this needs many small row groups of a wide table: for example
// a file of about 130 GiB with row groups of 128 KiB and 40 leaves.
//
// Bounds on a data page:
//
// - `num_values` (the entries, nulls included) is at most
//   max_page_values + max_page_set_rows, plus the entries of one row. A row
//   of a repeated column can have any number of entries, because a page
//   holds whole rows.
// - A page holds whole values, so a large value makes a large page. A page
//   above writer_config::max_data_page_size (at most 2016 MiB) of levels
//   and values fails the write with data_page_too_large.
//
// Size limits of an encrypted file. Modular encryption stores ordinals in
// 16 bits, and readers accept ordinals up to 32767. AES-GCM and AES-CTR with
// random nonces allow 2^32 encryptions under one key. The writer keeps an
// encrypted file within these limits (encrypted_file_limits):
//
// - Row groups grow with the file, so that a large file fits in 32768 row
//   groups. Row group i (counting from 0) is in growth step
//   k = floor(i / 2048). Its target is at least min(64 MiB, 128 KiB * 2^k),
//   whatever the configured size and the memory handle say, and at most
//   max(that, min(64 MiB, row_group_size * 2^k)). A configured size above
//   64 MiB is kept as it is. The sizes are buffered sizes
//   (buffered_size()), as without encryption. See
//   encrypted_row_group_target().
// - A row group ends at the page set cut at which it has 32767 page sets.
//   A column has at most one page per page set, null pages included, so a
//   chunk has at most 32767 data pages.
// - The writer counts the encryptions under the data key: two per data page
//   and per dictionary page, one per OffsetIndex, and one for the footer.
//   It counts ahead the ones that finish() will do for the late chunks of
//   the leaves in the file.
// - near_limits() tells when three quarters of the row groups or of the
//   encryptions are used, so that a caller that can continue in a new file
//   ends this one at a convenient boundary.
// - A schema with more than 32767 leaf columns fails the construction of
//   the writer. A file that would need more than 32768 row groups or 2^32 - 1
//   encryptions fails the write. Both raise encryption_limit_exceeded. The
//   failure is deterministic, so writing the same data again fails again.
//
// A file without encryption has none of these limits, and keeps the
// configured row group size.

#include <cstdint>
#include <limits>
#include <memory>
#include <optional>
#include <stdexcept>
#include <vector>

#include <seastar/core/sstring.hh>

#include "bytes_ostream.hh"
#include "sstables/parquet/bit_util.hh"
#include "sstables/parquet/compression.hh"
#include "sstables/parquet/encryption.hh"
#include "sstables/parquet/metadata.hh"
#include "sstables/parquet/schema.hh"
#include "utils/chunked_vector.hh"
#include "utils/managed_bytes.hh"

namespace sstables {
class file_writer;
}

namespace sstables::parquet {

/// Thrown by writer::finish() when the footer has more than 4 GiB, the
/// most that its length field can hold. The file cannot be written, and
/// writing the same data again fails again.
class footer_too_large : public std::runtime_error {
public:
    using std::runtime_error::runtime_error;
};

/// Thrown when a data page would have more than
/// writer_config::max_data_page_size bytes of levels and values. A page holds whole rows, so this happens when one row
/// has about that much data in one leaf. The file cannot be written.
// FIXME: such a row cannot be flushed or compacted into a Parquet sstable.
// Fall back to the native format instead.
class data_page_too_large : public std::runtime_error {
public:
    using std::runtime_error::runtime_error;
};

/// Thrown when an encrypted file would exceed a limit of modular
/// encryption (see "Size limits of an encrypted file" at the top of this
/// file). The message names the limit. The file cannot be written, and
/// writing the same data again fails again.
class encryption_limit_exceeded : public std::runtime_error {
public:
    using std::runtime_error::runtime_error;
};

/// The limits of a file with modular encryption, and the growth of its row
/// groups that keeps a large file within them (see the top of this file).
/// The defaults are the real values. Tests set lower ones, so that a small
/// file reaches them. The writer takes the smaller of each limit and its
/// default.
struct encrypted_file_limits {
    /// The most leaf columns in the schema.
    uint32_t leaves = max_module_ordinal;
    /// The most row groups.
    uint32_t row_groups = max_module_ordinal + 1;
    /// A row group ends once it has this many page sets.
    uint32_t page_sets = max_module_ordinal;
    /// The most encryptions under the data key.
    uint64_t encryptions = std::numeric_limits<uint32_t>::max();
    /// Row group growth: the floor of the target in the first growth step,
    /// the largest grown target, and the row groups per growth step.
    uint64_t row_group_floor = 128 << 10;
    uint64_t max_grown_row_group_size = 64 << 20;
    uint32_t row_groups_per_growth_step = 2048;
};

/// The tunables of the writer. These are writer policies, not format
/// invariants, and the reader handles any values.
struct writer_config {
    /// The writer clamps the size tunables below to these maximums. Larger
    /// values would make pages, dictionaries, and row groups that take too
    /// much memory to write and to read.
    static constexpr uint64_t max_row_group_size = 1 << 30;
    static constexpr uint64_t max_page_size = 1 << 20;
    static constexpr uint64_t max_dictionary_page_limit = 1 << 20;

    /// The largest row group, in bytes of buffered data (see writer::buffered_size()).
    /// The memory handle may ask for less. Row groups of an encrypted
    /// file grow beyond it (see the top of this file).
    uint64_t row_group_size = 1 << 20;
    /// A page set is cut at the first row boundary after this many bytes of
    /// raw size (see writer::raw_size()) have been appended since the last cut.
    uint64_t page_set_size = 128 << 10;
    /// A column skips a page set cut while its pending page is smaller than
    /// this. Its size is the PLAIN size of its values plus the size of its levels.
    uint64_t min_page_size = 8 << 10;
    /// The size limit of a dictionary page. A chunk whose dictionary would
    /// grow beyond it falls back to another encoding. 0 disables dictionaries.
    uint64_t dictionary_page_limit = 4 << 10;
    /// A page set is cut at the end of a row in which a column's pending page
    /// reached this many entries. A column also takes a cut, whatever its
    /// page size, once its page has half as many. A gap of nulls is split at
    /// page set boundaries to respect it. See the bounds at the top of this file.
    uint32_t max_page_values = 1 << 16;
    /// A page set is cut after this many rows. It is clamped to
    /// max_page_values / 2.
    uint32_t max_page_set_rows = 1 << 14;
    /// A row group ends at the first page set cut at or after this many
    /// rows, so it can pass this by less than one page set. It is clamped
    /// to 2^30. With max_page_set_rows at most 2^29, a row group has fewer
    /// than 2^32 rows, which the reader requires.
    uint32_t max_row_group_rows = 1 << 30;
    /// The largest data page, in bytes of levels and uncompressed values.
    /// It is clamped to max_compress_input. Tests set it lower.
    uint64_t max_data_page_size = max_compress_input;
    compression_codec codec = compression_codec::uncompressed;
    /// The level of ZSTD and GZIP. The library's default if unset.
    std::optional<int> compression_level;
    /// The footer's created_by. The sstable writer sets it to
    /// `scylla version <version>`.
    sstring created_by = "scylla";
    /// Keep whole units in the file (see the top of this file): once a unit
    /// is in the file, so are all its leaves, even those without content.
    /// Then the position of every leaf is final when its first chunk is
    /// written, which modular encryption needs. The leaves without content
    /// cost one all-null late chunk per row group each.
    bool whole_units = false;
    /// Encrypt the file with Parquet modular encryption (see the top of this
    /// file and encryption.hh). The writer then keeps whole units, whatever
    /// whole_units says.
    std::optional<file_encryption> encryption;
    /// Applies with encryption only.
    encrypted_file_limits encrypted_limits;
};

/// The row group target of row group `row_group` (counting from 0) of an
/// encrypted file, with `row_group_size` configured, and `memory_target`
/// from the memory handle. See the top of this file.
uint64_t encrypted_row_group_target(uint64_t row_group, uint64_t row_group_size, uint64_t memory_target,
        const encrypted_file_limits& limits = {}) noexcept;

/// The largest row group target that a writer with `cfg` uses. A memory
/// handle must not cap the target below it.
uint64_t largest_row_group_target(const writer_config& cfg) noexcept;

/// The writer's link to the per-shard writer memory budget. The writer holds
/// it for its lifetime, and asks it for its row group target each time it
/// checks whether to end a row group, which is at each page set cut. The
/// writer caps the target at row_group_size, or in an encrypted file, at the
/// grown size, and raises it to the floor (see the top of this file). A row
/// group ends only at a page set cut, so it holds at least one page set
/// whatever the target.
class writer_memory_handle {
public:
    virtual ~writer_memory_handle() = default;
    virtual uint64_t row_group_target() = 0;
    /// The writer reports its memory_usage() before each call to
    /// row_group_target() and after each row group. A report replaces the
    /// previous one. The handle keeps the last one until it is destroyed.
    virtual void report_memory_usage(uint64_t bytes) noexcept {}
};

/// A handle with a fixed target, for tests and tools.
class fixed_writer_memory_handle final : public writer_memory_handle {
    uint64_t _target;
public:
    explicit fixed_writer_memory_handle(uint64_t target) noexcept : _target(target) {}
    uint64_t row_group_target() override { return _target; }
};

/// Counters of the work that the writer did. Tests use them to check the
/// cost per row without measuring time.
struct writer_stats {
    /// Entries appended. Nulls at level 0 are not counted, because the
    /// writer ignores them.
    uint64_t entries = 0;
    /// Times a page set cut or the end of a row group visited a column.
    uint64_t column_visits = 0;
    uint64_t page_set_cuts = 0;
    uint64_t data_pages = 0;
    uint64_t dictionary_pages = 0;
    /// Pages that fell back from a dictionary to another encoding, at the
    /// start of the fallback.
    uint64_t dictionary_fallbacks = 0;
    uint64_t row_groups = 0;
    uint64_t late_chunks = 0;
    /// Encryptions under the data key, in an encrypted file. The header of
    /// a data page counts from the moment the page is cut.
    uint64_t encryptions = 0;
};

/// What finish() reports about the file.
struct writer_result {
    uint64_t file_size;
    uint64_t rows;
    /// The total raw size of the rows. See writer::raw_size().
    uint64_t raw_size;
    uint64_t row_groups;
    /// The size and the checksum of the serialized FileMetaData. The
    /// checksum is the standard CRC-32 (crc32_utils).
    footer_info footer;
};

class column_writer;

/// Writes a Parquet file to a file_writer.
///
/// The writer buffers a whole row group in memory, in chains of contiguous
/// pieces of at most 128 KiB, then writes it out chunk by chunk, followed by
/// the OffsetIndexes. All methods that may write to the file_writer or compress
/// a page must run in a seastar thread: append(), append_null(), end_row(),
/// and finish(). The compression of a large page yields. The file_writer
/// must be at the start of the file, because Parquet offsets are file
/// positions.
///
/// Cost: an append costs constant amortized time, apart from encoding and
/// compressing the pages that it completes. Appends do no I/O. Ending a row costs
/// constant time, except when it cuts a page set, which visits only the
/// columns that received an entry since the previous cut, or ends a row
/// group, which visits every column that has state. A column has state once
/// it has content (see above). Before that, it costs nothing.
///
/// Nulls: a column records how many rows it has seen. A row that has no
/// entry for a column is null there (definition level 0). The column
/// records a gap of such rows as one run, when it next gets an entry or when
/// the row group ends.
class writer {
    sstables::file_writer& _out;
    schema _schema;
    writer_config _cfg;
    std::unique_ptr<writer_memory_handle> _memory;
    std::unique_ptr<page_compressor> _compressor;
    // Position of each column in schema order (the depth-first order of the
    // tree). The leaves of a unit have adjacent positions.
    utils::chunked_vector<uint32_t> _schema_position;
    // The unit of each column, as the index of the unit among the children
    // of the root.
    utils::chunked_vector<uint32_t> _unit_of;
    static constexpr uint32_t no_rank = std::numeric_limits<uint32_t>::max();
    struct unit_info {
        // The schema position of the first leaf, and the number of leaves.
        uint32_t first_position = 0;
        uint32_t leaves = 0;
        // The index of the unit in the file's order of units, once the
        // unit is in the file.
        uint32_t rank = no_rank;
        // With whole units: the position in the file of the first leaf.
        uint32_t first_ordinal = 0;
    };
    utils::chunked_vector<unit_info> _units;
    uint32_t _units_in_file = 0;
    // The leaves of the units in the file.
    uint32_t _leaves_in_file = 0;
    // The state of each column, null until the column has content.
    utils::chunked_vector<std::unique_ptr<column_writer>> _columns;
    // Columns with state from earlier row groups, in file order.
    utils::chunked_vector<column_id> _active;
    // Columns that got state in the current row group.
    utils::chunked_vector<column_id> _new;
    // Columns that received an entry since the last page set cut.
    utils::chunked_vector<column_id> _touched;
    // The rows of the current row group at which a page set started, after the first.
    utils::chunked_vector<uint64_t> _page_set_starts;

    struct row_group_record {
        int64_t num_rows;
        // The start of the first in-place chunk, if there is one.
        std::optional<int64_t> file_offset;
    };
    utils::chunked_vector<row_group_record> _row_groups;

    bool _magic_written = false;
    bool _row_open = false;
    bool _force_cut = false;
    bool _finished = false;
    uint64_t _rows_before = 0;      // rows in finished row groups
    uint64_t _rg_rows = 0;          // rows ended in the current row group
    uint64_t _page_set_rows = 0;
    uint64_t _page_set_raw = 0;     // raw size appended since the last page set cut
    uint64_t _row_raw = 0;
    uint64_t _total_raw = 0;        // raw size of the ended rows
    uint64_t _flushed_data = 0;     // bytes written for finished row groups
    // Buffered bytes of the current row group: encoded pages, and the raw size of pending pages.
    uint64_t _rg_encoded = 0;
    uint64_t _pending_raw = 0;
    // The footer records of the chunks written so far.
    uint64_t _footer_memory = 0;
    // The dictionaries of the current chunks, with the indices of their pending pages.
    uint64_t _dictionary_memory = 0;
    writer_stats _stats;
    // Set in an encrypted file.
    std::optional<file_cipher> _cipher;
    // In an encrypted file, the encryptions that finish() will do for the
    // footer and for the late chunks known so far. Counting them ahead makes
    // a file that would exceed the limit fail as early as possible, and lets
    // near_limits() see the late chunks.
    uint64_t _reserved_encryptions = 0;
    // The data pages of an all-null chunk in every row group so far, summed.
    uint64_t _late_pages_per_leaf = 0;
    // The data pages of the late chunks of the columns with state.
    uint64_t _late_pages_of_columns = 0;
    // The leaves in the file that have state.
    uint32_t _leaves_in_file_with_state = 0;

    friend class column_writer;
    template <typename Store, typename Dictionary> friend class value_column;

    column_writer& state(column_id c);
    template <typename T> T& typed(column_id c, physical_type t);
    void before_entry(column_id c, levels l, bool has_value);
    void after_entry(column_id c, column_writer& cw);
    template <typename Column, typename V>
    void append_value(column_id c, levels l, physical_type t, V v, uint64_t raw);
    std::string_view file_magic() const noexcept;
    void write_magic();
    const file_cipher* cipher() const noexcept { return _cipher ? &*_cipher : nullptr; }
    // The module of a chunk of column `c`, in an encrypted file. Throws
    // encryption_limit_exceeded if an ordinal is too large.
    module_id module(module_type t, uint32_t row_group, column_id c, uint32_t page = 0) const;
    footer_info write_encrypted_footer(const file_metadata& md, const row_group_source& source);
    // Counts `n` encryptions under the data key. Throws
    // encryption_limit_exceeded if the file would need more than the limit.
    void count_encryptions(uint64_t n);
    void check_encryptions() const;
    // Counts ahead the encryptions of the late chunks of the leaves in the
    // file, at the end of a row group.
    void reserve_late_chunk_encryptions();
    void enter_file(uint32_t unit) noexcept;
    bool before_in_file(column_id a, column_id b) const noexcept;
    void cut_page_set();
    void end_row_group();
    void write_late_chunk(column_writer& cw, uint32_t rg, uint64_t rows);
    void write(const bytes_ostream& b);
    void report_memory_usage() noexcept;
public:
    writer(sstables::file_writer& out, schema s, writer_config cfg, std::unique_ptr<writer_memory_handle> memory = nullptr);
    ~writer();

    const schema& get_schema() const noexcept { return _schema; }

    /// With whole units, the position of column `c` in the file's schema,
    /// which is the index of its chunk in every row group. It is set at the
    /// end of the row group in which the column's unit enters the file (at
    /// construction for a unit with an always-present leaf), and it never
    /// changes after. Unset before that, and without whole units.
    std::optional<uint32_t> ordinal(column_id c) const noexcept;

    // Appending entries.
    //
    // Each entry has levels. `def` equal to the column's max_def appends a
    // value, and a lower `def` appends a null at that level. The first entry
    // of a column in a row has rep 0, and the others have rep above 0.
    // A row without an entry is null at level 0. An explicit entry with
    // def 0 is therefore redundant, and the writer ignores it.
    //
    // The value's type must match the column's physical type: bool for
    // BOOLEAN, int32_t, int64_t, float, double, and a byte view for
    // BYTE_ARRAY and FIXED_LEN_BYTE_ARRAY. The raw size of a value is its
    // width (1 for a boolean) or its length.
    //
    // The writer checks the levels against the column's maximums and the
    // first entry of a row against rep 0. It does not check that the levels
    // of a row are consistent with each other. That is the caller's job.

    void append(column_id c, levels l, bool v);
    void append(column_id c, levels l, int32_t v);
    void append(column_id c, levels l, int64_t v);
    void append(column_id c, levels l, float v);
    void append(column_id c, levels l, double v);
    void append(column_id c, levels l, bytes_view v);
    void append(column_id c, levels l, managed_bytes_view v);
    void append(column_id c, levels l, byte_array_view v);
    void append_null(column_id c, levels l);

    /// Appends a value to a column that is not repeated, at its max_def.
    template <typename V>
    void append(column_id c, V v) {
        append(c, levels{.rep = 0, .def = _schema.get_column(c).max_def}, v);
    }

    /// Ends the current row. Returns true if a page set ended at this row,
    /// so that the next row starts a page set. A row group end is also a page
    /// set end. Must run in a seastar thread.
    bool end_row();

    /// Ends the file: writes the last row group, the late chunks, the
    /// footer with `key_value_metadata`, and the trailer. It does not close
    /// the file_writer. Must run in a seastar thread, at a row boundary.
    writer_result finish(std::vector<key_value> key_value_metadata = {});

    // Size measures.

    /// The ordinal of the next row: the number of rows ended so far.
    uint64_t rows() const noexcept { return _rows_before + _rg_rows; }
    /// The raw size of the row in progress: the sum, over its values, of
    /// each value's raw size. Read it before end_row().
    uint64_t current_row_raw_size() const noexcept { return _row_raw; }
    /// The total raw size of the ended rows.
    uint64_t raw_size() const noexcept { return _total_raw; }
    /// The bytes written to the file_writer so far.
    uint64_t flushed_size() const noexcept;
    /// The estimated size of the file if it ended now: the bytes flushed,
    /// plus the encoded pages of the current row group, plus the raw size
    /// not yet encoded times the ratio of encoded bytes to raw size of the
    /// pages encoded so far (1 before the first page). The error is at most
    /// the values not yet encoded, which are less than a row group.
    /// Footer, dictionaries, OffsetIndexes, and late chunks are not counted.
    uint64_t estimated_size() const noexcept;
    /// The memory of the current row group that counts against the row
    /// group target: the encoded pages, plus the raw size of the pending
    /// pages. Dictionaries are not counted. Each is bounded by
    /// dictionary_page_limit.
    uint64_t buffered_size() const noexcept { return _rg_encoded + _pending_raw; }
    /// An estimate of the memory that the writer holds, which it reports to
    /// its memory handle: buffered_size(), plus the footer records of the
    /// chunks written so far, plus the dictionaries of the current chunks
    /// and the dictionary indices of the pending pages. It leaves out the
    /// levels of the pending pages, the second copy of a page while it is
    /// encoded or compressed, and the fixed state of the columns.
    uint64_t memory_usage() const noexcept { return buffered_size() + _footer_memory + _dictionary_memory; }

    const writer_stats& stats() const noexcept { return _stats; }

    /// In an encrypted file, the encryptions under the data key so far
    /// (stats().encryptions), plus the ones that finish() will do for the
    /// footer and for the late chunks of the leaves in the file, as of the
    /// end of the last row group. 0 without encryption.
    uint64_t encryptions_needed() const noexcept { return _stats.encryptions + _reserved_encryptions; }

    /// Whether an encrypted file used three quarters of its row groups, or
    /// three quarters of its encryptions (counting encryptions_needed()). A
    /// caller that can continue in a new file should end this one at the
    /// next convenient boundary, so that the limits leave room for the data
    /// that it must still write in this one. Always false without
    /// encryption.
    bool near_limits() const noexcept;
};

} // namespace sstables::parquet
