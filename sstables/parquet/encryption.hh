/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

// Parquet modular encryption (PME): the encryption of each module of a
// Parquet file on its own, as parquet-format's Encryption.md specifies it.
// This file implements the part that our files use:
//
// - Algorithm AES_GCM_CTR_V1. The bodies of data pages and dictionary
//   pages are AES-CTR modules. Page headers, dictionary page headers,
//   OffsetIndexes, and the footer are AES-GCM modules.
// - An encrypted footer (the magic bytes `PARE`). The data encryption key
//   (DEK) of the file is the footer key, and it encrypts every column too.
//   There are no column keys.
// - The file AAD is `aad_file_unique`, 8 random bytes per file. There is no
//   AAD prefix.
//
// A GCM module is: its length (4 bytes, little endian, the size of what
// follows), a nonce (12 bytes), the ciphertext, and the tag (16 bytes). Its
// AAD is the file AAD, then the module type (1 byte), then, for every module
// but the footer, the row group ordinal and the column ordinal (2 bytes
// each, little endian), then, for a data page header, the page ordinal (2
// bytes, little endian): the index of the data page in its chunk, not
// counting the dictionary page. The column ordinal is the index of the
// chunk in its row group, which is the position of its leaf in the schema.
//
// A CTR module is: its length (4 bytes), a nonce (12 bytes), and the
// ciphertext. The initial counter block is the nonce followed by the
// counter 1 (4 bytes, big endian). A CTR module has no AAD and no tag, so
// it detects no change. The page CRC, which the GCM-protected page header
// holds, covers the CTR module, so it detects accidental damage.
//
// The nonces come from OpenSSL's random generator (RAND_bytes). Keys and
// plaintext are never logged.

#include <cstdint>
#include <initializer_list>
#include <limits>
#include <memory>
#include <stdexcept>
#include <string_view>

#include "bytes.hh"
#include "bytes_ostream.hh"
#include "utils/fragment_range.hh"
#include "utils/fragmented_temporary_buffer.hh"

namespace sstables::parquet {

/// The four bytes at the start and at the end of a file whose footer is
/// encrypted.
inline constexpr std::string_view encrypted_magic = "PARE";

/// A data encryption key (DEK): an AES key of 16, 24, or 32 bytes.
/// Its bytes are erased when it is destroyed. It has no formatter, so that
/// it is never logged.
class data_key {
    bytes _key;
public:
    /// Throws std::invalid_argument if `key` does not have a valid length.
    explicit data_key(bytes_view key);
    data_key(const data_key&) = default;
    data_key(data_key&&) noexcept = default;
    data_key& operator=(const data_key&);
    data_key& operator=(data_key&&) noexcept;
    ~data_key();

    /// A new random key of `length` bytes: 16, 24, or 32.
    static data_key generate(size_t length);

    bytes_view view() const noexcept { return _key; }
    size_t size() const noexcept { return _key.size(); }
};

/// What the writer needs to encrypt a file with PME.
struct file_encryption {
    /// The DEK of the file.
    data_key key;
    /// Opaque bytes that the writer stores as FileCryptoMetaData.key_metadata.
    /// A reader with access to the key management tells the DEK from them.
    bytes key_metadata;
};

/// Thrown when a file is opened with the wrong kind of key: a file with an
/// encrypted footer without a key, or a file without encryption with a key.
/// A key that does not decrypt the file raises the malformed sstable error
/// instead, because a damaged file fails the same way.
class encryption_key_error : public std::runtime_error {
public:
    using std::runtime_error::runtime_error;
};

/// The types of modules, which are part of the AAD of a GCM module.
enum class module_type : uint8_t {
    footer = 0,
    column_metadata = 1,
    data_page = 2,
    dictionary_page = 3,
    data_page_header = 4,
    dictionary_page_header = 5,
    column_index = 6,
    offset_index = 7,
};

/// The identity of a GCM module, from which its AAD is made. Unused
/// ordinals are ignored: all of them for the footer, and the page ordinal
/// for every type but the data page header.
struct module_id {
    module_type type;
    uint32_t row_group = 0;
    uint32_t column = 0;
    uint32_t page = 0;
};

/// The largest ordinal of a row group, a column, or a page that the AAD can
/// hold: PME stores ordinals as signed 16-bit numbers.
inline constexpr uint32_t max_module_ordinal = std::numeric_limits<int16_t>::max();

inline constexpr size_t module_length_size = 4;
inline constexpr size_t module_nonce_size = 12;
inline constexpr size_t gcm_tag_size = 16;
/// The bytes that a GCM module adds to its plaintext.
inline constexpr size_t gcm_module_overhead = module_length_size + module_nonce_size + gcm_tag_size;
/// The bytes that a CTR module adds to its plaintext.
inline constexpr size_t ctr_module_overhead = module_length_size + module_nonce_size;
/// The largest plaintext of a module, whose length field has 32 bits.
inline constexpr uint64_t max_module_plaintext = std::numeric_limits<uint32_t>::max() - gcm_module_overhead;

/// The DEK and the file AAD of one file. It encrypts and decrypts the
/// modules of the file. It holds no shard-local state.
class file_cipher {
    data_key _key;
    bytes _aad_file_unique;
public:
    /// The length of the `aad_file_unique` that the writer makes.
    static constexpr size_t aad_file_unique_size = 8;

    file_cipher(data_key key, bytes aad_file_unique);
    /// A cipher for a new file, with a random `aad_file_unique`.
    explicit file_cipher(data_key key);

    const data_key& key() const noexcept { return _key; }
    bytes_view aad_file_unique() const noexcept { return _aad_file_unique; }
    /// The AAD of module `id`. Its ordinals must be at most max_module_ordinal.
    bytes module_aad(const module_id& id) const;

    // Writing. Each function appends one module to `out`.

    /// The GCM module of `plain`.
    void encrypt_gcm(const module_id& id, const bytes_ostream& plain, bytes_ostream& out) const;
    /// The CTR module of the concatenation of `plain`.
    void encrypt_ctr(std::initializer_list<const bytes_ostream*> plain, bytes_ostream& out) const;

    // Reading. Each function takes a whole module, checks its length field
    // against its size, and returns its plaintext. A module that does not
    // decrypt raises the malformed sstable error.

    template <FragmentedView View>
    fragmented_temporary_buffer decrypt_gcm(const module_id& id, View module) const;
    template <FragmentedView View>
    fragmented_temporary_buffer decrypt_ctr(View module) const;
};

/// Encrypts a GCM module whose plaintext comes in pieces, for the footer,
/// which is too large to keep in memory twice. The size of the plaintext
/// must be known at the start, because the module starts with its length.
class gcm_module_encryptor {
    class impl;
    std::unique_ptr<impl> _impl;
public:
    /// Appends the length and the nonce of the module to `out`.
    gcm_module_encryptor(const file_cipher& cipher, const module_id& id, uint64_t plaintext_size, bytes_ostream& out);
    ~gcm_module_encryptor();
    /// Appends the ciphertext of the next piece of the plaintext to `out`.
    void update(bytes_view plain, bytes_ostream& out);
    /// Appends the tag to `out`. The plaintext must have the declared size.
    void finish(bytes_ostream& out);
};

/// Decrypts a GCM module whose ciphertext comes in pieces, for the footer.
/// The caller parses the length and the nonce, and must not trust the
/// plaintext before finish() authenticates it.
class gcm_module_decryptor {
    class impl;
    std::unique_ptr<impl> _impl;
public:
    gcm_module_decryptor(const file_cipher& cipher, const module_id& id, bytes_view nonce);
    ~gcm_module_decryptor();
    /// Decrypts `in` into `out`, which has room for in.size() bytes.
    void update(bytes_view in, bytes::value_type* out);
    /// Whether `tag` authenticates the ciphertext.
    bool finish(bytes_view tag);
};

} // namespace sstables::parquet
