/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

// The keys of a Parquet Data file with Parquet modular encryption (PME), and
// where they are stored. The codec (sstables/parquet/encryption.hh) encrypts
// the file with a data encryption key (DEK). This file derives the keys that
// protect the DEK from the key that encryption at rest resolves for the
// sstable (the Scylla key), with any provider and any cipher:
//
// - The DEK is random. Its length follows `secret_key_strength`, rounded up
//   to 128, 192, or 256 bits, and is at least 128 bits (dek_length()).
// - The key-encryption key (KEK) is HKDF-SHA256(Scylla key, no salt, info
//   "scylla parquet kek v1"), 32 bytes.
// - The KEK ID is HKDF-SHA256(Scylla key, no salt, info "scylla parquet kek
//   id v1"), 16 bytes. It names the KEK without revealing it, and is the
//   same for every file under one Scylla key.
// - The wrapped DEK is nonce (12 bytes) | AES-256-GCM ciphertext | tag (16
//   bytes) of the DEK under the KEK, with the KEK ID as AAD. This is the
//   double-wrapping mode of the Parquet key tools (Arrow, parquet-java).
//
// The wrapped DEK is stored twice:
// - In the file's key metadata, as PKMT1 key material (make_key_material()),
//   under the key of the node that wrote the file. Outside readers use it.
// - In the `scylla_parquet_dek` extension attribute of Scylla.db
//   (dek_attribute), under the key of the node that holds the sstable.
//   Scylla reads only this copy.
//
// Keys and wrapped keys are never logged.

#include <optional>
#include <utility>
#include <string_view>

#include <seastar/core/sstring.hh>

#include "bytes.hh"
#include "locator/host_id.hh"
#include "sstables/parquet/encryption.hh"

namespace encryption {

struct parquet_kms_info;

namespace parquet_keys {

using sstables::parquet::data_key;

/// HKDF-SHA256 (RFC 5869) of `key` with no salt and the given info.
bytes hkdf_sha256(bytes_view key, std::string_view info, size_t length);

inline constexpr std::string_view kek_info = "scylla parquet kek v1";
inline constexpr std::string_view kek_id_info = "scylla parquet kek id v1";
inline constexpr size_t kek_size = 32;
inline constexpr size_t kek_id_size = 16;
inline constexpr size_t nonce_size = 12;
inline constexpr size_t tag_size = 16;

/// The KEK and its ID, derived from a Scylla key.
struct kek {
    data_key key;
    bytes id;

    explicit kek(bytes_view scylla_key);
};

/// The length in bytes of the DEK for a key strength in bits.
size_t dek_length(unsigned key_strength) noexcept;

/// The wrapped DEK: nonce | ciphertext | tag.
bytes wrap(const kek& k, const data_key& dek);
/// The DEK of a wrapped DEK. Throws std::runtime_error if it does not
/// authenticate under `k`.
data_key unwrap(const kek& k, bytes_view wrapped);

/// The value of the `scylla_parquet_dek` extension attribute of Scylla.db:
///
///     version (1 byte, 1) | flags (1 byte) | KEK ID (16 bytes) | key
///
/// Flag bit 0 (`unwrapped`) says that the key is the DEK itself and the KEK
/// ID is zero. It is for a node without encryption configured for the table
/// that receives an sstable by file streaming. Otherwise the key is the
/// wrapped DEK. The other flag bits are zero.
struct dek_attribute {
    static constexpr uint8_t current_version = 1;
    static constexpr uint8_t unwrapped_flag = 1;

    bool unwrapped = false;
    bytes kek_id;
    bytes key;

    bytes serialize() const;
    /// Throws std::invalid_argument if `v` is not a valid value.
    static dek_attribute parse(bytes_view v);
};

/// The master key part and the blob part of a key ID of the form
/// "<master key>:<base64 blob>", as the AWS, GCP, and Azure providers make
/// them. The master key part may contain ':', the blob does not. Throws
/// std::invalid_argument if `id` has no ':'.
std::pair<sstring, sstring> split_kms_key_id(const bytes& id);

/// What the key material of a file records besides the keys.
struct key_material_info {
    /// The cipher_algorithm and secret_key_strength of the table's
    /// encryption options. The local-file and replicated providers select
    /// keys by them.
    std::string_view cipher;
    unsigned key_strength;
    /// The node that writes the file, if known.
    std::optional<locator::host_id> writer;
};

/// The PKMT1 key material that the writer stores as the key metadata of
/// the file (FileCryptoMetaData.key_metadata), as JSON: internal storage,
/// double wrapping, the provider's names from `kms`, the base64 KEK ID and
/// wrapped DEK, and the fields of `info` (`scyllaCipherAlgorithm`,
/// `scyllaSecretKeyStrength`, `scyllaWriterHostID`).
sstring make_key_material(const parquet_kms_info& kms, const kek& k, bytes_view wrapped_dek, const key_material_info& info);

} // namespace parquet_keys

} // namespace encryption
