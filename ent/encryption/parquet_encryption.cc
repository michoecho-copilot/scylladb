/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "parquet_encryption.hh"

#include <memory>
#include <stdexcept>

#include <openssl/crypto.h>
#include <openssl/evp.h>
#include <openssl/kdf.h>
#include <openssl/rand.h>

#include <fmt/format.h>

#include "encryption.hh"
#include "utils/rjson.hh"

namespace encryption::parquet_keys {

namespace {

const unsigned char* to_uchar(bytes_view b) {
    return reinterpret_cast<const unsigned char*>(b.data());
}

unsigned char* to_uchar(bytes& b) {
    return reinterpret_cast<unsigned char*>(b.data());
}

using pkey_ctx_ptr = std::unique_ptr<EVP_PKEY_CTX, decltype(&EVP_PKEY_CTX_free)>;
using cipher_ctx_ptr = std::unique_ptr<EVP_CIPHER_CTX, decltype(&EVP_CIPHER_CTX_free)>;

cipher_ctx_ptr make_cipher_ctx() {
    cipher_ctx_ptr ctx(EVP_CIPHER_CTX_new(), &EVP_CIPHER_CTX_free);
    if (!ctx) {
        throw std::bad_alloc();
    }
    return ctx;
}

void check(int r, std::string_view what) {
    if (r <= 0) {
        throw std::runtime_error(fmt::format("Parquet key wrapping: {} failed", what));
    }
}

} // anonymous namespace

bytes hkdf_sha256(bytes_view key, std::string_view info, size_t length) {
    pkey_ctx_ptr ctx(EVP_PKEY_CTX_new_id(EVP_PKEY_HKDF, nullptr), &EVP_PKEY_CTX_free);
    if (!ctx) {
        throw std::bad_alloc();
    }
    check(EVP_PKEY_derive_init(ctx.get()), "HKDF init");
    check(EVP_PKEY_CTX_set_hkdf_md(ctx.get(), EVP_sha256()), "HKDF digest");
    check(EVP_PKEY_CTX_set1_hkdf_key(ctx.get(), to_uchar(key), int(key.size())), "HKDF key");
    if (!info.empty()) {
        check(EVP_PKEY_CTX_add1_hkdf_info(ctx.get(), reinterpret_cast<const unsigned char*>(info.data()), int(info.size())), "HKDF info");
    }
    bytes out(bytes::initialized_later(), length);
    size_t out_length = length;
    check(EVP_PKEY_derive(ctx.get(), to_uchar(out), &out_length), "HKDF derive");
    if (out_length != length) {
        throw std::runtime_error("Parquet key wrapping: HKDF returned a short key");
    }
    return out;
}

kek::kek(bytes_view scylla_key)
    : key([&] {
        auto k = hkdf_sha256(scylla_key, kek_info, kek_size);
        data_key result(k);
        OPENSSL_cleanse(k.data(), k.size());
        return result;
    }())
    , id(hkdf_sha256(scylla_key, kek_id_info, kek_id_size))
{}

size_t dek_length(unsigned key_strength) noexcept {
    if (key_strength <= 128) {
        return 16;
    }
    if (key_strength <= 192) {
        return 24;
    }
    return 32;
}

bytes wrap(const kek& k, const data_key& dek) {
    const auto plain = dek.view();
    bytes out(bytes::initialized_later(), nonce_size + plain.size() + tag_size);
    auto* nonce = to_uchar(out);
    auto* ciphertext = nonce + nonce_size;
    auto* tag = ciphertext + plain.size();
    check(RAND_bytes(nonce, nonce_size), "random nonce");
    auto ctx = make_cipher_ctx();
    int len = 0;
    check(EVP_EncryptInit_ex(ctx.get(), EVP_aes_256_gcm(), nullptr, to_uchar(k.key.view()), nonce), "encryption init");
    check(EVP_EncryptUpdate(ctx.get(), nullptr, &len, to_uchar(k.id), int(k.id.size())), "AAD");
    check(EVP_EncryptUpdate(ctx.get(), ciphertext, &len, to_uchar(plain), int(plain.size())), "encryption");
    check(EVP_EncryptFinal_ex(ctx.get(), ciphertext + len, &len), "encryption final");
    check(EVP_CIPHER_CTX_ctrl(ctx.get(), EVP_CTRL_GCM_GET_TAG, tag_size, tag), "tag");
    return out;
}

data_key unwrap(const kek& k, bytes_view wrapped) {
    if (wrapped.size() < nonce_size + tag_size) {
        throw std::runtime_error("Parquet key wrapping: the wrapped key is too short");
    }
    const auto ciphertext = wrapped.substr(nonce_size, wrapped.size() - nonce_size - tag_size);
    bytes tag(wrapped.substr(nonce_size + ciphertext.size()));
    bytes plain(bytes::initialized_later(), ciphertext.size());
    auto ctx = make_cipher_ctx();
    int len = 0;
    check(EVP_DecryptInit_ex(ctx.get(), EVP_aes_256_gcm(), nullptr, to_uchar(k.key.view()), to_uchar(wrapped)), "decryption init");
    check(EVP_DecryptUpdate(ctx.get(), nullptr, &len, to_uchar(k.id), int(k.id.size())), "AAD");
    check(EVP_DecryptUpdate(ctx.get(), to_uchar(plain), &len, to_uchar(ciphertext), int(ciphertext.size())), "decryption");
    check(EVP_CIPHER_CTX_ctrl(ctx.get(), EVP_CTRL_GCM_SET_TAG, tag_size, tag.data()), "tag");
    const bool authentic = EVP_DecryptFinal_ex(ctx.get(), to_uchar(plain) + len, &len) > 0;
    auto erase = [&plain] {
        OPENSSL_cleanse(plain.data(), plain.size());
    };
    if (!authentic) {
        erase();
        throw std::runtime_error("Parquet key wrapping: the wrapped key does not authenticate under the key-encryption key");
    }
    try {
        data_key dek(plain);
        erase();
        return dek;
    } catch (...) {
        erase();
        throw;
    }
}

bytes dek_attribute::serialize() const {
    bytes out(bytes::initialized_later(), 2 + kek_id_size + key.size());
    auto* p = out.data();
    *p++ = bytes::value_type(current_version);
    *p++ = bytes::value_type(unwrapped ? unwrapped_flag : 0);
    if (unwrapped) {
        std::fill_n(p, kek_id_size, 0);
    } else {
        if (kek_id.size() != kek_id_size) {
            throw std::invalid_argument(fmt::format("Parquet DEK attribute: a KEK ID has {} bytes, not {}", kek_id.size(), kek_id_size));
        }
        std::copy(kek_id.begin(), kek_id.end(), p);
    }
    p += kek_id_size;
    std::copy(key.begin(), key.end(), p);
    return out;
}

dek_attribute dek_attribute::parse(bytes_view v) {
    if (v.size() < 2 + kek_id_size) {
        throw std::invalid_argument(fmt::format("Parquet DEK attribute: {} bytes is too short", v.size()));
    }
    const auto version = uint8_t(v[0]);
    if (version != current_version) {
        throw std::invalid_argument(fmt::format("Parquet DEK attribute: unknown version {}", version));
    }
    const auto flags = uint8_t(v[1]);
    if (flags & ~unwrapped_flag) {
        throw std::invalid_argument(fmt::format("Parquet DEK attribute: unknown flags {:#x}", flags));
    }
    dek_attribute a;
    a.unwrapped = flags & unwrapped_flag;
    a.kek_id = bytes(v.substr(2, kek_id_size));
    a.key = bytes(v.substr(2 + kek_id_size));
    const auto key_size = a.key.size();
    const bool valid = a.unwrapped
            ? (key_size == 16 || key_size == 24 || key_size == 32)
            : (key_size == nonce_size + tag_size + 16 || key_size == nonce_size + tag_size + 24 || key_size == nonce_size + tag_size + 32);
    if (!valid) {
        throw std::invalid_argument(fmt::format("Parquet DEK attribute: a key of {} bytes is not valid", key_size));
    }
    return a;
}

std::pair<sstring, sstring> split_kms_key_id(const bytes& id) {
    const std::string_view v(reinterpret_cast<const char*>(id.data()), id.size());
    const auto pos = v.find_last_of(':');
    if (pos == std::string_view::npos) {
        throw std::invalid_argument("Not a valid KMS key id");
    }
    return {sstring(v.substr(0, pos)), sstring(v.substr(pos + 1))};
}

sstring make_key_material(const parquet_kms_info& kms, const kek& k, bytes_view wrapped_dek, const key_material_info& info) {
    if (kms.kms_instance_url.empty()) {
        throw std::invalid_argument("Parquet key material: the KMS instance URL is empty");
    }
    auto m = rjson::empty_object();
    // The fields of the Parquet key tools, as Arrow and parquet-java read them.
    rjson::add(m, "keyMaterialType", rjson::from_string("PKMT1"));
    rjson::add(m, "internalStorage", true);
    rjson::add(m, "isFooterKey", true);
    rjson::add(m, "kmsInstanceID", rjson::from_string(kms.kms_instance_id));
    rjson::add(m, "kmsInstanceURL", rjson::from_string(kms.kms_instance_url));
    rjson::add(m, "masterKeyID", rjson::from_string(kms.master_key_id));
    rjson::add(m, "wrappedDEK", rjson::from_string(base64_encode(bytes(wrapped_dek))));
    rjson::add(m, "doubleWrapping", true);
    rjson::add(m, "keyEncryptionKeyID", rjson::from_string(base64_encode(k.id)));
    rjson::add(m, "wrappedKEK", rjson::from_string(kms.wrapped_kek));
    // Scylla's own fields, which the readers ignore.
    rjson::add(m, "scyllaCipherAlgorithm", rjson::from_string(info.cipher));
    rjson::add(m, "scyllaSecretKeyStrength", info.key_strength);
    if (info.writer) {
        rjson::add(m, "scyllaWriterHostID", rjson::from_string(fmt::to_string(*info.writer)));
    }
    return sstring(rjson::print(m));
}

} // namespace encryption::parquet_keys
