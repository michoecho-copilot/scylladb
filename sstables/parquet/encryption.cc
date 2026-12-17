/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "sstables/parquet/encryption.hh"

#include <algorithm>
#include <array>
#include <cstring>

#include <openssl/crypto.h>
#include <openssl/err.h>
#include <openssl/evp.h>
#include <openssl/rand.h>

#include <seastar/core/format.hh>
#include <seastar/core/on_internal_error.hh>

#include "sstables/exceptions.hh"
#include "utils/log.hh"

namespace sstables::parquet {

static logging::logger encryption_logger("parquet_encryption");

[[noreturn]] static void openssl_error(std::string_view what) {
    const auto e = ERR_get_error();
    std::array<char, 256> buf{};
    if (e) {
        ERR_error_string_n(e, buf.data(), buf.size());
    }
    ERR_clear_error();
    throw std::runtime_error(seastar::format("Parquet encryption: {} failed: {}", what, e ? buf.data() : "unknown OpenSSL error"));
}

[[noreturn]] static void malformed(std::string_view what) {
    throw malformed_sstable_exception(seastar::format("Parquet file is malformed: {}", what));
}

static bool valid_key_length(size_t n) noexcept {
    return n == 16 || n == 24 || n == 32;
}

data_key::data_key(bytes_view key)
    : _key(to_bytes(key))
{
    if (!valid_key_length(_key.size())) {
        OPENSSL_cleanse(_key.data(), _key.size());
        throw std::invalid_argument(seastar::format("Parquet encryption: a key of {} bytes, expected 16, 24, or 32", key.size()));
    }
}

data_key& data_key::operator=(const data_key& o) {
    if (this != &o) {
        OPENSSL_cleanse(_key.data(), _key.size());
        _key = o._key;
    }
    return *this;
}

data_key& data_key::operator=(data_key&& o) noexcept {
    if (this != &o) {
        OPENSSL_cleanse(_key.data(), _key.size());
        _key = std::move(o._key);
    }
    return *this;
}

data_key::~data_key() {
    OPENSSL_cleanse(_key.data(), _key.size());
}

static void random_bytes(bytes::value_type* out, size_t n) {
    if (RAND_bytes(reinterpret_cast<unsigned char*>(out), n) != 1) {
        openssl_error("RAND_bytes");
    }
}

data_key data_key::generate(size_t length) {
    if (!valid_key_length(length)) {
        throw std::invalid_argument(seastar::format("Parquet encryption: a key of {} bytes, expected 16, 24, or 32", length));
    }
    bytes key(bytes::initialized_later(), length);
    random_bytes(key.data(), key.size());
    data_key r(key);
    OPENSSL_cleanse(key.data(), key.size());
    return r;
}

namespace {

enum class cipher_mode { gcm, ctr };

const EVP_CIPHER* evp_cipher(cipher_mode m, size_t key_length) {
    switch (key_length) {
    case 16: return m == cipher_mode::gcm ? EVP_aes_128_gcm() : EVP_aes_128_ctr();
    case 24: return m == cipher_mode::gcm ? EVP_aes_192_gcm() : EVP_aes_192_ctr();
    case 32: return m == cipher_mode::gcm ? EVP_aes_256_gcm() : EVP_aes_256_ctr();
    }
    on_internal_error(encryption_logger, seastar::format("Parquet encryption: a key of {} bytes", key_length));
}

void write_le32(bytes::value_type* out, uint32_t v) noexcept {
    for (int i = 0; i < 4; ++i) {
        out[i] = bytes::value_type(v >> (8 * i));
    }
}

uint32_t read_le32(const bytes::value_type* in) noexcept {
    uint32_t v = 0;
    for (int i = 0; i < 4; ++i) {
        v |= uint32_t(uint8_t(in[i])) << (8 * i);
    }
    return v;
}

// One AES-GCM or AES-CTR operation over one module.
class cipher_context {
    struct ctx_deleter {
        void operator()(EVP_CIPHER_CTX* c) const noexcept { EVP_CIPHER_CTX_free(c); }
    };
    std::unique_ptr<EVP_CIPHER_CTX, ctx_deleter> _ctx;
    cipher_mode _mode;
public:
    cipher_context(cipher_mode m, bool encrypt, const data_key& key, const bytes::value_type* nonce)
        : _ctx(EVP_CIPHER_CTX_new())
        , _mode(m)
    {
        if (!_ctx) {
            throw std::bad_alloc();
        }
        std::array<unsigned char, 16> iv{};
        std::memcpy(iv.data(), nonce, module_nonce_size);
        if (m == cipher_mode::ctr) {
            // The initial counter is 1, big endian, after the nonce.
            iv[15] = 1;
        }
        // GCM uses a 12-byte IV by default.
        if (EVP_CipherInit_ex(_ctx.get(), evp_cipher(m, key.size()), nullptr, reinterpret_cast<const unsigned char*>(key.view().data()),
                iv.data(), encrypt ? 1 : 0) != 1) {
            openssl_error("EVP_CipherInit_ex");
        }
    }

    void aad(bytes_view a) {
        int n = 0;
        if (EVP_CipherUpdate(_ctx.get(), nullptr, &n, reinterpret_cast<const unsigned char*>(a.data()), a.size()) != 1) {
            openssl_error("EVP_CipherUpdate of the AAD");
        }
    }

    // Transforms `n` bytes of `in` into `out`. Both modes are stream modes,
    // so the output has the size of the input.
    void update(const bytes::value_type* in, size_t n, bytes::value_type* out) {
        while (n) {
            const int k = std::min<size_t>(n, 1 << 30);
            int written = 0;
            if (EVP_CipherUpdate(_ctx.get(), reinterpret_cast<unsigned char*>(out), &written, reinterpret_cast<const unsigned char*>(in), k) != 1
                    || written != k) {
                openssl_error("EVP_CipherUpdate");
            }
            in += k;
            out += k;
            n -= k;
        }
    }

    // Ends an encryption, and writes the GCM tag into `tag`.
    void finish_encryption(bytes::value_type* tag) {
        std::array<unsigned char, 16> rest;
        int n = 0;
        if (EVP_CipherFinal_ex(_ctx.get(), rest.data(), &n) != 1 || n != 0) {
            openssl_error("EVP_CipherFinal_ex");
        }
        if (_mode == cipher_mode::gcm && EVP_CIPHER_CTX_ctrl(_ctx.get(), EVP_CTRL_GCM_GET_TAG, gcm_tag_size, tag) != 1) {
            openssl_error("EVP_CTRL_GCM_GET_TAG");
        }
    }

    // Ends a GCM decryption. Returns whether `tag` authenticates the input.
    bool finish_decryption(bytes_view tag) {
        std::array<unsigned char, gcm_tag_size> t;
        std::memcpy(t.data(), tag.data(), t.size());
        if (EVP_CIPHER_CTX_ctrl(_ctx.get(), EVP_CTRL_GCM_SET_TAG, gcm_tag_size, t.data()) != 1) {
            openssl_error("EVP_CTRL_GCM_SET_TAG");
        }
        std::array<unsigned char, 16> rest;
        int n = 0;
        const bool ok = EVP_CipherFinal_ex(_ctx.get(), rest.data(), &n) == 1;
        ERR_clear_error();
        return ok;
    }
};

// Encrypts the pieces of `plain` and appends the ciphertext to `out`,
// through a small buffer.
template <std::ranges::range Fragments>
void encrypt_into(cipher_context& ctx, const Fragments& plain, bytes_ostream& out) {
    std::array<bytes::value_type, 4096> buf;
    for (bytes_view frag : plain) {
        while (!frag.empty()) {
            const size_t n = std::min(frag.size(), buf.size());
            ctx.update(frag.data(), n, buf.data());
            out.write(bytes_view(buf.data(), n));
            frag.remove_prefix(n);
        }
    }
}

// Decrypts `in` into new buffers of at most 128 KiB.
template <FragmentedView View>
fragmented_temporary_buffer decrypt_into(cipher_context& ctx, View in) {
    const size_t size = in.size_bytes();
    std::vector<temporary_buffer<char>> pieces;
    for (size_t left = size; left;) {
        const size_t n = std::min(left, fragmented_temporary_buffer::default_fragment_size);
        pieces.emplace_back(n);
        left -= n;
    }
    size_t piece = 0;
    size_t at = 0;
    for (bytes_view frag : fragment_range(in)) {
        while (!frag.empty()) {
            auto& out = pieces[piece];
            const size_t n = std::min(frag.size(), out.size() - at);
            ctx.update(frag.data(), n, reinterpret_cast<bytes::value_type*>(out.get_write() + at));
            frag.remove_prefix(n);
            at += n;
            if (at == out.size()) {
                ++piece;
                at = 0;
            }
        }
    }
    return fragmented_temporary_buffer(std::move(pieces), size);
}

// The length field and the nonce of a module, which `module` holds whole.
// The rest of the module follows them.
template <FragmentedView View>
std::array<bytes::value_type, module_nonce_size> read_module_prefix(View& module, size_t min_size, std::string_view what) {
    if (module.size_bytes() < min_size) {
        malformed(seastar::format("{} module of {} bytes is shorter than its {} bytes of overhead", what, module.size_bytes(), min_size));
    }
    std::array<bytes::value_type, module_length_size> length;
    read_fragmented(module, length.size(), length.data());
    const uint32_t declared = read_le32(length.data());
    if (declared != module.size_bytes()) {
        malformed(seastar::format("{} module declares {} bytes, it has {}", what, declared, module.size_bytes()));
    }
    std::array<bytes::value_type, module_nonce_size> nonce;
    read_fragmented(module, nonce.size(), nonce.data());
    return nonce;
}

} // anonymous namespace

file_cipher::file_cipher(data_key key, bytes aad_file_unique)
    : _key(std::move(key))
    , _aad_file_unique(std::move(aad_file_unique))
{}

static bytes random_aad_file_unique() {
    bytes r(bytes::initialized_later(), file_cipher::aad_file_unique_size);
    random_bytes(r.data(), r.size());
    return r;
}

file_cipher::file_cipher(data_key key)
    : file_cipher(std::move(key), random_aad_file_unique())
{}

bytes file_cipher::module_aad(const module_id& id) const {
    const bool has_ordinals = id.type != module_type::footer;
    const bool has_page = id.type == module_type::data_page_header || id.type == module_type::data_page;
    if (id.row_group > max_module_ordinal || id.column > max_module_ordinal || id.page > max_module_ordinal) {
        on_internal_error(encryption_logger, seastar::format("Parquet encryption: module ordinals {}, {}, {} are out of range",
                id.row_group, id.column, id.page));
    }
    bytes aad(bytes::initialized_later(), _aad_file_unique.size() + 1 + (has_ordinals ? 4 : 0) + (has_page ? 2 : 0));
    auto* out = aad.data();
    out = std::copy(_aad_file_unique.begin(), _aad_file_unique.end(), out);
    *out++ = bytes::value_type(id.type);
    auto put16 = [&] (uint32_t v) {
        *out++ = bytes::value_type(v & 0xff);
        *out++ = bytes::value_type(v >> 8);
    };
    if (has_ordinals) {
        put16(id.row_group);
        put16(id.column);
    }
    if (has_page) {
        put16(id.page);
    }
    return aad;
}

// Appends the length field and a new nonce, and returns the nonce.
static std::array<bytes::value_type, module_nonce_size> begin_module(uint64_t size_after_length, bytes_ostream& out) {
    if (size_after_length > std::numeric_limits<uint32_t>::max()) {
        on_internal_error(encryption_logger, seastar::format("Parquet encryption: a module of {} bytes", size_after_length));
    }
    std::array<bytes::value_type, module_length_size + module_nonce_size> prefix;
    write_le32(prefix.data(), size_after_length);
    random_bytes(prefix.data() + module_length_size, module_nonce_size);
    out.write(bytes_view(prefix.data(), prefix.size()));
    std::array<bytes::value_type, module_nonce_size> nonce;
    std::copy_n(prefix.data() + module_length_size, module_nonce_size, nonce.data());
    return nonce;
}

void file_cipher::encrypt_gcm(const module_id& id, const bytes_ostream& plain, bytes_ostream& out) const {
    const auto nonce = begin_module(module_nonce_size + uint64_t(plain.size()) + gcm_tag_size, out);
    cipher_context ctx(cipher_mode::gcm, true, _key, nonce.data());
    ctx.aad(module_aad(id));
    encrypt_into(ctx, plain.fragments(), out);
    std::array<bytes::value_type, gcm_tag_size> tag;
    ctx.finish_encryption(tag.data());
    out.write(bytes_view(tag.data(), tag.size()));
}

void file_cipher::encrypt_ctr(std::initializer_list<const bytes_ostream*> plain, bytes_ostream& out) const {
    uint64_t size = 0;
    for (const auto* p : plain) {
        size += p->size();
    }
    const auto nonce = begin_module(module_nonce_size + size, out);
    cipher_context ctx(cipher_mode::ctr, true, _key, nonce.data());
    for (const auto* p : plain) {
        encrypt_into(ctx, p->fragments(), out);
    }
    ctx.finish_encryption(nullptr);
}

template <FragmentedView View>
fragmented_temporary_buffer file_cipher::decrypt_gcm(const module_id& id, View module) const {
    const auto nonce = read_module_prefix(module, gcm_module_overhead, "a GCM");
    // The length field counts the bytes after it.
    auto ciphertext = module.prefix(module.size_bytes() - gcm_tag_size);
    auto tag_view = module;
    tag_view.remove_prefix(ciphertext.size_bytes());
    std::array<bytes::value_type, gcm_tag_size> tag;
    read_fragmented(tag_view, tag.size(), tag.data());
    cipher_context ctx(cipher_mode::gcm, false, _key, nonce.data());
    ctx.aad(module_aad(id));
    auto plain = decrypt_into(ctx, ciphertext);
    if (!ctx.finish_decryption(bytes_view(tag.data(), tag.size()))) {
        malformed(seastar::format("a module of type {} (row group {}, column {}, page {}) does not decrypt: the key is wrong, or the module is damaged",
                int(id.type), id.row_group, id.column, id.page));
    }
    return plain;
}

template <FragmentedView View>
fragmented_temporary_buffer file_cipher::decrypt_ctr(View module) const {
    const auto nonce = read_module_prefix(module, ctr_module_overhead, "a CTR");
    cipher_context ctx(cipher_mode::ctr, false, _key, nonce.data());
    return decrypt_into(ctx, module);
}

template fragmented_temporary_buffer file_cipher::decrypt_gcm(const module_id&, fragmented_temporary_buffer::view) const;
template fragmented_temporary_buffer file_cipher::decrypt_gcm(const module_id&, single_fragmented_view) const;
template fragmented_temporary_buffer file_cipher::decrypt_ctr(fragmented_temporary_buffer::view) const;
template fragmented_temporary_buffer file_cipher::decrypt_ctr(single_fragmented_view) const;

class gcm_module_encryptor::impl {
public:
    cipher_context ctx;
    uint64_t left;
    impl(const file_cipher& cipher, const module_id& id, uint64_t size, const bytes::value_type* nonce)
        : ctx(cipher_mode::gcm, true, cipher.key(), nonce)
        , left(size)
    {
        ctx.aad(cipher.module_aad(id));
    }
};

gcm_module_encryptor::gcm_module_encryptor(const file_cipher& cipher, const module_id& id, uint64_t plaintext_size, bytes_ostream& out) {
    if (plaintext_size > max_module_plaintext) {
        throw std::runtime_error(seastar::format("Parquet encryption: a module of {} bytes is too large", plaintext_size));
    }
    const auto nonce = begin_module(module_nonce_size + plaintext_size + gcm_tag_size, out);
    _impl = std::make_unique<impl>(cipher, id, plaintext_size, nonce.data());
}

gcm_module_encryptor::~gcm_module_encryptor() = default;

void gcm_module_encryptor::update(bytes_view plain, bytes_ostream& out) {
    if (plain.size() > _impl->left) {
        on_internal_error(encryption_logger, "Parquet encryption: a module has more plaintext than declared");
    }
    _impl->left -= plain.size();
    encrypt_into(_impl->ctx, std::array<bytes_view, 1>{plain}, out);
}

void gcm_module_encryptor::finish(bytes_ostream& out) {
    if (_impl->left) {
        on_internal_error(encryption_logger, "Parquet encryption: a module has less plaintext than declared");
    }
    std::array<bytes::value_type, gcm_tag_size> tag;
    _impl->ctx.finish_encryption(tag.data());
    out.write(bytes_view(tag.data(), tag.size()));
}

class gcm_module_decryptor::impl {
public:
    cipher_context ctx;
    impl(const file_cipher& cipher, const module_id& id, bytes_view nonce)
        : ctx(cipher_mode::gcm, false, cipher.key(), nonce.data())
    {
        ctx.aad(cipher.module_aad(id));
    }
};

gcm_module_decryptor::gcm_module_decryptor(const file_cipher& cipher, const module_id& id, bytes_view nonce) {
    if (nonce.size() != module_nonce_size) {
        on_internal_error(encryption_logger, seastar::format("Parquet encryption: a nonce of {} bytes", nonce.size()));
    }
    _impl = std::make_unique<impl>(cipher, id, nonce);
}

gcm_module_decryptor::~gcm_module_decryptor() = default;

void gcm_module_decryptor::update(bytes_view in, bytes::value_type* out) {
    _impl->ctx.update(in.data(), in.size(), out);
}

bool gcm_module_decryptor::finish(bytes_view tag) {
    if (tag.size() != gcm_tag_size) {
        on_internal_error(encryption_logger, seastar::format("Parquet encryption: a tag of {} bytes", tag.size()));
    }
    return _impl->ctx.finish_decryption(tag);
}

} // namespace sstables::parquet
