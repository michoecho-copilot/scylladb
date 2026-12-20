/*
 * Copyright (C) 2022-present ScyllaDB
 *
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include <boost/lexical_cast.hpp>
#include <regex>

#include "kms_key_provider.hh"
#include "kms_host.hh"
#include "parquet_encryption.hh"

namespace encryption {

class kms_key_provider : public key_provider {
public:
    kms_key_provider(::shared_ptr<kms_host> kms_host, std::string name, kms_host::option_override oov)
        : _kms_host(std::move(kms_host))
        , _name(std::move(name))
        , _oov(std::move(oov))
    {}
    future<std::tuple<key_ptr, opt_bytes>> key(const key_info& info, opt_bytes id) override {
        if (id) {
            return _kms_host->get_key_by_id(*id, info, &_oov).then([id](key_ptr k) {
                return make_ready_future<std::tuple<key_ptr, opt_bytes>>(std::tuple(k, id));
            });
        }
        return _kms_host->get_or_create_key(info, &_oov).then([](std::tuple<key_ptr, opt_bytes> k_id) {
            return make_ready_future<std::tuple<key_ptr, opt_bytes>>(k_id);
        });
    }
    parquet_kms_info parquet_kms(const opt_bytes& id) const override {
        // The key ID is "<AWS key ID or ARN>:<base64 KMS blob>" (see kms_host.cc).
        auto [master_key, blob] = id ? parquet_keys::split_kms_key_id(*id) : std::pair<sstring, sstring>{};
        return parquet_kms_info{
            .kms_instance_id = "scylla:aws",
            .kms_instance_url = url(),
            .master_key_id = std::move(master_key),
            .wrapped_kek = std::move(blob),
        };
    }
    void print(std::ostream& os) const override {
        os << _name;
    }
private:
    sstring url() const {
        const auto& o = _kms_host->options();
        if (!o.endpoint.empty()) {
            return o.endpoint;
        }
        if (!o.host.empty()) {
            return seastar::format("{}://{}{}", o.https ? "https" : "http", o.host, o.port ? seastar::format(":{}", o.port) : sstring());
        }
        if (!o.aws_region.empty()) {
            return seastar::format("https://kms.{}.amazonaws.com", o.aws_region);
        }
        // The region comes from the EC2 instance metadata.
        return "aws:kms";
    }

    ::shared_ptr<kms_host> _kms_host;
    std::string _name;
    kms_host::option_override _oov;
};

shared_ptr<key_provider> kms_key_provider_factory::get_provider(encryption_context& ctxt, const options& map) {
    opt_wrapper opts(map);
    auto kms_host = opts("kms_host");
    kms_host::option_override oov {
        .master_key = opts("master_key"),
        .aws_assume_role_arn = opts("aws_assume_role_arn"),
    };

    if (!kms_host) {
        throw std::invalid_argument("kms_host must be provided");
    }

    auto host = ctxt.get_kms_host(*kms_host);
    auto id = seastar::format("{}:{}:{}", kms_host.value(),
        oov.master_key.value_or(host->options().master_key),
        oov.aws_assume_role_arn.value_or(host->options().aws_assume_role_arn));
    auto provider = ctxt.get_cached_provider(id);

    if (!provider) {
        provider = ::make_shared<kms_key_provider>(host, *kms_host, std::move(oov));
        ctxt.cache_provider(id, provider);
    }

    return provider;
}

}
