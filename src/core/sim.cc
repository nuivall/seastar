/*
 * This file is open source software, licensed to you under the terms
 * of the Apache License, Version 2.0 (the "License").  See the NOTICE file
 * distributed with this work for additional information regarding copyright
 * ownership.  You may not use this file except in compliance with the License.
 *
 * You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
/*
 * Copyright (C) 2026 ScyllaDB
 */

#include <seastar/core/sim.hh>
#include <seastar/core/reactor.hh>
#include <seastar/util/log.hh>

#include <array>
#include <cstdio>
#include <memory>
#include <vector>

namespace seastar::sim {

static logger sim_logger("sim");

namespace internal {
mode current_mode = mode::off;
}

namespace {

config global_config;

uint64_t splitmix64(uint64_t& x) noexcept {
    uint64_t z = (x += 0x9e3779b97f4a7c15ULL);
    z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9ULL;
    z = (z ^ (z >> 27)) * 0x94d049bb133111ebULL;
    return z ^ (z >> 31);
}

// xoshiro256** -- small, fast and stable across platforms, unlike the
// standard library distributions.
struct generator {
    std::array<uint64_t, 4> s;

    explicit generator(uint64_t seed) noexcept {
        for (auto& w : s) {
            w = splitmix64(seed);
        }
    }

    static uint64_t rotl(uint64_t x, int k) noexcept {
        return (x << k) | (x >> (64 - k));
    }

    uint64_t operator()() noexcept {
        const uint64_t result = rotl(s[1] * 5, 7) * 9;
        const uint64_t t = s[1] << 17;
        s[2] ^= s[0];
        s[3] ^= s[1];
        s[1] ^= s[2];
        s[0] ^= s[3];
        s[2] ^= t;
        s[3] = rotl(s[3], 45);
        return result;
    }
};

constexpr size_t stream_count = size_t(stream::count_);

struct tape_record {
    uint8_t stream;
    uint64_t value;
};

class shard_source {
    std::vector<generator> _gens;
    summary _summary;
    std::FILE* _tape_out = nullptr;
    std::vector<tape_record> _tape_in;
    size_t _tape_pos = 0;
    bool _diverged = false;
    unsigned _shard;

public:
    explicit shard_source(unsigned shard) : _shard(shard) {
        uint64_t base = global_config.seed;
        for (size_t i = 0; i < stream_count; ++i) {
            uint64_t x = base ^ (uint64_t(shard) << 32) ^ (uint64_t(i) << 56);
            _gens.emplace_back(splitmix64(x));
        }
        if (!global_config.tape_out.empty()) {
            auto name = global_config.tape_out + "." + std::to_string(shard);
            _tape_out = std::fopen(name.c_str(), "wb");
            if (!_tape_out) {
                sim_logger.error("cannot open tape {} for writing", name);
            }
        }
        if (!global_config.tape_in.empty()) {
            auto name = global_config.tape_in + "." + std::to_string(shard);
            std::FILE* f = std::fopen(name.c_str(), "rb");
            if (!f) {
                sim_logger.error("cannot open tape {} for reading", name);
            } else {
                tape_record r;
                while (std::fread(&r.stream, 1, 1, f) == 1 && std::fread(&r.value, 8, 1, f) == 1) {
                    _tape_in.push_back(r);
                }
                std::fclose(f);
            }
        }
    }

    ~shard_source() {
        finish();
    }

    void finish() noexcept {
        if (_tape_out) {
            std::fclose(_tape_out);
            _tape_out = nullptr;
        }
    }

    uint64_t next(stream s) noexcept {
        uint64_t v = _gens[size_t(s)]();
        if (_tape_pos < _tape_in.size() && !_diverged) {
            auto& r = _tape_in[_tape_pos++];
            if (r.stream == uint8_t(s)) {
                v = r.value;
            } else {
                _diverged = true;
                sim_logger.warn("shard {}: replay diverged at decision {}: tape has stream {}, run asked for stream {}",
                        _shard, _tape_pos - 1, r.stream, uint8_t(s));
            }
        }
        if (_tape_out) {
            uint8_t st = uint8_t(s);
            std::fwrite(&st, 1, 1, _tape_out);
            std::fwrite(&v, 8, 1, _tape_out);
        }
        ++_summary.decisions;
        uint64_t h = _summary.hash ^ (v + (uint64_t(s) << 1));
        _summary.hash = splitmix64(h);
        return v;
    }

    const summary& get_summary() const noexcept {
        return _summary;
    }
};

thread_local std::unique_ptr<shard_source> local_source;

shard_source& local() noexcept {
    if (!local_source) [[unlikely]] {
        local_source = std::make_unique<shard_source>(local_engine ? this_shard_id() : 0);
    }
    return *local_source;
}

double unit(uint64_t v) noexcept {
    return double(v >> 11) * 0x1.0p-53;
}

}

void configure(config cfg) {
    global_config = std::move(cfg);
    internal::current_mode = global_config.mode;
    if (active()) {
        sim_logger.info("decision source active: seed={} intensity={} fault_probability={}",
                global_config.seed, global_config.intensity, global_config.fault_probability);
    }
}

const config& get_config() noexcept {
    return global_config;
}

uint64_t next(stream s) noexcept {
    return local().next(s);
}

uint64_t decide(stream s, uint64_t n) noexcept {
    // Multiply-shift: unbiased enough for testing and stable.
    return uint64_t((__uint128_t(next(s)) * n) >> 64);
}

bool chance(stream s, double probability) noexcept {
    if (probability <= 0) {
        return false;
    }
    return unit(next(s)) < probability;
}

bool fault(std::string_view name) noexcept {
    if (!active() || global_config.fault_probability <= 0) {
        return false;
    }
    bool fire = chance(stream::fault, global_config.fault_probability);
    if (fire) {
        sim_logger.debug("fault point {} fires", name);
    }
    return fire;
}

bool should_preempt() noexcept {
    return chance(stream::preempt, 0.1 * global_config.intensity);
}

bool should_skip_smp_poll() noexcept {
    return chance(stream::smp, 0.5 * global_config.intensity);
}

bool should_skip_io_poll() noexcept {
    return chance(stream::io, 0.5 * global_config.intensity);
}

std::chrono::nanoseconds timer_jitter() noexcept {
    if (!chance(stream::timers, 0.25 * global_config.intensity)) {
        return {};
    }
    // Log-uniform up to the maximum, so short and long delays are both
    // explored.
    auto max_ns = std::chrono::duration_cast<std::chrono::nanoseconds>(global_config.max_timer_jitter).count();
    if (max_ns <= 0) {
        return {};
    }
    unsigned bits = 64 - __builtin_clzll(uint64_t(max_ns));
    unsigned b = decide(stream::timers, bits + 1);
    uint64_t v = b == 0 ? 0 : decide(stream::timers, uint64_t(1) << (b - 1)) + (uint64_t(1) << (b - 1));
    return std::chrono::nanoseconds(std::min<uint64_t>(v, max_ns));
}

summary local_summary() noexcept {
    if (!local_source) {
        return {};
    }
    return local_source->get_summary();
}

void finish_shard() noexcept {
    if (!local_source) {
        return;
    }
    auto s = local_source->get_summary();
    sim_logger.info("shard summary: decisions={} hash={:016x}", s.decisions, s.hash);
    local_source->finish();
}

}
