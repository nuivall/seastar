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

#include "core/sim_internal.hh"
#include <seastar/core/memory.hh>
#include <seastar/core/reactor.hh>
#include <seastar/core/smp.hh>
#include <seastar/util/backtrace.hh>
#include <seastar/util/log.hh>

#include <algorithm>
#include <cmath>
#include <array>
#include <atomic>
#include <condition_variable>
#include <cstdio>
#include <cerrno>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <map>
#include <memory>
#include <mutex>
#include <sstream>
#include <string_view>
#include <vector>

#include <dlfcn.h>
#include <elf.h>
#include <fcntl.h>
#include <link.h>
#include <linux/futex.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <sys/statfs.h>
#include <sys/statvfs.h>
#include <sys/syscall.h>
#include <optional>
#include <unistd.h>
#include <sys/time.h>
#include <time.h>

namespace seastar::sim {

static logger sim_logger("sim");

namespace internal {
mode current_mode = mode::off;
void release_node_on_exit() noexcept;
}

namespace {

config global_config;

// Restarts of this node so far, in a simulated cluster with crashes.
unsigned incarnation = 0;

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

    // A branch of a run (see maybe_branch()): from here on, a different
    // sequence, decided by the salt.
    void mix(uint64_t salt) noexcept {
        for (auto& w : s) {
            w ^= splitmix64(salt);
        }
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

const char* stream_names[] = {"tasks", "preempt", "smp", "io", "timers", "fault", "user", "schedule", "net", "nemesis"};
static_assert(std::size(stream_names) == stream_count);

// Counts the decisions logged in the whole simulation (see --sim-decision-log).
uint64_t next_log_seq() noexcept;

// Debugging divergences: SEASTAR_SIM_BACKTRACE_AT=<from>[-<to>] logs a
// backtrace at the decisions with these numbers in the whole simulation
// (the third field of the --sim-decision-log records).
uint64_t backtrace_from = UINT64_MAX;
uint64_t backtrace_to = 0;

// The salt of the branch the simulation took, if it changed since `epoch`
// (see maybe_branch()).
std::optional<uint64_t> branch_salt_since(uint32_t& epoch) noexcept;

// Chaos mode: a salt for the generators of every shard, set by
// poll_chaos_branch() when SEASTAR_SIM_BRANCH_FILE changes (a process
// restored from a checkpoint, as scripts/determinism/test_branch.py does).
std::atomic<uint64_t> chaos_salt{0};
std::atomic<uint32_t> chaos_epoch{0};

class shard_source {
    std::vector<generator> _gens;
    uint32_t _branch_epoch = 0;
    std::array<uint64_t, stream_count> _drawn{};
    // (stream, index) -> value
    std::map<std::pair<uint8_t, uint64_t>, uint64_t> _overrides;
    summary _summary;
    std::FILE* _log = nullptr;

public:
    explicit shard_source(unsigned shard) {
        uint64_t base = global_config.seed;
        for (size_t i = 0; i < stream_count; ++i) {
            uint64_t x = base ^ (uint64_t(shard) << 32) ^ (uint64_t(i) << 56)
                    ^ (uint64_t(global_config.node) * 0x9e3779b97f4a7c15ULL)
                    ^ (uint64_t(incarnation) * 0xd1b54a32d192ed03ULL);
            _gens.emplace_back(splitmix64(x));
        }
        for (auto& o : global_config.overrides) {
            if (o.shard == shard) {
                _overrides[{uint8_t(o.s), o.index}] = o.value;
            }
        }
        if (!global_config.decision_log.empty()) {
            // A restarted node (see maybe_crash()) logs to new files.
            auto name = global_config.decision_log + "." + std::to_string(shard)
                    + (incarnation ? "." + std::to_string(incarnation) : "");
            _log = std::fopen(name.c_str(), "wb");
            if (!_log) {
                sim_logger.error("cannot open decision log {} for writing", name);
            }
        }
    }

    ~shard_source() {
        finish();
    }

    void finish() noexcept {
        if (_log) {
            std::fclose(_log);
            _log = nullptr;
        }
    }

    uint64_t next(stream s) noexcept {
        if (auto salt = branch_salt_since(_branch_epoch)) [[unlikely]] {
            for (size_t i = 0; i < _gens.size(); ++i) {
                _gens[i].mix(*salt ^ (uint64_t(i) << 56));
            }
        }
        // Always draw, so an override changes only its own decision.
        uint64_t v = _gens[size_t(s)]();
        auto index = _drawn[size_t(s)]++;
        if (!_overrides.empty()) {
            if (auto it = _overrides.find({uint8_t(s), index}); it != _overrides.end()) {
                v = it->second;
            }
        }
        if (_log) {
            // Record: stream (u8), value (u64), then the decision's place in
            // the whole simulation (u64) and the virtual time (i64), which
            // order the logs of all shards and nodes into one sequence, and
            // the shard's free memory (u64), which shows where the
            // allocations of two runs start to differ.
            uint8_t st = uint8_t(s);
            uint64_t seq = next_log_seq();
            int64_t now = virtual_now();
            if (seq >= backtrace_from && seq <= backtrace_to) [[unlikely]] {
                sim_logger.warn("decision {} ({} {}): {}", seq, stream_names[st], v, current_backtrace());
            }
            std::fwrite(&st, 1, 1, _log);
            std::fwrite(&v, 8, 1, _log);
            std::fwrite(&seq, 8, 1, _log);
            std::fwrite(&now, 8, 1, _log);
            uint64_t free_mem = local_engine ? memory::free_memory() : 0;
            std::fwrite(&free_mem, 8, 1, _log);
        }
        ++_summary.decisions;
        uint64_t h = _summary.hash ^ (v + (uint64_t(s) << 1));
        _summary.hash = splitmix64(h);
        return v;
    }

    summary get_summary() const noexcept {
        auto s = _summary;
        static_assert(stream_count <= std::tuple_size_v<decltype(s.drawn)>);
        std::copy(_drawn.begin(), _drawn.end(), s.drawn.begin());
        return s;
    }
};

thread_local std::unique_ptr<shard_source> local_source;

// The sources of this process's shards, for a node that exits at once
// (crash_or_stop()) while its other shards are parked.
constexpr unsigned max_local_shards = 256;
std::array<std::atomic<shard_source*>, max_local_shards> process_sources{};

shard_source& local() noexcept {
    if (!local_source) [[unlikely]] {
        auto shard = local_engine ? this_shard_id() : 0;
        local_source = std::make_unique<shard_source>(shard);
        if (local_engine && shard < max_local_shards) {
            process_sources[shard].store(local_source.get(), std::memory_order_release);
        }
    }
    return *local_source;
}

double unit(uint64_t v) noexcept {
    return double(v >> 11) * 0x1.0p-53;
}

}

namespace {

// The build id of the executable, and a digest of the build ids of the
// libraries it loaded, in load order: a repro only holds for the same
// executable and libraries.
std::string build_ids() {
    std::string ids;
    dl_iterate_phdr([] (dl_phdr_info* info, size_t, void* data) -> int {
        auto& out = *static_cast<std::string*>(data);
        for (int i = 0; i < info->dlpi_phnum; ++i) {
            auto& ph = info->dlpi_phdr[i];
            if (ph.p_type != PT_NOTE) {
                continue;
            }
            auto p = reinterpret_cast<const char*>(info->dlpi_addr + ph.p_vaddr);
            auto end = p + ph.p_memsz;
            while (p + sizeof(ElfW(Nhdr)) <= end) {
                auto nh = reinterpret_cast<const ElfW(Nhdr)*>(p);
                auto name = p + sizeof(*nh);
                auto desc = name + ((nh->n_namesz + 3) & ~3u);
                if (nh->n_type == NT_GNU_BUILD_ID && nh->n_namesz == 4 && std::string_view(name, 3) == "GNU") {
                    if (!out.empty()) {
                        out += ",";
                    }
                    for (unsigned j = 0; j < nh->n_descsz; ++j) {
                        out += fmt::format("{:02x}", uint8_t(desc[j]));
                    }
                }
                p = desc + ((nh->n_descsz + 3) & ~3u);
            }
        }
        return 0;
    }, &ids);
    auto comma = ids.find(',');
    if (comma == std::string::npos) {
        return ids;
    }
    uint64_t digest = 0;
    for (char c : std::string_view(ids).substr(comma + 1)) {
        uint64_t x = digest ^ uint8_t(c);
        digest = splitmix64(x);
    }
    return fmt::format("{}+libs:{:016x}", ids.substr(0, comma), digest);
}

void write_repro_header() {
    auto f = std::fopen(global_config.repro_out.c_str(), "w");
    if (!f) {
        throw std::runtime_error(fmt::format("cannot write repro file {}", global_config.repro_out));
    }
    std::fprintf(f, "# seastar sim repro: run with --sim-repro <this file>\n");
    std::fprintf(f, "build-id %s\n", build_ids().c_str());
    std::fprintf(f, "seed %lu\n", global_config.seed);
    std::fprintf(f, "node %u\n", global_config.node);
    std::fprintf(f, "nodes %u\n", global_config.nodes);
    if (!global_config.address.empty()) {
        std::fprintf(f, "address %s\n", global_config.address.c_str());
    }
    std::fprintf(f, "chaos %a\n", global_config.chaos);
    std::fprintf(f, "fault-probability %a\n", global_config.fault_probability);
    std::fprintf(f, "max-timer-jitter-us %ld\n", long(global_config.max_timer_jitter.count()));
    std::fprintf(f, "max-io-latency-us %ld\n", long(global_config.max_io_latency.count()));
    std::fprintf(f, "clock-read-cost-ns %ld\n", long(global_config.clock_read_cost.count()));
    std::fprintf(f, "task-cost-ns %ld\n", long(global_config.task_cost.count()));
    std::fprintf(f, "preempt-check-cost-ns %ld\n", long(global_config.preempt_check_cost.count()));
    std::fprintf(f, "throw-cost-ns %ld\n", long(global_config.throw_cost.count()));
    for (auto& o : global_config.overrides) {
        std::fprintf(f, "override %u %s %lu %016lx\n", o.shard, stream_names[size_t(o.s)], o.index, o.value);
    }
    std::fclose(f);
}

}

namespace {
void map_cluster_state();
}

config load_repro(const std::string& path) {
    std::ifstream in(path);
    if (!in) {
        throw std::invalid_argument(fmt::format("cannot read repro file {}", path));
    }
    config cfg;
    cfg.mode = mode::deterministic;
    std::string line;
    unsigned lineno = 0;
    bool have_build = false, have_seed = false;
    while (std::getline(in, line)) {
        ++lineno;
        if (line.empty() || line[0] == '#') {
            continue;
        }
        std::istringstream ls(line);
        std::string key;
        ls >> key;
        auto bad = [&] {
            return std::invalid_argument(fmt::format("{}:{}: malformed line: {}", path, lineno, line));
        };
        if (key == "build-id") {
            std::string ids;
            ls >> ids;
            if (ids != build_ids()) {
                throw std::invalid_argument(fmt::format("{}: written by a different build ({}), this is {}",
                        path, ids, build_ids()));
            }
            have_build = true;
        } else if (key == "seed") {
            ls >> cfg.seed;
            have_seed = true;
        } else if (key == "node") {
            ls >> cfg.node;
        } else if (key == "nodes") {
            ls >> cfg.nodes;
        } else if (key == "address") {
            ls >> cfg.address;
        } else if (key == "chaos" || key == "fault-probability") {
            std::string v;
            ls >> v;
            (key == "chaos" ? cfg.chaos : cfg.fault_probability) = std::strtod(v.c_str(), nullptr);
        } else if (key == "max-timer-jitter-us") {
            long v;
            ls >> v;
            cfg.max_timer_jitter = std::chrono::microseconds(v);
        } else if (key == "max-io-latency-us") {
            long v;
            ls >> v;
            cfg.max_io_latency = std::chrono::microseconds(v);
        } else if (key == "clock-read-cost-ns") {
            long v;
            ls >> v;
            cfg.clock_read_cost = std::chrono::nanoseconds(v);
        } else if (key == "task-cost-ns") {
            long v;
            ls >> v;
            cfg.task_cost = std::chrono::nanoseconds(v);
        } else if (key == "preempt-check-cost-ns") {
            long v;
            ls >> v;
            cfg.preempt_check_cost = std::chrono::nanoseconds(v);
        } else if (key == "throw-cost-ns") {
            long v;
            ls >> v;
            cfg.throw_cost = std::chrono::nanoseconds(v);
        } else if (key == "override") {
            config::decision_override o;
            std::string name, value;
            ls >> o.shard >> name >> o.index >> value;
            auto it = std::find(std::begin(stream_names), std::end(stream_names), name);
            if (it == std::end(stream_names) || value.empty()) {
                throw bad();
            }
            o.s = stream(it - std::begin(stream_names));
            o.value = std::stoull(value, nullptr, 16);
            cfg.overrides.push_back(o);
        } else if (key == "drawn") {
            // Information only (see check_and_record()).
            continue;
        } else if (key == "expect") {
            config::expectation e;
            std::string hash;
            ls >> e.shard >> e.decisions >> hash;
            if (hash.empty()) {
                throw bad();
            }
            e.hash = std::stoull(hash, nullptr, 16);
            cfg.expectations.push_back(e);
        } else {
            throw bad();
        }
        if (ls.fail()) {
            throw bad();
        }
    }
    if (!have_seed) {
        throw std::invalid_argument(fmt::format("{}: missing seed", path));
    }
    if (!have_build && !cfg.expectations.empty()) {
        // Without a build-id, the file only starts a run (a launcher wrote
        // it); expectations need the build they were recorded on.
        throw std::invalid_argument(fmt::format("{}: has expectations but no build-id", path));
    }
    return cfg;
}

void configure(config cfg) {
    global_config = std::move(cfg);
    if (auto e = std::getenv("SEASTAR_SIM_ENDS_CLUSTER"); e && *e && std::string_view(e) != "0") {
        global_config.ends_cluster = true;
    }
    if (auto e = std::getenv("SEASTAR_SIM_BACKTRACE_AT"); e && *e) {
        char* end;
        backtrace_from = std::strtoull(e, &end, 10);
        backtrace_to = *end == '-' ? std::strtoull(end + 1, nullptr, 10) : backtrace_from;
    }
    internal::current_mode = global_config.mode;
    if (deterministic()) {
        global_config.start_time_ns += internal::clock_skew_ns();
    }
    if (active()) {
        map_cluster_state();
        // exit() does not reach the _exit() above (libc calls the system
        // call directly).
        static bool registered = false;
        if (!registered) {
            registered = true;
            std::atexit([] { internal::release_node_on_exit(); });
        }
    }
    if (active() && !global_config.repro_out.empty()) {
        write_repro_header();
    }
    if (active()) {
        sim_logger.info("decision source active: seed={} chaos={} fault_probability={}",
                global_config.seed, global_config.chaos, global_config.fault_probability);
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


bool should_shuffle() noexcept {
    return chance(stream::tasks, global_config.chaos);
}

bool should_skip_smp_poll() noexcept {
    return chance(stream::smp, 0.5 * global_config.chaos);
}

bool should_skip_io_poll() noexcept {
    return chance(stream::io, 0.5 * global_config.chaos);
}

std::chrono::nanoseconds timer_jitter() noexcept {
    if (!chance(stream::timers, 0.25 * global_config.chaos)) {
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

namespace {

[[maybe_unused]] int64_t decide_preempt_countdown() noexcept {
    // Log-uniform between 2^min_bits and 2^max_bits preemption checks:
    // 2^14..2^20 at chaos 0, close to a real task quota, so work runs at
    // nearly normal speed (every preemption costs a pass of the event loop
    // and a pacer turn); down to 1..2^5 at chaos 1, to explore
    // interleavings inside tight loops.
    double c = std::clamp(global_config.chaos, 0.0, 1.0);
    unsigned min_bits = unsigned(14 * (1 - c));
    unsigned max_bits = 20 - unsigned(15 * c);
    unsigned bits = min_bits + decide(stream::preempt, max_bits - min_bits + 1);
    return int64_t(1) + int64_t(decide(stream::preempt, uint64_t(1) << bits));
}

}

namespace {

// Log-uniform in [lo, hi] nanoseconds.
int64_t log_uniform(stream st, int64_t lo, int64_t hi) noexcept {
    if (hi <= lo) {
        return hi;
    }
    double x = std::log(double(lo)) + unit(next(st)) * (std::log(double(hi)) - std::log(double(lo)));
    return std::clamp(int64_t(std::exp(x)), lo, hi);
}

}

std::chrono::nanoseconds io_latency() noexcept {
    // Like an NVMe device: most requests take 10-100us; a tail, more
    // likely at higher chaos, takes up to the maximum.  (Large sequential
    // writes, e.g. commitlog segment preallocation, must still finish in
    // roughly real time, or they time out.)
    auto max_ns = std::chrono::duration_cast<std::chrono::nanoseconds>(global_config.max_io_latency).count();
    if (chance(stream::io, 0.1 * global_config.chaos)) {
        return std::chrono::nanoseconds(log_uniform(stream::io, 100'000, std::max<int64_t>(max_ns, 100'000)));
    }
    return std::chrono::nanoseconds(log_uniform(stream::io, 10'000, std::min<int64_t>(max_ns, 100'000)));
}

namespace {

// Chaos mode: some nodes are slower than others, as on a shared host:
// about a third stall four times as often.  From the node's seed, so all
// its shards agree.
unsigned stall_rate_factor() noexcept {
    uint64_t z = global_config.seed + 0x9e3779b97f4a7c15ull;
    z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9ull;
    z = (z ^ (z >> 27)) * 0x94d049bb133111ebull;
    return (z ^ (z >> 31)) % 3 == 0 ? 4 : 1;
}

// Chaos mode schedules its disruptions in real time (steady clock, ns), so
// that every node gets them at the same density, busy or idle: the time of
// the next stall; the time of the next slow network window, and the end of
// the current one.  The intervals and lengths are decided.
thread_local int64_t next_stall_ns = -1;
thread_local int64_t next_window_ns = -1;
thread_local int64_t window_end_ns = 0;

int64_t steady_now_ns() noexcept {
    return std::chrono::duration_cast<std::chrono::nanoseconds>(
            std::chrono::steady_clock::now().time_since_epoch()).count();
}

}

namespace {

// Chaos mode: now and then (every 2^16 reactor loop iterations of shard 0),
// reads SEASTAR_SIM_BRANCH_FILE ("salt <n>"), and when it names a new salt,
// mixes it into the generators of all shards, so that the processes
// restored from one checkpoint take different decisions from then on.
void poll_chaos_branch() noexcept {
    static thread_local uint32_t calls = 0;
    static const char* path = std::getenv("SEASTAR_SIM_BRANCH_FILE");
    static uint64_t last = 0;
    if (!path || this_shard_id() != 0 || (++calls & 0xffff) != 0) [[likely]] {
        return;
    }
    FILE* f = std::fopen(path, "r");
    if (!f) {
        return;
    }
    unsigned long long salt = 0;
    int n = std::fscanf(f, "salt %llu", &salt);
    std::fclose(f);
    if (n == 1 && salt != last) {
        last = salt;
        chaos_salt.store(salt, std::memory_order_relaxed);
        chaos_epoch.fetch_add(1, std::memory_order_release);
        sim_logger.info("sim chaos: branch salt {}", salt);
    }
}

}

std::chrono::nanoseconds chaos_stall() noexcept {
    poll_chaos_branch();
    double c = std::clamp(global_config.chaos, 0.0, 1.0);
    if (c <= 0) {
        return {};
    }
    auto now = steady_now_ns();
    // Every 5s .. 60s / chaos (more often on a slow node): seconds-long
    // hiccups now and then (a few % of the time), not a slow machine.
    auto interval = [&] {
        return log_uniform(stream::schedule, 5'000'000'000,
                std::max<int64_t>(int64_t(60e9 / (c * stall_rate_factor())), 5'000'000'000));
    };
    if (next_stall_ns < 0) {
        next_stall_ns = now + interval();
    }
    if (now < next_stall_ns) [[likely]] {
        return {};
    }
    // 10ms .. 5s x chaos; the reactor blocks for it, at the first iteration
    // after its time (an idle reactor: when the next event wakes it, which
    // it then handles late, as a starved CPU would).
    auto d = log_uniform(stream::schedule, 10'000'000, std::max<int64_t>(int64_t(5e9 * c), 10'000'000));
    next_stall_ns = now + d + interval();
    return std::chrono::nanoseconds(d);
}

std::chrono::nanoseconds net_delay() noexcept {
    double c = std::clamp(global_config.chaos, 0.0, 1.0);
    if (c <= 0) {
        return {};
    }
    auto now = steady_now_ns();
    if (next_window_ns < 0) {
        next_window_ns = now + log_uniform(stream::net, 5'000'000'000, std::max<int64_t>(int64_t(60e9 / c), 5'000'000'000));
    }
    if (now >= next_window_ns) {
        // A slow window of 100ms .. 4s x chaos, every 5s .. 60s / chaos.
        auto len = log_uniform(stream::net, 100'000'000, std::max<int64_t>(int64_t(4e9 * c), 100'000'000));
        window_end_ns = now + len;
        next_window_ns = window_end_ns + log_uniform(stream::net, 5'000'000'000,
                std::max<int64_t>(int64_t(60e9 / c), 5'000'000'000));
        sim_logger.info("sim chaos: the network is slow for {}ms", len / 1'000'000);
    }
    if (now >= window_end_ns) [[likely]] {
        return {};
    }
    // Each receive in the window: 1ms .. 500ms x chaos, not past its end.
    return std::chrono::nanoseconds(std::min(window_end_ns - now, log_uniform(stream::net, 1'000'000,
            std::max<int64_t>(int64_t(5e8 * c), 1'000'000))));
}

summary local_summary() noexcept {
    if (!local_source) {
        return {};
    }
    return local_source->get_summary();
}

// Checks a shard's final summary against the repro file being replayed,
// and records it in the one being written.
void check_and_record(unsigned shard, const summary& s) noexcept;

void finish_shard() noexcept {
    if (!active()) {
        return;
    }
    auto s = local_source ? local_source->get_summary() : summary{};
    unsigned shard = this_shard_id();
    if (local_source) {
        local_source->finish();
    }
    if (shard < max_local_shards) {
        process_sources[shard].store(nullptr, std::memory_order_release);
    }
    check_and_record(shard, s);
}

void check_and_record(unsigned shard, const summary& s) noexcept {
    sim_logger.info("shard summary: decisions={} hash={:016x}", s.decisions, s.hash);
    for (auto& e : global_config.expectations) {
        if (e.shard == shard && (e.decisions != s.decisions || e.hash != s.hash)) {
            sim_logger.error("shard {}: the run did not reproduce: it ended with decisions={} hash={:016x},"
                    " the repro file expects decisions={} hash={:016x}", shard, s.decisions, s.hash, e.decisions, e.hash);
            std::abort();
        }
    }
    if (!global_config.repro_out.empty()) {
        static std::mutex mtx;
        std::lock_guard g(mtx);
        if (auto f = std::fopen(global_config.repro_out.c_str(), "a")) {
            std::fprintf(f, "expect %u %lu %016lx\n", shard, s.decisions, s.hash);
            for (size_t st = 0; st < stream_count; ++st) {
                if (s.drawn[st]) {
                    std::fprintf(f, "drawn %u %s %lu\n", shard, stream_names[st], s.drawn[st]);
                }
            }
            std::fclose(f);
        }
    }
}

// ---- Virtual time ----------------------------------------------------------

namespace {

// Starts well after any plausible real CLOCK_MONOTONIC value, so switching
// to virtual time never moves the monotonic clocks backwards.
constexpr int64_t virtual_epoch = int64_t(1) << 56;

}

namespace internal {

// State shared by every shard taking part in the simulation: of this
// process, or of all the processes of a cluster (see config::cluster).  It
// lives in a file mapped by all of them, which the conductor creates
// zero-filled, so all-zero must be a valid initial state.
constexpr unsigned max_slots = 1024;

struct slot_state {
    uint8_t running;
    uint8_t woken;
    // Deadline of a parked slot, -1 when not parked.
    int64_t parked;
};

struct cluster_state {
    std::atomic<uint32_t> lock{0};
    // Futex word, bumped whenever the turn changes.
    std::atomic<uint32_t> turn_seq{0};
    // Slot + 1 holding the turn; 0 before all slots started, -1 when every
    // slot waits for something outside the simulation.
    std::atomic<int32_t> turn{0};
    uint32_t started = 0;
    uint32_t expected = 0;
    // Nodes start one after another (futex word).
    std::atomic<uint32_t> startup_next_node{0};
    // 0 until the first process maps the state.
    std::atomic<int64_t> virtual_ns{0};
    slot_state slots[max_slots] = {};
    // Nemesis (see nemesis_tick()): virtual time of the next tick (0 before
    // the first), the node cut off from the others (-1 for none) and when
    // the partition heals, and connection resets requested of the
    // simulated network.
    int64_t nemesis_next_ns = 0;
    // Node + 1 cut off from the others, 0 for none (the state starts zeroed).
    int32_t isolated = 0;
    int64_t heal_at = 0;
    uint32_t resets_pending = 0;
    uint64_t reset_choice = 0;
    // Node + 1 whose next storage I/O (write, for ENOSPC) fails with
    // disk_fault_errno; 0 if none.
    int32_t disk_fault_node = 0;
    int32_t disk_fault_errno = 0;
    // Node + 1 whose disk the plan's disk faults hit (one per run, so that
    // a failing disk does not take a quorum down); 0 until the first.
    int32_t disk_victim = 0;
    // Branching (see maybe_branch()): the salt, and how many times it was
    // set (at most once).
    uint64_t branch_salt = 0;
    std::atomic<uint32_t> branch_epoch{0};
    // Node + 1 to crash at its next turn; node + 1 down until it has
    // restarted, and the virtual time at which it does; restarts so far
    // per node (mixed into the seeds of each incarnation).
    int32_t crash_pending = 0;
    int32_t down = 0;
    int64_t restart_at = 0;
    uint32_t incarnation[256] = {};
    // Set when a node started with --sim-ends-cluster exited: every other
    // node exits at its next turn.
    int32_t stopping = 0;
    // Decisions logged so far by all nodes (see --sim-decision-log).
    std::atomic<uint64_t> log_seq{0};
};

}

namespace {

using internal::cluster_state;
using internal::max_slots;

// Process-local until configure() maps the cluster state, if any.
cluster_state local_state;
cluster_state* shared_state = &local_state;

cluster_state& state() noexcept {
    return *shared_state;
}

std::optional<uint64_t> branch_salt_since(uint32_t& epoch) noexcept {
    if (!deterministic()) {
        auto e = chaos_epoch.load(std::memory_order_acquire);
        if (e == epoch) [[likely]] {
            return std::nullopt;
        }
        epoch = e;
        return chaos_salt.load(std::memory_order_relaxed);
    }
    auto& st = state();
    auto e = st.branch_epoch.load(std::memory_order_acquire);
    if (e == epoch) [[likely]] {
        return std::nullopt;
    }
    epoch = e;
    return st.branch_salt;
}

size_t cluster_size = 0;

// The simulated network follows the cluster state in the shared file; a
// single process gets a private, lazily mapped area.
constexpr size_t local_net_size = size_t(256) << 20;

size_t net_offset() noexcept {
    return (sizeof(cluster_state) + 4095) & ~size_t(4095);
}

struct sequencer_state {
    std::mutex mtx;
    std::condition_variable cv;
    unsigned shards = 1;
    unsigned next = 0;
};

sequencer_state& sequencer() noexcept {
    static sequencer_state sq;
    return sq;
}

// Shards of this process that reached pacer::start().
unsigned& local_started() noexcept {
    static unsigned n = 0;
    return n;
}

void map_cluster_state() {
    if (!global_config.cluster.empty()) {
        int fd = ::open(global_config.cluster.c_str(), O_RDWR | O_CLOEXEC);
        if (fd < 0) {
            throw std::system_error(errno, std::system_category(), fmt::format("cannot open {}", global_config.cluster));
        }
        struct stat sb;
        if (::fstat(fd, &sb) != 0 || size_t(sb.st_size) < sizeof(cluster_state)) {
            ::close(fd);
            throw std::invalid_argument(fmt::format("{} is smaller than {} bytes", global_config.cluster, sizeof(cluster_state)));
        }
        void* p = ::mmap(nullptr, sb.st_size, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
        ::close(fd);
        if (p == MAP_FAILED) {
            throw std::system_error(errno, std::system_category(), "mmap cluster state");
        }
        shared_state = static_cast<cluster_state*>(p);
        cluster_size = sb.st_size;
    }
    int64_t zero = 0;
    state().virtual_ns.compare_exchange_strong(zero, virtual_epoch);
    // Nodes start one after another, so that their startups (which read
    // the shared clock) do not interleave in real time.
    auto& st = state();
    if (st.down == int32_t(global_config.node) + 1) {
        // A restart after a crash: wait until the rest of the cluster has
        // reached the restart time and stopped (turn -2), so this startup
        // does not run concurrently with it.
        while (true) {
            auto seq = st.turn_seq.load(std::memory_order_acquire);
            if (st.turn.load(std::memory_order_relaxed) == -2) {
                break;
            }
            ::syscall(SYS_futex, reinterpret_cast<uint32_t*>(&st.turn_seq), FUTEX_WAIT, seq, nullptr, nullptr, 0);
        }
        incarnation = st.incarnation[global_config.node];
        return;
    }
    auto& next = state().startup_next_node;
    while (true) {
        auto n = next.load(std::memory_order_acquire);
        if (n == global_config.node) {
            break;
        }
        ::syscall(SYS_futex, reinterpret_cast<uint32_t*>(&next), FUTEX_WAIT, n, nullptr, nullptr, 0);
    }
}


// Only reactor threads advance virtual time; other threads (syscall
// threads, alien threads) read it without advancing it, so they cannot
// make the reactors' view of time depend on thread scheduling.
bool advances_time() noexcept {
    return local_engine != nullptr;
}

[[maybe_unused]] int64_t read_virtual_time() noexcept {
    if (advances_time()) {
        return state().virtual_ns.fetch_add(global_config.clock_read_cost.count(), std::memory_order_relaxed)
                + global_config.clock_read_cost.count();
    }
    return state().virtual_ns.load(std::memory_order_relaxed);
}

}

int64_t virtual_now() noexcept {
    return state().virtual_ns.load(std::memory_order_relaxed);
}

namespace {

uint64_t next_log_seq() noexcept {
    return state().log_seq.fetch_add(1, std::memory_order_relaxed);
}

}

void (*internal::on_node_crash)(unsigned node) noexcept = nullptr;

bool internal::link_blocked(unsigned a, unsigned b) noexcept {
    auto iso = state().isolated;
    return a != b && iso > 0 && (unsigned(iso - 1) == a || unsigned(iso - 1) == b);
}

int64_t internal::partition_heal_time() noexcept {
    return state().isolated > 0 ? state().heal_at : pacer::no_deadline;
}

bool internal::take_connection_reset(uint64_t& choice) noexcept {
    auto& st = state();
    if (st.resets_pending == 0) {
        return false;
    }
    --st.resets_pending;
    choice = st.reset_choice;
    sim_logger.info("nemesis: resetting a connection");
    return true;
}

void internal::account_task() noexcept {
    state().virtual_ns.fetch_add(global_config.task_cost.count(), std::memory_order_relaxed);
}

void internal::account_throw() noexcept {
    state().virtual_ns.fetch_add(global_config.throw_cost.count(), std::memory_order_relaxed);
}

void internal::stamp_virtual_mtime(int fd) noexcept {
    if (!deterministic()) {
        return;
    }
    auto ns = global_config.start_time_ns + (virtual_now() - virtual_epoch);
    struct timespec ts[2];
    ts[0].tv_sec = 0;
    ts[0].tv_nsec = UTIME_OMIT;
    ts[1].tv_sec = ns / 1'000'000'000;
    ts[1].tv_nsec = ns % 1'000'000'000;
    ::futimens(fd, ts);
}

void internal::advance_virtual_time(int64_t t) noexcept {
    auto& vns = state().virtual_ns;
    int64_t cur = vns.load(std::memory_order_relaxed);
    while (cur < t && !vns.compare_exchange_weak(cur, t, std::memory_order_relaxed)) {
    }
}

}

#ifdef SEASTAR_SIM_CLOCK

// In deterministic mode every clock read in the process -- std::chrono,
// seastar's clocks, the application's own clocks -- returns virtual time.
// These definitions override libc's for the whole executable.

namespace {

using clock_gettime_fn = int (*)(clockid_t, struct timespec*);

clock_gettime_fn real_clock_gettime() noexcept {
    static clock_gettime_fn fn = reinterpret_cast<clock_gettime_fn>(dlsym(RTLD_NEXT, "clock_gettime"));
    return fn;
}

bool virtualized(clockid_t clk) noexcept {
    switch (clk) {
    case CLOCK_REALTIME:
    case CLOCK_REALTIME_COARSE:
    case CLOCK_MONOTONIC:
    case CLOCK_MONOTONIC_COARSE:
    case CLOCK_MONOTONIC_RAW:
    case CLOCK_BOOTTIME:
    case CLOCK_TAI:
        return true;
    default:
        // CPU-time clocks measure real work; they feed metrics and the
        // stall detector, not program logic.
        return false;
    }
}

// With SEASTAR_SIM_CLOCK set in the environment, clocks are virtual from
// the first read on, before --sim-mode is even parsed: programs read the
// clock during static initialization and in main(), and a real time read
// there would make the run differ from the next one.  Launchers of
// deterministic runs (scripts/determinism/*) set it.
bool virtual_from_start() noexcept {
    static const bool v = ::getenv("SEASTAR_SIM_CLOCK") != nullptr;
    return v;
}

// Until configure() runs (and global_config is constructed), the defaults.
constexpr int64_t default_start_time_ns = int64_t(1767225600) * 1000000000;

int64_t virtual_clock_ns(clockid_t clk) noexcept {
    int64_t mono = seastar::sim::read_virtual_time();
    if (mono < seastar::sim::virtual_epoch) {
        // Before configure() set the clock up.
        mono = seastar::sim::virtual_epoch;
    }
    switch (clk) {
    case CLOCK_REALTIME:
    case CLOCK_REALTIME_COARSE:
    case CLOCK_TAI: {
        auto start = seastar::sim::deterministic() ? seastar::sim::global_config.start_time_ns : default_start_time_ns;
        return start + (mono - seastar::sim::virtual_epoch);
    }
    default:
        return mono;
    }
}

}

extern "C" {

[[gnu::visibility("default")]]
int clock_gettime(clockid_t clk, struct timespec* ts) {
    if ((seastar::sim::deterministic() || virtual_from_start()) && virtualized(clk)) [[unlikely]] {
        int64_t ns = virtual_clock_ns(clk);
        ts->tv_sec = ns / 1000000000;
        ts->tv_nsec = ns % 1000000000;
        return 0;
    }
    return real_clock_gettime()(clk, ts);
}

[[gnu::visibility("default")]]
int gettimeofday(struct timeval* tv, void* tz) {
    struct timespec ts;
    clock_gettime(CLOCK_REALTIME, &ts);
    tv->tv_sec = ts.tv_sec;
    tv->tv_usec = ts.tv_nsec / 1000;
    if (tz) {
        static_cast<struct timezone*>(tz)->tz_minuteswest = 0;
        static_cast<struct timezone*>(tz)->tz_dsttime = 0;
    }
    return 0;
}

[[gnu::visibility("default")]]
time_t time(time_t* t) {
    struct timespec ts;
    clock_gettime(CLOCK_REALTIME, &ts);
    if (t) {
        *t = ts.tv_sec;
    }
    return ts.tv_sec;
}

}

namespace seastar::sim::internal {
void release_node_on_exit() noexcept;
}

extern "C" {

// Every exception thrown is allocated here: charge its virtual CPU time
// (see config::throw_cost).
[[gnu::visibility("default")]]
void* __cxa_allocate_exception(size_t size) noexcept {
    static auto fn = reinterpret_cast<void* (*)(size_t)>(dlsym(RTLD_NEXT, "__cxa_allocate_exception"));
    if (seastar::sim::deterministic() && seastar::local_engine) [[unlikely]] {
        seastar::sim::internal::account_throw();
    }
    return fn(size);
}

[[gnu::visibility("default")]]
void _exit(int status) {
    seastar::sim::internal::release_node_on_exit();
    ::syscall(SYS_exit_group, status);
    __builtin_unreachable();
}

// A node that aborts on purpose (e.g. Scylla when its commit log cannot
// sync) gives up its place too, so the rest of the cluster goes on, as
// after an exit.  Crashes by other signals (a segfault) still stop the
// simulation.
[[gnu::visibility("default")]]
void abort() noexcept {
    static auto fn = reinterpret_cast<void (*)()>(dlsym(RTLD_NEXT, "abort"));
    seastar::sim::internal::release_node_on_exit();
    fn();
    __builtin_unreachable();
}

[[gnu::visibility("default")]]
void _Exit(int status) {
    _exit(status);
}

}

// Entropy from the operating system (getrandom(), getentropy(),
// arc4random()) is the other input that differs from run to run: libraries
// seed their own generators with it (c-ares, for one, sizes the nodes of
// its skip lists from it, so even the allocations differ).  In
// deterministic mode -- and with SEASTAR_SIM_CLOCK, from the start -- it
// comes from the seed: on reactor threads from the "user" stream, on other
// threads (and before the configuration) from a generator of its own,
// whose output still depends on which thread asks first.

namespace {

void fill_entropy(void* buf, size_t len) noexcept {
    static std::atomic<uint64_t> counter{0};
    auto p = static_cast<unsigned char*>(buf);
    while (len) {
        uint64_t v;
        if (seastar::sim::deterministic() && seastar::local_engine) {
            v = seastar::sim::next(seastar::sim::stream::user);
        } else {
            uint64_t x = counter.fetch_add(0x9e3779b97f4a7c15ULL, std::memory_order_relaxed);
            v = seastar::sim::splitmix64(x);
        }
        auto n = std::min(len, sizeof(v));
        std::memcpy(p, &v, n);
        p += n;
        len -= n;
    }
}

bool entropy_virtualized() noexcept {
    return seastar::sim::deterministic() || virtual_from_start();
}

template <typename Fn>
Fn real_fn(const char* name) noexcept {
    return reinterpret_cast<Fn>(dlsym(RTLD_NEXT, name));
}

}

extern "C" {

[[gnu::visibility("default")]]
ssize_t getrandom(void* buf, size_t len, unsigned flags) {
    if (entropy_virtualized()) [[unlikely]] {
        fill_entropy(buf, len);
        return ssize_t(len);
    }
    static auto fn = real_fn<ssize_t (*)(void*, size_t, unsigned)>("getrandom");
    return fn(buf, len, flags);
}

[[gnu::visibility("default")]]
int getentropy(void* buf, size_t len) {
    if (entropy_virtualized()) [[unlikely]] {
        if (len > 256) {
            errno = EIO;
            return -1;
        }
        fill_entropy(buf, len);
        return 0;
    }
    static auto fn = real_fn<int (*)(void*, size_t)>("getentropy");
    return fn(buf, len);
}

[[gnu::visibility("default")]]
void arc4random_buf(void* buf, size_t len) {
    if (entropy_virtualized()) [[unlikely]] {
        fill_entropy(buf, len);
        return;
    }
    static auto fn = real_fn<void (*)(void*, size_t)>("arc4random_buf");
    fn(buf, len);
}

[[gnu::visibility("default")]]
uint32_t arc4random() {
    uint32_t v;
    arc4random_buf(&v, sizeof(v));
    return v;
}

// The space on the file system is shared with the rest of the machine and
// changes all the time; programs act on it (disk space monitors, load
// balancing by free space).  In deterministic mode every file system has
// 1 TiB, half of it free.
static void virtualize_statvfs(struct statvfs* st) noexcept {
    constexpr uint64_t total = uint64_t(1) << 40;
    auto bsize = st->f_frsize ? st->f_frsize : 4096;
    st->f_blocks = total / bsize;
    st->f_bfree = st->f_bavail = total / 2 / bsize;
    st->f_files = uint64_t(1) << 26;
    st->f_ffree = st->f_favail = uint64_t(1) << 25;
}

[[gnu::visibility("default")]]
int statvfs(const char* path, struct statvfs* st) {
    static auto fn = real_fn<int (*)(const char*, struct statvfs*)>("statvfs");
    int r = fn(path, st);
    if (r == 0 && entropy_virtualized()) [[unlikely]] {
        virtualize_statvfs(st);
    }
    return r;
}

[[gnu::visibility("default")]]
int fstatvfs(int fd, struct statvfs* st) {
    static auto fn = real_fn<int (*)(int, struct statvfs*)>("fstatvfs");
    int r = fn(fd, st);
    if (r == 0 && entropy_virtualized()) [[unlikely]] {
        virtualize_statvfs(st);
    }
    return r;
}

[[gnu::visibility("default")]]
int fstatfs(int fd, struct statfs* st) {
    static auto fn = real_fn<int (*)(int, struct statfs*)>("fstatfs");
    int r = fn(fd, st);
    if (r == 0 && entropy_virtualized()) [[unlikely]] {
        constexpr uint64_t total = uint64_t(1) << 40;
        auto bsize = st->f_frsize ? st->f_frsize : 4096;
        st->f_blocks = total / bsize;
        st->f_bfree = st->f_bavail = total / 2 / bsize;
        st->f_files = uint64_t(1) << 26;
        st->f_ffree = uint64_t(1) << 25;
    }
    return r;
}

[[gnu::visibility("default")]]
uint32_t arc4random_uniform(uint32_t upper) {
    if (upper < 2) {
        return 0;
    }
    // Rejection sampling, as libc does, to stay unbiased.
    uint32_t min = -upper % upper;
    while (true) {
        auto v = arc4random();
        if (v >= min) {
            return v % upper;
        }
    }
}

}

#endif

namespace seastar::sim::internal {

// ---- Pacer -----------------------------------------------------------------

namespace {

int futex(std::atomic<uint32_t>* addr, int op, uint32_t val) noexcept {
    // Not FUTEX_PRIVATE_FLAG: in a cluster the word is in memory shared
    // between processes.
    return ::syscall(SYS_futex, reinterpret_cast<uint32_t*>(addr), op, val, nullptr, nullptr, 0);
}

// Re-entrant per thread: an abort while the lock is held (a replay that does
// not reproduce aborts in check_and_record()) still releases the node's
// slots (see release_node_on_exit()).
thread_local unsigned lock_depth = 0;

void lock(cluster_state& st) noexcept {
    if (lock_depth++) {
        return;
    }
    while (st.lock.exchange(1, std::memory_order_acquire)) {
        while (st.lock.load(std::memory_order_relaxed)) {
            ::sched_yield();
        }
    }
}

void unlock(cluster_state& st) noexcept {
    if (--lock_depth) {
        return;
    }
    st.lock.store(0, std::memory_order_release);
}

struct locked {
    cluster_state& st;
    explicit locked(cluster_state& s) noexcept : st(s) { lock(st); }
    ~locked() { unlock(st); }
};

unsigned my_slot(unsigned shard) noexcept {
    return global_config.node * this_smp_shard_count() + shard;
}

}

unsigned my_slot() noexcept {
    return my_slot(this_shard_id());
}

std::pair<void*, size_t> net_area() noexcept {
    if (cluster_size) {
        return {reinterpret_cast<char*>(shared_state) + net_offset(), cluster_size - net_offset()};
    }
    static void* local = [] {
        void* p = ::mmap(nullptr, local_net_size, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS | MAP_NORESERVE, -1, 0);
        if (p == MAP_FAILED) {
            std::abort();
        }
        return p;
    }();
    return {local, local_net_size};
}

int64_t& net_deadline() noexcept {
    static thread_local int64_t deadline = pacer::no_deadline;
    return deadline;
}

namespace {

void notify(cluster_state& st) noexcept {
    st.turn_seq.fetch_add(1, std::memory_order_release);
    futex(&st.turn_seq, FUTEX_WAKE, INT32_MAX);
}

void nemesis_tick(cluster_state& st, int64_t now) noexcept;
int64_t nemesis_deadline(cluster_state& st) noexcept;

// Once virtual time reaches the restart of a crashed node, nothing runs
// until the node has come back (pacer::start()), so the real time its
// relaunch takes does not show in the run.  Turn -2: waiting for it.
bool wait_for_restart(cluster_state& st, int64_t now) noexcept {
    if (st.down > 0 && now >= st.restart_at) {
        st.turn.store(-2, std::memory_order_relaxed);
        notify(st);
        return true;
    }
    return false;
}

// Picks the next slot to run.  Runnable slots are those running and not
// parked (or parked but woken).  If none is runnable, time jumps to the
// earliest deadline and the slots parked until then become runnable.
// Must be called with the state locked, by the holder of the turn (or the
// last slot to start), so that the decision is taken deterministically.
// Branching a run, for exploring many continuations of one prefix:
// SEASTAR_SIM_BRANCH_AT_MS=t and SEASTAR_SIM_BRANCH_FILE=path make the
// first turn at virtual time t or later (all other shards wait for their
// turns: a consistent cut of the whole simulation) read a salt ("salt N")
// from the file, waiting until it is there (writing path.frozen first), and
// mix it into every decision stream of every shard (shard_source::next()).
// So the run up to t does not depend on the salt, and the run is the same
// whether the salt was there from the start or written while the
// simulation waited -- e.g. after restoring checkpointed nodes (CRIU,
// conductor.py --branches): a branch replays from scratch.
void maybe_branch(cluster_state& st, int64_t now) noexcept {
    static const auto at = [] () -> int64_t {
        auto e = std::getenv("SEASTAR_SIM_BRANCH_AT_MS");
        return e ? virtual_epoch + int64_t(std::strtod(e, nullptr) * 1e6) : -1;
    }();
    if (at < 0 || now < at || st.branch_epoch.load(std::memory_order_relaxed)) [[likely]] {
        return;
    }
    const char* path = std::getenv("SEASTAR_SIM_BRANCH_FILE");
    auto read_salt = [path] () -> std::optional<uint64_t> {
        if (!path) {
            return uint64_t(0);
        }
        std::ifstream in(path);
        std::string key;
        uint64_t salt;
        if (in >> key >> salt && key == "salt") {
            return salt;
        }
        return std::nullopt;
    };
    auto salt = read_salt();
    if (!salt) {
        if (auto f = std::fopen((std::string(path) + ".frozen").c_str(), "w")) {
            std::fclose(f);
        }
        sim_logger.info("branch point at {}ms: waiting for a salt in {}", (now - virtual_epoch) / 1'000'000, path);
        std::fflush(nullptr);
        // Not holding the lock while waiting: the simulation stands still
        // anyway, as this slot holds the turn.
        unlock(st);
        while (!(salt = read_salt())) {
            ::usleep(20'000);
        }
        lock(st);
    }
    st.branch_salt = *salt;
    st.branch_epoch.store(1, std::memory_order_release);
    sim_logger.info("branch point at {}ms: salt {}", (now - virtual_epoch) / 1'000'000, *salt);
}

void pick_next(cluster_state& st) noexcept {
    auto n = st.expected;
    auto runnable = [&] (unsigned s) {
        return st.slots[s].running && (st.slots[s].parked < 0 || st.slots[s].woken);
    };
    // Virtual time also moves while shards run (each clock read costs a
    // little), so parked slots whose deadline passed become runnable.
    auto now = st.virtual_ns.load(std::memory_order_relaxed);
    maybe_branch(st, now);
    nemesis_tick(st, now);
    if (wait_for_restart(st, now)) {
        return;
    }
    for (unsigned s = 0; s < n; ++s) {
        if (st.slots[s].running && st.slots[s].parked >= 0 && st.slots[s].parked <= now) {
            st.slots[s].woken = true;
        }
    }
    unsigned count = 0;
    for (unsigned s = 0; s < n; ++s) {
        count += runnable(s);
    }
    if (count == 0) {
        int64_t earliest = pacer::no_deadline;
        for (unsigned s = 0; s < n; ++s) {
            if (st.slots[s].running && st.slots[s].parked >= 0) {
                earliest = std::min(earliest, st.slots[s].parked);
            }
        }
        // Nemesis events are deadlines too: a partition heal must wake the
        // slots waiting for data held back by it.
        earliest = std::min(earliest, nemesis_deadline(st));
        if (st.down > 0) {
            earliest = std::min(earliest, st.restart_at);
        }
        if (earliest == pacer::no_deadline) {
            // Every slot waits for something outside the simulation (a
            // real socket, a signal); let them all wait for real.
            st.turn.store(-1, std::memory_order_relaxed);
            notify(st);
            return;
        }
        advance_virtual_time(earliest);
        now = st.virtual_ns.load(std::memory_order_relaxed);
        nemesis_tick(st, now);
        if (wait_for_restart(st, now)) {
            return;
        }
        for (unsigned s = 0; s < n; ++s) {
            if (st.slots[s].running && st.slots[s].parked >= 0 && st.slots[s].parked <= now) {
                st.slots[s].woken = true;
            }
        }
        for (unsigned s = 0; s < n; ++s) {
            count += runnable(s);
        }
        if (count == 0) {
            // Only the nemesis acted; jump on.  (Each tick moves its next
            // event forward, so this ends.)
            pick_next(st);
            return;
        }
    }
    // Decided by the shard holding the turn, so the pick is in its hash.
    auto k = unsigned(decide(stream::schedule, count));
    for (unsigned s = 0; s < n; ++s) {
        if (runnable(s) && k-- == 0) {
            st.turn.store(int32_t(s) + 1, std::memory_order_relaxed);
            break;
        }
    }
    sim_logger.trace("pacer: now={} turn={}", now, st.turn.load(std::memory_order_relaxed));
    notify(st);
}

// ---- Nemesis ---------------------------------------------------------------
//
// Faults injected into a simulated cluster at decided virtual times.  The
// decisions are taken by whichever slot runs pick_next() when a tick is due
// -- a deterministic choice -- from its nemesis stream.  Settings come from
// the file named by SEASTAR_SIM_NEMESIS (key=value lines), which the
// conductor writes for every node.

struct nemesis_config {
    bool enabled = false;
    int64_t interval_ns = 1'000'000'000;
    double partition = 0;           // chance per tick to cut a node off
    int64_t partition_min_ns = 100'000'000;
    int64_t partition_max_ns = 10'000'000'000;
    double reset = 0;               // chance per tick to reset a connection
    double crash = 0;               // chance per tick to crash a node
    int64_t down_min_ns = 100'000'000;
    int64_t down_max_ns = 10'000'000'000;
    // Nodes the nemesis cuts off and crashes: those below this number (0:
    // all), e.g. the servers, not the client driving the workload.
    unsigned targets = 0;
    // No faults before this virtual time from the start, e.g. until the
    // cluster has formed (a node that crashes while joining may not be
    // allowed back).
    int64_t start_ns = 0;
    // Fault points of the application (e.g. Scylla's error injections) and
    // the chance that each fires when reached: "faults=name[:p];...", p
    // defaulting to fault_probability.
    std::map<std::string, double, std::less<>> points;
    double point_probability = 0.01;
    // Chance per tick that the next storage I/O of a target node fails
    // with EIO, and that its next write fails with ENOSPC; the same node in
    // a run.
    double disk_error = 0;
    double disk_full = 0;
    // Each node's wall clock is off by up to this much (decided from the
    // seed and the node), in either direction.
    int64_t clock_skew_ns = 0;
};

nemesis_config& nemesis() noexcept {
    static nemesis_config cfg = [] {
        nemesis_config c;
        auto path = ::getenv("SEASTAR_SIM_NEMESIS");
        if (!path) {
            return c;
        }
        std::ifstream in(path);
        std::string line;
        while (std::getline(in, line)) {
            auto eq = line.find('=');
            if (eq == std::string::npos || line[0] == '#') {
                continue;
            }
            auto k = line.substr(0, eq);
            auto v = std::strtod(line.c_str() + eq + 1, nullptr);
            if (k == "faults") {
                std::istringstream items(line.substr(eq + 1));
                std::string item;
                while (std::getline(items, item, ';')) {
                    auto colon = item.find(':');
                    if (!item.empty()) {
                        c.points[item.substr(0, colon)] = colon == std::string::npos ? -1 : std::strtod(item.c_str() + colon + 1, nullptr);
                    }
                }
            } else if (k == "clock_skew_ms") {
                c.clock_skew_ns = int64_t(v * 1e6);
            } else if (k == "disk_error") {
                c.disk_error = v;
            } else if (k == "disk_full") {
                c.disk_full = v;
            } else if (k == "fault_probability") {
                c.point_probability = v;
            } else if (k == "interval_ms") {
                c.interval_ns = int64_t(v * 1e6);
            } else if (k == "partition") {
                c.partition = v;
            } else if (k == "partition_min_ms") {
                c.partition_min_ns = int64_t(v * 1e6);
            } else if (k == "partition_max_ms") {
                c.partition_max_ns = int64_t(v * 1e6);
            } else if (k == "reset") {
                c.reset = v;
            } else if (k == "crash") {
                c.crash = v;
            } else if (k == "down_min_ms") {
                c.down_min_ns = int64_t(v * 1e6);
            } else if (k == "down_max_ms") {
                c.down_max_ns = int64_t(v * 1e6);
            } else if (k == "targets") {
                c.targets = unsigned(v);
            } else if (k == "start_ms") {
                c.start_ns = int64_t(v * 1e6);
            }
        }
        c.enabled = c.partition > 0 || c.reset > 0 || c.crash > 0 || c.disk_error > 0 || c.disk_full > 0;
        for (auto& [name, p] : c.points) {
            if (p < 0) {
                p = c.point_probability;
            }
        }
        return c;
    }();
    return cfg;
}


void wake_all(cluster_state& st) noexcept {
    for (unsigned s = 0; s < st.expected; ++s) {
        if (st.slots[s].running && st.slots[s].parked >= 0) {
            st.slots[s].woken = true;
        }
    }
}

// Runs the nemesis ticks due by now.  Called with the state locked by the
// slot picking the next turn.
// Nodes with a running slot.
unsigned live_nodes(cluster_state& st) noexcept {
    unsigned live = 0;
    auto shards = st.expected / std::max(global_config.nodes, 1u);
    for (unsigned node = 0; node < global_config.nodes; ++node) {
        if (st.down == int32_t(node) + 1) {
            // Crashed, and will be back.
            ++live;
            continue;
        }
        for (unsigned sh = 0; sh < shards; ++sh) {
            if (st.slots[node * shards + sh].running) {
                ++live;
                break;
            }
        }
    }
    return live;
}

void nemesis_tick(cluster_state& st, int64_t now) noexcept {
    auto& n = nemesis();
    if (!n.enabled || global_config.nodes < 2) {
        return;
    }
    if (live_nodes(st) < 2) {
        // Nothing left to partition; heal and stop, so a cluster that is
        // shutting down does not tick on forever.
        if (st.isolated > 0) {
            st.isolated = 0;
            wake_all(st);
        }
        st.nemesis_next_ns = INT64_MAX;
        return;
    }
    if (st.nemesis_next_ns == 0) {
        st.nemesis_next_ns = std::max(now, virtual_epoch + n.start_ns) + n.interval_ns;
    }
    if (st.isolated > 0 && now >= st.heal_at) {
        sim_logger.info("nemesis: partition of node {} heals", st.isolated - 1);
        st.isolated = 0;
        wake_all(st);
    }
    while (now >= st.nemesis_next_ns) {
        st.nemesis_next_ns += n.interval_ns;
        auto targets = n.targets ? std::min(n.targets, global_config.nodes) : global_config.nodes;
        if (st.isolated == 0 && chance(stream::nemesis, n.partition)) {
            st.isolated = int32_t(decide(stream::nemesis, targets)) + 1;
            auto lo = std::log(double(n.partition_min_ns)), hi = std::log(double(std::max(n.partition_max_ns, n.partition_min_ns)));
            auto d = int64_t(std::exp(lo + unit(next(stream::nemesis)) * (hi - lo)));
            st.heal_at = now + d;
            sim_logger.info("nemesis: node {} is cut off from the others for {}ms", st.isolated - 1, d / 1'000'000);
            wake_all(st);
        }
        if (st.disk_fault_node == 0 && chance(stream::nemesis, n.disk_error + n.disk_full)) {
            if (st.disk_victim == 0) {
                st.disk_victim = int32_t(decide(stream::nemesis, targets)) + 1;
            }
            st.disk_fault_node = st.disk_victim;
            st.disk_fault_errno = chance(stream::nemesis, n.disk_full / (n.disk_error + n.disk_full)) ? ENOSPC : EIO;
            sim_logger.info("nemesis: the next storage {} of node {} will fail with {}",
                    st.disk_fault_errno == ENOSPC ? "write" : "I/O", st.disk_fault_node - 1,
                    st.disk_fault_errno == ENOSPC ? "ENOSPC" : "EIO");
        }
        if (chance(stream::nemesis, n.reset)) {
            ++st.resets_pending;
            st.reset_choice = next(stream::nemesis);
            wake_all(st);
        }
        if (st.crash_pending == 0 && st.down == 0 && chance(stream::nemesis, n.crash)) {
            auto shards = st.expected / global_config.nodes;
            std::vector<unsigned> live;
            for (unsigned node = 0; node < targets; ++node) {
                if (st.slots[node * shards].running) {
                    live.push_back(node);
                }
            }
            if (live.size() >= 2) {
                auto node = live[decide(stream::nemesis, live.size())];
                auto lo = std::log(double(n.down_min_ns)), hi = std::log(double(std::max(n.down_max_ns, n.down_min_ns)));
                auto d = int64_t(std::exp(lo + unit(next(stream::nemesis)) * (hi - lo)));
                st.crash_pending = int32_t(node) + 1;
                st.restart_at = now + d;
                sim_logger.info("nemesis: node {} will crash, and restart after {}ms", node, d / 1'000'000);
                // Run it soon, so the crash happens now.
                for (unsigned sh = 0; sh < shards; ++sh) {
                    if (st.slots[node * shards + sh].parked >= 0) {
                        st.slots[node * shards + sh].woken = 1;
                    }
                }
            }
        }
    }
}

// Earliest nemesis event, for time jumps.
int64_t nemesis_deadline(cluster_state& st) noexcept {
    if (!nemesis().enabled || global_config.nodes < 2) {
        return pacer::no_deadline;
    }
    auto d = (st.nemesis_next_ns && st.nemesis_next_ns != INT64_MAX) ? st.nemesis_next_ns : pacer::no_deadline;
    if (st.isolated > 0) {
        d = std::min(d, st.heal_at);
    }
    return d;
}

// Called and returns with the state locked.
void wait_turn(cluster_state& st, unsigned slot) noexcept {
    bool warned = false;
    while (true) {
        auto seq = st.turn_seq.load(std::memory_order_acquire);
        auto turn = st.turn.load(std::memory_order_relaxed);
        if (turn == int32_t(slot) + 1) {
            return;
        }
        unlock(st);
        // A diagnostic only: the real-time timeout never affects decisions.
        struct timespec timeout = {10, 0};
        auto r = ::syscall(SYS_futex, reinterpret_cast<uint32_t*>(&st.turn_seq), FUTEX_WAIT, seq, &timeout, nullptr, 0);
        if (r == -1 && errno == ETIMEDOUT && !warned && turn > 0) {
            warned = true;
            sim_logger.warn("slot {} has held the turn for over 10s of real time; if it does not finish, it is"
                    " blocked outside the reactor (a mutex, a blocking syscall, waiting for another shard's thread),"
                    " which cannot work when shards run one at a time", turn - 1);
        }
        lock(st);
    }
}

}

// Called with the state locked by a slot that just got the turn: if the
// nemesis decided to crash this node, crash it now, as abruptly as kill -9;
// if the cluster is stopping, exit the same way, but for good.  Either way
// the shards' summaries at this point -- where the other shards of the
// node are parked -- are checked and recorded, so replays of a crashed
// incarnation or a stopped node are verified too.
void maybe_crash(cluster_state& st) noexcept {
    auto node = global_config.node;
    bool crash = st.crash_pending == int32_t(node) + 1;
    if (!crash && (!st.stopping || global_config.ends_cluster)) {
        return;
    }
    auto shards = this_smp_shard_count();
    for (unsigned sh = 0; sh < shards; ++sh) {
        auto& sl = st.slots[node * shards + sh];
        sl.running = 0;
        sl.parked = -1;
        sl.woken = 0;
    }
    if (crash) {
        st.started -= shards;
        st.crash_pending = 0;
        st.down = int32_t(node) + 1;
        ++st.incarnation[node];
        sim_logger.info("nemesis: node {} crashes", node);
        if (on_node_crash) {
            on_node_crash(node);
        }
    } else {
        sim_logger.info("node {} stops with the cluster", node);
    }
    for (unsigned sh = 0; sh < shards && sh < max_local_shards; ++sh) {
        auto src = process_sources[sh].load(std::memory_order_acquire);
        check_and_record(sh, src ? src->get_summary() : summary{});
    }
    std::fflush(nullptr);
    wake_all(st);
    pick_next(st);
    unlock(st);
    ::_exit(crash ? 77 : 0);
}

void startup_sequencer::init(unsigned shards) noexcept {
    if (!deterministic()) {
        return;
    }
    auto& sq = sequencer();
    std::unique_lock lk(sq.mtx);
    sq.shards = shards;
    sq.next = 0;
}

void startup_sequencer::enter(unsigned shard) noexcept {
    if (!deterministic()) {
        return;
    }
    auto& sq = sequencer();
    std::unique_lock lk(sq.mtx);
    sq.cv.wait(lk, [&] { return sq.next == shard; });
}

void startup_sequencer::leave(unsigned shard) noexcept {
    if (!deterministic()) {
        return;
    }
    auto& sq = sequencer();
    std::unique_lock lk(sq.mtx);
    sq.next = (shard + 1) % sq.shards;
    sq.cv.notify_all();
}

void pacer::start(unsigned shard) noexcept {
    auto& st = state();
    auto slot = my_slot(shard);
    lock(st);
    if (st.expected == 0) {
        st.expected = global_config.nodes * this_smp_shard_count();
    }
    if (slot >= max_slots || st.expected > max_slots) {
        sim_logger.error("too many shards in the simulation: at most {}", max_slots);
        std::abort();
    }
    st.slots[slot].running = 1;
    st.slots[slot].parked = -1;
    bool restarting = st.down == int32_t(global_config.node) + 1;
    // This node's startup is over once all its shards got here; let the
    // next node start (see map_cluster_state()).
    if (++local_started() == this_smp_shard_count() && !restarting) {
        st.startup_next_node.fetch_add(1, std::memory_order_release);
        futex(&st.startup_next_node, FUTEX_WAKE, INT32_MAX);
    }
    if (++st.started == st.expected) {
        if (restarting) {
            sim_logger.info("nemesis: node {} is back", global_config.node);
            st.down = 0;
        }
        pick_next(st);
    }
    unlock(st);
    // Only now let the next shard of this node finish its startup: if it
    // registered concurrently, which shard registers last -- and so takes
    // the first decision -- would depend on real timing.
    startup_sequencer::leave(shard);
    lock(st);
    wait_turn(st, slot);
    unlock(st);
}

void pacer::yield(unsigned shard) noexcept {
    auto& st = state();
    locked g(st);
    pick_next(st);
    wait_turn(st, my_slot(shard));
    maybe_crash(st);
}

bool pacer::park(unsigned shard, int64_t deadline) noexcept {
    auto& st = state();
    auto slot = my_slot(shard);
    locked g(st);
    st.slots[slot].parked = deadline;
    st.slots[slot].woken = 0;
    pick_next(st);
    if (st.turn.load(std::memory_order_relaxed) == -1) {
        // Nothing can happen in virtual time: every slot waits for an event
        // from outside the simulation.  The caller waits for it for real
        // and then calls resume().
        return false;
    }
    wait_turn(st, slot);
    st.slots[slot].parked = -1;
    st.slots[slot].woken = 0;
    maybe_crash(st);
    return true;
}

void pacer::resume(unsigned shard) noexcept {
    auto& st = state();
    auto slot = my_slot(shard);
    locked g(st);
    st.slots[slot].parked = -1;
    st.slots[slot].woken = 0;
    if (st.turn.load(std::memory_order_relaxed) == -1) {
        // The first slot woken from outside takes the turn; which one that
        // is depends on real timing, so the run stops being reproducible.
        static std::atomic<bool> warned{false};
        if (!warned.exchange(true)) {
            sim_logger.warn("pacer: every shard waited for an event from outside the simulation, and shard {} got"
                    " one first; the run is not reproducible", shard);
        }
        st.turn.store(int32_t(slot) + 1, std::memory_order_relaxed);
        notify(st);
        return;
    }
    wait_turn(st, slot);
}

void pacer::wake(unsigned shard) noexcept {
    if (!local_engine) {
        // A thread outside the simulation wakes a shard at a real time.
        static std::atomic<bool> warned{false};
        if (!warned.exchange(true)) {
            sim_logger.warn("pacer: a thread outside the simulation woke shard {}; the run is not reproducible", shard);
        }
    }
    wake_slot(my_slot(shard), pacer::no_deadline);
}

void pacer::wake_slot(unsigned slot, int64_t at) noexcept {
    auto& st = state();
    locked g(st);
    if (slot >= max_slots) {
        return;
    }
    auto& s = st.slots[slot];
    if (s.parked >= 0) {
        if (at == pacer::no_deadline || at <= st.virtual_ns.load(std::memory_order_relaxed)) {
            s.woken = 1;
        } else {
            s.parked = std::min(s.parked, at);
        }
    }
    if (st.turn.load(std::memory_order_relaxed) == -1 && st.started == st.expected) {
        pick_next(st);
    }
}

void pacer::stop(unsigned shard) noexcept {
    auto& st = state();
    auto slot = my_slot(shard);
    locked g(st);
    st.slots[slot].running = 0;
    st.slots[slot].parked = -1;
    if (global_config.ends_cluster && !st.stopping) {
        sim_logger.info("node {} ends the cluster run", global_config.node);
        st.stopping = 1;
        wake_all(st);
    }
    if (st.turn.load(std::memory_order_relaxed) == int32_t(slot) + 1) {
        pick_next(st);
    }
}

// A node of a cluster that exits without stopping its reactors (exit(),
// _exit(): e.g. Scylla when it learns that it was banned from the cluster)
// still has running slots, maybe the turn: the rest of the simulation
// would wait for it forever.  Release them, as pacer::stop() would.  The
// exit happens on the slot holding the turn, so at a decided point.
void write_coverage() noexcept;

void release_node_on_exit() noexcept {
    write_coverage();
    if (!deterministic() || shared_state == &local_state) {
        return;
    }
    auto& st = state();
    locked g(st);
    auto shards = st.expected / std::max(global_config.nodes, 1u);
    bool released = false, had_turn = false;
    for (unsigned sh = 0; sh < shards; ++sh) {
        auto slot = global_config.node * shards + sh;
        if (slot < max_slots && st.slots[slot].running) {
            st.slots[slot].running = 0;
            st.slots[slot].parked = -1;
            released = true;
            had_turn |= st.turn.load(std::memory_order_relaxed) == int32_t(slot) + 1;
        }
    }
    if (released) {
        sim_logger.info("node {} exits", global_config.node);
        std::fflush(nullptr);
        if (had_turn) {
            pick_next(st);
        }
    }
}

}

#ifdef SEASTAR_SIM_PREEMPT

namespace seastar::internal {

bool sim_preempt_expired() noexcept {
    if (!sim::active() || !local_engine) {
        sim_preempt_countdown() = INT64_MAX;
        return monitor_need_preempt();
    }
    // Like the task quota timer, preemption stays requested until the
    // reactor resets the preemption monitor, which starts a new countdown
    // (start_preempt_countdown()): code relies on need_preempt() staying
    // true once it returned true.
    sim_preempt_countdown() = 0;
    if (sim::deterministic()) {
        // Only the sim backend can request preemption cheaply; the aio and
        // io_uring backends re-arm the high resolution timer to do it.
        engine().force_poll();
    }
    return true;
}

}

#endif

void seastar::sim::internal::start_preempt_countdown() noexcept {
#ifdef SEASTAR_SIM_PREEMPT
    if (deterministic()) {
        // Charge the checks made since the countdown started.
        static thread_local int64_t started_at = 0;
        auto& countdown = seastar::internal::sim_preempt_countdown();
        auto checks = started_at - std::max<int64_t>(countdown, 0);
        if (checks > 0 && local_engine) {
            state().virtual_ns.fetch_add(checks * global_config.preempt_check_cost.count(), std::memory_order_relaxed);
        }
        countdown = started_at = decide_preempt_countdown();
    } else if (active()) {
        // Chaos mode: decided preemptions on top of the task quota timer.
        seastar::internal::sim_preempt_countdown() = decide_preempt_countdown();
    }
#endif
}

namespace seastar::sim {

bool fault(std::string_view name) noexcept {
    if (!active()) {
        return false;
    }
    // The fault plan's chance for this point, else the global one.
    auto& plan = internal::nemesis();
    auto it = plan.points.find(name);
    double p = it != plan.points.end() ? it->second : global_config.fault_probability;
    if (p <= 0) {
        return false;
    }
    // Like the other faults, none before the plan's start time.
    if (deterministic() && virtual_now() < virtual_epoch + plan.start_ns) {
        return false;
    }
    bool fire = chance(stream::fault, p);
    if (fire) {
        sim_logger.info("nemesis: fault point {} fires", name);
    }
    return fire;
}

int storage_fault(bool write) noexcept {
    // Armed by a nemesis tick (see the disk_error and disk_full plan keys).
    auto& st = state();
    if (!deterministic() || st.disk_fault_node != int32_t(global_config.node) + 1
            || (st.disk_fault_errno == ENOSPC && !write)) {
        return 0;
    }
    auto err = st.disk_fault_errno;
    st.disk_fault_node = 0;
    sim_logger.info("nemesis: disk {}, a {} fails with {}", err == ENOSPC ? "full" : "error",
            write ? "write" : "read", err == ENOSPC ? "ENOSPC" : "EIO");
    return err;
}

std::vector<std::string> fault_points() {
    std::vector<std::string> names;
    for (auto& [name, p] : internal::nemesis().points) {
        names.push_back(name);
    }
    return names;
}

}

namespace seastar::sim::internal {

int64_t clock_skew_ns() noexcept {
    auto max = nemesis().clock_skew_ns;
    if (max <= 0) {
        return 0;
    }
    // From the seed and the node, so every incarnation of a node has the
    // same skew, and no decision is taken.
    uint64_t x = global_config.seed ^ (uint64_t(global_config.node + 1) * 0x9e3779b97f4a7c15ull);
    auto skew = int64_t(splitmix64(x) % uint64_t(2 * max + 1)) - max;
    sim_logger.info("nemesis: the wall clock of node {} is off by {}us", global_config.node, skew / 1000);
    return skew;
}

}

// Edge coverage, for feedback-guided exploration (configure.py
// --sim-coverage builds with -fsanitize-coverage=inline-8bit-counters):
// the compiler gives every edge of the control flow graph a byte counter;
// at exit the process writes, for each edge it took, its index and the
// AFL bucket of its count (1, 2, 3, 4-7, 8-15, 16-31, 32-127, 128+), as a
// bit, to SEASTAR_SIM_COVERAGE_OUT.

namespace {

struct coverage_region {
    uint8_t* start;
    uint8_t* stop;
};
// Registered from static constructors, before any allocator is set up.
std::array<coverage_region, 64> coverage_regions;
unsigned coverage_region_count = 0;

uint8_t coverage_bucket(uint8_t n) noexcept {
    return n >= 128 ? 0x80 : n >= 32 ? 0x40 : n >= 16 ? 0x20 : n >= 8 ? 0x10 : n >= 4 ? 0x08 : n == 3 ? 0x04 : n == 2 ? 0x02 : 0x01;
}

}

namespace seastar::sim::internal {

void write_coverage() noexcept {
    static std::atomic<bool> written{false};
    auto out = ::getenv("SEASTAR_SIM_COVERAGE_OUT");
    if (!out || !coverage_region_count || written.exchange(true)) {
        return;
    }
    // "%p" stands for the process id: nodes started by a test harness share
    // their environment, and each writes a file of its own.
    char path[4096];
    {
        size_t n = 0;
        for (const char* p = out; *p && n + 24 < sizeof(path); ++p) {
            if (p[0] == '%' && p[1] == 'p') {
                n += size_t(std::snprintf(path + n, sizeof(path) - n, "%d", int(::getpid())));
                ++p;
            } else {
                path[n++] = *p;
            }
        }
        path[n] = '\0';
    }
    int fd = ::open(path, O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0644);
    if (fd < 0) {
        return;
    }
    // Records of [u32 edge index][u8 bucket bits], buffered on the stack:
    // the process may be exiting from anywhere.
    char buf[5 * 4096];
    size_t used = 0;
    uint32_t base = 0;
    for (unsigned r = 0; r < coverage_region_count; ++r) {
        auto& region = coverage_regions[r];
        for (auto* c = region.start; c < region.stop; ++c) {
            if (*c) {
                uint32_t index = base + uint32_t(c - region.start);
                std::memcpy(buf + used, &index, 4);
                buf[used + 4] = char(coverage_bucket(*c));
                used += 5;
                if (used == sizeof(buf)) {
                    std::ignore = ::write(fd, buf, used);
                    used = 0;
                }
            }
        }
        base += uint32_t(region.stop - region.start);
    }
    std::ignore = ::write(fd, buf, used);
    ::close(fd);
}

}

extern "C" [[gnu::visibility("default")]]
void __sanitizer_cov_8bit_counters_init(uint8_t* start, uint8_t* stop) {
    // Every instrumented module of the executable registers the same
    // section; shared libraries their own.
    for (unsigned r = 0; r < coverage_region_count; ++r) {
        if (coverage_regions[r].start == start) {
            return;
        }
    }
    if (coverage_region_count < coverage_regions.size() && start < stop) {
        coverage_regions[coverage_region_count++] = {start, stop};
    }
}
