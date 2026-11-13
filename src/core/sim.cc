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
#include <seastar/core/smp.hh>
#include <seastar/util/log.hh>

#include <algorithm>
#include <array>
#include <atomic>
#include <condition_variable>
#include <cstdio>
#include <fstream>
#include <map>
#include <memory>
#include <mutex>
#include <sstream>
#include <vector>

#include <dlfcn.h>
#include <elf.h>
#include <link.h>
#include <sys/time.h>
#include <time.h>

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

const char* stream_names[] = {"tasks", "preempt", "smp", "io", "timers", "fault", "user", "schedule"};
static_assert(std::size(stream_names) == stream_count);

class shard_source {
    std::vector<generator> _gens;
    std::array<uint64_t, stream_count> _drawn{};
    // (stream, index) -> value
    std::map<std::pair<uint8_t, uint64_t>, uint64_t> _overrides;
    summary _summary;
    std::FILE* _log = nullptr;

public:
    explicit shard_source(unsigned shard) {
        uint64_t base = global_config.seed;
        for (size_t i = 0; i < stream_count; ++i) {
            uint64_t x = base ^ (uint64_t(shard) << 32) ^ (uint64_t(i) << 56);
            _gens.emplace_back(splitmix64(x));
        }
        for (auto& o : global_config.overrides) {
            if (o.shard == shard) {
                _overrides[{uint8_t(o.s), o.index}] = o.value;
            }
        }
        if (!global_config.decision_log.empty()) {
            auto name = global_config.decision_log + "." + std::to_string(shard);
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
        // Always draw, so an override changes only its own decision.
        uint64_t v = _gens[size_t(s)]();
        auto index = _drawn[size_t(s)]++;
        if (!_overrides.empty()) {
            if (auto it = _overrides.find({uint8_t(s), index}); it != _overrides.end()) {
                v = it->second;
            }
        }
        if (_log) {
            uint8_t st = uint8_t(s);
            std::fwrite(&st, 1, 1, _log);
            std::fwrite(&v, 8, 1, _log);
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
    std::fprintf(f, "chaos %a\n", global_config.chaos);
    std::fprintf(f, "fault-probability %a\n", global_config.fault_probability);
    std::fprintf(f, "max-timer-jitter-us %ld\n", long(global_config.max_timer_jitter.count()));
    std::fprintf(f, "max-io-latency-us %ld\n", long(global_config.max_io_latency.count()));
    std::fprintf(f, "clock-read-cost-ns %ld\n", long(global_config.clock_read_cost.count()));
    for (auto& o : global_config.overrides) {
        std::fprintf(f, "override %u %s %lu %016lx\n", o.shard, stream_names[size_t(o.s)], o.index, o.value);
    }
    std::fclose(f);
}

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
    if (!have_build || !have_seed) {
        throw std::invalid_argument(fmt::format("{}: missing build-id or seed", path));
    }
    return cfg;
}

void configure(config cfg) {
    global_config = std::move(cfg);
    internal::current_mode = global_config.mode;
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

int64_t decide_preempt_countdown() noexcept {
    // Log-uniform, from 1 up to 2^16 preemption checks at chaos 0 and up to
    // 2^5 at chaos 1: short quotas explore interleavings inside tight
    // loops, long ones let work make progress.
    unsigned max_bits = 17 - unsigned(11 * std::clamp(global_config.chaos, 0.0, 1.0));
    unsigned bits = decide(stream::preempt, max_bits);
    return int64_t(1) + int64_t(decide(stream::preempt, uint64_t(1) << bits));
}

}

std::chrono::nanoseconds io_latency() noexcept {
    auto max_ns = std::chrono::duration_cast<std::chrono::nanoseconds>(global_config.max_io_latency).count();
    if (max_ns <= 0) {
        return {};
    }
    return std::chrono::nanoseconds(decide(stream::io, uint64_t(max_ns) + 1));
}

summary local_summary() noexcept {
    if (!local_source) {
        return {};
    }
    return local_source->get_summary();
}

void finish_shard() noexcept {
    if (!active()) {
        return;
    }
    auto s = local_source ? local_source->get_summary() : summary{};
    unsigned shard = this_shard_id();
    sim_logger.info("shard summary: decisions={} hash={:016x}", s.decisions, s.hash);
    if (local_source) {
        local_source->finish();
    }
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
            std::fclose(f);
        }
    }
}

// ---- Virtual time ----------------------------------------------------------

namespace {

// Starts well after any plausible real CLOCK_MONOTONIC value, so switching
// to virtual time never moves the monotonic clocks backwards.
constexpr int64_t virtual_epoch = int64_t(1) << 56;
std::atomic<int64_t> virtual_ns{virtual_epoch};

// Only reactor threads advance virtual time; other threads (syscall
// threads, alien threads) read it without advancing it, so they cannot
// make the reactors' view of time depend on thread scheduling.
bool advances_time() noexcept {
    return local_engine != nullptr;
}

int64_t read_virtual_time() noexcept {
    if (advances_time()) {
        return virtual_ns.fetch_add(global_config.clock_read_cost.count(), std::memory_order_relaxed)
                + global_config.clock_read_cost.count();
    }
    return virtual_ns.load(std::memory_order_relaxed);
}

}

int64_t virtual_now() noexcept {
    return virtual_ns.load(std::memory_order_relaxed);
}

void internal::advance_virtual_time(int64_t t) noexcept {
    int64_t cur = virtual_ns.load(std::memory_order_relaxed);
    while (cur < t && !virtual_ns.compare_exchange_weak(cur, t, std::memory_order_relaxed)) {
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

int64_t virtual_clock_ns(clockid_t clk) noexcept {
    int64_t mono = seastar::sim::read_virtual_time();
    switch (clk) {
    case CLOCK_REALTIME:
    case CLOCK_REALTIME_COARSE:
    case CLOCK_TAI:
        return seastar::sim::global_config.start_time_ns + (mono - seastar::sim::virtual_epoch);
    default:
        return mono;
    }
}

}

extern "C" {

[[gnu::visibility("default")]]
int clock_gettime(clockid_t clk, struct timespec* ts) {
    if (seastar::sim::deterministic() && virtualized(clk)) [[unlikely]] {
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

#endif

namespace seastar::sim::internal {

// ---- Pacer -----------------------------------------------------------------

namespace {

struct pacer_state {
    std::mutex mtx;
    std::condition_variable cv;
    // Shards that started and did not stop yet.
    std::vector<bool> running;
    // Parked shards and their deadlines.
    std::vector<int64_t> parked;
    // Shards woken while parked; they leave park() on their next turn.
    std::vector<bool> woken;
    unsigned turn = unsigned(-1);
    unsigned started = 0;
    unsigned expected = 0;
};

pacer_state& state() noexcept {
    static pacer_state st;
    return st;
}

// Picks the next shard to run.  Runnable shards are those running and not
// parked (or parked but woken).  If none is runnable, time jumps to the
// earliest deadline and the shards parked until then become runnable.
// Must be called with st.mtx held.
void pick_next(pacer_state& st) noexcept {
    auto n = unsigned(st.running.size());
    auto runnable = [&] (unsigned s) {
        return st.running[s] && (st.parked[s] < 0 || st.woken[s]);
    };
    // Virtual time also moves while shards run (each clock read costs a
    // little), so parked shards whose deadline passed become runnable.
    auto now = virtual_ns.load(std::memory_order_relaxed);
    for (unsigned s = 0; s < n; ++s) {
        if (st.running[s] && st.parked[s] >= 0 && st.parked[s] <= now) {
            st.woken[s] = true;
        }
    }
    unsigned count = 0;
    for (unsigned s = 0; s < n; ++s) {
        count += runnable(s);
    }
    if (count == 0) {
        int64_t earliest = pacer::no_deadline;
        for (unsigned s = 0; s < n; ++s) {
            if (st.running[s] && st.parked[s] >= 0) {
                earliest = std::min(earliest, st.parked[s]);
            }
        }
        if (earliest == pacer::no_deadline) {
            // Every shard waits for something outside the simulation (the
            // network, a signal); let them all wait for real.
            st.turn = unsigned(-1);
            st.cv.notify_all();
            return;
        }
        advance_virtual_time(earliest);
        now = virtual_ns.load(std::memory_order_relaxed);
        for (unsigned s = 0; s < n; ++s) {
            if (st.running[s] && st.parked[s] >= 0 && st.parked[s] <= now) {
                st.woken[s] = true;
                ++count;
            }
        }
    }
    // Decided by the shard holding the turn, so the pick is on its tape.
    auto k = unsigned(decide(stream::schedule, count));
    for (unsigned s = 0; s < n; ++s) {
        if (runnable(s) && k-- == 0) {
            st.turn = s;
            break;
        }
    }
    if (sim_logger.is_enabled(log_level::trace)) {
        std::string parked;
        for (unsigned s = 0; s < n; ++s) {
            parked += fmt::format(" {}:{}{}", s, st.parked[s], st.woken[s] ? "w" : "");
        }
        sim_logger.trace("pacer: now={} turn={} parked:{}", now, st.turn, parked);
    }
    st.cv.notify_all();
}

void wait_turn(pacer_state& st, std::unique_lock<std::mutex>& lk, unsigned shard) noexcept {
    st.cv.wait(lk, [&] {
        // turn == -1: nobody is runnable; everyone waits for real events and
        // a wake() picks the next turn.
        return st.turn == shard;
    });
}

}

namespace {

struct sequencer_state {
    std::mutex mtx;
    std::condition_variable cv;
    unsigned shards = 1;
    unsigned next = 0;
};

sequencer_state& sequencer() noexcept {
    static sequencer_state st;
    return st;
}

}

void startup_sequencer::init(unsigned shards) noexcept {
    if (!deterministic()) {
        return;
    }
    auto& st = sequencer();
    std::unique_lock lk(st.mtx);
    st.shards = shards;
    st.next = 0;
}

void startup_sequencer::enter(unsigned shard) noexcept {
    if (!deterministic()) {
        return;
    }
    auto& st = sequencer();
    std::unique_lock lk(st.mtx);
    st.cv.wait(lk, [&] { return st.next == shard; });
}

void startup_sequencer::leave(unsigned shard) noexcept {
    if (!deterministic()) {
        return;
    }
    auto& st = sequencer();
    std::unique_lock lk(st.mtx);
    st.next = (shard + 1) % st.shards;
    st.cv.notify_all();
}

void pacer::start(unsigned shard) noexcept {
    startup_sequencer::leave(shard);
    auto& st = state();
    std::unique_lock lk(st.mtx);
    if (st.running.empty()) {
        st.expected = this_smp_shard_count();
        st.running.assign(st.expected, false);
        st.parked.assign(st.expected, -1);
        st.woken.assign(st.expected, false);
    }
    st.running[shard] = true;
    if (++st.started == st.expected) {
        pick_next(st);
    }
    wait_turn(st, lk, shard);
}

void pacer::yield(unsigned shard) noexcept {
    auto& st = state();
    std::unique_lock lk(st.mtx);
    pick_next(st);
    wait_turn(st, lk, shard);
}

bool pacer::park(unsigned shard, int64_t deadline) noexcept {
    auto& st = state();
    std::unique_lock lk(st.mtx);
    st.parked[shard] = deadline;
    st.woken[shard] = false;
    pick_next(st);
    if (st.turn == unsigned(-1)) {
        // Nothing can happen in virtual time: every shard waits for an
        // event from outside the simulation.  The caller waits for it for
        // real and then calls resume().
        return false;
    }
    wait_turn(st, lk, shard);
    st.parked[shard] = -1;
    st.woken[shard] = false;
    return true;
}

void pacer::resume(unsigned shard) noexcept {
    auto& st = state();
    std::unique_lock lk(st.mtx);
    st.parked[shard] = -1;
    st.woken[shard] = false;
    if (st.turn == unsigned(-1)) {
        // The first shard woken from outside takes the turn; which one that
        // is depends on real timing, so the run stops being reproducible.
        st.turn = shard;
        return;
    }
    wait_turn(st, lk, shard);
}

void pacer::wake(unsigned shard) noexcept {
    auto& st = state();
    std::unique_lock lk(st.mtx);
    if (shard < st.parked.size() && st.parked[shard] >= 0) {
        st.woken[shard] = true;
    }
    sim_logger.trace("pacer: wake {} (parked {})", shard, shard < st.parked.size() ? st.parked[shard] : -2);
    if (st.turn == unsigned(-1) && st.started == st.expected) {
        pick_next(st);
    }
}

void pacer::stop(unsigned shard) noexcept {
    auto& st = state();
    std::unique_lock lk(st.mtx);
    st.running[shard] = false;
    st.parked[shard] = -1;
    if (st.turn == shard) {
        pick_next(st);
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
        seastar::internal::sim_preempt_countdown() = decide_preempt_countdown();
    }
#endif
}
