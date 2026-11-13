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

#pragma once

#include <chrono>
#include <cstdint>
#include <string>
#include <string_view>
#include <vector>

/// \file
/// Seeded decision source for exploratory testing.
///
/// Every nondeterministic choice the runtime makes for testing purposes
/// (task order, preemption points, cross-shard and I/O delivery, timer
/// jitter, fault injection) is taken from a per-shard decision source.
/// The decisions follow from a seed.  A run is reproduced by a repro file
/// (see load_repro()), which holds the seed and parameters of the run, the
/// build it ran on, the decision count and hash each shard ended with, and
/// optionally overrides of single decisions (used by fuzzers).  Replaying
/// it checks the build and the final hashes, so a repro that does not
/// reproduce fails loudly.

namespace seastar::sim {

enum class mode : uint8_t {
    off,           ///< production; no decisions are taken
    /// The process runs on virtual time, storage I/O and blocking
    /// syscalls complete synchronously, shards run one at a time, and
    /// every choice -- including the chaos perturbations, see
    /// config::chaos -- is a decision, so a run is reproducible from its
    /// seed (and overrides).
    deterministic,
};

/// Independent decision streams.  Each stream has its own generator, so
/// adding draws to one stream does not shift the others.
enum class stream : uint8_t {
    tasks,      ///< position of a newly queued task
    preempt,    ///< preempt after the current task
    smp,        ///< deliver cross-shard messages on this poll
    io,         ///< reap I/O completions on this poll
    timers,     ///< extra delay of an armed timer
    fault,      ///< whether a fault point fires
    user,       ///< application-level randomness
    schedule,   ///< deterministic mode: which shard runs next
    net,        ///< sim network: delivery latency
    count_,
};

struct config {
    sim::mode mode = mode::off;
    uint64_t seed = 0;
    /// Chaos level, in [0, 1]: scales the probabilities of the
    /// perturbations (task order, preemption, delayed cross-shard and I/O
    /// delivery, timer jitter).  0 still runs deterministically, with the
    /// least perturbation.
    double chaos = 0.5;
    /// Probability that a fault point fires, in [0, 1].
    double fault_probability = 0;
    /// Upper bound of the delay added to an armed timer.
    std::chrono::microseconds max_timer_jitter{20000};
    /// If not empty, every decision is logged to <decision_log>.<shard>, as
    /// (stream: uint8, value: uint64) records; for debugging and fuzzers.
    std::string decision_log;
    /// If not empty, a repro file of the run is written here on exit.
    std::string repro_out;
    /// The n-th decision of a stream on a shard takes this value instead
    /// of the generated one.
    struct decision_override {
        unsigned shard;
        stream s;
        uint64_t index;
        uint64_t value;
    };
    std::vector<decision_override> overrides;
    /// Per-shard decision count and hash the run must end with (from a
    /// repro file); a mismatch is a fatal error.
    struct expectation {
        unsigned shard;
        uint64_t decisions;
        uint64_t hash;
    };
    std::vector<expectation> expectations;
    /// Deterministic mode: virtual time spent by each clock read on a
    /// shard, so that time always moves forward.
    std::chrono::nanoseconds clock_read_cost{100};
    /// Deterministic mode: virtual wall-clock time when the run starts,
    /// in nanoseconds since the Unix epoch.
    int64_t start_time_ns = int64_t(1767225600) * 1000000000; // 2026-01-01
    /// Deterministic mode: upper bound of the virtual latency of a storage
    /// I/O.
    std::chrono::microseconds max_io_latency{2000};
    /// Deterministic mode across processes: path of the file holding the
    /// state shared by the nodes of a simulated cluster (virtual clock,
    /// pacer, network), created zero-filled by the conductor.  Empty for a
    /// single process.
    std::string cluster;
    /// This process's node number in the cluster, and the number of nodes.
    unsigned node = 0;
    unsigned nodes = 1;
    /// This node's address in the simulated network, which wildcard
    /// listeners on it match and connections from it come from.  Default:
    /// 127.0.0.<node + 1>.
    std::string address;
};

namespace internal {
extern mode current_mode;
}

/// Configures the decision source; must be called before reactors start.
void configure(config cfg);

/// Reads a repro file into a deterministic-mode configuration.  Throws if
/// the file is malformed or was written by a different build.  Format, one
/// item per line:
///
///     build-id <hex>             of each loaded object, in load order
///     seed <n>
///     node <n>
///     nodes <n>
///     address <ip>               only if given
///     chaos <x>
///     fault-probability <x>
///     max-timer-jitter-us <n>
///     max-io-latency-us <n>
///     clock-read-cost-ns <n>
///     override <shard> <stream> <index> <value>
///     expect <shard> <decisions> <hash>
config load_repro(const std::string& path);
const config& get_config() noexcept;

inline bool active() noexcept {
    return internal::current_mode != mode::off;
}

inline bool deterministic() noexcept {
    return internal::current_mode == mode::deterministic;
}

/// Returns a value in [0, n).  n must be positive.
uint64_t decide(stream s, uint64_t n) noexcept;

/// Returns true with the given probability.
bool chance(stream s, double probability) noexcept;

/// Returns a raw 64-bit value from the stream.
uint64_t next(stream s) noexcept;

/// Decides whether the named fault point fires now.  Always false unless
/// the source is active and the fault probability is positive.
bool fault(std::string_view name) noexcept;

// Choice points used by the reactor.
bool should_shuffle() noexcept;
bool should_skip_smp_poll() noexcept;
bool should_skip_io_poll() noexcept;
std::chrono::nanoseconds timer_jitter() noexcept;

/// Number of decisions taken and a hash of them on this shard; equal
/// summaries for equal seeds are a cheap determinism check.
struct summary {
    uint64_t decisions = 0;
    uint64_t hash = 0;
};
summary local_summary() noexcept;

/// Logs the summary of this shard, checks it against the expectation of
/// a repro file and appends it to the repro file being written.
void finish_shard() noexcept;

/// Deterministic mode: virtual monotonic time in nanoseconds.
int64_t virtual_now() noexcept;

/// Deterministic mode: virtual storage I/O latency of the next request.
std::chrono::nanoseconds io_latency() noexcept;

namespace internal {

/// Deterministic mode: moves virtual time forward to `t`.
void advance_virtual_time(int64_t t) noexcept;

/// Deterministic mode: this shard's slot in the simulation (node * shards
/// + shard).
unsigned my_slot() noexcept;

/// Deterministic mode: memory for the simulated network, shared by all
/// the nodes of a cluster (or private to the process).  Zero-filled at
/// first; whoever uses it initializes it while holding the turn.
std::pair<void*, size_t> net_area() noexcept;

/// Deterministic mode: the virtual time at which something the shard
/// waits for in the simulated network becomes ready (e.g. data in flight
/// to it), or pacer::no_deadline; the sim backend parks the shard until
/// at most then.
int64_t& net_deadline() noexcept;

/// Starts the countdown of preemption checks after which need_preempt()
/// reports preemption on this shard (see seastar::internal::
/// sim_preempt_countdown()); called whenever the reactor resets the
/// preemption monitor.  No-op unless the decision source is active.
void start_preempt_countdown() noexcept;

/// Deterministic mode: lets one shard run at a time.
///
/// Each shard holds the turn while it runs one iteration of its event loop
/// and then yields it; the next shard is picked by decision.  When a shard
/// has nothing to do it parks with the time of its next timer; once every
/// shard is parked, virtual time jumps to the earliest of those times.
class pacer {
public:
    static constexpr int64_t no_deadline = INT64_MAX;
    /// Called by each shard before it starts its event loop.
    static void start(unsigned shard) noexcept;
    /// Ends the turn of a shard that did some work and waits for the next
    /// one.
    static void yield(unsigned shard) noexcept;
    /// Ends the turn of a shard that has nothing to do until `deadline`
    /// (virtual time), and waits until it is woken by another shard or
    /// the deadline passes.  Returns false without waiting if no shard can
    /// run in virtual time: the caller must then wait for a real event and
    /// call resume().
    static bool park(unsigned shard, int64_t deadline) noexcept;
    /// Takes the turn back after a real wait (see park()).
    static void resume(unsigned shard) noexcept;
    /// Wakes a parked shard of this process, e.g. after sending it a
    /// message.
    static void wake(unsigned shard) noexcept;
    /// Wakes a parked slot (node * shards + shard) of the cluster, or, if
    /// `at` is in the virtual future, makes sure it wakes by then.
    static void wake_slot(unsigned slot, int64_t at) noexcept;
    /// Called by each shard when its event loop ends.
    static void stop(unsigned shard) noexcept;
};

/// Deterministic mode: runs the startup (and parts of the shutdown) of the
/// shards one at a time, in shard order.  Startup is split into phases by
/// barriers; each shard enters a phase in turn and leaves it when it arrives
/// at the barrier.  The last startup phase ends in pacer::start().  No-ops
/// in other modes.
class startup_sequencer {
public:
    static void init(unsigned shards) noexcept;
    static void enter(unsigned shard) noexcept;
    static void leave(unsigned shard) noexcept;
};

}

}
