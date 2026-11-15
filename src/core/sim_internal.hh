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

// Internals of seastar::sim (see seastar/core/sim.hh): configuration,
// repro files, the reactor's choice points, the pacer and the simulated
// network's state.  Private to seastar, so that changing them does not
// rebuild applications.

#include <seastar/core/sim.hh>

#include <array>
#include <chrono>
#include <cstdint>
#include <string>
#include <utility>
#include <vector>

namespace seastar::sim {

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
    /// If not empty, every decision is logged to <decision_log>.<shard>
    /// (.<incarnation> after restarts in a simulated cluster), as
    /// (stream: u8, value: u64, number in the whole simulation: u64,
    /// virtual time: i64, the shard's free memory: u64) records; for
    /// debugging and fuzzers.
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
    /// Deterministic mode: virtual CPU time charged for running a task, so
    /// that a shard busy-looping without reading the clock (e.g. retrying
    /// an operation that fails at once) still moves time forward.
    std::chrono::nanoseconds task_cost{1000};
    /// Deterministic mode: virtual CPU time charged per preemption check
    /// (need_preempt()) and per exception thrown, so that a loop that runs
    /// inside one task -- e.g. one retrying an operation that fails at once
    /// with an exception -- costs time as it would on a real CPU, and the
    /// timers that end it come due.
    std::chrono::nanoseconds preempt_check_cost{10};
    std::chrono::nanoseconds throw_cost{2000};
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
    /// When this node exits, the other nodes of the cluster stop too, each
    /// at its next turn (see pacer::stop()).  Set by configure() from the
    /// SEASTAR_SIM_ENDS_CLUSTER environment variable, which the conductor
    /// gives the node whose end is the end of the run.
    bool ends_cluster = false;
};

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
///     task-cost-ns <n>
///     override <shard> <stream> <index> <value>
///     expect <shard> <decisions> <hash>
config load_repro(const std::string& path);
const config& get_config() noexcept;

// Choice points used by the reactor.
bool should_shuffle() noexcept;
bool should_skip_smp_poll() noexcept;
bool should_skip_io_poll() noexcept;
std::chrono::nanoseconds timer_jitter() noexcept;

/// Chaos mode: how long the reactor should block now, to imitate a CPU
/// starved for a while (a noisy neighbour, a loaded CI host); zero mostly.
/// Called once per reactor loop iteration: a countdown of iterations,
/// decided, picks the iteration that stalls.
std::chrono::nanoseconds chaos_stall() noexcept;
/// Chaos mode: delay of the data a socket just received (real network):
/// zero mostly; in a decided run of receives (a slow window), up to
/// seconds each.
std::chrono::nanoseconds net_delay() noexcept;

/// Number of decisions taken and a hash of them on this shard; equal
/// summaries for equal seeds are a cheap determinism check.
struct summary {
    uint64_t decisions = 0;
    uint64_t hash = 0;
    // Decisions of each stream, for tools that override one (e.g. the
    // explorer, mutating a run).
    std::array<uint64_t, 16> drawn{};
};
summary local_summary() noexcept;

/// Logs the summary of this shard, checks it against the expectation of
/// a repro file and appends it to the repro file being written.
void finish_shard() noexcept;

/// Deterministic mode: virtual storage I/O latency of the next request.
std::chrono::nanoseconds io_latency() noexcept;

/// Deterministic mode: whether the fault plan fails the next storage I/O
/// (disk_error, disk_full): the errno to fail it with, or 0.
int storage_fault(bool write) noexcept;

namespace internal {

/// Deterministic mode: this node's wall clock offset, per the fault plan
/// (clock_skew_ms).
int64_t clock_skew_ns() noexcept;

/// Deterministic mode: moves virtual time forward to `t`.
void advance_virtual_time(int64_t t) noexcept;

/// Deterministic mode: sets the file's modification time to the virtual
/// wall-clock time.  The kernel stamps writes with the real time, and
/// programs read it back (e.g. as the age of a file after a restart), so
/// every change of a file's contents or size by seastar calls this.
void stamp_virtual_mtime(int fd) noexcept;

/// Deterministic mode: charges config::throw_cost of virtual time for an
/// exception thrown.
void account_throw() noexcept;

/// Deterministic mode: charges config::task_cost of virtual time for a task
/// that ran.
void account_task() noexcept;

/// Simulated cluster faults (the nemesis, see sim.cc): whether traffic
/// between two nodes is cut off by a partition, when the partition heals,
/// and whether a connection reset is pending (if so, `choice` decides
/// which connection).  Only for the slot holding the turn.
bool link_blocked(unsigned node_a, unsigned node_b) noexcept;

/// Set by the simulated network: forgets a crashed node's listeners and
/// resets its connections.  Called with the pacer state locked, by the
/// crashing node's slot holding the turn; must not call into the pacer.
extern void (*on_node_crash)(unsigned node) noexcept;
int64_t partition_heal_time() noexcept;
bool take_connection_reset(uint64_t& choice) noexcept;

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
