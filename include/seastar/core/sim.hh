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
/// (--sim-repro-out / --sim-repro), which holds the seed and parameters of
/// the run, the build it ran on, the decision count and hash each shard
/// ended with, and optionally overrides of single decisions (used by
/// fuzzers).  Replaying it checks the build and the final hashes, so a
/// repro that does not reproduce fails loudly.
///
/// This header is the part applications use; the rest is internal to
/// seastar (src/core/sim_internal.hh).

namespace seastar::sim {

enum class mode : uint8_t {
    off,           ///< production; no decisions are taken
    /// The process runs on virtual time, storage I/O and blocking
    /// syscalls complete synchronously, shards run one at a time, and
    /// every choice -- including the chaos perturbations, see
    /// --sim-chaos -- is a decision, so a run is reproducible from its
    /// seed (and overrides).
    deterministic,
    /// Real time, real I/O, real network and threads, but the chaos
    /// perturbations (task order, extra preemptions, cross-shard and I/O
    /// delivery, timer jitter, fault points) are decisions from the seed:
    /// for programs that talk to the outside world, e.g. nodes driven by
    /// a test over TCP.  Runs are not reproducible, but the seed is
    /// recorded, so a failure can be retried under the same perturbations.
    chaos,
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
    nemesis,    ///< simulated cluster: which faults to inject, and when
    count_,
};

namespace internal {
extern mode current_mode;
}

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

/// Decides whether the named fault point fires now, with the chance the
/// fault plan (the nemesis configuration, "faults=") gives it, or else
/// --sim-fault-probability; never before the plan's start time.  Always
/// false unless the source is active.  Each firing is logged.
bool fault(std::string_view name) noexcept;

/// The names of the fault points in the fault plan, for the application to
/// arm at startup.
std::vector<std::string> fault_points();

/// Deterministic mode: virtual monotonic time in nanoseconds.
int64_t virtual_now() noexcept;

}
