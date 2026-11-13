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

/// \file
/// Seeded decision source for exploratory testing.
///
/// Every nondeterministic choice the runtime makes for testing purposes
/// (task order, preemption points, cross-shard and I/O delivery, timer
/// jitter, fault injection) is taken from a per-shard decision source.
/// The source is driven by a seed, can record its decisions to a tape and
/// replay them, so a failing run can be reproduced.

namespace seastar::sim {

enum class mode : uint8_t {
    off,           ///< production; no decisions are taken
    chaos,         ///< decisions perturb a normal, real-time run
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
    count_,
};

struct config {
    sim::mode mode = mode::off;
    uint64_t seed = 0;
    /// Scales all perturbation probabilities, in [0, 1].
    double intensity = 0.5;
    /// Probability that a fault point fires, in [0, 1].
    double fault_probability = 0;
    /// Upper bound of the delay added to an armed timer.
    std::chrono::microseconds max_timer_jitter{20000};
    /// If not empty, decisions are recorded to <tape_out>.<shard>.
    std::string tape_out;
    /// If not empty, decisions are replayed from <tape_in>.<shard>.
    std::string tape_in;
};

namespace internal {
extern mode current_mode;
}

/// Configures the decision source; must be called before reactors start.
void configure(config cfg);
const config& get_config() noexcept;

inline bool active() noexcept {
    return internal::current_mode != mode::off;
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
bool should_preempt() noexcept;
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

/// Flushes the tape and logs the summary of this shard.
void finish_shard() noexcept;

}
