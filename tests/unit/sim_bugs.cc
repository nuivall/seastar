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

// Planted concurrency bugs, each of which only shows up under some
// interleaving.  Used to measure whether --sim-mode deterministic, at its
// chaos levels, explores schedules that normal runs do not: run with
// --bug <name> --rounds N and compare how many rounds hit the bug.
//
//   preempt   a read-modify-write across a co_await that only suspends when
//             the reactor wants to preempt (lost update)
//   smp       a fire-and-forget message to shard 1, followed by a message to
//             shard 1 sent via shard 2, assumed to arrive second
//   io        a write assumed complete because a later write completed
//   wakeup    a condition variable signalled from another shard, assumed to
//             be waited on already (lost wakeup)

#include <seastar/core/app-template.hh>
#include <seastar/core/condition-variable.hh>
#include <seastar/core/coroutine.hh>
#include <seastar/core/file.hh>
#include <seastar/core/reactor.hh>
#include <seastar/core/seastar.hh>
#include <seastar/core/sleep.hh>
#include <seastar/core/smp.hh>
#include <seastar/coroutine/parallel_for_each.hh>
#include <seastar/util/later.hh>

#include <cstring>
#include <iostream>
#include <ranges>

using namespace seastar;
using namespace std::chrono_literals;

namespace {

// --- preempt ------------------------------------------------------------

future<bool> bug_preempt() {
    unsigned x = 0;
    constexpr unsigned fibers = 2, iterations = 2000;
    co_await coroutine::parallel_for_each(std::views::iota(0u, fibers), [&x] (unsigned) -> future<> {
        for (unsigned i = 0; i < iterations; ++i) {
            auto v = x;
            // Ready, so this only suspends if the reactor wants to preempt.
            co_await make_ready_future<>();
            x = v + 1;
        }
    });
    co_return x != fibers * iterations;
}

// --- smp ------------------------------------------------------------------

thread_local bool smp_flag = false;

future<bool> bug_smp() {
    if (this_smp_shard_count() < 3) {
        throw std::runtime_error("--bug smp needs at least 3 shards");
    }
    co_await smp::submit_to(1, [] { smp_flag = false; });
    // Fire and forget: set the flag on shard 1...
    (void)smp::submit_to(1, [] { smp_flag = true; });
    // ...then check it from shard 1, going through shard 2 first.
    bool seen = co_await smp::submit_to(2, [] {
        return smp::submit_to(1, [] { return smp_flag; });
    });
    co_return !seen;
}

// --- io -------------------------------------------------------------------

future<bool> bug_io(file& a, file& b, char* buf) {
    bool a_done = false;
    auto fa = a.dma_write(0, buf, 4096).then([&a_done] (size_t) { a_done = true; });
    // Some unrelated work between the two writes.
    co_await smp::submit_to(1 % this_smp_shard_count(), [] {});
    co_await b.dma_write(0, buf, 4096);
    bool bug = !a_done;
    co_await std::move(fa);
    co_return bug;
}

// --- wakeup ---------------------------------------------------------------

future<> wakeup_waiter(condition_variable& cv, bool& woken) {
    // A little setup work before waiting.
    for (int i = 0; i < 3; ++i) {
        co_await yield();
    }
    co_await cv.wait();
    woken = true;
}

future<bool> bug_wakeup() {
    condition_variable cv;
    bool woken = false;
    auto waiter = wakeup_waiter(cv, woken);
    // The signal comes back from another shard.
    co_await smp::submit_to(1 % this_smp_shard_count(), [] {});
    cv.signal();
    co_await sleep(100ms);
    // If the waiter is still waiting, the wakeup was lost: it would hang
    // forever.  Release it so the round can finish.
    bool lost = !woken;
    cv.broadcast();
    co_await std::move(waiter);
    co_return lost;
}

}

int main(int ac, char** av) {
    app_template app;
    namespace bpo = boost::program_options;
    app.add_options()
        ("bug", bpo::value<std::string>()->required(), "preempt, smp, io or wakeup")
        ("rounds", bpo::value<unsigned>()->default_value(100), "number of rounds");
    return app.run(ac, av, [&app] () -> future<int> {
        auto bug = app.configuration()["bug"].as<std::string>();
        auto rounds = app.configuration()["rounds"].as<unsigned>();
        unsigned hits = 0;
        int first = -1;
        auto a = co_await open_file_dma("sim-bugs-a", open_flags::rw | open_flags::create | open_flags::truncate);
        auto b = co_await open_file_dma("sim-bugs-b", open_flags::rw | open_flags::create | open_flags::truncate);
        auto buf = allocate_aligned_buffer<char>(4096, 4096);
        std::memset(buf.get(), 'x', 4096);
        for (unsigned r = 0; r < rounds; ++r) {
            bool hit;
            if (bug == "preempt") {
                hit = co_await bug_preempt();
            } else if (bug == "smp") {
                hit = co_await bug_smp();
            } else if (bug == "io") {
                hit = co_await bug_io(a, b, buf.get());
            } else if (bug == "wakeup") {
                hit = co_await bug_wakeup();
            } else {
                throw std::invalid_argument("unknown --bug " + bug);
            }
            if (hit) {
                ++hits;
                if (first < 0) {
                    first = r;
                }
            }
        }
        co_await a.close();
        co_await b.close();
        co_await remove_file("sim-bugs-a");
        co_await remove_file("sim-bugs-b");
        std::cout << fmt::format("bug {}: hit in {} of {} rounds, first in round {}\n", bug, hits, rounds, first);
        co_return hits ? 1 : 0;
    });
}
