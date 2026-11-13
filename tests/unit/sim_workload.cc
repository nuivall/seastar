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

// A workload whose observable behaviour depends on everything the
// deterministic mode of seastar::sim controls: task interleaving, timers,
// cross-shard messages, syscall-thread work and storage I/O, and the clock.
// It prints a digest of the events in the order each shard saw them,
// including the time at which they happened.  Two runs with
// --sim-mode=deterministic and the same --sim-seed must print the same
// digest; other modes are expected to differ.

#include <seastar/core/app-template.hh>
#include <seastar/core/coroutine.hh>
#include <seastar/core/file.hh>
#include <seastar/core/reactor.hh>
#include <seastar/core/seastar.hh>
#include <seastar/core/sim.hh>
#include <seastar/core/sleep.hh>
#include <seastar/core/smp.hh>
#include <seastar/core/timer.hh>
#include <seastar/coroutine/parallel_for_each.hh>
#include <seastar/util/later.hh>

#include <chrono>
#include <cstring>
#include <iostream>
#include <random>
#include <ranges>

using namespace seastar;
using namespace std::chrono_literals;

namespace {

struct digest {
    uint64_t h = 0xcbf29ce484222325ULL;
    uint64_t events = 0;
    void add(uint64_t v) {
        for (int i = 0; i < 8; ++i) {
            h ^= (v >> (8 * i)) & 0xff;
            h *= 0x100000001b3ULL;
        }
    }
    void event(uint64_t fiber, uint64_t op, uint64_t value) {
        add(fiber);
        add(op);
        add(value);
        add(std::chrono::steady_clock::now().time_since_epoch().count());
        ++events;
    }
};

thread_local digest local_digest;
thread_local uint64_t received = 0;

future<> fiber(unsigned id, unsigned iterations) {
    std::mt19937_64 rng(sim::next(sim::stream::user));
    auto name = fmt::format("sim-workload-{}-{}", this_shard_id(), id);
    auto f = co_await open_file_dma(name, open_flags::rw | open_flags::create | open_flags::truncate);
    auto buf = allocate_aligned_buffer<char>(4096, 4096);
    for (unsigned i = 0; i < iterations; ++i) {
        switch (rng() % 6) {
        case 0: {
            auto d = std::chrono::microseconds(rng() % 2000);
            co_await sleep(d);
            local_digest.event(id, 0, d.count());
            break;
        }
        case 1:
            co_await yield();
            local_digest.event(id, 1, 0);
            break;
        case 2: {
            auto to = rng() % this_smp_shard_count();
            auto r = co_await smp::submit_to(to, [] { return ++received; });
            local_digest.event(id, 2, to * 1000000 + r);
            break;
        }
        case 3: {
            std::memset(buf.get(), int('a' + i % 26), 4096);
            auto pos = (rng() % 16) * 4096;
            co_await f.dma_write(pos, buf.get(), 4096);
            auto rd = co_await f.dma_read<char>(pos, 4096);
            local_digest.event(id, 3, pos + (rd[0] == buf[0]));
            break;
        }
        case 4: {
            // Runs on the syscall thread outside deterministic mode.
            auto s = co_await file_stat(name);
            local_digest.event(id, 4, s.size);
            break;
        }
        case 5: {
            promise<> p;
            timer<> t([&p] { p.set_value(); });
            auto d = std::chrono::microseconds(rng() % 500);
            t.arm(d);
            co_await p.get_future();
            local_digest.event(id, 5, d.count());
            break;
        }
        }
    }
    co_await f.close();
    co_await remove_file(name);
}

}

int main(int ac, char** av) {
    app_template app;
    namespace bpo = boost::program_options;
    app.add_options()
        ("fibers", bpo::value<unsigned>()->default_value(8), "fibers per shard")
        ("iterations", bpo::value<unsigned>()->default_value(200), "operations per fiber");
    return app.run(ac, av, [&app] () -> future<> {
        auto fibers = app.configuration()["fibers"].as<unsigned>();
        auto iterations = app.configuration()["iterations"].as<unsigned>();
        co_await smp::invoke_on_all([fibers, iterations] () -> future<> {
            co_await coroutine::parallel_for_each(std::views::iota(0u, fibers), [iterations] (unsigned id) {
                return fiber(id, iterations);
            });
        });
        digest total;
        for (unsigned s = 0; s < this_smp_shard_count(); ++s) {
            auto [h, n] = co_await smp::submit_to(s, [] { return std::make_pair(local_digest.h, local_digest.events); });
            total.add(h);
            total.events += n;
        }
        std::cout << fmt::format("workload digest: {:016x} events={}\n", total.h, total.events);
    });
}
