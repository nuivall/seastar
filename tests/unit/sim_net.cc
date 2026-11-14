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

// An echo server and its clients over the "sim" network stack, in one
// process (--role both) or as two nodes of a simulated cluster (--role
// server / client, run by scripts/determinism/conductor.py).  The client
// prints a digest of what it received and when; equal seeds must give
// equal digests.

#include <seastar/core/app-template.hh>
#include <seastar/core/coroutine.hh>
#include <seastar/core/reactor.hh>
#include <seastar/core/seastar.hh>
#include <seastar/core/sharded.hh>
#include <seastar/core/sim.hh>
#include <seastar/core/sleep.hh>
#include <seastar/core/smp.hh>
#include <seastar/coroutine/parallel_for_each.hh>
#include <seastar/net/api.hh>
#include <seastar/net/inet_address.hh>

#include <iostream>
#include <random>
#include <ranges>

using namespace seastar;

namespace {

uint64_t mix(uint64_t h, uint64_t v) {
    h ^= v + 0x9e3779b97f4a7c15ULL + (h << 6) + (h >> 2);
    return h;
}

// Set on shard 0 when a client asks the server to quit.
thread_local promise<> quit;

class echo_server {
    std::optional<server_socket> _listener;
    future<> _done = make_ready_future<>();
    bool _stopped = false;
    socket_address _addr;

    future<> serve(connected_socket s) {
        auto in = s.input();
        auto out = s.output();
        while (true) {
            auto buf = co_await in.read();
            if (buf.empty()) {
                break;
            }
            if (std::string_view(buf.get(), buf.size()) == "QUIT") {
                co_await smp::submit_to(0, [] { quit.set_value(); });
                break;
            }
            co_await out.write(std::move(buf));
            co_await out.flush();
        }
        co_await out.close();
    }
public:
    explicit echo_server(socket_address addr) : _addr(addr) {}
    future<> start() {
        listen_options lo;
        lo.reuse_address = true;
        _listener = seastar::listen(_addr, lo);
        _done = [this] () -> future<> {
            while (!_stopped) {
                accept_result ar;
                try {
                    ar = co_await _listener->accept();
                } catch (...) {
                    break;
                }
                (void)serve(std::move(ar.connection)).handle_exception([] (auto) {});
            }
        }();
        return make_ready_future<>();
    }
    future<> stop() {
        _stopped = true;
        _listener->abort_accept();
        return std::move(_done);
    }
};

// The server may not listen yet (it is another node): retry.
future<connected_socket> connect_retry(socket_address server) {
    for (int i = 0;; ++i) {
        try {
            co_return co_await seastar::connect(server);
        } catch (std::system_error& e) {
            if ((e.code().value() != ECONNREFUSED && e.code().value() != ETIMEDOUT) || i == 1000) {
                throw;
            }
        }
        co_await seastar::sleep(std::chrono::milliseconds(10));
    }
}

future<uint64_t> client(socket_address server, unsigned connections, unsigned messages) {
    uint64_t digest = 0;
    co_await coroutine::parallel_for_each(std::views::iota(0u, connections), [&] (unsigned c) -> future<> {
        std::mt19937_64 rng(sim::active() ? sim::next(sim::stream::user) : c);
        std::optional<connected_socket> s;
        std::optional<input_stream<char>> in;
        std::optional<output_stream<char>> out;
        for (unsigned m = 0; m < messages; ++m) {
            auto size = 1 + rng() % 40000;
            sstring msg(sstring::initialized_later(), size);
            for (auto& ch : msg) {
                ch = 'a' + (c + m) % 26;
            }
            // Survive server crashes and connection resets: reconnect and
            // send the message again.
            for (int attempt = 0;; ++attempt) {
                bool failed = false;
                try {
                    if (!s) {
                        s = co_await connect_retry(server);
                        in = s->input();
                        out = s->output();
                    }
                    co_await out->write(msg);
                    co_await out->flush();
                    size_t got = 0;
                    while (got < size) {
                        auto buf = co_await in->read();
                        if (buf.empty()) {
                            throw std::runtime_error("connection closed early");
                        }
                        for (auto ch : std::string_view(buf.get(), buf.size())) {
                            if (ch != 'a' + char((c + m) % 26)) {
                                throw std::logic_error("corrupt echo");
                            }
                        }
                        got += buf.size();
                        digest = mix(digest, (uint64_t(c) << 48) ^ (uint64_t(m) << 32) ^ buf.size());
                        digest = mix(digest, std::chrono::steady_clock::now().time_since_epoch().count());
                    }
                } catch (std::logic_error&) {
                    throw;
                } catch (...) {
                    if (attempt == 100) {
                        throw;
                    }
                    failed = true;
                }
                if (!failed) {
                    break;
                }
                digest = mix(digest, 0xdead);
                try {
                    co_await out->close();
                } catch (...) {
                }
                in.reset();
                out.reset();
                s.reset();
            }
        }
        if (out) {
            co_await out->close();
        }
    });
    auto q = co_await connect_retry(server);
    auto out = q.output();
    co_await out.write("QUIT");
    co_await out.flush();
    co_await out.close();
    co_return digest;
}

}

int main(int ac, char** av) {
    app_template app;
    namespace bpo = boost::program_options;
    app.add_options()
        ("role", bpo::value<std::string>()->default_value("both"), "server, client or both")
        ("server", bpo::value<std::string>()->default_value("127.0.0.1"), "server address")
        ("port", bpo::value<uint16_t>()->default_value(7000), "server port")
        ("connections", bpo::value<unsigned>()->default_value(4), "client connections")
        ("messages", bpo::value<unsigned>()->default_value(20), "messages per connection");
    return app.run(ac, av, [&app] () -> future<> {
        auto& cfg = app.configuration();
        auto role = cfg["role"].as<std::string>();
        socket_address addr(net::inet_address(cfg["server"].as<std::string>()), cfg["port"].as<uint16_t>());
        sharded<echo_server> servers;
        if (role != "client") {
            co_await servers.start(addr);
            co_await servers.invoke_on_all(&echo_server::start);
        }
        if (role != "server") {
            auto digest = co_await client(addr, cfg["connections"].as<unsigned>(), cfg["messages"].as<unsigned>());
            std::cout << fmt::format("net digest: {:016x}\n", digest);
        }
        if (role != "client") {
            co_await quit.get_future();
            co_await servers.stop();
        }
    });
}
