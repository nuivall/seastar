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

// The "sim" network stack: TCP-like streams between the shards and nodes
// of a deterministic simulation (see seastar/core/sim.hh), with no kernel
// sockets.  All state is in the simulated network area, shared by the nodes
// of a cluster; only the shard holding the pacer's turn touches it, so it
// needs no locking.  Delivery times and the shard a connection lands on
// are decisions, and readers wake at the virtual time data arrives.

#include "core/sim_internal.hh"
#include <seastar/core/reactor.hh>
#include <seastar/core/smp.hh>
#include <seastar/core/sleep.hh>
#include <seastar/core/internal/poll.hh>
#include <seastar/net/api.hh>
#include <seastar/net/stack.hh>
#include <seastar/net/inet_address.hh>
#include <seastar/util/log.hh>

#include <cstring>
#include <deque>
#include <functional>

namespace seastar {

namespace net {

namespace {

logger simnet_logger("sim_net");

constexpr unsigned max_listeners = 512;
constexpr unsigned max_conns = 1024;
constexpr unsigned max_nodes = 256;
constexpr unsigned accept_queue_size = 64;
constexpr size_t ring_size = 64 * 1024;
constexpr size_t max_record = 16 * 1024;
constexpr uint32_t eof_record = UINT32_MAX;
constexpr uint32_t magic = 0x53494d4e; // "SIMN"

// A socket address in a form that does not depend on the process.
struct sim_addr {
    uint8_t family; // 0 unused, 4 or 6
    uint8_t ip[16];
    uint16_t port;

    bool same_ip(const sim_addr& o) const noexcept {
        return family == o.family && std::memcmp(ip, o.ip, family == 4 ? 4 : 16) == 0;
    }
    bool wildcard() const noexcept {
        static const uint8_t zero[16] = {};
        return std::memcmp(ip, zero, family == 4 ? 4 : 16) == 0;
    }
};

sim_addr to_sim(const socket_address& sa) {
    sim_addr a{};
    if (sa.family() == AF_INET) {
        a.family = 4;
        std::memcpy(a.ip, &sa.as_posix_sockaddr_in().sin_addr, 4);
        a.port = ntohs(sa.as_posix_sockaddr_in().sin_port);
    } else if (sa.family() == AF_INET6) {
        a.family = 6;
        std::memcpy(a.ip, &sa.as_posix_sockaddr_in6().sin6_addr, 16);
        a.port = ntohs(sa.as_posix_sockaddr_in6().sin6_port);
    } else {
        throw std::system_error(EAFNOSUPPORT, std::system_category(), "sim network stack: only IPv4 and IPv6");
    }
    return a;
}

socket_address from_sim(const sim_addr& a) {
    if (a.family == 4) {
        ::in_addr in;
        std::memcpy(&in, a.ip, 4);
        return socket_address(net::inet_address(in), a.port);
    }
    ::in6_addr in6;
    std::memcpy(&in6, a.ip, 16);
    return socket_address(net::inet_address(in6), a.port);
}

struct record_header {
    uint32_t len;
    int64_t deliver_at;
} __attribute__((packed));

// Bytes written by one side of a connection, read by the other.
struct ring {
    uint64_t head; // read position
    uint64_t tail; // write position
    int64_t last_deliver_at;
    char data[ring_size];

    size_t space() const noexcept { return ring_size - (tail - head); }
    size_t used() const noexcept { return tail - head; }

    void copy_in(uint64_t pos, const void* src, size_t n) noexcept {
        auto off = pos % ring_size;
        auto first = std::min(n, ring_size - off);
        std::memcpy(data + off, src, first);
        std::memcpy(data, static_cast<const char*>(src) + first, n - first);
    }
    void copy_out(uint64_t pos, void* dst, size_t n) const noexcept {
        auto off = pos % ring_size;
        auto first = std::min(n, ring_size - off);
        std::memcpy(dst, data + off, first);
        std::memcpy(static_cast<char*>(dst) + first, data, n - first);
    }
    bool push(uint32_t len, int64_t deliver_at, const char* bytes) noexcept {
        size_t n = sizeof(record_header) + (len == eof_record ? 0 : len);
        if (space() < n) {
            return false;
        }
        record_header h{len, deliver_at};
        copy_in(tail, &h, sizeof(h));
        if (len != eof_record) {
            copy_in(tail + sizeof(h), bytes, len);
        }
        tail += n;
        last_deliver_at = deliver_at;
        return true;
    }
    // The header of the next record, if there is one.
    std::optional<record_header> peek() const noexcept {
        if (used() < sizeof(record_header)) {
            return std::nullopt;
        }
        record_header h;
        copy_out(head, &h, sizeof(h));
        return h;
    }
};

struct listener_entry {
    uint32_t in_use;
    uint32_t node;
    uint32_t shard;
    uint32_t slot;
    uint32_t lba;
    uint32_t fixed_cpu;
    sim_addr addr;
    // Pending connections: conn id + 1, delivery time.
    uint32_t q_head, q_tail;
    uint32_t queue[accept_queue_size];
    int64_t queue_at[accept_queue_size];
};

struct conn_entry {
    uint32_t in_use;
    // Side 0 connected, side 1 accepted.
    uint32_t slot[2];
    sim_addr addr[2];
    // Side i let go of the connection (its socket was destroyed).
    uint32_t released[2];
    // Node of each side, for partitions.
    uint32_t node[2];
    // Reset by the nemesis: reads end, writes fail.
    uint32_t reset;
    // ring[i] is written by side i.
    ring rings[2];
};

struct net_state {
    uint32_t magic;
    uint32_t next_port[max_nodes];
    uint32_t round_robin[max_listeners];
    sim_addr node_addr[max_nodes];
    listener_entry listeners[max_listeners];
    conn_entry conns[max_conns];
};

net_state& net() {
    auto [p, size] = sim::internal::net_area();
    if (size < sizeof(net_state)) {
        simnet_logger.error("the simulated network needs {} bytes, the area has {}", sizeof(net_state), size);
        std::abort();
    }
    auto& st = *static_cast<net_state*>(p);
    if (st.magic != magic) {
        // Zero-filled; nothing else to set up.
        st.magic = magic;
    }
    return st;
}

int64_t now() noexcept {
    return sim::virtual_now();
}

int64_t latency() noexcept {
    // Up to 1ms, decided; the network is otherwise perfect for now.
    return int64_t(sim::decide(sim::stream::net, 1'000'000));
}

unsigned node() noexcept {
    return sim::get_config().node;
}

// Resets the choice-th connection in use (if any): both ends see it close.
void reset_connection(uint64_t choice);

// --- waiting --------------------------------------------------------------

// Pending operations of this shard, retried whenever the shard polls.
class waiters {
    std::deque<std::function<bool()>> _pending;
    std::optional<internal::poller> _poller;
public:
    // Lets the shard go idle (park) unless something is deliverable now;
    // net_deadline() tells the sim backend when to wake it.  (A simple
    // poller never lets the shard idle, which in deterministic mode
    // freezes virtual time.)
    struct waiters_pollfn final : public pollfn {
        waiters& w;
        explicit waiters_pollfn(waiters& w) : w(w) {}
        virtual bool poll() override { return w.poll(); }
        virtual bool pure_poll() override { return sim::internal::net_deadline() <= now(); }
        virtual bool try_enter_interrupt_mode() override { return sim::internal::net_deadline() > now(); }
        virtual void exit_interrupt_mode() override {}
    };

    void add(std::function<bool()> try_complete) {
        if (!_poller) {
            _poller.emplace(std::make_unique<waiters_pollfn>(*this));
        }
        _pending.push_back(std::move(try_complete));
        sim::internal::net_deadline() = std::min(sim::internal::net_deadline(), now());
    }
    bool poll() {
        bool did = false;
        // Next deadline is recomputed by the waiters (see wait_until()).
        sim::internal::net_deadline() = sim::internal::pacer::no_deadline;
        uint64_t choice;
        while (sim::internal::take_connection_reset(choice)) {
            reset_connection(choice);
        }
        for (auto it = _pending.begin(); it != _pending.end();) {
            if ((*it)()) {
                it = _pending.erase(it);
                did = true;
            } else {
                ++it;
            }
        }
        return did;
    }
};

// Never destroyed: its poller must not be deregistered from a reactor that
// is already gone when the thread exits.
thread_local waiters& local_waiters = *new waiters;

// Tells the sim backend not to park beyond `at` (something becomes ready).
void wait_until(int64_t at) noexcept {
    auto& d = sim::internal::net_deadline();
    d = std::min(d, at);
}

// --- streams ------------------------------------------------------------

// Set to false when the object a pending waiter refers to goes away.
using alive_flag = lw_shared_ptr<bool>;

class sim_data_source final : public data_source_impl {
    uint32_t _conn;
    unsigned _side;
    bool _eof = false;
    lw_shared_ptr<bool> _input_shutdown;
    alive_flag _alive = make_lw_shared<bool>(true);
public:
    sim_data_source(uint32_t conn, unsigned side, lw_shared_ptr<bool> input_shutdown)
        : _conn(conn), _side(side), _input_shutdown(std::move(input_shutdown)) {}
    ~sim_data_source() {
        *_alive = false;
    }

    // A deliverable record, an EOF, or nothing yet.
    std::optional<temporary_buffer<char>> try_read() {
        if (_eof || *_input_shutdown) {
            return temporary_buffer<char>();
        }
        auto& c = net().conns[_conn];
        if (c.reset) {
            _eof = true;
            return temporary_buffer<char>();
        }
        if (sim::internal::link_blocked(c.node[0], c.node[1])) {
            // Held back by a partition until it heals.
            wait_until(sim::internal::partition_heal_time());
            return std::nullopt;
        }
        auto& r = c.rings[1 - _side];
        auto h = r.peek();
        if (!h) {
            if (c.released[1 - _side]) {
                _eof = true;
                return temporary_buffer<char>();
            }
            return std::nullopt;
        }
        if (h->deliver_at > now()) {
            wait_until(h->deliver_at);
            return std::nullopt;
        }
        r.head += sizeof(record_header);
        if (h->len == eof_record) {
            _eof = true;
            sim::internal::pacer::wake_slot(c.slot[1 - _side], sim::internal::pacer::no_deadline);
            return temporary_buffer<char>();
        }
        temporary_buffer<char> buf(h->len);
        r.copy_out(r.head, buf.get_write(), h->len);
        r.head += h->len;
        // The writer may be waiting for space.
        sim::internal::pacer::wake_slot(c.slot[1 - _side], sim::internal::pacer::no_deadline);
        return buf;
    }

    virtual future<temporary_buffer<char>> get() override {
        if (auto b = try_read()) {
            return make_ready_future<temporary_buffer<char>>(std::move(*b));
        }
        auto p = make_lw_shared<promise<temporary_buffer<char>>>();
        auto f = p->get_future();
        local_waiters.add([this, p, alive = _alive] {
            if (!*alive) {
                return true;
            }
            if (auto b = try_read()) {
                p->set_value(std::move(*b));
                return true;
            }
            return false;
        });
        return f;
    }
};

class sim_data_sink final : public data_sink_impl {
    uint32_t _conn;
    unsigned _side;
    bool _closed = false;
    alive_flag _alive = make_lw_shared<bool>(true);

    // Writes as much of `buf` from `off` as fits; returns the new offset.
    size_t write_some(const temporary_buffer<char>& buf, size_t off) {
        auto& c = net().conns[_conn];
        auto& r = c.rings[_side];
        while (off < buf.size()) {
            auto n = std::min(buf.size() - off, max_record);
            n = std::min(n, r.space() > sizeof(record_header) ? r.space() - sizeof(record_header) : 0);
            if (n == 0) {
                break;
            }
            auto at = std::max(r.last_deliver_at, now() + latency());
            r.push(uint32_t(n), at, buf.get() + off);
            sim::internal::pacer::wake_slot(c.slot[1 - _side], at);
            off += n;
        }
        return off;
    }
public:
    sim_data_sink(uint32_t conn, unsigned side) : _conn(conn), _side(side) {}
    ~sim_data_sink() {
        *_alive = false;
    }

    virtual future<> put(std::span<temporary_buffer<char>> data) override {
        if (net().conns[_conn].released[1 - _side] || net().conns[_conn].reset) {
            return make_exception_future<>(std::system_error(EPIPE, std::system_category()));
        }
        // Keep the buffers alive until they are written.
        auto bufs = make_lw_shared<std::vector<temporary_buffer<char>>>();
        for (auto& b : data) {
            bufs->push_back(std::move(b));
        }
        auto pos = make_lw_shared<std::pair<size_t, size_t>>(0, 0); // buffer, offset
        auto try_write = [this, bufs, pos, alive = _alive] {
            if (!*alive) {
                return true;
            }
            while (pos->first < bufs->size()) {
                auto& b = (*bufs)[pos->first];
                pos->second = write_some(b, pos->second);
                if (pos->second < b.size()) {
                    return false;
                }
                ++pos->first;
                pos->second = 0;
            }
            return true;
        };
        if (try_write()) {
            return make_ready_future<>();
        }
        auto p = make_lw_shared<promise<>>();
        auto f = p->get_future();
        local_waiters.add([try_write, p] () mutable {
            if (try_write()) {
                p->set_value();
                return true;
            }
            return false;
        });
        return f;
    }

    virtual future<> close() override {
        if (!_closed) {
            _closed = true;
            auto& c = net().conns[_conn];
            auto& r = c.rings[_side];
            auto at = std::max(r.last_deliver_at, now() + latency());
            if (r.push(eof_record, at, nullptr)) {
                sim::internal::pacer::wake_slot(c.slot[1 - _side], at);
            }
        }
        return make_ready_future<>();
    }
};

class sim_connected_socket_impl final : public connected_socket_impl {
    uint32_t _conn;
    unsigned _side;
    lw_shared_ptr<bool> _input_shutdown = make_lw_shared<bool>(false);
    bool _output_shutdown = false;
    bool _nodelay = true;
    bool _keepalive = false;
    keepalive_params _keepalive_params = tcp_keepalive_params{std::chrono::seconds(7200), std::chrono::seconds(75), 9};
    promise<> _input_shutdown_promise;
public:
    sim_connected_socket_impl(uint32_t conn, unsigned side) : _conn(conn), _side(side) {}

    ~sim_connected_socket_impl() {
        auto& c = net().conns[_conn];
        if (!_output_shutdown) {
            sim_data_sink(_conn, _side).close().get();
        }
        c.released[_side] = 1;
        sim::internal::pacer::wake_slot(c.slot[1 - _side], sim::internal::pacer::no_deadline);
        if (c.released[1 - _side]) {
            std::memset(static_cast<void*>(&c), 0, sizeof(c) - sizeof(c.rings));
            c.rings[0].head = c.rings[0].tail = 0;
            c.rings[1].head = c.rings[1].tail = 0;
            c.rings[0].last_deliver_at = c.rings[1].last_deliver_at = 0;
        }
    }

    virtual data_source source() override {
        return data_source(std::make_unique<sim_data_source>(_conn, _side, _input_shutdown));
    }
    virtual data_sink sink() override {
        return data_sink(std::make_unique<sim_data_sink>(_conn, _side));
    }
    virtual void shutdown_input() override {
        if (!*_input_shutdown) {
            *_input_shutdown = true;
            _input_shutdown_promise.set_value();
        }
    }
    virtual void shutdown_output() override {
        if (!_output_shutdown) {
            _output_shutdown = true;
            sim_data_sink(_conn, _side).close().get();
        }
    }
    virtual void set_nodelay(bool nodelay) override { _nodelay = nodelay; }
    virtual bool get_nodelay() const override { return _nodelay; }
    virtual void set_keepalive(bool keepalive) override { _keepalive = keepalive; }
    virtual bool get_keepalive() const override { return _keepalive; }
    virtual void set_keepalive_parameters(const keepalive_params& p) override { _keepalive_params = p; }
    virtual keepalive_params get_keepalive_parameters() const override { return _keepalive_params; }
    virtual void set_sockopt(int, int, const void*, size_t) override {}
    virtual int get_sockopt(int, int, void* data, size_t len) const override {
        std::memset(data, 0, len);
        return 0;
    }
    virtual socket_address local_address() const noexcept override {
        return from_sim(net().conns[_conn].addr[_side]);
    }
    virtual socket_address remote_address() const noexcept override {
        return from_sim(net().conns[_conn].addr[1 - _side]);
    }
    virtual future<> wait_input_shutdown() override {
        return _input_shutdown_promise.get_future();
    }
};

void reset_connection(uint64_t choice) {
    auto& st = net();
    unsigned count = 0;
    for (auto& c : st.conns) {
        count += c.in_use && !c.reset;
    }
    if (count == 0) {
        return;
    }
    auto k = choice % count;
    for (auto& c : st.conns) {
        if (c.in_use && !c.reset && k-- == 0) {
            c.reset = 1;
            simnet_logger.info("nemesis: reset connection {} -> {}", from_sim(c.addr[0]), from_sim(c.addr[1]));
            sim::internal::pacer::wake_slot(c.slot[0], sim::internal::pacer::no_deadline);
            sim::internal::pacer::wake_slot(c.slot[1], sim::internal::pacer::no_deadline);
            return;
        }
    }
}

// A crashed node's listeners vanish and its connections are reset (the
// peers see them close); its own ends count as released, so a connection
// is freed once the peer lets go too.  Called with the pacer state locked:
// no pacer calls here.
void node_crashed(unsigned crashed) noexcept {
    auto& st = net();
    for (auto& l : st.listeners) {
        if (l.in_use && l.node == crashed) {
            std::memset(&l, 0, sizeof(l));
        }
    }
    for (auto& c : st.conns) {
        if (!c.in_use) {
            continue;
        }
        for (unsigned side = 0; side < 2; ++side) {
            if (c.node[side] == crashed) {
                c.reset = 1;
                c.released[side] = 1;
            }
        }
        if (c.released[0] && c.released[1]) {
            std::memset(static_cast<void*>(&c), 0, sizeof(c) - sizeof(c.rings));
            c.rings[0].head = c.rings[0].tail = c.rings[1].head = c.rings[1].tail = 0;
            c.rings[0].last_deliver_at = c.rings[1].last_deliver_at = 0;
        }
    }
}

[[maybe_unused]] const bool node_crashed_registered = [] {
    sim::internal::on_node_crash = node_crashed;
    return true;
}();

// --- listening and connecting --------------------------------------------

sim_addr node_address(unsigned n) {
    return net().node_addr[n];
}

void register_node_address() {
    auto& st = net();
    auto a = sim::get_config().address;
    if (a.empty()) {
        a = fmt::format("127.0.0.{}", node() + 1);
    }
    st.node_addr[node()] = to_sim(socket_address(net::inet_address(a), 0));
}

class sim_server_socket_impl final : public server_socket_impl {
    unsigned _listener;
    bool _aborted = false;
    alive_flag _alive = make_lw_shared<bool>(true);
public:
    explicit sim_server_socket_impl(unsigned l) : _listener(l) {}
    ~sim_server_socket_impl() {
        *_alive = false;
        std::memset(&net().listeners[_listener], 0, sizeof(listener_entry));
    }

    std::optional<accept_result> try_accept() {
        auto& l = net().listeners[_listener];
        if (l.q_head == l.q_tail) {
            return std::nullopt;
        }
        auto i = l.q_head % accept_queue_size;
        if (l.queue_at[i] > now()) {
            wait_until(l.queue_at[i]);
            return std::nullopt;
        }
        auto conn = l.queue[i] - 1;
        if (sim::internal::link_blocked(net().conns[conn].node[0], l.node)) {
            wait_until(sim::internal::partition_heal_time());
            return std::nullopt;
        }
        ++l.q_head;
        auto& c = net().conns[conn];
        return accept_result{connected_socket(std::make_unique<sim_connected_socket_impl>(conn, 1)), from_sim(c.addr[0])};
    }

    virtual future<accept_result> accept() override {
        if (auto r = try_accept()) {
            return make_ready_future<accept_result>(std::move(*r));
        }
        auto p = make_lw_shared<promise<accept_result>>();
        auto f = p->get_future();
        local_waiters.add([this, p, alive = _alive] {
            if (!*alive) {
                p->set_exception(std::system_error(ECONNABORTED, std::system_category()));
                return true;
            }
            if (_aborted) {
                p->set_exception(std::system_error(ECONNABORTED, std::system_category()));
                return true;
            }
            if (auto r = try_accept()) {
                p->set_value(std::move(*r));
                return true;
            }
            return false;
        });
        return f;
    }
    virtual void abort_accept() override {
        _aborted = true;
        sim::internal::net_deadline() = now();
    }
    virtual socket_address local_address() const override {
        return from_sim(net().listeners[_listener].addr);
    }
};

bool listener_matches(const listener_entry& l, const sim_addr& dst) {
    if (!l.in_use || l.addr.port != dst.port) {
        return false;
    }
    if (l.addr.wildcard()) {
        return node_address(l.node).same_ip(dst);
    }
    return l.addr.same_ip(dst);
}

future<connected_socket> do_connect(socket_address sa, socket_address local) {
    auto& st = net();
    auto dst = to_sim(sa);
    // Listeners of the same address on several shards of a node share the
    // connections, like seastar's posix stack does.
    std::vector<unsigned> candidates;
    for (unsigned i = 0; i < max_listeners; ++i) {
        if (listener_matches(st.listeners[i], dst)) {
            candidates.push_back(i);
        }
    }
    if (candidates.empty()) {
        return make_exception_future<connected_socket>(std::system_error(ECONNREFUSED, std::system_category()));
    }
    if (sim::internal::link_blocked(node(), st.listeners[candidates[0]].node)) {
        // Across a partition the handshake goes unanswered: fail after a
        // while, not at once (callers retry, and must not spin).
        return seastar::sleep(std::chrono::milliseconds(500)).then([] {
            return make_exception_future<connected_socket>(std::system_error(ETIMEDOUT, std::system_category()));
        });
    }
    unsigned conn = max_conns;
    for (unsigned i = 0; i < max_conns; ++i) {
        if (!st.conns[i].in_use) {
            conn = i;
            break;
        }
    }
    if (conn == max_conns) {
        return make_exception_future<connected_socket>(std::system_error(EMFILE, std::system_category(), "sim network: too many connections"));
    }
    sim_addr src = node_address(node());
    if (local.family() == AF_INET || local.family() == AF_INET6) {
        auto l = to_sim(local);
        if (!l.wildcard()) {
            src = l;
        }
        src.port = l.port;
    }
    if (src.port == 0) {
        src.port = uint16_t(32768 + st.next_port[node()]++ % 28000);
    }
    auto& first = st.listeners[candidates[0]];
    unsigned chosen = candidates[0];
    auto shard_of = [&] (unsigned shard) {
        for (auto c : candidates) {
            if (st.listeners[c].shard == shard) {
                return c;
            }
        }
        return candidates[0];
    };
    auto shards = unsigned(this_smp_shard_count());
    switch (server_socket::load_balancing_algorithm(first.lba)) {
    case server_socket::load_balancing_algorithm::port:
        chosen = shard_of(src.port % shards);
        break;
    case server_socket::load_balancing_algorithm::fixed:
        chosen = shard_of(first.fixed_cpu);
        break;
    default:
        chosen = candidates[st.round_robin[candidates[0]]++ % candidates.size()];
        break;
    }
    auto& c = st.conns[conn];
    std::memset(static_cast<void*>(&c), 0, sizeof(c) - sizeof(c.rings));
    c.in_use = 1;
    c.slot[0] = sim::internal::my_slot();
    c.slot[1] = st.listeners[chosen].slot;
    c.node[0] = node();
    c.node[1] = st.listeners[chosen].node;
    c.addr[0] = src;
    c.addr[1] = dst;
    for (auto& r : c.rings) {
        r.head = r.tail = 0;
        r.last_deliver_at = 0;
    }
    auto& l = st.listeners[chosen];
    if (l.q_tail - l.q_head >= accept_queue_size) {
        c.in_use = 0;
        return make_exception_future<connected_socket>(std::system_error(ECONNREFUSED, std::system_category(), "sim network: accept queue full"));
    }
    auto at = now() + latency();
    l.queue[l.q_tail % accept_queue_size] = conn + 1;
    l.queue_at[l.q_tail % accept_queue_size] = at;
    ++l.q_tail;
    sim::internal::pacer::wake_slot(l.slot, at);
    simnet_logger.trace("connect {} -> {}: conn {}, slot {}", from_sim(src), sa, conn, l.slot);
    return make_ready_future<connected_socket>(connected_socket(std::make_unique<sim_connected_socket_impl>(conn, 0)));
}

class sim_socket_impl final : public socket_impl {
    bool _reuseaddr = false;
public:
    virtual future<connected_socket> connect(socket_address sa, socket_address local, transport) override {
        return do_connect(sa, local);
    }
    virtual void set_reuseaddr(bool reuseaddr) override { _reuseaddr = reuseaddr; }
    virtual bool get_reuseaddr() const override { return _reuseaddr; }
    virtual void shutdown() override {}
};

class sim_network_stack final : public network_stack {
public:
    sim_network_stack() {
        if (!sim::deterministic()) {
            throw std::runtime_error("--network-stack sim needs --sim-mode deterministic");
        }
    }
    virtual server_socket listen(socket_address sa, listen_options opts) override {
        auto& st = net();
        auto a = to_sim(sa);
        if (!a.wildcard() && !a.same_ip(node_address(node()))) {
            throw std::system_error(EADDRNOTAVAIL, std::system_category(), fmt::format("sim network: {} is not this node's address", sa));
        }
        for (unsigned i = 0; i < max_listeners; ++i) {
            auto& l = st.listeners[i];
            if (l.in_use && l.node == node() && l.shard == this_shard_id() && l.addr.port == a.port && a.port != 0) {
                throw std::system_error(EADDRINUSE, std::system_category());
            }
        }
        for (unsigned i = 0; i < max_listeners; ++i) {
            auto& l = st.listeners[i];
            if (!l.in_use) {
                std::memset(&l, 0, sizeof(l));
                l.in_use = 1;
                l.node = node();
                l.shard = this_shard_id();
                l.slot = sim::internal::my_slot();
                l.lba = uint32_t(opts.lba);
                l.fixed_cpu = opts.fixed_cpu;
                l.addr = a;
                if (l.addr.port == 0) {
                    l.addr.port = uint16_t(32768 + st.next_port[node()]++ % 28000);
                }
                return server_socket(std::make_unique<sim_server_socket_impl>(i));
            }
        }
        throw std::system_error(EMFILE, std::system_category(), "sim network: too many listeners");
    }
    virtual ::seastar::socket socket() override {
        return ::seastar::socket(std::make_unique<sim_socket_impl>());
    }
    virtual net::datagram_channel make_unbound_datagram_channel(sa_family_t) override {
        throw std::runtime_error("sim network: datagrams are not supported");
    }
    virtual net::datagram_channel make_bound_datagram_channel(const socket_address&) override {
        throw std::runtime_error("sim network: datagrams are not supported");
    }
    virtual future<> initialize() override {
        register_node_address();
        return make_ready_future<>();
    }
    virtual bool has_per_core_namespace() override { return false; }
    virtual bool supports_ipv6() const override { return true; }
    virtual statistics stats(unsigned) override { return {}; }
    virtual void clear_stats(unsigned) override {}
};

}

network_stack_entry register_sim_stack() {
    return network_stack_entry{
        "sim", std::make_unique<program_options::option_group>(nullptr, "Sim"),
        [] (const program_options::option_group&) {
            return make_ready_future<std::unique_ptr<network_stack>>(std::make_unique<sim_network_stack>());
        },
        false};
}

}

}
