/*********************************************************************************
 * Modifications Copyright 2026 eBay Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *    https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software distributed
 * under the License is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR
 * CONDITIONS OF ANY KIND, either express or implied. See the License for the
 * specific language governing permissions and limitations under the License.
 *
 *********************************************************************************/

#include "net/async_conn.hpp"
#include "net/auth_client.hpp"

#include <algorithm>
#include <cerrno>
#include <cstring>
#include <utility>

#include <sisl/logging/logging.h> // r/w + fault trace (base module; visible when a consumer inits logging)

extern "C" {
#include <arpa/inet.h>
#include <netinet/in.h>
#include <netinet/tcp.h> // TCP_NODELAY
#include <sys/socket.h>
#include <unistd.h>
}

namespace craft::net {

namespace {
template < class T >
std::span< uint8_t const > as_bytes(T const& v) {
    return {reinterpret_cast< uint8_t const* >(&v), sizeof(T)};
}
constexpr std::size_t k_recv_chunk = 64 * 1024; // per-recv landing size; a message may span several recvs
} // namespace

craft_async_conn::craft_async_conn(std::string host, uint16_t port, uint32_t max_tx, ::io_uring* ring,
                                   auth_credential const* cred) :
        host_{std::move(host)}, port_{port}, max_tx_{max_tx}, ring_{ring}, cred_{cred} {}

craft_async_conn::~craft_async_conn() { shutdown(); }

::io_uring_sqe* craft_async_conn::acquire_sqe() noexcept {
    ::io_uring_sqe* sqe = ::io_uring_get_sqe(ring_);
    if (nullptr != sqe) return sqe;
    (void)::io_uring_submit(ring_); // SQ full: flush the queued legs to make room, then retry once
    return ::io_uring_get_sqe(ring_);
}

void craft_async_conn::drop_fd() noexcept {
    if (fd_ >= 0) {
        // close() alone neither completes the pump's in-flight recv nor sends a FIN: the ring holds its own file
        // reference. shutdown() does both, so the pump reaches final_suspend and the peer sees the close. Submit
        // first: a recv still queued in the SQ would otherwise resolve fd_ after close(), possibly to a reused fd.
        (void)::io_uring_submit(ring_);
        ::shutdown(fd_, SHUT_RDWR);
        ::close(fd_);
        fd_ = -1;
    }
    ready_ = false;
}

void craft_async_conn::wedged() noexcept {
    // Drop the socket BEFORE failing everyone: fail_all() frees the send slot while its owner may be mid-frame, and a
    // socket left usable (ready_) would let the next op send its whole frame behind that fragment. With the fd gone,
    // the owner's remaining send fails and every later op reconnects first.
    drop_fd();
    fail_all();
}

void craft_async_conn::release_send(uint64_t epoch) noexcept {
    if (epoch != send_epoch_) return; // fail_all() took the slot back meanwhile: it is not ours to release
    if (send_waiters_.empty()) {
        sending_ = false;
        return;
    }
    auto const w = send_waiters_.front();
    send_waiters_.erase(send_waiters_.begin()); // FIFO; sending_ STAYS true -- the slot is handed to w
    *w.granted = true;
    *w.epoch = send_epoch_; // the slot changes hands within this epoch
    if (w.h) w.h.resume();
}

void craft_async_conn::fail_all() noexcept {
    // Move-then-resume: a resumed leg erases its own pending_ entry, which would invalidate an iterator we held.
    auto pend = std::move(pending_);
    pending_.clear();
    for (auto& [rid, slot] : pend) {
        slot->failed = true;
        slot->ready = true;
        if (slot->waiter) slot->waiter.resume();
    }
    // Ops parked for the send slot must unwind too. They resume WITHOUT the slot (granted stays false) and return an
    // error without sending. The slot itself is freed by force; advancing the epoch makes its current owner's late
    // release_send a no-op (see send_awaitable). Resume after the reply-waiters so none observes a half-torn-down
    // state.
    sending_ = false;
    ++send_epoch_;
    auto sw = std::move(send_waiters_);
    send_waiters_.clear();
    for (auto const& w : sw)
        if (w.h) w.h.resume();
}

void craft_async_conn::shutdown() noexcept {
    stopping_ = true;
    if (pump_) {
        // The caller must have quiesced the ring first (no recv CQE of ours left to reap), so destroying the
        // suspended pump frame here cannot be raced by a reap. Mirrors ublkpp's queue_service dtor.
        pump_.destroy();
        pump_ = {};
    }
    // close() only, not drop_fd(): its ::shutdown would complete the destroyed pump's recv onto the ring.
    if (fd_ >= 0) {
        ::close(fd_);
        fd_ = -1;
    }
    ready_ = false;
    fail_all();
}

// ── on-ring primitives (each co_awaits a cqe_awaitable tied to its own SQE) ──

sisl::async::light_task< int > craft_async_conn::ring_connect() {
    fd_ = ::socket(AF_INET, SOCK_STREAM, 0);
    ++conn_gen_;
    if (fd_ >= 0) { // see set_nodelay in conn.cpp: CRAFT is request/response, so Nagle only ever adds latency
        int const one = 1;
        ::setsockopt(fd_, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
    }
    if (fd_ < 0) co_return -errno;

    sockaddr_in sa{};
    sa.sin_family = AF_INET;
    sa.sin_port = htons(port_);
    if (::inet_pton(AF_INET, host_.c_str(), &sa.sin_addr) != 1) co_return -EINVAL; // loopback / IP literal only (v1)

    sisl::async::cqe_awaitable ev;
    auto* sqe = acquire_sqe();
    if (nullptr == sqe) co_return -EAGAIN;
    ::io_uring_prep_connect(sqe, fd_, reinterpret_cast< sockaddr* >(&sa), sizeof(sa)); // sa is frame-local, stable
    ::io_uring_sqe_set_data64(sqe, sisl::async::encode_managed_user_data(&ev));
    int const res = co_await ev;
    co_return (res < 0) ? res : 0;
}

sisl::async::light_task< int > craft_async_conn::ring_send_all(std::span< uint8_t const > data, uint64_t gen,
                                                               uint64_t epoch, std::size_t* sent) {
    std::size_t& off = *sent;
    off = 0;
    while (off < data.size()) {
        sisl::async::cqe_awaitable ev;
        std::size_t len = data.size() - off;
        if (send_fault_) {
            long const f = send_fault_(off, len);
            if (f < 0) co_return static_cast< int >(f);
            if (f > 0) len = std::min(len, static_cast< std::size_t >(f));
        }
        // Re-checked before EVERY submission, not just the first: after a short send, the pump may have failed the
        // connection and a reconnect opened a newer socket (and handed the send slot to another frame) while this
        // frame waited for its completion. Its remaining bytes must never go out on that socket.
        if (gen != conn_gen_ || epoch != send_epoch_) co_return -ECONNRESET;
        auto* sqe = acquire_sqe();
        if (nullptr == sqe) co_return -EAGAIN;
        ::io_uring_prep_send(sqe, fd_, data.data() + off, len, MSG_NOSIGNAL);
        ::io_uring_sqe_set_data64(sqe, sisl::async::encode_managed_user_data(&ev));
        int const n = co_await ev;
        if (n <= 0) co_return (n == 0 ? -EPIPE : n); // 0 = peer closed; <0 = error
        off += static_cast< std::size_t >(n);
    }
    co_return 0;
}

// ── the recv pump: one persistent recv, demux every complete message by request_id ──

sisl::async::disk_task< int > craft_async_conn::run_pump() {
    for (;;) {
        recv_scratch_.resize(k_recv_chunk);
        sisl::async::cqe_awaitable ev;
        auto* sqe = acquire_sqe();
        if (nullptr == sqe) {
            // No SQE for the recv: without a live recv nothing can complete, so this connection is wedged.
            wedged();
            co_return 0;
        }
        ::io_uring_prep_recv(sqe, fd_, recv_scratch_.data(), recv_scratch_.size(), 0);
        ::io_uring_sqe_set_data64(sqe, sisl::async::encode_managed_user_data(&ev));
        int const n = co_await ev;

        if (stopping_) co_return 0; // shutdown() already failed the waiters + will destroy this frame
        if (n <= 0) {               // 0 = EOF, <0 = recv error: the connection is gone
            LOGDEBUG("craft_async_conn[{}:{}] recv fault (n={}): peer closed / reset, failing {} pending op(s)", host_,
                     port_, n, pending_.size());
            ready_ = false;
            fail_all();
            co_return 0;
        }
        ++n_recv_;
        n_recv_bytes_ += static_cast< uint64_t >(n);
        rx_.insert(rx_.end(), recv_scratch_.data(), recv_scratch_.data() + n);

        // Drain every complete message now buffered, demuxing each to the leg that awaits its request_id.
        for (;;) {
            auto parsed = wire::parse_message(rx_, max_tx_);
            if (!parsed) {
                if (parsed.error() == wire::parse_error::incomplete) break; // need more bytes; keep the pump going
                // Malformed framing: the stream is unusable. Fail everyone; the next op reconnects.
                LOGDEBUG("craft_async_conn[{}:{}] malformed reply framing: resetting connection", host_, port_);
                ready_ = false;
                fail_all();
                co_return 0;
            }
            ++n_reply_;
            uint16_t const rid = parsed->hdr.request_id;
            std::size_t const total = parsed->total;
            auto it = pending_.find(rid);
            if (it != pending_.end()) {
                auto* slot = it->second;
                pending_.erase(it); // erase BEFORE the resume (the leg's own defensive erase then no-ops)
                slot->msg.assign(rx_.begin(), rx_.begin() + static_cast< std::ptrdiff_t >(total));
                slot->ready = true;
                rx_.erase(rx_.begin(), rx_.begin() + static_cast< std::ptrdiff_t >(total));
                if (slot->waiter) slot->waiter.resume(); // resumes the leg (nested, on this reap thread)
            } else {
                rx_.erase(rx_.begin(), rx_.begin() + static_cast< std::ptrdiff_t >(total)); // stale/unknown rid
            }
        }
    }
}

// ── framed request/response over the pump ──

sisl::async::light_task< std::expected< std::vector< uint8_t >, net_error > >
craft_async_conn::round_trip(wire::op o, std::span< uint8_t const > op_hdr, std::span< uint8_t const > body) {
    uint16_t const rid = next_rid_++;
    if (next_rid_ == 0) next_rid_ = 1; // 0 is a fine correlator, but keep ids monotonic and non-zero

    std::vector< uint8_t > out;
    wire::frame_message(out, o, 0, rid, op_hdr, body); // out lives in this frame until ring_send_all completes

    reply_slot slot; // in this frame -> stable while the pump holds &slot
    pending_[rid] = &slot;

    // Hold the wire's send slot for the WHOLE of this message so its bytes are contiguous on the socket, then
    // release before waiting for the reply (the next op sends while we wait; replies demux by request_id).
    send_awaitable grant{this};
    if (!co_await grant) {
        // Woken by fail_all() without the slot: the connection went down while we queued. Nothing was sent, so this
        // is a send failure -- provably never delivered -- not `closed` (delivery uncertain).
        pending_.erase(rid);
        co_return std::unexpected(net_error::send);
    }
    uint64_t const epoch = grant.epoch; // our ownership of the send slot, captured when it was granted
    uint64_t const gen = conn_gen_;     // the connection this frame goes out on
    std::size_t sent = 0;
    int const sr = co_await ring_send_all(out, gen, epoch, &sent);
    if (sr < 0) {
        // If part of the frame is on the socket (a short send that then errored, or no SQE free for the rest),
        // keeping the connection would let the next message's bytes follow the fragment: the server could parse a
        // frame whose payload mixes the two, while the caller reports it as "never delivered" (REPLICA_DOWN). So drop
        // the socket BEFORE handing the send slot on: the pump sees the close and fails every other pending op, a
        // send already queued behind us fails on the dead fd, and the next op reconnects. Only if this is still the
        // connection we sent on: a stale send's late failure must never close a newer socket a reconnect opened.
        // When NOTHING of the frame went out (say no SQE was free for its first send) the stream is intact: keep the
        // connection rather than churn it over local backpressure. A socket that is actually broken is found by the
        // pump's recv.
        pending_.erase(rid);
        if (sent > 0 && gen == conn_gen_) drop_fd();
        release_send(epoch);
        co_return std::unexpected(net_error::send);
    }
    release_send(epoch);

    co_await reply_awaitable{&slot}; // the pump fills slot + resumes us (or fail_all does, with failed=true)
    pending_.erase(rid);             // defensive: the pump already erased on delivery
    if (slot.failed) co_return std::unexpected(net_error::closed);
    co_return std::move(slot.msg);
}

// ── lazy connect + HELO + arm the pump ──

sisl::async::light_task< std::expected< void, net_error > >
craft_async_conn::ensure_ready(std::array< uint8_t, 16 > const& vol, uint64_t token, uint64_t term) {
    // A live connection is bound to the session term its HELO presented, and the server stamps that term on every op
    // it carries. A newer term (the client logged in again) re-binds the connection before the op goes out; an older
    // one (an op of a session the client has since replaced) is fenced here and never re-binds it backwards.
    if (ready_) {
        if (term == bound_term_) co_return std::expected< void, net_error >{};
        if (term < bound_term_) co_return std::unexpected(fence_older(term));
        co_return co_await rebind(vol, token, term);
    }
    if (auth_rejected_) co_return std::unexpected(*auth_rejected_);
    if (connecting_) {
        // Another op is establishing (or re-binding) the connection (QD>1); park until it finishes, then re-check.
        co_await connect_awaitable{this};
        if (ready_) {
            if (term == bound_term_) co_return std::expected< void, net_error >{};
            if (term < bound_term_) co_return std::unexpected(fence_older(term));
            co_return co_await rebind(vol, token, term);
        }
        co_return std::unexpected(not_ready_reason(term));
    }
    if (cred_ && !auth_client::usable(cred_->username, cred_->password)) {
        auth_rejected_ = net_error::auth_failed;
        co_return std::unexpected(net_error::auth_failed);
    }
    // A failed handshake left the old pump's recv in flight (drop_fd shut the socket, but its completion is not
    // reaped yet). Its frame can be reclaimed only once it reaches final_suspend; nothing was sent this time.
    if (pump_ && !pump_.done()) co_return std::unexpected(not_ready_reason(term));
    connecting_ = true;
    helo_rejection_ = wire::status::ok;

    auto finish = [this](std::expected< void, net_error > r) { return end_connect(std::move(r)); };

    // A prior fault parked the pump at final_suspend; reclaim it before reconnecting.
    if (pump_) {
        pump_.destroy();
        pump_ = {};
    }
    drop_fd();
    rx_.clear();
    stopping_ = false;

    LOGTRACE("craft_async_conn[{}:{}] connecting (on-ring data path)", host_, port_);
    if (int const cr = co_await ring_connect(); cr < 0) {
        LOGDEBUG("craft_async_conn[{}:{}] connect failed (res={})", host_, port_, cr);
        drop_fd();
        co_return finish(std::unexpected(net_error::connect));
    }

    // Arm the pump BEFORE HELO -- HELO's reply is demuxed by the pump like any op. Steal the frame out of the
    // disk_task (so its dtor does not free it), then resume once to stage the first recv on the ring.
    auto pt = run_pump();
    pump_ = std::exchange(pt._coro, {});
    pump_.resume();

    if (cred_) {
        if (auto a = co_await authenticate(vol); !a) {
            if (is_auth_rejection(a.error())) auth_rejected_ = a.error();
            LOGDEBUG("craft_async_conn[{}:{}] AUTH failed (net_error={})", host_, port_, static_cast< int >(a.error()));
            drop_fd();
            co_return finish(std::unexpected(a.error()));
        }
    }

    wire::helo_req req{vol, token, term};
    auto reply = co_await round_trip(wire::op::helo, as_bytes(req), {});
    if (!reply) {
        drop_fd();
        co_return finish(std::unexpected(reply.error()));
    }
    auto parsed = wire::parse_message(*reply, max_tx_);
    if (!parsed || parsed->hdr.op != static_cast< uint8_t >(wire::op::helo_rsp)) {
        drop_fd();
        co_return finish(std::unexpected(net_error::malformed));
    }
    if (static_cast< wire::status >(parsed->hdr.status) != wire::status::ok) {
        LOGDEBUG("craft_async_conn[{}:{}] HELO rejected (status={}) at term={}, client_token={}", host_, port_,
                 static_cast< int >(parsed->hdr.status), term, token);
        drop_fd();
        helo_rejection_ = static_cast< wire::status >(parsed->hdr.status);
        helo_rejected_term_ = term;
        co_return finish(std::unexpected(net_error::helo_rejected));
    }
    ready_ = true;
    bound_term_ = term;
    LOGTRACE("craft_async_conn[{}:{}] ready (HELO'd at term={}, client_token=)", host_, port_, term, token);
    co_return finish(std::expected< void, net_error >{});
}

std::expected< void, net_error > craft_async_conn::end_connect(std::expected< void, net_error > r) {
    // Clears connecting_ and resumes every op that parked behind us, then yields `r` as our own result.
    connecting_ = false;
    auto waiters = std::move(connect_waiters_);
    connect_waiters_.clear();
    for (auto h : waiters)
        if (h) h.resume();
    return r;
}

net_error craft_async_conn::fence_older(uint64_t term) noexcept {
    // Reported like the server's own refusal of a HELO at that term: STALE_TERM to the op. Nothing was sent.
    helo_rejection_ = wire::status::stale_term;
    helo_rejected_term_ = term;
    return net_error::helo_rejected;
}

sisl::async::light_task< std::expected< void, net_error > >
craft_async_conn::rebind(std::array< uint8_t, 16 > const& vol, uint64_t token, uint64_t term) {
    // HELO again on the live socket, so the ops behind it carry `term`. The caller has let every op of the old term
    // finish (client.hpp, re-login), so none is in flight here to be stamped with the new term by mistake. Ops that
    // arrive meanwhile park as for a connect: ready_ is down until the reply. The pump stays armed and demuxes the
    // reply like any other.
    connecting_ = true;
    ready_ = false;
    helo_rejection_ = wire::status::ok;
    auto finish = [this](std::expected< void, net_error > r) { return end_connect(std::move(r)); };
    wire::helo_req req{vol, token, term};
    auto reply = co_await round_trip(wire::op::helo, as_bytes(req), {});
    if (!reply) {
        drop_fd();
        co_return finish(std::unexpected(reply.error()));
    }
    auto parsed = wire::parse_message(*reply, max_tx_);
    if (!parsed || parsed->hdr.op != static_cast< uint8_t >(wire::op::helo_rsp)) {
        drop_fd();
        co_return finish(std::unexpected(net_error::malformed));
    }
    if (static_cast< wire::status >(parsed->hdr.status) != wire::status::ok) {
        // The server may have unbound the socket; drop it, as a rejected first HELO does.
        LOGDEBUG("craft_async_conn[{}:{}] re-HELO rejected (status={}) at term={} (was {})", host_, port_,
                 static_cast< int >(parsed->hdr.status), term, bound_term_);
        drop_fd();
        helo_rejection_ = static_cast< wire::status >(parsed->hdr.status);
        helo_rejected_term_ = term;
        co_return finish(std::unexpected(net_error::helo_rejected));
    }
    ready_ = true;
    LOGDEBUG("craft_async_conn[{}:{}] re-bound from term={} to term={}", host_, port_, bound_term_, term);
    bound_term_ = term;
    co_return finish(std::expected< void, net_error >{});
}

net_error craft_async_conn::not_ready_reason(uint64_t term) const noexcept {
    if (auth_rejected_) return *auth_rejected_;
    // A fencing status stays with the term it was given for; nothing was sent, so it is safe to repeat.
    if (helo_rejection_ != wire::status::ok && helo_rejected_term_ == term) return net_error::helo_rejected;
    return net_error::connect;
}

sisl::async::light_task< std::expected< void, net_error > >
craft_async_conn::authenticate(std::array< uint8_t, 16 > const& vol) {
    auto ac = auth_client::begin(vol, cred_->username, cred_->password);
    if (!ac) co_return std::unexpected(ac.error());

    auto reply = co_await round_trip(wire::op::auth_start, ac->start_header(), ac->start_body());
    if (!reply) co_return std::unexpected(reply.error());
    auto const proof = ac->on_challenge(*reply, max_tx_);
    if (!proof) co_return std::unexpected(proof.error());

    reply = co_await round_trip(wire::op::auth_proof, as_bytes(*proof), {});
    if (!reply) co_return std::unexpected(reply.error());
    co_return ac->on_result(*reply, max_tx_);
}

// ── IO ops ──

sisl::async::light_task< std::expected< lsn_reply, net_error > >
craft_async_conn::write(int64_t dlsn, uint64_t addr, uint64_t len, std::span< uint8_t const > data, int64_t commit_lsn,
                        int64_t all_committed_lsn) {
    wire::write_req req{{commit_lsn, all_committed_lsn}, dlsn, addr, len};
    auto reply = co_await round_trip(wire::op::write, as_bytes(req), data);
    if (!reply) co_return std::unexpected(reply.error());
    auto parsed = wire::parse_message(*reply, max_tx_);
    if (!parsed || parsed->hdr.op != static_cast< uint8_t >(wire::op::write_rsp))
        co_return std::unexpected(net_error::malformed);
    auto const wr = wire::decode< wire::write_rsp >(parsed->op_header);
    co_return lsn_reply{static_cast< wire::status >(parsed->hdr.status), wr.commit_lsn, wr.last_append_lsn};
}

sisl::async::light_task< std::expected< lsn_reply, net_error > >
craft_async_conn::keep_alive(int64_t commit_lsn, int64_t all_committed_lsn) {
    wire::keepalive_req req{{commit_lsn, all_committed_lsn}};
    auto reply = co_await round_trip(wire::op::keepalive, as_bytes(req), {});
    if (!reply) co_return std::unexpected(reply.error());
    auto parsed = wire::parse_message(*reply, max_tx_);
    if (!parsed || parsed->hdr.op != static_cast< uint8_t >(wire::op::keepalive_rsp))
        co_return std::unexpected(net_error::malformed);
    auto const ka = wire::decode< wire::keepalive_rsp >(parsed->op_header);
    co_return lsn_reply{static_cast< wire::status >(parsed->hdr.status), ka.commit_lsn, ka.last_append_lsn};
}

sisl::async::light_task< std::expected< wire::status, net_error > >
craft_async_conn::swap_point(int64_t j, int64_t commit_lsn, int64_t all_committed_lsn) {
    wire::swap_point_req req{{commit_lsn, all_committed_lsn}, j};
    auto reply = co_await round_trip(wire::op::swap_point, as_bytes(req), {});
    if (!reply) co_return std::unexpected(reply.error());
    auto parsed = wire::parse_message(*reply, max_tx_);
    if (!parsed || parsed->hdr.op != static_cast< uint8_t >(wire::op::swap_point_rsp))
        co_return std::unexpected(net_error::malformed);
    co_return static_cast< wire::status >(parsed->hdr.status);
}

sisl::async::light_task< std::expected< read_reply, net_error > >
craft_async_conn::read(int64_t read_lsn, uint64_t addr, uint64_t len, std::span< uint8_t > dest, int64_t commit_lsn,
                       int64_t all_committed_lsn) {
    wire::read_req req{{commit_lsn, all_committed_lsn}, read_lsn, addr, len};
    auto reply = co_await round_trip(wire::op::read, as_bytes(req), {});
    if (!reply) co_return std::unexpected(reply.error());
    auto parsed = wire::parse_message(*reply, max_tx_);
    if (!parsed || parsed->hdr.op != static_cast< uint8_t >(wire::op::read_rsp))
        co_return std::unexpected(net_error::malformed);

    auto const rr = wire::decode< wire::read_rsp >(parsed->op_header);
    read_reply out{static_cast< wire::status >(parsed->hdr.status), rr.commit_lsn, rr.last_append_lsn, {}};
    if (out.status != wire::status::ok) co_return out; // no body on a non-ok reply

    // Scatter the sparse reply into `dest` in wire order, zero the holes (verbatim from the blocking client).
    auto extents = wire::decode_extents(parsed->body, rr.extent_count);
    if (!extents) co_return std::unexpected(net_error::malformed);
    auto const plan = wire::plan_scatter(*extents, addr, len);
    if (!plan.ok) co_return std::unexpected(net_error::malformed);
    std::span< uint8_t const > const packed = parsed->body.subspan(rr.extent_count * sizeof(wire::extent_desc));
    std::size_t src = 0;
    for (auto const& [dst_off, n] : plan.data) {
        if (src + n > packed.size()) co_return std::unexpected(net_error::malformed);
        std::memcpy(dest.data() + dst_off, packed.data() + src, n);
        src += n;
    }
    for (auto const& [dst_off, n] : plan.holes)
        std::memset(dest.data() + dst_off, 0, n);
    out.extents = std::move(*extents);
    co_return out;
}

sisl::async::light_task< std::expected< resolve_reply, net_error > >
craft_async_conn::resolve(int64_t upto, int64_t commit_lsn, int64_t all_committed_lsn) {
    wire::resolve_req req{{commit_lsn, all_committed_lsn}, upto};
    auto reply = co_await round_trip(wire::op::resolve, as_bytes(req), {});
    if (!reply) co_return std::unexpected(reply.error());
    auto parsed = wire::parse_message(*reply, max_tx_);
    if (!parsed || parsed->hdr.op != static_cast< uint8_t >(wire::op::resolve_rsp))
        co_return std::unexpected(net_error::malformed);
    auto const rr = wire::decode< wire::resolve_rsp >(parsed->op_header);
    resolve_reply out{static_cast< wire::status >(parsed->hdr.status), rr.resolved_upto, {}};
    if (out.status != wire::status::ok) co_return out; // no body on a non-ok reply
    auto empties = wire::decode_lsns(parsed->body, rr.empty_count);
    if (!empties) co_return std::unexpected(net_error::malformed); // truncated verdict list
    out.empty_slots = std::move(*empties);
    co_return out;
}

} // namespace craft::net
