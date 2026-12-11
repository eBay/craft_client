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
#pragma once

// craft_async_conn -- the P2 ON-RING TCP connection (the async model conn.hpp/tcp_client.hpp promised). INTERNAL:
// lives under src/, never installed. tcp_replica.hpp forward-declares it behind a unique_ptr; only tcp_replica.cpp
// (and a white-box test) include this. It submits socket SQEs on a CALLER-OWNED ::io_uring (a ublk queue's, or a
// test's) instead of blocking on its own ring, so MANY requests sit in flight at once (QD>1) and complete on the
// ring owner's reap thread -- exactly the scattered concurrency CRAFT correctness is emergent from. A socket op
// is NOT 1:1 SQE:CQE: a send CQE means "request left", the reply arrives later via a recv, out of order. So ONE
// persistent recv SQE (the pump) demuxes every reply by wire request_id back to the leg that awaits it.
//
// Raw fd, NOT IOSQE_FIXED_FILE: nothing is registered with the ring, so a socket is opened lazily, dropped on a
// fault, and reconnected at will -- reconnect is just the lazy path again. Management (connect + HELO) is off the
// caller's admin path: login already ran (blocking) at factory time to yield lba/capacity/term BEFORE the disk
// existed, so this owns everything MID-SESSION (write/read/keep_alive/resolve), HELO'ing the data fd with the
// session term the op carries. The wire codec (frame_message / parse_message) is shared verbatim with the
// blocking client.

#include <array>
#include <coroutine>
#include <cstdint>
#include <expected>
#include <functional>
#include <optional>
#include <span>
#include <string>
#include <unordered_map>
#include <vector>

#include <liburing.h>

#include <sisl/async/cqe_state.hpp> // cqe_awaitable (send/connect/recv completions) + the managed-user_data contract
#include <sisl/async/disk_task.hpp> // disk_task<T>: the stand-alone service-loop handle (steal _coro / destroy), as ublkpp's queue_service
#include <sisl/async/light_task.hpp> // sisl::async::light_task<T>: freestanding, resumes on the completing thread

#include <craft/net/conn.hpp>  // net_error
#include <craft/types.hpp>     // auth_credential
#include "net/wire_client.hpp" // lsn_reply / read_reply
#include <craft/wire.hpp>      // op / frame_message / parse_message

namespace craft::net {

class craft_async_conn {
public:
    // `ring` is the caller's io_uring; every SQE this connection submits goes on it, and the caller's reap loop
    // (ublk's run_queue_loop or a test) drives completion via sisl::async::complete_cqe_state. `max_tx` is the max
    // framed BODY the transport may parse -- NOT the payload, but wire::framed_body_max(payload, lba): the payload
    // plus a read reply's extent table, so a full-payload read still fits. Nothing connects until first ensure_ready.
    // A non-null `cred` makes every (re)connect AUTH before HELO; it must outlive this connection.
    craft_async_conn(std::string host, uint16_t port, uint32_t max_tx, ::io_uring* ring,
                     auth_credential const* cred = nullptr);
    ~craft_async_conn();
    craft_async_conn(craft_async_conn const&) = delete;
    craft_async_conn& operator=(craft_async_conn const&) = delete;

    // Lazy connect + arm the recv pump + AUTH (if a credential) + HELO(vol, token, term), on the ring. Idempotent while
    // ready at the same term; after a fault the fd was dropped, so this reconnects. A follower/leader distinction is
    // irrelevant here -- HELO binds this data fd to the already-established session by term. A newer term (a login
    // since) HELOs again on the live socket; an older one fails helo_rejected with STALE_TERM and changes nothing.
    sisl::async::light_task< std::expected< void, net_error > > ensure_ready(std::array< uint8_t, 16 > const& vol,
                                                                             uint64_t token, uint64_t term);

    // ── IO (async, on the ring; many may be in flight, demuxed by request_id) ──
    sisl::async::light_task< std::expected< lsn_reply, net_error > > write(int64_t dlsn, uint64_t addr, uint64_t len,
                                                                           std::span< uint8_t const > data,
                                                                           int64_t commit_lsn,
                                                                           int64_t all_committed_lsn);
    sisl::async::light_task< std::expected< read_reply, net_error > > read(int64_t read_lsn, uint64_t addr,
                                                                           uint64_t len, std::span< uint8_t > dest,
                                                                           int64_t commit_lsn,
                                                                           int64_t all_committed_lsn);
    sisl::async::light_task< std::expected< lsn_reply, net_error > > keep_alive(int64_t commit_lsn,
                                                                                int64_t all_committed_lsn);
    // The client's swap point J for this member (replace_member); status only.
    sisl::async::light_task< std::expected< wire::status, net_error > > swap_point(int64_t j, int64_t commit_lsn,
                                                                                   int64_t all_committed_lsn);
    // The client-requested resolution round, on the data connection like every mid-session verb. The round is
    // slow leader work (fetch-from-holder), but replies demux by request_id, so the parked leg costs the data
    // ops in flight nothing.
    sisl::async::light_task< std::expected< resolve_reply, net_error > > resolve(int64_t upto, int64_t commit_lsn,
                                                                                 int64_t all_committed_lsn);

    bool ready() const noexcept { return ready_; }
    // Ready and bound at `term`: the op can go out as is. Otherwise ensure_ready connects, re-binds or fences it.
    bool ready_at(uint64_t term) const noexcept { return ready_ && bound_term_ == term; }
    // The status of the HELO that failed ensure_ready with net_error::helo_rejected.
    wire::status helo_rejection() const noexcept { return helo_rejection_; }

    // Test seam for deterministic send faults: consulted before every send SQE with the bytes of the current frame
    // already sent and still to send. 0 = send normally; > 0 = send at most that many bytes this time (a real partial
    // send on the socket); < 0 = fail this send with that -errno, sending nothing. Unset in production.
    using send_fault_fn = std::function< long(std::size_t sent, std::size_t remaining) >;
    void set_send_fault_for_test(send_fault_fn f) { send_fault_ = std::move(f); }
    // Test seam: behave as if a reconnect had opened a newer socket (socket() bumps this), leaving the current one.
    void bump_conn_gen_for_test() noexcept { ++conn_gen_; }
    // Test seam: the teardown a recv fault runs (fail every pending op, free the send slot by force).
    void fail_all_for_test() noexcept { fail_all(); }
    // Test seam: the teardown the pump runs when it has no SQE to re-arm its recv (the connection is wedged).
    void pump_wedged_for_test() noexcept { wedged(); }

    // Stop the pump, close the fd, and fail every pending leg. The CALLER must have quiesced the ring (no SQE of
    // ours left un-reaped) before this destroys the pump frame -- same rule as ublkpp's queue_service dtor: the
    // ublk queue tears its io_uring down (kernel-cancelling our recv) before the disk that owns us is dropped.
    void shutdown() noexcept;

private:
    // One in-flight request's landing pad. The pump moves the reply's bytes in (or flags a fault) and resumes
    // `waiter`; the leg then parses `msg`. Lives in the awaiting leg's coroutine frame (stable across suspension).
    struct reply_slot {
        std::coroutine_handle<> waiter{};
        std::vector< uint8_t > msg;
        bool ready{false};  // reply arrived (msg valid) OR the connection faulted (see failed)
        bool failed{false}; // the connection dropped before the reply -- msg is empty
    };
    // A plain awaitable (NOT tied to an SQE): the pump, not a CQE, resumes it. Same single-slot shape as the mem
    // model's event, keyed by the pending_ map instead of a 1:1 SQE.
    struct reply_awaitable {
        reply_slot* s;
        bool await_ready() const noexcept { return s->ready; }
        void await_suspend(std::coroutine_handle<> h) noexcept { s->waiter = h; }
        void await_resume() const noexcept {}
    };
    // Connect is a once-per-fault operation but QD>1 means many ops reach ensure_ready before it finishes. The
    // FIRST sets connecting_ and does the connect+HELO; the rest park here until it clears, then re-check ready_.
    struct connect_awaitable {
        craft_async_conn* c;
        bool await_ready() const noexcept { return !c->connecting_; }
        void await_suspend(std::coroutine_handle<> h) noexcept { c->connect_waiters_.push_back(h); }
        void await_resume() const noexcept {}
    };
    // Serialize the SEND half: only ONE op's framed message may be on the wire at a time. Concurrent ops share
    // this socket, and a send that goes partial (socket buffer full at high throughput) would otherwise let the
    // next op's bytes land BETWEEN the chunks -- corrupting the stream so the peer resets the connection. This
    // gates only sending; reply-waits still overlap freely (they demux by request_id). Acquire the slot in
    // await_ready when free, else park; release_send() hands it to the next waiter.
    //
    // Ownership is explicit: co_await yields true only to an op that now OWNS the slot (taken free, or handed to it
    // by release_send), together with the slot's epoch. fail_all() frees the slot by force -- its owner may still have
    // a send in flight on the dead socket -- and advances the epoch, so that owner's late release_send(epoch) is a
    // no-op instead of releasing a slot a newer frame owns by then (two frames would then interleave). Ops fail_all
    // wakes up from the queue resume with false: they own nothing and must not send.
    struct send_waiter {
        std::coroutine_handle<> h;
        bool* granted;
        uint64_t* epoch; // set together with *granted: the epoch the slot was handed over in
    };
    struct send_awaitable {
        craft_async_conn* c;
        bool granted{false};
        uint64_t epoch{0}; // the send epoch this op owns the slot in, captured at the grant itself
        bool await_ready() noexcept {
            if (!c->sending_) {
                c->sending_ = true;
                granted = true;
                epoch = c->send_epoch_;
                return true;
            }
            return false;
        }
        void await_suspend(std::coroutine_handle<> h) noexcept { c->send_waiters_.push_back({h, &granted, &epoch}); }
        bool await_resume() const noexcept { return granted; }
    };
    void wedged() noexcept; // the pump cannot re-arm its recv: drop the socket, then fail every waiter
    void release_send(uint64_t epoch) noexcept; // hand the slot to the next parked op, or free it (if still ours)

    // Frame `op_hdr` + `body` as `o` at a fresh request_id, send it on the ring, and await the reply via the
    // pump. Returns the raw reply message bytes (the caller decodes the typed rsp), or a net_error.
    sisl::async::light_task< std::expected< std::vector< uint8_t >, net_error > >
    round_trip(wire::op o, std::span< uint8_t const > op_hdr, std::span< uint8_t const > body);

    // The AUTH exchange over round_trip, on a freshly connected fd with the pump armed. Fail-closed.
    sisl::async::light_task< std::expected< void, net_error > > authenticate(std::array< uint8_t, 16 > const& vol);
    // Why an op at `term` that did not get to connect itself has no connection.
    net_error not_ready_reason(uint64_t term) const noexcept;
    // End a connect or re-bind: clear connecting_, resume the ops parked behind it, and pass `r` through.
    std::expected< void, net_error > end_connect(std::expected< void, net_error > r);
    // An op at `term` below the bound one: record a STALE_TERM refusal for it and return helo_rejected.
    net_error fence_older(uint64_t term) noexcept;
    // HELO again on the live socket at a newer `term` (the client logged in again); see ensure_ready.
    sisl::async::light_task< std::expected< void, net_error > > rebind(std::array< uint8_t, 16 > const& vol,
                                                                       uint64_t token, uint64_t term);

    // socket() + async IORING_OP_CONNECT on the ring; sets fd_. Returns 0 on success, <0 (-errno) on failure.
    sisl::async::light_task< int > ring_connect();
    // Send all of `data`, looping over partial sends via IORING_OP_SEND on the ring. 0 ok, <0 on error.
    // Sends all of `data` on the socket of generation `gen`, while holding the send slot of epoch `epoch`. Stops with
    // -ECONNRESET, sending nothing more, as soon as either has moved on (see round_trip).
    // `*sent` counts the bytes of `data` that reached the socket, so the caller knows whether a failure left a
    // fragment.
    sisl::async::light_task< int > ring_send_all(std::span< uint8_t const > data, uint64_t gen, uint64_t epoch,
                                                 std::size_t* sent);
    // The persistent recv pump: one IORING_OP_RECV at a time; parse every complete message out of rx_ and demux
    // it by request_id to the waiting reply_slot. Re-arms until shutdown / a recv fault fails all pending. A
    // stand-alone disk_task (like ublkpp's queue_service): we steal its _coro, resume once, and destroy at
    // shutdown -- it has no continuation and never completes on its own.
    sisl::async::disk_task< int > run_pump();

    ::io_uring_sqe* acquire_sqe() noexcept; // get_sqe, flushing the SQ once if full; null only if truly exhausted
    void drop_fd() noexcept;                // close fd_, mark not-ready
    void fail_all() noexcept;               // resume every pending leg with failed=true

    std::string host_;
    uint16_t port_;
    uint32_t max_tx_;
    ::io_uring* ring_{nullptr};
    auth_credential const* cred_;
    std::optional< net_error > auth_rejected_;      // sticky: the replica refused cred_ (see is_auth_rejection)
    wire::status helo_rejection_{wire::status::ok}; // the last attempt's HELO refusal, ok if none
    uint64_t helo_rejected_term_{0};
    int fd_{-1};
    uint64_t conn_gen_{0};     // bumped for every new socket: a stale op's teardown must not close a newer one
    send_fault_fn send_fault_; // test seam only (set_send_fault_for_test)
    bool ready_{false};
    uint64_t bound_term_{0}; // the session term the last successful HELO presented; meaningful while ready_
    bool stopping_{false};
    bool connecting_{false};
    std::vector< std::coroutine_handle<> > connect_waiters_; // ops parked while the first connects
    bool sending_{false};
    std::vector< send_waiter > send_waiters_; // ops parked while another holds the send slot
    uint64_t send_epoch_{0};                  // advanced by fail_all(): a release from before it is stale

    std::vector< uint8_t > rx_; // recv accumulation across message boundaries

public:
    // DIAGNOSTIC: how many recv COMPLETIONS the pump burned per reply it demuxed. A recv completes on ANY
    // available bytes (no MSG_WAITALL), so a reply split across segments costs one extra ring round-trip each --
    // and each of those waits for the ring owner's next submit batch. recvs/replies ~= 1 means the pump is not
    // the cost; >> 1 means every extra segment is a full loop iteration.
    uint64_t n_recv() const { return n_recv_; }
    uint64_t n_reply() const { return n_reply_; }
    uint64_t n_recv_bytes() const { return n_recv_bytes_; }

private:
    uint64_t n_recv_{0}, n_reply_{0}, n_recv_bytes_{0};   // pump-thread only (the reap thread); no atomics needed
    std::vector< uint8_t > recv_scratch_;                 // the pump's per-recv landing buffer
    std::unordered_map< uint16_t, reply_slot* > pending_; // request_id -> the leg awaiting that reply
    uint16_t next_rid_{1};
    std::coroutine_handle<> pump_{}; // the persistent pump frame; destroyed by shutdown
};

} // namespace craft::net
