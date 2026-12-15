# Changelog
All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## Unreleased

### Added
- **Logging in again on a live client.** A client whose session ended under it (its ops fail `STALE_TERM` after a
  lease logout, a stand-in, or another client's login) may call `login` again without its queues exiting their rings,
  once it is quiet: no verb running and `craft::detached_legs(c)` 0. `detached_legs` is new: the write legs past the
  quorum and the keep-alives still in flight. Each ring connection HELOs again at the new term on its next op, so
  the same rings carry the new session. Whether to log in again is the driver's call (see `client.hpp`).

### Fixed
- **A read no longer fails while a current member could serve it.** A member's read eligibility only moves on a reply,
  and the client sends nothing to an idle member, so a member that was behind at login and caught up afterwards stayed
  ineligible until the client's next IO to it. With the other members then down, a read skipped it, failed on the rest
  and returned `NO_QUORUM`. A read that fails now refreshes the members it found ineligible with a keep_alive and
  retries them once before failing.
- **A write that fails because its session ended reports `STALE_TERM`**, even when another leg failed differently.
  With one member down as the session ended, the legs came back `[STALE_TERM, STALE_TERM, REPLICA_DOWN]` and the
  write reported the last one, so a driver that re-establishes the session on `STALE_TERM` never did. Reads already
  surfaced it (a fenced member's error ends the read at once).
- **A connection never binds back to an older session term.** Ring connections now record the term they were HELO'd
  at; an op with an older term fails `STALE_TERM` without being sent, on the ring and on the blocking path alike.
  Before, a leftover op of an ended session could re-bind a blocking connection to the old term, and the server
  would stamp that term on the new session's ops.
- **A full-size blocking read above the default payload no longer fails.** The blocking connection parsed replies with
  a fixed bound sized for a 512 KiB payload at 512 B blocks. On a volume with a larger `max_tx` (block_mgr2 advertises
  1 MiB), a read over 512 KiB without a ring was refused as malformed by every member and failed `NO_QUORUM`. The
  bound now follows the volume's geometry (`wire_client::set_body_max`, set before each op), never below the old one.
  Production reads go on the ring; this path runs only for a call without a ring or past 64 queues per member.
- **A full-size read reply from a member the login did not run through no longer drops the connection.** Only the
  member the client logged in through learned the volume's `max_tx` and block size from `login_rsp`; every other
  member's ring connections parsed replies with the default payload (512 KiB) and no room for a read reply's extent
  table. A read of `max_tx` bytes served by such a member was refused as malformed framing: the connection was reset,
  its pending ops failed, and the read moved on to another member. With the login member down, every full-size read
  failed `NO_QUORUM` (EIO). The client now hands the login's geometry to every member (`craft_replica::
  set_volume_geometry`), and to a member `replace_member` swaps in. Found by block_hammer's `resync_kill_under_io`.

### Added
- **A poll reply says how long since the responder last heard from the client.** `poll_reply::client_quiet_ms`
  (wire: `get_rs_commit_lsn_rsp::flags` bit `k_poll_rsp_client_quiet` and `client_quiet_ms`, in bytes that were
  reserved) is the milliseconds since the responder last took an op from the client of its session, saturating at
  `UINT32_MAX`; -1 when not reported. A leader asks this before it ends a session its own lease calls quiet: a
  client cut off from the leader alone still writes to and reads from the other members. The reply stays 48 bytes and
  `k_peer_version` stays 2: an older responder's reply reads as not reported, and an older requester ignores the
  bytes. The reference replicas don't report it (-1).

### Changed
- **A failed write is resolved at the next login, not during the session.** A sub-quorum write no longer fires the
  client-requested resolution round: the application gets the error, the slot pins the frontier, and overlapping
  reads are served as of just before it -- until the unresolved window passes the tracker's scan cap
  (`max(1024, 8 × max_inflight)` writes later), after which they fail `NO_QUORUM`. Nothing behind the slot is retired (overlay, tracker, the
  replicas' journals) until the next login: the session is expected to end, as the volume detaches on the error. The next login fills the slot from a live holder or declares it Empty
  (HomeBlocks `docs/craft/resync.md` §4.4-§4.5: mid-session verdicts raced in-flight acks). The resolution driver,
  its want watermark, the per-member resolution gates and the replace-member resolution hand-off are removed;
  `request_resolution` and the wire `resolve` op stay for compatibility.
- The TCP transport drops the connection on a send failure that left part of a frame on the socket, so a partially
  sent frame is never followed by the next message's bytes. A failure before any byte went out (for example, no
  free SQE) keeps the connection.
- The in-memory reference cluster's login resolves every unresolved slot up to its starting point.

### Fixed
- The RAFT reference replica refuses a fetched data slot whose payload isn't exactly its `len` blocks. A read
  indexes into a slot's bytes a page at a time, so a short payload from a peer read past it. The reply counts as
  no answer, not as evidence that the peer lacks the slot.

## 0.8.0

### Changed (breaking, peer plane only; craft_client's IO API is unchanged)
- **Peer wire v2** (ops 17-20 redefined; `wire::k_peer_version` = 2; see docs/wire.md "Peer plane (wire v2)").
  - Every peer request carries `peer_req_hdr`: version, partition id, the requester's RAFT term and session term.
    A responder refuses another partition or version (`invalid_argument`).
  - `get_rs_commit_lsn` replies with `poll_reply`: positions plus the responder's session term, fence term,
    journal floor and `snapshot_receiving`.
  - `fetch_data` takes inclusive dLSN **ranges** and a byte bound, and replies with at most one bounded reply's
    worth: `fetch_result{slots, next, reclaimed_below, session_term}`. Continue from `next`, or use the new
    `craft::peer::fetch_all`.
  - `JournalSlot` gains `term` (the session term the slot was written at; on the wire per slot).
  - `JournalSlot` gains `csums` (one CRC16 per LBA): a data slot may carry them (`fetch_slot_desc.csum_count`, a
    checksum section after the data). HomeBlocks needs them to index a fetched slot.
  - New status `reclaimed` (11) / `craft_error::RECLAIMED`.
- **One codec.** `craft::peer::encode_*` / `decode_*` now produce exactly the TCP payload (op header, then body) from
  the `wire.hpp` layouts; the private duplicate layouts are gone. Decoding refuses a wrong version, bad ranges,
  out-of-order descriptors and trailing bytes.

### Fixed
- **D7:** the reference replica's `fetch_data` handed out pointers into journal slots without holding them, so a
  truncate or verdict could free the bytes while the server serialized the reply. Slots now hold their bytes via
  `owned_data` (a reference, not a copy).
- **D8:** `CraftTcpPeer` held no lock while threads shared it, never checked a reply's request id, waited forever for
  a reply, and reported every error as INTERNAL. It now serializes round trips, matches request ids, bounds the
  wait (`op_timeout`, default 10 s) and maps statuses through `status_to_error`.
- **D9:** a fetch could not be bounded, so catching up a long gap failed every time once the reply exceeded `max_tx`.

### Migration (HomeBlocks)
- `craft_peer` signatures and `JournalSlot.term` changed; `encode_fetch_data_rsp` / `decode_fetch_data_rsp` now
  take and return `fetch_result`. HomeBlocks' `test_craft_journal_slot_wire.cpp` needs updating when it moves to
  0.8.

## 0.6.0

### Added
- **Mid-session member replacement (a replica move).** `craft::replace_member(client, old_id, backend)` swaps one
  member's backend while IO runs: no pause, no re-login. Every write whose dLSN is above the replace point J (the
  highest dLSN reserved when the new backend is published) reaches the new backend; the new member serves reads
  only once its own `commit_lsn` reaches J; replies, resolution credits and per-leg gates are generation-scoped so
  the old backend's late traffic never counts for the new one. Errors: `no_such_device` (unknown `old_id`),
  `invalid_argument` (null backend, or an id another member already holds). Not concurrent with login/logout.
- `craft::member_ids(client)` and `craft::backend_id(backend)`: the members' peer ids, in slot order.
- `craft::replace_tcp_member(cluster, old_id, endpoint)`: builds the TCP proxy for the new member (same volume,
  op timeout and the endpoint's credential). Returns null and leaves the cluster unchanged for an unknown `old_id`
  or an id another member holds. The replaced proxy stays owned by the cluster until the cluster is dropped.

### Changed
- `craft::backends(tcp_cluster_handle const&)` returns the backends **by value** (it was `const&`): the list can
  change under `replace_tcp_member`. Source-compatible for callers that copy or iterate it; a caller that kept the
  reference must keep the copy instead. `backends(local_cluster_handle const&)` is unchanged (`const&`): the
  in-process cluster has no replace.
- A read that finds no eligible member (or no quorum) now drives keep_alives, so a member that has caught up is
  admitted by the next read without a write, flush or probe.
- The resolution fold and read eligibility treat a write at or below a member's own `commit_lsn` as held by it.

## 0.5.0

### Added
- **Connection authentication (mutual CHAP, HMAC-SHA-256).** Wire ops 21-24 (`AUTH_START` / `AUTH_CHALLENGE` /
  `AUTH_PROOF` / `AUTH_RESULT`) and statuses 8-10 (`NOT_EXPOSED`, `STALE_CREDENTIAL`, `AUTH_FAILED`); spec in
  `docs/wire.md` "Authentication", admission and rotation in `docs/transport.md`.
- `craft/auth.hpp` + the `craft_auth` component (links `openssl::crypto`): `compute_proof`, `make_nonce`,
  `proofs_equal`. Client and server hash through it.
- `replica_endpoint::credential` (`auth_credential { username, password }`). When set, every connection to that
  replica -- the blocking admin connection and each on-ring data connection, including reconnects -- completes
  AUTH and verifies the replica's proof before LOGIN / HELO, and never falls back to an unauthenticated one.
  Unset means no AUTH, which only a non-enforcing replica (the reference server) admits.
- A refusal (`NOT_EXPOSED` / `STALE_CREDENTIAL` / `AUTH_FAILED`, `INVALID_ARGUMENT` -- reported as `AUTH_FAILED` --
  or a bad replica proof) is final for the credential: every connection to that replica stops reconnecting and
  fails fast until the cluster is rebuilt with new attach info, and `login` returns the refusal as soon as the
  refusing members leave no quorum. Any other non-OK AUTH status fails only that attempt. An unusable local
  credential (empty, or a username over 64 bytes) fails the same way without connecting.
- A connect-phase failure on the on-ring path (connect, AUTH, or a failed HELO exchange) is now reported as
  `REPLICA_DOWN` rather than `timed_out`: the op was never sent, so it counts toward a write's provably-Empty
  verdict and a read fails over past it. A HELO the replica rejects keeps its status (e.g. `STALE_TERM`), as on the
  blocking path; a read fails over past a HELO `NOT_LEADER`, which only a member refusing to bind sends.
- `status_to_error` maps statuses 8-10 on a non-AUTH reply to `timed_out` (a protocol violation, classified like a
  lost reply). `to_wire_status` maps the AUTH errors to them; a server sends them only on AUTH replies.
- `craft_error::NOT_EXPOSED`, `STALE_CREDENTIAL`, `AUTH_FAILED`. A read fails over past them. Like `STALE_TERM`,
  they never count toward a write's provably-Empty verdict: the volume may have been handed to a successor that
  holds the slot.

### Changed
- OpenSSL 3 is now a dependency.

### Fixed
- On-ring connection: a connect that failed after the recv pump was armed (HELO rejected, or a failed HELO send)
  left the pump's recv in flight, and the next reconnect freed its frame under it (use-after-free). The socket is
  now `shutdown()` on failure, and the pump is reclaimed only once it has finished.

## 0.3.0

### Changed
- **BREAKING -- multi-queue (blk-mq) rings: the ring travels with the verb; `prepare_for_async` is gone.**
  Every mid-session verb now has an async overload taking the caller's io_uring right after the handle (the
  ublk parameter order): `write(c, q, ...)`, `read(c, q, ...)`, `flush(c, q)`, `drive_keepalives(c, q, ...)`.
  The ringless forms remain and are the blocking tier (transport-internal completion: reference-model pool /
  session-mgr thread). A driver with `nr_hw_queues` rings calls the async verbs concurrently, each queue
  thread passing its own ring: the TCP proxy keeps one lazily-opened `craft_async_conn` per (ring, replica) --
  the transport.md `nr_hw_queues x N` connection grid, each data socket HELO-bound at the shared term, each
  with its own `request_id` space -- selected by a lock-free ring-pointer scan (append-only slot table; the
  registration mutex is off the steady-state path). AFFINITY IS THE CALLER'S CONTRACT, as with a raw io_uring:
  a ring is passed only from the thread that owns and reaps it, so each connection stays thread-confined by
  construction and `craft_async_conn` keeps its no-locks design. One op's whole leg chain (broadcast legs,
  read failovers, the keep_alives/resolutions it spawns) rides the ring it was called with. Internally
  `craft_replica`'s mid-session verbs take a leading `::io_uring* q` and the `prepare_for_async` virtual is
  removed; the mem model takes the ring per call (no stored ring). Ordering contract (unchanged in spirit,
  now per queue): login happens-before any queue's first verb; all queues quiesce and exit their rings before
  logout / teardown.
- `max_inflight` (make_client) documented as the AGGREGATE in-flight bound across all queues -- a blk-mq
  driver passes `nr_hw_queues x queue_depth`.
- Migration note: `drive_keepalives(c, 0)` with a LITERAL zero exclude index no longer compiles (0 converts
  equally to `std::size_t` and a null `::io_uring*`). Write `std::size_t{0}` or pass a ring. Rings are
  remembered by address for the client's whole life: every ring passed must outlive the client.
- Keep_alive / resolution single-flight stays per-member CLIENT-WIDE, not per queue (liveness needs one
  keep_alive per member); whichever queue wins a leg fires it on its own ring.

### Added
- `craft_cluster_server::connections_accepted()` (test observability): witnesses the connection grid --
  `nr_hw_queues x N` data sockets + the 1 admin LOGIN socket.
- Multi-queue tests: `CraftAsyncMem.MultiQueueWriteReadRoundTrip`, `CraftAsyncMem.BlockingTierCoexistsWithRings`,
  `CraftAsyncTcp.MultiQueueGridOverTcp` -- Q threads x Q rings driving one shared client, data verified per
  queue, dLSN density and the grid's socket count asserted.

## 0.2.0

### Changed
- **Task currency: `exec::task` -> `sisl::async::light_task`** (`async_result`/`async_status` aliases flipped in
  `craft/types.hpp`). The verbs are now co_await-able from ANY coroutine -- a ublk driver's `disk_task` awaits
  them directly, no shim/detach/rendezvous. THREADING CONTRACT (now explicit on the verbs and
  `prepare_for_async`): the awaiting coroutine resumes on the thread that completes the op -- the bound ring's
  reap thread after `prepare_for_async`, else a transport-internal thread (reference-model pool / session-mgr).
  The old scheduler hop-back that `exec::task` could theoretically provide is gone; nothing used it (every site
  suppressed it with `inline_scheduler`). Blocking callers keep `sisl::async::sync_get`. Fire-and-forget legs
  (`fire_keepalive`/`fire_resolution`/`late_write`) launch via the explicit `.detach()` member.

## 0.1.1

### Added
- `craft_async_conn::resolve`: the client-requested resolution round rides the on-ring data connection once
  `prepare_for_async` primes the ring (it fires from the write path's failure branch -- the ring thread -- so
  the blocking hop would stall the reactor). Replies demux by `request_id` like every data op, so the slow
  leader round costs the in-flight IOs nothing. The blocking path remains only for the no-ring tier.
- `craft_session_mgr`: ONE process-wide admin thread shared by every `CraftTcpReplica`, replacing the
  per-proxy worker (a 50-disk RAID0 at N=3 would otherwise idle 150 threads). Refcounted, not a leaky
  singleton: the thread retires when the last proxy in the process drops, and a later attach mints a fresh
  one. Proxy `shutdown()` drains via a FIFO fence instead of a join; the detached-leg self-destruction edge
  (the old UB-adjacent detach backstop) is now memory-safe -- the thread co-owns its queue state.
- Connect deadline: `craft_conn::connect` is ALWAYS bounded (non-blocking connect + poll; default
  `k_connect_timeout` 2s, or the proxy's `op_timeout` when set). A peer silently dropping SYNs fails at the
  deadline instead of parking the shared session-mgr thread for the kernel's ~2min retry window -- which
  would stall every disk's admin plane, not one proxy's.

### Changed
- On the no-ring tier every proxy's blocking legs serialize FIFO on the shared session-mgr thread, so
  ack-at-quorum degrades to FIFO completion order there -- acceptable for the shim/test tier, irrelevant
  on-ring where write/read/keep_alive/resolve all fan out on the caller's io_uring.

## 0.1.x
- Initial commit

### Added
- Client-requested resolution round (the design's client-request `SyncRSCommitLSN` trigger):
  `craft_replica::request_resolution(hdr, upto)` + the wire `RESOLVE`/`RESOLVE_RSP` ops (13/14). A failed
  (sub-quorum) write BROADCASTS the request to every member (the client cannot know who leads mid-session),
  at most one outstanding per peer -- the keep_alive collapse -- with failed dLSNs CAS-maxed into one want
  watermark, so a burst of failures never sends one request each. The current leader fills each unresolved
  slot <= `upto` from a holder or verdicts it Empty (quorum-lacks evidence); non-leaders answer NOT_LEADER
  (a real replica may forward instead) and leave the want for the leader's leg. The client retires the
  covered slots off the verdicts (`dlsn_tracker::retire_upto` + `read_route_map::note_filled`), releasing
  the commit frontier without waiting for re-login. Replicas REJECT a late write into an Empty-verdicted
  slot (reconciliation: Empty beats data), so a voided write fails deterministically on its own ack path.
- On-ring TCP transport (`craft_async_conn`): the async data path submits socket ops on the caller's io_uring
  (QD>1), with replies demuxed by `request_id` through a single persistent recv pump; bound via
  `craft::prepare_for_async`. Sends are serialized per connection to keep the framed stream intact.
- `craft_reference_tcp_srv`: a standalone per-replica server (one process = one replica) for a real
  multi-process TCP cluster, with read/write trace logging (base module; `-v trace`).
- `wire::framed_body_max(payload, lba)`: the single-sourced transport body bound.

### Changed
- `craft_replica::write` returns the replica's `lsn_pair` and `read` returns `read_result{extents, lsns}`:
  every IO response piggybacks `{commit_lsn, last_append_lsn}` (as the wire always did), and the client feeds
  them to its router -- the reclaim floor / Missing-map recovery now advance off ordinary writes and reads,
  not only keep_alives. (`advance_synced` gained a lock-free monotonic pre-check to keep ack paths cheap.)
- Wire `login_req` now carries `volume_id[16]` ahead of `client_token` (the design's
  `login(client_token, vol_id)`), mirroring `helo_req`; `craft_tcp_client::login(volume_id, token)`. The
  cluster reference server verifies the id; the standalone single-volume server accepts any.
- `max_tx` is the volume's IO **payload** (data only), advertised to drivers. The transport bounds a message
  body at `framed_body_max` (payload + a read reply's extent table), so a full-payload read still parses.
