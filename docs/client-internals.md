# craft_client: dLSN tracking, the read horizon, and the split read

This directory holds the reference CRAFT client and the ublk driver above it. The model under
`../model/` is a temporary backing store; `craft_client`, `dlsn_tracker` and `when_quorum` are the pieces
meant to graduate to production once a network shim replaces the in-memory `volume_handle`.

Everything hard about the client lives in one place: **which version of a block may a read see, and how
does that follow from writes that are still in flight?** `dlsn_tracker` answers it. This doc is the map.
The second thread running through it is what the client is allowed to *conclude* from a peer's answer --
an ack, a deterministic reject, and a timeout are three different epistemic states, and conflating the last
two is divergence.

Design source: `HomeBlocks.wiki/CRAFT-Design.md`, sections *Write, Commit, Read, and readLSN protection*,
*Two-sided read safety*, and *Split reads*.

---

## The pieces

| | |
|---|---|
| `dlsn_tracker` | The whole state machine. Assigns dLSNs, tracks each slot's fate, derives the commit frontier and the read horizon. |
| `sisl::StreamTracker<dlsn_slot>` | The spine, keyed by dLSN. Two `AtomicBitset`s (created / completed) over a flat slot array. Same primitive `home_log_store::m_records` uses. |
| `resolution_gate` | A re-armable event. Only the pathological read paths ever wait on it. |
| `when_quorum` | `sisl::async::when_quorum` (lives in sisl now, beside `when_all`). Fan-out that resumes at the quorum'th ack and leaves the stragglers running detached. Sibling of `sisl::async::when_all`; same `value_awaitable` latch with each child launched via `light_task::detach()` (self-owning fire-and-forget), different firing rule. |
| `craft_client` | Broadcast, quorum tally, login/redirect. Owns a `dlsn_tracker`. |
| `MemTransport` (`../model/`) | The wire, and throwaway. Owns the payload, decides deliverability, injects latency and the deadline. Not a client concern, but the write path crosses it. |

### Three numbers

```
   F   = frontier_       contiguous RESOLVED prefix.  == client_hdr.commit_lsn, == journal reclaim floor
   Ha  = highest_acked_  highest quorum-acked dLSN
   H   = read horizon    per-read (and, when they disagree, per-block)
```

The load-bearing trick is what the tracker's *completed* bit means. It means **resolved**, not "acked":

```
   slot_outcome::acked  ─┐
                         ├──> resolved  ──> completed bit set  ──> F may advance past it
   slot_outcome::empty  ─┘

   slot_outcome::in_flight ─┐
                            ├──> unresolved ──> bit stays clear ──> F PINS here
   slot_outcome::failed    ─┘
```

Which buys the invariant **every slot ≤ F is resolved**. So "is anything unresolved at or below `H`?"
collapses to `F < H`, and the common read is two atomic loads. It also means a failed write pins `F`
automatically -- which is exactly the `commit_lsn` the client is supposed to piggyback, since commit must
not pass a slot the leader has not yet filled or Emptied.

---

## A write

```
 craft_client::write(addr, len, data)
        │
        │  ┌──────────────────────────────────────────────────────────────────┐
        ├─►│ tracker.reserve(addr, len)                                       │
        │  │   d = next_dlsn_.fetch_add(1)          ← dense, monotonic        │
        │  │   StreamTracker.create(d, {addr,len,in_flight})                  │
        │  │       payload ─► set active bit  (release; see note below)       │
        │  └──────────────────────────────────────────────────────────────────┘
        │        MUST happen-before the broadcast: any replica that can hold
        │        this slot implies a concurrent read's scan can already see it.
        │
        ├─► async_write(replica[0], hdr{term, F, -1}, d, addr, len, data) ─┐
        ├─► async_write(replica[1], ...)                                   ├─ when_quorum
        ├─► async_write(replica[2], ...) ─────────────────────────────────┘
        │
        │   resume at the QUORUM'th ack, or when every child has finished
        │     acks ≥ quorum ......................... outcome = acked   (stragglers run on, detached)
        │     acks < quorum, every replica rejected
        │                     deterministically ..... outcome = empty   (provably absent set-wide)
        │     acks < quorum, otherwise .............. outcome = failed  (some replica MAY hold it)
        │
        │  ┌──────────────────────────────────────────────────────────────────┐
        └─►│ tracker.resolve(d, outcome)                                      │
           │   StreamTracker.update(d, ...)                                   │
           │       outcome ─► set completed bit if resolved  (release)        │
           │   if acked:  CAS-max highest_acked_         (release; RMW chain) │
           │   if resolved: advance_frontier()                                │
           │       F' = min(completed_upto(F+1), next_dlsn-1);  CAS-max F     │
           │       every kTruncBatch: StreamTracker.truncate(F)               │
           │   gate.signal()                                                  │
           └──────────────────────────────────────────────────────────────────┘
```

Note the resolve ordering: the outcome and the completed bit are published **before** `highest_acked_`.
Because `highest_acked_` is only ever raised by a CAS (never a plain store), every publication of `Ha`
joins one release sequence, so a reader that acquire-loads *any* later `Ha` also sees the outcome of
every slot ≤ `Ha`. That is what lets the read path trust `acked` without further synchronization.

The write path never takes a mutex around an STL container. `StreamTracker`'s `shared_mutex` is taken
*shared* by `create`/`update`/`completed_upto`; only `truncate` (throttled to one per 512 resolves) and
an array resize take it exclusively.

### A non-ack is not one thing

```
  invalid_argument  the peer evaluated the request and refused it   ─┐ DETERMINISTIC:
  REPLICA_DOWN      the transport never delivered it                ─┘ it provably did not append

  timed_out         the reply outran the deadline. The peer MAY have appended it -- and in the
                    model it later does. Never deterministic; an RPC deadline is not a rollback.
  STALE_TERM        we are deposed. The client that replaced us may hold real data at this dLSN,
                    so "nobody holds it" is false.
```

Only a **unanimous** deterministic reject yields `Empty` (`refused == replicas_.size()`): then no replica
holds the slot, it is a permanent no-op, and the frontier may pass over it. A subset proves nothing and
degrades to `failed`. Counting a timeout here would advance `F` past a dLSN a peer later applies, which is
divergence. In every other respect all non-acks are equal.

A `failed` outcome is **resolved at the next login, not during the session**. The application gets the error (in
production XFS then goes offline and the volume is detached), the failed slot pins the frontier `F`, and reads that
overlap it keep being served as of just before it (see *Why per-block*). The client sends no resolution request.
The next login decides the slot under the login fence: if a live member holds it, it is filled everywhere (the
write completed late). If nobody holds it and it is the last slot, the login's starting point is below it and the
dLSN is reused; a hole below later writes is declared Empty instead, and the later writes keep their data.

**The bound.** While the slot is unresolved, nothing behind it is retired: `F` stops, so do the overlay fold, the
tracker's truncation and the `commit_lsn` / `all_committed_lsn` the client sends, and every replica's journal keeps
growing with each write. Overlapping reads are served as of just before the slot only until the unresolved window
passes the tracker's scan cap (`max(1024, 8 × max_inflight)` writes later); after that every read overlapping it fails
with `NO_QUORUM`. That is acceptable because the application detaches the volume on the write error (XFS goes
offline), so the session ends after the I/Os already queued. The client does not enforce that itself.
The `request_resolution` verb and the wire `resolve` op still exist for compatibility but are no longer used by
the client. Background: HomeBlocks `docs/craft/resync.md` §4.4-§4.5 (mid-session verdicts raced in-flight acks).

### Where a write actually goes

```
 craft_client::write                      KEEPER. Copies ZERO bytes: sg_list passes descriptors.
   └─ when_quorum(N tasks, quorum())      KEEPER. Resumes at the quorum'th ack.
        │
  ══════╪═══ SHIM BOUNDARY ═══ homeblocks::async_write(volume_handle) ─► craft_replica* ═══
        │
        └─ MemCraftReplica::write         1-line delegation. Copies nothing.
             └─ MemTransport::send_write  ─────────────────────── THE WIRE (throwaway)
                  1. is_up && write_allowed?  no ─► REPLICA_DOWN ("I never delivered this")
                  2. take_payload(sg_list) ─────► ★ THE ONE BYTE COPY ★  before any suspension
                  3. plan_delivery: delay vs op_timeout
                       delay = 0        ─► co_await after(0)   ← STILL hops. Never inline.
                       delay < timeout  ─► co_await after(delay)
                       delay ≥ timeout  ─► run_after(delay, late do_write) on a service thread
                                           co_await after(timeout); return timed_out
                  └─ MemCraftReplica::do_write ───────────────── THE SERVER
                       journal_[d] ADOPTS the buffer (no second copy)
                       apply_up_to(hdr.commit_lsn) ─► index_, strictly in dLSN order
```

**The payload contract** (`craft_replica::write`, `lib/craft/craft_replica.hpp`): a replica op MUST consume
`data` before its first suspension point. `when_quorum` resumes at quorum and leaves stragglers running, so
the caller may recycle its IO buffer once every op has been *started*. The asymmetry is what makes early
return sound: the buffer must outlive every **send**, but only a quorum of **replies** is awaited. A real
transport satisfies this by construction -- issuing the RPC serializes into its own send buffer.
`MemTransport::take_payload` is that serialize, and it is the only place bytes are copied on the write path.
When the network shim replaces `MemTransport`, the copy goes with it. **But this is a requirement we impose on
the transport, not a property of the universe** -- see *What the transport must provide*, requirement 6.

**The reply is the coroutine's return value, not a message.** `send_write` `co_return`s the status, so the
transport frame is on the return path, but there is no response hop and therefore no place to inject
reply-side latency, loss, or reordering. `delay` models the request leg only. The one exception is the late
delivery above, which calls `do_write` from a service thread and discards its status -- correct, since the
caller already gave up.

---

## A read

```
 craft_client::read(addr, len, dest)
        │
        │  ┌──────────────────────────────────────────────────────────────────┐
        ├─►│ tracker.plan_read(addr, len)                                     │
        │  ├──────────────────────────────────────────────────────────────────┤
        │  │ (1) F = frontier_ ; Ha = highest_acked_        two atomic loads  │
        │  │     F ≥ Ha ?  ──yes──► ONE segment @ max(F,Ha).  done.           │
        │  │                        nothing unresolved ≤ H exists.            │
        │  │        │no                                                       │
        │  │        ▼                                                         │
        │  │ (2) enumerate the UNRESOLVED slots in (F, Ha]                    │
        │  │       chain completed_upto(h) ─► first non-completed idx ≥ h     │
        │  │       cost is O(#unresolved), NOT O(Ha-F)  ← straggler immunity  │
        │  │     none overlaps [addr,len) ? ──yes──► ONE segment @ Ha. done.  │
        │  │        │no                                                       │
        │  │        ▼                                                         │
        │  │ (3) per-block winner pass, ASCENDING dLSN over [umin, Ha]        │
        │  │       acked slot      ─► clears every block it covers            │
        │  │                          (highest dLSN wins per LBA: it          │
        │  │                           supersedes everything beneath it)      │
        │  │       unresolved slot ─► records itself on blocks still clear    │
        │  │                                                                  │
        │  │     ustar[b] = lowest unresolved slot covering b that sits       │
        │  │                above every acked slot covering b   (or none)     │
        │  │                                                                  │
        │  │       H_b = ustar[b] < 0  ?  Ha  :  ustar[b] - 1                 │
        │  │                                                                  │
        │  │     coalesce equal H_b into contiguous segments                  │
        │  └──────────────────────────────────────────────────────────────────┘
        │
        │   one segment                      several segments (the SPLIT READ)
        │        │                                    │
        │        │                       sisl::sg_iterator carves `dest`
        │        │                                    │
        ├────────┴────────────────────────────────────┼──────────────┐
        ▼                                             ▼              ▼
  async_read(leader, hdr, H,  addr, len, dest)   seg0 @ H_0     seg1 @ H_1   ...  (when_all)
                                                  ▼              ▼
                                             dest[0..n)     dest[n..m)
        │
        │   each replica fills its own slice in place: data extents, holes zero-filled.
        │   nothing to stitch -- only the byte count to return.
        ▼
      len
```

### Why per-block, and why that means no stalling

A replica serves, per LBA, the highest-dLSN version ≤ `H`. So an unresolved slot is only dangerous on
blocks where **no later acked write shadows it**. Reading block `b` at `H_b = ustar[b] - 1`:

* exposes no unresolved write -- nothing unresolved remains at or below `ustar[b] - 1` for that block; and
* hides no acked write -- the highest acked slot `A_b` covering `b` satisfies `A_b < ustar[b]`, so `A_b`
  is still visible.

Both halves matter, and they are the two violations the design names. Serving an unresolved write breaks
**read stability** (it may later be `Empty`'d, and the next read would regress). Hiding an acked write
breaks **read-after-write** (the app already waited on that ack). A single `H` sometimes cannot do both:

```
     read [block 0, block 1)          dLSN 0: covers blocks 0-1, UNRESOLVED
                                      dLSN 1: covers block 0,    ACKED

     block 0 ── winner at Ha=1 is dLSN 1 (acked)      ─► safe at H = 1
     block 1 ── winner at Ha=1 is dLSN 0 (unresolved) ─► must clamp to H = -1

     H=1  would surface dLSN 0 on block 1   ✗ read stability
     H=-1 would hide    dLSN 1 on block 0   ✗ read-after-write
     ─────────────────────────────────────────────────────────────
     split: [block 0] @ H=1  +  [block 1] @ H=-1     ✓ both hold
```

Because a safe `H_b` always exists (`ustar[b] > F`, so `H_b ≥ F`), **`in_flight` and `failed` fence
identically and neither ever blocks a read.** That is why there is no "wait for the write to resolve"
path in the common case, and why a failed write needs no leader resolution round before reads may
proceed over the range it touched. It only pins `commit_lsn`.

### The only paths that wait

`plan_read` suspends on `resolution_gate` in three pathological cases, and returns `NO_QUORUM` instead if
a `failed` slot is in the blocking set (nothing would ever wake it):

1. an index in `(F, Ha]` whose `create()` is not yet visible -- its range is unknown, so it fences
   conservatively; resolves in nanoseconds;
2. `Ha - umin` past the scan cap -- a write has hung;
3. the plan would fan out past `k_max_segments` (8 sub-reads).

The gate's `signal()` skips its allocation when nobody is waiting. That fast path is only sound because
`enter()` and `signal()` bracket their flag write and their state read with `seq_cst` fences -- a Dekker
interlock. Without it a resolver could read `waiters_ == 0` while a reader reads pre-resolve state, and
the reader would sleep forever.

---

## Read routing: the per-member overlay

The tracker decides *which version* a read may see (the per-block horizon `H_b`); the router decides *which
replica can actually serve it*. Without the second half, `read()` unicasts to the leader, and a leader that
missed an acked write serves a stale version -- write `0xbb`, ack at quorum on the two followers, read back
`0xaa`. The server cannot catch this itself: a replica that missed a *suffix* of writes has
`last_append_lsn` frozen and does not know the write exists. So the client routes, from its own record of
who acked what: `read_route_map` (`read_route_map.hpp`).

It is the **same overlay a replica uses** to route a read between its journal-tail and its applied index,
generalized from 2 tiers on one node to N members. Both tiers split at the commit frontier `folded`:

```
   server (one node)                          client (read_route_map, N members)
   -----------------------------------        -----------------------------------------------------
   journal-tail overlay (commit_lsn, H]  ->   ABOVE folded: per-dLSN HOLDER BITSET   sisl::StreamTracker
   applied index        (<= commit_lsn)  ->   BELOW folded: per-member MISSING MAP   boost::icl interval_map
   route: journal vs index, max D <= H   ->   route: WHICH members hold every winner <= H over the range
```

**Above `folded`** (the live `(folded, Ha]` window) the overlay is a `sisl::StreamTracker<route_slot>` keyed
by dLSN -- the **sibling of `dlsn_tracker`**, reusing its proven concurrent spine (shared-lock reads, `create`
at reserve, `update` at completion, `completed_upto`, `truncate`). Each slot carries the holder/completed
bitsets; its per-write updates are allocation-free bit-ORs, which is why the churny recent window stays here
rather than folding into an interval structure on every write. It also handles the horizon clamp and
stragglers precisely: a not-yet-acked member is simply absent from the holder set.

**Below `folded`** each member has a `boost::icl::interval_map` keyed by byte range -- the CRAFT design's
**per-replica Missing map** (`docs/craft/rpcs.md:82-83`: an eligible replica has "no Missing slot `<= H`
overlapping the range"). Eligibility below the frontier is one **LBA-overlap** query, so a member missing
block X still serves reads of block Y. That is the whole point: the map replaced a per-member scalar floor
that, once a member missed *anything*, excluded it from *every* sub-frontier read -- for N=3 that could make
a read of a block **all three members hold** return `NOT_ELIGIBLE`. Alongside the map, `synced[i]` is the
client's model of member `i`'s `commit_lsn` (the `Synced >= L` baseline, seeded to the login dLSN `L`,
advanced only by the deferred recovery hook below).

**Fold is ascending, and records misses on fold -- not on completion.** A missed write is applied to the
interval map only when it folds, in ascending dLSN order, because clear-on-supersede is order-sensitive:
"member holds the latest folded write on this block -> `erase`; missed it -> `set`". Completions arrive out
of order, so a durable-but-non-universal completed slot is handed to the fold through a small `pending_`
queue (self-contained `{dlsn, held, addr, len}`, pushed **before** the slot's completed bit is set, so a fold
that later sees the dLSN complete is guaranteed to see the entry). Universal (all-ack), Empty (no-ack), and
sub-quorum (never a winner) slots hand off nothing -- so **healthy writes touch no interval map**, and a
healthy fold is lock-free: an atomic frontier advance gated by a `pending_hint_` watermark, no map, no lock.
Only a fold that must apply a miss (fault time) takes the `map_mu_` exclusive. This is also why the
`when_quorum` hook reports **every** child, not just acks: the fold needs to know when all children finished
before it decides a member missed the write, so a healthy straggler that acks just after quorum is not stuck.

**Eligibility** of member `i` for a read `[addr,len]` at max horizon `Hmax` is three conditions: (a)
`synced[i] >= L` (filled to the login baseline; vacuous until recovery advances it); (b) **below the
frontier**, no Missing byte-range overlapping `[addr,len]` (`intersects(miss[i], ...)` under a shared lock --
the per-block query); and (c) **above the frontier**, it holds every **durable** overlay slot in
`(folded, Hmax]` overlapping the range. A slot with fewer than `quorum` holders is a sub-quorum / failed
write -- never a block's winner -- so it is skipped in (c). That skip is load-bearing: without it, a failed
write that only the leader journaled makes a perfectly serveable read `NOT_ELIGIBLE` when the winner's ack
straggles elsewhere. Among durable slots (c) is still the "holds every overlap" superset rather than the
minimal per-block winner; safe (any two quorums intersect, so for N=3 a common holder always exists), with
per-block gating *above* the frontier left as a refinement -- below it, the map is already per-block.

**Routing + failover** (`read()`): fold to the current frontier, then try eligible members from a **rotating
start**. A CRAFT read has no leader affinity -- any eligible replica serves it at the horizon -- so starting
every read at the leader would pile all read load on it; the rotor advances to the peer after the one it
picks, so successive reads round-robin across eligible members. It is a `thread_local` (like ublkpp's RAID1):
each ublk queue thread rotates its own reads, so there is no shared atomic and no cross-queue coordination,
and the aggregate still spreads evenly. A holder that is down, times out, refuses AUTH, or answers HELO
`NOT_LEADER` fails over to the next eligible one; any other error (`STALE_TERM`) is the client's to surface. No
eligible member serves it -> `NOT_ELIGIBLE`; holders existed but all failed the transport -> `NO_QUORUM` -- in both cases only after the members first found ineligible were refreshed with a keep_alive once and retried. Never a silent stale read. `dest` is filled in
place, so a failover re-issues the same plan into the same buffer -- **no payload copy** (only the iovec
descriptors are copied per attempt).

**Bounding.** Healthy, every write reaches all members, records no miss, and its slot is batch-truncated once
folded, so the overlay hovers near empty and the interval maps stay empty. A missed write folds into the
misser's map once complete -- and a down/refusing member completes *immediately*, so its misses land promptly
even under a sustained fault. Each map is bounded by that member's coalesced missing byte coverage (icl
merges adjacent ranges), and entries clear two ways: a later **non-universal** write to the range that the
member holds erases it (clear-on-supersede), and the deferred recovery hook below erases everything `<= C`. A
member that missed a block and then saw only **universal** rewrites of it (or none) stays over-avoided (safe,
never stale) until recovery or re-login -- because universal writes are skipped by the fold to keep healthy
writes lock-free, so they do not clear an earlier miss.

## Liveness: the keep_alive drive and the reclaim floor

`keep_alive` is CRAFT's commit carrier: it returns a member's achieved `{commit_lsn, last_append_lsn}` and
resets its session watchdog. The client uses it two ways.

**The reclaim floor.** Every IO response piggybacks the member's `{commit_lsn, last_append_lsn}`
(`craft_replica::write` returns an `lsn_pair`, `read` returns `read_result{extents, lsns}`), and the client
feeds each reply's `commit_lsn` to the router via `advance_synced(i, C)` -- from the write legs, from the read
it served, and from every `keep_alive` (`flush()` broadcasts one to each replica). `synced[i]` is the client's
model of member `i`'s applied watermark, so `all_committed = min(synced)` -- stamped into
`client_hdr.all_committed_lsn` -- is the set-wide journal reclaim floor, and it now advances off ordinary IO
with no keep_alive round required. `advance_synced` keeps the ack path cheap with a lock-free monotonic
pre-check (no news = one atomic load). Being the MIN, a member with a hole (its `commit_lsn` stalls just below
the hole) correctly pins the floor down, holding the journal a peer still needs to resync from; a member never
heard from sits at the login baseline, pinning it there.

**Timer-less keep_alive, driven off IO + idle.** Rather than run a dedicated timer, the client drives
`keep_alive` off the events it already has: a **read** touches one leg, so it fires a `keep_alive` at every
OTHER leg (`drive_keepalives`); a **write** broadcasts to all legs, so it drives none; and the ublk adapter's
**`probe_tick`** (called when the queue is idle) drives all legs. Every keep_alive is **fire-and-forget**
(`detach`), so it never delays the read/write ack -- a keep_alive to a slow or unavailable peer times out in
the background. The collapse is **one outstanding keep_alive per leg** (`ka_inflight_`): a busy read stream
tops a leg up again only once its previous keep_alive completes, never one-per-read. A member routed around --
the delayed leader in the failover smoke test -- shows `keepalives_served` climbing while `reads_served` stays
flat (both in the REST endpoint).

**`logout`.** Explicit, term-fenced session teardown: the leader commits an `InternalLogout` that clears the
session on every replica, so any later IO from this (now stale) client is fenced with `STALE_TERM` without
waiting for the next login's term bump. Best-effort; a fresh login re-establishes a session.

## What is NOT here yet

**Recovery of a behind member (wired, dormant).** `advance_synced` is fed by the broadcast `keep_alive` above,
so a member's `synced[i]` tracks its `commit_lsn` and its Missing entries `<= C` are erased under `map_mu_`.
But that erase is dormant until **server-side resync** fills the member's holes: a laggard's `commit_lsn`
stalls just below its first hole, so nothing at or above it clears until resync fills it. Resync is
peer-to-peer, not a client responsibility. Until it lands a member is over-avoided for the specific blocks it
missed (bounded; cleared by supersede or re-login meanwhile).

**Per-block eligibility above the frontier.** Rule (c) gates on the whole range at `Hmax`, so a member behind
on any overlapping *live* (above-frontier) write is routed around even for a read whose winners it all holds.
Gating per block (per segment at its own `H`) would relax that. Below the frontier the map is already
per-block; this is the remaining coarse tier. Safe either way; it costs availability, never correctness.

Also outstanding, in rough order:

- the server-side **watchdog** the keep_alive drive is meant to reset (a deferred seam today,
  `mem_craft_replica.cpp`), and server-side **resync** (`SyncRSCommitLSN`) that makes the recovery erase above
  effective -- both are server/peer concerns, not client work (failed writes are resolved at the next login,
  see *A non-ack is not one thing*);
- re-login on `STALE_TERM` is the driver's: the client supports logging in again on live rings once it is quiet
  (`detached_legs`, see `client.hpp`), and ring connections HELO again at the new term. Holding IO, deciding
  whether to take the volume back, and re-issuing the held IO are ublkpp's craft disk;
- the client-side all-zero scan that picks the CRAFT zero-write form (the server does not re-scan a data
  write), plus ublk `DISCARD` / `WRITE_ZEROES` → a CRAFT zero write (empty `sg_list`);
- reply-side fault injection. The wire models the request leg only: `plan_delivery` conflates the round trip
  into one `delay`, and the reply is the coroutine's return value rather than a message. A peer that applies
  a write and then loses or delays its *reply* needs `request_latency` and `reply_latency` as separate legs.

---

## What the transport must provide

There is no transport yet, and picking one now would be fitting the peg before we know the hole. Instead the
shim imposes the **weakest execution model any plausible transport could offer**, and whatever `craft_client`
needs in order to survive it becomes a requirement we can shop for. This section is that list. It is the
output of the exercise, not an input to it.

`MemTransport` therefore refuses to be convenient. It completes **no** op inline with its submit, dispatches
completions from per-replica pools of service threads so replies to one broadcast land **out of order and on
different threads**, and lets K client threads drive one `craft_client` at once. A comfortable shim -- one whose
fan-out runs sequentially on the issuing thread, whose `when_quorum` never suspends, whose stragglers never race
anybody -- teaches the client nothing.

| # | requirement | why the client needs it | who checks |
|---|---|---|---|
| 1 | A reply may arrive on **any** thread, never the issuer's | `sisl::async::light_task` resumes wherever the RPC completed (inline, no scheduler). Nothing in the client may capture a shard key across a `co_await`. | the service pool |
| 2 | Replies to one broadcast arrive in **any order** | `when_quorum` resolves on the quorum'th ack, whichever peer that is; the rest keep running detached. | K > 1 service threads |
| 3 | **One client, many caller threads** | ublk picks a queue by CPU, not by LBA, so every queue thread shares one partition's dLSN space. | `N3_ConcurrentWritersFromManyThreads` |
| 4 | A peer that **times out may still have applied** the write | Counting it as a deterministic reject resolves the slot `Empty` and advances `F` past a dLSN a replica later applies. Divergence. | `ClearingADelayLeavesAMissingSlotThatDrains` |
| 5 | `REPLICA_DOWN` means **"I never delivered it"** | Only the transport can say that; a down server cannot answer for itself. It is what lets the client count it as a deterministic reject. | `N3_AllReplicasRefuseResolvesEmptyAndReleasesTheFrontier` |
| 6 | **Either** serialize `data` before suspending, **or** signal when the send completes | The client acks at quorum with stragglers in flight, so the caller's buffer must outlive every *send* while only a quorum of *replies* is awaited. | `N3_StragglerWriteLandsIntactAfterTheClientReturned` |
| 7 | The reply must be **reapable as a CQE on the issuing queue's ring** | The ublk per-IO coroutine may only be resumed by its own queue thread (see #1: the client migrates coroutines by itself). The on-ring transport submits its socket ops on that queue's io_uring, so the reply is a CQE `run_queue_loop` already reaps on the queue thread. | the ring-taking async verbs + the on-ring transport |

Requirement 7 is what the driver is built around, and the on-ring transport now satisfies it directly. Each
replica leg submits its socket op -- an `IORING_OP_SEND` / `RECV` (TCP), or a timer `IORING_OP_TIMEOUT` (the mem
reference) -- on the ublk queue's OWN ring, tagged with a managed `sisl::async::cqe_state`. So the reply is a
CQE `run_queue_loop` already reaps on the queue thread, resuming the leg there; the whole completion chain, up
to the per-IO worker's finish, runs on that one thread. The driver keeps no iomgr: ublkpp runs one OS thread per
hardware queue over that queue's io_uring, and that is the whole runtime.

An earlier cut, when a transport completed on a foreign pool thread, bounced that final hop back to the queue
thread through an eventfd + `POLL_ADD` standing in for a socket. The socket is real now and polled on the queue
ring, so the stand-in is gone: the per-IO worker resumes the ublk coroutine directly. This holds for EVERY
queue: each verb carries its queue's ring, the transport keeps one data connection per (ring, replica) -- the
`nr_hw_queues x N` grid -- and an op's whole leg chain submits and resumes on the one ring it was called with.
The `request_id` still indexes the reply's landing pad, per connection, which is what a ublk tag already is.

Requirement 6 is the one to watch, because the shim currently **grants it for free** and that is a choice, not
a fact. `MemTransport::take_payload` copies at issue, before any suspension, so today's client may recycle its
buffer the moment every replica op has been started. A transport that submits an async `SEND` from the
caller's pages (io_uring, `MSG_ZEROCOPY`, RDMA) **cannot** offer that: the wire is still reading those pages
until its send completion, and it would owe the client a signal saying so. libiscsi sidesteps the problem by
pushing the PDU out inline (`iscsi_service(ctx, POLLOUT)`) before it suspends, and by never acking early.

So when a transport is chosen, requirement 6 is a checklist item with exactly two acceptable answers:

```
   (a) the stub serializes into its own send buffer before its first suspension point
           -> today's contract holds unchanged, zero client work

   (b) the stub submits asynchronously from the caller's pages
           -> it owes a per-op send-complete signal, distinct from the reply, and
              craft_client must gate its return on  (all sends done) && (quorum acked)
```

Note the signal belongs on the **client stub**, not on `craft_replica` / `homeblocks::async_write`. That is the
*server* surface: by the time `CraftConnector` rematerializes an RPC onto it, the payload already sits in the
server's receive buffer and there is nothing to signal. The reason the distinction is easy to miss is that the
model **fuses** both roles into `MemCraftReplica` -- it is simultaneously the client's link and the server's
replica -- which is precisely the seam a real transport will occupy.

## Concurrency notes

* **Keyed on dLSN, never on thread.** `sisl::async::light_task` resumes on whatever thread completed the last
  replica's RPC (inline at completion -- there is no scheduler to hop back to), so a shard key captured before
  a `co_await` is a data race after it.
* **Stale reads only ever fence more.** dLSNs are dense, so every index in `(F, Ha]` was issued before
  `Ha` was published. A scanner may therefore walk that range and treat anything it cannot positively see
  as resolved *as* unresolved. A side index of in-flight ranges would not have this property -- it can be
  read as empty while an entry is concurrently being claimed, and nothing orders those two events.
* **The slot bit publishes the payload.** Two `shared_lock` holders establish no ordering between them,
  so a scanner reaches a slot only via its bit. `sisl::AtomicBitset` therefore sets bits with **release**
  and reads them with **acquire** (`safe_bits` in `bitword.hpp`); with relaxed ops the scanner has no
  acquire edge to the `addr`/`len` it just observed, which is a real data race -- the stress test reports
  ~12 of them under TSAN if you weaken the ordering. On x86-64 the ordering is free: `fetch_or` is already
  a locked RMW, and the acquire load and release store are plain `mov`s.
  Standalone `atomic_thread_fence` would be equally correct and **equally invisible to TSAN**, which does
  not model fences (GCC warns `-Wtsan`). Fence-based publication reports a false race on every scan, which
  gets suppressed, which then hides the real ones. Keep the ordering on the ops.
  > **Running TSAN today?** The `safe_bits` release/acquire change is still an unmerged sisl PR, so a local
  > checkout has the relaxed ops and `DlsnTracker.ConcurrentPlanAndResolveIsRaceFree` reports those 12 races
  > in `read_slot`. They are expected until that PR lands, and are unrelated to anything in this directory.
* **`outcome` is the only mutable field** in `dlsn_slot`; every access goes through `std::atomic_ref`.
  `addr`/`len` are written once, before the bit is set, so plain reads are safe once the bit is observed.
* **`when_quorum`'s results vector is readable IFF `acks < quorum`.** The latch fires on exactly two
  triggers: the quorum'th ack (stragglers may still be writing into `results`) or the last child finishing
  (nothing is). Fewer than `quorum` acks means the first cannot have fired, so the second did. The quorum
  path reads only the ack count. This is why the `Empty`-vs-`failed` decision, which needs every replica's
  error, lives on the sub-quorum path.
* **A completion NEVER resumes on the issuing thread.** Every op suspends on a `sleep_event` completed by one
  of the addressed replica's own server threads, even at zero injected latency, because no real transport
  delivers a reply inline with its submit. Each replica has its own pool (`--num_threads`, per replica), so it
  may reply to two of its own requests out of order, and different replicas are independent. Reordering across
  peers is what quorum depends on.
* **The per-IO worker resumes the ublk coroutine directly, on the queue thread.** With the on-ring transport
  every reply CQE is reaped on the queue's own ring, so `run_craft_io` finishes on the queue thread and resumes
  the parked per-IO `cqe_state` in place -- no cross-thread hand-off, no eventfd. This is correct only because
  the transport completes on that thread (requirement 7), which holds per queue: a verb submits its whole leg
  chain on the ring it was passed, so no queue's completion ever lands on another's thread. (`resolve()` still
  ends in `gate_.signal()`, which resumes a suspended reader inline on the resolving thread -- the queue thread
  of whichever queue drove that resolution.)
* **The driver's completion path takes no lock and allocates nothing.** The per-IO `cqe_state` lives in the
  tag's pre-reserved pool, so its pointer is stable; the direct resume is a plain store of the result plus a
  `coroutine_handle::resume()` on the queue thread -- no landing-pad cell, no MPSC queue, no `std::function`
  allocation, no mutex.

### Where the locks are

Nothing under `client/` declares a mutex of its own. The client-side locks a 4 KiB write to three replicas
touches are all `sisl::StreamTracker`'s internal `shared_mutex` (the tracker's and the router's), taken
**shared** on every hot path; the rest live in the **model**, each standing in for something a real
deployment does not do in-process:

| lock | acquisitions per write | what it really is |
|---|---|---|
| `CraftUblkDisk` | **0** | -- |
| `dlsn_tracker`'s `StreamTracker` | 2, both *shared* | `create` at reserve + `update` at resolve; exclusive only on `truncate` (1-in-512) and resize |
| `read_route_map`'s `StreamTracker` | 4, all *shared* | `create` at reserve + one `update` per replica completion. The **same** `sisl::StreamTracker` the tracker uses. Completions are shared-lock updates (stragglers off the ack path); reads take the shared lock to `foreach`; exclusive only on batched `truncate`/resize |
| `read_route_map`'s `map_mu_` | 1 *shared* per read; **0** per healthy write | guards the per-member Missing maps. A read takes it *shared* for the `intersects` query (empty map = trivial); a healthy write records no miss, so it never touches it. Taken *exclusive* by a fold that must apply a miss (fault-cold) and by `advance_synced` when a reply's `commit_lsn` actually advances a member's watermark -- `advance_synced` now runs on the write/read ack paths too (every IO response piggybacks the watermarks), guarded by a lock-free monotonic pre-check so the no-news case is one atomic load. (`pending_mu_`/`fold_mu_` are two more std::mutexes; `ka_inflight_` is a lock-free atomic per leg.) |
| `MemTransport::mu_` | **0** | guards `by_id_`/`leader_`/`term_` only. Faults are read off a copy-on-write snapshot (`faults()`), so the IO path is two acquire loads |
| `replica_service::mu` | 6 (post + pop, per replica) | the model's stand-in for a NIC. A real transport submits an SQE here |
| `MemCraftReplica::mu_` | 3 (one journal insert each) | the *server*, on the far side of the wire. Not the client's cost |

The router keeps every **hot** path on shared locks: a read is one `StreamTracker` shared acquire (the
above-frontier `foreach`) plus one `map_mu_` shared acquire (the below-frontier `intersects`, on a map that
is empty in the healthy case); a healthy write is `StreamTracker` shared updates only, and a healthy fold is
lock-free (an atomic frontier advance gated by `pending_hint_`). The one lock the interval map adds --
`map_mu_` exclusive -- is taken only when a fold applies a real miss, i.e. at fault time; `pending_mu_` and
`fold_mu_` are likewise fault-cold. It copies no payload either: the read failover copies iovec *descriptors*
per attempt, never buffer bytes. The last two entries are the shim's own bookkeeping, charged to the shim's
threads, not the client's.

### Do not benchmark the shim

`craft_ublk`'s IOPS is a property of `MemTransport`, not of CRAFT. Quoting it as a CRAFT number is a category
error, and "optimizing" it is worse: the shim's job is to *impose* a network hop and a serialization layer, so
a shim that got fast would be a shim that stopped modelling the thing it exists to model.

A zero-delay send costs a `make_shared<sleep_event>`, a `std::function` heap allocation, a `std::multimap`
insert keyed on a `time_point` that is always *now*, a mutex, and a `notify_one` futex -- once per replica, on
the issuing queue thread. A real transport's submit is a memcpy into the send buffer plus an SQE, with no
syscall until the batch. **The shim overstates submit cost by roughly an order of magnitude.** That is the
price of moving a request into another execution context in-process, where the "other machine" has to be a
thread. The *shape* is right (a submit costs something, and it costs it on the issuing thread); the magnitude
is not, and no design decision should be made from it.

If you must measure, measure **CPU per IO** -- it does not care how many threads a design throws at the
problem, which aggregate IOPS very much does. At 3 replicas, 4 KiB, QD32 this path costs roughly 33 us/IO and
3.0 context switches per write, and 9.5 us/IO and 0.7 switches per read. The write figure of 3.01, which holds
regardless of queue count, is the model: one wake per replica, three replicas, each request crossing into
exactly one other execution context. Nothing else moves.

Two traps. A single `fio` job submits from one CPU, so ublk steers all of its IO to **one** hw queue and
`--nr_hw_queues` changes nothing; at QD32 you are reading `iops = 32 / latency` off a single queue thread. And
the completion side already coalesces: under load the queue thread never sleeps, so the N reply CQEs arriving
between two `submit_and_wait` batches cost one wake rather than N.

## Observability: the craft_ublk REST endpoint

`craft_ublk --http_port <n>` (0, the default, disables it) stands up a read-only `sisl::HttpServer` over the
running replica set, so the commit frontier can be watched advancing while fio drives `/dev/ublkbN`. The
implementation is `../admin/craft_admin_http.cpp`, the one TU in this tree that pulls in `sisl::http` and
`nlohmann` -- the model and the tracker stay free of both, which is what keeps `test_craft_memory` and
`test_craft_dlsn_tracker` linkable without HomeStore.

```
sudo ./craft_ublk --vol_size_mb 1024 --replicas 3 --http_port 8080

watch -n1 'curl -s localhost:8080/api/v1/status | jq "{c: .client, r: [.replicas[] | \
  {index, commit_lsn, last_append_lsn, missing_count, commit_lag}]}"'
```

| route | what it reports |
|---|---|
| `GET /api/v1/status` | everything below in one document; the one to `watch` |
| `GET /api/v1/client` | the client's `F` / `Ha` / issued dLSN + the unresolved slots pinning `F` |
| `GET /api/v1/cluster` | leader, member count, `op_timeout_ms`, and the injected fault sets |
| `GET /api/v1/replicas` | one object per replica, in handle order |
| `GET /api/v1/replica?id=` | one replica, by index (`?id=2`) or uuid |
| `PUT /api/v1/replica/delay?id=&ms=` | inject straggler latency (localhost only) |

Handlers run on httplib's own thread, never on an iomgr reactor, so they only call the plain snapshot
accessors (`MemCraftReplica::stats`, `craft_client::dlsn_stats`). They never `co_await` and never `sync_get`.
The routes are literal paths on purpose: a parameterized resource would register its *pattern* in the
server's safelist while `do_auth()` tests the concrete request path against it, so `?id=` rather than `/:id`.

### Reading a lagging replica

Three numbers describe how far a replica trails, and you need all three, because each is blind somewhere:

```
   uncommitted_tail = last_append_lsn - commit_lsn      its own journal tail
   commit_lag       = client.commit_lsn - commit_lsn    how far its frontier trails the client
   append_lag       = client.issued_dlsn - last_append_lsn
   missing_count    = dLSNs in (commit_lsn, last_append_lsn] with no journal entry
```

`missing_count` counts **Missing** slots, the ones `apply_up_to` stalls on. It is **not** a count of holes:
a hole is a resolved reads-as-zero range, and this endpoint says nothing about them.

The trap: a replica that missed a *suffix* of writes reports `missing_count == 0`. `MemTransport::send_write`
returns `REPLICA_DOWN` before anything reaches the journal, so `last_append_lsn` simply never advanced and
there is no gap below it. Missing slots only materialize once a **later** write lands on top of the skipped
ones. So:

```
   force_subquorum({r0, r1})   writes skip r2 entirely            (C++ only, as test_craft_client does)
        r2:  commit_lsn 2   last_append 2   missing 0   commit_lag 3   ← lag shows only here

   clear_faults(); one more write
        r2:  commit_lsn 2   last_append 5   missing 2   [3, 4]         ← now the gap is visible
```

Neither number alone tells the story; together they cover both shapes. `set_up` / `force_subquorum` /
`clear_faults` are reachable only from C++; the delay below is the one fault the endpoint can inject.

### Injecting a straggler

`MemTransport` can add per-replica latency, and it enforces a transport-wide deadline (`--op_timeout_ms`,
0 = wait forever). Together they reproduce a sub-quorum the way production will meet one, rather than by
dropping writes on the floor: an op that outruns the deadline returns `std::errc::timed_out` to the client,
**and the peer still receives and applies it once the delay elapses**. That is what an RPC deadline does, and
it is the only way a replica's journal fills out of order.

A `timed_out` peer is simply not an ack (see *A non-ack is not one thing*): quorum is met by the other two,
the slot resolves `acked`, and `when_quorum` returns **without waiting for the straggler at all** -- the
delayed replica costs the write nothing, not even `op_timeout_ms`. The deadline lives entirely below the
client, in the transport, which is where the real one will live too.

```
sudo ./craft_ublk --replicas 3 --http_port 8080 --op_timeout_ms 500

curl -XPUT 'localhost:8080/api/v1/replica/delay?id=2&ms=20000'   # straggler appears
curl -XPUT 'localhost:8080/api/v1/replica/delay?id=2&ms=0'       # straggler recovers, mid-IO
```

Raising the delay only produces uniform lag (`commit_lag` climbs, `missing_count` stays 0). Clearing it is
what reorders arrivals, because writes issued during the delay land *after* writes issued once it is gone:

```
    delay=20s     r2: commit_lag  36  missing  0            in-order, just late
    delay=0       r2: commit_lag  37  missing 35  [2187...]  <- late writes still in the transport
                  r2: commit_lag 143  missing 24  [2198...]     frontier pinned under the first hole
                  r2: commit_lag 357  missing  2  [2220...]
                  r2: commit_lag   1  missing  0             <- last gap fills, frontier leaps
```

**Delaying the LEADER used to be a read-after-write violation; the read router now fails over instead.** Delay
the leader past `op_timeout_ms` and its writes miss quorum, so it lacks acked writes the followers hold. The
router (see *Read routing* above) marks it not-a-holder for those dLSNs and routes reads to a follower that
holds the winner, so the client returns the new value -- write `0xbb`, ack on the two followers, read back
`0xbb`, not the stale `0xaa` it returned before the router. What the delay still surfaces on the endpoint is
the leader falling *behind*: its `commit_lag` / `missing` climb, and it stays routed-around for those blocks
until it catches up (recovery is deferred; today, until re-login). Delaying a *follower* was always safe,
because the leader is in the ack set of every write the client committed.

Two properties still hold on the server side once the delay lifts and the late writes land: no divergence (the
late write carries a lower dLSN than the slots stacked above it, and `apply_up_to` applies in dLSN order once
the gap fills, so every replica converges), and no read-stability violation (the value goes old to new, never
backwards).

## Tests

| target | what it pins down |
|---|---|
| `test_craft_dlsn_tracker` | The tracker in isolation: frontier fold, failed-slot pin, fast path, clamp, shadow, split, fan-out stall, straggler, `stats()`'s unresolved-slot walk, plus a concurrent reader/writer stress. Links **without** `homestore::homestore`. |
| `test_craft_client` | The same rules end to end against the model, including the case where the leader physically holds a sub-quorum write. Plus quorum ack: a straggler delayed past the deadline costs the write nothing; its write still lands, with the bytes as of *issue* time (the payload contract -- the test overwrites the live buffer rather than freeing it, so a replica that kept the caller's `sg_list` delivers `0xFF` and fails, no sanitizer needed); a unanimous deterministic reject resolves `Empty` and releases `F`, while a partial one pins it. |
| `test_craft_memory` | The model, including `stats()` (Missing-slot counting across a journal gap, the sample cap, zero-write / `mapped_blocks` accounting) and latency injection (a delay under the deadline merely slows an op; a delay past it times out yet still lands, leaving a Missing slot that drains). |

```
ctest --test-dir build/Release -R Craft

# The stress test is the one that needs a sanitizer to say anything:
./build/Sanitized-thread/src/test/craft/test_craft_dlsn_tracker
```
