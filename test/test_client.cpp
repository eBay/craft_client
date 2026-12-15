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

// Unit test for craft_client -- the client-side CRAFT sequencing (dLSN assignment, broadcast + quorum,
// commit frontier, read horizon) the ublk driver drives. It runs against the in-memory reference model via
// make_mem_replica_group -- the client holds the MemCraftReplica backends directly (craft_replica), NO
// volume_handle -- so this TU is HomeStore-free and links WITHOUT libhomeblocks (like test_craft_memory). No
// ublk device, no iomgr. n=1 is the stepping stone; n=3 (with force_subquorum) exercises the quorum path.

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <thread>
#include <vector>

#include <boost/uuid/uuid_generators.hpp>
#include <gtest/gtest.h>
#include <sisl/logging/logging.h>
#include <sisl/options/options.h>

#include "craft_replica.hpp"

#include "craft_test_util.hpp"
#include "mem/cluster.hpp" // make_mem_replica_group, MemReplicaGroup, mem_replica_id
#include <craft/client.hpp>
#include <client_impl.hpp> // white-box: the concrete craft_client
#include <read_route_map.hpp>

SISL_LOGGING_DEF(homeblocks)
SISL_LOGGING_INIT(homeblocks)
SISL_OPTIONS_ENABLE(logging)

using namespace craft;

using namespace craft::test;

namespace {
constexpr uint64_t TOKEN = 0xABCDEFULL;

struct Cluster {
    craft::MemReplicaGroup set;
    volume_id_t vid;
    std::shared_ptr< craft::craft_client > client;
};

// Stand up an n-replica in-memory set + a client over it (the client co-owns the replica backends, so `set`
// retains net for fault injection), and log in. Asserts the login succeeds.
Cluster make_cluster(uint32_t n, uint32_t leader = 0) {
    volume_id_t const vid = boost::uuids::random_generator()();

    auto set = craft::make_mem_replica_group(vid, n, PAGE);
    // The client holds the replica BACKENDS directly (craft_replica), not volume_handles -- backend-agnostic
    // and HomeStore-free. `set` co-owns the same replicas (+ net) for fault injection.
    std::vector< std::shared_ptr< craft::craft_replica > > backends(set.replicas.begin(), set.replicas.end());
    auto client = std::make_shared< craft::craft_client >(std::move(backends), leader);
    EXPECT_TRUE(rg(client->login(TOKEN)).has_value());
    EXPECT_EQ(client->lba_size(), PAGE);
    return Cluster{std::move(set), vid, std::move(client)};
}

// convenience wrappers
bool wr(craft::craft_client& c, uint64_t off_blk, std::vector< uint8_t >& buf) {
    return rg(c.write(nullptr, blk(off_blk), buf.size(), one_iov(buf))).has_value();
}
bool rd_ok(craft::craft_client& c, uint64_t off_blk, std::vector< uint8_t >& dest) {
    return rg(c.read(nullptr, blk(off_blk), dest.size(), one_iov(dest))).has_value();
}
std::vector< uint8_t > rd(craft::craft_client& c, uint64_t off_blk, uint64_t nblk = 1) {
    std::vector< uint8_t > dest(nblk * PAGE, 0xEE);
    auto r = rg(c.read(nullptr, blk(off_blk), nblk * PAGE, one_iov(dest)));
    EXPECT_TRUE(r.has_value());
    return dest;
}

// Only the leader accepts the write, so it journals the slot while quorum(3)=2 goes unmet: the write fails and
// the slot stays unresolved for the rest of the session (failed writes are resolved at the next login).
// A write returns once a quorum acks it; its other legs may still be on the wire. Waits until every replica's journal
// reaches dlsn, so a test that checks per-replica state isn't racing a late leg.
void wait_every_leg(Cluster& cl, int64_t dlsn) {
    auto const deadline = std::chrono::steady_clock::now() + std::chrono::seconds{5};
    for (auto& r : cl.set.replicas)
        while (r->stats().last_append_lsn < dlsn && std::chrono::steady_clock::now() < deadline)
            std::this_thread::sleep_for(std::chrono::milliseconds{1});
    for (auto& r : cl.set.replicas)
        ASSERT_GE(r->stats().last_append_lsn, dlsn) << "every leg of dLSN " << dlsn << " landed";
}

void write_subquorum(Cluster& cl, uint64_t off_blk, std::vector< uint8_t >& buf) {
    cl.set.net->force_subquorum({craft::mem_replica_id(cl.vid, 0)});
    EXPECT_FALSE(wr(*cl.client, off_blk, buf));
    cl.set.net->clear_faults();
}

// Fail a write sub-quorum with the LEADER down for it, so replica 1 is the only holder -- the unresolved
// window the horizon tests pin.
void write_subquorum_unhealed(Cluster& cl, uint64_t off_blk, std::vector< uint8_t >& buf) {
    cl.set.replicas[0]->set_up(false);
    cl.set.net->force_subquorum({craft::mem_replica_id(cl.vid, 1)});
    EXPECT_FALSE(wr(*cl.client, off_blk, buf));
    cl.set.net->clear_faults(); // everyone healthy again -- the slot stays unresolved until the next login
}
} // namespace

// --- n=1: the stepping stone ---

TEST(CraftClient, N1_WriteReadRoundtrip) {
    auto cl = make_cluster(1);
    auto buf = page_of(0x5A);
    ASSERT_TRUE(wr(*cl.client, 9, buf));
    EXPECT_EQ(rd(*cl.client, 9), buf);
}

TEST(CraftClient, N1_UnwrittenReadsZeros) {
    auto cl = make_cluster(1);
    EXPECT_EQ(rd(*cl.client, 3), page_of(0)); // never written -> hole -> zeros
}

TEST(CraftClient, N1_OverwriteNewestWins) {
    auto cl = make_cluster(1);
    auto older = page_of(0xAA);
    auto newer = page_of(0xBB);
    ASSERT_TRUE(wr(*cl.client, 5, older));
    ASSERT_TRUE(wr(*cl.client, 5, newer)); // higher dLSN to the same LBA
    EXPECT_EQ(rd(*cl.client, 5), newer);
}

TEST(CraftClient, N1_CommitAdvancesOnAck) {
    auto cl = make_cluster(1);
    EXPECT_EQ(cl.client->commit_lsn(), -1); // nothing acked yet
    auto b0 = page_of(0x11);
    auto b1 = page_of(0x22);
    ASSERT_TRUE(wr(*cl.client, 0, b0));
    EXPECT_EQ(cl.client->commit_lsn(), 0); // n=1: quorum instantly met -> commit on ack
    ASSERT_TRUE(wr(*cl.client, 1, b1));
    EXPECT_EQ(cl.client->commit_lsn(), 1);
    EXPECT_EQ(cl.client->read_horizon(), 1);
    EXPECT_TRUE(rg(cl.client->flush(nullptr)).has_value());
}

// Every IO response piggybacks the replica's {commit_lsn, last_append_lsn}, and the client feeds them to its
// router -- so the reclaim floor (all_committed = min synced) advances off ordinary writes and reads, with NO
// keep_alive/flush round required.
TEST(CraftClient, N1_WriteAndReadRepliesAdvanceTheReclaimFloor) {
    auto cl = make_cluster(1);
    EXPECT_EQ(cl.client->all_committed_lsn(), -1); // login baseline
    auto b0 = page_of(0x11);
    auto b1 = page_of(0x22);

    ASSERT_TRUE(wr(*cl.client, 0, b0)); // carries commit=-1; its reply cannot advance anything yet
    ASSERT_TRUE(wr(*cl.client, 1, b1)); // carries commit=0 -> the replica applies 0 and its reply reports it
    EXPECT_EQ(cl.client->all_committed_lsn(), 0) << "the write reply's watermark advanced the floor";

    EXPECT_EQ(rd(*cl.client, 1), b1); // carries commit=1 -> the read reply reports commit_lsn=1
    EXPECT_EQ(cl.client->all_committed_lsn(), 1) << "the read reply's watermark advanced the floor";
}

// --- n=3: quorum path the next step builds on ---

TEST(CraftClient, N3_QuorumWriteRead) {
    auto cl = make_cluster(3);
    auto buf = page_of(0x77);
    ASSERT_TRUE(wr(*cl.client, 12, buf)); // broadcast to 3, all ack
    EXPECT_EQ(cl.client->commit_lsn(), 0);
    EXPECT_EQ(rd(*cl.client, 12), buf);
}

TEST(CraftClient, N3_SubquorumStillCommits) {
    auto cl = make_cluster(3);
    // Drop one replica: 2 of 3 still ack, which meets quorum(3)=2.
    cl.set.net->force_subquorum({craft::mem_replica_id(cl.vid, 0), craft::mem_replica_id(cl.vid, 1)});
    auto buf = page_of(0x33);
    ASSERT_TRUE(wr(*cl.client, 4, buf));
    EXPECT_EQ(rd(*cl.client, 4), buf); // leader (index 0) is kept, so the read is served
}

TEST(CraftClient, N3_BelowQuorumFails) {
    auto cl = make_cluster(3);
    // Keep only the leader: 1 of 3 acks, below quorum(3)=2 -> the write must fail.
    cl.set.net->force_subquorum({craft::mem_replica_id(cl.vid, 0)});
    auto buf = page_of(0x44);
    EXPECT_FALSE(wr(*cl.client, 6, buf));
}

// --- the read horizon: a sub-quorum write must never leak into a read ---

TEST(CraftClient, N3_FailedWriteDoesNotLeakIntoReads) {
    auto cl = make_cluster(3);
    auto v0 = page_of(0x10);
    auto v1 = page_of(0x11);
    auto v2 = page_of(0x12);

    ASSERT_TRUE(wr(*cl.client, 4, v0)); // dLSN 0: durable at block 4
    EXPECT_EQ(cl.client->commit_lsn(), 0);
    write_subquorum_unhealed(cl, 4, v1); // dLSN 1: unresolved (round dead), replica 1 HOLDS it
    ASSERT_TRUE(wr(*cl.client, 9, v2));  // dLSN 2: acks, pushing the horizon above the hole

    EXPECT_EQ(cl.client->commit_lsn(), 0) << "commit must stay pinned beneath the unresolved dLSN 1";
    EXPECT_EQ(cl.client->read_horizon(), 2);

    // Reading block 4 at the raw horizon would let the holder serve its journaled dLSN 1, which may yet
    // be Empty'd -- a later read would then regress. The client clamps below it and serves dLSN 0.
    EXPECT_EQ(rd(*cl.client, 4), v0);
    EXPECT_EQ(cl.client->winner_scans(), 1u) << "the per-block winner pass is what made this safe";

    EXPECT_EQ(rd(*cl.client, 9), v2); // an unrelated block still reads at the full horizon
}

TEST(CraftClient, N3_AckedOverwriteShadowsAFailedWrite) {
    auto cl = make_cluster(3);
    auto v0 = page_of(0x20);
    auto v1 = page_of(0x21);
    auto v2 = page_of(0x22);

    ASSERT_TRUE(wr(*cl.client, 6, v0));  // dLSN 0
    write_subquorum_unhealed(cl, 6, v1); // dLSN 1: failed and unresolved, replica 1 holds it
    ASSERT_TRUE(wr(*cl.client, 6, v2));  // dLSN 2: same block, acks

    // Highest dLSN wins per LBA, so dLSN 2 fully shadows the unresolved dLSN 1: it can never be the version
    // a read sees, and the read proceeds at the full horizon.
    EXPECT_EQ(rd(*cl.client, 6), v2);
    EXPECT_EQ(cl.client->commit_lsn(), 0);
}

TEST(CraftClient, N3_SplitReadServesEachBlockAtItsOwnHorizon) {
    auto cl = make_cluster(3);
    auto v0 = page_of(0x30, 2); // blocks 4-5
    auto v1 = page_of(0x31, 2); // blocks 4-5, will fail
    auto v2 = page_of(0x32);    // block 4 only

    ASSERT_TRUE(wr(*cl.client, 4, v0));  // dLSN 0: both blocks durable
    write_subquorum_unhealed(cl, 4, v1); // dLSN 1: failed and unresolved, journaled over BOTH blocks
    ASSERT_TRUE(wr(*cl.client, 4, v2));  // dLSN 2: acks, but covers only block 4

    // Block 4's newest version is the acked dLSN 2, which supersedes the failed dLSN 1 there. Block 5's is
    // the failed dLSN 1 itself, which replica 1 physically holds. One horizon cannot serve both.
    std::vector< uint8_t > want;
    want.insert(want.end(), v2.begin(), v2.end());          // block 4 -> v2 (read at the horizon)
    want.insert(want.end(), v0.begin(), v0.begin() + PAGE); // block 5 -> v0 (clamped below dLSN 1)
    EXPECT_EQ(rd(*cl.client, 4, 2), want);
    EXPECT_EQ(cl.client->commit_lsn(), 0) << "the failed write still pins commit";
}

// --- failed writes: resolved at the next login, never during the session (HomeBlocks docs/craft/resync.md §4.4) ---

namespace {
// A fresh client logging into the same replicas (the "next attach").
std::shared_ptr< craft::craft_client > relogin(Cluster& cl, uint64_t token) {
    std::vector< std::shared_ptr< craft::craft_replica > > backends(cl.set.replicas.begin(), cl.set.replicas.end());
    auto fresh = std::make_shared< craft::craft_client >(std::move(backends));
    EXPECT_TRUE(rg(fresh->login(token)).has_value());
    return fresh;
}
} // namespace

// A failed write is NOT resolved during the session: no resolution request is sent, the slot pins the
// frontier, the other members never receive it, and overlapping reads are still served (old data).
TEST(CraftClient, N3_FailedWriteIsNotResolvedDuringTheSession) {
    auto cl = make_cluster(3);
    auto v0 = page_of(0x40);
    auto v1 = page_of(0x41);

    ASSERT_TRUE(wr(*cl.client, 4, v0)); // dLSN 0
    wait_every_leg(cl, 0);
    write_subquorum(cl, 4, v1); // dLSN 1 fails: only the leader journals it

    EXPECT_EQ(cl.client->commit_lsn(), 0) << "the failed write pins the frontier for the rest of the session";
    EXPECT_EQ(rd(*cl.client, 4), v0) << "an overlapping read is served as of just before the failed write";
    // Checked by position, not by slot count: a keep_alive may let a member reclaim dLSN 0 from its journal.
    EXPECT_EQ(cl.set.replicas[1]->stats().last_append_lsn, 0) << "no mid-session round copied the slot";
    EXPECT_EQ(cl.set.replicas[2]->stats().last_append_lsn, 0);
}

// The next login resolves it: a live member holds the slot, so it is filled everywhere -- the failed write
// completed late (the design's benign false-include) and the frontier passes it.
TEST(CraftClient, N3_NextLoginFillsAFailedWriteHeldByALiveMember) {
    auto cl = make_cluster(3);
    auto v0 = page_of(0x40);
    auto v1 = page_of(0x41);
    ASSERT_TRUE(wr(*cl.client, 4, v0));
    write_subquorum(cl, 4, v1);

    auto fresh = relogin(cl, TOKEN + 1);
    EXPECT_EQ(fresh->commit_lsn(), 1) << "login resolved slot 1";
    EXPECT_EQ(rd(*fresh, 4), v1) << "the failed write completed late: it is the durable version now";
    for (auto& r : cl.set.replicas) {
        EXPECT_EQ(r->stats().journal_last_dlsn, 1) << "every live member holds the filled slot";
        EXPECT_EQ(r->stats().empty_slots, 0u) << "filled, not Emptied";
    }
}

// When no live member holds the failed write (its only copy is stuck in a 1 s-delayed transport), no replica's
// last_append covers it, so the next login's starting point is below it: the write simply never happened, and
// the new session reuses the dLSN. The late arrival carries the old term and is fenced out -- the test waits for
// it to land and checks the reused slot afterwards.
TEST(CraftClient, N3_NextLoginDropsAFailedWriteNobodyHolds) {
    auto cl = make_cluster(3);
    cl.set.net->set_op_timeout(std::chrono::milliseconds{20});
    cl.set.net->set_delay(craft::mem_replica_id(cl.vid, 0), std::chrono::seconds{1}); // stuck, lands late
    cl.set.net->force_subquorum({craft::mem_replica_id(cl.vid, 0)});                  // 1 and 2 refuse outright

    auto v = page_of(0x50);
    EXPECT_FALSE(wr(*cl.client, 7, v)); // leg 0 times out, legs 1-2 refuse -> failed (not provably absent)
    cl.set.net->clear_faults();
    EXPECT_EQ(cl.client->commit_lsn(), -1) << "unresolved during the session";

    auto fresh = relogin(cl, TOKEN + 1);
    EXPECT_EQ(fresh->commit_lsn(), -1) << "nobody holds dLSN 0, so the login starting point is below it";
    EXPECT_EQ(rd(*fresh, 7), page_of(0)) << "the failed write reads as never-written";
    auto w = page_of(0x51);
    ASSERT_TRUE(wr(*fresh, 7, w)) << "the new session reuses dLSN 0";
    EXPECT_EQ(rd(*fresh, 7), w);

    // Wait for the old write's delayed delivery to replica 0, then check it changed nothing (review on #6).
    auto const deadline = std::chrono::steady_clock::now() + std::chrono::seconds{5};
    while (cl.set.replicas[0]->stats().stale_term_writes == 0 && std::chrono::steady_clock::now() < deadline)
        std::this_thread::sleep_for(std::chrono::milliseconds{10});
    ASSERT_EQ(cl.set.replicas[0]->stats().stale_term_writes, 1u) << "the late old-session write was delivered";
    EXPECT_EQ(rd(*fresh, 7), w) << "and rejected: the reused slot keeps the new session's data";
    for (auto& r : cl.set.replicas) {
        EXPECT_EQ(r->stats().last_append_lsn, 0) << "only the reused dLSN 0, nothing from the old session";
        EXPECT_EQ(r->stats().journal_last_dlsn, 0);
    }
}

// A stale old-session copy whose dLSN was reused must not win when the reused copy's holders are down (review on #6).
// Session 1: C alone holds dLSN 2 = X <- D_old (failed). Login L2 runs without C and starts at 0, dropping it.
// Session 2: dLSN 1 = X <- D_new is acked by A and B; dLSN 2 = Y fails, held only by B. Login L3 runs with {A, C}
// (B down): C's dLSN 2 is the only copy, but L2 dropped it, so it must not be installed and committed over D_new.
TEST(CraftClient, N3_LoginSkipsACopyALaterLoginDropped) {
    auto cl = make_cluster(3);
    auto const id = [&](int i) { return craft::mem_replica_id(cl.vid, i); };
    auto const X = 7, Y = 9;
    auto v0 = page_of(0x90), d_old = page_of(0x91), d_new = page_of(0x92), y = page_of(0x93);
    ASSERT_TRUE(wr(*cl.client, 3, v0)); // dLSN 0, everywhere
    cl.set.net->force_subquorum({id(2)});
    EXPECT_FALSE(wr(*cl.client, 4, v0));    // dLSN 1: only C
    EXPECT_FALSE(wr(*cl.client, X, d_old)); // dLSN 2: only C
    cl.set.net->clear_faults();

    cl.set.replicas[2]->set_up(false); // C misses L2
    auto s2 = relogin(cl, TOKEN + 1);
    ASSERT_EQ(s2->commit_lsn(), 0) << "L2 starts at 0: C's dLSNs 1 and 2 are dropped";
    ASSERT_TRUE(wr(*s2, X, d_new)); // dLSN 1 (reused): A and B
    cl.set.net->force_subquorum({id(1)});
    EXPECT_FALSE(wr(*s2, Y, y)); // dLSN 2 (reused): only B
    cl.set.net->clear_faults();

    cl.set.replicas[1]->set_up(false); // B misses L3
    cl.set.replicas[2]->set_up(true);
    auto s3 = relogin(cl, TOKEN + 2);
    EXPECT_EQ(rd(*s3, X), d_new) << "the acked write survives; C's dropped session-1 copy is not resurrected";
    EXPECT_EQ(rd(*s3, Y), page_of(0)) << "dLSN 2 has no live holder: Empty";
}

// The login's Empty verdict for a hole BELOW later writes: a failed write nobody holds sits between two acked ones.
// The login declares it Empty on every member, its commit advances past it to the newest write, the later write
// keeps its data, and the hole's LBA reads as of before the failed write (review on #6).
TEST(CraftClient, N3_LoginEmptiesAHoleAndKeepsTheWritesAfterIt) {
    auto cl = make_cluster(3);
    auto v0 = page_of(0x70);
    ASSERT_TRUE(wr(*cl.client, 7, v0)); // dLSN 0: acked

    cl.set.net->set_op_timeout(std::chrono::milliseconds{20});
    cl.set.net->set_delay(craft::mem_replica_id(cl.vid, 0), std::chrono::seconds{1}); // stuck, lands late
    cl.set.net->force_subquorum({craft::mem_replica_id(cl.vid, 0)});                  // 1 and 2 refuse outright
    auto v1 = page_of(0x71);
    EXPECT_FALSE(wr(*cl.client, 7, v1)); // dLSN 1: failed, and no member holds it
    cl.set.net->clear_faults();
    cl.set.net->set_op_timeout(std::chrono::seconds{5});

    auto v2 = page_of(0x72);
    ASSERT_TRUE(wr(*cl.client, 8, v2)); // dLSN 2: acked by all three
    EXPECT_EQ(cl.client->commit_lsn(), 0) << "pinned below the hole during the session";

    auto fresh = relogin(cl, TOKEN + 1);
    ASSERT_TRUE(rg(fresh->flush(nullptr)).has_value());
    EXPECT_EQ(fresh->commit_lsn(), 2) << "the hole is Empty, so commit advances past it to the later write";
    EXPECT_EQ(rd(*fresh, 7), v0) << "the hole's LBA reads as of before the failed write";
    EXPECT_EQ(rd(*fresh, 8), v2) << "the write after the hole keeps its data";
    for (std::size_t i = 0; i < 3; ++i) {
        // Every member serves the same image: route reads to one member at a time.
        for (std::size_t j = 0; j < 3; ++j)
            cl.set.replicas[j]->set_up(j == i);
        EXPECT_EQ(rd(*fresh, 7), v0) << "member " << i;
        EXPECT_EQ(rd(*fresh, 8), v2) << "member " << i;
    }
}

// A member that missed a login keeps an old session's copy of a dLSN that login dropped and the next session reused.
// When it returns, the next login must reconcile the slot to the reused (newest-term) copy, not to whichever holder
// it scans first, and must replace the stale copy (review on #6).
TEST(CraftClient, N5_LoginPrefersTheReusedSlotOverAStaleCopy) {
    auto cl = make_cluster(5);
    // Member 0 leads. The stale holder A is member 1, so the login scans its copy before any other; E, the member
    // that misses the reused slot, is member 4.
    auto const id = [&](int i) { return craft::mem_replica_id(cl.vid, i); };
    auto v_old = page_of(0x60);
    cl.set.net->force_subquorum({id(1)}); // only A takes dLSN 0; the other four refuse
    EXPECT_FALSE(wr(*cl.client, 7, v_old));
    cl.set.net->clear_faults();

    cl.set.replicas[1]->set_up(false); // A misses the next login, which drops dLSN 0 (nobody live holds it)
    auto s2 = relogin(cl, TOKEN + 1);
    EXPECT_EQ(s2->commit_lsn(), -1);
    auto v_new = page_of(0x61);
    cl.set.net->force_subquorum({id(0), id(2), id(3)}); // E misses the reused slot
    ASSERT_TRUE(wr(*s2, 7, v_new)) << "the new session reuses dLSN 0 and reaches a quorum";
    cl.set.net->clear_faults();

    cl.set.replicas[1]->set_up(true);
    auto s3 = relogin(cl, TOKEN + 2);
    EXPECT_GE(s3->commit_lsn(), 0);
    for (std::size_t i : {0, 2, 3})
        cl.set.replicas[i]->set_up(false); // only A and E left to read from
    EXPECT_EQ(rd(*s3, 7), v_new) << "A and E both hold the reused copy, not A's stale one";
}

// An old-session write that reaches the members after the login polled them but before it resolves any slot is
// rejected: the fence comes BEFORE the poll. Were it moved after resolution, this write could land in a slot the
// scan saw absent, be acked, and then be voided by an Empty verdict (review on #6).
TEST(CraftClient, N3_OldSessionWriteBetweenPollAndResolutionIsRejected) {
    auto cl = make_cluster(3);
    auto v = page_of(0x60);
    ASSERT_TRUE(wr(*cl.client, 1, v)); // dLSN 0
    uint64_t const old_term = cl.client->term();
    // A leg still on the wire would land after the fence as a second stale write there: the hook's must be the only
    // ones.
    wait_every_leg(cl, 0);

    auto late = page_of(0x61);
    int rejected = 0;
    cl.set.net->set_login_poll_hook_for_test([&] {
        for (auto& r : cl.set.replicas) {
            auto res = rg(r->write(nullptr, client_hdr{.term = old_term, .commit_lsn = 0, .all_committed_lsn = 0},
                                   /*dlsn=*/1, blk(2), PAGE, one_iov(late)));
            if (!res && res.error() == make_error_condition(craft_error::STALE_TERM)) ++rejected;
        }
    });
    auto fresh = relogin(cl, TOKEN + 1);
    cl.set.net->set_login_poll_hook_for_test(nullptr);

    EXPECT_EQ(rejected, 3);
    for (auto& r : cl.set.replicas)
        EXPECT_EQ(r->stats().stale_term_writes, 1u);
    EXPECT_EQ(fresh->commit_lsn(), 0);
    EXPECT_EQ(rd(*fresh, 2), page_of(0)) << "the late write never landed";
    EXPECT_EQ(rd(*fresh, 1), v);
}

// A write that fails because its session ended reports STALE_TERM even when another leg failed differently: with the
// last member down, the legs come back [STALE_TERM, STALE_TERM, REPLICA_DOWN]. A driver re-establishes the session
// on STALE_TERM (ublkpp's craft disk), so an error that hid it behind REPLICA_DOWN would keep failing the IO although
// a quorum is reachable.
TEST(CraftClient, N3_EndedSessionWriteReportsStaleTermWithAMemberDown) {
    auto cl = make_cluster(3);
    auto v = page_of(0x70);
    ASSERT_TRUE(wr(*cl.client, 1, v));
    wait_every_leg(cl, 0);
    auto fresh = relogin(cl, TOKEN + 1); // the first client's session ends

    cl.set.replicas[2]->set_up(false); // the last leg fails REPLICA_DOWN
    auto w = page_of(0x71);
    auto const r = rg(cl.client->write(nullptr, blk(2), PAGE, one_iov(w)));
    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(r.error(), make_error_condition(craft_error::STALE_TERM));
}

// --- session establishment ---

TEST(CraftClient, LoginFollowsLeaderRedirect) {
    // Aim login at replica 2, a follower: it succeeds with term == 0 + leader_hint rather than erroring.
    auto cl = make_cluster(3, /*leader=*/2);
    EXPECT_GT(cl.client->term(), 0ULL);

    auto buf = page_of(0x55);
    ASSERT_TRUE(wr(*cl.client, 3, buf));
    EXPECT_EQ(rd(*cl.client, 3), buf);
}

TEST(CraftClient, RecoveryLoginReadsDurableDataNotZeros) {
    auto cl = make_cluster(3);
    auto buf = page_of(0x77);
    ASSERT_TRUE(wr(*cl.client, 2, buf));
    ASSERT_TRUE(wr(*cl.client, 7, buf));
    EXPECT_EQ(cl.client->commit_lsn(), 1);

    // A fresh client logs into the same replicas. login() hands back rs_commit_lsn = 1, which must seed
    // the read horizon as well as the frontier -- seeding only next_dlsn leaves H at -1 and reads zeros.
    std::vector< std::shared_ptr< craft::craft_replica > > fresh_backends(cl.set.replicas.begin(),
                                                                          cl.set.replicas.end());
    auto fresh = std::make_shared< craft::craft_client >(std::move(fresh_backends));
    ASSERT_TRUE(rg(fresh->login(TOKEN + 1)).has_value());
    EXPECT_EQ(fresh->commit_lsn(), 1);
    EXPECT_EQ(fresh->read_horizon(), 1);
    EXPECT_EQ(rd(*fresh, 2), buf);
}

// --- quorum ack: the write must not wait for the slowest replica ---

// A straggler delayed far past the transport deadline costs the write NOTHING: the other two ack, quorum is
// met, and write() returns while that peer is still in flight. Without when_quorum this would block for the
// full op_timeout on every write.
TEST(CraftClient, N3_WriteAcksAtQuorumWithoutWaitingForAStraggler) {
    auto cl = make_cluster(3);
    cl.set.net->set_op_timeout(std::chrono::milliseconds{2000});
    cl.set.net->set_delay(craft::mem_replica_id(cl.vid, 2), std::chrono::milliseconds{2000});

    auto buf = page_of(0x7C);
    auto const t0 = std::chrono::steady_clock::now();
    ASSERT_TRUE(wr(*cl.client, 4, buf)) << "quorum(3)=2 met by the two healthy replicas";
    auto const elapsed = std::chrono::steady_clock::now() - t0;

    EXPECT_LT(elapsed, std::chrono::milliseconds{1000}) << "returned at quorum, not at the deadline";
    EXPECT_EQ(cl.client->commit_lsn(), 0) << "slot resolved acked; the frontier advanced";
}

// The straggler's write must land with the bytes as of ISSUE time, not as of delivery time. This pins the
// payload-ownership contract in craft_replica.hpp: the client acks at quorum and the caller is then free to
// recycle its buffer, so a replica that kept the caller's sg_list across its sleep would deliver whatever the
// caller wrote there next. Overwriting the live buffer (rather than freeing it) makes that deterministic --
// a use-after-free would merely read stale-but-correct bytes and pass.
TEST(CraftClient, N3_StragglerWriteLandsIntactAfterTheClientReturned) {
    auto cl = make_cluster(3);
    cl.set.net->set_op_timeout(std::chrono::milliseconds{20});
    cl.set.net->set_delay(craft::mem_replica_id(cl.vid, 2), std::chrono::milliseconds{200});

    auto buf = page_of(0x5E);
    ASSERT_TRUE(wr(*cl.client, 6, buf)) << "acks at quorum while replica 2 is still in flight";
    ASSERT_EQ(cl.set.replicas[2]->stats().journal_slots, 0u) << "not delivered yet";

    // The caller recycles its buffer the instant the write acks. The in-flight straggler must not see this.
    std::fill(buf.begin(), buf.end(), 0xFF);

    // Lift the delay so the verifying read below is not itself timed out. The late write was already
    // scheduled with its own deadline, so it still arrives late.
    cl.set.net->set_delay(craft::mem_replica_id(cl.vid, 2), std::chrono::milliseconds{0});

    auto const deadline = std::chrono::steady_clock::now() + std::chrono::seconds{5};
    while ((cl.set.replicas[2]->stats().journal_slots == 0u) && (std::chrono::steady_clock::now() < deadline)) {
        std::this_thread::sleep_for(std::chrono::milliseconds{2});
    }
    ASSERT_EQ(cl.set.replicas[2]->stats().journal_slots, 1u) << "the peer applied it after the deadline";

    // Read it back straight off the straggler at the write's horizon; the bytes must be intact.
    auto& r = *cl.set.replicas[2];
    std::vector< uint8_t > dest(PAGE, 0xEE);
    auto const out = rg(r.read(nullptr, chdr(cl.client->term(), /*commit*/ 0), /*H*/ 0, blk(6), blk(1), one_iov(dest)));
    ASSERT_TRUE(out.has_value());
    EXPECT_FALSE(out->extents[0].hole);
    EXPECT_EQ(dest, page_of(0x5E)) << "payload survived; the replica copied it at issue, not after its sleep";
}

// --- Empty: provably absent set-wide ---

// Every replica rejects deterministically (never delivered => never appended), so nobody holds the slot. It
// is a permanent no-op: Empty, not failed. An unresolved slot here would pin the frontier forever, because
// nothing will ever fill or Empty a dLSN that does not exist anywhere.
TEST(CraftClient, N3_AllReplicasRefuseResolvesEmptyAndReleasesTheFrontier) {
    auto cl = make_cluster(3);
    auto buf = page_of(1);
    ASSERT_TRUE(wr(*cl.client, 1, buf)); // dLSN 0 commits normally
    EXPECT_EQ(cl.client->commit_lsn(), 0);

    cl.set.net->force_subquorum({}); // keep nobody: all three reject with REPLICA_DOWN
    EXPECT_FALSE(wr(*cl.client, 2, buf));
    cl.set.net->clear_faults();

    EXPECT_EQ(cl.client->commit_lsn(), 1) << "dLSN 1 is Empty: a resolved no-op the frontier passes over";
}

// Contrast: the leader physically journals the slot, so it is NOT provably absent. The slot stays unresolved
// and correctly pins the frontier until a leader resolution round fills or Empties it.
TEST(CraftClient, N3_PartialRefusalPinsTheFrontier) {
    auto cl = make_cluster(3);
    auto buf = page_of(1);
    ASSERT_TRUE(wr(*cl.client, 1, buf));
    EXPECT_EQ(cl.client->commit_lsn(), 0);

    // A partial refusal is NOT provably absent (replica 1 holds dLSN 1), so the slot stays unresolved -- and
    // with the leader down, the resolution round that would fill or Empty it cannot run. Commit must stall.
    write_subquorum_unhealed(cl, 2, buf);

    EXPECT_EQ(cl.client->commit_lsn(), 0) << "some replica may hold dLSN 1; commit must stall under it";
}

// --- the multi-queue model: K threads share one craft_client ---
//
// ublk picks a queue by CPU, not by LBA, so any LBA can arrive on any queue thread, and all of them drive
// ONE craft_client against ONE partition's dLSN space. That is the concurrency the tracker's atomics exist
// for, and nothing exercised it through craft_client until MemTransport stopped completing ops inline: the
// fan-out used to run sequentially on the issuing thread and when_quorum never even suspended.
//
// Run this under TSAN. It is the test that says the client survives a real transport's execution model.
TEST(CraftClient, N3_ConcurrentWritersFromManyThreads) {
    constexpr uint32_t kThreads = 4;
    constexpr uint32_t kWritesPerThread = 25;
    constexpr uint64_t kBlocks = uint64_t{kThreads} * kWritesPerThread;

    auto cl = make_cluster(3);
    std::vector< std::thread > writers;
    std::atomic< uint32_t > failures{0};

    for (uint32_t t = 0; t < kThreads; ++t) {
        writers.emplace_back([&, t] {
            for (uint32_t i = 0; i < kWritesPerThread; ++i) {
                auto const blk_idx = (t * kWritesPerThread) + i;
                auto buf = page_of(static_cast< uint8_t >(blk_idx & 0xFF));
                if (!wr(*cl.client, blk_idx, buf)) ++failures;
            }
        });
    }
    for (auto& w : writers) {
        w.join();
    }
    EXPECT_EQ(failures.load(), 0u) << "every write reached quorum";

    // Each write took a distinct dLSN, and with all of them acked the frontier must have folded over the
    // whole contiguous range. Nothing may remain unresolved once every writer has joined.
    auto const s = cl.client->dlsn_stats();
    EXPECT_EQ(s.issued, static_cast< int64_t >(kBlocks) - 1);
    EXPECT_EQ(s.frontier, s.issued) << "the contiguous prefix folded over every acked slot";
    EXPECT_EQ(s.unresolved_count, 0u);

    // And every block reads back what its owning thread wrote: no lost or crossed dLSN.
    for (uint64_t b = 0; b < kBlocks; ++b) {
        EXPECT_EQ(rd(*cl.client, b), page_of(static_cast< uint8_t >(b & 0xFF))) << "block " << b;
    }
}

// --- read routing + failover: the per-member eligibility map (read_route_map) ---

// The map in isolation: create at reserve, complete, fold on completion, gate eligibility.
TEST(ReadRouteMap, RecordFoldEligible) {
    craft::read_route_map m;
    m.reset(3, /*L=*/-1);
    EXPECT_EQ(m.folded(), -1);
    for (std::size_t i = 0; i < 3; ++i)
        EXPECT_TRUE(m.caught_up(i));

    // dLSN 0 over block 0. Members 1 and 2 ack; member 0 has not completed yet.
    m.create(0, blk(0), PAGE);
    m.record_completion(0, 1, /*acked=*/true);
    m.record_completion(0, 2, /*acked=*/true);

    // Before it is complete/folded, eligibility reads straight off the holder set: member 0 is not a holder.
    EXPECT_FALSE(m.eligible(0, blk(0), PAGE, /*Hmax=*/0));
    EXPECT_TRUE(m.eligible(1, blk(0), PAGE, 0));
    EXPECT_TRUE(m.eligible(2, blk(0), PAGE, 0)); // a non-overlapping read is eligible for everyone
    EXPECT_TRUE(m.eligible(0, blk(5), PAGE, 0));

    // Incomplete (member 0's op has not finished), so fold stalls -- nobody is stuck yet.
    m.fold_to(0);
    EXPECT_EQ(m.folded(), -1) << "incomplete: not folded";
    EXPECT_TRUE(m.caught_up(0));

    // Member 0's op completes as a terminal miss -> the slot is complete, the miss is recorded, fold advances.
    m.record_completion(0, 0, /*acked=*/false);
    m.fold_to(0);
    EXPECT_EQ(m.folded(), 0);
    EXPECT_TRUE(m.caught_up(1));
    EXPECT_TRUE(m.caught_up(2));
    EXPECT_FALSE(m.caught_up(0)) << "member 0 missed dLSN 0, now at/below the frontier";

    // Post-fold, member 0 is missing ONLY block 0 -- per-block, not sidelined from everything. It is still
    // eligible for a block it did not miss. This is the whole point of the LBA-range map: the old scalar
    // excluded member 0 from block 5 too.
    EXPECT_FALSE(m.eligible(0, blk(0), PAGE, 0)) << "missing block 0";
    EXPECT_TRUE(m.eligible(0, blk(5), PAGE, 0)) << "holds block 5 -> still serves it";
    EXPECT_TRUE(m.eligible(1, blk(5), PAGE, 0));
    // A late ack for the already-folded dLSN does not clear the miss (deferred recovery).
    m.record_completion(0, 0, /*acked=*/true);
    EXPECT_FALSE(m.caught_up(0));

    // A universally held write records no miss (and, being skipped to keep healthy writes lock-free, does not
    // clear member 0's earlier block-0 miss either -- that waits for a non-universal supersede or recovery).
    m.create(1, blk(0), PAGE);
    m.record_completion(1, 0, true);
    m.record_completion(1, 1, true);
    m.record_completion(1, 2, true);
    m.fold_to(1);
    EXPECT_EQ(m.folded(), 1);
    EXPECT_TRUE(m.caught_up(1));
    EXPECT_TRUE(m.caught_up(2));
    EXPECT_FALSE(m.caught_up(0)) << "still missing block 0";

    // Supersede: member 0 now ACKS a later (non-universal) write to block 0 -- dLSN 2, which member 2 misses.
    // Once it folds, member 0 holds the latest folded winner on block 0, so its miss is erased; member 2 now
    // misses block 0. This is the erase-on-hold path (clear-on-supersede in ascending order).
    m.create(2, blk(0), PAGE);
    m.record_completion(2, 0, true);
    m.record_completion(2, 1, true);
    m.record_completion(2, 2, false);
    m.fold_to(2);
    EXPECT_EQ(m.folded(), 2);
    EXPECT_TRUE(m.eligible(0, blk(0), PAGE, 2)) << "a later held write superseded the block-0 miss";
    EXPECT_TRUE(m.caught_up(0));
    EXPECT_FALSE(m.eligible(2, blk(0), PAGE, 2)) << "member 2 missed the latest write on block 0";
    EXPECT_FALSE(m.caught_up(2));
}

// The recovery seam in isolation: advance_synced (fed by the broadcast keep_alive) advances the per-member
// commit_lsn -> the set-wide reclaim floor, and erases Missing entries the member has applied. End to end the
// erase is dormant (a laggard's commit_lsn stalls below its hole until resync fills it), so drive it directly:
// hand the map each member's commit_lsn as if recovery had caught member 2 up.
TEST(ReadRouteMap, AdvanceSyncedLiftsFloorAndClearsMiss) {
    craft::read_route_map m;
    m.reset(3, /*L=*/-1);
    EXPECT_EQ(m.all_committed(), -1) << "floor starts at the login baseline";

    // Member 2 misses dLSN 0 on block 3; fold it into the map.
    m.create(0, blk(3), PAGE);
    m.record_completion(0, 0, true);
    m.record_completion(0, 1, true);
    m.record_completion(0, 2, false);
    m.fold_to(0);
    EXPECT_FALSE(m.caught_up(2));
    EXPECT_FALSE(m.eligible(2, blk(3), PAGE, 0));
    EXPECT_EQ(m.all_committed(), -1) << "no commit_lsn learned yet";

    // The floor is the MIN across members, so the laggard pins it below the caught-up ones: members 0 and 1
    // race ahead to dLSN 5, but the floor stays at the baseline until member 2 reports, then tracks member 2.
    m.advance_synced(0, 0, 5);
    m.advance_synced(1, 0, 5);
    EXPECT_EQ(m.all_committed(), -1) << "member 2 still at the baseline pins the floor, not the leaders' 5";
    m.advance_synced(2, 0, 0);
    EXPECT_EQ(m.all_committed(), 0) << "floor tracks the laggard (0), not the caught-up members (5)";

    // Member 2's commit_lsn passing dLSN 0 means it applied block 3 (resync filled the hole) -> miss cleared.
    EXPECT_TRUE(m.caught_up(2));
    EXPECT_TRUE(m.eligible(2, blk(3), PAGE, 0));
}

// The per-block win: a member missing block X still serves reads of a block Y it holds. Under the old scalar
// a single miss sidelined a member from EVERY sub-frontier read; the LBA-range Missing map only routes it
// around the blocks it actually missed.
TEST(CraftClient, PerBlockMissStillServesOtherBlocks) {
    auto cl = make_cluster(3);
    // Member 2 misses block 4 (sub-quorum keeps only 0 and 1).
    cl.set.net->force_subquorum({craft::mem_replica_id(cl.vid, 0), craft::mem_replica_id(cl.vid, 1)});
    auto v4 = page_of(0xA4);
    ASSERT_TRUE(wr(*cl.client, 4, v4)); // dLSN 0: members 0,1 hold block 4; member 2 misses it
    // Block 9 on members 0 and 2 -- both are REQUIRED to meet quorum, so member 2 deterministically holds it
    // by the time the write returns (no straggler race); member 1 misses block 9.
    cl.set.net->force_subquorum({craft::mem_replica_id(cl.vid, 0), craft::mem_replica_id(cl.vid, 2)});
    auto v9 = page_of(0xB9);
    ASSERT_TRUE(wr(*cl.client, 9, v9)); // dLSN 1: members 0,2 hold block 9; member 1 misses it
    cl.set.net->clear_faults();

    // Take member 0 down. Member 1 missed block 9 (ineligible for it), member 0 is unreachable -- only member 2
    // can serve, and it holds block 9. Under the scalar it was "behind" for missing block 4 and excluded from
    // block 9 too, so this read would be NO_QUORUM. Per-block, it serves.
    cl.set.net->set_up(craft::mem_replica_id(cl.vid, 0), false);
    EXPECT_EQ(rd(*cl.client, 9), v9) << "member 2 missed block 4 but still serves block 9 it holds";
}

// The availability cliff the scalar had: each of the three members misses a DIFFERENT block, so all three are
// "behind". Under the scalar a read of a block ALL THREE hold returns NOT_ELIGIBLE (everyone is sidelined).
// Per-block, each is only missing its own block, so the shared block reads fine.
TEST(CraftClient, ScatteredMissesDoNotSidelineEveryMember) {
    auto cl = make_cluster(3);
    for (uint32_t i = 0; i < 3; ++i) {
        std::vector< peer_id_t > keep;
        for (uint32_t j = 0; j < 3; ++j)
            if (j != i) keep.push_back(craft::mem_replica_id(cl.vid, j));
        cl.set.net->force_subquorum(keep); // member i excluded
        auto v = page_of(static_cast< uint8_t >(0x10 + i));
        ASSERT_TRUE(wr(*cl.client, i, v)); // block i: member i misses it, the other two hold it
        cl.set.net->clear_faults();
    }
    auto vy = page_of(0xCC);
    ASSERT_TRUE(wr(*cl.client, 8, vy)); // block 8: all three ack

    EXPECT_EQ(rd(*cl.client, 8), vy)
        << "block 8 is held by all three; scattered misses on other blocks must not sideline everyone";
}

// (a) The exact read-after-write violation that motivated all of this. The leader misses an acked write
// because it was delayed past the op timeout; the read must route AROUND it to a follower that holds the new
// value. With the leader reachable again (but still lacking the write), routing to it would return the stale
// 0xAA -- which is the bug this fixes.
TEST(CraftClient, LeaderDelayReadReturnsNewValue) {
    auto cl = make_cluster(3); // leader == 0
    auto v_old = page_of(0xAA);
    ASSERT_TRUE(wr(*cl.client, 8, v_old)); // dLSN 0: all three ack

    cl.set.net->set_op_timeout(std::chrono::milliseconds{20});
    cl.set.net->set_delay(craft::mem_replica_id(cl.vid, 0), std::chrono::milliseconds{500});
    auto v_new = page_of(0xBB);
    ASSERT_TRUE(wr(*cl.client, 8, v_new)) << "quorum(3)=2 met by the followers; the leader times out";

    // Reachable again, but its late delivery is ~500ms out, so it still holds only 0xAA right now.
    cl.set.net->set_delay(craft::mem_replica_id(cl.vid, 0), std::chrono::milliseconds{0});

    EXPECT_EQ(rd(*cl.client, 8), v_new) << "routed around the stale leader to a follower holding 0xBB";
}

// (b) The same failover reached the deterministic way: a sub-quorum that excludes the leader. The leader
// provably never received the write (REPLICA_DOWN), so it is excluded from the read.
TEST(CraftClient, SubquorumExcludingLeaderRoutesAround) {
    auto cl = make_cluster(3);
    auto v_old = page_of(0xAA);
    ASSERT_TRUE(wr(*cl.client, 3, v_old)); // dLSN 0: all ack

    cl.set.net->force_subquorum({craft::mem_replica_id(cl.vid, 1), craft::mem_replica_id(cl.vid, 2)});
    auto v_new = page_of(0xBB);
    ASSERT_TRUE(wr(*cl.client, 3, v_new)) << "quorum(3)=2 met by the two followers";
    cl.set.net->clear_faults();

    EXPECT_EQ(rd(*cl.client, 3), v_new) << "leader is provably missing dLSN 1; routed to a follower";
}

// (c) No regression on the healthy path: every write reaches all three, so no member ever records a miss and
// all stay caught up and eligible. Robust against straggler timing: a healthy write records a miss for no one
// (held == all_mask), so caught_up is never transiently false.
TEST(CraftClient, HealthyClusterNoRegression) {
    auto cl = make_cluster(3);
    auto b0 = page_of(0x11);
    auto b1 = page_of(0x22);
    ASSERT_TRUE(wr(*cl.client, 2, b0));
    ASSERT_TRUE(wr(*cl.client, 7, b1));
    EXPECT_EQ(rd(*cl.client, 2), b0);
    EXPECT_EQ(rd(*cl.client, 7), b1);
    for (std::size_t i = 0; i < 3; ++i)
        EXPECT_TRUE(cl.client->route_caught_up(i)) << "member " << i << " missed nothing; caught up";
}

// (c2) Reads round-robin across eligible members rather than piling on the leader. A CRAFT read has no leader
// affinity, so the router rotates the start each read. All three hold the block and are eligible, so a run of
// reads (a multiple of 3) lands an equal share on each -- deterministic on the single test thread regardless
// of the rotor's starting value (any 3k consecutive reads split evenly across 3 members).
TEST(CraftClient, HealthyReadsRoundRobinAcrossMembers) {
    auto cl = make_cluster(3);
    auto buf = page_of(0x5A);
    ASSERT_TRUE(wr(*cl.client, 4, buf)); // all three hold it -> all eligible

    std::array< std::size_t, 3 > before{};
    for (std::size_t i = 0; i < 3; ++i)
        before[i] = cl.set.replicas[i]->reads_served();

    constexpr std::size_t kReads = 30;
    for (std::size_t i = 0; i < kReads; ++i)
        EXPECT_EQ(rd(*cl.client, 4), buf);

    for (std::size_t i = 0; i < 3; ++i)
        EXPECT_EQ(cl.set.replicas[i]->reads_served() - before[i], kReads / 3)
            << "member " << i << " served an uneven share -- reads did not round-robin";
}

// (d) When every holder of the winner is unreachable, the read must FAIL (NO_QUORUM), never fall back to a
// member that is missing the write and serve stale data.
TEST(CraftClient, AllHoldersDownReturnsNotEligible) {
    auto cl = make_cluster(3);
    auto v_old = page_of(0xAA);
    ASSERT_TRUE(wr(*cl.client, 5, v_old)); // dLSN 0: all ack

    // Followers hold dLSN 1; the leader is provably missing it.
    cl.set.net->force_subquorum({craft::mem_replica_id(cl.vid, 1), craft::mem_replica_id(cl.vid, 2)});
    auto v_new = page_of(0xBB);
    ASSERT_TRUE(wr(*cl.client, 5, v_new));
    cl.set.net->clear_faults();

    // Now take both holders down. The only member "eligible" by holding is unreachable; the leader is
    // ineligible (behind). The read must not serve the leader's stale 0xAA.
    cl.set.net->set_up(craft::mem_replica_id(cl.vid, 1), false);
    cl.set.net->set_up(craft::mem_replica_id(cl.vid, 2), false);

    std::vector< uint8_t > dest(PAGE, 0xEE);
    auto r = rg(cl.client->read(nullptr, blk(5), PAGE, one_iov(dest)));
    ASSERT_FALSE(r.has_value()) << "no reachable holder; must not serve stale data";
    EXPECT_TRUE(r.error() == make_error_condition(craft_error::NO_QUORUM) ||
                r.error() == make_error_condition(craft_error::NOT_ELIGIBLE))
        << "got: " << r.error().message();
    EXPECT_NE(dest, v_old) << "never filled from the stale leader";
}

// (e) A member that missed an acked write is marked behind and routed around. The sub-quorum drop is the
// FIRST write, so its completion is deterministic: the dropped replica returns REPLICA_DOWN inline and the
// two quorum members must both ack before the write returns, so all three completions are recorded before
// the read folds -- no healthy straggler to stall the fold (which is correct, but non-deterministic to
// assert against).
TEST(CraftClient, BehindMemberIsRoutedAround) {
    auto cl = make_cluster(3);

    cl.set.net->force_subquorum({craft::mem_replica_id(cl.vid, 0), craft::mem_replica_id(cl.vid, 1)});
    auto v = page_of(0xBB);
    ASSERT_TRUE(wr(*cl.client, 6, v)); // dLSN 0: leader + follower 1 ack, follower 2 provably misses it
    cl.set.net->clear_faults();

    EXPECT_EQ(rd(*cl.client, 6), v) << "served by a holder (the leader)";
    EXPECT_FALSE(cl.client->route_caught_up(2)) << "follower 2 missed the acked write; behind the frontier";
    EXPECT_TRUE(cl.client->route_caught_up(0)) << "leader held it; still caught up";
    EXPECT_TRUE(cl.client->route_caught_up(1)) << "follower 1 held it; still caught up";
}

// (f) Regression: a live member that missed an acked write must stay routed-around ACROSS a re-login. reset()
// drops the per-member Missing map, so post-relogin read safety rests entirely on Synced -- and the client
// seeds each member's Synced baseline from its REAL commit_lsn (carried per-member in the login reply), NOT
// blanket L. The login barrier guarantees only quorum durability + leader completeness, so a laggard's
// commit_lsn stalls below L and it stays ineligible until it resyncs. Before the fix, Synced was seeded at L
// for everyone, so the stale follower was trusted and served the OLD value on reads the rotor sent its way.
TEST(CraftClient, ReLoginMustNotServeStaleFollower) {
    auto cl = make_cluster(3); // leader == 0
    constexpr uint64_t B = 6;
    auto v_old = page_of(0xAA);
    auto v_new = page_of(0xBB);

    ASSERT_TRUE(wr(*cl.client, B, v_old)); // dLSN 0: all three ack -> member 2 holds 0xAA at block B

    // dLSN 1: leader + follower 1 ack; follower 2 provably misses it (still holds 0xAA at B).
    cl.set.net->force_subquorum({craft::mem_replica_id(cl.vid, 0), craft::mem_replica_id(cl.vid, 1)});
    ASSERT_TRUE(wr(*cl.client, B, v_new));
    cl.set.net->clear_faults(); // member 2 is UP again -- reachable, but still missing dLSN 1

    // Pre-relogin: the read folds the miss into the map and routes around the behind member.
    EXPECT_EQ(rd(*cl.client, B), v_new) << "pre-relogin: routed around the stale follower";
    EXPECT_FALSE(cl.client->route_caught_up(2)) << "member 2 missed the acked write";

    // Re-login drops the Missing map; member 2 is now gated only by Synced, which the client seeds from member
    // 2's own commit_lsn (< L, since it never applied dLSN 1) -- so it stays ineligible despite still holding 0xAA.
    // Member 2 is DOWN during the login: a live member would be healed by the login's resolution step (filled
    // from a holder), and this test is about a member that is still behind afterwards.
    ASSERT_TRUE(rg(cl.client->logout()).has_value());
    cl.set.replicas[2]->set_up(false);
    ASSERT_TRUE(rg(cl.client->login(TOKEN)).has_value());
    cl.set.replicas[2]->set_up(true);
    EXPECT_FALSE(cl.client->route_caught_up(2)) << "member 2 still behind after re-login -- must not be trusted";

    // Every read must return the committed 0xBB. Read enough times that the round-robin rotor would visit all
    // three members; member 2 is ineligible (behind), so no read is ever routed to its stale copy.
    for (int i = 0; i < 9; ++i)
        EXPECT_EQ(rd(*cl.client, B), v_new) << "read " << i << " served a stale value after re-login";
}

// Broadcast keep_alive learns every member's achieved commit_lsn and advances the set-wide reclaim floor
// (min across members). Healthy: all members apply up to the frontier, so the floor equals it.
TEST(CraftClient, KeepAliveAdvancesReclaimFloor) {
    auto cl = make_cluster(3);
    int64_t const base = cl.client->all_committed_lsn(); // login baseline, before any keep_alive
    for (uint64_t b = 0; b < 4; ++b) {
        auto v = page_of(static_cast< uint8_t >(0x40 + b));
        ASSERT_TRUE(wr(*cl.client, b, v));
    }
    // Writes advance the client frontier, but a member only applies up to the commit_lsn piggybacked on the
    // IO it saw; the broadcast keep_alive carries the latest frontier to everyone and reads back their commit.
    ASSERT_TRUE(rg(cl.client->flush(nullptr)).has_value());

    int64_t const F = cl.client->commit_lsn();
    EXPECT_GT(cl.client->all_committed_lsn(), base);
    EXPECT_EQ(cl.client->all_committed_lsn(), F) << "healthy: every member applied up to the frontier";
    for (uint32_t i = 0; i < 3; ++i)
        EXPECT_EQ(cl.set.replicas[i]->stats().commit_lsn, F);
}

// The reclaim floor is pinned by the member that is BEHIND, not by the frontier: it is the min commit_lsn
// across members, so a member that has not caught up holds it down -- exactly what keeps a peer's still-needed
// journal from being reclaimed. (Sending our own frontier as the floor, as the placeholder -1 avoided, would
// break this.) Member 2 is excluded from every write, so it deterministically holds nothing and never leaves
// the login baseline while the other two advance -- the precise per-dLSN min is unit-tested separately.
TEST(CraftClient, ReclaimFloorPinnedByBehindMember) {
    auto cl = make_cluster(3);
    // Members 0 and 1 are the required quorum for every write (both must ack, so neither straggles); member 2
    // is excluded throughout and holds nothing.
    cl.set.net->force_subquorum({craft::mem_replica_id(cl.vid, 0), craft::mem_replica_id(cl.vid, 1)});
    for (uint64_t b = 0; b < 3; ++b) {
        auto v = page_of(static_cast< uint8_t >(0xA0 + b));
        ASSERT_TRUE(wr(*cl.client, b, v)); // dLSN b: 0,1 hold; member 2 misses it
    }
    cl.set.net->clear_faults();
    ASSERT_TRUE(rg(cl.client->flush(nullptr)).has_value());

    int64_t const F = cl.client->commit_lsn();
    EXPECT_EQ(cl.set.replicas[0]->stats().commit_lsn, F);
    EXPECT_EQ(cl.set.replicas[1]->stats().commit_lsn, F);
    EXPECT_EQ(cl.set.replicas[2]->stats().commit_lsn, -1) << "member 2 holds nothing; stalls at the baseline";
    EXPECT_EQ(cl.client->all_committed_lsn(), -1) << "floor pinned by the behind member, not the frontier";
    EXPECT_LT(cl.client->all_committed_lsn(), F);
}

// logout tears the session down on every replica (server-side), then a fresh login re-establishes it. The
// session term is observable in the replica stats, so we can watch it clear and come back.
TEST(CraftClient, LogoutClearsSessionThenReloginWorks) {
    auto cl = make_cluster(3);
    auto v = page_of(0x5A);
    ASSERT_TRUE(wr(*cl.client, 7, v)) << "session active: write succeeds";
    uint64_t const t0 = cl.client->term();
    ASSERT_NE(t0, 0u);
    for (uint32_t i = 0; i < 3; ++i)
        EXPECT_EQ(cl.set.replicas[i]->stats().term, t0) << "session term held on every replica";

    ASSERT_TRUE(rg(cl.client->logout()).has_value());

    // Server side: the InternalLogout cleared the session term on every replica.
    for (uint32_t i = 0; i < 3; ++i)
        EXPECT_EQ(cl.set.replicas[i]->stats().term, 0u) << "logout tore the session down on every replica";
    // Client side: it now considers itself disconnected, so IO fails fast (no term to fence with).
    auto v2 = page_of(0x5B);
    EXPECT_FALSE(rg(cl.client->write(nullptr, blk(7), v2.size(), one_iov(v2))).has_value());

    // Re-login re-establishes a live session and IO works again.
    ASSERT_TRUE(rg(cl.client->login(TOKEN)).has_value());
    EXPECT_NE(cl.client->term(), 0u) << "fresh session";
    for (uint32_t i = 0; i < 3; ++i)
        EXPECT_EQ(cl.set.replicas[i]->stats().term, cl.client->term());
    auto v3 = page_of(0x5C);
    EXPECT_TRUE(wr(*cl.client, 7, v3));
    EXPECT_EQ(rd(*cl.client, 7), v3);
}

// The collapse in isolation: at most one outstanding keep_alive per leg. A busy read stream tops a leg up
// again only after its previous keep_alive has completed (released the flag), never one-per-read.
TEST(ReadRouteMap, OneOutstandingKeepAlivePerLeg) {
    craft::read_route_map m;
    m.reset(3, /*L=*/-1);
    EXPECT_TRUE(m.try_begin_keepalive(1)) << "first keep_alive to a leg may fire";
    EXPECT_FALSE(m.try_begin_keepalive(1)) << "one already outstanding on that leg -> collapsed";
    EXPECT_TRUE(m.try_begin_keepalive(2)) << "a different leg is independent";
    m.end_keepalive(1);
    EXPECT_TRUE(m.try_begin_keepalive(1)) << "released -> may fire again";
    EXPECT_FALSE(m.try_begin_keepalive(2)) << "leg 2 is still outstanding";
}

// Timer-less liveness drive: a read touches one leg and keeps the others alive; a write touches everyone and
// keeps no one alive. The keep_alives are fire-and-forget, so they don't delay the read (asserted by the fact
// that rd() returns before they land -- we poll for them).
TEST(CraftClient, ReadDrivesKeepAliveToSkippedLegs) {
    auto cl = make_cluster(3);
    // Admission HELO-probes every member with a keep_alive, so measure deltas from that baseline, not from zero.
    std::array< std::size_t, 3 > base{};
    for (uint32_t i = 0; i < 3; ++i)
        base[i] = cl.set.replicas[i]->keepalives_served();

    auto v = page_of(0x77);
    ASSERT_TRUE(wr(*cl.client, 2, v));
    for (uint32_t i = 0; i < 3; ++i)
        EXPECT_EQ(cl.set.replicas[i]->keepalives_served(), base[i])
            << "a write broadcasts to all; it drives no keep_alive";

    ASSERT_EQ(rd(*cl.client, 2), v);
    auto total_ka = [&] {
        std::size_t n = 0;
        for (uint32_t i = 0; i < 3; ++i)
            n += cl.set.replicas[i]->keepalives_served() - base[i];
        return n;
    };
    auto const deadline = std::chrono::steady_clock::now() + std::chrono::seconds{5};
    while (total_ka() < 2 && std::chrono::steady_clock::now() < deadline)
        std::this_thread::sleep_for(std::chrono::milliseconds{1});
    EXPECT_GE(total_ka(), 2u) << "the two legs the read skipped each got a (fire-and-forget) keep_alive";
}

// A member the client last heard from while it was behind, and that has caught up since without any client IO to it,
// still serves a read when every member it was routed around for is down.
TEST(CraftClient, ReadRefreshesAnIneligibleMemberBeforeFailing) {
    auto cl = make_cluster(3);
    cl.set.replicas[1]->set_up(false);
    std::vector< std::vector< uint8_t > > vals;
    for (uint64_t b = 0; b < 4; ++b) {
        vals.push_back(page_of(static_cast< uint8_t >(0x30 + b)));
        ASSERT_TRUE(wr(*cl.client, b, vals.back()));
    }
    cl.set.replicas[1]->set_up(true);

    // The model's login brings a live member current at once, so member 1's stale view comes from its admission
    // probes timing out instead of from a behind reply.
    ASSERT_TRUE(rg(cl.client->logout()).has_value());
    cl.set.net->set_op_timeout(std::chrono::milliseconds{20});
    cl.set.replicas[1]->set_delay(std::chrono::milliseconds{50});
    ASSERT_TRUE(rg(cl.client->login(TOKEN)).has_value());
    cl.set.replicas[1]->set_delay(std::chrono::milliseconds{0});
    cl.set.net->set_op_timeout(std::chrono::milliseconds{0});
    ASSERT_FALSE(cl.client->route_caught_up(1));
    ASSERT_GE(cl.set.replicas[1]->stats().commit_lsn, cl.client->commit_lsn()) << "member 1 is current server-side";

    cl.set.replicas[0]->set_up(false);
    cl.set.replicas[2]->set_up(false);
    for (uint64_t b = 0; b < 4; ++b)
        EXPECT_EQ(rd(*cl.client, b), vals[b]) << "block " << b;
    EXPECT_TRUE(cl.client->route_caught_up(1));
}

namespace {

// Delegates to a real replica; with `reject` set, every data-path verb fails as a replica that refused the
// connection at AUTH (before any op was sent on it).
class auth_gated_replica final : public craft::craft_replica {
public:
    explicit auth_gated_replica(std::shared_ptr< craft::craft_replica > inner) : inner_{std::move(inner)} {}

    std::optional< craft::craft_error > reject;

    async_result< LoginResult > login(uint64_t client_token) override { return inner_->login(client_token); }
    async_status logout(client_hdr hdr) override { return inner_->logout(hdr); }
    async_result< lsn_pair > write(::io_uring* q, client_hdr hdr, int64_t dlsn, uint64_t addr, uint64_t len,
                                   sisl::sg_list data) override {
        if (reject) co_return std::unexpected(make_error_condition(*reject));
        co_return co_await inner_->write(q, hdr, dlsn, addr, len, std::move(data));
    }
    async_result< read_result > read(::io_uring* q, client_hdr hdr, int64_t read_lsn, uint64_t addr, uint64_t len,
                                     sisl::sg_list dest) override {
        if (reject) co_return std::unexpected(make_error_condition(*reject));
        co_return co_await inner_->read(q, hdr, read_lsn, addr, len, std::move(dest));
    }
    async_result< lsn_pair > keep_alive(::io_uring* q, client_hdr hdr) override {
        if (reject) co_return std::unexpected(make_error_condition(*reject));
        co_return co_await inner_->keep_alive(q, hdr);
    }
    async_result< resolution_result > request_resolution(::io_uring* q, client_hdr hdr, int64_t upto) override {
        if (reject) co_return std::unexpected(make_error_condition(*reject));
        co_return co_await inner_->request_resolution(q, hdr, upto);
    }
    peer_id_t id() const override { return inner_->id(); }

private:
    std::shared_ptr< craft::craft_replica > inner_;
};

struct GatedCluster {
    craft::MemReplicaGroup set;
    std::vector< std::shared_ptr< auth_gated_replica > > gates;
    std::shared_ptr< craft::craft_client > client;
};

GatedCluster make_gated_cluster(uint32_t n) {
    auto set = craft::make_mem_replica_group(boost::uuids::random_generator()(), n, PAGE);
    std::vector< std::shared_ptr< auth_gated_replica > > gates;
    std::vector< std::shared_ptr< craft::craft_replica > > backends;
    for (auto const& r : set.replicas) {
        gates.push_back(std::make_shared< auth_gated_replica >(r));
        backends.push_back(gates.back());
    }
    auto client = std::make_shared< craft::craft_client >(std::move(backends), 0);
    EXPECT_TRUE(rg(client->login(TOKEN)).has_value());
    return GatedCluster{std::move(set), std::move(gates), std::move(client)};
}

} // namespace

// An AUTH refusal means the write never reached that replica, but the volume may have been handed to a successor
// that holds the slot. Like STALE_TERM, an all-refused write never resolves Empty: the frontier stays pinned.
TEST(CraftClient, AllReplicasAuthRejectPinsFrontier) {
    auto cl = make_gated_cluster(3);
    auto buf = page_of(1);
    ASSERT_TRUE(wr(*cl.client, 1, buf));
    EXPECT_EQ(cl.client->commit_lsn(), 0);

    for (auto& g : cl.gates)
        g->reject = craft::craft_error::STALE_CREDENTIAL;
    EXPECT_FALSE(wr(*cl.client, 2, buf));
    // Checked while the rejects still stand, so no later resolution round can be what Emptied the slot.
    EXPECT_EQ(cl.client->commit_lsn(), 0) << "dLSN 1 must stay unresolved, not Empty";
    for (auto& g : cl.gates)
        g->reject.reset();
}

// Login admits through the leader, but if the members that refuse the credential leave no quorum, it fails at once
// with the refusal (the caller needs fresh attach info), not NO_QUORUM after the admit deadline.
TEST(CraftClient, LoginFailsFastWhenAuthRejectsBreakQuorum) {
    auto set = craft::make_mem_replica_group(boost::uuids::random_generator()(), 3, PAGE);
    std::vector< std::shared_ptr< auth_gated_replica > > gates;
    std::vector< std::shared_ptr< craft::craft_replica > > backends;
    for (auto const& r : set.replicas) {
        gates.push_back(std::make_shared< auth_gated_replica >(r));
        backends.push_back(gates.back());
    }
    gates[1]->reject = craft::craft_error::STALE_CREDENTIAL;
    gates[2]->reject = craft::craft_error::STALE_CREDENTIAL;
    craft::craft_client client{std::move(backends), 0};

    auto const t0 = std::chrono::steady_clock::now();
    auto const r = rg(client.login(TOKEN));
    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(r.error(), make_error_condition(craft::craft_error::STALE_CREDENTIAL));
    EXPECT_LT(std::chrono::steady_clock::now() - t0, std::chrono::seconds{1}) << "must not wait out the admit deadline";
}

// One refusing member still leaves a quorum, so login admits.
TEST(CraftClient, LoginAdmitsPastASingleAuthReject) {
    auto set = craft::make_mem_replica_group(boost::uuids::random_generator()(), 3, PAGE);
    std::vector< std::shared_ptr< craft::craft_replica > > backends;
    for (auto const& r : set.replicas)
        backends.push_back(std::make_shared< auth_gated_replica >(r));
    std::static_pointer_cast< auth_gated_replica >(backends[2])->reject = craft::craft_error::NOT_EXPOSED;
    craft::craft_client client{std::move(backends), 0};
    EXPECT_TRUE(rg(client.login(TOKEN)).has_value());
}

// A read fails over past replicas that reject AUTH, from every rotating start.
TEST(CraftClient, ReadFailsOverPastAuthRejects) {
    auto cl = make_gated_cluster(3);
    auto data = page_of(0x6D);
    ASSERT_TRUE(wr(*cl.client, 4, data));

    cl.gates[0]->reject = craft::craft_error::AUTH_FAILED;
    cl.gates[1]->reject = craft::craft_error::NOT_EXPOSED;
    for (int i = 0; i < 3; ++i)
        EXPECT_EQ(rd(*cl.client, 4), data) << "read " << i;
    for (auto& g : cl.gates)
        g->reject.reset();
}

// A member whose HELO answers NOT_LEADER is skipped like a down one; reads are not leader-only.
TEST(CraftClient, ReadFailsOverPastHeloNotLeader) {
    auto cl = make_gated_cluster(3);
    auto data = page_of(0x4E);
    ASSERT_TRUE(wr(*cl.client, 4, data));

    cl.gates[0]->reject = craft::craft_error::NOT_LEADER;
    cl.gates[1]->reject = craft::craft_error::NOT_LEADER;
    for (int i = 0; i < 3; ++i)
        EXPECT_EQ(rd(*cl.client, 4), data) << "read " << i;
    for (auto& g : cl.gates)
        g->reject.reset();
}

// --- mid-session member replacement (replace_member: a replica move) ---

// The router side alone: a replaced slot restarts unsynced, serves no read until its own commit_lsn reaches the
// replace point J, and ignores replies tagged with the replaced backend's generation.
TEST(ReadRouteMap, ReplaceMemberGatesReadsOnTheReplacePoint) {
    craft::read_route_map m;
    m.reset(3, /*L=*/-1);
    for (std::size_t i = 0; i < 3; ++i)
        m.advance_synced(i, 0, 10);
    ASSERT_TRUE(m.caught_up(2));
    ASSERT_EQ(m.all_committed(), 10);

    m.begin_replace(2, /*gen=*/1);
    EXPECT_FALSE(m.caught_up(2));
    EXPECT_FALSE(m.eligible(2, blk(0), PAGE, 10));
    EXPECT_EQ(m.all_committed(), -1) << "the new member pins the reclaim floor until it reports progress";
    m.finish_replace(2, /*J=*/20);

    m.advance_synced(2, /*gen=*/0, 30); // a late reply from the OLD member
    EXPECT_FALSE(m.caught_up(2)) << "a replaced backend's reply says nothing about the new member";
    m.advance_synced(2, 1, 19);
    EXPECT_FALSE(m.eligible(2, blk(0), PAGE, 19)) << "below the replace point";
    m.advance_synced(2, 1, 20);
    EXPECT_TRUE(m.caught_up(2));
    EXPECT_TRUE(m.eligible(2, blk(0), PAGE, 20));
    EXPECT_EQ(m.all_committed(), 10);
    EXPECT_EQ(m.generation(2), 1u);
}

// finish_replace leaves J to deliver to the new member, for its generation only, until delivered.
TEST(ReadRouteMap, ASwapPointIsDueUntilDelivered) {
    craft::read_route_map m;
    m.reset(3, /*L=*/-1);
    EXPECT_FALSE(m.swap_point_due(2, 0)) << "no swap yet";
    m.begin_replace(2, /*gen=*/1);
    m.finish_replace(2, /*J=*/-1);
    EXPECT_FALSE(m.swap_point_due(2, 0)) << "not for the replaced backend's generation";
    ASSERT_TRUE(m.swap_point_due(2, 1));
    EXPECT_EQ(*m.swap_point_due(2, 1), -1) << "J = -1 is a swap point too";
    m.swap_point_delivered(2, 1, 5);
    EXPECT_TRUE(m.swap_point_due(2, 1)) << "a delivery of another J clears nothing";
    m.swap_point_delivered(2, 1, -1);
    EXPECT_FALSE(m.swap_point_due(2, 1));

    m.begin_replace(2, /*gen=*/2);
    m.finish_replace(2, /*J=*/20);
    ASSERT_TRUE(m.swap_point_due(2, 2));
    EXPECT_EQ(*m.swap_point_due(2, 2), 20);
    EXPECT_TRUE(m.any_swap_point_due());

    // A login's map owes every member the login's L, for the generation it holds.
    craft::read_route_map login;
    login.reset(3, /*L=*/30);
    login.set_generation(2, 2);
    login.swap_points_due_at(30);
    for (std::size_t i = 0; i < 2; ++i) {
        ASSERT_TRUE(login.swap_point_due(i, 0));
        EXPECT_EQ(*login.swap_point_due(i, 0), 30);
    }
    ASSERT_TRUE(login.swap_point_due(2, 2));
    EXPECT_EQ(*login.swap_point_due(2, 2), 30) << "L, not the J an earlier session owed";
    EXPECT_FALSE(login.swap_point_due(2, 1)) << "not for another backend's generation";
    login.swap_point_delivered(0, 0, 30);
    EXPECT_FALSE(login.swap_point_due(0, 0));
    EXPECT_TRUE(login.swap_point_due(1, 0)) << "each member is cleared on its own delivery";

    // A second replacement while J = 20 is still due: the new backend gets none until its own finish_replace.
    m.begin_replace(2, /*gen=*/3);
    EXPECT_FALSE(m.swap_point_due(2, 3)) << "J = 20 was the replaced backend's";
    EXPECT_FALSE(m.any_swap_point_due());
    m.finish_replace(2, /*J=*/40);
    ASSERT_TRUE(m.swap_point_due(2, 3));
    EXPECT_EQ(*m.swap_point_due(2, 3), 40);
}

// A member that proved commit_lsn >= J is not stranded by an old member's missed write that folds afterwards: the
// fold records no miss at or below a member's own commit_lsn, and eligibility (c) treats an overlay slot at or
// below it as held.
TEST(ReadRouteMap, ReplacedMemberCaughtUpBeforeTheFoldIsNotStranded) {
    craft::read_route_map m;
    m.reset(3, /*L=*/-1);
    m.create(0, blk(0), PAGE);
    m.record_completion(0, 0, true);
    m.record_completion(0, 1, true); // durable on 0 and 1; member 2 (the OLD one) still in flight
    m.begin_replace(2, /*gen=*/1);
    m.finish_replace(2, /*J=*/0);
    m.advance_synced(2, 1, 0); // the new member reports commit_lsn 0 == J: it holds dLSN 0
    EXPECT_TRUE(m.eligible(2, blk(0), PAGE, 0)) << "overlay slot 0 <= its commit_lsn: held";
    m.record_completion(0, 2, false); // the old member's late miss completes the slot...
    m.fold_to(0);                     // ...and folds
    EXPECT_TRUE(m.caught_up(2)) << "the fold did not recreate a Missing entry the new member already covers";
    EXPECT_TRUE(m.eligible(2, blk(0), PAGE, 0));

    // A member that is genuinely behind still gets the miss.
    m.create(1, blk(1), PAGE);
    m.record_completion(1, 0, true);
    m.record_completion(1, 1, true);
    m.record_completion(1, 2, false);
    m.fold_to(1);
    EXPECT_FALSE(m.eligible(2, blk(1), PAGE, 1)) << "dLSN 1 is above its commit_lsn 0: missing";
    m.advance_synced(2, 1, 1);
    EXPECT_TRUE(m.eligible(2, blk(1), PAGE, 1));
}

// A resolution leg still running against the OLD backend of a slot does not credit the slot's new member.
TEST(ReadRouteMap, ResolutionByAReplacedBackendDoesNotCreditTheNewMember) {
    craft::read_route_map m;
    m.reset(3, /*L=*/-1);
    for (std::size_t i = 0; i < 3; ++i)
        m.advance_synced(i, 0, -1);
    m.create(0, blk(0), PAGE);
    m.record_completion(0, 0, true); // sub-quorum: one holder
    m.record_completion(0, 1, false);
    m.record_completion(0, 2, false);
    m.begin_replace(2, /*gen=*/1);
    m.finish_replace(2, /*J=*/-1);
    m.advance_synced(2, 1, -1);
    m.note_filled(0, 2, /*gen=*/0); // the OLD member (gen 0) resolved it as leader
    EXPECT_FALSE(m.eligible(2, blk(0), PAGE, 0)) << "durable now, but the new member was not credited";
    EXPECT_TRUE(m.eligible(0, blk(0), PAGE, 0));
    m.note_filled(0, 2, /*gen=*/1); // the current backend resolving it does credit it
    EXPECT_TRUE(m.eligible(2, blk(0), PAGE, 0));
}

// The keep_alive gate is generation-scoped: a leg still out to a replaced backend neither
// blocks a leg to the slot's new backend nor, when it completes, releases the new leg's gate.
TEST(ReadRouteMap, LegGatesAreGenerationScoped) {
    craft::read_route_map m;
    m.reset(3, /*L=*/-1);
    EXPECT_TRUE(m.try_begin_keepalive(2, 0));
    EXPECT_TRUE(m.try_begin_keepalive(2, 1)) << "the new backend's leg may start while the old one is out";
    m.end_keepalive(2, 0);
    EXPECT_FALSE(m.try_begin_keepalive(2, 1));
    m.end_keepalive(2, 1);
    EXPECT_TRUE(m.try_begin_keepalive(2, 1));
}

// With a single member, replacing it leaves no eligible reader. A read that finds no eligible
// member drives keep_alives, so a later read is admitted without a write, flush or probe in between.
TEST(CraftClient, ReadAfterReplacingTheOnlyMemberRecoversWithoutAWrite) {
    auto set = craft::make_mem_replica_group(boost::uuids::random_generator()(), 1, PAGE);
    std::vector< std::shared_ptr< craft::craft_replica > > backends(set.replicas.begin(), set.replicas.end());
    auto client = std::make_shared< craft::craft_client >(std::move(backends), 0);
    ASSERT_TRUE(rg(client->login(TOKEN)).has_value());
    auto a = page_of(0xC3);
    ASSERT_TRUE(wr(*client, 2, a));
    ASSERT_FALSE(client->replace_member(set.replicas[0]->id(), set.replicas[0]));
    ASSERT_FALSE(client->route_caught_up(0));
    // NOT_ELIGIBLE first; the keep_alive that read sends admits the member once it completes, asynchronously: retry
    // against a deadline, not a count, which back-to-back reads can use up before it lands.
    bool served = false;
    auto const deadline = std::chrono::steady_clock::now() + std::chrono::seconds{5};
    while (!served && std::chrono::steady_clock::now() < deadline) {
        auto buf = std::vector< uint8_t >(PAGE);
        served = rd_ok(*client, 2, buf) && buf == a;
        if (!served) std::this_thread::sleep_for(std::chrono::milliseconds{1});
    }
    EXPECT_TRUE(served);
    EXPECT_TRUE(client->route_caught_up(0));
}

namespace {
// Wraps a replica and counts the ops it carried, so a test can tell which backend a write reached.
class counting_replica final : public craft::craft_replica {
public:
    explicit counting_replica(std::shared_ptr< craft::craft_replica > inner) : inner_{std::move(inner)} {}
    std::atomic< int > writes{0};
    std::atomic< int > reads{0};
    std::atomic< int > resolutions{0};
    std::atomic< uint64_t > resolution_token{0}; // client_token of the last request_resolution header
    std::mutex mu;
    std::vector< int64_t > dlsns; // every dLSN this backend was sent, in arrival order

    async_result< LoginResult > login(uint64_t client_token) override { return inner_->login(client_token); }
    async_status logout(client_hdr hdr) override { return inner_->logout(hdr); }
    async_result< lsn_pair > write(::io_uring* q, client_hdr hdr, int64_t dlsn, uint64_t addr, uint64_t len,
                                   sisl::sg_list data) override {
        ++writes;
        {
            std::lock_guard< std::mutex > g{mu};
            dlsns.push_back(dlsn);
        }
        return inner_->write(q, hdr, dlsn, addr, len, std::move(data));
    }
    async_result< read_result > read(::io_uring* q, client_hdr hdr, int64_t read_lsn, uint64_t addr, uint64_t len,
                                     sisl::sg_list dest) override {
        ++reads;
        return inner_->read(q, hdr, read_lsn, addr, len, std::move(dest));
    }
    async_result< lsn_pair > keep_alive(::io_uring* q, client_hdr hdr) override { return inner_->keep_alive(q, hdr); }
    std::atomic< int > swap_points{0};
    std::atomic< int64_t > swap_point_j{-2};
    std::atomic< bool > refuse_swap_point{false}; // answers REPLICA_DOWN, as a member still installing would refuse
    async_status swap_point(::io_uring* q, client_hdr hdr, int64_t j) override {
        ++swap_points;
        if (refuse_swap_point) co_return std::unexpected(craft::make_error_condition(craft::craft_error::REPLICA_DOWN));
        swap_point_j = j;
        co_return co_await inner_->swap_point(q, hdr, j);
    }
    async_result< resolution_result > request_resolution(::io_uring* q, client_hdr hdr, int64_t upto) override {
        ++resolutions;
        resolution_token = hdr.client_token;
        return inner_->request_resolution(q, hdr, upto);
    }
    peer_id_t id() const override { return inner_->id(); }

private:
    std::shared_ptr< craft::craft_replica > inner_;
};
} // namespace

// A replica move end to end, over the reference cluster: the slot's backend is swapped while the session stays up.
// Writes after the swap reach the new backend, the old one gets none, reads route around the new member until it
// proves it holds everything up to the swap point, and then it serves reads again.
TEST(CraftClient, ReplaceMemberRoutesAroundTheNewMemberUntilItCatchesUp) {
    auto set = craft::make_mem_replica_group(boost::uuids::random_generator()(), 3, PAGE);
    std::vector< std::shared_ptr< counting_replica > > legs;
    std::vector< std::shared_ptr< craft::craft_replica > > backends;
    for (auto const& r : set.replicas) {
        legs.push_back(std::make_shared< counting_replica >(r));
        backends.push_back(legs.back());
    }
    auto client = std::make_shared< craft::craft_client >(std::move(backends), 0);
    ASSERT_TRUE(rg(client->login(TOKEN)).has_value());
    auto a = page_of(0xA1);
    ASSERT_TRUE(wr(*client, 3, a));

    // Swap member 2 for a new backend (here: the same server behind a fresh proxy, so it really holds the data).
    auto fresh = std::make_shared< counting_replica >(set.replicas[2]);
    ASSERT_FALSE(client->replace_member(set.replicas[2]->id(), fresh));
    EXPECT_FALSE(client->route_caught_up(2)) << "untrusted until it reports its own commit_lsn";

    int const old_writes = legs[2]->writes.load();
    auto b = page_of(0xB2);
    ASSERT_TRUE(wr(*client, 4, b));
    EXPECT_EQ(legs[2]->writes.load(), old_writes) << "the replaced backend gets no new write";
    EXPECT_EQ(fresh->writes.load(), 1) << "the new backend gets every write issued after the swap";

    // Reads stay correct throughout (whether or not a read's own keep_alive has already let the new member in; the
    // gating itself is pinned down by ReadRouteMap.ReplaceMemberGatesReadsOnTheReplacePoint).
    for (int i = 0; i < 4; ++i)
        EXPECT_EQ(rd(*client, 3), a);

    EXPECT_EQ(craft::member_ids(client)[2], set.replicas[2]->id());
    EXPECT_EQ(craft::backend_id(fresh), set.replicas[2]->id());
    ASSERT_TRUE(rg(client->flush(nullptr)).has_value()); // keep_alive: the new member reports its commit_lsn
    EXPECT_TRUE(client->route_caught_up(2));
    for (int i = 0; i < 6; ++i)
        EXPECT_EQ(rd(*client, 4), b);
    EXPECT_GT(fresh->reads.load(), 0) << "once caught up it serves reads again (rotating start)";
}

// The swapped-in member is told J, the swap point, on the keep_alive drive, until it takes it: it may refuse a while
// (a member installing a snapshot answers OFFLINE). Once it took J, no keep_alive sends it again.
TEST(CraftClient, ASwappedInMemberIsToldTheSwapPointUntilItTakesIt) {
    auto set = craft::make_mem_replica_group(boost::uuids::random_generator()(), 3, PAGE);
    std::vector< std::shared_ptr< craft::craft_replica > > backends(set.replicas.begin(), set.replicas.end());
    auto client = std::make_shared< craft::craft_client >(std::move(backends), 0);
    ASSERT_TRUE(rg(client->login(TOKEN)).has_value());
    auto a = page_of(0xA1);
    auto b = page_of(0xA2);
    ASSERT_TRUE(wr(*client, 3, a));
    ASSERT_TRUE(wr(*client, 4, b));

    auto fresh = std::make_shared< counting_replica >(set.replicas[2]);
    fresh->refuse_swap_point = true;
    ASSERT_FALSE(client->replace_member(set.replicas[2]->id(), fresh));
    int64_t const j = 1; // two writes reserved dLSNs 0 and 1 before the swap

    auto const drive = [&client](std::size_t exclude = craft::k_no_leg) {
        craft::drive_keepalives(client, exclude);
        // The drive is detached: wait for the leg to finish (one outstanding per member).
        for (int i = 0; i < 200 && client->detached_legs() > 0; ++i)
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
    };
    drive(/*exclude=*/2); // as a read served by the new member drives the others
    EXPECT_EQ(fresh->swap_points.load(), 1) << "sent on the next keep_alive, even to the leg a read was served by";
    EXPECT_EQ(fresh->swap_point_j.load(), -2) << "refused";
    drive();
    EXPECT_EQ(fresh->swap_points.load(), 2) << "sent again, as it wasn't taken";

    fresh->refuse_swap_point = false;
    drive();
    EXPECT_EQ(fresh->swap_points.load(), 3);
    EXPECT_EQ(fresh->swap_point_j.load(), j) << "J, not the dLSN of any write it got";
    EXPECT_EQ(set.replicas[2]->swap_point_received(), j);
    drive();
    EXPECT_EQ(fresh->swap_points.load(), 3) << "taken: not sent again";
}

namespace {
// The keep_alive legs a client drove are detached: wait for every one to finish.
void settle_legs(std::shared_ptr< craft::craft_client > const& c) {
    for (int i = 0; i < 200 && craft::detached_legs(c) > 0; ++i)
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
}
} // namespace

// A client that logs in with a member swapped in that it never told (a new process, or a swap made while it was down)
// tells every member the login's L as its swap point: a member that joined empty stays pending until it learns one.
TEST(CraftClient, ALoginTellsEveryMemberItsDLSNAsTheSwapPoint) {
    auto set = craft::make_mem_replica_group(boost::uuids::random_generator()(), 3, PAGE);
    std::vector< std::shared_ptr< craft::craft_replica > > backends(set.replicas.begin(), set.replicas.end());
    auto first = std::make_shared< craft::craft_client >(backends, 0);
    ASSERT_TRUE(rg(first->login(TOKEN)).has_value());
    auto a = page_of(0xB1);
    ASSERT_TRUE(wr(*first, 3, a)); // dLSN 0, everywhere
    ASSERT_TRUE(wr(*first, 4, a)); // dLSN 1, everywhere
    settle_legs(first);

    auto second = std::make_shared< craft::craft_client >(backends, 0);
    ASSERT_TRUE(rg(second->login(TOKEN + 1)).has_value());
    int64_t const L = 1;                                 // both writes were acked by every member
    ASSERT_TRUE(rg(second->flush(nullptr)).has_value()); // its keep_alives carry the swap points
    for (auto const& r : set.replicas)
        EXPECT_EQ(r->swap_point_received(), L);
}

// A swap point a session never delivered is replaced by the next login's L: the member has to hold everything up to L
// anyway, and every dLSN above it reaches the member.
TEST(CraftClient, AReloginTellsAMemberItsDLSNInPlaceOfAnUndeliveredSwapPoint) {
    auto set = craft::make_mem_replica_group(boost::uuids::random_generator()(), 3, PAGE);
    std::vector< std::shared_ptr< craft::craft_replica > > backends(set.replicas.begin(), set.replicas.end());
    auto first = std::make_shared< craft::craft_client >(backends, 0);
    ASSERT_TRUE(rg(first->login(TOKEN)).has_value());
    auto a = page_of(0xC1);
    ASSERT_TRUE(wr(*first, 3, a)); // dLSN 0, everywhere

    auto fresh = std::make_shared< counting_replica >(set.replicas[2]);
    fresh->refuse_swap_point = true;
    ASSERT_FALSE(first->replace_member(set.replicas[2]->id(), fresh)); // J = 0
    ASSERT_TRUE(wr(*first, 4, a));                                     // dLSN 1, to the new member too
    ASSERT_TRUE(wr(*first, 5, a));                                     // dLSN 2
    settle_legs(first);
    EXPECT_GT(fresh->swap_points.load(), 0) << "the writes drove its swap point";
    EXPECT_EQ(fresh->swap_point_j.load(), -2) << "never taken";

    fresh->refuse_swap_point = false;
    std::vector< std::shared_ptr< craft::craft_replica > > now{set.replicas[0], set.replicas[1], fresh};
    auto second = std::make_shared< craft::craft_client >(std::move(now), 0);
    ASSERT_TRUE(rg(second->login(TOKEN + 1)).has_value());
    int64_t const L = 2;
    ASSERT_TRUE(rg(second->flush(nullptr)).has_value());
    EXPECT_EQ(fresh->swap_point_j.load(), L) << "the new login's L, not the J it never took";
    EXPECT_EQ(set.replicas[2]->swap_point_received(), L);
}

// Every write lands on the old backend or the new one, and every dLSN above the old backend's last one reaches the
// new backend: the reserve -> publish -> issued() handshake, exercised with a writer thread racing replace_member.
TEST(CraftClient, WritesRacingReplaceMemberAreNeverLost) {
    auto set = craft::make_mem_replica_group(boost::uuids::random_generator()(), 3, PAGE);
    std::vector< std::shared_ptr< counting_replica > > legs;
    std::vector< std::shared_ptr< craft::craft_replica > > backends;
    for (auto const& r : set.replicas) {
        legs.push_back(std::make_shared< counting_replica >(r));
        backends.push_back(legs.back());
    }
    auto client = std::make_shared< craft::craft_client >(std::move(backends), 0);
    ASSERT_TRUE(rg(client->login(TOKEN)).has_value());

    // Handshake: the swap starts once a quarter of the writes are done, and the writer cannot pass three quarters
    // until the swap has returned -- so writes race replace_member in between, and the last quarter is guaranteed
    // to be issued after it, on any schedule.
    constexpr int k_writes = 2000;
    std::atomic< bool > ok{true};
    std::atomic< bool > swapped{false};
    auto fresh = std::make_shared< counting_replica >(set.replicas[2]);
    std::thread writer([&] {
        for (int i = 0; i < k_writes; ++i) {
            if (i == 3 * k_writes / 4)
                while (!swapped.load(std::memory_order_acquire)) {}
            auto buf = page_of(static_cast< uint8_t >(i));
            if (!wr(*client, static_cast< uint64_t >(i % 64), buf)) ok = false;
        }
    });
    while (legs[0]->writes.load() < k_writes / 4) {}
    EXPECT_FALSE(client->replace_member(set.replicas[2]->id(), fresh));
    swapped.store(true, std::memory_order_release);
    writer.join();
    ASSERT_TRUE(ok.load());

    std::set< int64_t > out(legs[2]->dlsns.begin(), legs[2]->dlsns.end());
    std::set< int64_t > in(fresh->dlsns.begin(), fresh->dlsns.end());
    ASSERT_FALSE(out.empty());
    ASSERT_FALSE(in.empty()) << "the swap happened mid-stream";
    int64_t const last = *std::max_element(legs[0]->dlsns.begin(), legs[0]->dlsns.end());
    int64_t const out_max = *out.rbegin();
    for (int64_t d = 0; d <= last; ++d) {
        EXPECT_TRUE(out.count(d) || in.count(d)) << "dLSN " << d << " reached neither the old nor the new backend";
        if (d > out_max) EXPECT_TRUE(in.count(d)) << "dLSN " << d << " is above the old backend's last write";
    }
}

// The new member really lags: an empty replica of the same volume that never received the old writes. It stays
// out of reads (its commit_lsn never reaches J), reads keep returning the data from the other members, and writes
// keep succeeding on the remaining quorum.
TEST(CraftClient, ALaggingReplacementIsKeptOutOfReads) {
    auto const vid = boost::uuids::random_generator()();
    auto set = craft::make_mem_replica_group(vid, 3, PAGE);
    std::vector< std::shared_ptr< craft::craft_replica > > backends(set.replicas.begin(), set.replicas.end());
    auto client = std::make_shared< craft::craft_client >(std::move(backends), 0);
    ASSERT_TRUE(rg(client->login(TOKEN)).has_value());
    auto a = page_of(0xD1);
    for (uint64_t b = 0; b < 4; ++b)
        ASSERT_TRUE(wr(*client, b, a));

    // A fresh, empty replica of the volume with an id no current member has (index 3 of a separate group).
    auto empty_group = craft::make_mem_replica_group(vid, 4, PAGE);
    auto lagging = std::make_shared< counting_replica >(empty_group.replicas[3]);
    ASSERT_FALSE(client->replace_member(set.replicas[2]->id(), lagging));

    auto b2 = page_of(0xD2);
    ASSERT_TRUE(wr(*client, 5, b2)) << "A and B still make the quorum";
    ASSERT_TRUE(rg(client->flush(nullptr)).has_value());
    for (int i = 0; i < 6; ++i) {
        EXPECT_EQ(rd(*client, static_cast< uint64_t >(i % 4)), a);
        EXPECT_EQ(rd(*client, 5), b2);
    }
    EXPECT_FALSE(client->route_caught_up(2)) << "below the replace point";
    EXPECT_EQ(lagging->reads.load(), 0) << "no read is routed to a member that lacks the data";
}

// A failed write stays unresolved across a swap: no resolution request reaches the slot's new backend (or any
// other) during the session, and the frontier stays pinned until the next login resolves the slot.
TEST(CraftClient, AFailedWriteStaysUnresolvedAcrossASwap) {
    auto cl = make_cluster(3);
    auto v0 = page_of(0x50);
    auto v1 = page_of(0x51);
    auto v2 = page_of(0x52);
    ASSERT_TRUE(wr(*cl.client, 7, v0));  // dLSN 0
    write_subquorum_unhealed(cl, 7, v1); // dLSN 1: failed
    ASSERT_EQ(cl.client->commit_lsn(), 0) << "pinned by the unresolved slot";

    auto fresh = std::make_shared< counting_replica >(cl.set.replicas[0]); // the leader's slot, new proxy
    ASSERT_FALSE(cl.client->replace_member(cl.set.replicas[0]->id(), fresh));
    ASSERT_TRUE(wr(*cl.client, 8, v2)); // a healthy write after the swap
    ASSERT_TRUE(rg(cl.client->flush(nullptr)).has_value());
    EXPECT_EQ(fresh->resolutions.load(), 0) << "no mid-session resolution";
    EXPECT_EQ(cl.client->commit_lsn(), 0) << "still pinned: the next login resolves it";
}

TEST(CraftClient, ReplaceMemberRejectsBadArguments) {
    auto cl = make_gated_cluster(3);
    auto const other = std::make_shared< counting_replica >(cl.set.replicas[1]);
    EXPECT_EQ(craft::replace_member(cl.client, boost::uuids::random_generator()(), other), // the public verb
              make_error_condition(std::errc::no_such_device));
    EXPECT_EQ(cl.client->replace_member(cl.set.replicas[0]->id(), other),
              make_error_condition(std::errc::invalid_argument))
        << "member 1 would be in the set twice";
    EXPECT_EQ(cl.client->replace_member(cl.set.replicas[0]->id(), nullptr),
              make_error_condition(std::errc::invalid_argument));
    EXPECT_EQ(cl.client->replica_count(), 3u);
}

int main(int argc, char* argv[]) {
    int parsed_argc = argc;
    ::testing::InitGoogleTest(&parsed_argc, argv);
    SISL_OPTIONS_LOAD(parsed_argc, argv, logging);
    sisl::logging::SetLogger(std::string(argv[0]));
    sisl::logging::SetLogPattern("[%D %T%z] [%^%L%$] [%t] %v");
    return RUN_ALL_TESTS();
}
