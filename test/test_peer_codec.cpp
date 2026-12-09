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

// The peer plane's wire v2 codec (include/craft/peer.hpp) and the caller's fetch loop (peer::fetch_all), with no
// transport: round trips, every refusal, and paging through a fake responder.

#include <cstddef>
#include <cstdint>
#include <cstring>
#include <deque>
#include <map>
#include <vector>

#include <gtest/gtest.h>

#include <boost/uuid/random_generator.hpp>

#include <craft/peer.hpp>
#include <craft/wire.hpp>

#include "craft_test_util.hpp" // rg (sync_get)

using namespace craft;
using craft::test::rg;

namespace {

peer_ctx ctx() { return peer_ctx{boost::uuids::random_generator()(), 7, 3}; }

std::vector< uint8_t > bytes(std::size_t n, uint8_t seed) {
    std::vector< uint8_t > v(n);
    for (std::size_t i = 0; i < n; ++i)
        v[i] = static_cast< uint8_t >(seed + i);
    return v;
}

JournalSlot data_slot(int64_t lsn, uint64_t term, std::vector< uint8_t >& buf) {
    JournalSlot s;
    s.lsn = lsn;
    s.term = term;
    s.lba = static_cast< lba_t >(lsn * 2);
    s.len = 1;
    s.data.size = buf.size();
    s.data.iovs.push_back(iovec{buf.data(), buf.size()});
    return s;
}

std::vector< uint8_t > flatten(peer::fetch_data_rsp_encoded const& e) {
    std::vector< uint8_t > out(e.header);
    for (auto const& b : e.data_blobs)
        out.insert(out.end(), b.cbytes(), b.cbytes() + b.size());
    out.insert(out.end(), e.csums.begin(), e.csums.end());
    return out;
}

std::expected< fetch_result, peer::decode_error > decode(std::vector< uint8_t >& flat) {
    return peer::decode_fetch_data_rsp(sisl::io_blob{flat.data(), static_cast< uint32_t >(flat.size()), false});
}

} // namespace

TEST(PeerCodec, PollRoundTrips) {
    auto const c = ctx();
    auto const req = peer::encode_get_rs_commit_lsn_req(c, true);
    ASSERT_EQ(req.size(), sizeof(wire::get_rs_commit_lsn_req));
    auto const d = peer::decode_get_rs_commit_lsn_req(req);
    ASSERT_TRUE(d.has_value());
    EXPECT_EQ(d->ctx.partition_id, c.partition_id);
    EXPECT_EQ(d->ctx.leader_raft_term, 7u);
    EXPECT_EQ(d->ctx.session_term, 3u);
    EXPECT_TRUE(d->is_login);

    poll_reply const r{lsn_pair{10, 12}, 3, 4, 5, true, 1500};
    auto const rsp = peer::decode_get_rs_commit_lsn_rsp(peer::encode_get_rs_commit_lsn_rsp(r));
    ASSERT_TRUE(rsp.has_value());
    EXPECT_EQ(rsp->lsns.commit_lsn, 10);
    EXPECT_EQ(rsp->lsns.last_append_lsn, 12);
    EXPECT_EQ(rsp->session_term, 3u);
    EXPECT_EQ(rsp->fence_term, 4u);
    EXPECT_EQ(rsp->journal_floor, 5);
    EXPECT_TRUE(rsp->snapshot_receiving);
    EXPECT_EQ(rsp->client_quiet_ms, 1500);
}

TEST(PeerCodec, AReplyThatHasNotHeardFromTheClientSaysSo) {
    // -1 (no op from the session's client since the responder started) goes out without the flag, and reads back -1.
    poll_reply const r{lsn_pair{10, 12}, 3, 3};
    auto const enc = peer::encode_get_rs_commit_lsn_rsp(r);
    EXPECT_EQ(enc[offsetof(wire::get_rs_commit_lsn_rsp, flags)], 0);
    auto const rsp = peer::decode_get_rs_commit_lsn_rsp(enc);
    ASSERT_TRUE(rsp.has_value());
    EXPECT_EQ(rsp->client_quiet_ms, -1);

    // 0 (an op this millisecond) is a report, not "not reported".
    auto const now = peer::decode_get_rs_commit_lsn_rsp(
        peer::encode_get_rs_commit_lsn_rsp(poll_reply{lsn_pair{10, 12}, 3, 3, -1, false, 0}));
    ASSERT_TRUE(now.has_value());
    EXPECT_EQ(now->client_quiet_ms, 0);
}

TEST(PeerCodec, AQuietTimeTooLongForTheWireSaturates) {
    poll_reply const r{lsn_pair{10, 12}, 3, 3, -1, false, int64_t{1} << 40};
    auto const rsp = peer::decode_get_rs_commit_lsn_rsp(peer::encode_get_rs_commit_lsn_rsp(r));
    ASSERT_TRUE(rsp.has_value());
    EXPECT_EQ(rsp->client_quiet_ms, int64_t{UINT32_MAX});
}

TEST(PeerCodec, AReplyFromBeforeTheQuietTimeReadsAsNotReported) {
    // A responder from before client_quiet_ms wrote every reserved byte 0: the flag is clear, so the field reads as
    // not reported, and every older field decodes as it always did.
    std::vector< uint8_t > old(sizeof(wire::get_rs_commit_lsn_rsp), 0);
    int64_t const commit = 10, append = 12, floor = 5;
    uint64_t const term = 3, fence = 4;
    std::memcpy(old.data() + offsetof(wire::get_rs_commit_lsn_rsp, commit_lsn), &commit, sizeof(commit));
    std::memcpy(old.data() + offsetof(wire::get_rs_commit_lsn_rsp, last_append_lsn), &append, sizeof(append));
    std::memcpy(old.data() + offsetof(wire::get_rs_commit_lsn_rsp, session_term), &term, sizeof(term));
    std::memcpy(old.data() + offsetof(wire::get_rs_commit_lsn_rsp, fence_term), &fence, sizeof(fence));
    std::memcpy(old.data() + offsetof(wire::get_rs_commit_lsn_rsp, journal_floor), &floor, sizeof(floor));
    old[offsetof(wire::get_rs_commit_lsn_rsp, snapshot_receiving)] = 1;
    auto const rsp = peer::decode_get_rs_commit_lsn_rsp(old);
    ASSERT_TRUE(rsp.has_value());
    EXPECT_EQ(rsp->lsns.commit_lsn, 10);
    EXPECT_EQ(rsp->lsns.last_append_lsn, 12);
    EXPECT_EQ(rsp->session_term, 3u);
    EXPECT_EQ(rsp->fence_term, 4u);
    EXPECT_EQ(rsp->journal_floor, 5);
    EXPECT_TRUE(rsp->snapshot_receiving);
    EXPECT_EQ(rsp->client_quiet_ms, -1);

    // Bytes in the field without the flag are ignored, as reserved bytes are.
    old[offsetof(wire::get_rs_commit_lsn_rsp, client_quiet_ms)] = 0x7f;
    auto const ignored = peer::decode_get_rs_commit_lsn_rsp(old);
    ASSERT_TRUE(ignored.has_value());
    EXPECT_EQ(ignored->client_quiet_ms, -1);
}

TEST(PeerCodec, ARequestOfAnotherVersionIsRefused) {
    auto req = peer::encode_get_rs_commit_lsn_req(ctx(), false);
    req[0] = 1; // peer_version 1
    EXPECT_EQ(peer::decode_get_rs_commit_lsn_req(req).error(), peer::decode_error::bad_version);
    auto f = peer::encode_fetch_data_req(ctx(), {{0, 9}}, 0);
    f[0] = 3;
    EXPECT_EQ(peer::decode_fetch_data_req(f).error(), peer::decode_error::bad_version);
}

TEST(PeerCodec, ShortPayloadsAreRefused) {
    auto req = peer::encode_get_rs_commit_lsn_req(ctx(), false);
    req.pop_back();
    EXPECT_EQ(peer::decode_get_rs_commit_lsn_req(req).error(), peer::decode_error::truncated);
    auto rsp = peer::encode_get_rs_commit_lsn_rsp(poll_reply{});
    rsp.pop_back();
    EXPECT_EQ(peer::decode_get_rs_commit_lsn_rsp(rsp).error(), peer::decode_error::truncated);
    auto f = peer::encode_fetch_data_req(ctx(), {{0, 9}, {20, 29}}, 4096);
    f.pop_back();
    EXPECT_EQ(peer::decode_fetch_data_req(f).error(), peer::decode_error::truncated);
}

TEST(PeerCodec, FetchRequestRoundTrips) {
    auto const c = ctx();
    std::vector< lsn_range > const ranges{{0, 9}, {20, 20}, {100, 1u << 20}};
    auto const d = peer::decode_fetch_data_req(peer::encode_fetch_data_req(c, ranges, 65536));
    ASSERT_TRUE(d.has_value());
    EXPECT_EQ(d->ctx.partition_id, c.partition_id);
    EXPECT_EQ(d->ranges, ranges);
    EXPECT_EQ(d->max_bytes, 65536u);
}

TEST(PeerCodec, BadRangesAreRefused) {
    auto bad = [](std::vector< lsn_range > r) {
        return peer::decode_fetch_data_req(peer::encode_fetch_data_req(ctx(), r, 0));
    };
    EXPECT_EQ(bad({}).error(), peer::decode_error::malformed) << "no range";
    EXPECT_EQ(bad({{5, 4}}).error(), peer::decode_error::malformed) << "inverted";
    EXPECT_EQ(bad({{-1, 4}}).error(), peer::decode_error::malformed) << "negative";
    EXPECT_EQ(bad({{0, 9}, {9, 12}}).error(), peer::decode_error::malformed) << "overlapping";
    EXPECT_EQ(bad({{10, 19}, {0, 9}}).error(), peer::decode_error::malformed) << "unordered";
    std::vector< lsn_range > many;
    for (int64_t i = 0; i <= wire::k_fetch_max_ranges; ++i)
        many.push_back({2 * i, 2 * i});
    EXPECT_EQ(bad(many).error(), peer::decode_error::malformed) << "more than k_fetch_max_ranges";
    auto f = peer::encode_fetch_data_req(ctx(), {{0, 9}}, 0);
    f.push_back(0);
    EXPECT_EQ(peer::decode_fetch_data_req(f).error(), peer::decode_error::malformed) << "trailing bytes";
}

// Data, zero and Empty slots, with their terms, next and reclaimed_below; the data goes out zero-copy.
TEST(PeerCodec, FetchReplyRoundTrips) {
    auto b1 = bytes(4096, 1);
    auto b4 = bytes(8192, 9);
    fetch_result r;
    r.session_term = 6;
    r.next = 42;
    r.reclaimed_below = 0;
    r.slots.push_back(data_slot(1, 5, b1));
    JournalSlot z;
    z.lsn = 2;
    z.term = 5;
    z.all_zeros = true;
    z.len = 3;
    r.slots.push_back(z);
    JournalSlot e;
    e.lsn = 3;
    e.term = 6;
    e.is_empty = true;
    r.slots.push_back(e);
    r.slots.push_back(data_slot(4, 6, b4));

    auto const enc = peer::encode_fetch_data_rsp(r);
    ASSERT_EQ(enc.data_blobs.size(), 2u);
    EXPECT_EQ(enc.data_blobs[0].cbytes(), b1.data()) << "zero-copy: the blob points at the slot's own bytes";
    EXPECT_EQ(enc.size(), sizeof(wire::fetch_data_rsp) + 4 * sizeof(wire::fetch_slot_desc) + 4096 + 8192);

    auto flat = flatten(enc);
    auto const d = decode(flat);
    ASSERT_TRUE(d.has_value());
    EXPECT_EQ(d->session_term, 6u);
    EXPECT_EQ(d->next, 42);
    EXPECT_EQ(d->reclaimed_below, 0);
    ASSERT_EQ(d->slots.size(), 4u);
    EXPECT_EQ(d->slots[0].term, 5u);
    EXPECT_EQ(d->slots[0].lba, 2u);
    ASSERT_EQ(d->slots[0].data.size, 4096u);
    EXPECT_EQ(std::memcmp(d->slots[0].data.iovs[0].iov_base, b1.data(), 4096), 0);
    EXPECT_TRUE(d->slots[1].all_zeros);
    EXPECT_EQ(d->slots[1].len, 3u);
    EXPECT_EQ(d->slots[1].data.size, 0u);
    EXPECT_TRUE(d->slots[2].is_empty);
    EXPECT_EQ(d->slots[2].term, 6u);
    EXPECT_EQ(std::memcmp(d->slots[3].data.iovs[0].iov_base, b4.data(), 8192), 0);
}

// Per-LBA checksums ride the reply (in a section after the data), per slot and in order; a slot may send none.
TEST(PeerCodec, ChecksumsRoundTrip) {
    auto b1 = bytes(3 * 4096, 1);
    auto b2 = bytes(4096, 7);
    fetch_result r;
    r.slots.push_back(data_slot(1, 5, b1));
    r.slots[0].len = 3;
    r.slots[0].csums = {0x1111, 0x2222, 0x3333};
    r.slots.push_back(data_slot(2, 5, b2)); // none sent
    r.slots.push_back(data_slot(3, 5, b2));
    r.slots[2].csums = {0xBEEF};
    auto const enc = peer::encode_fetch_data_rsp(r);
    EXPECT_EQ(enc.csums.size(), 4 * sizeof(uint16_t));
    EXPECT_EQ(enc.blobs().size(), 1u + 3u + 1u) << "header, three data slots, the checksum section";
    auto flat = flatten(enc);
    auto const d = decode(flat);
    ASSERT_TRUE(d.has_value());
    EXPECT_EQ(d->slots[0].csums, (std::vector< uint16_t >{0x1111, 0x2222, 0x3333}));
    EXPECT_TRUE(d->slots[1].csums.empty());
    EXPECT_EQ(d->slots[2].csums, (std::vector< uint16_t >{0xBEEF}));
    EXPECT_EQ(std::memcmp(d->slots[2].data.iovs[0].iov_base, b2.data(), 4096), 0) << "data unaffected";
}

TEST(PeerCodec, BadChecksumsAreRefused) {
    auto b = bytes(2 * 4096, 2);
    auto enc_of = [](fetch_result const& r) { return flatten(peer::encode_fetch_data_rsp(r)); };
    fetch_result r;
    r.slots.push_back(data_slot(1, 1, b));
    r.slots[0].len = 2;
    r.slots[0].csums = {1}; // one CRC for two LBAs
    auto f = enc_of(r);
    EXPECT_EQ(decode(f).error(), peer::decode_error::malformed) << "csum_count must be 0 or len";

    r.slots[0].csums = {1, 2};
    f = enc_of(r);
    f.pop_back();
    EXPECT_EQ(decode(f).error(), peer::decode_error::truncated) << "checksum section cut short";

    fetch_result z;
    JournalSlot s;
    s.lsn = 4;
    s.all_zeros = true;
    s.len = 1;
    z.slots.push_back(s);
    f = enc_of(z);
    // a zero write claiming a checksum
    std::size_t const desc0 = sizeof(wire::fetch_data_rsp);
    uint32_t one = 1;
    std::memcpy(f.data() + desc0 + offsetof(wire::fetch_slot_desc, csum_count), &one, sizeof(one));
    f.push_back(0);
    f.push_back(0);
    EXPECT_EQ(decode(f).error(), peer::decode_error::malformed) << "no checksums on a zero write or an Empty verdict";
}

TEST(PeerCodec, BadFetchRepliesAreRefused) {
    auto b = bytes(512, 3);
    fetch_result r;
    r.slots.push_back(data_slot(5, 1, b));
    r.slots.push_back(data_slot(4, 1, b)); // out of order
    auto flat = flatten(peer::encode_fetch_data_rsp(r));
    EXPECT_EQ(decode(flat).error(), peer::decode_error::malformed) << "descriptors out of dLSN order";

    r.slots.pop_back();
    flat = flatten(peer::encode_fetch_data_rsp(r));
    flat.push_back(0);
    EXPECT_EQ(decode(flat).error(), peer::decode_error::malformed) << "trailing bytes";
    flat.resize(flat.size() - 2);
    EXPECT_EQ(decode(flat).error(), peer::decode_error::truncated) << "data cut short";

    fetch_result many;
    many.slots.resize(wire::k_fetch_max_slots + 1);
    for (std::size_t i = 0; i < many.slots.size(); ++i) {
        many.slots[i].lsn = static_cast< int64_t >(i);
        many.slots[i].all_zeros = true;
    }
    flat = flatten(peer::encode_fetch_data_rsp(many));
    EXPECT_EQ(decode(flat).error(), peer::decode_error::malformed) << "more than k_fetch_max_slots";
}

// A descriptor whose kind and bytes disagree: both Empty and a zero write, or a data slot with no bytes.
TEST(PeerCodec, ASlotWhoseKindAndBytesDisagreeIsRefused) {
    fetch_result z;
    JournalSlot s;
    s.lsn = 4;
    s.all_zeros = true;
    s.len = 1;
    z.slots.push_back(s);
    auto f = flatten(peer::encode_fetch_data_rsp(z));
    std::size_t const desc0 = sizeof(wire::fetch_data_rsp);
    f[desc0 + offsetof(wire::fetch_slot_desc, is_empty)] = 1;
    EXPECT_EQ(decode(f).error(), peer::decode_error::malformed) << "Empty and a zero write at once";

    fetch_result d;
    JournalSlot nodata;
    nodata.lsn = 4;
    nodata.len = 1; // a data slot, but no bytes
    d.slots.push_back(nodata);
    f = flatten(peer::encode_fetch_data_rsp(d));
    EXPECT_EQ(decode(f).error(), peer::decode_error::malformed) << "a data slot without its bytes";
}

TEST(PeerCodec, RangesFromNext) {
    std::vector< lsn_range > const r{{0, 9}, {20, 29}, {40, 49}};
    EXPECT_EQ(peer::ranges_from(r, 5), (std::vector< lsn_range >{{5, 9}, {20, 29}, {40, 49}}));
    EXPECT_EQ(peer::ranges_from(r, 15), (std::vector< lsn_range >{{20, 29}, {40, 49}}));
    EXPECT_EQ(peer::ranges_from(r, 45), (std::vector< lsn_range >{{45, 49}}));
    EXPECT_TRUE(peer::ranges_from(r, 50).empty());
    EXPECT_TRUE(peer::ranges_from(r, -1).empty()) << "-1: everything was covered";
}

// ── fetch_all against a scripted responder ──
namespace {
struct scripted_peer : craft_peer {
    std::deque< result< fetch_result > > replies;
    std::vector< std::vector< lsn_range > > asked;
    async_result< poll_reply > get_rs_commit_lsn(peer_ctx const&, bool) override { co_return poll_reply{}; }
    async_result< fetch_result > fetch_data(peer_ctx const&, std::vector< lsn_range > ranges, uint64_t) override {
        asked.push_back(ranges);
        auto r = std::move(replies.front());
        replies.pop_front();
        co_return r;
    }
};
fetch_result reply(std::vector< int64_t > lsns, int64_t next, uint64_t session_term = 3, int64_t reclaimed = -1) {
    fetch_result r;
    r.next = next;
    r.session_term = session_term;
    r.reclaimed_below = reclaimed;
    for (auto l : lsns) {
        JournalSlot s;
        s.lsn = l;
        s.all_zeros = true;
        r.slots.push_back(s);
    }
    return r;
}
} // namespace

TEST(PeerFetchAll, PagesThroughTheRanges) {
    scripted_peer p;
    p.replies.push_back(reply({0, 1, 2}, 3));
    p.replies.push_back(reply({3, 4}, 20, 3, 1));
    p.replies.push_back(reply({21, 25}, -1));
    std::vector< int64_t > got;
    auto const r = rg(peer::fetch_all(p, ctx(), {{0, 9}, {20, 29}}, 0, [&](fetch_result& c) {
        for (auto const& s : c.slots)
            got.push_back(s.lsn);
    }));
    ASSERT_TRUE(r.has_value());
    EXPECT_EQ(got, (std::vector< int64_t >{0, 1, 2, 3, 4, 21, 25}));
    EXPECT_EQ(r->replies, 3u);
    EXPECT_EQ(r->slots, 7u);
    EXPECT_EQ(r->reclaimed_below, 1);
    EXPECT_EQ(r->session_term, 3u);
    ASSERT_EQ(p.asked.size(), 3u);
    EXPECT_EQ(p.asked[1], (std::vector< lsn_range >{{3, 9}, {20, 29}}));
    EXPECT_EQ(p.asked[2], (std::vector< lsn_range >{{20, 29}}));
}

TEST(PeerFetchAll, StopsWhenTheResponderTakesALogin) {
    scripted_peer p;
    p.replies.push_back(reply({0}, 1, 3));
    p.replies.push_back(reply({1}, -1, 4)); // a login on the responder between two replies
    std::size_t chunks = 0;
    auto const r = rg(peer::fetch_all(p, ctx(), {{0, 9}}, 0, [&](fetch_result&) { ++chunks; }));
    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(r.error(), make_error_condition(craft_error::STALE_TERM));
    EXPECT_EQ(chunks, 1u) << "the second session's slots are not handed over";
}

TEST(PeerFetchAll, AReplyThatMakesNoProgressIsAnError) {
    scripted_peer p;
    p.replies.push_back(reply({0}, 0)); // next == the first requested dLSN
    std::size_t chunks = 0;
    auto const r = rg(peer::fetch_all(p, ctx(), {{0, 9}}, 0, [&](fetch_result&) { ++chunks; }));
    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(r.error(), std::make_error_condition(std::errc::protocol_error));
    EXPECT_EQ(chunks, 0u) << "an invalid reply is refused before the consumer sees (and installs) its slots";
}

// More separate holes than one request may carry: the ranges go in batches of k_fetch_max_ranges, and every one is
// covered.
TEST(PeerFetchAll, ManyHolesGoInBatches) {
    struct counting_peer : craft_peer {
        std::vector< std::size_t > sizes;
        async_result< poll_reply > get_rs_commit_lsn(peer_ctx const&, bool) override { co_return poll_reply{}; }
        async_result< fetch_result > fetch_data(peer_ctx const&, std::vector< lsn_range > ranges, uint64_t) override {
            sizes.push_back(ranges.size());
            fetch_result r;
            r.session_term = 3;
            for (auto const& g : ranges) {
                JournalSlot s;
                s.lsn = g.lo;
                s.all_zeros = true;
                r.slots.push_back(s);
            }
            co_return r;
        }
    } p;
    std::vector< lsn_range > holes;
    for (int64_t i = 0; i < 5000; ++i)
        holes.push_back({2 * i, 2 * i});
    std::size_t got = 0;
    auto const r = rg(peer::fetch_all(p, ctx(), holes, 0, [&](fetch_result& c) { got += c.slots.size(); }));
    ASSERT_TRUE(r.has_value());
    EXPECT_EQ(p.sizes, (std::vector< std::size_t >{wire::k_fetch_max_ranges, 5000 - wire::k_fetch_max_ranges}));
    EXPECT_EQ(got, 5000u);
}

// The provenance rule (HomeBlocks #224): a slot written at term s is dropped if the first login after s has a
// watermark below it.
TEST(PeerProvenance, ASlotALaterLoginDroppedIsNotHeld) {
    std::map< uint64_t, int64_t > const logins{{2, 10}, {5, 40}};
    EXPECT_FALSE(peer::dropped_by_a_later_login(logins, 10, 1)) << "at the next login's watermark: kept";
    EXPECT_TRUE(peer::dropped_by_a_later_login(logins, 11, 1)) << "above it: dropped";
    EXPECT_FALSE(peer::dropped_by_a_later_login(logins, 30, 2)) << "the next login after term 2 is term 5 (W=40)";
    EXPECT_TRUE(peer::dropped_by_a_later_login(logins, 41, 3));
    EXPECT_FALSE(peer::dropped_by_a_later_login(logins, 1000, 5)) << "the current session: no later login";
    EXPECT_FALSE(peer::dropped_by_a_later_login(logins, 1000, 0)) << "no term: cannot judge";
}

// A reply that is not a valid continuation of the request is refused before the consumer sees it: otherwise its
// omissions would be read as "not held".
TEST(PeerFetchAll, AnInvalidContinuationIsRefused) {
    std::vector< lsn_range > const asked{{0, 9}, {20, 29}};
    EXPECT_TRUE(peer::valid_continuation(asked, reply({0, 4}, 5)));
    EXPECT_TRUE(peer::valid_continuation(asked, reply({0, 4}, 20))) << "next may jump to the next range";
    EXPECT_TRUE(peer::valid_continuation(asked, reply({0, 25}, -1)));
    EXPECT_FALSE(peer::valid_continuation(asked, reply({0, 12}, 20))) << "a slot outside every requested range";
    EXPECT_FALSE(peer::valid_continuation(asked, reply({0}, 15))) << "next outside every requested range";
    EXPECT_FALSE(peer::valid_continuation(asked, reply({0, 5}, 3))) << "a slot at or past next";
    EXPECT_FALSE(peer::valid_continuation(asked, reply({0}, 40))) << "next past everything asked";

    scripted_peer p;
    p.replies.push_back(reply({0, 1}, 50)); // would silently skip the rest of the request
    std::size_t chunks = 0;
    auto const r = rg(peer::fetch_all(p, ctx(), asked, 0, [&](fetch_result&) { ++chunks; }));
    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(r.error(), std::make_error_condition(std::errc::protocol_error));
    EXPECT_EQ(chunks, 0u);
}

TEST(PeerFetchAll, ATransportErrorStopsTheLoop) {
    scripted_peer p;
    p.replies.push_back(reply({0}, 1));
    p.replies.push_back(std::unexpected(make_error_condition(craft_error::REPLICA_DOWN)));
    std::size_t chunks = 0;
    auto const r = rg(peer::fetch_all(p, ctx(), {{0, 9}}, 0, [&](fetch_result&) { ++chunks; }));
    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(r.error(), make_error_condition(craft_error::REPLICA_DOWN));
    EXPECT_EQ(chunks, 1u);
}
