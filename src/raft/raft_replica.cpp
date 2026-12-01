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

#include "raft/raft_replica.hpp"
#include "raft/raft_service.hpp" // for raft channel
#include "registry_mgr.hpp"
#include "raft/raft_state_machine.hpp" // for raft message payload types
#include "helper.hpp"
#include "craft/types.hpp"
#include "net/tcp_peer.hpp"

#include <algorithm>
#include <cstring>
#include <iterator>
#include <system_error>
#include <chrono>
#include <boost/uuid/string_generator.hpp>
#include <queue>
#include <ranges>

#include <sisl/logging/logging.h>

namespace craft {

namespace {

auto fail(craft_error e) { return std::unexpected(make_error_condition(e)); }

std::shared_ptr< std::vector< uint8_t > > take_payload(sisl::sg_list const& s) {
    auto b = std::make_shared< std::vector< uint8_t > >();
    b->reserve(s.size);
    for (auto const& io : s.iovs) {
        auto const* p = static_cast< uint8_t const* >(io.iov_base);
        b->insert(b->end(), p, p + io.iov_len);
    }
    return b;
}

constexpr auto LoginWaitTime = std::chrono::seconds(2);
std::string const replica_info_key_prefix{"replica_info"};
std::string const partition_info_key_prefix{"partition_info"};
std::string const journal_key_prefix{"journal"};
std::string const index_key_prefix{"index"};
std::string const state_key_prefix{"craft_state"};
using partition_peers_list_t = std::vector< boost::uuids::uuid >;

struct replica_info {
    boost::uuids::uuid id{};
    std::string host;
    uint16_t raft_port{0};
    uint16_t tcp_port{0};
    std::shared_ptr< net::CraftTcpPeer > peer_client{nullptr};
};

std::vector< replica_info > peer_list(boost::uuids::uuid const& partition_id,
                                      std::shared_ptr< registry_manager > registry_mgr) {
    partition_peers_list_t peers;
    if (auto peers_ptr =
            registry_mgr->get< partition_peers_list_t >(registry_key(partition_info_key_prefix, partition_id));
        peers_ptr) {
        peers = *peers_ptr;
    }
    std::vector< replica_info > replica_members;
    for (auto const& peer_id : peers) {
        if (auto rinfo = registry_mgr->get< replica_info >(registry_key(replica_info_key_prefix, peer_id)); rinfo) {
            replica_members.emplace_back(*rinfo);
        } else {
            LOGWARN("Peer {} not found in registry", boost::uuids::to_string(peer_id));
        }
    }
    return replica_members;
}

} // namespace

// background worker for raft commit to run replica's business logic
class RaftReplica::RaftCommitWorker {
    std::queue< std::move_only_function< void() > > queue_;
    std::mutex mtx_;
    std::condition_variable_any cv_;
    std::jthread worker_;

public:
    RaftCommitWorker() : worker_([this](std::stop_token st) { run(st); }) {}

    void push_task(std::move_only_function< void() > work) {
        {
            std::lock_guard lk(mtx_);
            queue_.push(std::move(work));
        }
        cv_.notify_one();
    }

private:
    void run(std::stop_token st) {
        while (!st.stop_requested()) {
            std::unique_lock lk(mtx_);
            cv_.wait(lk, st, [this] { return !queue_.empty(); }); // wakes on stop too
            if (st.stop_requested() && queue_.empty()) return;

            auto task = std::move(queue_.front());
            queue_.pop();
            lk.unlock();
            if (task) { task(); }
        }
    }
};

void RaftReplica::replica_init(std::string const& replica_config_path) {
    if (replica_config_path.empty()) {
        LOGWARN("No replica config path provided, skipping replica initialization");
        return;
    }
    auto reg = registry_mgr_.lock();
    if (!reg) {
        LOGWARN("Registry manager is not initialized, cannot initialize replica");
        return;
    }

    if (auto const rinfo = reg->get< replica_info >(registry_key(replica_info_key_prefix, ep_.id)); rinfo) {
        // recovery from registry
        return;
    }

    std::ifstream istrm(replica_config_path, std::ios::binary);
    if (!istrm.is_open()) {
        LOGERROR("Could not open {}", replica_config_path);
        return;
    }

    nlohmann::json j;
    try {
        istrm >> j;
    } catch (nlohmann::json::parse_error const& e) {
        LOGERROR("Could not parse {}: {}", replica_config_path, e.what());
        return;
    }

    for (auto const& m : j.at("members")) {
        auto const id = boost::uuids::string_generator()(m.at("uuid").get< std::string >());
        auto r = std::make_shared< replica_info >(replica_info{
            .id = id,
            .host = m.at("host").get< std::string >(),
            .raft_port = m.at("raft_port").get< uint16_t >(),
            .tcp_port = m.at("tcp_port").get< uint16_t >(),
            .peer_client = (id == ep_.id) ? nullptr
                                          : std::make_shared< net::CraftTcpPeer >(
                                                m.at("host").get< std::string >(), m.at("tcp_port").get< uint16_t >(),
                                                id, std::chrono::milliseconds{0}, max_tx_),
        });
        reg->put< raft_peer_t >(raft_service::peer_id_key(id),
                                std::make_shared< raft_peer_t >(std::make_pair(r->host, r->raft_port)));
        reg->put< replica_info >(registry_key(replica_info_key_prefix, id), std::move(r));
    }
}

void RaftReplica::raft_init() {
    raft_service_ = raft_service::create(ep_.id, registry_mgr_);
    auto commit_cb = [this](uint64_t log_idx, nlohmann::json const& j, std::string const& partition_uuid_str) {
        auto const partition_uuid = boost::uuids::string_generator()(partition_uuid_str);
        auto const op_val = j.at("op").get< int >();
        switch (static_cast< Operation >(op_val)) {
        case Operation::SyncRSCommitLSN: {
            SyncRSCommitLSNMsg m;
            try {
                m = j.get< SyncRSCommitLSNMsg >();
            } catch (nlohmann::json::exception const& e) {
                LOGERROR("commit[{}]: malformed SyncRSCommitLSN: {}", log_idx, e.what());
                return;
            }
            LOGDEBUG("commit[{}][partition={}]: applying SyncRSCommitLSN rs_commit_lsn={} empty_slots={}", log_idx,
                     boost::uuids::to_string(partition_uuid), m.rs_commit_lsn, m.empty_slots.size());
            commit_worker_->push_task([this, log_idx, partition_uuid, m = std::move(m)]() mutable {
                if (!begin_apply(log_idx)) return;
                apply_sync(partition_uuid, std::move(m));
                end_apply(log_idx);
            });
            break;
        }
        case Operation::InternalLogin: {
            InternalLoginMsg m;
            try {
                m = j.get< InternalLoginMsg >();
            } catch (nlohmann::json::exception const& e) {
                LOGERROR("commit[{}]: malformed InternalLogin: {}", log_idx, e.what());
                return;
            }
            LOGDEBUG("commit[{}][partition={}]: applying InternalLogin term={} client_token={}", log_idx,
                     boost::uuids::to_string(partition_uuid), m.term, m.client_token);
            commit_worker_->push_task([this, log_idx, m = std::move(m)]() mutable {
                if (!begin_apply(log_idx)) return;
                internal_login(m);
                end_apply(log_idx);
            });
            break;
        }
        default:
            LOGERROR("commit[{}]: unknown op={}", log_idx, op_val);
            break;
        }
    };

    raft_service_->add_commit_cb(std::move(commit_cb));
    LOGDEBUG("RaftReplica constructed [id={}] lba_size={}", boost::uuids::to_string(ep_.id), page_size_);
}

// Entries apply in log order on the commit worker. One at or below the persisted applied index was applied before a
// restart replayed the log: skip it.
bool RaftReplica::begin_apply(uint64_t log_idx) {
    std::lock_guard< std::mutex > g{mu_};
    if (static_cast< int64_t >(log_idx) <= state_.applied_raft_idx) {
        LOGINFO("commit[{}]: already applied before a restart (applied up to {}), skipped", log_idx,
                state_.applied_raft_idx);
        return false;
    }
    return true;
}
void RaftReplica::end_apply(uint64_t log_idx) {
    std::lock_guard< std::mutex > g{mu_};
    state_.applied_raft_idx = std::max(state_.applied_raft_idx, static_cast< int64_t >(log_idx));
    on_state_changed();
}

void RaftReplica::recover_partitions() {
    auto reg = registry_mgr_.lock();
    if (!reg) { return; }
    auto const prefix = partition_info_key_prefix + "_";
    for (auto const& [key, _] : reg->get_prefix< partition_peers_list_t >(prefix)) {
        auto const partition_uuid = boost::uuids::string_generator()(key.substr(prefix.size()));
        LOGINFO("recover_partitions[{}]: rejoining partition {}", boost::uuids::to_string(ep_.id),
                boost::uuids::to_string(partition_uuid));
        if (auto const r = raft_service_->srv_recover_partition(partition_uuid); !r) {
            LOGERROR("recover_partitions[{}]: failed to rejoin partition {}", boost::uuids::to_string(ep_.id),
                     boost::uuids::to_string(partition_uuid));
        }
    }
}

void RaftReplica::journal_init() {
    auto reg = registry_mgr_.lock();
    if (!reg) {
        LOGWARN("Registry manager is not initialized, cannot initialize journal and index");
        return;
    }
    if (auto existing = reg->get< journal_t >(registry_key(journal_key_prefix, ep_.id)); !existing) {
        LOGINFO("No journal found in registry for replica {}", boost::uuids::to_string(ep_.id));
        reg->put< journal_t >(registry_key(journal_key_prefix, ep_.id), journal_);
    } else {
        LOGINFO("Journal found in registry for replica {}, loading into memory", boost::uuids::to_string(ep_.id));
        journal_ = existing;
    }
    if (auto existing = reg->get< index_t >(registry_key(index_key_prefix, ep_.id)); !existing) {
        LOGINFO("No index found in registry for replica {}", boost::uuids::to_string(ep_.id));
        reg->put< index_t >(registry_key(index_key_prefix, ep_.id), index_);
    } else {
        LOGINFO("Index found in registry for replica {}, loading into memory", boost::uuids::to_string(ep_.id));
        index_ = existing;
    }
}

void RaftReplica::state_init() {
    auto reg = registry_mgr_.lock();
    if (!reg) {
        LOGWARN("state_init[{}]: registry not available", boost::uuids::to_string(ep_.id));
        return;
    }
    if (auto existing = reg->get< CraftPartitionState >(registry_key(state_key_prefix, ep_.id)); existing) {
        state_ = *existing;
        LOGINFO("state_init[{}]: recovered state term={} commit_lsn={} last_append_lsn={}",
                boost::uuids::to_string(ep_.id), state_.term, state_.commit_lsn, state_.last_append_lsn);
    } else {
        reg->put< CraftPartitionState >(registry_key(state_key_prefix, ep_.id),
                                        std::make_shared< CraftPartitionState >(state_));
        LOGINFO("state_init[{}]: initialized fresh state", boost::uuids::to_string(ep_.id));
    }
}

void RaftReplica::persist_state() {
    auto reg = registry_mgr_.lock();
    if (!reg) { return; }
    reg->put< CraftPartitionState >(registry_key(state_key_prefix, ep_.id),
                                    std::make_shared< CraftPartitionState >(state_));
}

RaftReplica::RaftReplica(raft_replica_params params) :
        MemCraftReplica{std::move(params.ep), params.page_size, nullptr},
        max_tx_{params.max_tx},
        commit_worker_{std::make_unique< RaftReplica::RaftCommitWorker >()},
        registry_mgr_{std::move(params.registry_mgr)} {
    replica_init(params.replica_config_path);
    if (params.init_raft_service) {
        raft_init();
        recover_partitions();
    }
    journal_init();
    state_init();

    // set the watchdog
    if (!params.watchdog) {
        LOGWARN("watchdog is not provided, using default watchdog");
        watchdog_ = std::make_shared< Watchdog >();
    } else {
        watchdog_ = std::move(params.watchdog);
    }
}

RaftReplica::~RaftReplica() = default;

poll_reply RaftReplica::do_get_rs_commit_lsn(uint64_t term, bool is_login) {
    std::unique_lock< std::mutex > lk{mu_};
    // Report the session term the poll found, and the term it is fenced at now.
    auto ret = poll_reply{lsn_pair{state_.commit_lsn, state_.last_append_lsn}, state_.term,
                          std::max(state_.term, fence_term_), -1, false};
    if (!is_login) { return ret; }
    // Fence, don't admit: the old session's IO and HELO are refused from now on, and the new session's are refused too
    // until its InternalLogin applies here and truncates above the watermark first (internal_login()). Switching
    // state_.term here would let a client that re-logs in with the same token bind to this member and get a write
    // above the watermark acked, which that truncation would then erase.
    // A poll below the fence is a delayed one for an older login: it fences nothing new, and must not replace the
    // newer fence's backstop with one that can never lift it.
    if (term < fence_term_) return ret;
    fence_term_ = term;
    ret.fence_term = fence_term_;
    if (pending_login_timer_) { watchdog_->cancel(*pending_login_timer_); }
    lk.unlock();
    auto timer_id = watchdog_->add_oneshot(2 * LoginWaitTime, [this, term]() {
        std::lock_guard< std::mutex > g{mu_};
        // The backstop: no InternalLogin at this term applied here in time, so lift the fence back to the session.
        if (fence_term_ == term && state_.term < term) {
            LOGWARN("do_get_rs_commit_lsn: login quiesce timeout -- no InternalLogin committed");
            fence_term_ = state_.term;
        }
    });
    lk.lock();
    pending_login_timer_ = timer_id;
    return ret;
}

bool RaftReplica::srv_has_partition(volume_id_t const& partition_id) const {
    auto p = lock_registry(registry_mgr_)
                 ->get< partition_peers_list_t >(registry_key(partition_info_key_prefix, partition_id));
    return p && !p->empty();
}

result< poll_reply > RaftReplica::srv_get_rs_commit_lsn(peer_ctx const& ctx, bool is_login) {
    if (!srv_has_partition(ctx.partition_id))
        return std::unexpected(std::make_error_condition(std::errc::invalid_argument));
    return do_get_rs_commit_lsn(ctx.session_term, is_login);
}

result< fetch_result > RaftReplica::srv_fetch_data(peer_ctx const& ctx, std::vector< lsn_range > const& ranges,
                                                   uint64_t data_budget) {
    if (!srv_has_partition(ctx.partition_id))
        return std::unexpected(std::make_error_condition(std::errc::invalid_argument));
    return do_fetch(ranges, data_budget);
}

namespace {
// Ascending dLSNs -> the fewest inclusive ranges covering exactly them.
std::vector< lsn_range > to_ranges(std::vector< int64_t > const& lsns) {
    std::vector< lsn_range > out;
    for (auto lsn : lsns) {
        if (!out.empty() && out.back().hi + 1 == lsn)
            out.back().hi = lsn;
        else
            out.push_back({lsn, lsn});
    }
    return out;
}
} // namespace

result< std::vector< JournalSlot > > RaftReplica::fetch_from(craft_peer& peer, boost::uuids::uuid const& partition_uuid,
                                                             uint64_t term, std::vector< int64_t > const& lsns) {
    std::vector< JournalSlot > slots;
    if (lsns.empty()) return slots;
    // No RAFT term in the model: leader_raft_term stays 0, which the reference server accepts.
    peer_ctx const ctx{partition_uuid, 0, term};
    auto r = sisl::async::sync_get(
        peer::fetch_all(peer, ctx, to_ranges(lsns), 0 /* the responder's bound */, [&](fetch_result& chunk) {
            for (auto& s : chunk.slots) {
                // A slot may borrow from the reply buffer: keep its bytes before the next reply replaces it.
                if (!s.owned_data && s.data.size > 0) {
                    s.owned_data = std::make_shared< std::vector< uint8_t > >();
                    for (auto const& iov : s.data.iovs) {
                        auto const* p = static_cast< uint8_t const* >(iov.iov_base);
                        s.owned_data->insert(s.owned_data->end(), p, p + iov.iov_len);
                    }
                    s.data.iovs = {iovec{s.owned_data->data(), s.owned_data->size()}};
                }
                slots.push_back(std::move(s));
            }
        }));
    if (!r) return std::unexpected(r.error());
    // Reclaimed is not absent: a slot this peer reclaimed would be omitted from its reply, and resolution would count
    // that as evidence the peer lacks it (a wrong Empty verdict). If its floor reaches into what was asked, the peer
    // gives no answer about those slots: treat it as not responding.
    if (r->reclaimed_below >= 0 && !lsns.empty() && r->reclaimed_below >= lsns.front())
        return std::unexpected(make_error_condition(craft_error::RECLAIMED));
    // A data slot carries exactly its len blocks: a read indexes into the bytes a page at a time, so a short payload
    // would read past it. A reply that doesn't add up is no answer (not evidence the peer lacks the slot, which could
    // make a wrong Empty verdict).
    for (auto const& s : slots) {
        if (s.is_empty || s.all_zeros) continue;
        auto const want = static_cast< uint64_t >(s.len) * page_size_;
        auto const got = s.owned_data ? s.owned_data->size() : 0;
        if (s.len == 0 || got != want) {
            LOGERROR("fetch_from[partition={}]: slot {} carries {} bytes for {} block(s) of {} -- reply refused",
                     boost::uuids::to_string(partition_uuid), s.lsn, got, s.len, page_size_);
            return std::unexpected(std::make_error_condition(std::errc::protocol_error));
        }
    }
    // Provenance: the responder may have missed a login that dropped some of its slots, and the dLSN may have been
    // reused since. Such a slot is not held as far as this member is concerned.
    {
        std::lock_guard< std::mutex > g{mu_};
        auto const before = slots.size();
        std::erase_if(
            slots, [&](JournalSlot const& s) { return peer::dropped_by_a_later_login(state_.logins, s.lsn, s.term); });
        if (slots.size() != before)
            LOGWARN("fetch_from[partition={}]: ignored {} slot(s) a later login dropped (responder session_term={})",
                    boost::uuids::to_string(partition_uuid), before - slots.size(), r->session_term);
    }
    return slots;
}

// ── peer comm hooks (driven by raft) ──

MemCraftReplica::MemJournalSlot RaftReplica::to_mem_journal_slot(JournalSlot const& j, uint64_t term) {
    std::shared_ptr< std::vector< uint8_t > > bytes;
    if (j.owned_data) {
        bytes = j.owned_data;
    } else if (j.data.size > 0) {
        bytes = take_payload(j.data);
    }
    return MemCraftReplica::MemJournalSlot{
        .term = j.term != 0 ? j.term : term, // keep the session the slot was written in (0: a peer that sent none)
        .lba = j.lba,
        .len = j.len,
        .all_zeros = j.all_zeros,
        .is_empty = j.is_empty,
        .bytes = std::move(bytes),
    };
}

std::vector< int64_t > RaftReplica::get_missing_slots(int64_t watermark) {
    std::lock_guard< std::mutex > g{mu_};
    std::vector< int64_t > missing;
    int64_t expect = state_.commit_lsn + 1;
    auto it = journal_->lower_bound(expect); // first present entry >= expect
    for (; it != journal_->end() && it->first <= watermark; ++it) {
        for (; expect < it->first; ++expect)
            missing.push_back(expect); // gap before this entry
        expect = it->first + 1;
    }
    for (; expect <= watermark; ++expect)
        missing.push_back(expect); // trailing gap after the last present entry
    LOGDEBUG("get_missing_slots [id={}] watermark={} missing_count={}", boost::uuids::to_string(ep_.id), watermark,
             missing.size());
    return missing;
}

std::pair< std::vector< int64_t >, int64_t > RaftReplica::resolve_and_apply(boost::uuids::uuid const& partition_uuid,
                                                                            int64_t watermark, uint64_t client_token,
                                                                            uint64_t term) {
    auto const peers = peer_list(partition_uuid, lock_registry(registry_mgr_));
    if (peers.empty()) {
        LOGERROR("resolve_and_apply[partition={}]: no peers found in registry",
                 boost::uuids::to_string(partition_uuid));
        return {{}, watermark}; // every lsn is stalled
    }
    auto const missing_lsns = get_missing_slots(watermark);
    LOGDEBUG("resolve_and_apply[partition={}] watermark={} missing={} peers={}",
             boost::uuids::to_string(partition_uuid), watermark, missing_lsns.size(), peers.size());
    if (missing_lsns.empty()) { return {{}, -1}; }

    // Brute force, no optimizations for now
    // Step 1: ask every peer for the full missing list, collect ALL responses first.
    std::vector< std::vector< JournalSlot > > all_responses;
    for (auto const& peer : peers) {
        if (peer.id == ep_.id) { continue; }
        if (auto r = fetch_from(*peer.peer_client, partition_uuid, term, missing_lsns); r) {
            all_responses.emplace_back(std::move(r.value()));
        } else {
            LOGWARN("resolve_and_apply[partition={}]: fetch_data to peer {} failed/unreachable, error: {}",
                    boost::uuids::to_string(partition_uuid), boost::uuids::to_string(peer.id), r.error().message());
        }
    }

    // Step 2: for each requested lsn, look across every response and decide its fate.
    int64_t stalled_lsn{-1};
    std::vector< int64_t > empty_slots;
    for (auto lsn : missing_lsns) {
        uint32_t lacks_count = 1;
        bool is_data{false};

        for (auto const& resp : all_responses) {
            if (is_data) break;
            auto const it = std::ranges::find_if(resp, [&](auto const& s) { return s.lsn == lsn; });
            if (it == resp.end()) {
                // Omitted from a responding peer's list == "not-present-here": positive
                // lacks-evidence per the FetchData contract.
                ++lacks_count;
            } else if (it->is_empty) {
                // Peer already holds a prior positive Empty verdict: also lacks-evidence.
                ++lacks_count;
            } else {
                is_data = true;
                cold_install_slot(lsn, to_mem_journal_slot(*it, term));
            }
        }

        if (lacks_count >= peers.size() / 2 + 1) {
            empty_slots.push_back(lsn);
        } else if (!is_data) {
            // unresolved lsn
            stalled_lsn = (stalled_lsn == -1) ? lsn : std::min(lsn, stalled_lsn);
        }
    }
    if (stalled_lsn != -1) {
        LOGWARN("resolve_and_apply[partition={}]: could not resolve past lsn={} (quorum-lacks evidence insufficient)",
                boost::uuids::to_string(partition_uuid), stalled_lsn);
    } else {
        LOGDEBUG("resolve_and_apply[partition={}]: fully resolved up to watermark={}, empty_slots={}",
                 boost::uuids::to_string(partition_uuid), watermark, empty_slots.size());
    }
    return {empty_slots, stalled_lsn};
}

result< void > RaftReplica::sync_rs_commit_lsn(boost::uuids::uuid const& partition_uuid, int64_t rs_commit_lsn,
                                               uint64_t client_token, uint64_t term) {
    auto const [empty_slots, stalled_lsn] = resolve_and_apply(partition_uuid, rs_commit_lsn, client_token, term);
    if (stalled_lsn != -1) {
        // leader could not resolve all the missing lsns
        LOGERROR("sync_rs_commit_lsn[partition={}]: leader could not resolve all missing lsns, stalled at {}",
                 boost::uuids::to_string(partition_uuid), stalled_lsn);
        return std::unexpected(make_error_condition(craft_error::INTERNAL));
    }
    if (auto const r = raft_service_->propose(partition_uuid,
                                              SyncRSCommitLSNMsg{.rs_commit_lsn = rs_commit_lsn,
                                                                 .client_token = client_token,
                                                                 .empty_slots = std::move(empty_slots)});
        !r) {
        // TODO: any cleanup required?
        LOGERROR("sync_rs_commit_lsn[partition={}]: propose(SyncRSCommitLSN={}) failed: {}",
                 boost::uuids::to_string(partition_uuid), rs_commit_lsn, r.error().message());
        return std::unexpected(r.error());
    }
    LOGINFO("sync_rs_commit_lsn[partition={}]: proposed rs_commit_lsn={} OK", boost::uuids::to_string(partition_uuid),
            rs_commit_lsn);
    return {};
}

result< LoginResult > RaftReplica::apply_login(std::array< uint8_t, 16 > const& partition_id, uint64_t client_token,
                                               uint64_t term) {
    // A note on dlsn: The login WATERMARK: the last dLSN already durable (-1 on a fresh replica), NOT the next one
    // to use -- the client derives next_dlsn_ = dlsn + 1 itself. This used to send last_append_lsn + 1,
    // which skipped slot 0 on a fresh cluster: every replica was then permanently Missing dLSN 0,
    // apply_up_to() stalled there forever, and commit_lsn pinned at -1 -- so no journal reclaimed and every read
    // walked the whole tail. See wire.hpp.

    if (!raft_service_) {
        // return cold path if raft service has not started
        std::lock_guard< std::mutex > g{mu_};
        state_.term = term;
        state_.client_token = client_token;
        on_state_changed();
        LOGINFO("apply_login [id={}]: raft disabled, cold-path login OK, term={} token={}",
                boost::uuids::to_string(ep_.id), term, client_token);
        return LoginResult{.members = {ep_}, .dLSN = state_.last_append_lsn};
    }
    // Phase 1: collect replica LSN state (non-RAFT broadcast)
    // 1.1: accepted by leader only.
    // TODO: what happens if the leader changes before the login is complete?
    auto partition_uuid = craft::to_uuid(partition_id);
    LOGINFO("Login request, vol id {}, token {}, new session {}", boost::uuids::to_string(partition_uuid), client_token,
            term);
    if (!raft_service_->is_leader(partition_uuid)) {
        LOGERROR("current replica not a raft leader");
        return LoginResult{{}, -1, 0, 0, 0, raft_service_->leader_id(partition_uuid)};
    }

    // 1.2 collect replica LSN state (non-RAFT broadcast)
    std::vector< lsn_pair > peer_resp;
    uint64_t current_term;
    {
        std::lock_guard< std::mutex > g{mu_};
        current_term = state_.term;
        peer_resp.emplace_back(lsn_pair{state_.commit_lsn, state_.last_append_lsn});
    }

    auto const members = peer_list(partition_uuid, lock_registry(registry_mgr_));
    LOGDEBUG("apply_login[partition={}]: polling {} member(s) for GetRSCommitLSN",
             boost::uuids::to_string(partition_uuid), members.size());
    for (auto const& m : members) {
        if (m.id == ep_.id) { continue; }
        // The login poll carries the proposed term: the peer fences at it. No RAFT term in the model (0).
        if (auto p = sisl::async::sync_get(
                m.peer_client->get_rs_commit_lsn(peer_ctx{partition_uuid, 0, term}, true /* is_login */));
            p) {
            LOGDEBUG("apply_login[partition={}]: peer {} reported commit_lsn={} last_append_lsn={} session_term={}",
                     boost::uuids::to_string(partition_uuid), boost::uuids::to_string(m.id), p->lsns.commit_lsn,
                     p->lsns.last_append_lsn, p->session_term);
            peer_resp.emplace_back(p->lsns);
        } else {
            LOGWARN("apply_login[partition={}]: peer {} did not respond to GetRSCommitLSN",
                    boost::uuids::to_string(partition_uuid), boost::uuids::to_string(m.id));
        }
    }
    // compute watermark as max(quorum.last_append)
    if (peer_resp.size() <= members.size() / 2) {
        LOGERROR("apply_login[partition={}]: quorum not reached ({} of {} responded)",
                 boost::uuids::to_string(partition_uuid), peer_resp.size(), members.size());
        return std::unexpected(make_error_condition(craft_error::NO_QUORUM));
    }
    auto const rs_commit_lsn = std::ranges::max_element(peer_resp, {}, &lsn_pair::last_append_lsn)->last_append_lsn;
    LOGINFO("apply_login[partition={}]: computed rs_commit_lsn={} from {} responder(s)",
            boost::uuids::to_string(partition_uuid), rs_commit_lsn, peer_resp.size());

    // Phase 1b: Leader behind - resolve all the missing lsns and
    // Phase 2: SyncRSCommitLSN() via RAFT (data NOT in log)
    if (auto const r = sync_rs_commit_lsn(partition_uuid, rs_commit_lsn, client_token, current_term); !r) {
        LOGERROR("apply_login[partition={}]: sync_rs_commit_lsn failed: {}", boost::uuids::to_string(partition_uuid),
                 r.error().message());
        return std::unexpected(r.error());
    }

    // Phase 3: InternalLogin(token, term) via RAFT
    {
        std::lock_guard< std::mutex > lk(login_mu_);
        login_done_ = false;
    }
    if (auto const r = raft_service_->propose(
            partition_uuid,
            InternalLoginMsg{.client_token = client_token, .term = term, .rs_commit_lsn = rs_commit_lsn});
        !r) {
        // TODO: any cleanup required?
        LOGERROR("apply_login[partition={}]: propose(InternalLogin term={}) failed: {}",
                 boost::uuids::to_string(partition_uuid), term, r.error().message());
        return std::unexpected(r.error());
    }
    LOGDEBUG("apply_login[partition={}]: InternalLogin(term={}) proposed, waiting for commit",
             boost::uuids::to_string(partition_uuid), term);

    // Phase 4: truncate above rs_commit_lsn
    // This happens in the internal login commit. Wait until that happens.
    {
        std::unique_lock< std::mutex > lk(login_mu_);
        login_cv_.wait_for(lk, LoginWaitTime, [&] { return login_done_; });
        if (!login_done_) {
            LOGERROR("apply_login[partition={}]: timed out waiting for InternalLogin(term={}) commit callback",
                     boost::uuids::to_string(partition_uuid), term);
            return std::unexpected(make_error_condition(craft_error::INTERNAL));
        }
    }

    std::vector< replica_endpoint > replicas;
    for (auto const& m : members) {
        replicas.emplace_back(replica_endpoint{.id = m.id, .addr = fmt::format("{}:{}", m.host, m.tcp_port)});
    }
    LOGINFO("apply_login[partition={}]: LOGIN SUCCESS term={} dLSN={} members={}",
            boost::uuids::to_string(partition_uuid), term, rs_commit_lsn, replicas.size());
    return LoginResult{.members = replicas, .dLSN = rs_commit_lsn};
}

// create peer raft group and add members to it.
result< void > RaftReplica::srv_create_partition(std::array< uint8_t, 16 > const& partition_id,
                                                 std::vector< replica_endpoint > const& members) {
    auto const partition_uuid = craft::to_uuid(partition_id);
    // return success if the partition exists
    auto reg = lock_registry(registry_mgr_);
    if (auto p = reg->get< partition_peers_list_t >(registry_key(partition_info_key_prefix, partition_uuid));
        p && !p->empty()) {
        LOGINFO("Partition {} exists! Returning ok", boost::uuids::to_string(partition_uuid));
        return {};
    }
    // One partition per replica: the state (session, watermarks, applied_raft_idx) is per replica, and RAFT log indexes
    // are per group, so a second group's entries 1..n would be skipped as already applied after the first group's.
    {
        auto const prefix = partition_info_key_prefix + "_";
        for (auto const& [key, peers] : reg->get_prefix< partition_peers_list_t >(prefix)) {
            if (!peers || peers->empty()) continue;
            LOGERROR("srv_create_partition[partition={}]: this replica already fronts partition {}; the model supports "
                     "one partition per replica",
                     boost::uuids::to_string(partition_uuid), key.substr(prefix.size()));
            return std::unexpected(std::make_error_condition(std::errc::operation_not_supported));
        }
    }
    LOGINFO("srv_create_partition[partition={}]: creating with {} member(s)", boost::uuids::to_string(partition_uuid),
            members.size());

    if (!raft_service_) {
        LOGERROR("srv_create_partition[partition={}]: raft service not initialized",
                 boost::uuids::to_string(partition_uuid));
        return std::unexpected(make_error_condition(craft_error::INTERNAL));
    }
    auto const r = raft_service_->srv_create_partition(partition_uuid, members);
    if (r) {
        auto view = members | std::views::transform(&replica_endpoint::id);
        std::vector< boost::uuids::uuid > peer_uuids(view.begin(), view.end());
        reg->put< partition_peers_list_t >(registry_key(partition_info_key_prefix, partition_uuid),
                                           std::make_shared< partition_peers_list_t >(std::move(peer_uuids)));
        LOGINFO("srv_create_partition[partition={}]: SUCCESS", boost::uuids::to_string(partition_uuid));
    } else {
        LOGERROR("srv_create_partition[partition={}]: FAILED: {}", boost::uuids::to_string(partition_uuid),
                 r.error().message());
    }
    return r;
}

// Follower-side catch-up on SyncRSCommitLSN apply. Verdicts are already decided by the leader (empty_slots)
// -- this never decides Empty itself, only obeys the verdict list or fetches real data.
void RaftReplica::apply_sync(boost::uuids::uuid const& partition_uuid, SyncRSCommitLSNMsg m) {
    // Verdicts first -- permanent no-ops, no fetch needed.
    for (auto lsn : m.empty_slots)
        cold_mark_empty(lsn);

    uint64_t term;
    {
        std::lock_guard< std::mutex > g{mu_};
        term = state_.term;
    }

    auto missing = get_missing_slots(m.rs_commit_lsn);
    auto const peers = peer_list(partition_uuid, lock_registry(registry_mgr_));
    if (peers.empty()) {
        LOGERROR("apply_sync[partition={}]: no peers found in registry", boost::uuids::to_string(partition_uuid));
    }
    for (auto const& peer : peers) {
        if (missing.empty()) break;
        if (peer.id == ep_.id) continue; // don't ask self

        auto r = fetch_from(*peer.peer_client, partition_uuid, term, missing);
        if (!r) continue; // unreachable, try next peer

        std::erase_if(missing, [&](int64_t lsn) {
            auto const it = std::ranges::find_if(*r, [&](auto const& s) { return s.lsn == lsn; });
            if (it == r->end()) return false; // this peer doesn't have it either
            if (it->is_empty) {
                cold_mark_empty(lsn); // a prior verdict this peer already knows about
            } else {
                cold_install_slot(lsn, to_mem_journal_slot(*it, term));
            }
            return true;
        });
    }

    if (!missing.empty()) {
        LOGERROR("apply_sync[partition={}]: still missing {} slot(s) <= {} after asking all peers; commit_lsn will "
                 "stall until the next SyncRSCommitLSN round -- first missing={}",
                 boost::uuids::to_string(partition_uuid), missing.size(), m.rs_commit_lsn, missing.front());
    }

    std::lock_guard< std::mutex > g{mu_};
    apply_up_to(m.rs_commit_lsn);
    on_state_changed();
    LOGDEBUG("apply_sync[partition={}]: done, commit_lsn now {} (target rs_commit_lsn={})",
             boost::uuids::to_string(partition_uuid), state_.commit_lsn, m.rs_commit_lsn);
}

session_info RaftReplica::srv_session_info(std::array< uint8_t, 16 > const&) const {
    std::lock_guard< std::mutex > g{mu_};
    return {state_.term, state_.client_token, state_.term < fence_term_};
}

void RaftReplica::internal_login(InternalLoginMsg m) {
    {
        std::lock_guard< std::mutex > g{mu_};
        // Truncate BEFORE the new session is admitted, under the same lock: IO checks the term under mu_, so no
        // new-session write can land above the watermark and then be deleted by this truncation. A known watermark of
        // -1 is a real one (the login dropped every slot); only an unknown one (an entry logged before the field
        // existed) truncates nothing.
        if (m.watermark_known) truncate_above_locked(m.rs_commit_lsn);
        state_.client_token = m.client_token;
        state_.term = m.term;
        fence_term_ = std::max(fence_term_, m.term);
        if (m.watermark_known) state_.logins[m.term] = m.rs_commit_lsn; // an unknown watermark proves nothing
        on_state_changed();
        // The backstop is no longer needed only once this login reaches the fence: an older one applying while a newer
        // poll fences leaves that poll's timer to lift the fence should its login never commit.
        if (pending_login_timer_ && state_.term == fence_term_) {
            watchdog_->cancel(*pending_login_timer_);
            pending_login_timer_.reset();
        }
    }
    {
        std::lock_guard< std::mutex > lk(login_mu_);
        login_done_ = true;
    }
    login_cv_.notify_one();
    LOGINFO("internal_login [id={}]: InternalLogin COMMITTED term={} client_token={} rs_commit_lsn {}",
            boost::uuids::to_string(ep_.id), m.term, m.client_token, m.rs_commit_lsn);
}

} // namespace craft
