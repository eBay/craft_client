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

#include <atomic>
#include <chrono>
#include <cstdint>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <vector>

#include "mem/replica.hpp"
#include "watchdog.hpp"

namespace craft {

// for srv helo validation
struct session_info {
    uint64_t term;
    uint64_t client_token;
};

class registry_manager;
class raft_service;

struct SyncRSCommitLSNMsg;
struct InternalLoginMsg;

struct raft_replica_params {
    replica_endpoint ep;
    uint32_t page_size;
    uint32_t max_tx;
    std::string replica_config_path;
    std::shared_ptr< Watchdog > watchdog;
    std::weak_ptr< registry_manager > registry_mgr;
    bool init_raft_service{false};
};

class RaftReplica final : public MemCraftReplica {
public:
    RaftReplica(raft_replica_params params);

    ~RaftReplica();

    result< LoginResult > srv_establish(std::array< uint8_t, 16 > const& partition_id, uint64_t client_token,
                                        uint64_t term) {
        return apply_login(partition_id, client_token, term);
    }

    result< void > srv_create_partition(std::array< uint8_t, 16 > const& partition_id,
                                        std::vector< replica_endpoint > const& members);

    // Peer plane (wire v2). Both refuse a partition this replica does not serve (invalid_argument). The reference model
    // has no RAFT term, so leader_raft_term is accepted as is; a real BM refuses a stale one.
    result< poll_reply > srv_get_rs_commit_lsn(peer_ctx const& ctx, bool is_login);
    // `data_budget`: the reply's slot-data bound (the server passes min(max_bytes, its max_tx)).
    result< fetch_result > srv_fetch_data(peer_ctx const& ctx, std::vector< lsn_range > const& ranges,
                                          uint64_t data_budget);
    bool srv_has_partition(volume_id_t const& partition_id) const;
    session_info srv_session_info(std::array< uint8_t, 16 > const& partition_id) const;

private:
    poll_reply do_get_rs_commit_lsn(uint64_t term, bool is_login);
    // Fetch every slot in `lsns` from `peer`, one bounded reply at a time; each slot owns its bytes.
    result< std::vector< JournalSlot > > fetch_from(craft_peer& peer, boost::uuids::uuid const& partition_uuid,
                                                    uint64_t term, std::vector< int64_t > const& lsns);
    void apply_sync(boost::uuids::uuid const& vol_uuid, SyncRSCommitLSNMsg m);
    result< LoginResult > apply_login(std::array< uint8_t, 16 > const& partition_id, uint64_t client_token,
                                      uint64_t term);
    MemCraftReplica::MemJournalSlot to_mem_journal_slot(JournalSlot const& j, uint64_t term);
    std::vector< int64_t > get_missing_slots(int64_t watermark);
    std::pair< std::vector< int64_t >, int64_t >
    resolve_and_apply(boost::uuids::uuid const& vol_uuid, int64_t watermark, uint64_t client_token, uint64_t term);
    result< void > sync_rs_commit_lsn(boost::uuids::uuid const& vol_uuid, int64_t rs_commit_lsn, uint64_t client_token,
                                      uint64_t term);
    void internal_login(InternalLoginMsg m);
    bool begin_apply(uint64_t log_idx); // false: applied before a restart replayed the log
    void end_apply(uint64_t log_idx);   // records log_idx as applied (persisted with the state)
    void raft_init();
    void replica_init(std::string const& replica_config_path);
    void recover_partitions();
    void journal_init();
    void state_init();
    void persist_state(); // called under mu_
    void on_state_changed() override { persist_state(); }

    uint32_t max_tx_;
    std::atomic< int64_t > rs_commit_lsn_{-1};
    std::mutex login_mu_;
    std::condition_variable login_cv_;
    bool login_done_{false};

    class RaftCommitWorker;
    std::unique_ptr< RaftCommitWorker > commit_worker_;
    std::optional< Watchdog::TimerId > pending_login_timer_;
    // Every committed login, term -> its watermark (rs_commit_lsn), guarded by mu_. A fetched slot written at session
    // term s was dropped by the first login after s if that login's watermark is below it: such a copy (from a member
    // that missed the login) must never fill a dLSN the next session reused. In memory only: after a restart the
    // history is empty and fetched slots are accepted as before.
    std::map< uint64_t, int64_t > logins_; // see peer::dropped_by_a_later_login
    std::weak_ptr< registry_manager > registry_mgr_;
    std::shared_ptr< raft_service > raft_service_;
};

} // namespace craft
