// =============================================================================
// FILE: include/mesh/raft_consensus.hpp
// PROJECT: HERMES — Ultra-Low-Latency Quantitative Trading System
// PHASE: 3 — Agentic Mesh & CRDT Topology
//
// PURPOSE:
//   Raft consensus implementation for the Risk Management Node (RMN) cluster.
//   Provides strong consistency guarantees for risk limit writes and position
//   reconciliation — the one subsystem where eventual-consistency (CRDT) is
//   insufficient and we need linearisable reads and writes.
//
// RAFT SCOPE IN HERMES:
//   NOT all state uses Raft. Only:
//     (a) Committed risk limit overrides (RiskParamLWWSet is for propagation
//         AFTER a Raft-committed write; Raft is the commit gate)
//     (b) EOD position reconciliation ledger
//     (c) Kill-switch activation / deactivation
//
//   Market data, LOB state, volatility estimates → CRDT over gossip (no Raft)
//
// RAFT ALGORITHM SUMMARY (Ongaro & Ousterhout, 2014):
//   LEADER ELECTION:
//     1. All nodes start as FOLLOWER with a random election timeout
//        [ELECTION_TIMEOUT_MIN_NS, ELECTION_TIMEOUT_MAX_NS].
//     2. If a FOLLOWER sees no heartbeat within its timeout, it becomes
//        CANDIDATE, increments its term, votes for itself, and broadcasts
//        RequestVote RPCs.
//     3. A CANDIDATE becomes LEADER if it receives votes from a quorum
//        (majority) of nodes. It immediately broadcasts heartbeat AppendEntries
//        to reset all followers' timers.
//     4. If a node sees a term > its own in any RPC, it reverts to FOLLOWER.
//
//   LOG REPLICATION (Phase 4 — stubs here):
//     Leader appends entries to its log, replicates to followers via
//     AppendEntries. Entry is committed once acknowledged by a quorum.
//     HERMES uses the log for risk limit commits only.
//
//   SAFETY INVARIANTS:
//     - At most one leader per term (election safety)
//     - Log entries once committed are never lost (log matching)
//     - Leaders always have all committed entries (leader completeness)
//
// LATENCY CHARACTERISTICS:
//   With ELECTION_TIMEOUT = [150ms, 300ms] and HEARTBEAT_INTERVAL = 50ms,
//   leader failure is detected in 150–300ms P99. This is acceptable for
//   risk management (not hot path) but NOT for market data (use gossip).
//
// THREAD MODEL:
//   RaftNode runs on a dedicated low-priority background thread.
//   All hot-path code (risk_engine.hpp) reads leader identity via
//   an atomic<NodeId> — zero blocking on the hot path.
//
// DESIGN INVARIANTS:
//   - ZERO allocation on the raft tick path.
//   - All RPC structs are fixed-size (fit in one cache line each).
//   - The log is a pre-allocated circular buffer (RAFT_LOG_SIZE entries).
//   - Vote state is persisted via a user-supplied PersistenceFn callback
//     (in production: synchronous pwrite() to a pre-allocated journal file).
// =============================================================================

#pragma once

#include "gossip.hpp"  // for NodeId, GossipMessage plumbing

#include <array>
#include <atomic>
#include <cstdint>
#include <cstring>
#include <functional>
#include <optional>

namespace hermes::mesh::raft {

// ─────────────────────────────────────────────────────────────────────────────
// Raft constants
// ─────────────────────────────────────────────────────────────────────────────
inline constexpr uint32_t MAX_RAFT_NODES       = 7;     // must be odd
inline constexpr uint32_t RAFT_LOG_SIZE        = 4096;  // power-of-2 ring
inline constexpr uint64_t HEARTBEAT_NS         =  50'000'000ULL;  //  50 ms
inline constexpr uint64_t ELECTION_TIMEOUT_MIN = 150'000'000ULL;  // 150 ms
inline constexpr uint64_t ELECTION_TIMEOUT_MAX = 300'000'000ULL;  // 300 ms

// ─────────────────────────────────────────────────────────────────────────────
// Term and Index types (distinct from uint64_t for type safety)
// ─────────────────────────────────────────────────────────────────────────────
using Term  = uint64_t;
using Index = uint64_t;

// ─────────────────────────────────────────────────────────────────────────────
// NodeRole
// ─────────────────────────────────────────────────────────────────────────────
enum class NodeRole : uint8_t {
    FOLLOWER  = 0,
    CANDIDATE = 1,
    LEADER    = 2,
};

[[nodiscard]]
constexpr const char* role_str(NodeRole r) noexcept {
    switch (r) {
        case NodeRole::FOLLOWER:  return "FOLLOWER";
        case NodeRole::CANDIDATE: return "CANDIDATE";
        case NodeRole::LEADER:    return "LEADER";
        default:                  return "UNKNOWN";
    }
}

// ─────────────────────────────────────────────────────────────────────────────
// LogEntry — one entry in the Raft replicated log
//
// In HERMES this carries risk parameter update commands.
// SIZE: 64 bytes (one cache line).
// ─────────────────────────────────────────────────────────────────────────────
struct alignas(64) LogEntry {
    Term     term;          //  8 — term when entry was received by leader
    Index    index;         //  8 — position in the log (1-based)
    uint64_t timestamp_ns;  //  8 — wall clock when leader appended this
    uint8_t  command[40];   // 40 — opaque command bytes (risk param update)
                            // Total: 64 bytes ✓
};
static_assert(sizeof(LogEntry) == 64);

// ─────────────────────────────────────────────────────────────────────────────
// Raft RPCs — sized to fit in a single cache line each
// ─────────────────────────────────────────────────────────────────────────────

// Sent by CANDIDATE to all peers requesting a vote
struct alignas(64) RequestVoteRPC {
    Term   candidate_term;      //  8
    NodeId candidate_id;        //  6
    uint8_t pad[2];             //  2
    Index  last_log_index;      //  8 — candidate's last log entry index
    Term   last_log_term;       //  8 — term of candidate's last log entry
    uint8_t reserved[36];       // 36
                                // = 64 ✓
};
static_assert(sizeof(RequestVoteRPC) == 64);

struct alignas(64) RequestVoteResponse {
    Term   voter_term;      //  8 — voter's current term (tells candidate if stale)
    NodeId voter_id;        //  6
    uint8_t granted;        //  1 — 1 = yes, 0 = no
    uint8_t pad[49];        // 49
                            // = 64 ✓
};
static_assert(sizeof(RequestVoteResponse) == 64);

// Sent by LEADER as heartbeat (empty entries) and for log replication
struct alignas(64) AppendEntriesRPC {
    Term   leader_term;         //  8
    NodeId leader_id;           //  6
    uint8_t pad[2];             //  2
    Index  prev_log_index;      //  8 — index immediately preceding new entries
    Term   prev_log_term;       //  8 — term of prev_log_index entry
    Index  leader_commit;       //  8 — leader's commit index
    uint8_t entry_count;        //  1 — 0 = heartbeat, 1 = single entry (Phase 3)
    uint8_t reserved[21];       // 21
                                // = 64 ✓
    // Entries follow in a separate buffer for Phase 4 multi-entry replication
};
static_assert(sizeof(AppendEntriesRPC) == 64);

struct alignas(64) AppendEntriesResponse {
    Term   follower_term;   //  8
    NodeId follower_id;     //  6
    uint8_t success;        //  1 — 1 = matched, 0 = log inconsistency
    uint8_t pad;            //  1
    Index   match_index;    //  8 — highest index known to be replicated
    uint8_t reserved[40];   // 40
                            // = 64 ✓
};
static_assert(sizeof(AppendEntriesResponse) == 64);

// ─────────────────────────────────────────────────────────────────────────────
// RaftStats
// ─────────────────────────────────────────────────────────────────────────────
struct alignas(64) RaftStats {
    uint64_t elections_started{0};
    uint64_t elections_won{0};
    uint64_t elections_lost{0};
    uint64_t heartbeats_sent{0};
    uint64_t heartbeats_received{0};
    uint64_t votes_granted{0};
    uint64_t votes_denied{0};
    uint64_t leader_steps_down{0};
    uint64_t log_entries_appended{0};
    uint64_t log_entries_committed{0};
    uint64_t split_vote_timeouts{0};
};

// ─────────────────────────────────────────────────────────────────────────────
// PersistentState — MUST be persisted to stable storage before responding
//                   to any RPC. Raft safety depends on this.
// ─────────────────────────────────────────────────────────────────────────────
struct PersistentState {
    Term   current_term{0};      // latest term seen
    NodeId voted_for{};          // candidate voted for in current term
    bool   has_voted{false};     // whether voted_for is valid this term
};

// ─────────────────────────────────────────────────────────────────────────────
// RaftNode — the Raft state machine for a single peer in the RMN cluster
//
// USAGE PATTERN:
//   // At startup (before main loop):
//   RaftNode raft(my_node_id, my_node_index, persist_fn);
//   raft.add_peer(peer0); raft.add_peer(peer1); ...
//
//   // In the background Raft thread (10 kHz tick):
//   while (running) {
//       auto rpcs = raft.tick(now_ns);
//       for (auto& rpc : rpcs) tx_send(rpc);
//   }
//
//   // When an RPC arrives (from the NIC poller via a dedicated SPSC ring):
//   raft.on_request_vote(rpc, sender_addr);
//   raft.on_append_entries(rpc);
//
//   // From the hot-path risk engine (zero-cost check):
//   if (raft.is_leader()) risk_engine.allow_writes();
//   NodeId leader = raft.current_leader_id();  // atomic read, ~1 ns
// ─────────────────────────────────────────────────────────────────────────────
class RaftNode {
public:
    // Callback type for persisting state to stable storage (pwrite journal)
    using PersistFn = std::function<void(const PersistentState&)>;

    explicit RaftNode(NodeId    self_id,
                      uint32_t  node_index,
                      PersistFn persist_fn,
                      uint32_t  rng_seed = 0) noexcept
        : self_id_(self_id)
        , node_index_(node_index)
        , persist_fn_(std::move(persist_fn))
    {
        // Randomise election timeout to break ties across cluster
        // Using xorshift so we don't need <random> on this path
        uint64_t rng = rng_seed ? rng_seed : (self_id.as_u64() | 1);
        rng ^= rng << 13; rng ^= rng >> 7; rng ^= rng << 17;
        const uint64_t range = ELECTION_TIMEOUT_MAX - ELECTION_TIMEOUT_MIN;
        election_timeout_ns_ = ELECTION_TIMEOUT_MIN + (rng % range);

        log_.fill(LogEntry{});
        next_index_.fill(1);
        match_index_.fill(0);
        peer_ids_.fill(NodeId{});
    }

    RaftNode(const RaftNode&)            = delete;
    RaftNode& operator=(const RaftNode&) = delete;

    // ── Peer registration (startup only) ─────────────────────────────────────
    bool add_peer(const NodeId& peer_id) noexcept {
        if (peer_count_ >= MAX_RAFT_NODES) return false;
        peer_ids_[peer_count_++] = peer_id;
        return true;
    }

    // ── tick — drive the Raft state machine ──────────────────────────────────
    //
    // Called by the Raft background thread at ~10 kHz (100 µs intervals).
    // Returns a bitmask of peers that need an RPC sent (bit N = peer slot N).
    // The caller is responsible for serialising and transmitting the RPCs.
    //
    // STATE TRANSITIONS triggered here:
    //   FOLLOWER  → CANDIDATE  if election timeout fires
    //   CANDIDATE → LEADER     if quorum of votes received (checked in on_vote)
    //   LEADER    → FOLLOWER   if higher term seen (checked in on_append/on_vote)
    //   LEADER    → send heartbeat AppendEntries every HEARTBEAT_NS
    struct TickOutput {
        bool       send_heartbeat{false};
        bool       start_election{false};
        uint32_t   peers_to_contact{0};  // bitmask of peer slots
    };

    TickOutput tick(uint64_t now_ns) noexcept {
        TickOutput out{};

        switch (role_) {
            case NodeRole::FOLLOWER:
                if (now_ns - last_heard_from_leader_ns_ > election_timeout_ns_) {
                    become_candidate(now_ns);
                    out.start_election = true;
                    out.peers_to_contact = all_peers_mask();
                }
                break;

            case NodeRole::CANDIDATE:
                // Re-broadcast votes if election timeout fires again (split vote)
                if (now_ns - election_started_ns_ > election_timeout_ns_) {
                    ++stats_.split_vote_timeouts;
                    become_candidate(now_ns);  // new term, reset votes
                    out.start_election = true;
                    out.peers_to_contact = all_peers_mask();
                }
                break;

            case NodeRole::LEADER:
                if (now_ns - last_heartbeat_sent_ns_ >= HEARTBEAT_NS) {
                    last_heartbeat_sent_ns_ = now_ns;
                    out.send_heartbeat = true;
                    out.peers_to_contact = all_peers_mask();
                    ++stats_.heartbeats_sent;
                }
                break;
        }

        return out;
    }

    // ── build RPCs for tick output ────────────────────────────────────────────
    [[nodiscard]]
    RequestVoteRPC build_request_vote() const noexcept {
        RequestVoteRPC rpc{};
        rpc.candidate_term  = persistent_.current_term;
        rpc.candidate_id    = self_id_;
        rpc.last_log_index  = last_log_index();
        rpc.last_log_term   = last_log_term();
        return rpc;
    }

    [[nodiscard]]
    AppendEntriesRPC build_heartbeat() const noexcept {
        AppendEntriesRPC rpc{};
        rpc.leader_term    = persistent_.current_term;
        rpc.leader_id      = self_id_;
        rpc.prev_log_index = commit_index_;
        rpc.prev_log_term  = last_log_term();
        rpc.leader_commit  = commit_index_;
        rpc.entry_count    = 0;  // pure heartbeat
        return rpc;
    }

    // ── on_request_vote — handle incoming RequestVote RPC ────────────────────
    //
    // GRANT CONDITIONS (Raft §5.2, §5.4):
    //   1. Candidate's term >= our term.
    //   2. We haven't voted for anyone else this term.
    //   3. Candidate's log is at least as up-to-date as ours (§5.4 safety).
    [[nodiscard]]
    RequestVoteResponse on_request_vote(const RequestVoteRPC& rpc,
                                        uint64_t now_ns) noexcept {
        RequestVoteResponse resp{};
        resp.voter_id = self_id_;

        // If candidate has a higher term, step down and update our term
        if (rpc.candidate_term > persistent_.current_term) {
            step_down(rpc.candidate_term, now_ns);
        }

        resp.voter_term = persistent_.current_term;

        if (rpc.candidate_term < persistent_.current_term) {
            resp.granted = 0;
            ++stats_.votes_denied;
            return resp;  // stale term, reject
        }

        // Check if we've already voted this term for a different candidate
        const bool already_voted =
            persistent_.has_voted &&
            !(persistent_.voted_for == rpc.candidate_id);

        if (already_voted) {
            resp.granted = 0;
            ++stats_.votes_denied;
            return resp;
        }

        // Check candidate log is at least as up-to-date (prevents stale leaders)
        const bool log_ok =
            (rpc.last_log_term > last_log_term()) ||
            (rpc.last_log_term == last_log_term() &&
             rpc.last_log_index >= last_log_index());

        if (!log_ok) {
            resp.granted = 0;
            ++stats_.votes_denied;
            return resp;
        }

        // Grant the vote
        persistent_.voted_for = rpc.candidate_id;
        persistent_.has_voted = true;
        persist_fn_(persistent_);  // MUST persist before responding

        last_heard_from_leader_ns_ = now_ns;  // reset election timer
        resp.granted = 1;
        ++stats_.votes_granted;
        return resp;
    }

    // ── on_vote_response — tally a received vote response ────────────────────
    void on_vote_response(const RequestVoteResponse& resp,
                          uint64_t now_ns) noexcept {
        if (role_ != NodeRole::CANDIDATE) return;

        // Higher term seen: revert to follower
        if (resp.voter_term > persistent_.current_term) {
            step_down(resp.voter_term, now_ns);
            return;
        }

        if (resp.voter_term < persistent_.current_term) return;  // stale

        if (resp.granted) {
            ++votes_received_;
            // Quorum check: need (N/2)+1 votes where N = cluster size
            const uint32_t quorum = (peer_count_ + 1) / 2 + 1;
            if (votes_received_ >= quorum) {
                become_leader(now_ns);
            }
        }
    }

    // ── on_append_entries — handle heartbeat or log replication RPC ──────────
    //
    // This is also the primary mechanism for resetting the election timer.
    // A FOLLOWER that receives a valid AppendEntries from the leader resets
    // its timeout — preventing spurious elections while the leader is healthy.
    [[nodiscard]]
    AppendEntriesResponse on_append_entries(const AppendEntriesRPC& rpc,
                                            uint64_t now_ns) noexcept {
        AppendEntriesResponse resp{};
        resp.follower_id = self_id_;

        // Higher term: step down first
        if (rpc.leader_term > persistent_.current_term) {
            step_down(rpc.leader_term, now_ns);
        }

        resp.follower_term = persistent_.current_term;

        if (rpc.leader_term < persistent_.current_term) {
            resp.success = 0;
            return resp;  // reject: we have a newer term
        }

        // Valid leader — reset election timer and record leader identity
        last_heard_from_leader_ns_ = now_ns;
        current_leader_id_.store(rpc.leader_id.as_u64(),
                                  std::memory_order_release);
        ++stats_.heartbeats_received;

        // Advance commit index if leader's is ahead
        if (rpc.leader_commit > commit_index_) {
            commit_index_ = std::min(rpc.leader_commit, last_log_index());
        }

        resp.success     = 1;
        resp.match_index = last_log_index();
        return resp;
    }

    // ── Propose — leader-only: append a new log entry ────────────────────────
    // Returns false if not the leader. Otherwise appends to log and
    // marks all peers for replication on next tick.
    bool propose(const uint8_t* command, uint8_t len) noexcept {
        if (role_ != NodeRole::LEADER) return false;
        if (len > sizeof(LogEntry::command)) return false;

        const Index new_index = last_log_index() + 1;
        LogEntry& e    = log_[new_index & LOG_MASK];
        e.term         = persistent_.current_term;
        e.index        = new_index;
        log_head_      = new_index;
        __builtin_memcpy(e.command, command, len);
        ++stats_.log_entries_appended;
        return true;
    }

    // ── Hot-path accessors — zero-blocking for strategy thread ────────────────
    [[nodiscard]] bool is_leader() const noexcept {
        return role_.load(std::memory_order_acquire) == NodeRole::LEADER;
    }
    [[nodiscard]] bool is_follower() const noexcept {
        return role_.load(std::memory_order_acquire) == NodeRole::FOLLOWER;
    }
    [[nodiscard]] NodeId current_leader_id() const noexcept {
        NodeId id{};
        const uint64_t packed = current_leader_id_.load(std::memory_order_acquire);
        __builtin_memcpy(id.bytes, &packed, 6);
        return id;
    }
    [[nodiscard]] Term  current_term()  const noexcept { return persistent_.current_term; }
    [[nodiscard]] Index commit_index()  const noexcept { return commit_index_; }
    [[nodiscard]] const RaftStats& stats() const noexcept { return stats_; }

private:
    // ── State transitions ─────────────────────────────────────────────────────
    void become_candidate(uint64_t now_ns) noexcept {
        role_ = NodeRole::CANDIDATE;
        ++persistent_.current_term;
        persistent_.voted_for  = self_id_;  // vote for ourselves
        persistent_.has_voted  = true;
        persist_fn_(persistent_);           // MUST persist before sending RPCs

        votes_received_        = 1;          // self-vote
        election_started_ns_   = now_ns;

        // Randomize timeout slightly to reduce repeated split votes
        uint64_t rng = election_started_ns_ ^ persistent_.current_term;
        rng ^= rng << 13; rng ^= rng >> 7; rng ^= rng << 17;
        const uint64_t range = ELECTION_TIMEOUT_MAX - ELECTION_TIMEOUT_MIN;
        election_timeout_ns_ = ELECTION_TIMEOUT_MIN + (rng % range);

        ++stats_.elections_started;
    }

    void become_leader(uint64_t now_ns) noexcept {
        role_ = NodeRole::LEADER;
        current_leader_id_.store(self_id_.as_u64(),
                                  std::memory_order_release);
        last_heartbeat_sent_ns_ = now_ns;

        // Reinitialise leader volatile state (§5.3)
        for (uint32_t i = 0; i < peer_count_; ++i) {
            next_index_[i]  = last_log_index() + 1;
            match_index_[i] = 0;
        }
        ++stats_.elections_won;
    }

    void step_down(Term new_term, uint64_t now_ns) noexcept {
        if (role_ == NodeRole::LEADER) ++stats_.leader_steps_down;

        persistent_.current_term = new_term;
        persistent_.has_voted    = false;
        persist_fn_(persistent_);

        role_                       = NodeRole::FOLLOWER;
        last_heard_from_leader_ns_  = now_ns;
        votes_received_             = 0;
    }

    // ── Log helpers ───────────────────────────────────────────────────────────
    [[nodiscard]] Index last_log_index() const noexcept { return log_head_; }
    [[nodiscard]] Term  last_log_term()  const noexcept {
        if (log_head_ == 0) return 0;
        return log_[log_head_ & LOG_MASK].term;
    }

    static constexpr uint32_t LOG_MASK = RAFT_LOG_SIZE - 1;

    [[nodiscard]] uint32_t all_peers_mask() const noexcept {
        return (peer_count_ < 32) ? ((1u << peer_count_) - 1) : 0xFFFFFFFFu;
    }

    // ── Member state ──────────────────────────────────────────────────────────
    NodeId             self_id_;
    uint32_t           node_index_;
    PersistFn          persist_fn_;

    // Persistent state (written to journal before responding to RPCs)
    PersistentState    persistent_{};

    // Volatile state (can be recomputed on restart)
    std::atomic<NodeRole> role_{NodeRole::FOLLOWER};
    std::atomic<uint64_t> current_leader_id_{0};

    Index  commit_index_{0};
    Index  last_applied_{0};
    Index  log_head_{0};

    uint32_t  peer_count_{0};
    uint32_t  votes_received_{0};
    uint64_t  last_heard_from_leader_ns_{0};
    uint64_t  last_heartbeat_sent_ns_{0};
    uint64_t  election_started_ns_{0};
    uint64_t  election_timeout_ns_{ELECTION_TIMEOUT_MIN};

    // Per-peer replication tracking (leader only)
    alignas(64) std::array<Index,  MAX_RAFT_NODES> next_index_{};
    alignas(64) std::array<Index,  MAX_RAFT_NODES> match_index_{};
    alignas(64) std::array<NodeId, MAX_RAFT_NODES> peer_ids_{};

    // Raft log ring buffer
    alignas(64) std::array<LogEntry, RAFT_LOG_SIZE> log_{};

    alignas(64) RaftStats stats_{};
};

// ─────────────────────────────────────────────────────────────────────────────
// RaftCluster — convenience wrapper that wires up the RMN cluster
//
// Coordinates message routing between multiple RaftNodes in test harness,
// or between the local RaftNode and the network send path in production.
// ─────────────────────────────────────────────────────────────────────────────
struct RaftCluster {
    uint32_t node_count{0};
    std::array<RaftNode*, MAX_RAFT_NODES> nodes{};

    // Route an outbound RPC to the correct peer (in-process for unit tests)
    void route_request_vote(uint32_t from_slot,
                            const RequestVoteRPC& rpc,
                            uint64_t now_ns) noexcept {
        for (uint32_t i = 0; i < node_count; ++i) {
            if (i == from_slot || !nodes[i]) continue;
            auto resp = nodes[i]->on_request_vote(rpc, now_ns);
            nodes[from_slot]->on_vote_response(resp, now_ns);
        }
    }

    void route_append_entries(uint32_t from_slot,
                              const AppendEntriesRPC& rpc,
                              uint64_t now_ns) noexcept {
        for (uint32_t i = 0; i < node_count; ++i) {
            if (i == from_slot || !nodes[i]) continue;
            nodes[i]->on_append_entries(rpc, now_ns);
        }
    }

    // Simulate node failure by disconnecting it from the cluster
    void isolate_node(uint32_t slot) noexcept {
        if (slot < node_count) nodes[slot] = nullptr;
    }

    // Drive one full election (primary use: integration tests and failover demo)
    //
    // SEQUENCE:
    //   1. All followers wait for their randomised election timeout.
    //   2. The first to timeout becomes a candidate and broadcasts RequestVote.
    //   3. Others grant the vote (assuming fresh state) and reset timers.
    //   4. Candidate accumulates quorum → becomes LEADER.
    //   5. Leader broadcasts heartbeat → all followers reset timers.
    //
    // Returns the slot index of the elected leader, or UINT32_MAX on failure.
    [[nodiscard]]
    uint32_t run_election(uint64_t start_ns) noexcept {
        // Advance time past all election timeouts to trigger the fastest node
        const uint64_t now = start_ns + ELECTION_TIMEOUT_MAX + HEARTBEAT_NS;

        for (uint32_t i = 0; i < node_count; ++i) {
            if (!nodes[i]) continue;
            auto out = nodes[i]->tick(now);
            if (out.start_election) {
                // This node started an election
                const auto rpc = nodes[i]->build_request_vote();
                route_request_vote(i, rpc, now);

                // If it won, it will now be leader — send heartbeats
                if (nodes[i]->is_leader()) {
                    const auto hb = nodes[i]->build_heartbeat();
                    route_append_entries(i, hb, now);
                    return i;
                }
            }
        }
        return UINT32_MAX;  // no leader elected (split vote — retry next tick)
    }
};

} // namespace hermes::mesh::raft
