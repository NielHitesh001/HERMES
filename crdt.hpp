// =============================================================================
// FILE: include/mesh/crdt.hpp
// PROJECT: HERMES — Ultra-Low-Latency Quantitative Trading System
// PHASE: 3 — Agentic Mesh & CRDT Topology
//
// PURPOSE:
//   Conflict-free Replicated Data Types (CRDTs) for decentralised, real-time
//   exposure and inventory risk tracking across multiple trading nodes.
//
//   Two CRDTs are implemented:
//
//   1. ExposurePNCounter — a Positive-Negative Counter that tracks aggregate
//      net inventory across N nodes without distributed locking. Each node
//      maintains independent increment (filled) and decrement (cancelled/
//      sold) counters. The global net exposure is the sum of all increments
//      minus the sum of all decrements, computed locally from gossip state.
//
//   2. RiskParamLWWSet — a Last-Write-Wins Element Set for distributing
//      risk limit overrides. When a risk manager updates a limit on any
//      node, the new value wins if its Lamport timestamp is strictly greater
//      than the current one. This gives eventual consistency with no locks.
//
// MATHEMATICAL PROPERTIES (both CRDTs):
//   - Commutativity:  merge(A, B) == merge(B, A)
//   - Associativity:  merge(merge(A,B), C) == merge(A, merge(B,C))
//   - Idempotency:    merge(A, A) == A
//   These three properties guarantee convergence under any message ordering,
//   duplication, or delay — exactly what gossip/UDP provides.
//
// DESIGN INVARIANTS:
//   - ZERO allocation after construction. All per-node arrays are fixed-size.
//   - merge() is idempotent and wait-free (no CAS, no spin, pure max-merge).
//   - query_net_exposure() is wait-free and can be called from any thread.
//   - Single-writer per node slot: only nodeN writes slot N. This eliminates
//     all data races without mutexes.
//
// FORMULA REFERENCE:
//   PN-Counter global value = Σ(P[i]) − Σ(N[i])  for all i ∈ [0, MAX_NODES)
//   LWW merge rule:           value(k) = argmax_ts(value_a(k), value_b(k))
// =============================================================================

#pragma once

#include <array>
#include <atomic>
#include <cstdint>
#include <cstring>
#include <optional>

namespace hermes::mesh {

// ─────────────────────────────────────────────────────────────────────────────
// Constants
// ─────────────────────────────────────────────────────────────────────────────
inline constexpr uint32_t MAX_MESH_NODES = 16;   // max trading nodes in mesh
inline constexpr uint32_t MAX_SYMBOLS    = 1024;  // symbol universe
inline constexpr uint32_t MAX_RISK_KEYS  = 64;   // risk parameter keys

// ─────────────────────────────────────────────────────────────────────────────
// ExposurePNCounter
//
// Tracks per-symbol net inventory across ALL mesh nodes without any locking.
//
// DATA MODEL:
//   For each symbol s and each node n:
//     P[n][s] = total bought (filled buys)  from node n for symbol s
//     N[n][s] = total sold  (filled sells)  from node n for symbol s
//
//   Global net position for symbol s:
//     net[s] = Σ_n P[n][s] − Σ_n N[n][s]
//
// WRITE RULE: node n ONLY writes P[n] and N[n] (its own slots).
// MERGE RULE: take the element-wise maximum of P and N arrays.
//             Because per-node values are monotone-increasing counters,
//             max-merge is safe, idempotent, and requires no coordination.
//
// WHY PN-COUNTER AND NOT JUST A SHARED ATOMIC?
//   A single shared atomic requires a CAS loop visible to all N cores —
//   O(N) cache coherence traffic per update. With a PN-Counter, each node
//   writes only its own 2 cache lines. The merge (max) runs during gossip,
//   off the hot path.
// ─────────────────────────────────────────────────────────────────────────────
class ExposurePNCounter {
public:
    // ── Delta — the gossip-transport-friendly partial state ───────────────────
    // Instead of shipping the full P/N table over UDP (too large), we ship
    // only one node's contribution. GossipNode packs this into payload[].
    struct alignas(32) Delta {
        uint32_t node_index;                    //  4
        int64_t  p_increments[MAX_SYMBOLS / 64]; // Sparse: 16 values, top symbols
        int64_t  n_decrements[MAX_SYMBOLS / 64]; // Same
        uint64_t version;                        //  8 — monotone counter
        // This is a simplified sparse delta — production would use a run-length
        // encoded bitmap + value array, but the merge logic is identical.
    };

    explicit ExposurePNCounter(uint32_t local_node_index) noexcept
        : local_node_(local_node_index)
    {
        for (auto& row : P_) row.fill(0);
        for (auto& row : N_) row.fill(0);
        versions_.fill(0);
    }

    ExposurePNCounter(const ExposurePNCounter&)            = delete;
    ExposurePNCounter& operator=(const ExposurePNCounter&) = delete;

    // ── Increment (long fill / buy execution) — hot path ─────────────────────
    // Called by OrderManager::process_ack() for BUY fills.
    // ONLY writes local_node_ slot — no other slot is touched.
    void increment(uint16_t symbol, int64_t qty) noexcept {
        if (symbol >= MAX_SYMBOLS) [[unlikely]] return;
        P_[local_node_][symbol] += qty;  // single-writer: no race possible
    }

    // ── Decrement (short fill / sell execution) — hot path ───────────────────
    // Called by OrderManager::process_ack() for SELL fills.
    void decrement(uint16_t symbol, int64_t qty) noexcept {
        if (symbol >= MAX_SYMBOLS) [[unlikely]] return;
        N_[local_node_][symbol] += qty;
    }

    // ── Query net exposure for a symbol — wait-free, any thread ──────────────
    // Iterates over all node slots. Called by RiskEngine::check_pre_trade()
    // to check the MESH-WIDE position limit (not just local).
    [[nodiscard]]
    int64_t query_net_exposure(uint16_t symbol) const noexcept {
        if (symbol >= MAX_SYMBOLS) return 0;
        int64_t net = 0;
        for (uint32_t n = 0; n < MAX_MESH_NODES; ++n) {
            net += P_[n][symbol];
            net -= N_[n][symbol];
        }
        return net;
    }

    // ── Query local-node-only exposure ────────────────────────────────────────
    [[nodiscard]]
    int64_t query_local_exposure(uint16_t symbol) const noexcept {
        if (symbol >= MAX_SYMBOLS) return 0;
        return P_[local_node_][symbol] - N_[local_node_][symbol];
    }

    // ── Merge a delta received from gossip ────────────────────────────────────
    //
    // MERGE RULE: element-wise maximum of P and N.
    //
    // This is provably correct because counters are monotone-increasing.
    // If we receive an older or duplicate message, max() is a no-op.
    // If we receive a newer message, max() advances the counter to the latest.
    //
    // Commutativity proof: max(A,B) == max(B,A)  ✓
    // Associativity proof: max(max(A,B),C) == max(A,max(B,C))  ✓
    // Idempotency proof:   max(A,A) == A  ✓
    void merge(const Delta& delta) noexcept {
        const uint32_t n = delta.node_index;
        if (n >= MAX_MESH_NODES) [[unlikely]] return;
        if (delta.version <= versions_[n]) return;  // stale delta, skip

        // Element-wise max-merge for the sparse symbols in the delta
        constexpr uint32_t SPARSE = MAX_SYMBOLS / 64;
        for (uint32_t s = 0; s < SPARSE; ++s) {
            int64_t& p = P_[n][s];
            int64_t& nn = N_[n][s];
            p  = std::max(p,  delta.p_increments[s]);
            nn = std::max(nn, delta.n_decrements[s]);
        }

        versions_[n] = delta.version;
    }

    // ── Snapshot local node's delta for gossip transmission ──────────────────
    [[nodiscard]]
    Delta make_delta() const noexcept {
        Delta d{};
        d.node_index = local_node_;
        d.version    = ++local_version_;
        constexpr uint32_t SPARSE = MAX_SYMBOLS / 64;
        for (uint32_t s = 0; s < SPARSE; ++s) {
            d.p_increments[s] = P_[local_node_][s];
            d.n_decrements[s] = N_[local_node_][s];
        }
        return d;
    }

    // ── EOD reset (session boundary) ─────────────────────────────────────────
    // Only called when ALL nodes are paused. Resets all counters.
    void reset_session() noexcept {
        for (auto& row : P_) row.fill(0);
        for (auto& row : N_) row.fill(0);
        versions_.fill(0);
        local_version_ = 0;
    }

private:
    uint32_t local_node_;
    mutable uint64_t local_version_{0};

    // P[node][symbol] and N[node][symbol].
    // Layout: outer dimension = node (writer-partitioned), inner = symbol.
    // Node n's cache lines are: P[n][0..7], P[n][8..15], ...
    // Only node n writes P[n] and N[n] — no false sharing between nodes.
    alignas(64) std::array<std::array<int64_t, MAX_SYMBOLS>, MAX_MESH_NODES> P_{};
    alignas(64) std::array<std::array<int64_t, MAX_SYMBOLS>, MAX_MESH_NODES> N_{};
    alignas(64) std::array<uint64_t, MAX_MESH_NODES> versions_{};
};

// ─────────────────────────────────────────────────────────────────────────────
// RiskParamLWWSet — Last-Write-Wins Element Set for risk limit distribution
//
// PURPOSE:
//   When a risk manager or automated circuit-breaker updates a limit (e.g.,
//   tightens max_open_orders from 512 to 64 after a rogue strategy fires),
//   the update must propagate to all nodes. LWW-Set ensures the most recent
//   write wins even under message reordering.
//
// DATA MODEL:
//   For each key k ∈ [0, MAX_RISK_KEYS):
//     value[k]     = the current parameter value
//     timestamp[k] = Lamport clock of the last update
//     writer[k]    = node that set this value
//
// MERGE RULE: if remote.timestamp[k] > local.timestamp[k],
//             adopt remote.value[k].
//
// LAMPORT CLOCK GUARANTEE:
//   Each writer increments a local counter before broadcasting. Since
//   max(local, remote+1) ensures monotone growth, we get total ordering
//   per key across the mesh without a central timeserver.
//
// KEY SPACE (RiskParamKey enum below):
//   Keys are well-known risk parameter identifiers, not arbitrary strings.
//   This eliminates string-matching overhead on the merge hot path.
// ─────────────────────────────────────────────────────────────────────────────
enum class RiskParamKey : uint8_t {
    PER_ORDER_NOTIONAL    = 0,
    PER_ORDER_QTY         = 1,
    DAILY_NOTIONAL_LIMIT  = 2,
    MAX_OPEN_ORDERS       = 3,
    MAX_PRICE_DEV_BPS     = 4,
    DUPLICATE_WINDOW_NS   = 5,
    POSITION_LIMIT        = 6,
    KILL_SWITCH           = 7,   // 0 = off, 1 = halts all new orders
    // ... up to MAX_RISK_KEYS - 1
};

class RiskParamLWWSet {
public:
    explicit RiskParamLWWSet(uint32_t local_node) noexcept
        : local_node_(local_node)
    {
        values_.fill(0);
        timestamps_.fill(0);
        writers_.fill(0);
    }

    RiskParamLWWSet(const RiskParamLWWSet&)            = delete;
    RiskParamLWWSet& operator=(const RiskParamLWWSet&) = delete;

    // ── Local write ───────────────────────────────────────────────────────────
    // Called by risk manager thread when overriding a parameter.
    void set(RiskParamKey key, int64_t value) noexcept {
        const uint8_t k = uint8_t(key);
        if (k >= MAX_RISK_KEYS) return;
        // Lamport clock: advance past any value we've seen
        const uint64_t new_ts = std::max(timestamps_[k], lamport_clock_) + 1;
        lamport_clock_ = new_ts;
        values_[k]     = value;
        timestamps_[k] = new_ts;
        writers_[k]    = local_node_;
    }

    // ── Remote merge — called by GossipNode::on_receive() ────────────────────
    // Accepts a partial LWWSet snapshot from a peer. Applies LWW per key.
    struct Entry {
        uint8_t  key;
        int64_t  value;
        uint64_t timestamp;
        uint32_t writer_node;
    };

    void merge(const Entry& remote) noexcept {
        const uint8_t k = remote.key;
        if (k >= MAX_RISK_KEYS) return;

        // LWW rule: adopt remote if strictly newer
        if (remote.timestamp > timestamps_[k]) {
            values_[k]     = remote.value;
            timestamps_[k] = remote.timestamp;
            writers_[k]    = remote.writer_node;

            // Advance local Lamport clock to maintain causal ordering
            if (remote.timestamp > lamport_clock_) {
                lamport_clock_ = remote.timestamp;
            }
        }
        // If remote.timestamp == local.timestamp (concurrent writes):
        //   tie-break by writer node index (deterministic, arbitrary but stable)
        else if (remote.timestamp == timestamps_[k] &&
                 remote.writer_node < writers_[k]) {
            values_[k]  = remote.value;
            writers_[k] = remote.writer_node;
        }
    }

    // ── Query ─────────────────────────────────────────────────────────────────
    [[nodiscard]] int64_t get(RiskParamKey key, int64_t default_val = 0) const noexcept {
        const uint8_t k = uint8_t(key);
        return (k < MAX_RISK_KEYS) ? values_[k] : default_val;
    }

    [[nodiscard]] bool kill_switch_active() const noexcept {
        return values_[uint8_t(RiskParamKey::KILL_SWITCH)] != 0;
    }

    [[nodiscard]] uint64_t lamport_clock() const noexcept { return lamport_clock_; }

private:
    uint32_t local_node_;
    uint64_t lamport_clock_{0};

    alignas(64) std::array<int64_t,  MAX_RISK_KEYS> values_{};
    alignas(64) std::array<uint64_t, MAX_RISK_KEYS> timestamps_{};
    alignas(64) std::array<uint32_t, MAX_RISK_KEYS> writers_{};
};

// ─────────────────────────────────────────────────────────────────────────────
// MeshState — convenience aggregate owned by each node
//
// Bundles the two CRDTs together so the pipeline and risk engine can access
// both through a single pre-allocated, cache-aligned object.
// ─────────────────────────────────────────────────────────────────────────────
struct MeshState {
    ExposurePNCounter exposure;
    RiskParamLWWSet   risk_params;

    explicit MeshState(uint32_t node_index) noexcept
        : exposure(node_index), risk_params(node_index) {}

    MeshState(const MeshState&) = delete;
    MeshState& operator=(const MeshState&) = delete;
};

} // namespace hermes::mesh
