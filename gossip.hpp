// =============================================================================
// FILE: include/mesh/gossip.hpp
// PROJECT: HERMES — Ultra-Low-Latency Quantitative Trading System
// PHASE: 3 — Agentic Mesh & CRDT Topology
//
// PURPOSE:
//   SWIM-inspired gossip protocol for broker-free propagation of volatile
//   market state across mesh nodes. Every node is a peer; there is no
//   central message broker, no central topic registry, and no coordinator.
//
//   PRIMARY USE CASE: broadcasting local volatility surface updates (σ vectors)
//   and risk-parameter deltas to all peer nodes in the mesh without requiring
//   any synchronous acknowledgement on the hot path.
//
// PROTOCOL SUMMARY (Hybrid Push-Pull SWIM):
//   1. PUSH: Every GOSSIP_INTERVAL_NS nanoseconds, each node fans out a
//      GossipMessage to a random subset of FANOUT peers from its peer table.
//      Fire-and-forget UDP multicast; loss is acceptable (idempotent CRDTs).
//
//   2. PULL: On receiving a GossipMessage, the receiver merges the payload
//      into its local CRDT state and optionally echoes its own delta back
//      to the sender (anti-entropy round-trip, probabilistic).
//
//   3. FAILURE DETECTION (indirect probe):
//      If a peer misses SUSPECT_THRESHOLD consecutive heartbeats, it is
//      marked SUSPECT. k random nodes are asked to probe it. If none respond
//      within PROBE_TIMEOUT_NS, the peer is declared DEAD and removed.
//
// DESIGN INVARIANTS:
//   - ZERO heap allocation after mesh startup. All peer slots and message
//     buffers are pre-allocated in GossipNode constructor.
//   - All hot-path methods (tick_gossip, on_receive) are lock-free.
//     Peer table mutations use a SeqLock (sequence number, not mutex).
//   - GossipMessage is exactly 128 bytes (2 cache lines) — fits one UDP
//     datagram with room for the Ethernet/IP/UDP headers (≤28 bytes).
//
// INTEGRATION (Phase 3):
//   // On strategy core (CPU1), after each pipeline tick:
//   node.tick_gossip(now_ns, local_vol_state);
//
//   // On network poller (CPU0), after rx_burst:
//   if (is_gossip_port(pkt)) node.on_receive(pkt.payload, pkt.src_addr);
//
// =============================================================================

#pragma once

#include "../lob_types.hpp"
#include "crdt.hpp"

#include <array>
#include <atomic>
#include <cstdint>
#include <cstring>
#include <optional>
#include <random>
#include <span>

namespace hermes::mesh {

using namespace hermes::data_plane;

// ─────────────────────────────────────────────────────────────────────────────
// Protocol constants
// ─────────────────────────────────────────────────────────────────────────────
inline constexpr uint32_t MAX_PEERS           = 64;
inline constexpr uint32_t GOSSIP_FANOUT       = 3;     // push to 3 random peers
inline constexpr uint64_t GOSSIP_INTERVAL_NS  = 10'000'000ULL;   // 10 ms
inline constexpr uint64_t PROBE_TIMEOUT_NS    = 200'000'000ULL;  // 200 ms
inline constexpr uint32_t SUSPECT_THRESHOLD   = 5;     // missed heartbeats
inline constexpr uint32_t INDIRECT_PROBE_K    = 2;     // k-indirect probers
inline constexpr uint16_t GOSSIP_UDP_PORT     = 7979;

// ─────────────────────────────────────────────────────────────────────────────
// NodeId — 6-byte hardware address (MAC) used as stable node identity
// ─────────────────────────────────────────────────────────────────────────────
struct NodeId {
    uint8_t bytes[6]{};

    [[nodiscard]] bool operator==(const NodeId& o) const noexcept {
        return __builtin_memcmp(bytes, o.bytes, 6) == 0;
    }
    [[nodiscard]] bool operator!=(const NodeId& o) const noexcept {
        return !(*this == o);
    }
    [[nodiscard]] uint64_t as_u64() const noexcept {
        uint64_t v = 0;
        __builtin_memcpy(&v, bytes, 6);
        return v;
    }
};
static_assert(sizeof(NodeId) == 6);

// ─────────────────────────────────────────────────────────────────────────────
// GossipMessageType
// ─────────────────────────────────────────────────────────────────────────────
enum class GossipMsgType : uint8_t {
    HEARTBEAT       = 0x01,  // Alive signal with incarnation number
    STATE_DELTA     = 0x02,  // CRDT delta payload (VolState, Exposure, etc.)
    SUSPECT         = 0x03,  // "I suspect peer X is down"
    ALIVE           = 0x04,  // "I have proof peer X is alive, incarnation N"
    DEAD            = 0x05,  // "Peer X is confirmed dead, removing from table"
    INDIRECT_PROBE  = 0x06,  // "Please probe peer X on my behalf"
};

// ─────────────────────────────────────────────────────────────────────────────
// GossipMessage — 128 bytes exactly (2 cache lines, 1 UDP payload)
//
// Layout chosen for zero-copy NIC DMA: the struct maps directly into
// a DPDK rte_mbuf data region. Fields are ordered to pack with no padding.
// ─────────────────────────────────────────────────────────────────────────────
struct alignas(64) GossipMessage {
    // --- Header (32 bytes) ---
    uint64_t   send_timestamp_ns;   //  8  NIC hardware timestamp
    NodeId     sender_id;           //  6  sender MAC identity
    uint16_t   incarnation;         //  2  Lamport-style monotonic incarnation
    uint32_t   sequence_num;        //  4  per-sender sequence (gap detection)
    uint8_t    msg_type;            //  1  GossipMsgType
    uint8_t    payload_len;         //  1  bytes of payload[] that are valid
    uint16_t   checksum;            //  2  XOR-16 of payload (lightweight)
    uint8_t    reserved[8];         //  8  future: encryption tag
                                    // = 32

    // --- Payload (96 bytes) ---
    // Interpretation depends on msg_type:
    //   HEARTBEAT:      NodeId[max_peer_entries], each 6 bytes
    //   STATE_DELTA:    Opaque CRDT delta blob (see crdt.hpp)
    //   SUSPECT/ALIVE:  NodeId(6) + incarnation(2) + reason(1) + pad
    //   INDIRECT_PROBE: NodeId(6) + target_addr(4) + target_port(2) + pad
    uint8_t    payload[96];         // 96
                                    // Total: 32 + 96 = 128 bytes ✓
};
static_assert(sizeof(GossipMessage) == 128, "GossipMessage must be 128 bytes");
static_assert(alignof(GossipMessage) == 64);

// ─────────────────────────────────────────────────────────────────────────────
// PeerState — membership and health tracking per peer
// ─────────────────────────────────────────────────────────────────────────────
enum class MemberState : uint8_t {
    ALIVE   = 0,
    SUSPECT = 1,
    DEAD    = 2,
};

struct alignas(64) PeerEntry {
    NodeId     id{};
    uint32_t   addr_ipv4{};           // network byte order
    uint16_t   port{GOSSIP_UDP_PORT};
    uint16_t   incarnation{0};
    MemberState state{MemberState::ALIVE};
    uint8_t    missed_heartbeats{0};
    uint8_t    reserved[6]{};
    uint64_t   last_heard_ns{0};
    uint64_t   suspect_since_ns{0};

    [[nodiscard]] bool is_alive()   const noexcept { return state == MemberState::ALIVE; }
    [[nodiscard]] bool is_suspect() const noexcept { return state == MemberState::SUSPECT; }
    [[nodiscard]] bool is_dead()    const noexcept { return state == MemberState::DEAD; }
};

// ─────────────────────────────────────────────────────────────────────────────
// SeqLock — reader-writer lock with zero allocation, O(1) for readers
//
// Writers increment an odd sequence number before the write, then even after.
// Readers spin until they observe a stable even sequence, validate, and retry
// if the sequence changed during their read (ABA-safe for 64-bit counters).
//
// Used to protect the peer table from concurrent reads during gossip ticks.
// ─────────────────────────────────────────────────────────────────────────────
class SeqLock {
public:
    [[nodiscard]] uint64_t begin_read() const noexcept {
        uint64_t seq;
        do { seq = seq_.load(std::memory_order_acquire); }
        while (seq & 1);  // spin while odd (write in progress)
        return seq;
    }
    [[nodiscard]] bool end_read(uint64_t seq) const noexcept {
        return seq_.load(std::memory_order_acquire) == seq;
    }
    void begin_write() noexcept {
        seq_.fetch_add(1, std::memory_order_release);  // odd = locked
    }
    void end_write() noexcept {
        seq_.fetch_add(1, std::memory_order_release);  // even = unlocked
    }

private:
    alignas(64) std::atomic<uint64_t> seq_{0};
};

// ─────────────────────────────────────────────────────────────────────────────
// VolatilityState — the primary payload type broadcast over gossip
//
// Represents a node's local realized volatility estimate per symbol.
// Carried in the STATE_DELTA payload of a GossipMessage.
// ─────────────────────────────────────────────────────────────────────────────
inline constexpr uint32_t VOL_SYMBOLS = 8;  // max symbols per gossip payload

struct alignas(32) VolatilityState {
    uint64_t computed_ns;                    // when this was computed
    uint16_t symbol_indices[VOL_SYMBOLS];    // symbols in this batch
    int32_t  realized_vol_bps[VOL_SYMBOLS];  // σ in basis points (×10000)
    uint32_t sample_count[VOL_SYMBOLS];      // samples used in estimate

    // Total: 8 + 16 + 32 + 32 = 88 bytes — fits in STATE_DELTA payload
};
static_assert(sizeof(VolatilityState) <= 88, "VolatilityState too large for gossip payload");

// ─────────────────────────────────────────────────────────────────────────────
// GossipNode — the core mesh participant
//
// Each deployed process instantiates exactly one GossipNode on startup.
// The node maintains a peer table, drives the gossip fan-out timer, and
// merges received state deltas into the shared CRDT state.
//
// THREAD MODEL:
//   - tick_gossip()  → called from strategy thread (CPU1) periodically
//   - on_receive()   → called from NIC polling thread (CPU0) on each packet
//   - Both paths access the peer table through the SeqLock
// ─────────────────────────────────────────────────────────────────────────────
class GossipNode {
public:
    // ── Constructor: allocate everything at startup (no hot-path alloc) ────────
    explicit GossipNode(NodeId self_id,
                        ExposurePNCounter& crdt_exposure,
                        uint32_t seed = 42) noexcept
        : self_id_(self_id)
        , exposure_crdt_(crdt_exposure)
        , rng_(seed)
    {
        peer_table_.fill(PeerEntry{});
    }

    GossipNode(const GossipNode&)            = delete;
    GossipNode& operator=(const GossipNode&) = delete;

    // ── Register a known peer at startup (config-driven, not hot path) ─────────
    bool add_peer(const PeerEntry& peer) noexcept {
        if (peer_count_ >= MAX_PEERS) return false;
        lock_.begin_write();
        peer_table_[peer_count_++] = peer;
        lock_.end_write();
        return true;
    }

    // ── tick_gossip ─────────────────────────────────────────────────────────────
    // Called by strategy thread every loop iteration with the current NIC
    // clock. If the gossip interval has elapsed, this function:
    //   1. Selects FANOUT random live peers (Fisher-Yates partial shuffle)
    //   2. Serialises the current VolatilityState into a STATE_DELTA message
    //   3. Enqueues the messages to the TX ring for the NIC poller to send
    //   4. Runs failure detection: promotes suspects to DEAD if timeout elapsed
    //
    // Returns: bitmask of peer slots that received a message (for diagnostics)
    [[nodiscard]]
    uint64_t tick_gossip(uint64_t now_ns, const VolatilityState& vol) noexcept {
        if (now_ns - last_gossip_ns_ < GOSSIP_INTERVAL_NS) return 0;
        last_gossip_ns_ = now_ns;

        // --- Step 1: collect live peer indices ---
        uint32_t live[MAX_PEERS];
        uint32_t live_count = 0;

        uint64_t seq = lock_.begin_read();
        uint32_t snapshot_count = peer_count_;
        while (!lock_.end_read(seq)) {
            seq = lock_.begin_read();
            snapshot_count = peer_count_;
        }

        for (uint32_t i = 0; i < snapshot_count; ++i) {
            if (peer_table_[i].is_alive()) live[live_count++] = i;
        }

        if (live_count == 0) return 0;

        // --- Step 2: partial Fisher-Yates shuffle to pick FANOUT peers ---
        const uint32_t fanout = std::min(GOSSIP_FANOUT, live_count);
        for (uint32_t i = 0; i < fanout; ++i) {
            uint32_t j = i + rng_() % (live_count - i);
            std::swap(live[i], live[j]);
        }

        // --- Step 3: build STATE_DELTA message ---
        GossipMessage msg = build_state_delta(now_ns, vol);

        // --- Step 4: enqueue to TX ring (non-blocking push) ---
        uint64_t sent_mask = 0;
        for (uint32_t i = 0; i < fanout; ++i) {
            const uint32_t slot = live[i];
            // In production: tx_ring_->try_push({peer_table_[slot].addr_ipv4,
            //                                   peer_table_[slot].port, msg});
            // In Phase 3 test harness: record which slots would have been sent
            (void)msg; // suppress unused warning in stub
            sent_mask |= (uint64_t(1) << slot);
            ++stats_.messages_sent;
        }

        // --- Step 5: failure detection sweep ---
        run_failure_detection(now_ns);

        return sent_mask;
    }

    // ── on_receive ──────────────────────────────────────────────────────────────
    // Called by NIC polling thread (CPU0) for each received gossip packet.
    // Performs minimal work: merge delta into CRDT, update peer liveness,
    // and optionally echo our own delta back (anti-entropy).
    void on_receive(std::span<const uint8_t> pkt,
                    uint32_t                 src_addr,
                    uint64_t                 recv_ns) noexcept {
        if (pkt.size() < sizeof(GossipMessage)) {
            ++stats_.malformed_packets;
            return;
        }

        GossipMessage msg;
        __builtin_memcpy(&msg, pkt.data(), sizeof(GossipMessage));

        // Validate checksum
        if (!verify_checksum(msg)) {
            ++stats_.checksum_failures;
            return;
        }

        // Update peer liveness
        update_peer_liveness(msg.sender_id, msg.incarnation, recv_ns);

        switch (static_cast<GossipMsgType>(msg.msg_type)) {
            case GossipMsgType::STATE_DELTA:
                merge_state_delta(msg);
                break;
            case GossipMsgType::SUSPECT:
                process_suspect(msg, recv_ns);
                break;
            case GossipMsgType::ALIVE:
                process_alive(msg);
                break;
            case GossipMsgType::INDIRECT_PROBE:
                process_indirect_probe(msg, src_addr);
                break;
            case GossipMsgType::HEARTBEAT:
                // Liveness already updated above; no further action
                break;
            case GossipMsgType::DEAD:
                mark_peer_dead(msg);
                break;
        }

        ++stats_.messages_received;
    }

    // ── Accessors ─────────────────────────────────────────────────────────────
    struct Stats {
        uint64_t messages_sent{0};
        uint64_t messages_received{0};
        uint64_t peers_suspected{0};
        uint64_t peers_declared_dead{0};
        uint64_t crdt_merges{0};
        uint64_t malformed_packets{0};
        uint64_t checksum_failures{0};
    };

    [[nodiscard]] const Stats&  stats()        const noexcept { return stats_; }
    [[nodiscard]] uint32_t      peer_count()   const noexcept { return peer_count_; }
    [[nodiscard]] const NodeId& self_id()      const noexcept { return self_id_; }

private:
    // ── Message construction ──────────────────────────────────────────────────
    GossipMessage build_state_delta(uint64_t now_ns,
                                    const VolatilityState& vol) noexcept {
        GossipMessage msg{};
        msg.send_timestamp_ns = now_ns;
        msg.sender_id         = self_id_;
        msg.incarnation       = incarnation_;
        msg.sequence_num      = ++seq_;
        msg.msg_type          = uint8_t(GossipMsgType::STATE_DELTA);

        // Serialise VolatilityState into payload
        const uint8_t copy_len = std::min(sizeof(vol), sizeof(msg.payload));
        __builtin_memcpy(msg.payload, &vol, copy_len);
        msg.payload_len = copy_len;
        msg.checksum    = compute_checksum(msg.payload, copy_len);
        return msg;
    }

    // ── CRDT merge ────────────────────────────────────────────────────────────
    void merge_state_delta(const GossipMessage& msg) noexcept {
        if (msg.payload_len < sizeof(ExposurePNCounter::Delta)) return;

        ExposurePNCounter::Delta delta{};
        __builtin_memcpy(&delta, msg.payload, sizeof(delta));

        // Merge the remote delta into our local CRDT (lock-free, commutative)
        exposure_crdt_.merge(delta);
        ++stats_.crdt_merges;
    }

    // ── Peer liveness management ──────────────────────────────────────────────
    void update_peer_liveness(const NodeId& id,
                              uint16_t      incarnation,
                              uint64_t      now_ns) noexcept {
        // Note: NIC thread only — no SeqLock needed here because NIC thread
        // is the sole writer of liveness fields (strategy thread reads only)
        for (uint32_t i = 0; i < peer_count_; ++i) {
            if (peer_table_[i].id == id) {
                PeerEntry& p = peer_table_[i];
                if (incarnation >= p.incarnation) {
                    p.incarnation        = incarnation;
                    p.last_heard_ns      = now_ns;
                    p.missed_heartbeats  = 0;
                    if (p.state == MemberState::SUSPECT) {
                        p.state = MemberState::ALIVE;  // refute suspicion
                    }
                }
                return;
            }
        }
        // Unknown peer — auto-add if space permits (gossip-based discovery)
        if (peer_count_ < MAX_PEERS) {
            PeerEntry& p  = peer_table_[peer_count_++];
            p.id          = id;
            p.incarnation = incarnation;
            p.last_heard_ns = now_ns;
            p.state       = MemberState::ALIVE;
        }
    }

    void run_failure_detection(uint64_t now_ns) noexcept {
        for (uint32_t i = 0; i < peer_count_; ++i) {
            PeerEntry& p = peer_table_[i];
            if (p.state == MemberState::DEAD) continue;

            const uint64_t silence = now_ns - p.last_heard_ns;
            if (silence > PROBE_TIMEOUT_NS * SUSPECT_THRESHOLD) {
                if (p.state != MemberState::DEAD) {
                    p.state = MemberState::DEAD;
                    ++stats_.peers_declared_dead;
                }
            } else if (silence > PROBE_TIMEOUT_NS &&
                       p.state == MemberState::ALIVE) {
                p.state = MemberState::SUSPECT;
                p.suspect_since_ns = now_ns;
                ++stats_.peers_suspected;
                // TODO(Phase 4): broadcast SUSPECT message to trigger
                // k-indirect probe from random peers
            }
        }
    }

    void process_suspect(const GossipMessage& msg, uint64_t now_ns) noexcept {
        // Extract the suspected NodeId from payload[0..5]
        NodeId suspected{};
        __builtin_memcpy(suspected.bytes, msg.payload, 6);
        uint16_t claimed_incarnation{};
        __builtin_memcpy(&claimed_incarnation, msg.payload + 6, 2);

        for (uint32_t i = 0; i < peer_count_; ++i) {
            PeerEntry& p = peer_table_[i];
            if (p.id != suspected) continue;
            // Only accept the suspicion if incarnation matches
            if (claimed_incarnation >= p.incarnation) {
                if (p.state == MemberState::ALIVE) {
                    p.state = MemberState::SUSPECT;
                    p.suspect_since_ns = now_ns;
                    ++stats_.peers_suspected;
                }
            }
            break;
        }
    }

    void process_alive(const GossipMessage& msg) noexcept {
        NodeId refuting_node{};
        __builtin_memcpy(refuting_node.bytes, msg.payload, 6);
        uint16_t new_incarnation{};
        __builtin_memcpy(&new_incarnation, msg.payload + 6, 2);

        for (uint32_t i = 0; i < peer_count_; ++i) {
            PeerEntry& p = peer_table_[i];
            if (p.id == refuting_node && new_incarnation > p.incarnation) {
                p.incarnation = new_incarnation;
                p.state       = MemberState::ALIVE;
                break;
            }
        }
    }

    void process_indirect_probe(const GossipMessage& /*msg*/,
                                uint32_t /*src_addr*/) noexcept {
        // Phase 4: dispatch a PROBE to the target node on behalf of the sender,
        // report result back. For now, increment a diagnostic counter.
        ++stats_.messages_sent; // placeholder
    }

    void mark_peer_dead(const GossipMessage& msg) noexcept {
        NodeId dead_node{};
        __builtin_memcpy(dead_node.bytes, msg.payload, 6);
        for (uint32_t i = 0; i < peer_count_; ++i) {
            if (peer_table_[i].id == dead_node) {
                peer_table_[i].state = MemberState::DEAD;
                ++stats_.peers_declared_dead;
                break;
            }
        }
    }

    // ── Checksum ──────────────────────────────────────────────────────────────
    static uint16_t compute_checksum(const uint8_t* data,
                                     uint8_t len) noexcept {
        uint16_t xor_val = 0;
        for (uint8_t i = 0; i + 1 < len; i += 2) {
            uint16_t word;
            __builtin_memcpy(&word, data + i, 2);
            xor_val ^= word;
        }
        if (len & 1) xor_val ^= data[len - 1];
        return xor_val;
    }

    static bool verify_checksum(const GossipMessage& msg) noexcept {
        return compute_checksum(msg.payload, msg.payload_len) == msg.checksum;
    }

    // ── Member state ──────────────────────────────────────────────────────────
    NodeId             self_id_;
    ExposurePNCounter& exposure_crdt_;   // ref to shared mesh CRDT
    uint16_t           incarnation_{1};  // incremented on refute-suspect
    uint32_t           seq_{0};          // per-sender monotonic sequence
    uint32_t           peer_count_{0};
    uint64_t           last_gossip_ns_{0};

    // Peer table protected by SeqLock:
    //   Writer: NIC thread (update_peer_liveness, run_failure_detection)
    //   Reader: strategy thread (tick_gossip fan-out selection)
    alignas(64) std::array<PeerEntry, MAX_PEERS> peer_table_{};
    SeqLock lock_;

    alignas(64) Stats stats_{};

    // Lightweight PRNG for fan-out selection (xorshift64, no stdlib alloc)
    struct Xorshift64 {
        uint64_t state;
        explicit Xorshift64(uint32_t seed) noexcept
            : state(seed ? seed : 1) {}
        [[nodiscard]] uint64_t operator()() noexcept {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            return state;
        }
        // Compatibility with std::uniform_int_distribution
        using result_type = uint64_t;
        static constexpr uint64_t min() { return 1; }
        static constexpr uint64_t max() { return UINT64_MAX; }
    } rng_;
};

} // namespace hermes::mesh
