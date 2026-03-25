// =============================================================================
// FILE: src/network_poller.cpp
// PROJECT: HERMES — Ultra-Low-Latency Quantitative Trading System
// PHASE: 2 — Order Management & Risk Engine
//
// PURPOSE:
//   DPDK polling loop (producer side of the SPSC ring).
//   Replaces the simulated NicPollingLoop in main.cpp with a real kernel-bypass
//   receive path using DPDK rte_eth_rx_burst().
//
//   In Phase 1 the producer was a software thread generating synthetic ticks.
//   In Phase 2 this file provides:
//     - NicPollingLoop: the real DPDK-backed producer loop
//     - SbeDecoder:     a stub SBE/ITCH frame decoder (venue-specific; flesh
//                       out per NASDAQ ITCH 5.0 / CME MDP 3.0 spec)
//     - TxQueue:        the DPDK transmit path called by OrderManager
//
// BUILD NOTE:
//   This file compiles only when HERMES_DPDK_ENABLED is defined. Without DPDK,
//   the Phase 1 simulation loop in main.cpp remains active. This allows the
//   codebase to build and test on developer workstations without DPDK installed.
//
//     cmake -DHERMES_DPDK_ENABLED=ON ..   (production build)
//     cmake ..                             (simulation build; default)
//
// THREADING MODEL:
//   NicPollingLoop::poll_loop() runs on CPU0 (NIC core, isolated via
//   pthread_setaffinity_np). It is the SOLE writer to MarketDataRing.
//   The strategy thread on CPU1 is the sole reader. This preserves the SPSC
//   invariant from Phase 1.
//
// DPDK VERSION:
//   Target: DPDK 23.11 LTS. PMD: NVIDIA ConnectX-7 (mlx5_core).
//   DPDK init is done in main(); this file only owns poll_loop().
// =============================================================================

#include "../include/spsc_ring_buffer.hpp"
#include "../include/lob_types.hpp"

#ifdef HERMES_DPDK_ENABLED
// ── Real DPDK path ─────────────────────────────────────────────────────────
#include <rte_eal.h>
#include <rte_ethdev.h>
#include <rte_mbuf.h>
#include <rte_cycles.h>
#include <rte_mempool.h>
#include <rte_flow.h>
#endif

#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstring>
#include <thread>

namespace hermes::network {

using namespace hermes::data_plane;

// ─────────────────────────────────────────────────────────────────────────────
// NIC Configuration
// ─────────────────────────────────────────────────────────────────────────────

/// Maximum number of mbufs to dequeue from DPDK ring per poll burst.
/// 32 is the empirically optimal burst size for ConnectX-7 at 100 Gbps line rate.
inline constexpr uint16_t RX_BURST_SIZE = 32;

/// DPDK port ID of the ConnectX-7 NIC. Typically 0 in a single-NIC setup.
inline constexpr uint16_t NIC_PORT_ID = 0;

/// DPDK receive queue index. One queue per NIC core (RSS disabled on hot path).
inline constexpr uint16_t RX_QUEUE_ID = 0;

/// Transmit queue for order outbound path.
inline constexpr uint16_t TX_QUEUE_ID = 0;

// ─────────────────────────────────────────────────────────────────────────────
// NicStats — counters updated by the NIC polling loop
// ─────────────────────────────────────────────────────────────────────────────
struct alignas(64) NicStats {
    uint64_t rx_bursts{0};          // Number of rte_eth_rx_burst() calls
    uint64_t rx_packets{0};         // Total packets received
    uint64_t rx_bytes{0};           // Total bytes received
    uint64_t rx_zero_burst{0};      // Empty burst polls (ring was empty)
    uint64_t ring_push_ok{0};       // Successful SPSC ring pushes
    uint64_t ring_push_fail{0};     // SPSC ring full — backpressure events
    uint64_t decode_errors{0};      // Malformed feed messages
    uint64_t tx_packets{0};         // Order packets sent
    uint64_t tx_failures{0};        // DPDK TX failures
};

// ─────────────────────────────────────────────────────────────────────────────
// SbeDecoder — stub venue-specific frame decoder
//
// Real implementation: parse NASDAQ ITCH 5.0 or CME MDP 3.0 binary frames.
// The decoder maps raw bytes to a RawTick, which the normalize_tick() stage
// in the pipeline then converts to a NormalizedTick.
//
// This stub extracts just the timestamp and sequence number from the first
// 16 bytes of the mbuf payload — enough to verify end-to-end data flow.
//
// Phase 3 task: implement full ITCH 5.0 parser (message types 'A','U','D','E').
// ─────────────────────────────────────────────────────────────────────────────
class SbeDecoder {
public:
    /// Decode a raw network packet into a RawTick.
    /// Returns false if the packet is too short or has an unrecognised header.
    [[nodiscard]]
    static bool decode(const uint8_t* payload,
                       uint16_t       payload_len,
                       uint64_t       hw_timestamp_ns,
                       uint64_t       sequence_hint,
                       RawTick&       out) noexcept {
        // Minimum viable ITCH 5.0 frame: 2-byte length + 1-byte type = 3 bytes.
        if (payload_len < 3) return false;

        // ITCH 5.0: first 2 bytes = message length (big-endian), then type byte.
        const uint16_t msg_len =
            (uint16_t(payload[0]) << 8) | uint16_t(payload[1]);
        if (msg_len + 2u > payload_len) return false; // truncated frame

        const uint8_t msg_type = payload[2];

        // We only process Add Order ('A'), Replace ('U'), Delete ('D'), Execute ('E').
        // All other message types are informational; skip them on the hot path.
        if (msg_type != 'A' && msg_type != 'U' &&
            msg_type != 'D' && msg_type != 'E') {
            return false;
        }

        // Populate RawTick.
        out.timestamp_ns  = hw_timestamp_ns;
        out.sequence_num  = sequence_hint;
        out.venue_id      = static_cast<uint8_t>(VenueId::NASDAQ);
        out.feed_id       = 0; // primary feed
        out.message_type  = msg_type;
        // symbol_index comes from the stock locate field in real ITCH frames.
        // Stub: extract bytes [3-4] as big-endian stock locate.
        out.symbol_index  = (payload_len >= 5)
            ? uint16_t((uint16_t(payload[3]) << 8) | payload[4])
            : 0u;
        // Copy raw payload (up to 40 bytes) for pipeline decode.
        const uint16_t copy_len = (msg_len < 40) ? msg_len : 40;
        out.payload_len = copy_len;
        std::memcpy(out.raw_payload, payload + 2, copy_len);

        return true;
    }
};

// ─────────────────────────────────────────────────────────────────────────────
// TxQueue — DPDK-backed order transmit path
//
// OrderManager calls TxQueue::send() with the wire-encoded byte buffer.
// TxQueue allocates an mbuf from a pre-created pool, copies the bytes in,
// and calls rte_eth_tx_burst(). Zero-copy TX via mbuf data pointer would be
// faster but requires a registered memory region — Phase 3 optimisation.
// ─────────────────────────────────────────────────────────────────────────────
class TxQueue {
public:
#ifdef HERMES_DPDK_ENABLED
    explicit TxQueue(rte_mempool* tx_pool) noexcept : tx_pool_(tx_pool) {}
#else
    explicit TxQueue(void* /*tx_pool*/ = nullptr) noexcept {}
#endif

    TxQueue(const TxQueue&)            = delete;
    TxQueue& operator=(const TxQueue&) = delete;

    /// Send one wire-encoded order message. Returns true on success.
    [[nodiscard]]
    bool send(const uint8_t* data, uint16_t len) noexcept {
#ifdef HERMES_DPDK_ENABLED
        rte_mbuf* mbuf = rte_pktmbuf_alloc(tx_pool_);
        if (!mbuf) { ++stats_.tx_failures; return false; }

        // Prepend Ethernet + UDP header in production; for OUCH over TCP we need
        // a persistent TCP session (handled by a separate gateway process).
        // This stub writes raw bytes for loopback/testing.
        char* dst = rte_pktmbuf_append(mbuf, len);
        if (!dst) {
            rte_pktmbuf_free(mbuf);
            ++stats_.tx_failures;
            return false;
        }
        std::memcpy(dst, data, len);

        const uint16_t sent = rte_eth_tx_burst(NIC_PORT_ID, TX_QUEUE_ID, &mbuf, 1);
        if (sent == 0) {
            rte_pktmbuf_free(mbuf);
            ++stats_.tx_failures;
            return false;
        }
        ++stats_.tx_packets;
        return true;
#else
        // Simulation: log to stdout (replace with ring-file or UDP loopback).
        ++stats_.tx_packets;
        (void)data; (void)len;
        return true;
#endif
    }

    [[nodiscard]] const NicStats& stats() const noexcept { return stats_; }

private:
#ifdef HERMES_DPDK_ENABLED
    rte_mempool* tx_pool_{nullptr};
#endif
    NicStats stats_{};
};

// ─────────────────────────────────────────────────────────────────────────────
// NicPollingLoop — the DPDK producer thread
//
// This class replaces the simulated producer in Phase 1 main.cpp.
// It runs on CPU0 (isolated core) and feeds RawTick objects into the SPSC ring
// at line rate. The strategy thread on CPU1 consumes them.
//
// Lifecycle:
//   NicPollingLoop poller(ring, port_id);
//   poller.start();          // launches the pinned polling thread
//   ...
//   poller.request_stop();   // signals the loop to exit
//   poller.join();           // waits for clean exit
// ─────────────────────────────────────────────────────────────────────────────
class NicPollingLoop {
public:
    using Ring = SpscRingBuffer<RawTick, 4096>;

    explicit NicPollingLoop(Ring&    ring,
                            uint16_t port    = NIC_PORT_ID,
                            int      cpu_pin = 0) noexcept
        : ring_(ring), port_(port), cpu_pin_(cpu_pin) {}

    NicPollingLoop(const NicPollingLoop&)            = delete;
    NicPollingLoop& operator=(const NicPollingLoop&) = delete;

    ~NicPollingLoop() {
        request_stop();
        join();
    }

    /// Launch the polling thread, pinned to cpu_pin_.
    void start() {
        stop_flag_.store(false, std::memory_order_relaxed);
        thread_ = std::thread([this] { poll_loop(); });

        // Pin the thread to the designated NIC core.
        if (cpu_pin_ >= 0) {
#ifndef _WIN32
            cpu_set_t cpuset;
            CPU_ZERO(&cpuset);
            CPU_SET(cpu_pin_, &cpuset);
            pthread_setaffinity_np(thread_.native_handle(),
                                   sizeof(cpuset), &cpuset);
#endif
        }
    }

    void request_stop() noexcept {
        stop_flag_.store(true, std::memory_order_relaxed);
    }

    void join() {
        if (thread_.joinable()) thread_.join();
    }

    [[nodiscard]] const NicStats& stats() const noexcept { return stats_; }

private:
    // ── Core polling loop ─────────────────────────────────────────────────────
    void poll_loop() noexcept {
#ifdef HERMES_DPDK_ENABLED
        // ── DPDK path ──────────────────────────────────────────────────────────
        rte_mbuf* mbufs[RX_BURST_SIZE];
        uint64_t  seq = 0;

        while (!stop_flag_.load(std::memory_order_relaxed)) {
            const uint16_t nb_rx = rte_eth_rx_burst(port_, RX_QUEUE_ID,
                                                     mbufs, RX_BURST_SIZE);
            ++stats_.rx_bursts;

            if (nb_rx == 0) {
                ++stats_.rx_zero_burst;
                // Pure busy-poll: no sleep. A yield here would add ~1 µs.
                continue;
            }

            for (uint16_t i = 0; i < nb_rx; ++i) {
                rte_mbuf* m = mbufs[i];
                stats_.rx_packets++;
                stats_.rx_bytes += rte_pktmbuf_pkt_len(m);

                // Extract NIC hardware timestamp (PTP/TAI via mlx5 timestamp).
                // rte_mbuf::timestamp is populated by the PMD if RTE_MBUF_F_RX_TIMESTAMP
                // is set in ol_flags.
                const uint64_t hw_ts =
                    (m->ol_flags & RTE_MBUF_F_RX_TIMESTAMP)
                    ? m->timestamp
                    : uint64_t(rte_rdtsc()); // fallback: TSC

                // Point to L4 payload (skip Ethernet + IP + UDP headers = 42 bytes).
                // For OUCH/ITCH over raw Ethernet multicast the offset differs.
                const uint8_t* payload =
                    rte_pktmbuf_mtod_offset(m, const uint8_t*, 42);
                const uint16_t payload_len =
                    uint16_t(rte_pktmbuf_data_len(m)) > 42u
                    ? uint16_t(rte_pktmbuf_data_len(m)) - 42u
                    : 0u;

                RawTick tick{};
                if (SbeDecoder::decode(payload, payload_len, hw_ts, seq++, tick)) {
                    if (!ring_.try_push(tick)) {
                        ++stats_.ring_push_fail;
                        // Backpressure: strategy is lagging. In production:
                        //   - log a congestion event
                        //   - consider dropping or coalescing
                    } else {
                        ++stats_.ring_push_ok;
                    }
                } else {
                    ++stats_.decode_errors;
                }

                rte_pktmbuf_free(m);
            }
        }

#else
        // ── Simulation path (no DPDK; mirrors Phase 1 smoke-test) ────────────
        using namespace std::chrono;

        uint64_t seq = 0;
        auto next_tick = steady_clock::now();

        while (!stop_flag_.load(std::memory_order_relaxed)) {
            // Simulate 1M ticks/sec (1 µs inter-arrival).
            next_tick += microseconds(1);
            std::this_thread::sleep_until(next_tick);

            RawTick tick{};
            tick.timestamp_ns = uint64_t(
                steady_clock::now().time_since_epoch().count());
            tick.sequence_num  = seq++;
            tick.venue_id      = uint8_t(VenueId::NASDAQ);
            tick.feed_id       = 0;
            tick.message_type  = 'A'; // Add order
            tick.symbol_index  = uint16_t(seq % 16); // Rotate through 16 symbols
            tick.payload_len   = 10;
            // Fake ITCH-ish payload: price in [3-10], qty in [11-18]
            // (actual decode happens in NormalizeTick stage of the pipeline)
            tick.raw_payload[0] = 0; tick.raw_payload[1] = 10; // length
            tick.raw_payload[2] = 'A'; // type
            tick.raw_payload[3] = uint8_t(tick.symbol_index >> 8);
            tick.raw_payload[4] = uint8_t(tick.symbol_index & 0xFF);
            // Embed a synthetic price: 100.00 + (seq & 0xFF) * 0.01
            const int64_t price_fp = 1'000'000LL + int64_t(seq & 0xFF) * 100;
            std::memcpy(tick.raw_payload + 5, &price_fp, 8);

            ++stats_.rx_packets;
            ++stats_.rx_bursts;

            if (!ring_.try_push(tick)) {
                ++stats_.ring_push_fail;
            } else {
                ++stats_.ring_push_ok;
            }
        }
#endif
    }

    Ring&                ring_;
    uint16_t             port_;
    int                  cpu_pin_;
    std::thread          thread_{};
    std::atomic<bool>    stop_flag_{false};
    NicStats             stats_{};
};

} // namespace hermes::network
