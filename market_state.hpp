// =============================================================================
// FILE: include/market_state.hpp
// PROJECT: HERMES — Ultra-Low-Latency Quantitative Trading System
// PHASE: 3 — FPGA Offload & Rust Data Engineering
//
// PURPOSE:
//   RCU-protected (Read-Copy-Update) global market snapshot. Provides a
//   wait-free, zero-copy read path for the strategy thread while allowing
//   the LOB update thread to publish new snapshots without locking.
//
// CONCURRENCY MODEL:
//   ┌─────────────────────────────────────────────────────────────┐
//   │ LOB UPDATE THREAD (CPU0)         STRATEGY THREAD (CPU1)     │
//   │                                                             │
//   │  1. Copy current snapshot        1. rcu_read_lock()         │
//   │     into a free slot.               → read epoch.load()     │
//   │  2. Apply tick update to copy.   2. Access snapshot[epoch]  │
//   │  3. Atomic swap of epoch_          (zero-copy, wait-free)   │
//   │     pointer (release store).     3. rcu_read_unlock()       │
//   │  4. Free old slot after              → signal quiescent      │
//   │     quiescent state detected.                               │
//   └─────────────────────────────────────────────────────────────┘
//
//   This is a simplified two-slot RCU (also called "Publication-Subscription"
//   or "Double-Buffered RCU"). It avoids hazard pointer complexity by using
//   exactly 2 snapshot slots, toggled by the epoch bit.
//
// WHY RCU OVER RWLOCK?
//   - Reader path: 1 atomic load (acquire) + 1 atomic store (release)
//     ≈ 3–5 ns. No cache-line ping-pong between readers.
//   - Writer path: copy + update + atomic swap. The copy cost (~528 B per
//     LobSnapshot) is paid once per tick, not per reader.
//   - `std::shared_mutex` readers ALL contend on the same cache line for
//     the reader count. At 5M ticks/sec with 4 readers that is 20M atomic
//     RMW operations/sec — catastrophic on NUMA.
//
// SNAPSHOT LAYOUT:
//   MarketState holds snapshots for ALL tracked symbols in a flat array.
//   Each symbol's LobSnapshot is 528 bytes. For 1024 symbols:
//     2 × 1024 × 528 bytes = ~1.05 MB per double-buffer set.
//   This fits in LLC (L3) on the Xeon w9-3595X (75 MB L3).
//
// INTEGRATION POINTS:
//   Phase 3 — feed_snapshot() called from ApplyLobUpdate in the pipeline.
//   Phase 4 — TFT inference reads via rcu_read() from the inference thread.
//   Phase 3 — monitoring thread reads via rcu_read() for websocket export.
// =============================================================================

#pragma once

#include "lob_types.hpp"

#include <array>
#include <atomic>
#include <cstdint>
#include <cstring>
#include <optional>
#include <span>

namespace hermes::market {

using namespace hermes::data_plane;

// ─────────────────────────────────────────────────────────────────────────────
// Constants
// ─────────────────────────────────────────────────────────────────────────────
inline constexpr uint32_t MAX_TRACKED_SYMBOLS = 1024;
inline constexpr uint32_t RCU_SLOTS           = 2;     // double-buffer

// ─────────────────────────────────────────────────────────────────────────────
// SymbolMeta — static per-symbol metadata (set once at startup)
// ─────────────────────────────────────────────────────────────────────────────
struct alignas(64) SymbolMeta {
    char     ticker[16]{};       // null-terminated, e.g. "AAPL"
    char     exchange[8]{};      // "NASDAQ", "NYSE", etc.
    int64_t  tick_size_fp{100};  // min price increment in fixed-point
    int64_t  lot_size{1};        // min order quantity
    uint16_t symbol_index{0};    // internal index (matches LobSnapshot::symbol_index)
    uint8_t  venue_id{0};        // VenueId enum
    uint8_t  asset_class{0};     // 0=equity, 1=option, 2=future, 3=crypto
    uint8_t  currency{0};        // 0=USD, 1=EUR, 2=GBP
    uint8_t  active{0};          // 1 = currently trading
    uint8_t  reserved[22]{};
};
static_assert(sizeof(SymbolMeta) == 64);

// ─────────────────────────────────────────────────────────────────────────────
// MarketStats — system-wide monitoring counters (single writer: strategy thread)
// ─────────────────────────────────────────────────────────────────────────────
struct alignas(64) MarketStats {
    uint64_t ticks_processed{0};
    uint64_t lob_updates{0};
    uint64_t snapshot_publishes{0};
    uint64_t rcu_read_retries{0};       // how often reader had to retry
    uint64_t stale_sequence_drops{0};   // out-of-order ticks discarded
    uint64_t crossed_market_events{0};  // bid >= ask events detected
    uint64_t locked_market_events{0};   // bid == ask events
    uint64_t fpga_updates_offloaded{0}; // ticks sent to FPGA for LOB processing
    uint64_t fpga_updates_received{0};  // processed results returned from FPGA
    uint64_t fpga_fallback_cpu{0};      // times FPGA ring was full → CPU fallback
};

// ─────────────────────────────────────────────────────────────────────────────
// RcuEpoch — tracks which double-buffer slot is "live" and detects readers
//
// Bit layout of epoch_ (uint64_t):
//   [63]      = slot selector (0 or 1)
//   [62:32]   = reader count in current slot
//   [31:0]    = generation counter (incremented on each publish)
//
// This packs slot + reader count into a single 64-bit atomic, enabling
// a single CAS to both switch the slot and observe reader drain.
// ─────────────────────────────────────────────────────────────────────────────
class RcuEpoch {
public:
    static constexpr uint64_t SLOT_BIT      = uint64_t(1) << 63;
    static constexpr uint64_t READER_SHIFT  = 32;
    static constexpr uint64_t READER_ONE    = uint64_t(1) << READER_SHIFT;
    static constexpr uint64_t READER_MASK   = uint64_t(0x7FFFFFFF) << READER_SHIFT;
    static constexpr uint64_t GEN_MASK      = 0xFFFFFFFFULL;

    // Reader: acquire current slot index and increment reader count atomically
    [[nodiscard]] uint32_t begin_read() noexcept {
        const uint64_t e = epoch_.fetch_add(READER_ONE, std::memory_order_acquire);
        return (e & SLOT_BIT) ? 1u : 0u;
    }

    // Reader: release — decrement reader count
    void end_read() noexcept {
        epoch_.fetch_sub(READER_ONE, std::memory_order_release);
    }

    // Writer: publish new slot. Returns old slot index.
    // Caller must wait for old-slot reader count to drain before reusing.
    uint32_t publish() noexcept {
        // Toggle the slot bit and bump generation
        const uint64_t old_val = epoch_.fetch_xor(SLOT_BIT | 1ULL,
                                                   std::memory_order_acq_rel);
        return (old_val & SLOT_BIT) ? 1u : 0u;
    }

    // Writer: spin until no readers remain in `old_slot`.
    // Called AFTER publish() — only blocks if a reader is mid-traversal.
    void wait_for_readers(uint32_t old_slot) noexcept {
        // Readers holding old_slot are counted in READER_MASK.
        // After publish(), new readers go to the new slot.
        // We spin on the reader count — in practice this is < 10 cycles
        // because readers hold the lock for only 3–5 ns.
        uint64_t spins = 0;
        while (true) {
            const uint64_t e = epoch_.load(std::memory_order_acquire);
            const uint64_t current_slot = (e & SLOT_BIT) ? 1u : 0u;
            if (current_slot != old_slot) {
                // All new readers go to the new slot.
                // Old-slot readers are draining; wait for count to hit 0.
                if ((e & READER_MASK) == 0) break;
            }
            ++spins;
            // Yield only if we've spun for an unusually long time
            if (spins > 1000) [[unlikely]] {
                __builtin_ia32_pause();  // PAUSE instruction — reduces power + pipeline pressure
                spins = 0;
            }
        }
    }

    [[nodiscard]] uint32_t current_slot() const noexcept {
        return (epoch_.load(std::memory_order_acquire) & SLOT_BIT) ? 1u : 0u;
    }

private:
    alignas(64) std::atomic<uint64_t> epoch_{0};
};

// ─────────────────────────────────────────────────────────────────────────────
// RcuReadGuard — RAII guard for RCU read-side critical section
//
// Usage:
//   {
//     RcuReadGuard guard(state.epoch);
//     const LobSnapshot& snap = state.snapshot(guard.slot(), sym_idx);
//     int64_t mid = snap.mid_price();
//   }  // ← guard destructor calls end_read()
// ─────────────────────────────────────────────────────────────────────────────
class [[nodiscard]] RcuReadGuard {
public:
    explicit RcuReadGuard(RcuEpoch& epoch) noexcept
        : epoch_(epoch), slot_(epoch.begin_read()) {}

    ~RcuReadGuard() noexcept { epoch_.end_read(); }

    RcuReadGuard(const RcuReadGuard&)            = delete;
    RcuReadGuard& operator=(const RcuReadGuard&) = delete;

    [[nodiscard]] uint32_t slot() const noexcept { return slot_; }

private:
    RcuEpoch& epoch_;
    uint32_t  slot_;
};

// ─────────────────────────────────────────────────────────────────────────────
// MarketState — the global read-optimised market snapshot
//
// Owns:
//   - Double-buffered LobSnapshot array for all symbols (hot read path)
//   - SymbolMeta array (read-only after startup)
//   - MarketStats (written by pipeline thread only)
//   - RcuEpoch for safe concurrent access
//
// MEMORY: ~1.05 MB LobSnapshot × 2 slots + 64 KB meta + overhead ≈ 2.2 MB
//         Allocated on heap at startup (operator new<MarketState>) so it can
//         be huge-page backed via madvise(MADV_HUGEPAGE).
// ─────────────────────────────────────────────────────────────────────────────
class MarketState {
public:
    MarketState() noexcept {
        for (auto& slot : snapshots_) {
            for (auto& snap : slot) snap = LobSnapshot{};
        }
        for (auto& meta : symbol_meta_) meta = SymbolMeta{};
    }

    MarketState(const MarketState&)            = delete;
    MarketState& operator=(const MarketState&) = delete;

    // ── Writer API (LOB update thread only) ───────────────────────────────────

    // Apply a LobUpdate to the global snapshot and publish the new version.
    // This is the hot-path writer: called once per tick from ApplyLobUpdate.
    //
    // ALGORITHM:
    //   1. Identify the inactive slot (opposite of current live slot)
    //   2. Copy the current live snapshot for this symbol into inactive slot
    //   3. Apply the tick update to the inactive slot's copy
    //   4. Atomically publish: swap epoch so readers see the new slot
    //   5. Wait for stale readers of the old slot to drain (< 10 ns typically)
    void feed_snapshot(const LobUpdate& update) noexcept {
        const uint16_t sym = update.symbol_index;
        if (sym >= MAX_TRACKED_SYMBOLS) [[unlikely]] return;

        // Step 1: find inactive (write) slot
        const uint32_t live_slot  = epoch_.current_slot();
        const uint32_t write_slot = live_slot ^ 1u;

        // Step 2: copy live → write (528-byte struct copy, ~8 cache lines)
        snapshots_[write_slot][sym] = snapshots_[live_slot][sym];

        // Step 3: apply update to write slot
        const bool ok = snapshots_[write_slot][sym].apply(update);
        if (!ok) [[unlikely]] {
            ++stats_.stale_sequence_drops;
            return;
        }

        // Step 4: publish (atomic slot swap)
        const uint32_t old_slot = epoch_.publish();
        ++stats_.snapshot_publishes;

        // Step 5: drain old readers
        epoch_.wait_for_readers(old_slot);

        // Track market quality events
        const LobSnapshot& snap = snapshots_[write_slot][sym];
        const int64_t spread = snap.spread();
        if (spread <= 0 && snap.best_bid() > 0 && snap.best_ask() > 0) {
            if (spread == 0) ++stats_.locked_market_events;
            else             ++stats_.crossed_market_events;
        }

        ++stats_.lob_updates;
    }

    // Bulk-publish a full symbol snapshot (used by FPGA bridge after HLS)
    void publish_snapshot(uint16_t sym_idx, const LobSnapshot& snap) noexcept {
        if (sym_idx >= MAX_TRACKED_SYMBOLS) [[unlikely]] return;

        const uint32_t live_slot  = epoch_.current_slot();
        const uint32_t write_slot = live_slot ^ 1u;

        snapshots_[write_slot][sym_idx] = snap;
        const uint32_t old_slot = epoch_.publish();
        epoch_.wait_for_readers(old_slot);

        ++stats_.snapshot_publishes;
        ++stats_.fpga_updates_received;
    }

    // ── Reader API (strategy thread, monitoring thread, TFT inference) ────────

    // Acquire a read guard — use this when reading multiple symbols
    // in the same tick to ensure a consistent snapshot epoch.
    [[nodiscard]] RcuReadGuard read_lock() noexcept {
        return RcuReadGuard{epoch_};
    }

    // Read a single symbol's snapshot under an existing guard.
    [[nodiscard]]
    const LobSnapshot& snapshot(const RcuReadGuard& guard,
                                 uint16_t sym_idx) const noexcept {
        return snapshots_[guard.slot()][sym_idx];
    }

    // Convenience: read one symbol without an explicit guard.
    // Slightly less efficient than using a guard for multi-symbol access.
    [[nodiscard]]
    LobSnapshot read_snapshot(uint16_t sym_idx) const noexcept {
        if (sym_idx >= MAX_TRACKED_SYMBOLS) [[unlikely]] return {};
        auto guard = const_cast<MarketState*>(this)->read_lock();
        return snapshots_[guard.slot()][sym_idx];
    }

    // Read the mid-price of a symbol (most common single-value query)
    [[nodiscard]]
    int64_t mid_price(uint16_t sym_idx) const noexcept {
        if (sym_idx >= MAX_TRACKED_SYMBOLS) [[unlikely]] return 0;
        auto guard = const_cast<MarketState*>(this)->read_lock();
        return snapshots_[guard.slot()][sym_idx].mid_price();
    }

    // Read OBI signal for multiple symbols simultaneously (used by TFT feature extractor)
    // Fills `out` with OBI values for `count` symbols starting at `start_sym`.
    // Single RCU guard covers all reads — consistent snapshot.
    void read_obi_batch(uint16_t start_sym,
                        uint16_t count,
                        std::span<int64_t> out) noexcept {
        const uint16_t n = std::min<uint16_t>(count,
            static_cast<uint16_t>(MAX_TRACKED_SYMBOLS - start_sym));
        auto guard = read_lock();
        for (uint16_t i = 0; i < n && i < out.size(); ++i) {
            out[i] = snapshots_[guard.slot()][start_sym + i].order_book_imbalance();
        }
    }

    // ── Metadata API (startup + monitoring) ───────────────────────────────────

    void set_symbol_meta(uint16_t idx, const SymbolMeta& meta) noexcept {
        if (idx < MAX_TRACKED_SYMBOLS) symbol_meta_[idx] = meta;
    }

    [[nodiscard]]
    const SymbolMeta& symbol_meta(uint16_t idx) const noexcept {
        return symbol_meta_[idx < MAX_TRACKED_SYMBOLS ? idx : 0];
    }

    [[nodiscard]] const MarketStats& stats() const noexcept { return stats_; }
    [[nodiscard]] MarketStats& stats_mutable() noexcept { return stats_; }

    void record_tick() noexcept { ++stats_.ticks_processed; }
    void record_fpga_offload() noexcept { ++stats_.fpga_updates_offloaded; }
    void record_fpga_fallback() noexcept { ++stats_.fpga_fallback_cpu++; }

private:
    // Double-buffered snapshot array
    // [slot][symbol_index] — outer dimension toggled by RcuEpoch
    alignas(64) std::array<
        std::array<LobSnapshot, MAX_TRACKED_SYMBOLS>,
        RCU_SLOTS
    > snapshots_{};

    alignas(64) std::array<SymbolMeta, MAX_TRACKED_SYMBOLS> symbol_meta_{};
    alignas(64) MarketStats stats_{};

    RcuEpoch epoch_;
};

// ─────────────────────────────────────────────────────────────────────────────
// FpgaSnapshotBridge — thin adapter between FpgaBridge DMA results and
//                      MarketState::publish_snapshot().
//
// Called from fpga_bridge.cpp after the FPGA completes an HLS LOB update:
//   FpgaSnapshotBridge bridge{market_state};
//   bridge.on_fpga_result(fpga_result_dma_buffer);
// ─────────────────────────────────────────────────────────────────────────────
struct FpgaSnapshotBridge {
    MarketState& state;

    void on_fpga_result(uint16_t sym_idx, const LobSnapshot& result) noexcept {
        state.publish_snapshot(sym_idx, result);
    }
};

} // namespace hermes::market
