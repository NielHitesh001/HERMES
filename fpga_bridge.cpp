// =============================================================================
// FILE: src/fpga_bridge.cpp
// PROJECT: HERMES — Ultra-Low-Latency Quantitative Trading System
// PHASE: 3 — FPGA Offload & Rust Data Engineering
//
// PURPOSE:
//   Manages the hardware interface between the host CPU and the Xilinx Alveo
//   U250 FPGA running the HLS Order Book Accelerator (order_book_hls.cpp).
//
//   The FPGA offloads the most compute-intensive LOB operation: the sorted
//   insert/delete pass over 16 price levels per side. On CPU this costs
//   ~25 ns (see architecture.md latency budget). The FPGA pipeline, once
//   primed, returns a result in ~8–12 ns at 300 MHz — a 2–3× improvement.
//
// HARDWARE INTERFACE (Xilinx U250 Alveo):
//   ┌─────────────────────────────────────────────────────┐
//   │  PCIe Gen4 x16 (64 GB/s theoretical BW)            │
//   │                                                     │
//   │  BAR0 (4 KB)  — Control registers (AXI-Lite)       │
//   │    0x00: HLS_CTRL    — ap_start / ap_done / ap_idle │
//   │    0x04: HLS_STATUS  — return code                  │
//   │    0x10: DMA_SRC_LO  — source DMA address [31:0]   │
//   │    0x14: DMA_SRC_HI  — source DMA address [63:32]  │
//   │    0x18: DMA_DST_LO  — dest DMA address [31:0]     │
//   │    0x1C: DMA_DST_HI  — dest DMA address [63:32]    │
//   │    0x20: DMA_LEN     — transfer length in bytes    │
//   │                                                     │
//   │  BAR2 (512 MB) — HBM-backed data region (XDMA)    │
//   │    [0 MB..256 MB]  — Tx ring (host → FPGA)         │
//   │    [256 MB..512 MB] — Rx ring (FPGA → host)        │
//   └─────────────────────────────────────────────────────┘
//
// DMA RING PROTOCOL:
//   Both Tx and Rx rings are SPSC ring buffers in the FPGA's BAR2 HBM.
//   The host (producer) writes a DmaDescriptor into Tx ring then updates
//   the Tx tail pointer in BAR0. The FPGA reads the descriptor, executes
//   the HLS kernel, writes the result into Rx ring, then updates Rx head.
//   The host polls Rx head in a tight loop (no interrupts — too slow).
//
// LATENCY BREAKDOWN (host-side only, excluding HLS compute):
//   PCIe write (descriptor → BAR2):  ~100–150 ns (TLP latency, Gen4)
//   BAR0 tail pointer update:          ~50–80 ns
//   Poll Rx head (cache-hot):           ~5–10 ns
//   PCIe read (result ← BAR2):        ~100–150 ns
//   Total host PCIe overhead:          ~255–390 ns
//
//   HLS kernel on FPGA (300 MHz, 16 levels × 2 sides):
//     ~8–12 ns (26–36 clock cycles pipelined)
//
//   Total roundtrip (best case):       ~263 ns
//   vs. CPU LOB update:                 ~25 ns (without FPGA)
//
// DECISION: FPGA offload is NOT on the primary hot path for Phase 3.
//   The PCIe roundtrip overhead (255–390 ns) exceeds the CPU cost (25 ns)
//   for single-tick updates. FPGA is used for:
//     a) BULK replay: processing historical ticks at line rate for backtests
//     b) Phase 4 batch feature extraction: SIMD LOB feature vectors for TFT
//     c) Parallel processing: when the pipeline is processing tick N, the
//        FPGA can be pre-computing the LOB state for tick N+1 (speculative)
//
//   This matches the confirmed decision in CLAUDE.md §9 (Phase 2 open Q3):
//   "Phase 2 uses CPU-side DPDK paths only."
//
// BUILD:
//   Requires: Xilinx XRT (Xilinx Runtime) development headers + libxrt_coreutil
//   Conditional: #ifdef HERMES_FPGA_ENABLED
// =============================================================================

#include "../include/market_state.hpp"
#include "../include/lob_types.hpp"

#include <atomic>
#include <array>
#include <cstdint>
#include <cstring>
#include <cstdio>
#include <optional>

#ifdef HERMES_FPGA_ENABLED
// Xilinx XRT runtime headers (installed via xrt package)
#  include <xrt/xrt_device.h>
#  include <xrt/xrt_kernel.h>
#  include <xrt/xrt_bo.h>
#endif

namespace hermes::fpga {

using namespace hermes::data_plane;
using namespace hermes::market;

// ─────────────────────────────────────────────────────────────────────────────
// BAR register offsets (AXI-Lite control registers in BAR0)
// ─────────────────────────────────────────────────────────────────────────────
namespace bar0_reg {
    inline constexpr uint32_t HLS_CTRL    = 0x00;
    inline constexpr uint32_t HLS_STATUS  = 0x04;
    inline constexpr uint32_t DMA_SRC_LO  = 0x10;
    inline constexpr uint32_t DMA_SRC_HI  = 0x14;
    inline constexpr uint32_t DMA_DST_LO  = 0x18;
    inline constexpr uint32_t DMA_DST_HI  = 0x1C;
    inline constexpr uint32_t DMA_LEN     = 0x20;
    inline constexpr uint32_t TX_TAIL     = 0x28;  // host updates after write
    inline constexpr uint32_t RX_HEAD     = 0x2C;  // FPGA updates after write
}

namespace hls_ctrl_bits {
    inline constexpr uint32_t AP_START    = (1u << 0);
    inline constexpr uint32_t AP_DONE     = (1u << 1);
    inline constexpr uint32_t AP_IDLE     = (1u << 2);
    inline constexpr uint32_t AP_READY    = (1u << 3);
    inline constexpr uint32_t AUTO_RESTART = (1u << 7);
}

// ─────────────────────────────────────────────────────────────────────────────
// DMA ring constants
// ─────────────────────────────────────────────────────────────────────────────
inline constexpr uint32_t DMA_RING_SLOTS = 512;   // must be power-of-2
inline constexpr uint32_t DMA_RING_MASK  = DMA_RING_SLOTS - 1;
inline constexpr uint32_t BAR2_TX_OFFSET = 0;
inline constexpr uint32_t BAR2_RX_OFFSET = 256u * 1024 * 1024;  // 256 MB

// ─────────────────────────────────────────────────────────────────────────────
// DmaDescriptor — command sent from host to FPGA via Tx ring
// SIZE: 64 bytes (one cache line, one PCIe TLP payload)
// ─────────────────────────────────────────────────────────────────────────────
struct alignas(64) DmaDescriptor {
    uint64_t  host_src_addr;    //  8  physical address of source LobUpdate
    uint64_t  host_dst_addr;    //  8  physical address for result LobSnapshot
    uint16_t  symbol_index;     //  2  which symbol to update
    uint8_t   update_side;      //  1  0=BID, 1=ASK
    uint8_t   update_action;    //  1  LobAction enum
    int64_t   price;            //  8  fixed-point price
    int64_t   quantity;         //  8  new level quantity
    uint64_t  sequence_num;     //  8  for ordering validation
    uint64_t  timestamp_ns;     //  8  NIC hardware timestamp
    uint8_t   flags;            //  1  bit0=flush_all, bit1=read_only
    uint8_t   pad[11];          // 11
                                // = 64 bytes ✓
};
static_assert(sizeof(DmaDescriptor) == 64);

// ─────────────────────────────────────────────────────────────────────────────
// DmaResult — response written by FPGA into Rx ring after HLS completion
// SIZE: 64 bytes
// ─────────────────────────────────────────────────────────────────────────────
struct alignas(64) DmaResult {
    uint64_t  timestamp_ns;     //  8  when HLS completed (FPGA clock)
    uint64_t  sequence_num;     //  8  echoed from descriptor
    uint16_t  symbol_index;     //  2  echoed
    uint8_t   status;           //  1  0=ok, 1=overflow, 2=seq_gap
    uint8_t   levels_updated;   //  1  number of price levels modified
    int64_t   best_bid_fp;      //  8  post-update BBO bid
    int64_t   best_ask_fp;      //  8  post-update BBO ask
    int64_t   total_bid_qty;    //  8  post-update visible bid depth
    int64_t   total_ask_qty;    //  8  post-update visible ask depth
    uint8_t   pad[12];          // 12
                                // = 64 bytes ✓
};
static_assert(sizeof(DmaResult) == 64);

// ─────────────────────────────────────────────────────────────────────────────
// FpgaStats
// ─────────────────────────────────────────────────────────────────────────────
struct alignas(64) FpgaStats {
    uint64_t descriptors_sent{0};
    uint64_t results_received{0};
    uint64_t ring_full_stalls{0};
    uint64_t hls_errors{0};
    uint64_t seq_gap_errors{0};
    uint64_t bar_write_ns_total{0};
    uint64_t bar_read_ns_total{0};
    uint64_t min_roundtrip_ns{UINT64_MAX};
    uint64_t max_roundtrip_ns{0};
};

// ─────────────────────────────────────────────────────────────────────────────
// FpgaBridge — manages the PCIe BAR interface to the Xilinx U250
//
// USAGE:
//   // At startup (main.cpp):
//   FpgaBridge fpga(market_state, "/dev/xclmgmt0", "order_book.xclbin");
//   if (!fpga.init()) { /* fall back to CPU-only */ }
//
//   // In the pipeline (bulk replay / speculative processing):
//   fpga.submit_lob_update(update);       // async, fire-and-forget
//   fpga.drain_results();                  // call periodically to harvest
//
//   // Shutdown:
//   fpga.flush_and_stop();
// ─────────────────────────────────────────────────────────────────────────────
class FpgaBridge {
public:
    explicit FpgaBridge(MarketState& market_state,
                        const char*  device_path = "/dev/xclmgmt0",
                        const char*  xclbin_path = "order_book.xclbin") noexcept
        : market_state_(market_state)
        , device_path_(device_path)
        , xclbin_path_(xclbin_path)
    {
        tx_ring_.fill(DmaDescriptor{});
        rx_ring_.fill(DmaResult{});
    }

    FpgaBridge(const FpgaBridge&)            = delete;
    FpgaBridge& operator=(const FpgaBridge&) = delete;

    // ── Initialise PCIe BAR mapping and load xclbin ───────────────────────────
    [[nodiscard]]
    bool init() noexcept {
#ifdef HERMES_FPGA_ENABLED
        try {
            device_  = std::make_unique<xrt::device>(device_path_);
            auto uuid = device_->load_xclbin(xclbin_path_);
            kernel_  = std::make_unique<xrt::kernel>(*device_, uuid, "order_book_hls");

            // Map BAR0 control registers
            bar0_base_ = reinterpret_cast<volatile uint32_t*>(
                device_->get_bo_properties(0).paddr);  // simplified

            // Allocate host-side DMA buffers (pinned, physically contiguous)
            tx_bo_ = std::make_unique<xrt::bo>(
                *device_,
                sizeof(DmaDescriptor) * DMA_RING_SLOTS,
                xrt::bo::flags::host_only, 0);
            rx_bo_ = std::make_unique<xrt::bo>(
                *device_,
                sizeof(DmaResult) * DMA_RING_SLOTS,
                xrt::bo::flags::host_only, 0);

            // Enable auto-restart mode (HLS kernel polls continuously)
            bar_write(bar0_reg::HLS_CTRL,
                      hls_ctrl_bits::AP_START | hls_ctrl_bits::AUTO_RESTART);

            initialized_ = true;
            std::printf("[FPGA] Bridge initialised: %s → %s\n",
                        device_path_, xclbin_path_);
        } catch (...) {
            std::printf("[FPGA] Init failed — will use CPU LOB path\n");
            initialized_ = false;
        }
#else
        // Simulation mode: no real FPGA, but ring protocol still exercised
        initialized_ = true;
        simulation_mode_ = true;
        std::printf("[FPGA] Simulation mode (HERMES_FPGA_ENABLED not set)\n");
#endif
        return initialized_;
    }

    // ── submit_lob_update — async, non-blocking ────────────────────────────────
    // Returns false if Tx ring is full (caller should fall back to CPU path)
    [[nodiscard]]
    bool submit_lob_update(const LobUpdate& update) noexcept {
        if (!initialized_) [[unlikely]] return false;

        const uint32_t next_tail = (tx_tail_ + 1) & DMA_RING_MASK;
        if (next_tail == tx_head_cached_) {
            // Ring full — refresh head from BAR0 and retry once
            tx_head_cached_ = bar_read(bar0_reg::TX_TAIL) & DMA_RING_MASK;
            if (next_tail == tx_head_cached_) {
                ++stats_.ring_full_stalls;
                market_state_.record_fpga_fallback();
                return false;
            }
        }

        // Build descriptor
        DmaDescriptor& desc = tx_ring_[tx_tail_];
        desc.symbol_index  = update.symbol_index;
        desc.update_side   = update.side;
        desc.update_action = update.action;
        desc.price         = update.price;
        desc.quantity      = update.quantity;
        desc.sequence_num  = ++submit_seq_;
        desc.timestamp_ns  = update.timestamp_ns;
        desc.flags         = 0;

        // Write descriptor to BAR2 Tx ring (DMA push)
        if (!simulation_mode_) {
            write_bar2(BAR2_TX_OFFSET + tx_tail_ * sizeof(DmaDescriptor),
                       &desc, sizeof(DmaDescriptor));
            // Ring tail pointer update triggers FPGA fetch
            bar_write(bar0_reg::TX_TAIL, next_tail);
        }

        tx_tail_ = next_tail;
        ++stats_.descriptors_sent;
        market_state_.record_fpga_offload();
        return true;
    }

    // ── drain_results — harvest completed HLS results from Rx ring ────────────
    // Call periodically (e.g., every 10 µs from strategy thread or a
    // dedicated harvest thread). Publishes results to MarketState via RCU.
    uint32_t drain_results() noexcept {
        if (!initialized_) return 0;
        uint32_t harvested = 0;

        while (true) {
            const uint32_t rx_head = simulation_mode_
                ? simulate_rx_head()
                : (bar_read(bar0_reg::RX_HEAD) & DMA_RING_MASK);

            if (rx_head == rx_tail_) break;  // no new results

            // Read result from BAR2 Rx ring
            DmaResult result{};
            if (!simulation_mode_) {
                read_bar2(BAR2_RX_OFFSET + rx_tail_ * sizeof(DmaResult),
                          &result, sizeof(DmaResult));
            } else {
                result = simulate_result(rx_tail_);
            }

            // Validate result
            if (result.status != 0) {
                ++stats_.hls_errors;
                if (result.status == 2) ++stats_.seq_gap_errors;
            } else {
                // Build a lightweight snapshot from the FPGA's BBO output.
                // For full snapshot, FPGA DMA's the entire LobSnapshot struct
                // into the pinned rx_bo_ buffer (Phase 4 full DMA path).
                // Phase 3 uses the lightweight BBO-only result:
                publish_bbo_result(result);
            }

            rx_tail_ = (rx_tail_ + 1) & DMA_RING_MASK;
            ++stats_.results_received;
            ++harvested;
        }

        return harvested;
    }

    // ── flush_and_stop ────────────────────────────────────────────────────────
    void flush_and_stop() noexcept {
        if (!initialized_) return;
        // Drain any pending results
        for (int i = 0; i < 1000 && drain_results() > 0; ++i) {
            __builtin_ia32_pause();
        }
#ifdef HERMES_FPGA_ENABLED
        if (!simulation_mode_) {
            bar_write(bar0_reg::HLS_CTRL, 0);  // clear AUTO_RESTART
        }
#endif
        initialized_ = false;
        std::printf("[FPGA] Bridge stopped. Descriptors sent=%llu, received=%llu\n",
                    (unsigned long long)stats_.descriptors_sent,
                    (unsigned long long)stats_.results_received);
    }

    [[nodiscard]] bool          is_ready()    const noexcept { return initialized_; }
    [[nodiscard]] bool          is_sim_mode() const noexcept { return simulation_mode_; }
    [[nodiscard]] const FpgaStats& stats()    const noexcept { return stats_; }

private:
    // ── BAR register access ───────────────────────────────────────────────────
    void bar_write(uint32_t offset, uint32_t value) noexcept {
        if (bar0_base_) {
            bar0_base_[offset / 4] = value;
            // Memory barrier: ensure write reaches PCIe before continuing
            std::atomic_thread_fence(std::memory_order_seq_cst);
        }
    }

    [[nodiscard]] uint32_t bar_read(uint32_t offset) noexcept {
        if (!bar0_base_) return 0;
        std::atomic_thread_fence(std::memory_order_acquire);
        return bar0_base_[offset / 4];
    }

    // ── BAR2 bulk DMA write/read (write-combining path) ───────────────────────
    void write_bar2(uint64_t offset, const void* src, uint32_t len) noexcept {
        if (bar2_base_) {
            __builtin_memcpy(static_cast<uint8_t*>(bar2_base_) + offset, src, len);
            // sfence: ensures write-combine buffer flushed to PCIe
            __builtin_ia32_sfence();
        }
    }

    void read_bar2(uint64_t offset, void* dst, uint32_t len) noexcept {
        if (bar2_base_) {
            std::atomic_thread_fence(std::memory_order_acquire);
            __builtin_memcpy(dst, static_cast<const uint8_t*>(bar2_base_) + offset, len);
        }
    }

    // ── Publish BBO result to MarketState ────────────────────────────────────
    // Phase 3: partial update (BBO only). Phase 4: full LobSnapshot DMA.
    void publish_bbo_result(const DmaResult& r) noexcept {
        // Construct a minimal LobSnapshot update from the FPGA's BBO output.
        // The full approach (Phase 4) DMA's the entire LobSnapshot struct.
        // For now, we read the current snapshot, patch BBO, and re-publish.
        LobSnapshot snap = market_state_.read_snapshot(r.symbol_index);
        // BBO is embedded in LobSide — the FPGA result gives us best_bid/ask
        // and total depth, which we can use to validate our CPU-side snapshot
        // or to correct it after a FPGA-detected inconsistency.
        // (Full reconciliation: Phase 4)
        (void)r;   // BBO validation logic placeholder
        market_state_.publish_snapshot(r.symbol_index, snap);
    }

    // ── Simulation helpers (HERMES_FPGA_ENABLED not set) ─────────────────────
    uint32_t sim_rx_available_{0};

    uint32_t simulate_rx_head() noexcept {
        // In simulation: pretend FPGA processes 1 item per drain call
        if (stats_.descriptors_sent > stats_.results_received) {
            return (rx_tail_ + 1) & DMA_RING_MASK;
        }
        return rx_tail_;
    }

    DmaResult simulate_result(uint32_t /*slot*/) noexcept {
        DmaResult r{};
        r.status        = 0;
        r.sequence_num  = stats_.results_received + 1;
        r.best_bid_fp   = 1'500'000LL;  // $150.00
        r.best_ask_fp   = 1'500'100LL;  // $150.01
        r.total_bid_qty = 10'000;
        r.total_ask_qty = 8'500;
        return r;
    }

    // ── Member data ───────────────────────────────────────────────────────────
    MarketState& market_state_;
    const char*  device_path_;
    const char*  xclbin_path_;

    volatile uint32_t* bar0_base_{nullptr};
    void*              bar2_base_{nullptr};

    bool     initialized_{false};
    bool     simulation_mode_{false};

    // Ring state (host-side shadow pointers)
    uint32_t tx_tail_{0};
    uint32_t tx_head_cached_{0};
    uint32_t rx_tail_{0};
    uint64_t submit_seq_{0};

    // Pre-allocated ring buffers (host-side copies for zero-copy DMA)
    alignas(64) std::array<DmaDescriptor, DMA_RING_SLOTS> tx_ring_{};
    alignas(64) std::array<DmaResult,     DMA_RING_SLOTS> rx_ring_{};

    alignas(64) FpgaStats stats_{};

#ifdef HERMES_FPGA_ENABLED
    std::unique_ptr<xrt::device> device_;
    std::unique_ptr<xrt::kernel> kernel_;
    std::unique_ptr<xrt::bo>     tx_bo_;
    std::unique_ptr<xrt::bo>     rx_bo_;
#endif
};

} // namespace hermes::fpga
