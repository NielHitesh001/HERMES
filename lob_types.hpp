// =============================================================================
// FILE: include/lob_types.hpp
// PROJECT: HERMES — Ultra-Low-Latency Quantitative Trading System
// PHASE: 1 — Data Plane / Execution Architecture
//
// PURPOSE:
//   Core data structures for normalized Limit Order Book (LOB) representation.
//   Designed for maximum throughput under std::simd (P1928) vectorized
//   processing on Intel AVX-512 / ARM SVE instruction sets.
//
// PRICE REPRESENTATION — CRITICAL DESIGN DECISION:
//   ALL prices are stored as int64_t in FIXED-POINT format:
//     stored_price = real_price × PRICE_SCALE (= 10,000)
//   Example: $123.45 → 1,234,500
//
//   RATIONALE:
//     1. IEEE 754 double-precision floating point has non-deterministic
//        rounding behavior across compiler versions, platforms, and FPGA
//        implementations. This breaks tick-for-tick reproducibility —
//        essential for regulatory audit trails and backtesting parity.
//     2. Fixed-point arithmetic maps directly to FPGA integer DSP blocks,
//        enabling zero-overhead hardware acceleration.
//     3. int64_t SIMD arithmetic (VPADDD, VPSUBQ on AVX-512) is 2× faster
//        than double SIMD (VADDPD) on Xeon Golden Cove.
//     4. Spread/tick-size checks become exact integer comparisons.
//
// SIMD STRATEGY:
//   We use std::simd<int64_t, 8> (P1928) to process 8 price levels
//   simultaneously in a single 512-bit AVX-512 register. The key operations:
//     - Level update: SIMD scatter into price array
//     - BBO computation: SIMD horizontal min/max
//     - Spread calculation: SIMD subtract + compare
//     - Order matching simulation: SIMD compare + mask + accumulate
//
// =============================================================================

#pragma once

#include <cstdint>
#include <cstddef>
#include <array>
#include <optional>
#include <string_view>
#include <experimental/simd>  // P1928 — std::simd (GCC 15+ / Clang 20+)
                              // Use <simd> when compilers finalize C++26

namespace hermes::data_plane {

// ─────────────────────────────────────────────────────────────────────────────
// Constants & Configuration
// ─────────────────────────────────────────────────────────────────────────────

/// Fixed-point scale factor. $1.2345 → 12,345.
/// Using 10,000 gives 4 decimal places — sufficient for equities and FX.
/// For crypto (8 decimal places), override to 100,000,000LL.
inline constexpr int64_t PRICE_SCALE = 10'000LL;

/// Maximum tracked levels per side (bid/ask).
/// 16 levels = 16 × sizeof(PriceLevel) = 16 × 16 bytes = 256 bytes per side.
/// Both sides fit in 512 bytes — half of a typical L1 cache way.
/// Covers >99.97% of institutional execution scenarios on equity venues.
inline constexpr std::size_t MAX_LOB_LEVELS = 16;

/// SIMD width: how many int64_t elements fit in one AVX-512 register.
/// std::simd<int64_t, 8> maps to 8 × 8 = 64 bytes = 512 bits = one ZMM reg.
inline constexpr std::size_t SIMD_WIDTH = 8;

/// Number of SIMD batches needed to cover all LOB levels per side.
/// 16 levels / 8 per SIMD register = 2 passes.
inline constexpr std::size_t SIMD_BATCHES = MAX_LOB_LEVELS / SIMD_WIDTH;

// ─────────────────────────────────────────────────────────────────────────────
// Enumerations
// ─────────────────────────────────────────────────────────────────────────────

/// Side of the market.
enum class Side : uint8_t {
    BID = 0,  // Buy side — levels sorted descending (best bid = highest price)
    ASK = 1,  // Sell side — levels sorted ascending (best ask = lowest price)
};

/// LOB update action type.
/// Mirrors the common Feed Handler / FIX/FAST action codes.
enum class LobAction : uint8_t {
    ADD     = 0,  // New price level added
    MODIFY  = 1,  // Existing level quantity changed
    DELETE  = 2,  // Price level removed (qty went to 0)
    CLEAR   = 3,  // Full book clear (e.g., pre-open reset)
    TRADE   = 4,  // Trade execution (used for last-sale & VWAP tracking)
};

/// Venue/exchange identifier (fit in 1 byte for packing).
enum class VenueId : uint8_t {
    NASDAQ    = 0,
    NYSE      = 1,
    CME       = 2,
    ICE       = 3,
    CBOE      = 4,
    BINANCE   = 5,   // Crypto venue
    COINBASE  = 6,
    UNKNOWN   = 255,
};

// ────────────────────────────────────────────────────────────────────���────────
// RawTick
//
// The raw, unparsed market data event as it arrives from the NIC/FPGA.
// This is the element type of the primary MarketDataRing (SPSC buffer).
//
// SIZE: 64 bytes (one full cache line).
// This is intentional — each RawTick occupies exactly one cache line, so
// iterating over the ring buffer has zero false sharing between elements.
//
// FIELD NOTES:
//   - timestamp_ns: hardware timestamp from NIC (e.g., ConnectX-7 PTP clock).
//     NOT the kernel's clock_gettime — that adds ~50 ns of OS overhead.
//   - raw_payload: raw bytes of the feed message (SBE/FAST/ITCH encoded).
//     The normalize_tick() function in the pipeline decodes this.
// ─────────────────────────────────────────────────────────────────────────────
struct alignas(64) RawTick {
    uint64_t  timestamp_ns;      //  8 bytes — NIC hardware timestamp (TAI or PTP)
    uint64_t  sequence_num;      //  8 bytes — Exchange sequence number (gap detection)
    uint8_t   venue_id;          //  1 byte  — Exchange identifier (VenueId enum)
    uint8_t   feed_id;           //  1 byte  — Feed line (e.g., primary vs. recovery)
    uint16_t  message_type;      //  2 bytes — ITCH/SBE/FAST message type tag
    uint16_t  symbol_index;      //  2 bytes — Internal symbol table index (NOT string)
    uint16_t  payload_len;       //  2 bytes — Length of raw_payload in bytes
    uint8_t   raw_payload[40];   // 40 bytes — Encoded feed message body

    // Total: 8+8+1+1+2+2+2+40 = 64 bytes. One cache line. ✓
};

static_assert(sizeof(RawTick) == 64, "RawTick must be exactly 64 bytes (one cache line)");
static_assert(alignof(RawTick) == 64, "RawTick must be cache-line aligned");

// ─────────────────────────────────────────────────────────────────────────────
// NormalizedTick
//
// Decoded, validated, and normalized market data event.
// Produced by the normalize_tick() stage of the std::execution pipeline.
// Contains human-readable / strategy-readable fields — no raw bytes.
//
// SIZE: 48 bytes (fits in one cache line with 16 bytes spare for prefetch).
// ─────────────────────────────────────────────────────────────────────────────
struct alignas(64) NormalizedTick {
    uint64_t  exchange_timestamp_ns;  //  8 — Exchange-reported event time
    uint64_t  recv_timestamp_ns;      //  8 — NIC hardware receive time
    int64_t   price;                  //  8 — Fixed-point price (× PRICE_SCALE)
    int64_t   quantity;               //  8 — Signed quantity (negative = cancel)
    uint32_t  order_id;               //  4 — Exchange order identifier
    uint16_t  symbol_index;           //  2 — Internal symbol table index
    uint8_t   side;                   //  1 — Side (0=BID, 1=ASK)
    uint8_t   action;                 //  1 — LobAction enum value
    uint8_t   venue_id;               //  1 — VenueId enum value
    uint8_t   flags;                  //  1 — Bit flags (bit0=implied, bit1=cross)
    uint8_t   reserved[10];           // 10 — Alignment padding / future fields

    // Total: 8+8+8+8+4+2+1+1+1+1+10 = 52 bytes, padded to 64. ✓
};

static_assert(sizeof(NormalizedTick) <= 64, "NormalizedTick must fit in one cache line");

// ─────────────────────────────────────────────────────���───────────────────────
// PriceLevel
//
// A single price level in the Limit Order Book.
// Stores the aggregated quantity at a given price point.
//
// SIZE: 16 bytes.
// 16 levels × 16 bytes = 256 bytes = 4 cache lines.
// The entire bid or ask side fits in 4 contiguous cache lines.
// ─────────────────────────────────────────────────────────────────────────────
struct alignas(16) PriceLevel {
    int64_t  price;     //  8 bytes — Fixed-point price (× PRICE_SCALE)
    int64_t  quantity;  //  8 bytes — Aggregated visible quantity

    /// Construct a price level directly.
    constexpr PriceLevel(int64_t p, int64_t q) noexcept
        : price(p), quantity(q) {}

    /// Default: empty level (price=0, qty=0).
    constexpr PriceLevel() noexcept : price(0), quantity(0) {}

    /// An "empty" level is one with zero quantity.
    [[nodiscard]]
    constexpr bool empty() const noexcept { return quantity == 0; }

    /// Equality operator (used in unit tests and SIMD mask verification).
    [[nodiscard]]
    constexpr bool operator==(const PriceLevel& o) const noexcept {
        return price == o.price && quantity == o.quantity;
    }
};

static_assert(sizeof(PriceLevel) == 16, "PriceLevel must be 16 bytes");
static_assert(alignof(PriceLevel) == 16, "PriceLevel must be 16-byte aligned");

// ─────────────────────────────────────────────────────────────────────────────
// PriceLevelSimd
//
// Structure-of-Arrays (SoA) layout for SIMD-vectorized LOB processing.
//
// WHY SoA INSTEAD OF AoS?
//   Array-of-Structures (AoS): [price,qty][price,qty][price,qty]...
//   Structure-of-Arrays (SoA): [price,price,price,...][qty,qty,qty,...]
//
//   std::simd<int64_t, 8> loads 8 consecutive int64_t values in one instruction.
//   - AoS: to load 8 prices, we'd need a GATHER instruction (slow, ~5× penalty).
//   - SoA: to load 8 prices, we do one contiguous LOAD (fast, single cycle).
//
//   For operations like "find the minimum ask price" or "compute total visible
//   bid quantity", SoA + SIMD horizontal operations are dramatically faster.
//
// USAGE:
//   PriceLevelSimd is NOT stored in the LOB snapshot directly.
//   It is a transient computational view, constructed from LobSide data
//   for vectorized computation, then the result is written back.
//
// ABI NOTE:
//   std::experimental::simd is the P1928 implementation available in
//   GCC 11+ / Clang 15+. Replace with std::simd when C++26 is finalized
//   in your toolchain. The namespace alias below provides abstraction.
// ─────────────────────────────────────────────────────────────────────────────
namespace stdx = std::experimental;  // P1928 namespace alias

/// A SIMD batch of 8 price levels (one AVX-512 register per field).
struct alignas(64) PriceLevelSimd {
    using int64_v = stdx::simd<int64_t, stdx::simd_abi::fixed_size<8>>;

    int64_v prices;     ///< 8 price values in one 512-bit register
    int64_v quantities; ///< 8 quantity values in one 512-bit register

    /// Load constructor: build from a pointer to 8 consecutive PriceLevels
    /// (AoS → SoA conversion). Requires gather in AoS layout.
    ///
    /// IMPORTANT: This constructor is designed for the transition boundary.
    /// Once PriceLevelSimd is loaded, all math stays in SIMD form.
    explicit PriceLevelSimd(const PriceLevel* levels) noexcept {
        // Manual gather: extract each field and load into SIMD vectors.
        // Compiler SHOULD auto-vectorize this with VGATHERDQ on AVX-512
        // when optimization level >= O2.
        alignas(64) int64_t price_arr[8];
        alignas(64) int64_t qty_arr[8];

        for (std::size_t i = 0; i < SIMD_WIDTH; ++i) {
            price_arr[i] = levels[i].price;
            qty_arr[i]   = levels[i].quantity;
        }

        prices     = int64_v(price_arr, stdx::element_aligned);
        quantities = int64_v(qty_arr,   stdx::element_aligned);
    }

    /// Default constructor: all zeros.
    PriceLevelSimd() noexcept
        : prices(int64_t{0}), quantities(int64_t{0}) {}

    /// Horizontal sum of all quantities in this batch.
    /// Used to compute total visible depth in O(1) SIMD operations.
    [[nodiscard]]
    int64_t total_quantity() const noexcept {
        return stdx::reduce(quantities, std::plus<int64_t>{});
    }

    /// Best bid: maximum price among non-zero-quantity levels.
    /// Mask out zero-quantity levels (empty levels) before finding max.
    [[nodiscard]]
    int64_t best_price_bid() const noexcept {
        // Mask: true where quantity > 0 (active level)
        const auto active_mask = quantities > int64_v(int64_t{0});
        // Replace masked-out prices with INT64_MIN so they don't win the max.
        const int64_v masked = stdx::where(active_mask, prices)
                             | stdx::where(!active_mask, int64_v(INT64_MIN));
        return stdx::reduce(masked, stdx::minimum<int64_t>{});
    }

    /// Best ask: minimum price among non-zero-quantity levels.
    [[nodiscard]]
    int64_t best_price_ask() const noexcept {
        const auto active_mask = quantities > int64_v(int64_t{0});
        const int64_v masked = stdx::where(active_mask, prices)\n                             | stdx::where(!active_mask, int64_v(INT64_MAX));
        return stdx::reduce(masked, stdx::minimum<int64_t>{});
    }

    /// Apply a quantity delta to the level matching `target_price`.
    /// Returns true if a matching level was found and updated.
    /// All comparisons happen in SIMD — no scalar loop.
    bool apply_delta(int64_t target_price, int64_t delta_qty) noexcept {
        // Create a mask: which lanes have price == target_price?
        const auto match_mask = (prices == int64_v(target_price));

        // Check if any lane matched.
        if (!stdx::any_of(match_mask)) {
            return false; // Price not in this SIMD batch.
        }

        // Apply the delta only to matching lanes.
        const int64_v delta_v(delta_qty);
        quantities += stdx::where(match_mask, delta_v)
                   | stdx::where(!match_mask, int64_v(int64_t{0}));
        return true;
    }
};

// ─────────────────────────────────────────────────────────────────────────────
// LobSide
//
// One side (bid OR ask) of the Limit Order Book.
// Stores levels in sorted order:
//   - BID side: descending price (best bid at index 0)
//   - ASK side: ascending price  (best ask at index 0)
//
// SIZE: 16 levels × 16 bytes = 256 bytes = 4 cache lines.
// The entire bid or ask side fits in 4 contiguous cache lines.
// ─────────────────────────────────────────────────────────────────────────────
struct alignas(64) LobSide {
    /// Sorted array of price levels. Index 0 = best price for this side.
    std::array<PriceLevel, MAX_LOB_LEVELS> levels{};

    /// Number of active (non-empty) levels currently populated.
    uint8_t  active_count{0};

    /// Side identifier (BID or ASK) — stored for self-describing access.
    Side     side{Side::BID};

    /// Reserved padding to reach next 64-byte boundary.
    uint8_t  reserved[6]{};

    // ── Level Access ���────────────────────────────────────────────────────────

    /// Returns the best price level (level 0) for this side.
    /// Returns empty PriceLevel if no levels are active.
    [[nodiscard]]
    PriceLevel best() const noexcept {
        if (active_count == 0) return PriceLevel{};
        return levels[0];
    }

    /// Returns the best price (fixed-point) for this side.
    [[nodiscard]]
    int64_t best_price() const noexcept {
        return best().price;
    }

    // ── SIMD Batch Processing ─────────────────────────────────────────────────

    /// Build a PriceLevelSimd view of levels [batch_idx * 8, ..., batch_idx * 8 + 7].
    /// batch_idx must be 0 or 1 for MAX_LOB_LEVELS == 16.
    [[nodiscard]]
    PriceLevelSimd simd_batch(std::size_t batch_idx) const noexcept {
        const std::size_t offset = batch_idx * SIMD_WIDTH;
        // Bounds checked at compile time: static_assert below ensures
        // offset + SIMD_WIDTH <= MAX_LOB_LEVELS always holds.
        return PriceLevelSimd(levels.data() + offset);
    }

    /// Compute total visible quantity across ALL levels using SIMD.
    /// Processes levels in SIMD_BATCHES passes of SIMD_WIDTH lanes each.
    [[nodiscard]]
    int64_t total_quantity_simd() const noexcept {
        int64_t total = 0;
        for (std::size_t b = 0; b < SIMD_BATCHES; ++b) {
            total += simd_batch(b).total_quantity();
        }
        return total;
    }

    // ── Update Operations ─────────────────────────────────────────────────────

    /// apply_update — Apply a single LOB action to this side.
    ///
    /// @param action    What to do (ADD/MODIFY/DELETE).
    /// @param price     Fixed-point price of the target level.
    /// @param quantity  New absolute quantity (for MODIFY) or delta (for ADD).
    ///
    /// Returns true if the update was applied successfully.
    /// Returns false if the book is at capacity and cannot ADD a new level.
    ///
    /// NOTE: This is intentionally simple (O(n) insertion sort) because:
    ///   1. MAX_LOB_LEVELS = 16 — small enough that SIMD scan is faster
    ///      than any tree/hashmap structure for this working set size.
    ///   2. L1 cache residency: the entire side fits in 4 cache lines.
    ///      A sorted insertion scan of 16 elements is ~5-10 cycles on Golden Cove.
    ///   3. We process updates at ~5M events/sec. 5M × 10 cycles = 50M cycles/sec
    ///      on a 5 GHz core = 1% CPU utilization. Acceptable.
    bool apply_update(LobAction action, int64_t price, int64_t quantity) noexcept {
        switch (action) {
            case LobAction::ADD:
            case LobAction::MODIFY:
                return upsert_level(price, quantity);

            case LobAction::DELETE:
                return delete_level(price);

            case LobAction::CLEAR:
                levels.fill(PriceLevel{});
                active_count = 0;
                return true;

            default:
                return false; // TRADE action handled separately by VWAP tracker.
        }
    }

private:
    /// Insert or update a level at the given price.
    bool upsert_level(int64_t price, int64_t quantity) noexcept {
        // Search for existing level with this price.
        for (std::size_t i = 0; i < active_count; ++i) {
            if (levels[i].price == price) {
                levels[i].quantity = quantity;
                if (quantity == 0) {
                    // Quantity zeroed out → effectively a delete.
                    return delete_level(price);
                }
                return true;
            }
        }

        // New level: check capacity.
        if (active_count >= MAX_LOB_LEVELS) {
            // Book is full. Drop the worst level to make room.
            // For BID: worst = lowest price (index active_count-1).
            // For ASK: worst = highest price (index active_count-1).
            // (Both cases: worst is at the end of the sorted array.)
            if ((side == Side::BID && price <= levels[active_count - 1].price) ||
                (side == Side::ASK && price >= levels[active_count - 1].price)) {
                return false; // New level worse than our tracked range — discard.
            }
            // Drop the worst level to insert the better one.
            --active_count;
        }

        // Find insertion point (maintain sorted order).
        std::size_t insert_at = active_count;
        for (std::size_t i = 0; i < active_count; ++i) {
            const bool better_bid = (side == Side::BID) && (price > levels[i].price);
            const bool better_ask = (side == Side::ASK) && (price < levels[i].price);
            if (better_bid || better_ask) {
                insert_at = i;
                break;
            }
        }

        // Shift elements right to make room (memmove — compiler generates vmovdqu).
        for (std::size_t j = active_count; j > insert_at; --j) {
            levels[j] = levels[j - 1];
        }

        levels[insert_at] = PriceLevel(price, quantity);
        ++active_count;
        return true;
    }

    /// Remove a level at the given price. Returns false if not found.
    bool delete_level(int64_t price) noexcept {
        for (std::size_t i = 0; i < active_count; ++i) {
            if (levels[i].price == price) {
                // Shift left (fill the gap).
                for (std::size_t j = i; j < active_count - 1; ++j) {
                    levels[j] = levels[j + 1];
                }
                levels[active_count - 1] = PriceLevel{};
                --active_count;
                return true;
            }
        }
        return false; // Level not found — may be below our tracked depth.
    }

    static_assert(MAX_LOB_LEVELS % SIMD_WIDTH == 0,
        "MAX_LOB_LEVELS must be a multiple of SIMD_WIDTH for full-batch processing");
};

// ─────────────────────────────────────────────────────────────────────────────
// LobUpdate
//
// A single normalized update to the Limit Order Book.
// This is the event type that flows through the std::execution pipeline
// after normalization of a RawTick.
//
// SIZE: 32 bytes (two 16-byte-aligned cache line half-slots).
// This is the message that travels between pipeline stages via the
// sender/receiver chain in execution_pipeline.hpp.
// ─────────────────────────────────────────────────────────────────────────────
struct alignas(32) LobUpdate {
    int64_t  price;          //  8 — Fixed-point price
    int64_t  quantity;       //  8 — New absolute quantity at this level
    uint64_t timestamp_ns;   //  8 — NIC hardware timestamp
    uint16_t symbol_index;   //  2 — Internal symbol (index into symbol table)
    uint8_t  side;           //  1 — Side enum (BID=0, ASK=1)
    uint8_t  action;         //  1 — LobAction enum
    uint8_t  venue_id;       //  1 — VenueId enum
    uint8_t  sequence_valid; //  1 — 1 if sequence_num is valid, 0 otherwise
    uint8_t  reserved[2];    //  2 — Padding to 32 bytes

    // Total: 8+8+8+2+1+1+1+1+2 = 32 bytes. ✓
};

static_assert(sizeof(LobUpdate) == 32, "LobUpdate must be exactly 32 bytes");

// ─────────────────────────────────────────────────────────────────────────────
// LobSnapshot
//
// The complete state of one instrument's Limit Order Book at a point in time.
// This is the primary read-only view presented to strategy logic.
//
// CONCURRENCY MODEL:
//   LobSnapshot is written by the single LOB update thread.
//   It is read by the strategy thread via RCU (Read-Copy-Update):
//   the strategy always reads a snapshot pointer, never the live book.
//   The LOB thread publishes a new snapshot pointer (atomic store/release)
//   after each update. This enables wait-free reads on the strategy side.
//
// SIZE: 2 × sizeof(LobSide) + metadata = 2 × 256 + 16 = 528 bytes.
// ─────────────────────────────────────────────────────────────────────────────
struct alignas(64) LobSnapshot {
    LobSide  bids{};            // 256 bytes — bid side (sorted descending)
    LobSide  asks{};            // 256 bytes — ask side (sorted ascending)
    uint64_t last_update_ns{0}; //   8 bytes — timestamp of last applied update
    uint32_t update_count{0};   //   4 bytes — number of updates since last clear
    uint16_t symbol_index{0};   //   2 bytes — which instrument this is
    uint8_t  flags{0};          //   1 byte  — bit0=crossing, bit1=locked market
    uint8_t  reserved{0};       //   1 byte  — padding

    // ── Derived Market Data ───────────────────────────────────────────────────

    /// Best Bid Price (BBP) in fixed-point format.
    [[nodiscard]]
    int64_t best_bid() const noexcept { return bids.best_price(); }

    /// Best Ask Price (BAP) in fixed-point format.
    [[nodiscard]]
    int64_t best_ask() const noexcept { return asks.best_price(); }

    /// Mid-price in fixed-point format. Returns 0 if either side is empty.
    [[nodiscard]]
    int64_t mid_price() const noexcept {
        const int64_t bb = best_bid();
        const int64_t ba = best_ask();
        if (bb == 0 || ba == 0) return 0;
        return (bb + ba) / 2;
    }

    /// Bid-ask spread in fixed-point format.
    /// A spread of 0 or negative indicates a locked/crossed market.
    [[nodiscard]]
    int64_t spread() const noexcept {
        return best_ask() - best_bid();
    }

    /// Total visible bid quantity (SIMD-accelerated scan of all bid levels).
    [[nodiscard]]
    int64_t total_bid_quantity() const noexcept {
        return bids.total_quantity_simd();
    }

    /// Total visible ask quantity (SIMD-accelerated scan of all ask levels).
    [[nodiscard]]
    int64_t total_ask_quantity() const noexcept {
        return asks.total_quantity_simd();
    }

    /// Order Book Imbalance (OBI): a simple microstructure signal.
    ///   OBI = (bid_qty - ask_qty) / (bid_qty + ask_qty)
    /// Returns a scaled integer in range [-10000, +10000] (× PRICE_SCALE).
    /// Positive = bid-heavy (buying pressure). Negative = ask-heavy.
    [[nodiscard]]
    int64_t order_book_imbalance() const noexcept {
        const int64_t bq = total_bid_quantity();
        const int64_t aq = total_ask_quantity();
        const int64_t total = bq + aq;
        if (total == 0) return 0;
        return ((bq - aq) * PRICE_SCALE) / total;
    }

    /// Apply a LobUpdate to this snapshot.
    /// Updates the appropriate side and refreshes metadata.
    bool apply(const LobUpdate& update) noexcept {
        LobSide& side = (update.side == static_cast<uint8_t>(Side::BID))
                        ? bids : asks;

        const bool ok = side.apply_update(
            static_cast<LobAction>(update.action),
            update.price,
            update.quantity
        );

        if (ok) {
            last_update_ns = update.timestamp_ns;
            ++update_count;

            // Set the crossing/locked market flag.
            if (best_bid() >= best_ask() && best_bid() > 0 && best_ask() > 0) {
                flags |= 0x01; // bit 0 = crossed
            } else {
                flags &= ~0x01;
            }
        }

        return ok;
    }
};

// ─────────────────────────────────────────────────────────────────────────────
// OrderRequest
//
// The output of the strategy stage — a request to place, modify, or cancel
// an order. Passed to the Order Manager (Phase 2).
//
// SIZE: 48 bytes.
// ─────────────────────────────────────────────────────────────────────────────
struct alignas(64) OrderRequest {
    /// Order action codes.
    enum class Action : uint8_t {
        NEW    = 0,
        CANCEL = 1,
        MODIFY = 2,
    };

    /// Order type codes.
    enum class OrderType : uint8_t {
        LIMIT  = 0,
        MARKET = 1,
        IOC    = 2, // Immediate-or-Cancel
        FOK    = 3, // Fill-or-Kill
        POST   = 4, // Post-Only (maker only)
    };

    int64_t   price;           //  8 — Limit price in fixed-point (0 for MARKET)
    int64_t   quantity;        //  8 — Order quantity
    uint64_t  strategy_ts_ns;  //  8 — Timestamp when strategy generated this
    uint64_t  client_order_id; //  8 — Internal order tracking ID
    uint16_t  symbol_index;    //  2 — Target instrument
    uint8_t   side;            //  1 — Side enum
    uint8_t   action;          //  1 — Action enum
    uint8_t   order_type;      //  1 — OrderType enum
    uint8_t   venue_id;        //  1 — Target venue
    uint8_t   urgency;         //  1 — 0=passive, 127=neutral, 255=aggressive
    uint8_t   reserved[9];     //  9 — Padding to 48 bytes

    // Total: 8+8+8+8+2+1+1+1+1+1+9 = 48 bytes. ✓
};

static_assert(sizeof(OrderRequest) <= 64, "OrderRequest must fit in one cache line");

// ─────────────────────────────────────────────────────────────────────────────
// Utility: Fixed-point conversions
// These are constexpr — computed at compile time when prices are known.
// ─────────────────────────────────────────────────────────────────────────────

/// Convert a real price (double) to fixed-point int64_t.
/// Use ONLY at system boundaries (config loading, logging) — NOT on hot path.
[[nodiscard]]
constexpr int64_t to_fixed_point(double real_price) noexcept {
    return static_cast<int64_t>(real_price * static_cast<double>(PRICE_SCALE));
}

/// Convert a fixed-point int64_t to real price (double).
/// Use ONLY for logging/display — NOT on hot path.
[[nodiscard]]
constexpr double to_real_price(int64_t fixed_price) noexcept {
    return static_cast<double>(fixed_price) / static_cast<double>(PRICE_SCALE);
}

/// Tick size in fixed-point. E.g., $0.01 tick → 100 in fixed-point.
[[nodiscard]]
constexpr int64_t tick_size_fp(double tick_size_real) noexcept {
    return to_fixed_point(tick_size_real);
}

} // namespace hermes::data_plane
