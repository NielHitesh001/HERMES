// =============================================================================
// FILE: include/risk_engine.hpp
// PROJECT: HERMES — Ultra-Low-Latency Quantitative Trading System
// PHASE: 2 — Order Management & Risk Engine
//
// PURPOSE:
//   Real-time pre-trade risk enforcement. Called synchronously inside the
//   std::execution pipeline — AFTER RunStrategy, BEFORE RouteOrder — via the
//   PreTradeRisk callable adapter defined at the bottom of this file.
//
//   Pipeline insertion (in execution_pipeline.hpp):
//     | then(PreTradeRisk{state.risk, live_order_count_ref})
//
//   If check_pre_trade() returns non-NONE the optional<OrderRequest> collapses
//   to nullopt and RouteOrder is skipped for that tick.
//
// CHECKS (all O(1), no allocation):
//   1. Zero-qty / zero-price sanity
//   2. Per-order quantity limit
//   3. Per-order notional limit  (overflow-safe via __int128)
//   4. Max open order count
//   5. Daily aggregate notional limit
//   6. Per-symbol position limit
//   7. Duplicate order window (same symbol+side+price within N ns)
//   8. Fat-finger price deviation from LOB mid-price (extended overload)
//
// DESIGN INVARIANTS:
//   1. Zero allocation on the hot path; all state in pre-allocated arrays.
//   2. Single-writer: strategy thread only. No mutex, no atomic counters
//      on the critical path.
//   3. Position is speculatively decremented on send (order-send model).
//      Phase 3 adds reconciliation against fills.
// =============================================================================

#pragma once

#include "lob_types.hpp"

#include <array>
#include <cstdint>
#include <optional>

namespace hermes::risk {

using namespace hermes::data_plane;

// ─────────────────────────────────────────────────────────────────────────────
// RejectionReason
// ─────────────────────────────────────────────────────────────────────────────
enum class RejectionReason : uint8_t {
    NONE               = 0,
    ORDER_NOTIONAL     = 1,
    ORDER_QTY          = 2,
    DAILY_NOTIONAL     = 3,
    OPEN_ORDER_COUNT   = 4,
    FAT_FINGER_PRICE   = 5,
    DUPLICATE_ORDER    = 6,
    POSITION_LIMIT     = 7,
    ZERO_PRICE         = 8,
    ZERO_QUANTITY      = 9,
};

[[nodiscard]]
constexpr const char* rejection_reason_str(RejectionReason r) noexcept {
    switch (r) {
        case RejectionReason::NONE:             return "NONE";
        case RejectionReason::ORDER_NOTIONAL:   return "ORDER_NOTIONAL";
        case RejectionReason::ORDER_QTY:        return "ORDER_QTY";
        case RejectionReason::DAILY_NOTIONAL:   return "DAILY_NOTIONAL";
        case RejectionReason::OPEN_ORDER_COUNT: return "OPEN_ORDER_COUNT";
        case RejectionReason::FAT_FINGER_PRICE: return "FAT_FINGER_PRICE";
        case RejectionReason::DUPLICATE_ORDER:  return "DUPLICATE_ORDER";
        case RejectionReason::POSITION_LIMIT:   return "POSITION_LIMIT";
        case RejectionReason::ZERO_PRICE:       return "ZERO_PRICE";
        case RejectionReason::ZERO_QUANTITY:    return "ZERO_QUANTITY";
        default:                                return "UNKNOWN";
    }
}

// ─────────────────────────────────────────────────────────────────────────────
// RiskLimits — read-only after startup; loaded from config.
// ─────────────────────────────────────────────────────────────────────────────
struct alignas(64) RiskLimits {
    // Per-order
    int64_t  per_order_notional_limit{ 10'000'000'000LL }; // $1M in fp (×10000)
    int64_t  per_order_qty_limit{ 100'000LL };

    // Daily aggregate
    int64_t  daily_notional_limit{ 1'000'000'000'000LL }; // $100M in fp

    // Open orders
    uint32_t max_open_orders{ 512 };

    // Fat-finger: max deviation from mid in basis points
    uint32_t max_price_deviation_bps{ 200 };

    // Duplicate detection window
    uint64_t duplicate_window_ns{ 100'000ULL }; // 100 µs

    // Per-symbol net position (absolute shares)
    int64_t  position_limit_per_symbol{ 500'000LL };

    uint8_t  reserved[8]{};
};

// ─────────────────────────────────────────────────────────────────────────────
// Per-symbol state
// ─────────────────────────────────────────────────────────────────────────────
inline constexpr std::size_t MAX_RISK_SYMBOLS = 1024;

struct alignas(16) SymbolPosition {
    int64_t net_qty{0};        // speculative net position
    int64_t daily_notional{0}; // cumulative today
};
static_assert(sizeof(SymbolPosition) == 16);

struct alignas(32) DuplicateEntry {
    int64_t  price{0};      //  8
    int64_t  qty{0};        //  8
    uint64_t seen_ns{0};    //  8
    uint8_t  side{0};       //  1
    uint8_t  pad[7]{};      //  7 → 32
};
static_assert(sizeof(DuplicateEntry) == 32);

// ─────────────────────────────────────────────────────────────────────────────
// RiskStats — monitoring counters
// ─────────────────────────────────────────────────────────────────────────────
struct alignas(64) RiskStats {
    uint64_t checks_passed{0};
    uint64_t checks_rejected{0};
    uint64_t rejected_notional{0};
    uint64_t rejected_qty{0};
    uint64_t rejected_daily_notional{0};
    uint64_t rejected_open_orders{0};
    uint64_t rejected_fat_finger{0};
    uint64_t rejected_duplicate{0};
    uint64_t rejected_position{0};
    uint64_t rejected_zero_price{0};
    uint64_t rejected_zero_qty{0};
};

// ─────────────────────────────────────────────────────────────────────────────
// RiskEngine
// ─────────────────────────────────────────────────────────────────────────────
class RiskEngine {
public:
    explicit RiskEngine(const RiskLimits& lim = {}) noexcept : limits_(lim) {
        positions_.fill(SymbolPosition{});
        dup_.fill(DuplicateEntry{});
    }
    RiskEngine(const RiskEngine&)            = delete;
    RiskEngine& operator=(const RiskEngine&) = delete;

    // ── Primary check (no fat-finger; use when fair_value unavailable) ────────
    [[nodiscard]]
    RejectionReason check_pre_trade(const OrderRequest& req,
                                    uint32_t            live_orders,
                                    uint64_t            now_ns = 0) noexcept {
        // 1. Zero-value sanity
        if (req.quantity <= 0)
            return rej(RejectionReason::ZERO_QUANTITY);
        if (req.price <= 0 &&
            req.order_type != uint8_t(OrderRequest::OrderType::MARKET))
            return rej(RejectionReason::ZERO_PRICE);

        // 2. Per-order quantity
        if (req.quantity > limits_.per_order_qty_limit)
            return rej(RejectionReason::ORDER_QTY);

        // 3. Per-order notional (overflow-safe)
        if (req.price > 0 && req.quantity > 0 &&
            req.price > limits_.per_order_notional_limit / req.quantity)
            return rej(RejectionReason::ORDER_NOTIONAL);

        // 4. Open order count
        if (live_orders >= limits_.max_open_orders)
            return rej(RejectionReason::OPEN_ORDER_COUNT);

        if (req.symbol_index < MAX_RISK_SYMBOLS) {
            SymbolPosition& pos = positions_[req.symbol_index];

            // 5. Daily notional
            int64_t delta = 0;
            if (req.price > 0 && req.quantity > 0) {
                __extension__ __int128 prod =
                    static_cast<__int128>(req.price) * req.quantity;
                if (prod > static_cast<__int128>(INT64_MAX))
                    return rej(RejectionReason::ORDER_NOTIONAL);
                delta = static_cast<int64_t>(prod);
            }
            if (daily_notional_ + delta > limits_.daily_notional_limit)
                return rej(RejectionReason::DAILY_NOTIONAL);

            // 6. Position limit
            const int64_t signed_qty =
                (req.side == uint8_t(Side::BID)) ? req.quantity : -req.quantity;
            const int64_t new_net = pos.net_qty + signed_qty;
            const int64_t abs_net = (new_net >= 0) ? new_net : -new_net;
            if (abs_net > limits_.position_limit_per_symbol)
                return rej(RejectionReason::POSITION_LIMIT);

            // 7. Duplicate detection
            if (now_ns > 0) {
                DuplicateEntry& d = dup_[req.symbol_index];
                if (d.price == req.price &&
                    d.qty   == req.quantity &&
                    d.side  == req.side &&
                    (now_ns - d.seen_ns) < limits_.duplicate_window_ns)
                    return rej(RejectionReason::DUPLICATE_ORDER);
                d.price   = req.price;
                d.qty     = req.quantity;
                d.side    = req.side;
                d.seen_ns = now_ns;
            }

            // Commit (all checks passed)
            daily_notional_    += delta;
            pos.net_qty        += signed_qty;
            pos.daily_notional += delta;
        }

        ++stats_.checks_passed;
        return RejectionReason::NONE;
    }

    // ── Extended check with fat-finger (requires LOB mid-price) ──────────────
    [[nodiscard]]
    RejectionReason check_pre_trade(const OrderRequest& req,
                                    uint32_t            live_orders,
                                    uint64_t            now_ns,
                                    int64_t             fair_value_fp) noexcept {
        RejectionReason base = check_pre_trade(req, live_orders, now_ns);
        if (base != RejectionReason::NONE) return base;

        if (fair_value_fp > 0 && req.price > 0 &&
            req.order_type != uint8_t(OrderRequest::OrderType::MARKET)) {
            const int64_t diff     = req.price - fair_value_fp;
            const int64_t abs_diff = (diff >= 0) ? diff : -diff;
            const int64_t dev_bps  = (abs_diff * 10'000LL) / fair_value_fp;
            if (dev_bps > int64_t(limits_.max_price_deviation_bps)) {
                --stats_.checks_passed; // undo base-pass increment
                return rej(RejectionReason::FAT_FINGER_PRICE);
            }
        }
        return RejectionReason::NONE;
    }

    // ── EOD / session reset ───────────────────────────────────────────────────
    void reset_daily_counters() noexcept {
        daily_notional_ = 0;
        for (auto& p : positions_) p.daily_notional = 0;
    }

    // ── Accessors ─────────────────────────────────────────────────────────────
    [[nodiscard]] const RiskStats&  stats()          const noexcept { return stats_; }
    [[nodiscard]] const RiskLimits& limits()         const noexcept { return limits_; }
    [[nodiscard]] int64_t           daily_notional() const noexcept { return daily_notional_; }
    [[nodiscard]] int64_t net_position(uint16_t sym) const noexcept {
        return (sym < MAX_RISK_SYMBOLS) ? positions_[sym].net_qty : 0;
    }

    /// Call only when strategy thread is paused (not thread-safe).
    void set_limits(const RiskLimits& lim) noexcept { limits_ = lim; }

private:
    RejectionReason rej(RejectionReason r) noexcept {
        ++stats_.checks_rejected;
        switch (r) {
            case RejectionReason::ORDER_NOTIONAL:   ++stats_.rejected_notional;       break;
            case RejectionReason::ORDER_QTY:        ++stats_.rejected_qty;            break;
            case RejectionReason::DAILY_NOTIONAL:   ++stats_.rejected_daily_notional; break;
            case RejectionReason::OPEN_ORDER_COUNT: ++stats_.rejected_open_orders;    break;
            case RejectionReason::FAT_FINGER_PRICE: ++stats_.rejected_fat_finger;     break;
            case RejectionReason::DUPLICATE_ORDER:  ++stats_.rejected_duplicate;      break;
            case RejectionReason::POSITION_LIMIT:   ++stats_.rejected_position;       break;
            case RejectionReason::ZERO_PRICE:       ++stats_.rejected_zero_price;     break;
            case RejectionReason::ZERO_QUANTITY:    ++stats_.rejected_zero_qty;       break;
            default: break;
        }
        return r;
    }

    RiskLimits limits_;
    int64_t    daily_notional_{0};

    alignas(64) std::array<SymbolPosition, MAX_RISK_SYMBOLS> positions_{};
    alignas(64) std::array<DuplicateEntry, MAX_RISK_SYMBOLS> dup_{};
    alignas(64) RiskStats stats_{};
};

// ─────────────────────────────────────────────────────────────────────────────
// PreTradeRisk — std::execution then()-compatible callable adapter
//
// Usage in execution_pipeline.hpp:
//   uint32_t live_cnt = 0; // updated by OrderManager each tick
//   auto pipeline =
//     stdexec::just(tick)
//     | then(NormalizeTick{...})
//     | then(ApplyLobUpdate{...})
//     | then(RunStrategy{...})
//     | then(PreTradeRisk{state.risk, &live_cnt})   // ← Phase 2 insertion
//     | then(RouteOrder{...});
// ─────────────────────────────────────────────────────────────────────────────
struct PreTradeRisk {
    RiskEngine&       engine;
    const uint32_t*   live_order_count; // non-owning ptr; updated by OrderManager

    [[nodiscard]]
    std::optional<OrderRequest>
    operator()(std::optional<OrderRequest> req) const noexcept {
        if (!req) return std::nullopt;
        const uint32_t live = live_order_count ? *live_order_count : 0u;
        const auto reason = engine.check_pre_trade(*req, live);
        return (reason == RejectionReason::NONE) ? req : std::nullopt;
    }
};

} // namespace hermes::risk
