// =============================================================================
// FILE: include/order_manager.hpp
// PROJECT: HERMES — Ultra-Low-Latency Quantitative Trading System
// PHASE: 2 — Order Management & Risk Engine
//
// PURPOSE:
//   Stateful Order Manager: accepts OrderRequest objects off the strategy
//   pipeline, encodes them into OUCH 4.x (NASDAQ) or FIX 4.4 (CME) wire
//   format, and hands encoded bytes to the NIC TX path. Tracks all in-flight
//   order state in a pre-allocated pool — zero dynamic allocation on hot path.
//
// DESIGN INVARIANTS:
//   1. ZERO heap allocation after startup. All order slots live in OrderPool.
//   2. Single-writer model: OMS thread is the only writer of OrderRecord state.
//      ACK processing runs on the same thread. No mutex required.
//   3. Encoders write into a caller-supplied WireBuffer (stack-allocated).
//      No internal temporary buffers; no hidden allocation.
//   4. client_order_id is a monotonically increasing uint64_t from an atomic
//      counter. Slot lookup is O(1): id & ORDER_POOL_MASK (branchless bitmask).
//
// WIRE FORMAT — OUCH 4.x (NASDAQ):
//   Enter Order:  'O' | token(14) | side(1) | qty(4) | symbol(8)  |
//                 price(4) | tif(1) | firm(4) | display(1) | capacity(1) |
//                 iso(1) | min_qty(4) | cross(1) | cust(1) | appendage(1)
//                 = 47 bytes
//   Cancel Order: 'X' | token(14) | qty(4)                        = 19 bytes
//   Replace:      'U' | orig_token(14) | new_token(14) | qty(4) | price(4)
//                                                                  = 37 bytes
//
// WIRE FORMAT — FIX 4.4 New Order Single (35=D):
//   Tags: 8,9,35,49,56,34,52  (header)
//         11,55,54,38,40,44,59 (NOS body)
//         10                   (checksum trailer)
//
// INTEGRATION POINT (Phase 3):
//   Replace the smoke-test TX stub in RouteOrder::operator() with:
//     wire_buf.reset();
//     oms_.process_order(req, wire_buf);
//     rte_eth_tx_burst(port, queue, &mbuf, 1);  // DPDK TX
// =============================================================================

#pragma once

#include "lob_types.hpp"
#include "spsc_ring_buffer.hpp"

#include <atomic>
#include <array>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <optional>
#include <span>
#include <string_view>

namespace hermes::order_management {

using namespace hermes::data_plane;

// ─────────────────────────────────────────────────────────────────────────────
// Configuration
// ─────────────────────────────────────────────────────────────────────────────

inline constexpr std::size_t ORDER_POOL_SIZE  = 4096;
inline constexpr std::size_t ORDER_POOL_MASK  = ORDER_POOL_SIZE - 1;
static_assert((ORDER_POOL_SIZE & ORDER_POOL_MASK) == 0,
    "ORDER_POOL_SIZE must be power of 2");

inline constexpr std::size_t MAX_WIRE_MSG_SIZE = 256; // FIX NOS worst-case ~220B

inline constexpr uint8_t OUCH_ENTER_ORDER   = 'O';
inline constexpr uint8_t OUCH_CANCEL_ORDER  = 'X';
inline constexpr uint8_t OUCH_REPLACE_ORDER = 'U';
inline constexpr char    FIX_SOH            = '\x01';

// ─────────────────────────────────────────────────────────────────────────────
// OrderState — one-way lifecycle (no backward transitions)
// ─────────────────────────────────────────────────────────────────────────────
enum class OrderState : uint8_t {
    EMPTY        = 0,  // Slot available for reuse
    PENDING_NEW  = 1,  // Sent to TX queue, awaiting exchange ACK
    LIVE         = 2,  // Exchange confirmed order is resting
    PENDING_CXLR = 3,  // Cancel/Replace in-flight
    CANCELLED    = 4,  // Exchange confirmed cancellation
    FILLED       = 5,  // Fully executed
    REJECTED     = 6,  // Exchange rejected (bad params, limit breach, etc.)
    EXPIRED      = 7,  // IOC/FOK expired without execution
};

// ─────────────────────────────────────────────────────────────────────────────
// OrderRecord — per-order state (64 bytes = one cache line)
// ─────────────────────────────────────────────────────────────────────────────
struct alignas(64) OrderRecord {
    uint64_t   client_order_id{0};     //  8 — monotonic internal ID
    uint64_t   exchange_order_id{0};   //  8 — assigned by exchange on ACK
    int64_t    price{0};               //  8 — fixed-point limit price
    int64_t    quantity{0};            //  8 — original quantity
    int64_t    filled_quantity{0};     //  8 — cumulative executed qty
    uint64_t   sent_ts_ns{0};          //  8 — steady_clock when sent to TX
    uint16_t   symbol_index{0};        //  2
    uint8_t    side{0};                //  1
    uint8_t    order_type{0};          //  1
    uint8_t    venue_id{0};            //  1
    uint8_t    urgency{0};             //  1
    OrderState state{OrderState::EMPTY}; // 1
    uint8_t    reserved[5]{};          //  5  → struct padded to 64 bytes

    [[nodiscard]] bool is_terminal() const noexcept {
        return state == OrderState::FILLED    ||
               state == OrderState::CANCELLED ||
               state == OrderState::REJECTED  ||
               state == OrderState::EXPIRED;
    }
    [[nodiscard]] int64_t leaves_qty() const noexcept {
        return quantity - filled_quantity;
    }
};
static_assert(sizeof(OrderRecord) == 64);

// ─────────────────────────────────────────────────────────────────────────────
// WireBuffer — fixed-size, stack-allocatable byte buffer for one wire message
// ─────────────────────────────────────────────────────────────────────────────
struct alignas(64) WireBuffer {
    std::array<uint8_t, MAX_WIRE_MSG_SIZE> data{};
    uint16_t len{0};

    [[nodiscard]] std::span<const uint8_t> view() const noexcept {
        return {data.data(), len};
    }
    void reset() noexcept { len = 0; }
};

// ─────────────────────────────────────────────────────────────────────────────
// OuchEncoder — stateless; all methods are static inline.
// ─────────────────────────────────────────────────────────────────────────────
class OuchEncoder {
public:
    [[nodiscard]]
    static bool encode_enter(const OrderRequest& req,
                             const OrderRecord&  rec,
                             WireBuffer&         out) noexcept {
        out.reset();
        constexpr uint16_t N = 47;
        static_assert(N <= MAX_WIRE_MSG_SIZE);
        uint8_t* p = out.data.data();

        p[0] = OUCH_ENTER_ORDER;
        token(p + 1,  rec.client_order_id);               // [1-14]  token
        p[15] = (req.side == uint8_t(Side::BID)) ? 'B' : 'S';
        be32(p + 16, uint32_t(req.quantity));             // [16-19] qty
        symbol(p + 20, req.symbol_index);                 // [20-27] symbol
        be32(p + 28, uint32_t(req.price));                // [28-31] price ($0.0001 units)
        p[32] = tif(OrderRequest::OrderType(req.order_type)); // [32] TIF
        p[33]='H'; p[34]='R'; p[35]='M'; p[36]='S';     // [33-36] MPID "HRMS"
        p[37] = 'Y'; // Display
        p[38] = 'P'; // Capacity: Principal
        p[39] = 'N'; // Not ISO-eligible
        be32(p + 40, 0u);                                 // [40-43] min qty = 0
        p[44] = 'N'; // No cross
        p[45] = 'N'; // Not retail
        p[46] = '0'; // No appendage

        out.len = N;
        return true;
    }

    [[nodiscard]]
    static bool encode_cancel(const OrderRecord& rec, WireBuffer& out) noexcept {
        out.reset();
        uint8_t* p = out.data.data();
        p[0] = OUCH_CANCEL_ORDER;
        token(p + 1, rec.client_order_id);
        be32(p + 15, 0xFFFF'FFFFu); // Cancel all remaining
        out.len = 19;
        return true;
    }

    [[nodiscard]]
    static bool encode_replace(const OrderRecord&  orig,
                                const OrderRequest& nr,
                                const OrderRecord&  new_rec,
                                WireBuffer&         out) noexcept {
        out.reset();
        uint8_t* p = out.data.data();
        p[0] = OUCH_REPLACE_ORDER;
        token(p + 1,  orig.client_order_id);     // [1-14]  original token
        token(p + 15, new_rec.client_order_id);  // [15-28] replacement token
        be32(p + 29, uint32_t(nr.quantity));      // [29-32] new qty
        be32(p + 33, uint32_t(nr.price));         // [33-36] new price
        out.len = 37;
        return true;
    }

private:
    static void be32(uint8_t* d, uint32_t v) noexcept {
        d[0]=uint8_t(v>>24); d[1]=uint8_t(v>>16); d[2]=uint8_t(v>>8); d[3]=uint8_t(v);
    }
    static void token(uint8_t* d, uint64_t id) noexcept {
        for (int i=0;i<14;++i) d[i]=' ';
        if (!id) { d[13]='0'; return; }
        for (int i=13; i>=0 && id; --i, id/=10) d[i]=uint8_t('0'+id%10);
    }
    static void symbol(uint8_t* d, uint16_t idx) noexcept {
        static constexpr char H[]="0123456789ABCDEF";
        for (int i=0;i<8;++i) d[i]=' ';
        d[4]=H[(idx>>12)&0xF]; d[5]=H[(idx>>8)&0xF];
        d[6]=H[(idx>>4)&0xF];  d[7]=H[idx&0xF];
    }
    static uint8_t tif(OrderRequest::OrderType t) noexcept {
        switch(t) {
            case OrderRequest::OrderType::IOC: return '3';
            case OrderRequest::OrderType::FOK: return '4';
            default:                           return '0';
        }
    }
};

// ─────────────────────────────────────────────────────────────────────────────
// FIXEncoder — stateless; generates FIX 4.4 New Order Single (35=D)
// ─────────────────────────────────────────────────────────────────────────────
class FIXEncoder {
public:
    [[nodiscard]]
    static bool encode_nos(const OrderRequest& req,
                           const OrderRecord&  rec,
                           std::string_view    sender,
                           std::string_view    target,
                           uint32_t            seqnum,
                           WireBuffer&         out) noexcept {
        out.reset();
        uint8_t* p   = out.data.data();
        uint8_t* end = p + MAX_WIRE_MSG_SIZE;

        // Append helpers — all lambdas capture p/end by reference
        auto put = [&](const void* s, std::size_t n) -> bool {
            if (p + n > end) return false;
            std::memcpy(p, s, n); p += n; return true;
        };
        auto put_sv  = [&](std::string_view sv) { return put(sv.data(), sv.size()); };
        auto put_soh = [&]() -> bool { if (p>=end) return false; *p++=uint8_t(FIX_SOH); return true; };

        char nb[24]; // number scratch
        auto put_uint = [&](uint64_t v) -> bool {
            int n = u2s(nb, v); return put(nb, std::size_t(n));
        };

        // TAG=VALUE\x01 helpers
        auto tv_str  = [&](int tag, std::string_view v) -> bool {
            if (!put_uint(uint64_t(tag))) return false;
            if (!put("=",1)) return false;
            if (!put_sv(v)) return false;
            return put_soh();
        };
        auto tv_uint = [&](int tag, uint64_t v) -> bool {
            if (!put_uint(uint64_t(tag))) return false;
            if (!put("=",1)) return false;
            if (!put_uint(v)) return false;
            return put_soh();
        };
        auto tv_char = [&](int tag, char c) -> bool {
            if (!put_uint(uint64_t(tag))) return false;
            char buf2[3]={'=',c,FIX_SOH};
            return put(buf2,3);
        };
        auto tv_i64 = [&](int tag, int64_t v) -> bool {
            if (!put_uint(uint64_t(tag))) return false;
            if (!put("=",1)) return false;
            if (v<0) { if (!put("-",1)) return false; v=-v; }
            if (!put_uint(uint64_t(v))) return false;
            return put_soh();
        };

        // ── Header ────────────────────────────────────────────────────────────
        if (!tv_str(8,  "FIX.4.4"))      return false;
        uint8_t* bl_pos = p;              // patch site for tag 9
        if (!put("9=000000\x01", 9))      return false;
        if (!tv_char(35, 'D'))            return false;
        if (!tv_str(49, sender))          return false;
        if (!tv_str(56, target))          return false;
        if (!tv_uint(34, seqnum))         return false;
        if (!tv_str(52, "20260101-00:00:00.000")) return false;

        uint8_t* body = p; // BodyLength measured from here

        // ── Body ──────────────────────────────────────────────────────────────
        if (!tv_uint(11, rec.client_order_id))               return false;
        if (!tv_uint(55, req.symbol_index))                  return false;
        if (!tv_char(54, (req.side==uint8_t(Side::BID))?'1':'2')) return false;
        if (!tv_uint(38, uint64_t(req.quantity)))            return false;
        {
            char ot = (req.order_type==uint8_t(OrderRequest::OrderType::MARKET))?'1':'2';
            if (!tv_char(40, ot)) return false;
        }
        if (!tv_i64(44, req.price))                          return false;
        {
            char tif_c = '0';
            switch (OrderRequest::OrderType(req.order_type)) {
                case OrderRequest::OrderType::IOC: tif_c='3'; break;
                case OrderRequest::OrderType::FOK: tif_c='4'; break;
                default: break;
            }
            if (!tv_char(59, tif_c)) return false;
        }

        // ── Patch BodyLength ──────────────────────────────────────────────────
        {
            char patch[9]; patch[0]='9'; patch[1]='=';
            int n = u2s(patch+2, uint64_t(p - body));
            while (n<6) { patch[2+n]=' '; ++n; }
            patch[8] = FIX_SOH;
            std::memcpy(bl_pos, patch, 9);
        }

        // ── Checksum (tag 10) ─────────────────────────────────────────────────
        {
            uint32_t cs = 0;
            for (const uint8_t* c=out.data.data(); c<p; ++c) cs += *c;
            cs %= 256;
            char ck[8];
            ck[0]='1'; ck[1]='0'; ck[2]='=';
            ck[3]=char('0'+cs/100); ck[4]=char('0'+(cs/10)%10); ck[5]=char('0'+cs%10);
            ck[6]=FIX_SOH;
            if (!put(ck,7)) return false;
        }

        out.len = uint16_t(p - out.data.data());
        return true;
    }

private:
    static int u2s(char* d, uint64_t v) noexcept {
        if (!v) { d[0]='0'; return 1; }
        char t[20]; int n=0;
        while (v) { t[n++]=char('0'+v%10); v/=10; }
        for (int i=0;i<n;++i) d[i]=t[n-1-i];
        return n;
    }
};

// ─────────────────────────────────────────────────────────────────────────────
// AckEvent — inbound exchange message (64 bytes)
// ─────────────────────────────────────────────────────────────────────────────
struct alignas(64) AckEvent {
    enum class AckType : uint8_t {
        ORDER_ACK     = 1,
        ORDER_REJECT  = 2,
        CANCEL_ACK    = 3,
        REPLACE_ACK   = 4,
        FILL          = 5,
        CANCEL_REJECT = 6,
    };
    uint64_t client_order_id{0};   //  8
    uint64_t exchange_order_id{0}; //  8
    int64_t  exec_price{0};        //  8
    int64_t  exec_quantity{0};     //  8
    uint64_t exchange_ts_ns{0};    //  8
    uint8_t  ack_type{0};          //  1
    uint8_t  reject_reason{0};     //  1
    uint8_t  reserved[22]{};       // 22 → total 64
};
static_assert(sizeof(AckEvent) == 64);

using AckRing = SpscRingBuffer<AckEvent, 4096>;

// ─────────────────────────────────────────────────────────────────────────────
// OrderPool — pre-allocated slab (zero allocation)
// ─────────────────────────────────────────────────────────────────────────────
class alignas(64) OrderPool {
public:
    OrderPool() noexcept { for (auto& s : slots_) s = OrderRecord{}; }
    OrderPool(const OrderPool&)            = delete;
    OrderPool& operator=(const OrderPool&) = delete;

    [[nodiscard]]
    OrderRecord* allocate() noexcept {
        const uint64_t id   = next_id_.fetch_add(1, std::memory_order_relaxed);
        OrderRecord*   slot = &slots_[id & ORDER_POOL_MASK];
        if (slot->state != OrderState::EMPTY && !slot->is_terminal()) return nullptr;
        *slot = OrderRecord{};
        slot->client_order_id = id;
        slot->state = OrderState::PENDING_NEW;
        return slot;
    }

    [[nodiscard]] OrderRecord* find(uint64_t id) noexcept {
        auto* s = &slots_[id & ORDER_POOL_MASK];
        return (s->client_order_id == id) ? s : nullptr;
    }
    [[nodiscard]] const OrderRecord* find(uint64_t id) const noexcept {
        const auto* s = &slots_[id & ORDER_POOL_MASK];
        return (s->client_order_id == id) ? s : nullptr;
    }
    void release(uint64_t id) noexcept {
        if (auto* s = find(id)) s->state = OrderState::EMPTY;
    }
    [[nodiscard]] std::size_t count_by_state(OrderState t) const noexcept {
        std::size_t n=0;
        for (const auto& s : slots_) if (s.state==t) ++n;
        return n;
    }

private:
    alignas(64) std::array<OrderRecord, ORDER_POOL_SIZE> slots_{};
    alignas(64) std::atomic<uint64_t> next_id_{1}; // 0 = unset sentinel
};

// ─────────────────────────────────────────────────────────────────────────────
// OrderManager — Phase 2 OMS component (single-threaded, zero-alloc)
// ─────────────────────────────────────────────────────────────────────────────
class OrderManager {
public:
    enum class Protocol : uint8_t { OUCH = 0, FIX = 1 };

    struct Stats {
        uint64_t orders_sent{0};
        uint64_t orders_acked{0};
        uint64_t orders_rejected{0};
        uint64_t orders_cancelled{0};
        uint64_t orders_filled{0};
        uint64_t partial_fills{0};
        uint64_t pool_exhausted{0};
        uint64_t encode_failures{0};
        uint64_t acks_processed{0};
    };

    explicit OrderManager(Protocol         proto  = Protocol::OUCH,
                          std::string_view sender = "HERMES",
                          std::string_view target = "NASDAQ") noexcept
        : protocol_(proto), sender_(sender), target_(target) {}

    OrderManager(const OrderManager&)            = delete;
    OrderManager& operator=(const OrderManager&) = delete;

    /// Encode and "send" one order. Fills wire_out; caller hands bytes to DPDK TX.
    [[nodiscard]]
    bool process_order(const OrderRequest& req, WireBuffer& wire_out) noexcept {
        OrderRecord* rec = pool_.allocate();
        if (!rec) { ++stats_.pool_exhausted; return false; }

        rec->price        = req.price;
        rec->quantity     = req.quantity;
        rec->symbol_index = req.symbol_index;
        rec->side         = req.side;
        rec->order_type   = req.order_type;
        rec->venue_id     = req.venue_id;
        rec->urgency      = req.urgency;
        rec->sent_ts_ns   = uint64_t(
            std::chrono::steady_clock::now().time_since_epoch().count());

        bool ok = (protocol_ == Protocol::OUCH)
            ? OuchEncoder::encode_enter(req, *rec, wire_out)
            : FIXEncoder::encode_nos(req, *rec, sender_, target_, ++fix_seq_, wire_out);

        if (!ok) { rec->state = OrderState::EMPTY; ++stats_.encode_failures; return false; }
        ++stats_.orders_sent;
        return true;
    }

    /// Apply one exchange acknowledgement to the order pool.
    void process_ack(const AckEvent& ack) noexcept {
        ++stats_.acks_processed;
        OrderRecord* rec = pool_.find(ack.client_order_id);
        if (!rec) return;

        switch (AckEvent::AckType(ack.ack_type)) {
            case AckEvent::AckType::ORDER_ACK:
                rec->exchange_order_id = ack.exchange_order_id;
                rec->state = OrderState::LIVE;
                ++stats_.orders_acked;
                break;
            case AckEvent::AckType::ORDER_REJECT:
                rec->state = OrderState::REJECTED;
                ++stats_.orders_rejected;
                pool_.release(ack.client_order_id);
                break;
            case AckEvent::AckType::CANCEL_ACK:
                rec->state = OrderState::CANCELLED;
                ++stats_.orders_cancelled;
                pool_.release(ack.client_order_id);
                break;
            case AckEvent::AckType::REPLACE_ACK:
                rec->exchange_order_id = ack.exchange_order_id;
                rec->state = OrderState::LIVE;
                ++stats_.orders_acked;
                break;
            case AckEvent::AckType::FILL:
                rec->filled_quantity += ack.exec_quantity;
                if (rec->filled_quantity >= rec->quantity) {
                    rec->state = OrderState::FILLED;
                    ++stats_.orders_filled;
                    pool_.release(ack.client_order_id);
                } else {
                    ++stats_.partial_fills;
                }
                break;
            case AckEvent::AckType::CANCEL_REJECT:
                break; // order still live
            default: break;
        }
    }

    [[nodiscard]] const Stats&     stats() const noexcept { return stats_; }
    [[nodiscard]] const OrderPool& pool()  const noexcept { return pool_; }
    [[nodiscard]] std::size_t live_order_count() const noexcept {
        return pool_.count_by_state(OrderState::LIVE)
             + pool_.count_by_state(OrderState::PENDING_NEW)
             + pool_.count_by_state(OrderState::PENDING_CXLR);
    }

private:
    Protocol          protocol_;
    std::string_view  sender_;
    std::string_view  target_;
    uint32_t          fix_seq_{0};
    OrderPool         pool_{};
    Stats             stats_{};
};

/// SPSC ring from strategy pipeline to OrderManager.
using OmsRing = SpscRingBuffer<OrderRequest, 1024>;

} // namespace hermes::order_management
