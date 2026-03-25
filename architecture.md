# HERMES — Data Plane Architecture (Phase 1)

## Overview

Phase 1 implements the **Data Plane**: the path from photons hitting the NIC
to an order request being queued for the OMS. Every nanosecond spent here
compounds directly into P&L at tick-to-trade speeds.

---

## Latency Budget (Target: < 500 ns tick-to-order, P99)

```
NIC Hardware Timestamp (T=0)
    │
    │  [NIC RX → DPDK Ring]          ~  20 ns   (kernel-bypass PMD)
    │
    │  [DPDK Ring → SPSC Ring]       ~  15 ns   (single cache-line copy)
    │
    │  [SPSC Ring → normalize_tick]  ~  10 ns   (acquire fence + BSWAP decode)
    │
    │  [normalize_tick → apply_lob]  ~  25 ns   (sorted insert, ≤16 levels)
    │
    │  [SIMD LOB operations]         ~  15 ns   (2 × AVX-512 batch passes)
    │
    │  [Strategy signal eval]        ~  30 ns   (OBI compute + threshold check)
    │    (Phase 4: TFT inference)    ~ 200 ns   (shared-memory IPC to Python)
    │
    │  [route_order → OMS ring]      ~  10 ns   (SPSC push + release fence)
    │
    ▼
Order Request in OMS Ring (T=~125 ns without AI, ~330 ns with TFT)
```

**Margin vs. 500 ns target:** ~375 ns (without AI), ~170 ns (with TFT).
This margin is consumed by: CPU pipeline stalls, cache misses on cold starts,
NUMA effects, and OS jitter on non-isolated cores.

---

## Component Interaction Diagram

```
┌─────────────────────────────────────────────────────────────────┐
│ CPU0 — NIC Core (isolated, 100% busy-poll)                      │
│                                                                  │
│  ┌──────────────┐      ┌───────────────────────────────────┐    │
│  │  ConnectX-7  │─DMA─▶│  DPDK rx_burst (rte_eth_rx_burst)│    │
│  │  NIC (PTP)   │      │  Zero-copy mbuf ring              │    │
│  └──────────────┘      └─────────────────┬─────────────────┘    │
│                                          │ RawTick               │
│                         ┌────────────────▼─────────────────┐    │
│                         │  NicPollingLoop::poll_loop()      │    │
│                         │  (Phase 1: simulated ticks)       │    │
│                         └────────────────┬─────────────────┘    │
│                                          │ try_push()            │
└──────────────────────────────────────────│─────────────────────┘
                                           │  ↑ release fence
                          ╔═══════════════╧══╗
                          ║  SPSC Ring Buffer ║  4096 slots × 64B
                          ║  SpscRingBuffer   ║  ≈ 256 KB (L2)
                          ╚═══════════════╤══╝
                                          │  ↓ acquire fence
┌─────────────────────────────────────────│─────────────────────┐
│ CPU1 — Strategy Core (isolated, busy-poll)                     │
│                                         │ try_pop()            │
│                         ┌───────────────▼──────────────────┐  │
│                         │  PipelineHarness::run()           │  │
│                         │  (consumer busy-poll loop)        │  │
│                         └───────────────┬──────────────────┘  │
│                                         │                      │
│  ┌──────────────────────────────────────▼──────────────────┐  │
│  │  MarketDataPipeline (std::execution sender chain)        │  │
│  │                                                          │  │
│  │  just(tick)                                              │  │
│  │    │ then(NormalizeTick)    ← ITCH/SBE decode            │  │
│  │    │   NormalizedTick                                    │  │
│  │    │ then(ApplyLobUpdate)   ← sorted array + SIMD scan   │  │
│  │    │   LobUpdate                                         │  │
│  │    │ then(RunStrategy)      ← OBI signal (Phase 1)       │  │
│  │    │   optional<OrderRequest>                            │  │
│  │    │ then(RouteOrder)       ← enqueue to OMS ring        │  │
│  │    ▼                                                     │  │
│  │  [upon_error] → stats.pipeline_errors++                  │  │
│  └──────────────────────────────────────────────────────────┘  │
│                                                                  │
│  ┌─────────────────────────────────────────────────────────┐   │
│  │  PipelineState (pre-allocated, zero dynamic memory)     │   │
│  │    LobSnapshot[1024]  — 1024 symbols × ~528 bytes each  │   │
│  │    SymbolInfo[1024]   — metadata lookup                  │   │
│  │    Stats              — monitoring counters              │   │
│  └─────────────────────────────────────────────────────────┘   │
└─────────────────────────────────────────────────────────────────┘
                               │
                    ┌──────────▼──────────┐
                    │  OMS Ring (Phase 2)  │
                    │  SpscRingBuffer      │
                    │  <OrderRequest,1024> │
                    └──────────┬──────────┘
                               │
                    ┌──────────▼──────────┐
                    │  Order Manager       │
                    │  (Phase 2)           │
                    │  FIX/OUCH encoder    │
                    └──────────┬──────────┘
                               │
                    ┌──────────▼──────────┐
                    │  NIC TX             │
                    │  (DPDK tx_burst)    │
                    └─────────────────────┘
```

---

## Memory Model: Why Two Separate Cache Lines

The most common implementation mistake in SPSC queues is placing `head_` and
`tail_` in the same struct without padding. Here's why that kills performance:

```
BAD (False Sharing):
┌──────────────────────────────────────────────────────────┐
│ Cache Line 0                                              │
│  [0-7]  head_  (written by PRODUCER on CPU0)             │
│  [8-15] tail_  (written by CONSUMER on CPU1)             │
│  ...                                                     │
└──────────────────────────────────────────────────────────┘

Every write to head_ by CPU0 invalidates the cache line in CPU1's cache.
Every write to tail_ by CPU1 invalidates the cache line in CPU0's cache.
This causes ~40 ns cache line bounce PER TICK at the MESI protocol level.
At 5M ticks/sec: 200 ms/sec of wasted latency. 200 ms × 5M = 1 BILLION ns
of pure cache coherence traffic. Unacceptable.

GOOD (Separate Cache Lines):
┌──────────────────────────────────────────────────────────┐
│ Cache Line N                                              │
│  [0-7]   head_  (PRODUCER's cache line — private to CPU0)│
│  [8-63]  padding (56 bytes, ensures next field on new CL)│
└──────────────────────────────────────────────────────────┘
┌──────────────────────────────────────────────────────────┐
│ Cache Line N+1                                            │
│  [0-7]   tail_  (CONSUMER's cache line — private to CPU1)│
│  [8-63]  padding (56 bytes)                              │
└──────────────────────────────────────────────────────────┘

CPU0 owns Cache Line N. CPU1 owns Cache Line N+1.
No false sharing. Cache lines never bounce between cores.
```

---

## SIMD Strategy for LOB Processing

The `PriceLevelSimd` structure uses Structure-of-Arrays (SoA) layout to
enable efficient vectorization of order book operations:

```
AoS (bad for SIMD): [P0,Q0] [P1,Q1] [P2,Q2] [P3,Q3] [P4,Q4] [P5,Q5] [P6,Q6] [P7,Q7]
                      ↑ stride-2 gather needed for 8 prices — slow

SoA (good for SIMD): [P0, P1, P2, P3, P4, P5, P6, P7]  ← one 512-bit LOAD
                     [Q0, Q1, Q2, Q3, Q4, Q5, Q6, Q7]  ← one 512-bit LOAD
```

Operations on 8 price levels simultaneously using AVX-512:
- `VPMINUQ` — find minimum ask price (best ask) in 1 clock cycle
- `VPMAXUQ` — find maximum bid price (best bid) in 1 clock cycle
- `VPCMPQ`  — find matching price level in 1 clock cycle
- `VPADDQ`  — accumulate total visible quantity in 2 clock cycles

---

## std::execution Design Rationale

The `stdexec::then()` composition was chosen over alternatives:

| Approach | Context Switch? | Allocation? | Error Handling | Composability |
|---|---|---|---|---|
| `std::mutex` + `std::thread` | Yes (cond_var) | None | Manual | Poor |
| Raw SPSC + manual poll | No | None | Manual | Poor |
| Coroutines (co_await) | No | Potential (frame) | Propagating | Good |
| **std::execution (P2300)** | **No** | **None** | **Structured** | **Excellent** |
| Actor frameworks (CAF) | Configurable | Yes (msg) | Via message | Good |

The `sync_wait()` on the inline scheduler compiles to the equivalent of
direct function calls — the sender chain is entirely inlined at -O2.

The key architectural advantage emerges in **Phase 4**: replacing `then(run_strategy_)`
with `on(inference_pool, then(run_tft_inference_))` requires NO changes to
the surrounding pipeline structure. The hand-off to the inference context is
a 1-line change. This is the power of the sender/receiver abstraction.

---

## Phase 2 Integration Points

When building Phase 2 (Order Management & Risk Engine), connect here:

1. **`RouteOrder::operator()`**: Replace stub with `oms_ring->try_push(req)`.
2. **`NicPollingLoop::poll_loop()`**: Replace simulated tick with DPDK
   `rte_eth_rx_burst()` + venue-specific SBE/ITCH decoder.
3. **`RunStrategy`**: Add a pre-check call to `RiskEngine::check_pre_trade(req)`
   before returning the `OrderRequest`. Risk rejection returns `std::nullopt`.
4. **`PipelineState`**: Add `RiskLimits risk_limits` and `PositionState positions`
   fields, pre-populated from the config at startup.
