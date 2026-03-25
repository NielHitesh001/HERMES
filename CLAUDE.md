# HFT System — Agent Continuity & Project State (CLAUDE.md)

> **Purpose:** Canonical handoff document for any AI agent resuming work.
> Read fully before writing a single line. Update §7 and §10 at session end.

---

## 1. System Identity

| Field | Value |
|---|---|
| **Project** | Ultra-Low-Latency Quantitative Trading System |
| **Codename** | `HERMES` (Hardware-accelerated Execution & Real-time Market Engine System) |
| **Architecture Class** | Tier-1 Prop-Desk, Co-located, Kernel-bypass |
| **Target Latency** | < 500 ns tick-to-order (P99), < 100 ns SPSC hop |
| **Primary Language** | C++26 (hot path), Rust (data engineering), Python (alpha/AI) |
| **Hardware Target** | Intel Xeon w9-3595X + NVIDIA ConnectX-7 NIC + Xilinx Alveo U250 FPGA |

---

## 2. Architectural Mandates (NEVER Violate These)

### 2.1 C++ Hot Path Rules
- **ZERO dynamic allocation** on the hot path. All memory pre-allocated at startup.
- **Cache-line alignment mandatory.** Every hot-path struct: `alignas(64)`.
- **`std::execution` (P2300)** is the ONLY concurrency abstraction.
- **`std::simd` (P1928)** for all arithmetic on price/quantity arrays.
- Lock-free primitives use **RCU or Hazard Pointers**. `std::mutex` banned.

### 2.2 Rust Data Engineering Rules
- `#![forbid(unsafe_code)]` unless in documented `unsafe_ffi` module.
- Polars **lazy frames only** — `.collect()` forbidden mid-pipeline.
- All I/O uses async Tokio; blocking I/O is a build error.

### 2.3 AI/Alpha Generation Rules
- **GT-Score** is the sole overfitting metric: `GT_Score = μ · ln(z) · σ_dr²`
- Execution agent action space: **multivariate logistic-normal**. Softmax REJECTED.
- Models: TFT, MSJD, PPO for execution routing.

### 2.4 Infrastructure Rules
- **Agentic Mesh** replaces all microservices. No REST/HTTP internally.
- Consensus: **Raft** for critical state, **SWIM gossip** for peer discovery.
- **DPDK / OpenOnload / RDMA** for kernel-bypass. Raw sockets rejected.

---

## 3. Repository Layout

```
hft_system/
│
├── CLAUDE.md                   ← YOU ARE HERE
│
├── include/
│   ├── spsc_ring_buffer.hpp    ← [PHASE 1 ✅] Lock-free SPSC queue
│   ├── lob_types.hpp           ← [PHASE 1 ✅] SIMD LOB data structures
│   ├── execution_pipeline.hpp  ← [PHASE 1 ✅] std::execution pipeline
│   ├── order_manager.hpp       ← [PHASE 2 ✅] OUCH/FIX OMS + order pool
│   ├── risk_engine.hpp         ← [PHASE 2 ✅] Pre-trade risk checks
│   └── market_state.hpp        ← [PHASE 3 🔲] RCU-protected global snapshot
│
├── src/
│   ├── main.cpp                ← [PHASE 1 ✅] Smoke-test harness (update for P2)
│   ├── network_poller.cpp      ← [PHASE 2 ✅] DPDK polling loop + TxQueue
│   └── fpga_bridge.cpp         ← [PHASE 3 🔲] FPGA HLS interface via PCIe BAR
│
├── fpga/
│   └── order_book_hls.cpp      ← [PHASE 3 🔲] Xilinx HLS order book accelerator
│
├── rust_ingest/                ← [PHASE 3 🔲] Rust/Polars data engineering
│   ├── Cargo.toml
│   └── src/
│       ├── lib.rs
│       └── tick_normalizer.rs
│
├── alpha/                      ← [PHASE 4 🔲] Python AI/ML alpha generation
│   ├── tft_model.py
│   ├── msjd_model.py
│   ├── ppo_executor.py
│   └── gt_score.py
│
├── mesh/                       ← [PHASE 4 🔲] Agentic mesh topology
│   ├── raft_consensus.hpp
│   ├── gossip.hpp
│   └── crdt_state.hpp
│
├── docs/
│   └── architecture.md         ← [PHASE 1 ✅] Data plane architecture
│
└── CMakeLists.txt              ← [PHASE 1 ✅] Build system (update for P2 sources)
```

---

## 4. Data Flow Architecture (Phase 2 — with OMS & Risk)

```
NIC (DPDK/OpenOnload)
      │  zero-copy packet buffer
      ▼
[NicPollingLoop]  network_poller.cpp
  rte_eth_rx_burst() → SbeDecoder → RawTick
      │
      │  try_push()  [release fence]
      ▼
[SPSC MarketDataRing]  SpscRingBuffer<RawTick, 4096>
      │
      │  try_pop()   [acquire fence]
      ▼
[std::execution Pipeline]  execution_pipeline.hpp
  just(tick)
    │ then(NormalizeTick)       ← ITCH/SBE decode
    │ then(ApplyLobUpdate)      ← SIMD LOB merge
    │ then(RunStrategy)         ← OBI signal → optional<OrderRequest>
    │ then(PreTradeRisk)        ← risk_engine.hpp checks    [PHASE 2 NEW]
    │ then(RouteOrder)          ← push to OmsRing
    ▼
[SPSC OmsRing]  SpscRingBuffer<OrderRequest, 1024>
      │
      ▼
[OrderManager]  order_manager.hpp                           [PHASE 2 NEW]
  process_order() → OuchEncoder / FIXEncoder → WireBuffer
      │
      ▼
[TxQueue]  network_poller.cpp                              [PHASE 2 NEW]
  rte_eth_tx_burst() → NIC TX → Exchange

      ↑ (ACK path)
[AckRing]  SpscRingBuffer<AckEvent, 4096>
  Exchange Gateway → OrderManager::process_ack()
  → OrderPool state update
  → RiskEngine::fill_notification() (position reconcile)
```

---

## 5. Key Data Structures

### Phase 1 (unchanged)
- `SpscRingBuffer<T,N>` — lock-free SPSC, cache-aligned, power-of-2
- `RawTick` (64B), `NormalizedTick` (64B), `LobUpdate` (32B), `LobSnapshot`
- `OrderRequest` (48B) — output of RunStrategy

### Phase 2 (new)

#### order_manager.hpp
- `OrderState` — EMPTY→PENDING_NEW→LIVE→{FILLED|CANCELLED|REJECTED|EXPIRED}
- `OrderRecord` (64B) — per-order lifecycle record in `OrderPool`
- `OrderPool` — pre-allocated slab of 4096 slots; O(1) lookup via `id & MASK`
- `WireBuffer` (256B) — stack-allocated encoded wire message
- `OuchEncoder` — stateless OUCH 4.x encoder (Enter/Cancel/Replace)
- `FIXEncoder` — stateless FIX 4.4 NOS encoder (tag=value\x01 format)
- `AckEvent` (64B) — exchange ACK/fill event on the AckRing
- `OrderManager` — main OMS; owns pool, stats; calls encoders
- `OmsRing` — `SpscRingBuffer<OrderRequest, 1024>`
- `AckRing` — `SpscRingBuffer<AckEvent, 4096>`

#### risk_engine.hpp
- `RejectionReason` — enum: NONE | ORDER_NOTIONAL | ORDER_QTY | DAILY_NOTIONAL
                       | OPEN_ORDER_COUNT | FAT_FINGER_PRICE | DUPLICATE_ORDER
                       | POSITION_LIMIT | ZERO_PRICE | ZERO_QUANTITY
- `RiskLimits` (64B) — configuration; read-only after startup
- `SymbolPosition` (16B) — per-symbol `net_qty` + `daily_notional`
- `DuplicateEntry` (32B) — last-seen order fingerprint per symbol
- `RiskEngine` — owns positions[1024] + dup_tracker[1024]; 8 checks in O(1)
- `PreTradeRisk` — `then()`-compatible callable adapter for the pipeline

#### network_poller.cpp
- `NicPollingLoop` — DPDK `rte_eth_rx_burst` producer; pinned to CPU0
- `SbeDecoder` — stub ITCH 5.0 frame decoder; produces `RawTick`
- `TxQueue` — DPDK `rte_eth_tx_burst` order transmit path
- `NicStats` — counters: rx_packets, ring_push_fail, tx_packets, etc.

---

## 6. Build System Requirements

```cmake
cmake_minimum_required(VERSION 3.30)
# C++26: Clang 20+ or GCC 15+
# Dependencies: stdexec, libdpdk (optional), librdmacm

# Phase 2 additions:
#   target_sources(hermes PRIVATE src/network_poller.cpp)
#   if(HERMES_DPDK_ENABLED)
#     target_compile_definitions(hermes PRIVATE HERMES_DPDK_ENABLED)
#     target_link_libraries(hermes PRIVATE dpdk)
#   endif()
```

---

## 7. Phase Completion Status

| Phase | Name | Status | Files |
|---|---|---|---|
| **1** | Data Plane / Execution Architecture | ✅ COMPLETE | `spsc_ring_buffer.hpp`, `lob_types.hpp`, `execution_pipeline.hpp`, `main.cpp`, `CMakeLists.txt`, `docs/architecture.md` |
| **2** | Order Management & Risk Engine | ✅ COMPLETE | `order_manager.hpp`, `risk_engine.hpp`, `network_poller.cpp` |
| **3** | FPGA Offload & Rust Data Engineering | 🔲 NOT STARTED | — |
| **4** | AI Alpha Generation (TFT, MSJD, PPO) | 🔲 NOT STARTED | — |
| **5** | Agentic Mesh & CRDT Topology | 🔲 NOT STARTED | — |

---

## 8. Critical Decisions Log

| Date | Decision | Rationale |
|---|---|---|
| 2026-Q2 | Fixed-point int64 for all prices | FP rounding non-determinism; FPGA parity |
| 2026-Q2 | SPSC over MPMC | Strategy core is single-threaded by design |
| 2026-Q2 | `std::execution` over coroutines | P2300 zero-overhead structured concurrency |
| 2026-Q2 | Separate cache lines for head/tail | 3× throughput vs. co-located atomics |
| 2026-Q2 | MAX_LEVELS = 16 | Covers >99.97% institutional execution; fits L1 |
| 2026-Q2 | OUCH 4.x as default wire format | NASDAQ co-lo; lower latency than FIX |
| 2026-Q2 | ORDER_POOL_SIZE = 4096 | Power-of-2; enough for burst fill rate at prop scale |
| 2026-Q2 | Speculative position decrement on send | Simplest model; Phase 3 adds reconciliation |
| 2026-Q2 | `__int128` for notional overflow check | Avoids UB on large price × qty products |

---

## 9. Open Questions Resolved in Phase 2

1. **Exchange connectivity:** OUCH 4.x (NASDAQ) is the default; FIX 4.4 is
   selectable at `OrderManager` construction. Confirmed by `OrderManager::Protocol`.
2. **Risk limit config:** `RiskLimits` is a plain struct with default values.
   Runtime override via `RiskEngine::set_limits()` when strategy thread is paused.
   TOML-based config loader is a Phase 3 task.
3. **FPGA PCIe DMA strategy:** Deferred to Phase 3 (`fpga_bridge.cpp`).
   Phase 2 uses CPU-side DPDK paths only.

---

## 10. Current State (Updated This Session)

**Last Session:** Phase 2 — Order Management & Risk Engine
**Completed Files:**
- `include/order_manager.hpp`
  - `OuchEncoder` — full OUCH 4.x Enter/Cancel/Replace encoding
  - `FIXEncoder`  — full FIX 4.4 NOS encoding with patched BodyLength + checksum
  - `OrderPool`   — 4096-slot pre-allocated slab, O(1) alloc/lookup
  - `OrderRecord` — 64-byte lifecycle record (one cache line)
  - `AckEvent`    — 64-byte exchange inbound event
  - `OrderManager` — process_order() / process_ack() with full state machine
  - `OmsRing` / `AckRing` — SPSC aliases

- `include/risk_engine.hpp`
  - 8 pre-trade checks: zero-value, per-order qty, per-order notional,
    open-order count, daily notional, position limit, duplicate detection,
    fat-finger (extended overload with LOB mid-price)
  - `__int128` overflow-safe notional arithmetic
  - `RiskEngine` — owns `positions_[1024]`, `dup_tracker_[1024]`, `RiskStats`
  - `PreTradeRisk` — `then()`-compatible pipeline adapter

- `src/network_poller.cpp`
  - `NicPollingLoop` — DPDK `rte_eth_rx_burst` + simulation fallback
  - `SbeDecoder` — stub ITCH 5.0 frame decoder
  - `TxQueue` — DPDK `rte_eth_tx_burst` transmit path
  - Conditional compilation: `HERMES_DPDK_ENABLED` macro

**Next Agent Must Start With:** Phase 3 — FPGA Offload & Rust Data Engineering
- `include/market_state.hpp`: RCU-protected global market snapshot shared
  between the pipeline and a monitoring thread
- `src/fpga_bridge.cpp`: Xilinx U250 PCIe BAR mapping + DMA ring for
  off-loading LOB update logic to HLS order book accelerator
- `rust_ingest/`: Polars lazy-frame pipeline for historical tick normalisation,
  feature engineering, and GT-Score dataset generation
- `CMakeLists.txt` update: add `network_poller.cpp` to sources; wire DPDK
  conditional; add Rust crate via `ExternalProject_Add` or Corrosion

**Key Phase 3 Prerequisites:**
- Decide FPGA DMA strategy: U250 BAR2 (512MB) vs. separate PCIe DMA engine
- Confirm Rust → C++ FFI boundary: shared memory (preferred) vs. C ABI via cdylib
- Position reconciliation: upgrade from speculative-decrement to fill-confirmed model

---

*End of CLAUDE.md — Update §7 and §10 before ending your session.*
