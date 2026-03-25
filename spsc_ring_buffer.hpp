// =============================================================================
// FILE: include/spsc_ring_buffer.hpp
// PROJECT: HERMES — Ultra-Low-Latency Quantitative Trading System
// PHASE: 1 — Data Plane / Execution Architecture
//
// PURPOSE:
//   Lock-free, zero-allocation Single-Producer Single-Consumer (SPSC) ring
//   buffer. This is the primary conduit between the NIC polling thread (or
//   FPGA DMA engine) and the strategy processing thread.
//
// DESIGN INVARIANTS (Do NOT violate under any refactor):
//   1. ZERO heap allocation after construction. No new/malloc/free on hot path.
//   2. Producer and consumer cache lines are PHYSICALLY SEPARATED by padding.
//      This eliminates false sharing — the single most common source of
//      latency spikes in naive ring buffer implementations.
//   3. Capacity MUST be a power-of-2 to enable modulo-free index masking:
//      index & (N-1) instead of index % N (the modulo is a ~10-cycle penalty).
//   4. Memory ordering is the MINIMUM required for correctness:
//      - Store (push): release on head write so consumer sees payload.
//      - Load (pop):   acquire on head read so we see producer's payload.
//      - Tail is only ever read by producer (relaxed load).
//      - Head is only ever read by consumer (relaxed load).
//
// HARDWARE CONTEXT:
//   Target: Intel Xeon w9-3595X (Golden Cove cores, 64-byte cache lines)
//   NIC: NVIDIA ConnectX-7, zero-copy via DPDK mbuf ring (this buffer sits
//        one hop downstream — from DPDK worker core to strategy core).
//   Core isolation: Producer on CPU0 (NIC IRQ affinity), Consumer on CPU1
//   (strategy), both pinned via pthread_setaffinity_np at startup.
//
// PERFORMANCE TARGETS:
//   Throughput: > 50 million ops/sec (single-core to single-core)
//   Latency:    < 100 ns producer→consumer (P99, same NUMA node)
//
// REFERENCES:
//   - Dmitry Vyukov's bounded MPMC queue (adapted for SPSC)
//   - "Writing Lock-Free Code" — Herb Sutter, DDJ 2008
//   - Intel 64 Architecture Memory Ordering White Paper
//   - P2300R10 std::execution (not used here, but pipeline.hpp builds on this)
// =============================================================================

#pragma once

#include <atomic>
#include <array>
#include <optional>
#include <cstddef>
#include <cstdint>
#include <concepts>
#include <type_traits>

namespace hermes::data_plane {

// ──────────────────────���──────────────────────────────────────────────────────
// Concept: RingBufferElement
//
// We mandate trivially copyable elements on the hot path for two reasons:
//   1. Trivial copy = memcpy semantics = compiler can use SIMD store intrinsics.
//   2. No destructors means no accidental allocations or exceptions on pop.
//
// All market data structs (RawTick, LobUpdate) must satisfy this concept.
// ─────────────────────────────────────────────────────────────────────────────
template <typename T>
concept RingBufferElement = std::is_trivially_copyable_v<T>;

// ─────────────────────────────────────────────────────────────────────────────
// Constants
// ─────────────────────────────────────────────────────────────────────────────

/// Size of a CPU cache line on Intel/AMD x86-64 (and most ARM64).
/// This is the atom of cache coherence. Two atomics sharing a cache line
/// will ping-pong the line between CPU cores on every write — "false sharing".
inline constexpr std::size_t CACHE_LINE_SIZE = 64;

/// Sentinel to make alignas(64) readable.
inline constexpr std::size_t HERMES_ALIGN = CACHE_LINE_SIZE;

// ─────────────────────────────────────────────────────────────────────────────
// SpscRingBuffer<T, N>
//
// Template Parameters:
//   T — Element type. Must satisfy RingBufferElement (trivially copyable).
//   N — Capacity in elements. MUST be a power-of-2. Enforced at compile time.
//
// Thread Safety:
//   - try_push() : call ONLY from the single producer thread.
//   - try_pop()  : call ONLY from the single consumer thread.
//   - size()     : approximate, safe to call from either thread (not both).
//   - Calling try_push from two threads simultaneously is UNDEFINED BEHAVIOR.
//
// Memory Layout (conceptual):
//
//   [cache line 0...(sizeof(buffer_)-1)/64]   ← ring storage (shared, read-only after write)
//   [cache line N+0]  head_         ← PRODUCER writes, CONSUMER reads (acquire)
//   [cache line N+1]  padding_producer_
//   [cache line N+2]  tail_         ← CONSUMER writes, PRODUCER reads (acquire)
//   [cache line N+3]  padding_consumer_
//
// The separation ensures head_ and tail_ NEVER share a cache line.
// ─────────────────────────────────────────────────────────────────────────────
template <RingBufferElement T, std::size_t N>
class alignas(HERMES_ALIGN) SpscRingBuffer {
public:
    // ── Compile-time validation ──────────────────────────────────────────────

    /// N must be a power of 2 so we can use bitmask indexing (N-1).
    static_assert(N > 0,            "SpscRingBuffer capacity must be > 0");
    static_assert((N & (N - 1)) == 0,
        "SpscRingBuffer capacity N must be a power of 2 "
        "(e.g., 1024, 2048, 4096). This enables bitmask indexing "
        "which avoids the ~10-cycle modulo instruction.");
    static_assert(N <= (1ULL << 30),
        "SpscRingBuffer capacity exceeds 1 billion — likely a bug.");

    /// The bitmask used for all index wrapping: `index & MASK == index % N`
    static constexpr std::size_t MASK = N - 1;

    // ── Public type aliases ──────────────────────────────────────────────────
    using value_type = T;
    using size_type  = std::size_t;

    // ── Construction / Destruction ───────────────────────────────────────────

    /// Default constructor. All storage is value-initialized.
    /// head_ and tail_ start at 0. Buffer is empty.
    constexpr SpscRingBuffer() noexcept
        : head_(0), tail_(0)
    {
        // storage_ is std::array — zero-initialized for trivial types.
        // No dynamic allocation occurs here or ever.
    }

    // Non-copyable, non-movable: the buffer owns its memory and is typically
    // placed in a NUMA-local hugepage allocation or a static storage object.
    SpscRingBuffer(const SpscRingBuffer&)            = delete;
    SpscRingBuffer& operator=(const SpscRingBuffer&) = delete;
    SpscRingBuffer(SpscRingBuffer&&)                 = delete;
    SpscRingBuffer& operator=(SpscRingBuffer&&)      = delete;

    ~SpscRingBuffer() = default;

    // ── Producer Interface ──────────────────────────────────────────────���────

    /// try_push — Attempt to enqueue one element.
    ///
    /// @param  item   The element to copy into the ring.
    /// @return true   if the element was enqueued.
    /// @return false  if the ring is full (BACKPRESSURE — caller must retry
    ///                or apply a slow-path strategy such as yielding or
    ///                logging a congestion event).
    ///
    /// CALLER CONTRACT: Must be called from exactly ONE producer thread.
    ///
    /// MEMORY ORDERING RATIONALE:
    ///   1. We load tail_ with relaxed: only the CONSUMER writes tail_, and
    ///      we are the PRODUCER, so there's no data race. We use relaxed
    ///      because we don't synchronize with any other variable through tail_.
    ///   2. We store head_ with release: this is the "publication" fence.
    ///      The consumer's acquire-load of head_ will see ALL writes to
    ///      storage_[slot] that happened before this release-store.
    ///      Without release here, the CPU/compiler could reorder the payload
    ///      write AFTER the head_ increment → consumer reads garbage.
    [[nodiscard]]
    bool try_push(const T& item) noexcept {
        // Read our own write cursor (relaxed — only we write head_).
        const size_type current_head = head_.load(std::memory_order_relaxed);

        // Read the consumer's read cursor.
        // relaxed is correct here: the producer cache-line owns head_, and
        // we are checking for "is the slot the consumer is about to free
        // already available?" A stale tail_ just means we may see a false
        // full; we'll retry next tick. No correctness issue.
        const size_type current_tail = tail_.load(std::memory_order_relaxed);

        // The ring is full when head_ has lapped tail_ exactly once.
        // Because N is power-of-2 and we track absolute (non-masked) counters,
        // full condition is: head - tail == N.
        if ((current_head - current_tail) >= N) {
            return false; // Ring full. Do NOT overwrite unread data.
        }

        // Write the element into the slot.
        // The bitmask replaces the expensive modulo operation.
        storage_[current_head & MASK] = item;

        // PUBLICATION FENCE: release-store on head_.
        // This establishes a happens-before between the payload write above
        // and the consumer's subsequent acquire-load of head_.
        head_.store(current_head + 1, std::memory_order_release);

        return true;
    }

    /// try_push (move overload) — For types where move is cheaper than copy.
    /// For trivially-copyable types (our mandate), this is identical to copy.
    [[nodiscard]]
    bool try_push(T&& item) noexcept {
        const size_type current_head = head_.load(std::memory_order_relaxed);
        const size_type current_tail = tail_.load(std::memory_order_relaxed);

        if ((current_head - current_tail) >= N) {
            return false;
        }

        storage_[current_head & MASK] = std::move(item);
        head_.store(current_head + 1, std::memory_order_release);
        return true;
    }

    // ── Consumer Interface ───────────────────────────────────────────────────

    /// try_pop — Attempt to dequeue one element.
    ///
    /// @return std::optional<T> containing the element if queue was non-empty.
    /// @return std::nullopt if the queue was empty.
    ///
    /// CALLER CONTRACT: Must be called from exactly ONE consumer thread.
    ///
    /// MEMORY ORDERING RATIONALE:
    ///   1. We load head_ with acquire: this pairs with the producer's
    ///      release-store on head_. This guarantees we see all payload
    ///      writes the producer made before publishing the element.
    ///   2. We store tail_ with release: this pairs with the producer's
    ///      relaxed-load of tail_. The producer uses tail_ only to check
    ///      for fullness; no payload synchronization flows through tail_.
    ///      Release is used here as a cheap way to ensure the compiler
    ///      doesn't delay the slot-free notification.
    [[nodiscard]]
    std::optional<T> try_pop() noexcept {
        // Read the consumer's own cursor (relaxed — only we write tail_).
        const size_type current_tail = tail_.load(std::memory_order_relaxed);

        // ACQUISITION FENCE: acquire-load on head_.
        // Pairs with the producer's release-store in try_push.
        // Guarantees: the payload written by the producer is visible to us.
        const size_type current_head = head_.load(std::memory_order_acquire);

        // Empty check: if tail == head, nothing to read.
        if (current_tail == current_head) {
            return std::nullopt;
        }

        // Read the element from storage.
        // The acquire on head_ above ensures this read sees the payload.
        T item = storage_[current_tail & MASK];

        // Advance the consumer cursor and notify the producer.
        // Release ordering so the producer's relaxed load of tail_ eventually
        // sees this update (preventing infinite "full" returns).
        tail_.store(current_tail + 1, std::memory_order_release);

        return item;
    }

    // ── Utility / Diagnostics ────────────────────────────────────────────────

    /// approximate_size — Returns the number of elements currently in the ring.
    /// "Approximate" because both head and tail are read without a joint fence.
    /// Safe for monitoring/logging; do NOT use for control flow on hot path.
    [[nodiscard]]
    size_type approximate_size() const noexcept {
        const size_type h = head_.load(std::memory_order_relaxed);
        const size_type t = tail_.load(std::memory_order_relaxed);
        return h - t; // Unsigned subtraction wraps correctly even at overflow.
    }

    /// capacity — Returns the fixed capacity N (compile-time constant).
    [[nodiscard]]
    static constexpr size_type capacity() noexcept { return N; }

    /// empty — Returns true if the ring appeared empty at the moment of check.
    /// Non-authoritative between threads. Use try_pop() return value instead.
    [[nodiscard]]
    bool empty() const noexcept { return approximate_size() == 0; }

    /// full — Returns true if the ring appeared full at the moment of check.
    /// Non-authoritative. Use try_push() return value instead.
    [[nodiscard]]
    bool full() const noexcept { return approximate_size() >= N; }

private:
    // ── Storage ──────────────────────────────────────────────────────────────
    //
    // The ring storage is declared FIRST in the class layout.
    // For small N, this fits in L1 (48 KB on Xeon Golden Cove).
    // For large N (e.g., 4096 * sizeof(RawTick) = ~256 KB), it falls in L2/L3
    // but that's acceptable — the hot path only touches the head/tail slots.
    //
    // IMPORTANT: storage_ is NOT cache-line-padded between elements.
    // That would bloat the array to 64 bytes per element regardless of T size.
    // Instead, we rely on the SPSC guarantee: only one thread writes to any
    // given slot, and by the time the consumer reads it, the producer has
    // released and moved on. No slot-level false sharing occurs in practice.
    alignas(HERMES_ALIGN) std::array<T, N> storage_{};

    // ── Producer-owned state (cache line boundary) ────────────────────────────
    //
    // head_ is the WRITE cursor. Only the producer thread writes to it.
    // We pad it to a full cache line to ensure the consumer's cache line
    // for tail_ is on a different physical cache line.
    //
    // WHY THIS MATTERS:
    //   Without padding, head_ and tail_ might share a 64-byte cache line.
    //   Every time the consumer updates tail_, the CPU invalidates that cache
    //   line in the producer's cache (MESI protocol → "Invalid" state).
    //   The producer must then fetch the line again — ~40 ns penalty per pop.
    //   With padding, producer and consumer each own a private cache line.
    alignas(HERMES_ALIGN) std::atomic<size_type> head_{0};

    /// Padding to ensure head_ occupies its own full cache line.
    /// sizeof(atomic<size_t>) == 8 bytes; we pad to 64 bytes total.
    [[maybe_unused]]
    char padding_producer_[HERMES_ALIGN - sizeof(std::atomic<size_type>)]{};

    // ── Consumer-owned state (separate cache line) ────────────────────────────
    //
    // tail_ is the READ cursor. Only the consumer thread writes to it.
    alignas(HERMES_ALIGN) std::atomic<size_type> tail_{0};

    /// Padding for tail_'s cache line.
    [[maybe_unused]]
    char padding_consumer_[HERMES_ALIGN - sizeof(std::atomic<size_type>)]{};
};

// ─────────────────────────────────────────────────────────────────────────────
// Aliases for common instantiations
//
// These are the ring buffers actually used in the system.
// Sizes chosen to balance latency (smaller = more cache-resident) and
// throughput buffering (larger = more bursts absorbed).
// ─────────────────────────────────────────────────────────────────────────────

// Forward declarations of types defined in lob_types.hpp.
// We use incomplete-type-compatible size selection here.
struct RawTick;       // Defined in lob_types.hpp
struct NormalizedTick; // Defined in lob_types.hpp
struct LobUpdate;     // Defined in lob_types.hpp

/// Primary market data ring: NIC thread → Strategy thread.
/// 4096 slots × ~64 bytes/tick ≈ 256 KB (fits in L2 on most Xeons).
/// At 5M ticks/sec, provides ~820 µs of burst buffering.
template <std::size_t N = 4096>
using MarketDataRing = SpscRingBuffer<RawTick, N>;

/// Order response ring: FIX/OUCH gateway thread → Order Manager thread.
/// 1024 slots is sufficient for ACK/NACK flow at typical fill rates.
template <std::size_t N = 1024>
using OrderResponseRing = SpscRingBuffer<NormalizedTick, N>;

// ─────────────────────────────────────────────────────────────────────────────
// Compile-time layout verification
//
// These static_asserts catch padding/alignment regressions in CI.
// They run at zero runtime cost — compiler evaluates them during template
// instantiation.
// ─────────────────────────────────────────────────────────────────────────────
namespace detail {

/// Verifies that the SPSC buffer structure is correctly aligned.
/// Called as a dummy template instantiation in unit tests.
template <typename T, std::size_t N>
consteval bool verify_layout() {
    using Buf = SpscRingBuffer<T, N>;

    // The entire buffer must be cache-line aligned.
    static_assert(alignof(Buf) == HERMES_ALIGN,
        "SpscRingBuffer must be cache-line aligned");

    // Verify that our MASK calculation is correct.
    static_assert(Buf::MASK == N - 1,
        "MASK must equal N - 1 for correct bitmask indexing");

    return true;
}

// Trigger the consteval check for a representative type.
// This runs at compile time, not at runtime.
struct DummyTick { int64_t ts; int64_t price; int32_t qty; int32_t pad; };
static_assert(verify_layout<DummyTick, 1024>(),
    "SpscRingBuffer layout verification failed");

} // namespace detail

} // namespace hermes::data_plane
