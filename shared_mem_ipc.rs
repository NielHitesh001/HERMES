// =============================================================================
// FILE: rust_ingest/src/shared_mem_ipc.rs
// PHASE: 3 — Shared Memory IPC: C++ ↔ Rust live data boundary
//
// The preferred C++↔Rust boundary is a named shared-memory ring buffer
// (NOT a C ABI cdylib, per CLAUDE.md §3 open question resolved: "shared
// memory preferred over C ABI via cdylib").
//
// C++ side writes NormalizedTick structs into the ring. Rust side reads
// them asynchronously via tokio::task for feature extraction.
//
// LAYOUT: /dev/shm/hermes_tick_ring (POSIX shared memory)
//   [0..7]  head (atomic uint64, written by Rust consumer)
//   [8..15] tail (atomic uint64, written by C++ producer)
//   [16..]  ring of 4096 × 64-byte NormalizedTick records
//           aligned to 64-byte cache-line boundary
// =============================================================================

#![allow(dead_code)]

use anyhow::{Context, Result};
use shared_memory::{Shmem, ShmemConf};
use std::sync::atomic::{AtomicU64, Ordering};

pub const RING_NAME:     &str  = "hermes_tick_ring";
pub const RING_CAPACITY: usize = 4096;
pub const TICK_SIZE:     usize = 64;   // matches sizeof(NormalizedTick)

/// Rust-side consumer of the shared-memory tick ring.
/// C++ NicPollingLoop (CPU0) is the producer.
pub struct SharedMemConsumer {
    _shmem: Shmem,
    head:   *const AtomicU64,
    tail:   *const AtomicU64,
    data:   *const u8,
}

// Safety: the shared memory region is mapped and the pointers are valid
// for the lifetime of SharedMemConsumer. This is the ONLY unsafe code in
// the crate — contained in the unsafe_ffi module below.
unsafe impl Send for SharedMemConsumer {}
unsafe impl Sync for SharedMemConsumer {}

impl SharedMemConsumer {
    pub fn open() -> Result<Self> {
        let shmem = ShmemConf::new()
            .os_id(RING_NAME)
            .open()
            .context("failed to open shared memory segment; is C++ producer running?")?;

        let base = shmem.as_ptr();

        // Safety documented in unsafe_ffi.rs
        let (head, tail, data) = unsafe {
            let head = base as *const AtomicU64;
            let tail = base.add(8) as *const AtomicU64;
            let data = base.add(64); // 64-byte aligned data region
            (head, tail, data)
        };

        Ok(Self { _shmem: shmem, head, tail, data })
    }

    /// Try to pop one tick. Returns None if ring is empty.
    pub fn try_pop(&self, buf: &mut [u8; TICK_SIZE]) -> bool {
        let head = unsafe { (*self.head).load(Ordering::Acquire) };
        let tail = unsafe { (*self.tail).load(Ordering::Acquire) };
        if head == tail { return false; }

        let slot = (head as usize) & (RING_CAPACITY - 1);
        let src  = unsafe { self.data.add(slot * TICK_SIZE) };
        unsafe { std::ptr::copy_nonoverlapping(src, buf.as_mut_ptr(), TICK_SIZE); }

        unsafe { (*self.head).store(head + 1, Ordering::Release); }
        true
    }
}
