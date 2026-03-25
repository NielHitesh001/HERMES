// =============================================================================
// FILE: rust_ingest/src/lib.rs
// PROJECT: HERMES — Ultra-Low-Latency Quantitative Trading System
// PHASE: 3 — Rust/Polars Data Engineering Pipeline
//
// PURPOSE:
//   Top-level crate root for the HERMES Rust data engineering pipeline.
//   Processes historical tick data into normalised Parquet datasets,
//   computes GT-Score for overfitting detection, and generates feature
//   matrices for TFT (Temporal Fusion Transformer) training.
//
// MODULE LAYOUT:
//   tick_normalizer  — raw binary tick → NormalizedTick → Parquet
//   feature_eng      — Polars lazy-frame feature engineering (OBI, VWAP, etc.)
//   gt_score         — GT-Score overfitting metric computation
//   shared_mem_ipc   — shared-memory ring for C++ ↔ Rust live data transfer
//   unsafe_ffi       — (only unsafe module) C ABI exports for cdylib consumers
//
// MANDATES (from CLAUDE.md §2.2):
//   - #![forbid(unsafe_code)] at crate level; unsafe only in unsafe_ffi module
//   - Polars lazy frames ONLY; .collect() forbidden mid-pipeline
//   - All I/O uses async Tokio; blocking I/O is a compile error via clippy lint
// =============================================================================

#![forbid(unsafe_code)]
#![deny(clippy::future_not_send)]
#![warn(clippy::blocking_async)]

pub mod tick_normalizer;
pub mod feature_eng;
pub mod gt_score;
pub mod shared_mem_ipc;

// unsafe_ffi has its own allow attribute — it is the ONLY place unsafe is used
#[allow(unsafe_code)]
pub mod unsafe_ffi;

/// Re-export the primary public API at crate root
pub use tick_normalizer::{TickNormalizer, NormalizedTickRow};
pub use gt_score::{GtScore, GtScoreResult};
pub use feature_eng::FeaturePipeline;
