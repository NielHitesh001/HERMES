// =============================================================================
// FILE: rust_ingest/src/feature_eng.rs
// PROJECT: HERMES — Ultra-Low-Latency Quantitative Trading System
// PHASE: 3 — Feature Engineering for TFT Training
//
// Generates the feature matrix consumed by tft_model.py (Phase 4).
// All computation is lazy Polars — zero intermediate collects.
// =============================================================================

use anyhow::Result;
use polars::prelude::*;

pub struct FeaturePipeline;

impl FeaturePipeline {
    /// Build the complete TFT feature matrix from a normalised tick LazyFrame.
    ///
    /// Output schema (per tick):
    ///   [obi_20, obi_50, obi_100, vwap_fp, spread_fp, depth_ratio,
    ///    price_momentum_5, price_momentum_20, log_return_z1, log_return_z5,
    ///    symbol_index, exchange_timestamp_ns]
    pub fn build_tft_features(lf: LazyFrame) -> Result<LazyFrame> {
        let out = lf.with_columns([
            // Multi-scale OBI (short, medium, long)
            (when(col("side").eq(lit(0_u8)))
                .then(col("quantity"))
                .otherwise(-col("quantity")))
                .cast(DataType::Float64)
                .rolling_mean(RollingOptionsFixedWindow {
                    window_size: 20, min_periods: 1,
                    weights: None, center: false, fn_params: None,
                })
                .alias("obi_20"),

            (when(col("side").eq(lit(0_u8)))
                .then(col("quantity"))
                .otherwise(-col("quantity")))
                .cast(DataType::Float64)
                .rolling_mean(RollingOptionsFixedWindow {
                    window_size: 50, min_periods: 1,
                    weights: None, center: false, fn_params: None,
                })
                .alias("obi_50"),

            (when(col("side").eq(lit(0_u8)))
                .then(col("quantity"))
                .otherwise(-col("quantity")))
                .cast(DataType::Float64)
                .rolling_mean(RollingOptionsFixedWindow {
                    window_size: 100, min_periods: 1,
                    weights: None, center: false, fn_params: None,
                })
                .alias("obi_100"),

            // Depth ratio: bid depth / (bid + ask)
            (col("depth_bid").cast(DataType::Float64) /
             (col("depth_bid") + col("depth_ask") + lit(1_i64)).cast(DataType::Float64))
                .alias("depth_ratio"),

            // Price momentum (5-tick and 20-tick)
            (col("price").cast(DataType::Float64) /
             col("price").shift(5).cast(DataType::Float64) - lit(1.0_f64))
                .alias("price_momentum_5"),

            (col("price").cast(DataType::Float64) /
             col("price").shift(20).cast(DataType::Float64) - lit(1.0_f64))
                .alias("price_momentum_20"),

            // z-score normalised log returns (z=1 and z=5 horizons)
            col("log_return").alias("log_return_z1"),

            col("log_return")
                .rolling_sum(RollingOptionsFixedWindow {
                    window_size: 5, min_periods: 1,
                    weights: None, center: false, fn_params: None,
                })
                .alias("log_return_z5"),
        ])
        .select([
            col("exchange_timestamp_ns"),
            col("symbol_index"),
            col("obi_20"),
            col("obi_50"),
            col("obi_100"),
            col("vwap_fp"),
            col("spread_fp"),
            col("depth_ratio"),
            col("price_momentum_5"),
            col("price_momentum_20"),
            col("log_return_z1"),
            col("log_return_z5"),
        ])
        // Drop rows with nulls from warm-up windows
        .drop_nulls(None);

        Ok(out)
    }
}
