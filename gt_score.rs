// =============================================================================
// FILE: rust_ingest/src/gt_score.rs
// PROJECT: HERMES — Ultra-Low-Latency Quantitative Trading System
// PHASE: 3 — GT-Score Overfitting Metric
//
// FORMULA (CLAUDE.md §2.3):
//   GT_Score = μ · ln(z) · σ_dr²
//   Where:
//     μ     = mean log return
//     z     = number of independent bets (unique symbols/opportunities)
//     σ_dr² = variance of the drawdown ratio across rolling windows
//
// A model is REJECTED if GT_Score < threshold (configured in CLAUDE.md).
// =============================================================================

use anyhow::{bail, Result};
use serde::{Deserialize, Serialize};
use statrs::statistics::Statistics;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GtScoreResult {
    /// The scalar GT-Score value
    pub score: f64,
    /// Mean log return (μ)
    pub mean_return: f64,
    /// Independent bets count (z)
    pub independent_bets: usize,
    /// Drawdown ratio variance (σ_dr²)
    pub drawdown_variance: f64,
    /// Number of return observations
    pub sample_size: usize,
}

pub struct GtScore;

impl GtScore {
    /// Compute GT-Score from a slice of log returns and bet count z.
    ///
    /// Returns Err if sample is too small to produce meaningful statistics.
    pub fn compute(log_returns: &[f64], z: usize) -> Result<GtScoreResult> {
        if log_returns.len() < 30 {
            bail!("GT-Score requires ≥30 return observations, got {}", log_returns.len());
        }
        if z == 0 {
            bail!("Independent bets z must be > 0");
        }

        let returns_vec: Vec<f64> = log_returns.to_vec();

        // μ: mean log return
        let mu = returns_vec.mean();

        // σ_dr²: drawdown ratio variance
        // Drawdown ratio = max_drawdown_in_window / peak_in_window
        // We use 20-sample rolling windows, matching obi_window default.
        let drawdown_var = Self::drawdown_ratio_variance(log_returns, 20);

        // GT_Score = μ · ln(z) · σ_dr²
        let score = mu * (z as f64).ln() * drawdown_var;

        Ok(GtScoreResult {
            score,
            mean_return:     mu,
            independent_bets: z,
            drawdown_variance: drawdown_var,
            sample_size:     log_returns.len(),
        })
    }

    /// Compute variance of the drawdown ratio over rolling `window` windows.
    fn drawdown_ratio_variance(returns: &[f64], window: usize) -> f64 {
        if returns.len() < window { return 0.0; }

        let drawdown_ratios: Vec<f64> = returns
            .windows(window)
            .map(|w| {
                // Cumulative returns in this window
                let mut cum = 1.0_f64;
                let mut peak = 1.0_f64;
                let mut max_dd = 0.0_f64;

                for &r in w {
                    cum *= (r + 1.0).max(0.0);
                    if cum > peak { peak = cum; }
                    let dd = if peak > 0.0 { (peak - cum) / peak } else { 0.0 };
                    if dd > max_dd { max_dd = dd; }
                }
                max_dd
            })
            .collect();

        // σ_dr² = variance of drawdown ratios
        drawdown_ratios.variance()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn gt_score_positive_edge() {
        // Strongly positive returns, many bets → should produce positive score
        let returns: Vec<f64> = (0..1000).map(|i| 0.001 + (i as f64) * 1e-7).collect();
        let result = GtScore::compute(&returns, 50).unwrap();
        assert!(result.score > 0.0, "Expected positive GT-Score");
        assert!(result.mean_return > 0.0);
        assert_eq!(result.independent_bets, 50);
    }

    #[test]
    fn gt_score_rejects_small_sample() {
        let returns = vec![0.001; 10];
        assert!(GtScore::compute(&returns, 5).is_err());
    }

    #[test]
    fn gt_score_rejects_zero_bets() {
        let returns: Vec<f64> = vec![0.001; 100];
        assert!(GtScore::compute(&returns, 0).is_err());
    }
}
