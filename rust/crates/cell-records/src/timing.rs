//! Clock conversions and bounds shared by cell records and their consumers.

use std::time::Duration;

use rtdb_store::register::Millis;

pub const RETRY_FOR: Duration = Duration::from_secs(24 * 3600);
pub const ACT_TIMEOUT: Duration = Duration::from_secs(120);

pub fn wall_millis(wall: &dyn rtdb_effects::WallClock) -> i64 {
    wall.now().as_millis().max(0)
}

pub fn millis(duration: Duration) -> Millis {
    i64::try_from(duration.as_millis()).unwrap_or(i64::MAX)
}

/// Safe durable receipt-watermark cutoff (`expired_through`) computed from a keeper-witnessed true-time lower bound
/// `safe_lower_millis`: subtracts both `retry_for` (`RETRY_FOR`) and `max_future_skew_millis` so no lifecycle receipt
/// key legally admitted under `check_receipt_admission` can be prematurely expired by a watermark advance.
pub fn receipt_watermark_cutoff(
    safe_lower_millis: i64,
    retry_for: Duration,
    max_future_skew_millis: i64,
) -> i64 {
    let skew = max_future_skew_millis.max(0);
    safe_lower_millis
        .saturating_sub(millis(retry_for))
        .saturating_sub(skew)
}

/// Computes the safe lifecycle-receipt watermark cutoff from a true-time-safe lower bound `safe_lower_millis` under
/// explicit X-7 `ClockBounds`: reserves `retry_for` plus `max(max_future_skew_millis, ceil(bounds.max_ahead_us / 1_000))`
/// so widened keeper ahead bounds never prematurely expire lifecycle receipts admitted under cross-node skew.
pub fn receipt_watermark_cutoff_for_bounds(
    safe_lower_millis: i64,
    retry_for: Duration,
    max_future_skew_millis: i64,
    bounds: logkeeper_contract::ClockBounds,
) -> i64 {
    let ahead_ms = i64::try_from(bounds.max_ahead_us.div_ceil(1_000)).unwrap_or(i64::MAX);
    receipt_watermark_cutoff(safe_lower_millis, retry_for, max_future_skew_millis.max(ahead_ms))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn receipt_watermark_cutoff_reserves_retry_window_and_future_skew() {
        let retry_ms = millis(RETRY_FOR);
        let skew_ms = 60_000;
        let now_ms = retry_ms + skew_ms + 5_000;
        assert_eq!(receipt_watermark_cutoff(now_ms, RETRY_FOR, skew_ms), 5_000);
        // Negative skew input clamps at zero instead of advancing the watermark forward.
        assert_eq!(receipt_watermark_cutoff(now_ms, RETRY_FOR, -10_000), skew_ms + 5_000);
    }
}
