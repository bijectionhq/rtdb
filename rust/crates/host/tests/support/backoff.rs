use std::time::Duration;

/// Retry only after a failed attempt. No timer is armed while the client is idle.
pub fn delay(initial_ms: u64, attempt: u64) -> Duration {
    Duration::from_millis(initial_ms.saturating_mul(1 << attempt.min(10)).min(1_000))
}
