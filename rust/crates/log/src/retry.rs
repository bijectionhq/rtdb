//! Bounded retry of an operation a transient refusal interrupted.

use std::time::Duration;

/// Pauses between attempts of an operation a transient refusal interrupted: each pause doubles from the first up to a
/// cap, and the retry is spent after a fixed number of pauses, so its caller returns the transient refusal instead of
/// spinning. Dropping the retrying future cancels it between attempts.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Backoff {
    pause: Duration,
    left: u32,
}

impl Backoff {
    const FIRST: Duration = Duration::from_millis(2);
    const MAX: Duration = Duration::from_millis(200);
    const PAUSES: u32 = 32;

    pub(crate) const fn new() -> Self {
        Self { pause: Self::FIRST, left: Self::PAUSES }
    }

    /// Pauses before the next attempt, or answers `false` once the retry is spent.
    pub(crate) async fn pause(&mut self, clock: &dyn logkeeper_contract::effects::Monotonic) -> bool {
        let Some(left) = self.left.checked_sub(1) else { return false };
        self.left = left;
        clock.sleep(self.pause).await;
        self.pause = self.pause.saturating_mul(2).min(Self::MAX);
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn a_retry_pauses_with_capped_doubling_and_then_is_spent() {
        let clock = rtdb_effects::system::monotonic();
        let start = tokio::time::Instant::now();
        let mut backoff = Backoff::new();
        let mut pauses = 0;
        while backoff.pause(clock.as_ref()).await {
            pauses += 1;
        }
        assert_eq!(pauses, Backoff::PAUSES);
        assert_eq!(start.elapsed(), Duration::from_millis(2 + 4 + 8 + 16 + 32 + 64 + 128 + 25 * 200));
        assert!(!backoff.pause(clock.as_ref()).await);
        assert_eq!(start.elapsed(), Duration::from_millis(2 + 4 + 8 + 16 + 32 + 64 + 128 + 25 * 200));
    }
}
