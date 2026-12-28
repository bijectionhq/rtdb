//! Bounded retry of an operation a transient refusal interrupted.

use std::time::Duration;

use {rtdb_storage_encoding::budget::Fuel, rtdb_domain::pause::next_pause};

/// Pauses between attempts of an operation a transient refusal interrupted: each pause doubles from the first up to a
/// cap, and the retry is spent after a fixed number of pauses, so its caller returns the transient refusal instead of
/// spinning. Dropping the retrying future cancels it between attempts.
#[derive(Debug)]
pub(crate) struct Backoff {
    /// The last pause, if there was one.
    pause: Option<Duration>,
    pauses: Fuel,
}

impl Backoff {
    const FIRST: Duration = Duration::from_millis(2);
    const MAX: Duration = Duration::from_millis(200);
    const PAUSES: u64 = 32;

    pub(crate) fn new() -> Self {
        Self { pause: None, pauses: Fuel::new(Self::PAUSES) }
    }

    /// Pauses before the next attempt, or answers `false` once the retry is spent.
    pub(crate) async fn pause(&mut self, clock: &dyn bijection_effects::Monotonic) -> bool {
        if !self.pauses.burn() { return false; }
        let pause = next_pause(self.pause, Self::FIRST, Self::MAX);
        clock.sleep(pause).await;
        self.pause = Some(pause);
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
