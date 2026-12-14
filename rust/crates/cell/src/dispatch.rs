//! A monotonic cutoff shared by membership lookups and lifecycle dispatch.

use std::time::Duration;
use tokio::time::Instant;

/// A lifecycle caller's monotonic cutoff for membership, dispatch and retries.
#[derive(Clone, Copy)]
pub struct DispatchBudget {
    deadline: Instant,
}

impl DispatchBudget {
    pub(crate) fn standard() -> Self {
        Self { deadline: Instant::now() + crate::timing::ACT_TIMEOUT }
    }

    pub fn until(deadline: Instant) -> Self { Self { deadline } }

    pub fn deadline(self) -> Instant { self.deadline }

    pub(crate) fn expired(self) -> bool { Instant::now() >= self.deadline }

    pub(crate) async fn run<T>(self, work: impl std::future::Future<Output = T>) -> Option<T> {
        if self.expired() { return None; }
        let result = tokio::select! {
            biased;
            _ = tokio::time::sleep_until(self.deadline) => return None,
            result = work => result,
        };
        (!self.expired()).then_some(result)
    }

    pub(crate) async fn retry_after(self, delay: Duration) -> bool {
        let now = Instant::now();
        if now >= self.deadline { return false; }
        tokio::time::sleep_until(now + delay.min(self.deadline - now)).await;
        !self.expired()
    }
}

#[cfg(test)]
#[tokio::test(start_paused = true)]
async fn membership_and_successive_retry_delays_spend_the_same_dispatch_budget() {
    let deadline = Instant::now() + Duration::from_secs(10);
    let budget = DispatchBudget::until(deadline);
    assert!(budget.run(tokio::time::sleep(Duration::from_secs(3))).await.is_some());
    assert!(budget.retry_after(Duration::from_secs(4)).await);
    assert!(!budget.retry_after(Duration::from_secs(4)).await);
    assert_eq!(Instant::now(), deadline);
    let refused: Option<()> = budget.run(async { panic!("a new attempt started at the cutoff") }).await;
    assert!(refused.is_none());
}

