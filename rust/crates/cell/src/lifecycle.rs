//! Database lifecycle admission ([`desk::LifecycleDesk`]), execution ([`acts::LifecycleActs`]),
//! and node head authority ([`pool_heads::PoolHeads`] + [`seats::Seats`] via [`node_heads::NodeHeads`])
//! (Pass C §1.2–§1.3, §3.2–§3.3).

use std::sync::Arc;
use std::time::Duration;
use tokio::time::Instant;

use rtdb_store::register::Millis;

use super::PoolLogs;

pub mod acts;
pub mod desk;
pub mod extension;
pub(crate) mod move_fence;
pub mod node_heads;
pub mod pool_heads;
pub mod receipt_step;
pub mod region_recovery;
pub mod restore_points;
pub mod seats;

pub(crate) use seats::{keep_parked_fence, keep_parked_seal, sealed_at_park};

/// A lifecycle caller's monotonic cutoff for membership, dispatch and retries.
#[derive(Clone, Copy)]
pub struct DispatchBudget {
    deadline: Instant,
}

impl DispatchBudget {
    pub(crate) fn standard() -> Self {
        Self { deadline: Instant::now() + crate::control::ACT_TIMEOUT }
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

pub(crate) fn dispatch_unavailable() -> rtdb_value::error::Anomaly {
    rtdb_value::error::Anomaly::from_code(crate::errors::NO_NODE, "No serving node answered within the lifecycle deadline")
}

/// How long a create or fork may take before its timer ends what it left, and how far ahead an awake cover fires.
#[derive(Clone, Copy, Debug)]
pub struct Timing {
    /// Unbound and unattached fork reservations expire after this window.
    pub bind: Duration,
    /// An `awake` cover fires this long after a wake; its writer refreshes while live.
    pub awake: Duration,
}

impl Default for Timing {
    fn default() -> Self {
        Self { bind: Duration::from_secs(300), awake: Duration::from_secs(300) }
    }
}

pub struct LifecycleLogs {
    pub pools: Arc<dyn PoolLogs>,
    pub parent_roots: Option<Arc<rtdb_fold_persisted::durable_roots::ParentRoots>>,
}

pub fn millis(duration: Duration) -> Millis {
    i64::try_from(duration.as_millis()).unwrap_or(i64::MAX)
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

