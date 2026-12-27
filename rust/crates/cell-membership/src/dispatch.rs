//! A monotonic cutoff shared by membership lookups and lifecycle dispatch.

use std::{sync::Arc, time::Duration};

use bijection_effects::{Monotonic, Tick};

#[path = "dispatch_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod dispatch_step;

/// Carry the timeline with the cutoff so probes, retries and their caller spend the same budget.
#[derive(Clone)]
pub struct DispatchBudget {
    clock: Arc<dyn Monotonic>,
    deadline: Tick,
}

impl DispatchBudget {
    pub fn standard(clock: &Arc<dyn Monotonic>) -> Self {
        Self::within(clock, rtdb_cell_registers::timing::ACT_TIMEOUT)
    }

    pub fn within(clock: &Arc<dyn Monotonic>, duration: Duration) -> Self {
        Self::until(clock, clock.now() + duration)
    }

    pub fn until(clock: &Arc<dyn Monotonic>, deadline: Tick) -> Self {
        Self { clock: Arc::clone(clock), deadline }
    }

    /// This budget, or `duration` from now where that is less.
    pub fn capped(&self, duration: Duration) -> Self {
        Self::until(&self.clock, self.deadline.min(self.clock.now() + duration))
    }

    pub(crate) fn register_deadline(&self) -> rtdb_cell_registers::timing::ReadBefore<'_> {
        rtdb_cell_registers::timing::ReadBefore::new(self.clock.as_ref(), self.deadline)
    }

    pub fn expired(&self) -> bool { dispatch_step::is_spent(self.clock.now().cmp(&self.deadline)) }

    pub async fn elapsed(&self) { self.clock.sleep_until(self.deadline).await }

    pub async fn run<T>(&self, work: impl std::future::Future<Output = T>) -> Option<T> {
        if self.expired() { return None; }
        let result = tokio::select! {
            biased;
            () = self.elapsed() => return None,
            result = work => result,
        };
        (!self.expired()).then_some(result)
    }

    pub async fn retry_after(&self, delay: Duration) -> bool {
        let now = self.clock.now();
        if now >= self.deadline { return false; }
        self.clock.sleep_until(now + delay.min(self.deadline - now)).await;
        !self.expired()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_effects::deterministic::{DeterministicEffects, FaultPlan, Seed};

    #[test]
    fn membership_and_successive_retry_delays_spend_the_same_dispatch_budget() {
        let runtime = DeterministicEffects::new(Seed(31), FaultPlan::empty()).unwrap();
        let effects = runtime.effects();
        let clock = effects.monotonic();
        runtime.block_on(async {
            let deadline = clock.now() + Duration::from_secs(10);
            let budget = DispatchBudget::until(clock, deadline);
            assert!(budget.run(clock.sleep(Duration::from_secs(3))).await.is_some());
            assert!(budget.retry_after(Duration::from_secs(4)).await);
            assert!(!budget.retry_after(Duration::from_secs(4)).await);
            assert_eq!(clock.now(), deadline);
            let refused: Option<()> = budget.run(async { panic!("a new attempt started at the cutoff") }).await;
            assert!(refused.is_none());
        });
    }

    #[tokio::test(start_paused = true)]
    async fn completion_at_the_capped_deadline_cannot_extend_the_caller_budget() {
        let clock = rtdb_effects::system::monotonic();
        let budget = DispatchBudget::within(&clock, Duration::from_secs(2));
        let short = budget.capped(Duration::from_secs(1));
        assert!(short.run(clock.sleep_until(short.deadline)).await.is_none());
        assert!(!budget.expired());
        assert_eq!(budget.capped(Duration::from_secs(5)).deadline, budget.deadline);
    }
}
