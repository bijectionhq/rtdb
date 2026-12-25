use std::{future::Future, sync::Arc, time::Duration};

use logkeeper_contract::effects::{Monotonic, Tick};
use rtdb_effects::HeldSince;

use crate::error::{Error, LeaseCutoff, Result};

mod join;
mod verdict;

use join::{Ends, Join, join};

/// A reader's entitlement to begin provider requests for files its catalog references, until a cutoff.
/// Checked when each request is admitted; a request already admitted runs to completion.
pub struct ReadLease {
    cutoffs: Vec<Cutoff>,
}

#[derive(Clone)]
enum Cutoff {
    Clocked {
        deadline: i64,
        clock: Arc<dyn Fn() -> i64 + Send + Sync>,
    },
    Provider {
        deadline: Tick,
        since: HeldSince,
        monotonic: Arc<dyn Monotonic>,
    },
}

/// The time left until `deadline`, set at `since`, and the tick it runs out at: no later than `since` once it has.
fn provider_time_left(deadline: Tick, since: HeldSince, monotonic: &dyn Monotonic) -> (Duration, Tick) {
    let window = deadline.saturating_duration_since(since.tick());
    since.until(window, monotonic)
        .map_or((Duration::ZERO, since.tick().min(deadline)), |until| (until.saturating_duration_since(monotonic.now()), until))
}

/// Where a cutoff at `deadline`, set at `since`, ends on both readings of its clock. `start` is no later than `since`.
fn provider_ends(deadline: Tick, since: HeldSince, start: Tick) -> Ends {
    let window = deadline.saturating_duration_since(since.tick()).as_nanos();
    Ends {
        ticks: since.tick().saturating_duration_since(start).as_nanos() + window,
        counted: since.counted().map(|from| from.as_nanos() + window),
    }
}

impl Cutoff {
    fn remaining(&self) -> Duration {
        match self {
            Self::Clocked { deadline, clock } => Duration::from_micros(
                u64::try_from(i128::from(*deadline) - i128::from(clock())).unwrap_or_default(),
            ),
            Self::Provider { deadline, since, monotonic } => provider_time_left(*deadline, *since, monotonic.as_ref()).0,
        }
    }

    fn kind(&self) -> LeaseCutoff {
        match self {
            Self::Clocked { .. } => LeaseCutoff::Clocked,
            Self::Provider { .. } => LeaseCutoff::Provider,
        }
    }

    fn tighten(&mut self, other: &Self) -> bool {
        match (self, other) {
            (
                Self::Clocked { deadline, clock },
                Self::Clocked {
                    deadline: other,
                    clock: other_clock,
                },
            ) if Arc::ptr_eq(clock, other_clock) => {
                *deadline = (*deadline).min(*other);
                true
            }
            // Each keeps the suspend count of its own sample. Two that can end in either order both stay.
            (
                Self::Provider { deadline, since, monotonic },
                Self::Provider {
                    deadline: other_deadline,
                    since: other_since,
                    monotonic: other_clock,
                },
            ) if Arc::ptr_eq(monotonic, other_clock) => {
                let start = since.tick().min(other_since.tick());
                match join(&provider_ends(*deadline, *since, start), &provider_ends(*other_deadline, *other_since, start)) {
                    Join::Keep => true,
                    Join::Take => {
                        *deadline = *other_deadline;
                        *since = *other_since;
                        true
                    }
                    Join::Both => false,
                }
            }
            _ => false,
        }
    }
}

impl ReadLease {
    /// A lease that admits requests strictly before `deadline` on `clock`'s monotonic microseconds.
    pub fn new(deadline: i64, clock: Arc<dyn Fn() -> i64 + Send + Sync>) -> Self {
        Self {
            cutoffs: vec![Cutoff::Clocked { deadline, clock }],
        }
    }

    /// A provider's monotonic cutoff can shorten a serving view across clock origins. A host suspend from here on brings
    /// it nearer by the suspended time.
    pub fn until(deadline: Tick, monotonic: Arc<dyn Monotonic>) -> Self {
        let since = HeldSince::now(&monotonic);
        Self {
            cutoffs: vec![Cutoff::Provider { deadline, since, monotonic }],
        }
    }

    /// The monotonic cutoff of the provider lease with the least time remaining: its original one, less any suspend.
    pub fn provider_cutoff(&self) -> Option<Tick> {
        self.cutoffs
            .iter()
            .filter_map(|cutoff| match cutoff {
                Cutoff::Provider { deadline, since, monotonic } =>
                    Some(provider_time_left(*deadline, *since, monotonic.as_ref())),
                Cutoff::Clocked { .. } => None,
            })
            .min_by_key(|(remaining, _)| *remaining)
            .map(|(_, deadline)| deadline)
    }

    /// Converts the cutoffs to a local wakeup for work holding plaintext.
    pub fn local_cutoff(&self, monotonic: &dyn Monotonic) -> Result<Tick> {
        self.local_wakeup(monotonic).map(|(tick, _)| tick)
    }

    fn local_wakeup(&self, monotonic: &dyn Monotonic) -> Result<(Tick, LeaseCutoff)> {
        let sampled = monotonic.now();
        let (remaining, cutoff) = self.next_cutoff();
        if !verdict::admits(remaining.as_nanos()) {
            return Err(Error::ReadLeaseExpired { cutoff });
        }
        let tick = sampled
            .checked_add(remaining)
            .ok_or_else(|| Error::Closed("The read lease cutoff is unrepresentable".into()))?;
        Ok((tick, cutoff))
    }

    pub async fn run_before_cutoff<F: Future>(
        &self,
        monotonic: &dyn Monotonic,
        work: F,
    ) -> Result<F::Output> {
        let (wakeup, cutoff) = self.local_wakeup(monotonic)?;
        tokio::select! {
            biased;
            () = monotonic.sleep_until(wakeup) => Err(Error::ReadLeaseExpired { cutoff }),
            output = work => {
                // A single poll can run across a cutoff without yielding to the timer.
                self.check()?;
                Ok(output)
            }
        }
    }

    pub fn remaining(&self) -> Duration {
        self.next_cutoff().0
    }

    #[allow(clippy::expect_used, reason = "Each constructor gives one cutoff, and `earlier` only adds to them.")]
    fn next_cutoff(&self) -> (Duration, LeaseCutoff) {
        self.cutoffs
            .iter()
            .map(|cutoff| (cutoff.remaining(), cutoff.kind()))
            .min_by_key(|(remaining, _)| *remaining)
            .expect("every read lease has a cutoff")
    }

    /// The earlier of two leases; a query over several databases holds every one of them.
    pub fn earlier(self: Arc<Self>, other: Arc<Self>) -> Arc<Self> {
        if Arc::ptr_eq(&self, &other) {
            return self;
        }
        let mut cutoffs = self.cutoffs.clone();
        for other in &other.cutoffs {
            if !cutoffs.iter_mut().any(|cutoff| cutoff.tighten(other)) {
                cutoffs.push(other.clone());
            }
        }
        Arc::new(Self { cutoffs })
    }

    /// Classifies an overrun `MissingObject` as an expired read lease once the cutoff has passed.
    pub fn classify<T>(&self, result: Result<T>) -> Result<T> {
        match result {
            Err(Error::MissingObject(key)) => match self.check() {
                Ok(()) => Err(Error::MissingObject(key)),
                Err(expired) => Err(expired),
            },
            result => result,
        }
    }

    pub fn check(&self) -> Result<()> {
        let (remaining, cutoff) = self.next_cutoff();
        if !verdict::admits(remaining.as_nanos()) {
            return Err(Error::ReadLeaseExpired { cutoff });
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicI64, Ordering::Relaxed};

    #[test]
    fn the_combined_lease_checks_both_clock_origins() {
        let first = Arc::new(AtomicI64::new(0));
        let second = Arc::new(AtomicI64::new(900));
        let clock = |now: Arc<AtomicI64>| {
            Arc::new(move || now.load(Relaxed)) as Arc<dyn Fn() -> i64 + Send + Sync>
        };
        let lease = Arc::new(ReadLease::new(200, clock(first.clone())))
            .earlier(Arc::new(ReadLease::new(1_000, clock(second.clone()))));
        assert_eq!(lease.remaining(), Duration::from_micros(100));
        second.store(1_000, Relaxed);
        assert!(matches!(
            lease.check(),
            Err(Error::ReadLeaseExpired {
                cutoff: LeaseCutoff::Clocked
            })
        ));
    }

    struct OffsetClock(Duration);

    impl Monotonic for OffsetClock {
        fn now(&self) -> Tick {
            Tick::from_std((tokio::time::Instant::now()).into_std()) + self.0
        }
        fn sleep_until(&self, deadline: Tick) -> logkeeper_contract::effects::Pause<'_> {
            Box::pin(tokio::time::sleep_until(tokio::time::Instant::from_std((deadline - self.0).into_std())))
        }
        fn yield_now(&self) -> logkeeper_contract::effects::Pause<'_> {
            Box::pin(tokio::task::yield_now())
        }
        fn cooperate(&self) -> logkeeper_contract::effects::Pause<'_> {
            self.yield_now()
        }
    }

    #[test]
    fn a_suspend_brings_a_provider_cutoff_nearer_though_the_ticks_stopped() {
        struct Suspended(Tick, AtomicI64);

        impl Monotonic for Suspended {
            fn now(&self) -> Tick { self.0 }
            fn sleep_until(&self, _: Tick) -> logkeeper_contract::effects::Pause<'_> { Box::pin(std::future::pending()) }
            fn yield_now(&self) -> logkeeper_contract::effects::Pause<'_> { Box::pin(std::future::ready(())) }
            fn cooperate(&self) -> logkeeper_contract::effects::Pause<'_> { self.yield_now() }
            fn through_suspend(&self) -> Option<Duration> { u64::try_from(self.1.load(Relaxed)).ok().map(Duration::from_secs) }
        }

        let second = Duration::from_secs(1);
        let clock = Arc::new(Suspended(rtdb_effects::system::monotonic().now(), AtomicI64::new(5)));
        let lease = Arc::new(ReadLease::until(clock.0 + 30 * second, clock.clone()));
        assert_eq!(lease.remaining(), 30 * second);
        clock.1.store(25, Relaxed);
        assert_eq!(lease.remaining(), 10 * second);
        assert_eq!(lease.provider_cutoff(), Some(clock.0 + 10 * second));
        // A later lease with an earlier tick has more time left. Either can end first, so both stay.
        let later = Arc::new(ReadLease::until(clock.0 + 20 * second, clock.clone()));
        let both = later.earlier(Arc::clone(&lease));
        assert_eq!(both.remaining(), 10 * second);
        clock.1.store(35, Relaxed);
        assert!(lease.check().is_err() && both.check().is_err());
        clock.1.store(-1, Relaxed);
        assert!(both.check().is_err(), "a lost count leaves no time");
    }

    #[test]
    fn a_joined_lease_ends_with_the_first_of_the_two_though_the_clock_moves_between_two_looks() {
        /// Each look at the ticks finds the clock a second later.
        struct Moving(Tick, AtomicI64);

        impl Monotonic for Moving {
            fn now(&self) -> Tick { self.0 + Duration::from_secs(self.1.fetch_add(1, Relaxed).unsigned_abs()) }
            fn sleep_until(&self, _: Tick) -> logkeeper_contract::effects::Pause<'_> { Box::pin(std::future::pending()) }
            fn yield_now(&self) -> logkeeper_contract::effects::Pause<'_> { Box::pin(std::future::ready(())) }
            fn cooperate(&self) -> logkeeper_contract::effects::Pause<'_> { self.yield_now() }
        }

        let second = Duration::from_secs(1);
        let clock = Arc::new(Moving(rtdb_effects::system::monotonic().now(), AtomicI64::new(0)));
        let lease = |seconds| Arc::new(ReadLease::until(clock.0 + seconds * second, clock.clone()));
        for (ours, theirs) in [(100, 101), (101, 100)] {
            let joined = lease(ours).earlier(lease(theirs));
            assert_eq!(joined.provider_cutoff(), Some(clock.0 + 100 * second));
            assert_eq!(joined.cutoffs.len(), 1);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn completing_the_scan_at_a_secondary_cutoff_discards_the_result() {
        let local = Arc::new(OffsetClock(Duration::ZERO));
        let now = Arc::new(AtomicI64::new(0));
        let clock = Arc::clone(&now);
        let lease = Arc::new(ReadLease::until(local.now() + Duration::from_secs(10), local.clone()))
            .earlier(Arc::new(ReadLease::new(100, Arc::new(move || clock.load(Relaxed)))));
        let result = lease.run_before_cutoff(local.as_ref(), async {
            now.store(100, Relaxed);
            vec![1, 2]
        }).await;
        assert!(matches!(result, Err(Error::ReadLeaseExpired { cutoff: LeaseCutoff::Clocked })));
    }

    #[tokio::test(start_paused = true)]
    async fn the_earliest_provider_wakeup_keeps_its_cutoff_kind() {
        let local = Arc::new(OffsetClock(Duration::ZERO));
        let shifted = Arc::new(OffsetClock(Duration::from_secs(60)));
        let ten = Duration::from_secs(10);
        let one = Duration::from_secs(1);
        let early = shifted.now() + one;
        let lease = Arc::new(ReadLease::until(local.now() + ten, local.clone()))
            .earlier(Arc::new(ReadLease::until(early, shifted)));
        assert_eq!(lease.provider_cutoff(), Some(early));
        assert!(matches!(
            lease
                .run_before_cutoff(local.as_ref(), std::future::pending::<()>())
                .await,
            Err(Error::ReadLeaseExpired {
                cutoff: LeaseCutoff::Provider
            })
        ));
        assert_eq!(lease.remaining(), Duration::ZERO);
    }
}
