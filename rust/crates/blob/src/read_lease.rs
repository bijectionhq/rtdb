use std::{sync::Arc, time::Duration};

use bijection_effects::{Monotonic, Tick};
use rtdb_effects::HeldSince;

use rtdb_unit_contract::error::{Error, LeaseCutoff, Result};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod join;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod lease_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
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

/// The time left until `deadline`, set at `since`.
fn provider_time_left(deadline: Tick, since: HeldSince, monotonic: &dyn Monotonic) -> Duration {
    let window = deadline.saturating_duration_since(since.tick());
    since.until(window, monotonic).map_or(Duration::ZERO, |until| until.saturating_duration_since(monotonic.now()))
}

/// Where a cutoff at `deadline`, set at `since`, ends on both readings of its clock. `start` is no later than `since`.
fn provider_ends(deadline: Tick, since: HeldSince, start: Tick) -> Ends {
    let window = deadline.saturating_duration_since(since.tick()).as_nanos();
    Ends {
        ticks: lease_step::window_end(since.tick().saturating_duration_since(start).as_nanos(), window),
        counted: lease_step::counted_end(since.counted().map(|from| from.as_nanos()), window),
    }
}

/// Joins two cutoffs of one clock, and answers no for two clocks.
fn tighten_clocked(same_clock: bool, deadline: &mut i64, other: i64) -> bool {
    let Some(joined) = lease_step::joined_deadline(same_clock, *deadline, other) else { return false };
    *deadline = joined;
    true
}

/// Joins two cutoffs of one provider clock. Each keeps the suspend count of its own sample. Two that can end in either
/// order, or that are on two clocks, both stay, and then it answers no.
fn tighten_provider(
    same_clock: bool, (deadline, since): (&mut Tick, &mut HeldSince), (other_deadline, other_since): (Tick, HeldSince),
) -> bool {
    if !same_clock { return false; }
    let start = since.tick().min(other_since.tick());
    match join(&provider_ends(*deadline, *since, start), &provider_ends(other_deadline, other_since, start)) {
        Join::Keep => true,
        Join::Take => {
            *deadline = other_deadline;
            *since = other_since;
            true
        }
        Join::Both => false,
    }
}

impl Cutoff {
    fn remaining(&self) -> Duration {
        match self {
            Self::Clocked { deadline, clock } => Duration::from_micros(lease_step::micros_left(*deadline, clock())),
            Self::Provider { deadline, since, monotonic } => provider_time_left(*deadline, *since, monotonic.as_ref()),
        }
    }

    fn kind(&self) -> LeaseCutoff {
        match self {
            Self::Clocked { .. } => LeaseCutoff::Clocked,
            Self::Provider { .. } => LeaseCutoff::Provider,
        }
    }

    /// Every cutoff of a joined lease holds: one that tightens none of `cutoffs` stays beside them.
    fn join_into(cutoffs: &mut Vec<Self>, other: &Self) {
        if !cutoffs.iter_mut().any(|cutoff| cutoff.tighten(other)) { cutoffs.push(other.clone()); }
    }

    fn tighten(&mut self, other: &Self) -> bool {
        match (self, other) {
            (Self::Clocked { deadline, clock }, Self::Clocked { deadline: other, clock: other_clock }) =>
                tighten_clocked(Arc::ptr_eq(clock, other_clock), deadline, *other),
            (Self::Provider { deadline, since, monotonic },
                Self::Provider { deadline: other, since: other_since, monotonic: other_clock }) =>
                tighten_provider(Arc::ptr_eq(monotonic, other_clock), (deadline, since), (*other, *other_since)),
            (Self::Clocked { .. }, Self::Provider { .. }) | (Self::Provider { .. }, Self::Clocked { .. }) => false,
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

    pub fn remaining(&self) -> Duration {
        self.next_cutoff().0
    }

    #[allow(clippy::expect_used, reason = "Each constructor gives one cutoff, and `earlier` only adds to them.")]
    fn next_cutoff(&self) -> (Duration, LeaseCutoff) {
        self.cutoffs
            .iter()
            .map(|cutoff| (cutoff.remaining(), cutoff.kind()))
            .reduce(|held, next| if lease_step::ends_sooner(next.0.as_nanos(), held.0.as_nanos()) { next } else { held })
            .expect("every read lease has a cutoff")
    }

    /// The earlier of two leases; a query over several databases holds every one of them.
    pub fn earlier(self: Arc<Self>, other: Arc<Self>) -> Arc<Self> {
        if Arc::ptr_eq(&self, &other) {
            return self;
        }
        let mut cutoffs = self.cutoffs.clone();
        for other in &other.cutoffs { Cutoff::join_into(&mut cutoffs, other); }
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
        fn sleep_until(&self, deadline: Tick) -> bijection_effects::Pause<'_> {
            Box::pin(tokio::time::sleep_until(tokio::time::Instant::from_std((deadline - self.0).into_std())))
        }
        fn yield_now(&self) -> bijection_effects::Pause<'_> {
            Box::pin(tokio::task::yield_now())
        }
        fn cooperate(&self) -> bijection_effects::Pause<'_> {
            self.yield_now()
        }
    }

    #[test]
    fn a_suspend_brings_a_provider_cutoff_nearer_though_the_ticks_stopped() {
        struct Suspended(Tick, AtomicI64);

        impl Monotonic for Suspended {
            fn now(&self) -> Tick { self.0 }
            fn sleep_until(&self, _: Tick) -> bijection_effects::Pause<'_> { Box::pin(std::future::pending()) }
            fn yield_now(&self) -> bijection_effects::Pause<'_> { Box::pin(std::future::ready(())) }
            fn cooperate(&self) -> bijection_effects::Pause<'_> { self.yield_now() }
            fn through_suspend(&self) -> Option<Duration> { u64::try_from(self.1.load(Relaxed)).ok().map(Duration::from_secs) }
        }

        let second = Duration::from_secs(1);
        let clock = Arc::new(Suspended(rtdb_effects::system::monotonic().now(), AtomicI64::new(5)));
        let lease = Arc::new(ReadLease::until(clock.0 + 30 * second, clock.clone()));
        assert_eq!(lease.remaining(), 30 * second);
        clock.1.store(25, Relaxed);
        assert_eq!(lease.remaining(), 10 * second);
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
            fn sleep_until(&self, _: Tick) -> bijection_effects::Pause<'_> { Box::pin(std::future::pending()) }
            fn yield_now(&self) -> bijection_effects::Pause<'_> { Box::pin(std::future::ready(())) }
            fn cooperate(&self) -> bijection_effects::Pause<'_> { self.yield_now() }
        }

        let second = Duration::from_secs(1);
        let clock = Arc::new(Moving(rtdb_effects::system::monotonic().now(), AtomicI64::new(0)));
        let lease = |seconds| Arc::new(ReadLease::until(clock.0 + seconds * second, clock.clone()));
        for (ours, theirs) in [(100, 101), (101, 100)] {
            let joined = lease(ours).earlier(lease(theirs));
            let [Cutoff::Provider { deadline, .. }] = joined.cutoffs.as_slice() else { panic!("one cutoff stays of two on one clock") };
            assert_eq!(*deadline, clock.0 + 100 * second);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn the_earliest_provider_keeps_its_cutoff_on_its_own_clock() {
        let local = Arc::new(OffsetClock(Duration::ZERO));
        let shifted = Arc::new(OffsetClock(Duration::from_secs(60)));
        let one = Duration::from_secs(1);
        let lease = Arc::new(ReadLease::until(local.now() + 10 * one, local.clone()))
            .earlier(Arc::new(ReadLease::until(shifted.now() + one, shifted)));
        assert_eq!(lease.remaining(), one);
        tokio::time::advance(one).await;
        assert!(matches!(lease.check(), Err(Error::ReadLeaseExpired { cutoff: LeaseCutoff::Provider })));
        assert_eq!(lease.remaining(), Duration::ZERO);
    }
}
