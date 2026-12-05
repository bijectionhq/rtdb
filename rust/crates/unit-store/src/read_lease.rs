use std::{future::Future, sync::Arc, time::{Duration, Instant}};

use rtdb_budget::runtime::HostClock;

use rtdb_store::error::{Error, LeaseCutoff, Result};

/// A request may begin only strictly before the deadline.
pub(crate) fn lease_admits(now: i64, deadline: i64) -> bool {
    now < deadline
}

/// A reader's entitlement to begin provider requests for files its catalog references, until a cutoff.
/// Checked when each request is admitted; a request already admitted runs to completion.
/// Collection never waits for a lease: it bounds work that holds plaintext or a provider's grant, not file retention.
pub struct ReadLease {
    clocked: Option<ClockedCutoff>,
    provider: Option<ProviderCutoff>,
}

/// A cutoff on a monotonic clock the caller supplies, such as the node's, so simulated time can drive it.
#[derive(Clone)]
struct ClockedCutoff {
    deadline: i64,
    clock: Arc<dyn Fn() -> i64 + Send + Sync>,
}

#[derive(Clone, Copy)]
struct ProviderCutoff {
    deadline: Instant,
    clock: &'static dyn HostClock,
}

impl ProviderCutoff {
    fn remaining(self) -> Duration {
        self.deadline.saturating_duration_since(self.clock.runtime_now())
    }

    fn is_live(self) -> bool {
        self.clock.runtime_now() < self.deadline
    }
}

impl ReadLease {
    /// A lease that admits requests strictly before `deadline` on `clock`'s monotonic microseconds.
    pub fn new(deadline: i64, clock: Arc<dyn Fn() -> i64 + Send + Sync>) -> Self {
        Self { clocked: Some(ClockedCutoff { deadline, clock }), provider: None }
    }

    /// A provider's monotonic cutoff can shorten a serving view across clock origins.
    pub fn until(deadline: Instant, clock: &'static dyn HostClock) -> Self {
        Self { clocked: None, provider: Some(ProviderCutoff { deadline, clock }) }
    }

    /// The provider's original monotonic cutoff, if this lease carries one.
    pub fn provider_cutoff(&self) -> Option<Instant> { self.provider.map(|cutoff| cutoff.deadline) }

    /// Converts both cutoffs to a local wakeup for work holding plaintext.
    pub fn local_cutoff(&self, clock: &dyn HostClock) -> Result<Instant> {
        self.check()?;
        let sampled = clock.runtime_now();
        sampled.checked_add(self.remaining()).ok_or_else(|| Error::Closed("The read lease cutoff is unrepresentable".into()))
    }

    pub async fn run_before_cutoff<F: Future>(&self, clock: &dyn HostClock, work: F) -> Result<F::Output> {
        let cutoff = tokio::time::Instant::from_std(self.local_cutoff(clock)?);
        tokio::time::timeout_at(cutoff, work).await.map_err(|_| {
            self.check().err().unwrap_or(Error::ReadLeaseExpired { cutoff: LeaseCutoff::Clocked })
        })
    }

    pub(crate) fn remaining(&self) -> Duration {
        let clocked = self.clocked.as_ref().map_or(Duration::MAX, |cutoff| {
            Duration::from_micros(u64::try_from(cutoff.deadline.saturating_sub((cutoff.clock)())).unwrap_or_default())
        });
        self.provider.map_or(clocked, |cutoff| clocked.min(cutoff.remaining()))
    }

    /// The earlier of two leases; a query over several databases holds every one of them.
    pub fn earlier(self: Arc<Self>, other: Arc<Self>) -> Arc<Self> {
        if Arc::ptr_eq(&self, &other) {
            return self;
        }
        let clocked = match (&self.clocked, &other.clocked) {
            (Some(mine), Some(theirs)) if mine.deadline <= theirs.deadline => Some(mine.clone()),
            (_, Some(theirs)) => Some(theirs.clone()),
            (mine, None) => mine.clone(),
        };
        let provider = match (self.provider, other.provider) {
            (Some(mine), Some(theirs)) if theirs.deadline < mine.deadline => Some(theirs),
            (mine, theirs) => mine.or(theirs),
        };
        Arc::new(Self { clocked, provider })
    }

    /// A request admitted in time may still find its object gone if it ran past the cutoff.
    /// Objects are immutable, so an overrun can only fail; it then reports the expired lease.
    pub fn classify<T>(&self, result: Result<T>) -> Result<T> {
        match result {
            Err(Error::MissingObject(key)) => match self.check() {
                Ok(()) => Err(Error::MissingObject(key)),
                Err(expired) => Err(expired),
            },
            result => result,
        }
    }

    /// - Errors: [`Error::ReadLeaseExpired`] at or after either cutoff, naming the one that passed.
    pub fn check(&self) -> Result<()> {
        if !self.clocked.as_ref().is_none_or(|cutoff| lease_admits((cutoff.clock)(), cutoff.deadline)) {
            return Err(Error::ReadLeaseExpired { cutoff: LeaseCutoff::Clocked });
        }
        if !self.provider.is_none_or(ProviderCutoff::is_live) {
            return Err(Error::ReadLeaseExpired { cutoff: LeaseCutoff::Provider });
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicI64, Ordering};
    use crate::IoRegion;

    fn lease(deadline: i64, now: &Arc<AtomicI64>) -> Arc<ReadLease> {
        let now = Arc::clone(now);
        Arc::new(ReadLease::new(deadline, Arc::new(move || now.load(Ordering::SeqCst))))
    }

    #[tokio::test]
    async fn a_request_begins_only_strictly_before_the_deadline() {
        let now = Arc::new(AtomicI64::new(9));
        let region = IoRegion::new();
        let admitted = IoRegion::leased(Some(lease(10, &now)), region.run_blocking(|| Ok(1))).await;
        assert_eq!(admitted.unwrap(), 1);
        now.store(10, Ordering::SeqCst);
        let refused = IoRegion::leased(Some(lease(10, &now)), region.run_blocking(|| Ok(1))).await;
        assert!(matches!(refused, Err(Error::ReadLeaseExpired { cutoff: LeaseCutoff::Clocked })));
    }

    #[tokio::test]
    async fn a_request_that_overruns_its_lease_reports_the_expiry_rather_than_the_missing_object() {
        let now = Arc::new(AtomicI64::new(0));
        let region = IoRegion::new();
        let overrun = { let now = Arc::clone(&now); move || { now.store(20, Ordering::SeqCst); Err::<(), _>(Error::MissingObject("trie".into())) } };
        let result = IoRegion::leased(Some(lease(10, &now)), region.run_blocking(overrun)).await;
        assert!(matches!(result, Err(Error::ReadLeaseExpired { cutoff: LeaseCutoff::Clocked })));
        now.store(0, Ordering::SeqCst);
        let within = IoRegion::leased(Some(lease(10, &now)), region.run_blocking(|| Err::<(), _>(Error::MissingObject("trie".into())))).await;
        assert!(matches!(within, Err(Error::MissingObject(_))), "a missing object within the lease is a violation, not an expiry");
    }

    #[tokio::test]
    async fn a_nested_lease_narrows_the_enclosing_one() {
        let now = Arc::new(AtomicI64::new(15));
        let region = IoRegion::new();
        let inner = lease(100, &now);
        let result = IoRegion::leased(Some(lease(10, &now)), async { IoRegion::leased(Some(inner), region.run_blocking(|| Ok(()))).await }).await;
        assert!(matches!(result, Err(Error::ReadLeaseExpired { cutoff: LeaseCutoff::Clocked })));
    }

    #[test]
    fn clocked_and_provider_cutoffs_both_survive_nested_admission() {
        let now = Arc::new(AtomicI64::new(8_000_000_000));
        let clocked = lease(8_000_000_010, &now);
        let provider = Arc::new(ReadLease::until((tokio::time::Instant::now() + Duration::from_secs(60)).into_std(), &rtdb_testkit::TestHostClock));
        let combined = provider.earlier(clocked.clone());
        assert!(combined.provider_cutoff().is_some());
        assert!(combined.remaining() <= Duration::from_micros(10));
        now.store(8_000_000_011, Ordering::SeqCst);
        assert!(matches!(combined.check(), Err(Error::ReadLeaseExpired { cutoff: LeaseCutoff::Clocked })));
        now.store(8_000_000_000, Ordering::SeqCst);
        let expired_provider = Arc::new(ReadLease::until(tokio::time::Instant::now().into_std(), &rtdb_testkit::TestHostClock));
        let combined = clocked.earlier(expired_provider);
        assert!(combined.remaining().is_zero());
        assert!(matches!(combined.check(), Err(Error::ReadLeaseExpired { cutoff: LeaseCutoff::Provider })), "an expired provider lease raises the typed expiry");
    }

    #[tokio::test(start_paused = true)]
    async fn a_provider_lease_expires_on_the_runtime_clock() {
        let lease = ReadLease::until((tokio::time::Instant::now() + Duration::from_secs(5)).into_std(), &rtdb_testkit::TestHostClock);
        assert!(lease.check().is_ok());
        assert_eq!(lease.remaining(), Duration::from_secs(5));
        tokio::time::advance(Duration::from_secs(5)).await;
        assert!(matches!(lease.check(), Err(Error::ReadLeaseExpired { cutoff: LeaseCutoff::Provider })));
    }

    #[tokio::test(start_paused = true)]
    async fn a_provider_cutoff_drops_pending_work_with_typed_expiry() {
        let clock = &rtdb_testkit::TestHostClock;
        let cutoff = (tokio::time::Instant::now() + Duration::from_secs(5)).into_std();
        let lease = ReadLease::until(cutoff, clock);
        let work = std::future::pending::<()>();
        let error = lease.run_before_cutoff(clock, work).await.unwrap_err();
        assert!(matches!(error, Error::ReadLeaseExpired { cutoff: LeaseCutoff::Provider }));
    }

    #[test]
    fn an_expired_clocked_lease_reports_the_read_expiry_kind() {
        let anomaly = rtdb_value::error::Anomaly::from(Error::ReadLeaseExpired { cutoff: LeaseCutoff::Clocked });
        assert_eq!(anomaly.kind, Some(rtdb_value::error::AnomalyKind::ReadExpired));
        assert_eq!(anomaly.code, "rtdb.storage/read-lease-expired");
        // A provider withdrawing its serving view closes the read, which a placed session replays elsewhere.
        let anomaly = rtdb_value::error::Anomaly::from(Error::ReadLeaseExpired { cutoff: LeaseCutoff::Provider });
        assert_eq!(anomaly.code, "rtdb.storage/closed");
    }
}
