use std::{future::Future, sync::Arc, time::Duration};

use rtdb_effects::{Monotonic, Tick};

use crate::error::{Error, LeaseCutoff, Result};

/// A request may begin only strictly before the deadline.
pub(crate) fn lease_admits(now: i64, deadline: i64) -> bool {
    now < deadline
}

/// A reader's entitlement to begin provider requests for files its catalog references, until a cutoff.
/// Checked when each request is admitted; a request already admitted runs to completion.
pub struct ReadLease {
    clocked: Option<ClockedCutoff>,
    provider: Option<ProviderCutoff>,
}

#[derive(Clone)]
struct ClockedCutoff {
    deadline: i64,
    clock: Arc<dyn Fn() -> i64 + Send + Sync>,
}

#[derive(Clone)]
struct ProviderCutoff {
    deadline: Tick,
    monotonic: Arc<dyn Monotonic>,
}

impl ProviderCutoff {
    fn remaining(&self) -> Duration {
        self.deadline.saturating_duration_since(self.monotonic.now())
    }

    fn is_live(&self) -> bool {
        self.monotonic.now() < self.deadline
    }
}

impl ReadLease {
    /// A lease that admits requests strictly before `deadline` on `clock`'s monotonic microseconds.
    pub fn new(deadline: i64, clock: Arc<dyn Fn() -> i64 + Send + Sync>) -> Self {
        Self { clocked: Some(ClockedCutoff { deadline, clock }), provider: None }
    }

    /// A provider's monotonic cutoff can shorten a serving view across clock origins.
    pub fn until(deadline: Tick, monotonic: Arc<dyn Monotonic>) -> Self {
        Self { clocked: None, provider: Some(ProviderCutoff { deadline, monotonic }) }
    }

    /// The provider's original monotonic cutoff, if this lease carries one.
    pub fn provider_cutoff(&self) -> Option<Tick> {
        self.provider.as_ref().map(|cutoff| cutoff.deadline)
    }

    /// Converts both cutoffs to a local wakeup for work holding plaintext.
    pub fn local_cutoff(&self, monotonic: &dyn Monotonic) -> Result<Tick> {
        self.check()?;
        let sampled = monotonic.now();
        sampled
            .checked_add(self.remaining())
            .ok_or_else(|| Error::Closed("The read lease cutoff is unrepresentable".into()))
    }

    pub async fn run_before_cutoff<F: Future>(
        &self,
        monotonic: &dyn Monotonic,
        work: F,
    ) -> Result<F::Output> {
        let cutoff = self.local_cutoff(monotonic)?;
        tokio::select! {
            biased;
            output = work => Ok(output),
            () = monotonic.sleep_until(cutoff) => Err(
                self.check().err().unwrap_or(Error::ReadLeaseExpired { cutoff: LeaseCutoff::Clocked })
            ),
        }
    }

    pub fn remaining(&self) -> Duration {
        let clocked = self.clocked.as_ref().map_or(Duration::MAX, |cutoff| {
            Duration::from_micros(
                u64::try_from(cutoff.deadline.saturating_sub((cutoff.clock)())).unwrap_or_default(),
            )
        });
        self.provider.as_ref().map_or(clocked, |cutoff| clocked.min(cutoff.remaining()))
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
        let provider = match (&self.provider, &other.provider) {
            (Some(mine), Some(theirs)) if theirs.deadline < mine.deadline => Some(theirs.clone()),
            (mine, theirs) => mine.clone().or_else(|| theirs.clone()),
        };
        Arc::new(Self { clocked, provider })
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
        if !self.clocked.as_ref().is_none_or(|cutoff| lease_admits((cutoff.clock)(), cutoff.deadline)) {
            return Err(Error::ReadLeaseExpired { cutoff: LeaseCutoff::Clocked });
        }
        if !self.provider.as_ref().is_none_or(ProviderCutoff::is_live) {
            return Err(Error::ReadLeaseExpired { cutoff: LeaseCutoff::Provider });
        }
        Ok(())
    }
}
