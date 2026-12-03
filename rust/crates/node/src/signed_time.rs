use std::sync::Arc;

use async_trait::async_trait;
use rtdb_tx::transact::funding_unsupported;
use rtdb_types::{Anomaly, AnomalyCategory, Result, TimedJournalCutoff, Timestamp};

/// A time interval the keepers signed: the true time of the stamp lies within `[lower, upper]`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SignedTime {
    pub lower: Timestamp,
    pub upper: Timestamp,
}

#[async_trait]
pub trait StampSource: Send + Sync {
    async fn stamp(&self) -> Result<SignedTime>;
}

/// Signed time from `f + 1` members of the keepers' ensemble, each stamp over a fresh challenge.
pub struct KeeperStamps(pub rtdb_stream_journal::Keepers);

#[async_trait]
impl StampSource for KeeperStamps {
    async fn stamp(&self) -> Result<SignedTime> {
        let mut challenge = [0; 32];
        ring::rand::SecureRandom::fill(&ring::rand::SystemRandom::new(), &mut challenge)
            .map_err(|_| Anomaly::fault("rtdb.clock/challenge", "Could not draw a stamp challenge"))?;
        let stamps = self.0.stamp(challenge).await.map_err(|error| {
            Anomaly::new(AnomalyCategory::Unavailable, "rtdb.clock/unavailable", format!("No signed time: {error:?}"))
        })?;
        let (lower, upper) = stamps.bound();
        Ok(SignedTime { lower: Timestamp(lower), upper: Timestamp(upper) })
    }
}

/// A stamp source that always signs the same interval.
#[derive(Clone, Copy, Debug)]
pub struct FixedStamps(pub SignedTime);

#[async_trait]
impl StampSource for FixedStamps {
    async fn stamp(&self) -> Result<SignedTime> { Ok(self.0) }
}

/// Admits timed Store appends for one database incarnation against signed time.
pub struct CertifiedDecisionClock {
    stamps: Arc<dyn StampSource>,
    source: [u8; 16],
}

impl std::fmt::Debug for CertifiedDecisionClock {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("CertifiedDecisionClock").finish_non_exhaustive()
    }
}

impl CertifiedDecisionClock {
    pub fn new(stamps: Arc<dyn StampSource>, source: [u8; 16]) -> Self { Self { stamps, source } }

    pub fn supports_timed_store(&self, incarnation: [u8; 16]) -> bool { incarnation == self.source }

    /// The decision must close before its journal cutoff, and the latest time the keepers signed must precede it.
    pub async fn admit_timed_store(
        &self, incarnation: [u8; 16], decision_before: Timestamp, journal_cutoff: TimedJournalCutoff,
    ) -> Result<()> {
        if !self.supports_timed_store(incarnation) { return Err(funding_unsupported()); }
        if decision_before > journal_cutoff.before() { return Err(late()); }
        if self.stamps.stamp().await?.upper >= decision_before { return Err(late()); }
        Ok(())
    }
}

fn late() -> Anomaly {
    Anomaly::incorrect("rtdb.clock/decision-late", "The timed Store decision window has closed by signed time")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn clock(lower: i64, upper: i64) -> CertifiedDecisionClock {
        CertifiedDecisionClock::new(Arc::new(FixedStamps(SignedTime { lower: Timestamp(lower), upper: Timestamp(upper) })), [1; 16])
    }

    fn cutoff(before: i64) -> TimedJournalCutoff { TimedJournalCutoff::new(Timestamp(before), [9; 32]).unwrap() }

    #[tokio::test]
    async fn a_timed_store_is_admitted_only_while_signed_time_precedes_its_decision() {
        assert!(clock(90, 99).admit_timed_store([1; 16], Timestamp(100), cutoff(120)).await.is_ok());
        assert!(clock(95, 100).admit_timed_store([1; 16], Timestamp(100), cutoff(120)).await.is_err());
        assert!(clock(90, 99).admit_timed_store([1; 16], Timestamp(100), cutoff(80)).await.is_err());
        assert!(clock(90, 99).admit_timed_store([2; 16], Timestamp(100), cutoff(120)).await.is_err());
    }
}
