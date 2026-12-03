use std::sync::Arc;

use async_trait::async_trait;
use rtdb_tx::transact::funding_unsupported;
use rtdb_types::{Anomaly, AnomalyCategory, Result, TimedJournalCutoff, Timestamp};

#[cfg(feature = "multi")]
pub use rtdb_db::{SignedTime, StampSource};

/// Without the Multi holder no timed Store is admitted, but the decision clock still names the same shapes.
#[cfg(not(feature = "multi"))]
mod standalone {
    use async_trait::async_trait;
    use rtdb_types::{Result, Timestamp};

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    pub struct SignedTime {
        pub lower: Timestamp,
        pub upper: Timestamp,
    }

    #[async_trait]
    pub trait StampSource: Send + Sync {
        async fn stamp(&self) -> Result<SignedTime>;
    }
}
#[cfg(not(feature = "multi"))]
pub use standalone::{SignedTime, StampSource};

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
        signed_over(&challenge, stamps.challenge(), stamps.bound())
    }
}

/// The interval the keepers signed, but only over the challenge drawn for it: the bound proves nothing about now
/// unless it answers a fresh challenge.
fn signed_over(challenge: &[u8; 32], stamped: &[u8; 32], (lower, upper): (i64, i64)) -> Result<SignedTime> {
    if stamped != challenge || lower > upper {
        return Err(Anomaly::fault("rtdb.clock/unanswered-challenge", "The keepers' stamp does not answer the drawn challenge"));
    }
    Ok(SignedTime { lower: Timestamp(lower), upper: Timestamp(upper) })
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

    #[test]
    fn a_stamp_over_another_challenge_is_refused() {
        assert_eq!(signed_over(&[1; 32], &[1; 32], (10, 20)).unwrap(), SignedTime { lower: Timestamp(10), upper: Timestamp(20) });
        assert_eq!(signed_over(&[1; 32], &[2; 32], (10, 20)).unwrap_err().code, "rtdb.clock/unanswered-challenge");
    }

    #[tokio::test]
    async fn a_timed_store_is_admitted_only_while_signed_time_precedes_its_decision() {
        assert!(clock(90, 99).admit_timed_store([1; 16], Timestamp(100), cutoff(120)).await.is_ok());
        assert!(clock(95, 100).admit_timed_store([1; 16], Timestamp(100), cutoff(120)).await.is_err());
        assert!(clock(90, 99).admit_timed_store([1; 16], Timestamp(100), cutoff(80)).await.is_err());
        assert!(clock(90, 99).admit_timed_store([2; 16], Timestamp(100), cutoff(120)).await.is_err());
    }
}
