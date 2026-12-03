use async_trait::async_trait;
use rtdb_tx::transact::funding_unsupported;
use rtdb_types::{Anomaly, Result, TimedJournalCutoff, Timestamp};

pub use rtdb_tx::{ChallengeWitnesses as WitnessSource, WitnessedInterval as SignedTime};

/// A witness source that signs the same interval over whatever challenge it is given.
#[derive(Clone, Copy, Debug)]
pub struct FixedWitnesses {
    pub lower: Timestamp,
    pub upper: Timestamp,
}

#[async_trait]
impl WitnessSource for FixedWitnesses {
    async fn time_witness(&self, challenge: [u8; 32]) -> Result<SignedTime> {
        Ok(SignedTime { challenge, lower: self.lower, upper: self.upper })
    }
}

/// Admits timed Store appends for one database incarnation. The time check is the incarnation's writer's, on the
/// interval the keepers witnessed at its appends, so this asks no keeper and reads no clock.
pub struct CertifiedDecisionClock {
    source: [u8; 16],
}

impl std::fmt::Debug for CertifiedDecisionClock {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("CertifiedDecisionClock").finish_non_exhaustive()
    }
}

impl CertifiedDecisionClock {
    pub fn new(source: [u8; 16]) -> Self { Self { source } }

    pub fn supports_timed_store(&self, incarnation: [u8; 16]) -> bool { incarnation == self.source }

    /// The decision must close before its journal cutoff; whether witnessed time still precedes it, the writer decides.
    pub async fn admit_timed_store(
        &self, incarnation: [u8; 16], decision_before: Timestamp, journal_cutoff: TimedJournalCutoff,
    ) -> Result<()> {
        if !self.supports_timed_store(incarnation) { return Err(funding_unsupported()); }
        if decision_before > journal_cutoff.before() { return Err(late()); }
        Ok(())
    }
}

fn late() -> Anomaly {
    Anomaly::incorrect("rtdb.clock/decision-late", "The timed Store decision window has closed by signed time")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cutoff(before: i64) -> TimedJournalCutoff { TimedJournalCutoff::new(Timestamp(before), [9; 32]).unwrap() }

    #[tokio::test]
    async fn a_timed_store_is_admitted_only_for_its_incarnation_and_within_its_journal_cutoff() {
        let clock = CertifiedDecisionClock::new([1; 16]);
        assert!(clock.admit_timed_store([1; 16], Timestamp(100), cutoff(120)).await.is_ok());
        assert!(clock.admit_timed_store([1; 16], Timestamp(100), cutoff(80)).await.is_err());
        assert!(clock.admit_timed_store([2; 16], Timestamp(100), cutoff(120)).await.is_err());
    }
}
