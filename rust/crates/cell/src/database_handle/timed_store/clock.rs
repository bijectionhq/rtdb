use rtdb_tx::funding_unsupported;
use rtdb_value::{error::{Anomaly, Result}, time::TimedLogCutoff, timestamp::Timestamp};

/// Admits timed Store appends for one database id. The time check is the database id's writer's, on the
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

    pub fn supports_timed_store(&self, database_id: [u8; 16]) -> bool { database_id == self.source }

    /// The decision must close before its log cutoff; whether witnessed time still precedes it, the writer decides.
    pub async fn admit_timed_store(
        &self, database_id: [u8; 16], decision_before: Timestamp, log_cutoff: TimedLogCutoff,
    ) -> Result<()> {
        if !self.supports_timed_store(database_id) { return Err(funding_unsupported()); }
        if decision_before > log_cutoff.before() { return Err(late()); }
        Ok(())
    }
}

fn late() -> Anomaly {
    Anomaly::incorrect("rtdb.clock/decision-late", "The timed Store decision window has closed by signed time")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cutoff(before: i64) -> TimedLogCutoff { TimedLogCutoff::new(Timestamp(before), [9; 32]).unwrap() }

    #[tokio::test]
    async fn a_timed_store_is_admitted_only_for_its_database_id_and_within_its_log_cutoff() {
        let clock = CertifiedDecisionClock::new([1; 16]);
        assert!(clock.admit_timed_store([1; 16], Timestamp(100), cutoff(120)).await.is_ok());
        assert!(clock.admit_timed_store([1; 16], Timestamp(100), cutoff(80)).await.is_err());
        assert!(clock.admit_timed_store([2; 16], Timestamp(100), cutoff(120)).await.is_err());
    }
}
