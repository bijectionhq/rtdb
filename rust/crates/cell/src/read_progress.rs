use std::collections::BTreeMap;

use rtdb_fold::{HeadState, meta::erase_inflight::{ERASED_SINCE_BASIS, InflightBasis, require_within}};
use rtdb_log::{AppliedWatch, FreshProbe, QuorumHead};
use rtdb_types::{Anomaly, AnomalyCategory, Result};
use rtdb_writer::MultiDatabase;
use tokio::{sync::Mutex, time::Instant};

/// Progress of an attached database, without a lease on the attachment itself.
pub struct AppliedProgress(AppliedWatch);

impl AppliedProgress {
    pub fn watch(database: &MultiDatabase) -> Self {
        Self(database.watch_applied())
    }

    pub fn mark_seen(&mut self) {
        self.0.mark_seen();
    }

    pub async fn changed(&mut self, until: Instant) -> Result<()> {
        self.0.changed(until).await
    }

    pub async fn local_changed(&mut self) -> Result<()> {
        self.0.local_changed().await
    }
}

/// Evidence that an attached mirror still agrees with the live read quorum.
#[derive(Clone, Copy)]
pub struct MirrorEvidence(QuorumHead);

impl MirrorEvidence {
    pub async fn probe(source: &FreshProbe) -> Result<Self> {
        source.quorum_head().await.map(Self)
    }

    pub fn agrees_through(self, position: u64) -> Result<bool> {
        self.0.agrees_through(position)
    }
}

/// Checks outstanding in-flight erasures against fresh signed keeper time.
pub async fn check_erased_since(
    database: &Mutex<MultiDatabase>, head: &HeadState, basis: &InflightBasis,
) -> Result<()> {
    let (deadline, witnesses) = {
        let database = database.lock().await;
        let (current, witnesses) = database.erasure().erase_inflight();
        let Some(missed) = basis.missed(head, current) else { return Ok(()) };
        let mut bounds = BTreeMap::new();
        for (position, _) in &missed.own {
            bounds.insert(*position, database.erasure().recorded_inflight(*position).await?);
        }
        (missed.deadline(|position| Ok(bounds[&position]))?, witnesses)
    };
    match rtdb_log::signed_time::fresh(witnesses.as_ref()).await {
        Ok(now) => require_within(deadline, now.lower),
        Err(error) => Err(Anomaly::new(AnomalyCategory::Busy, ERASED_SINCE_BASIS, format!(
            "This work's basis predates an erase whose in-flight deadline is {}, and no keeper witness places it before it ({}): re-open it",
            deadline.0, error.code))),
    }
}

#[cfg(test)]
#[test]
fn mirror_evidence_rejects_a_regressed_head_and_reports_new_masking() {
    let evidence = MirrorEvidence(QuorumHead { head: 12, last_masking: 10 });
    assert!(evidence.agrees_through(10).unwrap());
    assert!(!evidence.agrees_through(9).unwrap());
    assert_eq!(evidence.agrees_through(13).unwrap_err().code, "rtdb/log-regressed");
}
