use std::{collections::BTreeMap, sync::Arc};

use rtdb_fold_persisted::{HeadState};
use rtdb_fold_core::{erase_mask::LineageErasures};
use rtdb_fold_persisted::meta::erase_inflight::{ERASED_SINCE_BASIS, EraseBasis, EraseHead, EraseInflight, require_within};
use rtdb_log::{AppliedWatch, FreshProbe, QuorumHead};
use rtdb_types::{Anomaly, AnomalyCategory, Result, Timestamp};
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
pub(crate) struct MirrorEvidence(QuorumHead);

impl MirrorEvidence {
    pub(crate) async fn probe(source: &FreshProbe) -> Result<Self> {
        source.quorum_head().await.map(Self)
    }

    pub(crate) fn agrees_through(self, position: u64) -> Result<bool> {
        self.0.agrees_through(position)
    }
}

/// What one piece of work in flight reads under: the head it was opened at and the masks it holds.
#[derive(Clone, Debug)]
pub struct InflightBasis {
    position: u64,
    masks: Arc<LineageErasures>,
}

impl InflightBasis {
    pub fn of(basis: &impl EraseBasis) -> Self {
        Self { position: basis.erase_position(), masks: basis.erase_masks() }
    }

    /// The erases `current` holds that this basis does not: those of a ledger its masks read through an earlier
    /// entry, by their earliest recorded deadline, `unrecorded` giving one for an erase that recorded none, and the
    /// database's own folded above its position, whose recorded bounds its ledger holds.
    fn missed(&self, current: &impl EraseHead, unrecorded: EraseInflight) -> Option<Missed> {
        let masks = current.erase_masks();
        let ledgers = if Arc::ptr_eq(&masks, &self.masks) { None } else {
            masks.earliest_unheld_deadline(&self.masks, |t_e| unrecorded.deadline(t_e))
        };
        let own = current.erases_above(self.position);
        (ledgers.is_some() || !own.is_empty()).then_some(Missed { ledgers, own })
    }
}

/// The erases a piece of work in flight misses.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Missed {
    /// The earliest in-flight deadline of those its chain's ledgers hold.
    pub ledgers: Option<Timestamp>,
    /// Its own database's, by position, with their admission times.
    pub own: Vec<(u64, Timestamp)>,
}

impl Missed {
    /// The earliest deadline of every missed erase, `bound` giving each own erase's recorded bound by its position.
    fn deadline(&self, mut bound: impl FnMut(u64) -> Result<EraseInflight>) -> Result<Timestamp> {
        let mut earliest = self.ledgers;
        for (position, t_e) in &self.own {
            let deadline = bound(*position)?.deadline(*t_e);
            earliest = Some(earliest.map_or(deadline, |earliest| earliest.min(deadline)));
        }
        earliest.ok_or_else(|| Anomaly::fault("rtdb.index/no-missed-erase", "Work missed no erase"))
    }
}

/// Checks outstanding in-flight erasures against fresh signed keeper time.
pub(crate) async fn check_erased_since(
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


#[cfg(test)]
#[test]
fn missed_erase_uses_the_bound_recorded_at_its_position() {
    let hour = std::time::Duration::from_secs(60 * 60);
    let missed = Missed { ledgers: None, own: vec![(7, Timestamp(100))] };
    let recorded = EraseInflight::recorded(hour).unwrap();
    assert_eq!(missed.deadline(|position| { assert_eq!(position, 7); Ok(recorded) }).unwrap(), Timestamp(100 + i64::try_from(hour.as_micros()).unwrap()));
    assert_eq!(Missed { ledgers: Some(Timestamp(50)), ..missed }.deadline(|_| Ok(recorded)).unwrap(), Timestamp(50));
}
