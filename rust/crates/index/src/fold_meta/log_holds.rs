//! The log holds a database has applied and not released, folded so that a root carries them: a writer that opens
//! from a root past a hold's record still keeps the positions it holds.

use rtdb_types::{Anomaly, Result};
use serde::{Deserialize, Serialize};

use super::FoldMeta;

/// An applied log hold: no trim reaches `from` while it is active, until its `Unhold` or, when `until` is set, until
/// the writer's lower clock bound reaches `until`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LogHeld {
    pub from: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub until: Option<i64>,
}

fn fault(message: &str) -> Anomaly {
    Anomaly::fault("rtdb/multi-replay", message)
}

impl FoldMeta {
    /// The applied log holds by id, released ones excluded. One whose `until` a folded keeper witness has passed is
    /// pruned at that fold; one only the writer's own lower bound has passed stays until then, and the trim judges it.
    pub fn log_holds(&self) -> impl Iterator<Item = (&[u8; 16], &LogHeld)> + '_ { self.log_holds.iter() }

    pub fn log_hold(&self, id: &[u8; 16]) -> Option<&LogHeld> { self.log_holds.get(id) }

    pub(super) fn hold_log(&mut self, id: [u8; 16], held: LogHeld, at: u64) -> Result<()> {
        if id == [0; 16] || held.from == 0 || held.from > at {
            return Err(fault("A log hold must have an ID and name a position at or before its record"));
        }
        if self.log_holds.insert(id, held).is_some() {
            return Err(fault("A log hold repeats an active ID"));
        }
        self.expire_log_holds();
        Ok(())
    }

    /// Releasing a hold a witness already expired, and so pruned, changes nothing: the writer checked the hold was
    /// active, but a witness folded between that check and its `Unhold` can have pruned it.
    pub(super) fn unhold_log(&mut self, id: &[u8; 16]) {
        self.log_holds.remove(id);
    }

    /// Prunes every hold whose `until` the folded keeper witness has reached, so an expired hold never Unheld stops
    /// counting against the budget. Never judged by a node's clock.
    pub(super) fn expire_log_holds(&mut self) {
        let Some(lo) = self.witnessed_lo else { return };
        let expired: Vec<_> = self.log_holds.iter()
            .filter_map(|(id, held)| held.until.is_some_and(|until| lo.0 >= until).then_some(*id))
            .collect();
        for id in expired {
            self.log_holds.remove(&id);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fold_meta::FoldMetaEffect;

    fn hold(id: u8, from: u64, at: u64) -> FoldMetaEffect {
        FoldMetaEffect::LogHold { id: [id; 16], held: LogHeld { from, until: None }, at }
    }

    #[test]
    fn a_duplicate_or_misplaced_hold_faults_and_an_unhold_of_an_unknown_one_changes_nothing() {
        let meta = FoldMeta::new([1; 16]);
        let held = meta.apply(hold(1, 3, 4)).unwrap();
        assert_eq!(held.apply(hold(1, 3, 5)).unwrap_err().code, "rtdb/multi-replay");
        assert_eq!(held.apply(hold(2, 6, 5)).unwrap_err().code, "rtdb/multi-replay");
        assert_eq!(held.apply(hold(3, 0, 5)).unwrap_err().code, "rtdb/multi-replay");
        let released = held.apply(FoldMetaEffect::LogUnhold { id: [1; 16] }).unwrap();
        assert_eq!(released.log_hold(&[1; 16]), None);
        let again = released.apply(FoldMetaEffect::LogUnhold { id: [1; 16] }).unwrap();
        assert_eq!(again.log_holds().count(), 0);
    }

    #[test]
    fn a_witness_past_a_holds_until_prunes_it_so_it_stops_counting_against_the_budget() {
        let limits = crate::fold_meta::FoldMetaLimits { log_holds: 1, ..Default::default() };
        let expiring = FoldMetaEffect::LogHold { id: [1; 16], held: LogHeld { from: 1, until: Some(100) }, at: 1 };
        let meta = FoldMeta::new([1; 16]).with_limits(limits).apply(expiring).unwrap();
        assert_eq!(meta.apply(hold(2, 1, 2)).unwrap_err().code, "rtdb/fold-meta-full");
        let short = meta.apply(FoldMetaEffect::Witnessed { lo: rtdb_types::Timestamp(99) }).unwrap();
        assert!(short.log_hold(&[1; 16]).is_some(), "a witness short of `until` keeps the hold");
        let passed = short.apply(FoldMetaEffect::Witnessed { lo: rtdb_types::Timestamp(100) }).unwrap();
        assert_eq!(passed.log_hold(&[1; 16]), None);
        assert!(passed.apply(hold(2, 1, 2)).is_ok(), "the pruned hold no longer fills the budget");
    }

    #[test]
    fn the_encoded_fold_metadata_carries_an_applied_log_hold() {
        let meta = FoldMeta::new([1; 16]).apply(hold(1, 1, 1)).unwrap();
        let mut encoded = Vec::new();
        ciborium::into_writer(&meta, &mut encoded).unwrap();
        let decoded: FoldMeta = ciborium::from_reader(encoded.as_slice()).unwrap();
        assert_eq!(decoded.log_hold(&[1; 16]), Some(&LogHeld { from: 1, until: None }));
    }
}
