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
    /// The applied log holds by id, released ones excluded and expired ones included: expiry is judged at the trim.
    pub fn log_holds(&self) -> impl Iterator<Item = (&[u8; 16], &LogHeld)> + '_ { self.log_holds.iter() }

    pub fn log_hold(&self, id: &[u8; 16]) -> Option<&LogHeld> { self.log_holds.get(id) }

    pub(super) fn hold_log(&mut self, id: [u8; 16], held: LogHeld, at: u64) -> Result<()> {
        if id == [0; 16] || held.from == 0 || held.from > at {
            return Err(fault("A log hold must have an ID and name a position at or before its record"));
        }
        if self.log_holds.insert(id, held).is_some() {
            return Err(fault("A log hold repeats an active ID"));
        }
        Ok(())
    }

    /// Releasing an expired hold is valid; releasing an unknown or already released one is a fault.
    pub(super) fn unhold_log(&mut self, id: &[u8; 16]) -> Result<()> {
        self.log_holds.remove(id).map(drop).ok_or_else(|| fault("A log unhold names no active hold"))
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
    fn a_duplicate_hold_and_a_duplicate_or_unknown_unhold_fault() {
        let meta = FoldMeta::new([1; 16]);
        assert_eq!(meta.apply(FoldMetaEffect::LogUnhold { id: [1; 16] }).unwrap_err().code, "rtdb/multi-replay");
        let held = meta.apply(hold(1, 3, 4)).unwrap();
        assert_eq!(held.apply(hold(1, 3, 5)).unwrap_err().code, "rtdb/multi-replay");
        assert_eq!(held.apply(hold(2, 6, 5)).unwrap_err().code, "rtdb/multi-replay");
        assert_eq!(held.apply(hold(3, 0, 5)).unwrap_err().code, "rtdb/multi-replay");
        let released = held.apply(FoldMetaEffect::LogUnhold { id: [1; 16] }).unwrap();
        assert_eq!(released.log_hold(&[1; 16]), None);
        assert_eq!(released.apply(FoldMetaEffect::LogUnhold { id: [1; 16] }).unwrap_err().code, "rtdb/multi-replay");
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
