//! What the cell records of the history that a database retains.
//!
//! The writer's log decides a floor: a stale writer cannot commit the frame that raises it. This record is the projection of
//! that frame which readers and collection use while no writer runs, so it is written only after the frame has committed.
use std::collections::BTreeSet;

use rtdb_domain::time::{DeadlineVerdict, TimeWindow};
use rtdb_log::errors::{HEAD_DAMAGED, LINEAGE_STAMPS_FULL, ROOT_BEYOND_TAIL};
use rtdb_storage_encoding::coord::Lsn;
use rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp};
use serde::{Deserialize, Serialize};

#[path = "retained_history_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod retained_history_step;
use retained_history_step::{self as step, Raise, Release, Stamp};

/// Callers choose the names of lineages, so an unbounded set could grow the record until no write of it fits.
pub const MAX_LINEAGE_STAMPS: usize = 16;

/// The inclusive restore boundary, on the version line of the database.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RecordedFloor {
    pub position: u64,
    pub time_micros: Option<i64>,
    /// The log position of the frame that raised the floor. `None` until the first raise.
    pub frame: Option<u64>,
}

/// A clean pass has released the copies below `before`. Leases that were issued earlier can last until `until_micros`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CollectionCandidate {
    pub before: u64,
    pub until_micros: i64,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RetainedHistory {
    pub floor: RecordedFloor,
    /// Collection has settled every historical copy strictly below this version.
    pub collected_before: u64,
    pub collection_candidate: Option<CollectionCandidate>,
    /// The namespaces for which this database is a ledger with a started stamp append.
    pub lineage_stamps: BTreeSet<[u8; 32]>,
}

impl RetainedHistory {
    /// The history after a raise to `floor`, or `None` where it is already in force. `image_through` is the end of the image
    /// that a parked database stands on.
    pub(super) fn raised(&self, floor: RecordedFloor, ended: bool, image_through: Option<Lsn>) -> Result<Option<Self>> {
        match step::raise(self.floor.position, floor.position, ended, image_through.map(|at| at.0), floor.frame) {
            Raise::MissingFrame => Err(Anomaly::from_code(HEAD_DAMAGED, "A raised floor names no committed frame")),
            Raise::Reached => Ok(None),
            Raise::Ended => Err(Anomaly::gone("The database ended before its floor rose")),
            Raise::Uncovered => Err(Anomaly::from_code(ROOT_BEYOND_TAIL, "The parked image ends below the frame of the floor")),
            Raise::Open => Ok(Some(Self { floor, ..self.clone() })),
        }
    }

    /// The history after a clean pass below `candidate`, or `None` where the pass changes nothing. `lease_end` bounds every
    /// lease that this pass can have left behind.
    pub(super) fn collected(&self, candidate: u64, now: TimeWindow, lease_end: Timestamp) -> Result<Option<Self>> {
        let pending = self.collection_candidate
            .map(|held| (held.before, now.judge(Timestamp(held.until_micros)) == DeadlineVerdict::Past));
        match step::release(self.floor.position, self.collected_before, pending, candidate) {
            Release::AboveFloor => Err(Anomaly::from_code(HEAD_DAMAGED, "A collection pass reached above the restorable floor")),
            Release::Unchanged => Ok(None),
            Release::Advanced { collected, candidate } => Ok(Some(Self {
                collected_before: collected,
                collection_candidate: candidate.map(|before| CollectionCandidate { before, until_micros: lease_end.0 }),
                ..self.clone()
            })),
        }
    }

    /// The history with the mark of `namespace`, or `None` where it stands.
    pub(super) fn stamped(&self, namespace: [u8; 32]) -> Result<Option<Self>> {
        match step::stamp(self.lineage_stamps.contains(&namespace), self.lineage_stamps.len(), MAX_LINEAGE_STAMPS) {
            Stamp::Stands => Ok(None),
            Stamp::Full => Err(Anomaly::from_code(LINEAGE_STAMPS_FULL, "The ledger already keeps the fences of as many lineages as it can")),
            Stamp::Insert => {
                let mut next = self.clone();
                next.lineage_stamps.insert(namespace);
                Ok(Some(next))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn floor(position: u64, frame: u64) -> RecordedFloor { RecordedFloor { position, time_micros: Some(5), frame: Some(frame) } }

    fn at(micros: i64) -> TimeWindow { TimeWindow::from_readings(micros, micros, 0, 0).unwrap() }

    #[test]
    fn a_floor_only_rises_and_never_above_the_parked_image() {
        let born = RetainedHistory::default();
        assert!(born.raised(floor(4, 9), false, Some(Lsn(8))).is_err());
        assert!(born.raised(floor(4, 9), true, None).is_err());
        assert!(born.raised(RecordedFloor { frame: None, ..floor(4, 9) }, false, None).is_err());
        let raised = born.raised(floor(4, 9), false, Some(Lsn(9))).unwrap().unwrap();
        let absent = RecordedFloor { position: 4, ..RecordedFloor::default() };
        assert_eq!(raised.raised(absent, true, None).unwrap_err().code, HEAD_DAMAGED);
        assert_eq!(raised.floor, floor(4, 9));
        for reached in [3, 4] {
            assert_eq!(raised.raised(floor(reached, 12), true, None).unwrap(), None);
        }
    }

    #[test]
    fn a_pass_releases_only_what_an_earlier_pass_named_before_the_leases_ended() {
        let held = RetainedHistory { floor: floor(10, 10), ..Default::default() };
        assert!(held.collected(11, at(0), Timestamp(100)).is_err());
        let first = held.collected(6, at(0), Timestamp(100)).unwrap().unwrap();
        assert_eq!((first.collected_before, first.collection_candidate), (0, Some(CollectionCandidate { before: 6, until_micros: 100 })));
        assert_eq!(first.collected(8, at(50), Timestamp(150)).unwrap(), None);
        assert_eq!(first.collected(5, at(200), Timestamp(300)).unwrap(), None);
        let second = first.collected(8, at(200), Timestamp(300)).unwrap().unwrap();
        assert_eq!((second.collected_before, second.collection_candidate), (6, Some(CollectionCandidate { before: 8, until_micros: 300 })));
        let settled = second.collected(8, at(400), Timestamp(500)).unwrap().unwrap();
        assert_eq!((settled.collected_before, settled.collection_candidate), (8, None));
    }

    #[test]
    fn a_pending_bound_below_the_settled_one_cannot_unsettle_it() {
        let held = RetainedHistory {
            floor: floor(9, 9), collected_before: 5,
            collection_candidate: Some(CollectionCandidate { before: 3, until_micros: 0 }), ..Default::default()
        };
        assert_eq!(held.collected(8, at(100), Timestamp(200)).unwrap().unwrap().collected_before, 5);
    }

    #[test]
    fn a_full_ledger_keeps_the_marks_it_has() {
        let mut held = RetainedHistory::default();
        for name in 0..MAX_LINEAGE_STAMPS { held = held.stamped([name as u8; 32]).unwrap().unwrap(); }
        assert_eq!(held.stamped([0; 32]).unwrap(), None);
        assert_eq!(held.stamped([0xff; 32]).unwrap_err().code, LINEAGE_STAMPS_FULL);
    }
}
