//! How far the answers of a database were decided by anything but RTDB's own expiry sweeps (spec/history.allium
//! `DecidedThrough`).
//!
//! A split closes its parent at a cut, and RTDB keeps writing to the parent afterwards: the sweep of expired rows, and the
//! publications of a park. The register is folded from each record as the head applies it, so the seal can still tell
//! such a parent from one that a client wrote to when the log behind the cut is gone.

use rtdb_history::SectionFamily;
use rtdb_storage_encoding::{coord::Version, schema::{Schema, SchemaId}};
use rtdb_value::error::Result;

use super::{IndexHead, snapshot_refusal::{invalid, unread}};
use crate::schemas::{DECIDED_THROUGH_ID, DECIDED_THROUGH_NAME};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod newest;
pub use newest::DecidedThrough;

impl Schema for DecidedThrough {
    const NAME: &'static str = DECIDED_THROUGH_NAME;
    const ID: SchemaId = DECIDED_THROUGH_ID;

    fn encode(&self) -> Result<Vec<u8>> {
        self.payload().ok_or_else(|| invalid("A checkpoint omits a decided version that the head does not know"))
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        Self::read_payload(bytes).map_err(unread)
    }
}

impl IndexHead {
    /// The newest version whose record can have changed what a read of this database answers, RTDB's own expiry sweeps
    /// aside. A read at any later applied version differs from one at this version only by rows that had expired.
    /// `None` where no image or record told the head.
    pub fn decided_through(&self) -> Option<Version> { self.decided_through.0 }

    /// Folds what the record at the head's version, which carries `family` outside a transaction, decided. A family that
    /// this build does not know counts as a decision.
    pub(super) fn fold_decided(&mut self, family: &str) {
        let changes = SectionFamily::of(family).map(SectionFamily::changes_answers);
        self.decided_through.fold_family(self.cut.basis.version(), changes);
    }
}

#[cfg(test)]
mod tests {
    use rtdb_history::Entry;
    use rtdb_storage_encoding::{coord::{Cut, TimedCut}, schema::Framed};
    use rtdb_value::timestamp::Timestamp;

    use super::*;
    use crate::{catalog::roots::base_inventory, history::DbHead, sections::{HistoryPinReleased, HistoryWindow}};

    fn cut(version: u64) -> TimedCut {
        TimedCut { basis: Cut::new([1; 16], version), system_time: Timestamp(100 * version as i64) }
    }

    #[test]
    fn only_a_sweep_and_the_works_of_rtdb_leave_the_decided_version() -> Result<()> {
        let written = DbHead::genesis([1; 16]).advance(cut(5))?;
        assert_eq!(written.index().decided_through(), Some(Version(5)));

        let swept = written.advance_sweep_at(cut(6), cut(6).system_time)?;
        assert_eq!((swept.head(), swept.index().decided_through()), (cut(6), Some(Version(5))));

        let released = Framed::encode(&HistoryPinReleased { name: "backup".into() })?;
        assert_eq!(swept.fold_control(&released, 7)?.index().decided_through(), Some(Version(5)));

        let window = Framed::encode(&HistoryWindow { micros: 1_000 })?;
        assert_eq!(swept.fold_control(&window, 8)?.index().decided_through(), Some(Version(8)));
        assert_eq!(swept.advance(cut(9))?.index().decided_through(), Some(Version(9)));
        Ok(())
    }

    #[test]
    fn only_a_decision_makes_version_zero_known() {
        let mut frontier = DecidedThrough::default();
        frontier.fold_family(Version(0), Some(false));
        assert_eq!(frontier.payload(), None);
        frontier.fold_family(Version(0), None);
        assert_eq!(frontier, DecidedThrough::at(Version(0)));
        assert!(frontier.payload().is_some());
    }

    #[test]
    fn a_control_record_folded_over_a_later_decision_keeps_it() -> Result<()> {
        let mut frontier = DecidedThrough::default();
        frontier.fold_family(Version(10), Some(false));
        assert_eq!(frontier.0, None);
        frontier.fold_family(Version(9), None);
        frontier.fold_family(Version(8), Some(true));
        assert_eq!(frontier.0, Some(Version(9)));

        let staged = DbHead::genesis([1; 16]).advance(cut(9))?;
        let window = Framed::encode(&HistoryWindow { micros: 1_000 })?;
        assert_eq!(staged.fold_control(&window, 8)?.index().decided_through(), Some(Version(9)));
        Ok(())
    }

    #[test]
    fn a_checkpoint_keeps_the_decided_version_and_one_without_it_knows_none() -> Result<()> {
        let head = DbHead::genesis([1; 16]).advance(cut(5))?.advance_sweep_at(cut(6), cut(6).system_time)?;
        let snapshots = head.snapshots()?;
        let reopened = DbHead::restore(&snapshots, &base_inventory())?;
        assert_eq!(reopened.index().decided_through(), Some(Version(5)));

        let untold = Entry::new(snapshots.sections().iter()
            .filter(|section| section.family() != DecidedThrough::NAME).cloned().collect())?;
        let reopened = DbHead::restore(&untold, &base_inventory())?;
        assert_eq!(reopened.index().decided_through(), None);
        assert_eq!(reopened.advance_sweep_at(cut(7), cut(7).system_time)?.index().decided_through(), None, "a sweep tells nothing");
        assert_eq!(reopened.advance(cut(7))?.index().decided_through(), Some(Version(7)));
        assert!(Framed::encode(&DecidedThrough::default()).is_err());
        Ok(())
    }
}
