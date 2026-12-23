//! How far the answers of a database were decided by anything but RTDB's own expiry sweeps (spec/history.allium
//! `DecidedThrough`).
//!
//! A split closes its parent at a cut, and RTDB keeps writing to the parent afterwards: the sweep of expired rows, and the
//! publications of a park. The register is folded from each record as the head applies it, so the seal can still tell
//! such a parent from one that a client wrote to when the log behind the cut is gone.

use prost::Message;
use rtdb_history::SectionFamily;
use rtdb_value::{coord::Version, error::Result, schema::{Schema, SchemaId}};

use super::{IndexHead, snapshots::{invalid, malformed}};
use crate::{proto, schemas::{DECIDED_THROUGH_ID, DECIDED_THROUGH_NAME}};

/// The newest version whose record can have changed an answer, sweeps aside. `None` where the image that the head was
/// opened from did not say, until the next such record.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct DecidedThrough(Option<Version>);

impl DecidedThrough {
    /// The register of a head that has folded nothing after `version`.
    pub(crate) fn at(version: Version) -> Self { Self(Some(version)) }

    pub(crate) fn is_known(self) -> bool { self.0.is_some() }

    /// Folds a record at `version` that can have changed an answer. A record folded out of its order, over a head that a
    /// later one already moved, never takes the register back.
    pub(crate) fn decide(&mut self, version: Version) {
        self.0 = Some(self.0.map_or(version, |newest| newest.max(version)));
    }
}

impl Schema for DecidedThrough {
    const NAME: &'static str = DECIDED_THROUGH_NAME;
    const ID: SchemaId = DECIDED_THROUGH_ID;

    fn encode(&self) -> Result<Vec<u8>> {
        let Some(version) = self.0 else { return Err(invalid("A checkpoint omits a decided version that the head does not know")); };
        Ok(proto::DecidedThrough { version: Some(version.0) }.encode_to_vec())
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        let message = proto::DecidedThrough::decode(bytes).map_err(malformed)?;
        let version = message.version.ok_or_else(|| invalid("A decided version section names no version"))?;
        Ok(Self::at(Version(version)))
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
        if SectionFamily::of(family).is_none_or(SectionFamily::changes_answers) {
            self.decided_through.decide(self.cut.basis.version());
        }
    }
}

#[cfg(test)]
mod tests {
    use rtdb_history::Entry;
    use rtdb_value::{coord::{Cut, TimedCut}, schema::Framed, timestamp::Timestamp};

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
    fn a_control_record_folded_over_a_later_decision_keeps_it() -> Result<()> {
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
