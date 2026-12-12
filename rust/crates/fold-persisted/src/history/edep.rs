//! R103 owner-wide erasure dependency over the retained version line.

use std::sync::Arc;

use prost::Message;
use rtdb_history::admission::{SchemaAdmitted, SchemaInventory};
use rtdb_value::{coord::Version, error::Result, schema::{Schema, SchemaId}};

use super::{DbHead, IndexHead, snapshots::{invalid, malformed}};
use crate::{proto, schemas::{EDEP_ID, EDEP_NAME, EDEP_STAMP_ID, EDEP_STAMP_NAME}};

/// A client stamp from the erasure family's order.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct EdepStamp(pub u64);

impl Schema for EdepStamp {
    const NAME: &'static str = EDEP_STAMP_NAME;
    const ID: SchemaId = EDEP_STAMP_ID;

    fn encode(&self) -> Result<Vec<u8>> {
        Ok(proto::EdepStamp { stamp: Some(self.0) }.encode_to_vec())
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        let wire = proto::EdepStamp::decode(bytes).map_err(malformed)?;
        wire.stamp.map(Self).ok_or_else(|| invalid("An erasure dependency section requires a stamp"))
    }
}

/// Strict increases of the owner's max-register, including its value at the retained floor.
#[derive(Clone, Debug, Default)]
pub(crate) struct Edep(Arc<Vec<(Version, u64)>>);

impl Edep {
    pub(super) fn is_empty(&self) -> bool { self.0.is_empty() }

    fn at(&self, version: Version) -> Option<u64> {
        let through = self.0.partition_point(|(at, _)| *at <= version);
        self.0[..through].last().map(|(_, stamp)| *stamp)
    }

    fn fold(&mut self, version: Version, stamp: EdepStamp) -> Result<()> {
        if version.0 == 0 || self.0.last().is_some_and(|(at, _)| *at >= version) {
            return Err(invalid("An erasure dependency stamp must advance its owner's version"));
        }
        if self.0.last().is_none_or(|(_, previous)| stamp.0 > *previous) {
            Arc::make_mut(&mut self.0).push((version, stamp.0));
        }
        Ok(())
    }

    pub(super) fn rewind(&mut self, cap: Version) {
        let through = self.0.partition_point(|(at, _)| *at <= cap);
        if through < self.0.len() {
            Arc::make_mut(&mut self.0).truncate(through);
        }
    }

    pub(super) fn through(&self, cap: Version) -> Self {
        let mut capped = self.clone();
        capped.rewind(cap);
        capped
    }

    pub(super) fn trim_below(&mut self, floor: Version) {
        let through = self.0.partition_point(|(at, _)| *at <= floor);
        if through > 1 {
            Arc::make_mut(&mut self.0).drain(..through - 1);
        }
    }

    pub(super) fn require_through(&self, cut: Version) -> Result<()> {
        if self.0.last().is_some_and(|(at, _)| *at > cut) {
            return Err(invalid("An erasure dependency snapshot exceeds its cut"));
        }
        Ok(())
    }
}

impl Schema for Edep {
    const NAME: &'static str = EDEP_NAME;
    const ID: SchemaId = EDEP_ID;

    fn encode(&self) -> Result<Vec<u8>> {
        let increases = self.0.iter().map(|(version, stamp)| proto::edep::Increase {
            version: version.0, stamp: *stamp,
        }).collect();
        Ok(proto::Edep { increases }.encode_to_vec())
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        let wire = proto::Edep::decode(bytes).map_err(malformed)?;
        let increases: Vec<_> = wire.increases.into_iter()
            .map(|increase| (Version(increase.version), increase.stamp)).collect();
        if increases.first().is_none_or(|(at, _)| at.0 == 0)
            || !increases.windows(2).all(|pair| pair[0].0 < pair[1].0 && pair[0].1 < pair[1].1)
        {
            return Err(invalid("An erasure dependency snapshot requires strictly increasing versions and stamps"));
        }
        Ok(Self(Arc::new(increases)))
    }
}

impl IndexHead {
    /// The owner's maximum client stamp at a retained cut.
    pub fn edep_at(&self, cut: Version) -> Option<u64> { self.edep.at(cut) }

    pub(super) fn fold_edep_stamp(&mut self, stamp: EdepStamp, inventory: &SchemaInventory) -> Result<()> {
        for (family, id) in [(EdepStamp::NAME, EdepStamp::ID), (Edep::NAME, Edep::ID)] {
            if !self.admitted.schemas().any(|entry| entry == (family, id)) {
                self.admitted = self.admitted.apply(SchemaAdmitted::from_single(family, id), inventory)?;
            }
        }
        self.edep.fold(self.cut.basis.version(), stamp)
    }
}

impl DbHead {
    /// Fold a stamp from the owner transaction being installed at this head's cut.
    pub fn with_edep_stamp(&self, stamp: EdepStamp) -> Result<Self> {
        let mut next = self.clone();
        next.index_mut().fold_edep_stamp(stamp, &crate::catalog::roots::host_inventory())?;
        Ok(next)
    }
}

#[cfg(test)]
mod tests {
    use rtdb_history::Entry;
    use rtdb_value::{coord::{Cut, TimedCut}, schema::Framed, timestamp::Timestamp};

    use super::*;
    use crate::{catalog::{publish::ForkEdge, roots::host_inventory}, history::restore::Restore, meta::HeadLimits, sections::TxBatch};

    #[test]
    fn owner_edep_replays_checkpoints_and_rewinds() -> Result<()> {
        let database = [1; 16];
        let at = |version| TimedCut { basis: Cut::new(database, version), system_time: Timestamp(version as i64) };
        let inventory = host_inventory();
        let mut installed = DbHead::genesis(database);
        let mut replayed = installed.clone();
        assert!(installed.snapshots()?.section(Edep::NAME).is_none());
        for (version, stamp, maximum) in [(1, 0, 0), (2, 8, 8), (3, 5, 8), (4, 21, 21)] {
            let stamp = EdepStamp(stamp);
            let batch = TxBatch { payload: Vec::new(), objects: Vec::new() };
            let entry = Entry::new(vec![
                Framed::encode(&stamp)?.into_untyped(), Framed::encode(&batch)?.into_untyped(),
            ])?;
            installed = installed.advance(at(version))?.with_edep_stamp(stamp)?;
            replayed = replayed.fold(at(version).basis, Some(at(version).system_time), None, &entry, &inventory)?;
            assert_eq!(installed.index().edep_at(Version(version)), Some(maximum));
            assert_eq!(replayed.index().edep_at(Version(version)), Some(maximum));
        }
        let loaded = DbHead::restore(&installed.snapshots()?, &inventory)?;
        assert_eq!(loaded.index().edep_at(Version(2)), Some(8));
        assert_eq!(loaded.index().edep_at(Version(4)), Some(21));
        let restore = Restore {
            position: 2, cap: Timestamp(2), at: 5, through: 4, root: [4; 32],
            kept: None, scope_change: None, previous_marker: None,
        };
        let restored = loaded.restored(restore.clone())?;
        assert_eq!(restored.index().edep_at(Version(5)), Some(8));
        assert_eq!(loaded.restored_global_replica(restore)?.index().edep_at(Version(5)), Some(8));
        let child = DbHead::fork_child(&loaded, database, [2; 16], 4, Some(at(2)), ForkEdge {
            predecessor: crate::catalog::database_id(uuid::Uuid::from_bytes(database)), through: rtdb_value::coord::Lsn(4), evidence: [5; 32],
        }, HeadLimits::default())?;
        assert_eq!(child.index().edep_at(Version(4)), Some(8));
        let admission = child.inherited_birth_admission()?.unwrap();
        assert_eq!(admission.schemas().collect::<Vec<_>>(), vec![(Edep::NAME, Edep::ID), (EdepStamp::NAME, EdepStamp::ID)]);
        Ok(())
    }

    #[test]
    fn owner_edep_requires_a_transaction_and_keeps_the_floor_value() -> Result<()> {
        let inventory = host_inventory();
        let database = [1; 16];
        let head = DbHead::genesis(database);
        assert!(!head.admitted_schemas().schemas().any(|(name, _)| name == Edep::NAME || name == EdepStamp::NAME));
        let detached = Entry::single(&EdepStamp(7))?;
        assert!(head.fold(Cut::new(database, 1), Some(Timestamp(1)), None, &detached, &inventory).is_err());
        let mut edep = Edep::default();
        edep.fold(Version(1), EdepStamp(2))?;
        edep.fold(Version(2), EdepStamp(7))?;
        edep.fold(Version(4), EdepStamp(17))?;
        edep.trim_below(Version(3));
        assert_eq!(edep.at(Version(1)), None);
        assert_eq!(edep.at(Version(3)), Some(7));
        assert_eq!(edep.at(Version(4)), Some(17));
        Ok(())
    }
}
