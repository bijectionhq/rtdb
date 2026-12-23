//! The custody dependency folded from authenticated owner records.

use std::sync::Arc;

use prost::Message;
use rtdb_value::{
    coord::Version,
    error::{Anomaly, Result},
    schema::{Schema, SchemaId},
};

use rtdb_history::admission::{AdmittedSchemas, SchemaAdmitted, SchemaInventory};

use super::{DbHead, IndexHead, snapshots::{invalid, malformed}, value_line::{PastCut, Rise, ValueLine}};
use crate::{
    proto,
    schemas::{
        CUSTODY_EDEP_HISTORY_ID, CUSTODY_EDEP_HISTORY_NAME, CUSTODY_EDEP_ID,
        CUSTODY_EDEP_NAME,
    },
};

/// The admitted dependency carried alongside an authenticated owner record.
/// Decode only after authenticating the owner entry containing this section.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CustodyEdep(pub u64);

impl Schema for CustodyEdep {
    const NAME: &'static str = CUSTODY_EDEP_NAME;
    const ID: SchemaId = CUSTODY_EDEP_ID;

    fn encode(&self) -> Result<Vec<u8>> {
        Ok(proto::CustodyEdep { dependency: Some(self.0) }.encode_to_vec())
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        proto::CustodyEdep::decode(bytes).map_err(malformed)?.dependency
            .map(Self).ok_or_else(|| invalid("A custody dependency section requires a value"))
    }
}

/// The restore order whose cut was already head when this Beacon was admitted.
///
/// Both fields must stay, with the [`CustodyEdep`] section beside them: whoever finishes the restore after its writer stopped
/// has them from here alone.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct EdepHeadRestore {
    pub cut: Version,
    pub retry_digest: [u8; 32],
}

impl Schema for EdepHeadRestore {
    const NAME: &'static str = crate::schemas::EDEP_HEAD_RESTORE_NAME;
    const ID: SchemaId = crate::schemas::EDEP_HEAD_RESTORE_ID;

    fn encode(&self) -> Result<Vec<u8>> {
        Ok(proto::EdepHeadRestore { cut: self.cut.0, retry_digest: self.retry_digest.to_vec() }.encode_to_vec())
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        let wire = proto::EdepHeadRestore::decode(bytes).map_err(malformed)?;
        let retry_digest = wire.retry_digest.try_into().map_err(|_| invalid("A stamped head restore has an invalid retry digest"))?;
        Ok(Self { cut: Version(wire.cut), retry_digest })
    }
}

impl EdepHeadRestore {
    pub fn entry(self, dependency: u64) -> Result<rtdb_history::Entry> {
        use rtdb_value::schema::Framed;

        rtdb_history::Entry::new(vec![
            Framed::encode(&self)?,
            Framed::encode(&CustodyEdep(dependency))?,
        ])
    }

    pub fn read(entry: &rtdb_history::Entry) -> Result<Option<(Self, u64)>> {
        let Some(marker) = entry.decode_section::<Self>()? else { return Ok(None) };
        let dependency = entry.decode_section::<CustodyEdep>()?
            .ok_or_else(|| invalid("A stamped head restore requires its custody dependency"))?;
        Ok(Some((marker, dependency.0)))
    }
}

/// The owner's first stamped value and the strict increases on its retained version line.
/// Decode only after authenticating the checkpoint containing this register.
#[derive(Clone, Debug, Default)]
pub struct CustodyEdepHistory(Arc<ValueLine<u64>>);

fn past_cut(_: PastCut) -> Anomaly { invalid("An erasure dependency snapshot exceeds its cut") }

impl CustodyEdepHistory {
    pub fn is_empty(&self) -> bool { self.0.is_empty() }

    pub fn at(&self, cut: Version) -> Option<u64> { self.0.at(cut).copied() }

    /// Join the contribution at its owner cut. An unchanged value at the same cut is a retry.
    /// A change from several contributors at one cut is folded as one stamp by the caller.
    pub fn join_at(&mut self, version: Version, stamp: u64) -> Result<bool> {
        match self.0.rise(version, stamp) {
            Rise::Higher => Ok(Arc::make_mut(&mut self.0).enter(version, stamp)),
            Rise::Held => Ok(false),
            Rise::Twice => Err(invalid("An erasure dependency increase requires a new owner version")),
            Rise::Late => Err(invalid("An erasure dependency stamp requires a current owner version")),
        }
    }

    pub fn rewind(&mut self, cap: Version) {
        if self.0.ends_by(cap).is_err() { Arc::make_mut(&mut self.0).rewind(cap); }
    }

    pub(super) fn through(&self, cap: Version) -> Self {
        let mut capped = self.clone();
        capped.rewind(cap);
        capped
    }

    pub fn trim_below(&mut self, floor: Version) {
        if self.0.reaching(floor) > 1 { Arc::make_mut(&mut self.0).trim_below(floor); }
    }

    pub fn require_through(&self, cut: Version) -> Result<()> { self.0.ends_by(cut).map_err(past_cut) }
}

impl Schema for CustodyEdepHistory {
    const NAME: &'static str = CUSTODY_EDEP_HISTORY_NAME;
    const ID: SchemaId = CUSTODY_EDEP_HISTORY_ID;

    fn encode(&self) -> Result<Vec<u8>> {
        let increases = self.0.entries()
            .iter()
            .map(|(version, stamp)| proto::custody_edep_history::Increase {
                at_version: version.0,
                dependency: Some(*stamp),
            })
            .collect();
        Ok(proto::CustodyEdepHistory { increases }.encode_to_vec())
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        let wire = proto::CustodyEdepHistory::decode(bytes).map_err(malformed)?;
        let mut increases = ValueLine::new();
        for increase in wire.increases {
            let version = Version(increase.at_version);
            let stamp = increase.dependency
                .ok_or_else(|| invalid("A custody dependency increase requires a value"))?;
            match increases.rise(version, stamp) {
                Rise::Higher => increases.enter(version, stamp),
                Rise::Held | Rise::Twice | Rise::Late => {
                    return Err(invalid("An erasure dependency snapshot requires strict increases"));
                }
            };
        }
        if increases.is_empty() {
            return Err(invalid("A custody dependency history requires a first observation"));
        }
        Ok(Self(Arc::new(increases)))
    }
}

impl IndexHead {
    /// The custody dependency on this owner's surviving line at a retained cut.
    pub fn edep_at(&self, cut: Version) -> Option<u64> {
        self.custody_edep.at(cut)
    }

    pub(super) fn fold_custody_edep(
        &mut self, stamp: &CustodyEdep, inventory: &SchemaInventory,
    ) -> Result<()> {
        self.join_edep_at(self.cut.basis.version(), stamp.0, inventory)
    }

    fn join_edep_at(
        &mut self, version: Version, stamp: u64, inventory: &SchemaInventory,
    ) -> Result<()> {
        self.admitted = CustodyEdep::admitted(&self.admitted, inventory)?;
        self.custody_edep.join_at(version, stamp)?;
        Ok(())
    }
}

impl CustodyEdep {
    pub fn admitted(predecessor: &AdmittedSchemas, inventory: &SchemaInventory) -> Result<AdmittedSchemas> {
        let mut admitted = predecessor.clone();
        for (family, id) in [
            (CustodyEdep::NAME, CustodyEdep::ID),
            (CustodyEdepHistory::NAME, CustodyEdepHistory::ID),
        ] {
            if !admitted.schemas().any(|entry| entry == (family, id)) {
                admitted = admitted.apply(SchemaAdmitted::from_single(family, id), inventory)?;
            }
        }
        Ok(admitted)
    }
}

impl DbHead {
    /// Folds the stamp paired with the committing owner record at this head's cut.
    pub fn with_custody_edep(&self, stamp: &CustodyEdep) -> Result<Self> {
        let mut next = self.clone();
        next.index_mut().fold_custody_edep(stamp, &crate::catalog::roots::base_inventory())?;
        Ok(next)
    }

    /// Joins a lifecycle stamp at its first new version, after inheriting or rewinding the owner.
    pub fn with_edep_at(&self, at: Version, stamp: Option<u64>) -> Result<Self> {
        let Some(stamp) = stamp else { return Ok(self.clone()) };
        let mut next = self.clone();
        next.index_mut().join_edep_at(at, stamp, &crate::catalog::roots::base_inventory())?;
        Ok(next)
    }

    pub fn with_stamped_restore_head(&self, at: Version, stamp: u64, birth: bool) -> Result<Self> {
        use rtdb_value::coord::{Cut, TimedCut};

        let head = self.head();
        let advanced = self.advance(TimedCut {
            basis: Cut::new(head.basis.database_id(), at.0),
            system_time: head.system_time,
        })?.admit_schemas(
            SchemaAdmitted::from_single(EdepHeadRestore::NAME, EdepHeadRestore::ID),
            &crate::catalog::roots::base_inventory(),
        )?;
        if birth {
            advanced.with_edep_at_birth(at, stamp)
        } else {
            advanced.with_edep_at(at, Some(stamp))
        }
    }

    fn with_edep_at_birth(&self, at: Version, stamp: u64) -> Result<Self> {
        let held = &self.index().custody_edep.0;
        if held.last_version() != Some(at) {
            return self.with_edep_at(at, Some(stamp));
        }
        let mut next = self.clone();
        if held.rise(at, stamp) == Rise::Twice {
            Arc::make_mut(&mut next.index_mut().custody_edep.0).restate_last(stamp);
        }
        Ok(next)
    }

    /// Copies the giver's as-of-Place register to a newly split owner.
    pub fn with_split_custody_edep(
        &self, giver: &IndexHead, place: Version, routing_generation: Option<u64>,
    ) -> Result<Self> {
        if place.0 == 0 || routing_generation.is_none_or(|epoch| place.0 > epoch) {
            return Err(invalid("An erasure dependency carry requires a folded Place"));
        }
        let Some(carried) = giver.edep_at(place) else { return Ok(self.clone()); };
        let mut next = self.clone();
        next.index_mut().join_edep_at(place, carried, &crate::catalog::roots::base_inventory())?;
        Ok(next)
    }
}

#[cfg(test)]
mod tests;
