use std::num::NonZeroU64;

use prost::Message;
use rtdb_history::admission::SchemaAdmitted;
use rtdb_log::head_annex::FounderRevision;
use rtdb_value::{error::Result, schema::{Schema, SchemaId}};

use crate::{proto, schemas::{FOUNDER_REVISION_FLOOR_ID, FOUNDER_REVISION_FLOOR_NAME}};

use super::{DbHead, snapshots::invalid};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct FounderRevisionFloor {
    founder: [u8; 16],
    revision: FounderRevision,
}

impl Schema for FounderRevisionFloor {
    const NAME: &'static str = FOUNDER_REVISION_FLOOR_NAME;
    const ID: SchemaId = FOUNDER_REVISION_FLOOR_ID;

    fn encode(&self) -> Result<Vec<u8>> {
        Ok(proto::FounderRevisionFloor {
            founder: self.founder.to_vec(), revision: self.revision.revision.get(),
            body_sha256: self.revision.body_digest.to_vec(),
        }.encode_to_vec())
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        let malformed = || invalid("The founder revision floor is malformed");
        let wire = proto::FounderRevisionFloor::decode(bytes).map_err(|_| malformed())?;
        let founder = wire.founder.try_into().map_err(|_| malformed())?;
        let revision = NonZeroU64::new(wire.revision).ok_or_else(malformed)?;
        let body_digest = wire.body_sha256.try_into().map_err(|_| malformed())?;
        let floor = Self { founder, revision: FounderRevision { revision, body_digest } };
        if founder == [0; 16] || floor.encode()? != bytes { return Err(malformed()); }
        Ok(floor)
    }
}

impl DbHead {
    pub fn historical_founder_revision(&self) -> Option<FounderRevision> {
        self.index.founder_revision.map(|floor| floor.revision)
    }

    /// An authenticated issuer action advances this cut's historical floor. Roots retain that exact fold.
    pub fn fold_founder_revision(&mut self, founder: [u8; 16], revision: FounderRevision) -> Result<()> {
        if founder != self.lineage_id().0 {
            return Err(invalid("The issuer opening names another founder"));
        }
        if let Some(known) = self.historical_founder_revision() && !revision.advances(known)? { return Ok(()); }
        let index = self.index_mut();
        if !index.admitted.schemas().any(|entry| entry == (FounderRevisionFloor::NAME, FounderRevisionFloor::ID)) {
            index.admitted = index.admitted.apply(
                SchemaAdmitted::from_single(FounderRevisionFloor::NAME, FounderRevisionFloor::ID),
                &crate::catalog::roots::host_inventory(),
            )?;
        }
        index.founder_revision = Some(FounderRevisionFloor { founder, revision });
        Ok(())
    }
}

impl FounderRevisionFloor {
    pub(super) fn require_founder(self, founder: [u8; 16]) -> Result<()> {
        if self.founder == founder { Ok(()) }
        else { Err(invalid("The founder revision snapshot belongs to another lineage")) }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn historical_founder_revision_survives_a_checkpoint_and_refuses_rollback_and_equivocation() {
        let founder = [1; 16];
        let floor = FounderRevision { revision: NonZeroU64::new(4).unwrap(), body_digest: [4; 32] };
        let mut writing = DbHead::genesis(founder);
        assert!(writing.snapshots().unwrap().section(FounderRevisionFloor::NAME).is_none());
        writing.fold_founder_revision(founder, floor).unwrap();
        let snapshot = writing.snapshots().unwrap();
        let inventory = crate::catalog::roots::host_inventory();
        let mut replay = DbHead::restore(&snapshot, &inventory).unwrap();
        assert_eq!(replay.historical_founder_revision(), Some(floor));
        replay.fold_founder_revision(founder, floor).unwrap();
        assert!(replay.fold_founder_revision(founder, FounderRevision { revision: NonZeroU64::MIN, ..floor }).is_err());
        assert!(replay.fold_founder_revision(founder, FounderRevision { body_digest: [9; 32], ..floor }).is_err());
        assert!(replay.fold_founder_revision([2; 16], floor).is_err());
        assert_eq!(replay.historical_founder_revision(), Some(floor));
        let without_floor = rtdb_history::Entry::new(snapshot.sections().iter()
            .filter(|section| section.family() != FounderRevisionFloor::NAME).cloned().collect()).unwrap();
        assert!(DbHead::restore(&without_floor, &inventory).is_err());
    }
}
