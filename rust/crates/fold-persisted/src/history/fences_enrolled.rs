//! An ordered home enrollment, folded by the deciding database and its owners.

use std::{collections::BTreeMap, num::NonZeroU64};

use prost::Message;
use rtdb_typed_model::fence::{FenceIncarnation, FenceIssuer, FenceNamespace, FenceRegister};
use rtdb_storage_encoding::{coord::DatabaseId, schema::{Schema, SchemaId}};
use rtdb_value::error::Result;

use super::{
    fence_floors::{issuer_of, issuer_to_wire},
    snapshots::{invalid, malformed, SNAPSHOT},
};
use crate::{proto, schemas::{FENCES_ENROLLED_ID, FENCES_ENROLLED_NAME}};

#[path = "fences_enrolled_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod fences_enrolled_step;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FencesEnrolled {
    pub incarnation: FenceIncarnation,
    pub open: NonZeroU64,
    pub tags: BTreeMap<(FenceNamespace, DatabaseId), FenceIssuer>,
}

impl FencesEnrolled {
    pub fn fold(&self, before: &FenceRegister, incarnation: FenceIncarnation) -> Result<FenceRegister> {
        let same_database = self.incarnation.database == incarnation.database;
        if !fences_enrolled_step::is_own(same_database, self.incarnation.marker.0, incarnation.marker.0) {
            return Err(invalid("Fence enrollment belongs to another database incarnation"));
        }
        let mut register = before.clone();
        register.clear_claim_enrollments();
        for (&(namespace, ledger), &issuer) in &self.tags {
            let same_lineage = before.enrollment(namespace, ledger).map(|tag| tag.lineage == issuer.lineage);
            if !fences_enrolled_step::keeps_lineage(same_lineage) {
                return Err(invalid("Fence open enrollment cannot change a folded tag's lineage"));
            }
            register.mark_enrolled(namespace, ledger, issuer)
                .map_err(|_| invalid("Fence open enrollment conflicts with the ordered issuer"))?;
        }
        Ok(register)
    }
}

fn tag_of(tag: &proto::fences_enrolled::Tag) -> Result<((FenceNamespace, DatabaseId), FenceIssuer)> {
    let namespace = FenceNamespace(SNAPSHOT.fixed(tag.namespace.as_deref(), "an enrollment tag's namespace")?);
    let ledger = DatabaseId(SNAPSHOT.fixed(tag.ledger_id.as_deref(), "an enrollment tag's ledger")?);
    Ok(((namespace, ledger), issuer_of(tag.issuer.as_ref())?))
}

impl Schema for FencesEnrolled {
    const NAME: &'static str = FENCES_ENROLLED_NAME;
    const ID: SchemaId = FENCES_ENROLLED_ID;

    fn encode(&self) -> Result<Vec<u8>> {
        Ok(proto::FencesEnrolled {
            incarnation: Some(self.incarnation.bytes().to_vec()),
            open: self.open.get(),
            tags: self.tags.iter().map(|(&(namespace, ledger), &issuer)| proto::fences_enrolled::Tag {
                namespace: Some(namespace.0.to_vec()),
                ledger_id: Some(ledger.0.to_vec()),
                issuer: Some(issuer_to_wire(issuer)),
            }).collect(),
        }.encode_to_vec())
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        let wire = proto::FencesEnrolled::decode(bytes).map_err(malformed)?;
        let incarnation = FenceIncarnation::from_bytes(SNAPSHOT.fixed(wire.incarnation.as_deref(), "the enrollment's incarnation")?);
        let open = NonZeroU64::new(wire.open).ok_or_else(|| invalid("Fence enrollment requires a writer open"))?;
        let tags = wire.tags.iter().map(tag_of).collect::<Result<Vec<_>>>()?;
        SNAPSHOT.ascending(&tags, |(left, _), (right, _)| left < right, "the enrollment tags")?;
        Ok(Self { incarnation, open, tags: tags.into_iter().collect() })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_typed_model::fence::FenceLineage;
    use rtdb_storage_encoding::coord::Version;

    #[test]
    fn fence_open_reenrollment_updates_only_the_matching_incarnation_and_lineage() -> Result<()> {
        let incarnation = FenceIncarnation { database: DatabaseId([3; 16]), marker: Version(2) };
        let namespace = FenceNamespace([5; 32]);
        let ledger = DatabaseId([6; 16]);
        let lineage = FenceLineage::first(ledger);
        let old = FenceIssuer { store_epoch: 0, generation: NonZeroU64::MIN, lineage };
        let current = FenceIssuer { store_epoch: 1, ..old };
        let mut register = FenceRegister::default();
        register.mark_enrolled(namespace, ledger, old).unwrap();
        let omitted = DatabaseId([7; 16]);
        register.mark_enrolled(namespace, omitted, old).unwrap();
        let event = FencesEnrolled {
            incarnation,
            open: NonZeroU64::new(4).unwrap(),
            tags: BTreeMap::from([((namespace, ledger), current)]),
        };
        assert_eq!(FencesEnrolled::try_decode(&event.encode()?)?, event);
        assert!(event.fold(&register, FenceIncarnation { marker: Version(3), ..incarnation }).is_err());
        let folded = event.fold(&register, incarnation)?;
        assert_eq!(folded.claim_enrollment(namespace, ledger), Some(current));
        assert_eq!(folded.claim_enrollment(namespace, omitted), None);
        assert_eq!(folded.enrollment(namespace, omitted), Some(old));
        let other = FenceIssuer { lineage: FenceLineage { epoch: 1, ..lineage }, ..current };
        let changed_lineage = FencesEnrolled { tags: BTreeMap::from([((namespace, ledger), other)]), ..event };
        assert!(changed_lineage.fold(&register, incarnation).is_err());
        Ok(())
    }
}
