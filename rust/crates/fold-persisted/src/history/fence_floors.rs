//! The optional checkpoint image of the non-rewound tenure-fence floors.

use std::collections::BTreeMap;
use std::num::NonZeroU64;

use prost::Message;
use rtdb_typed::fence::{
    issued::{issued_form, issued_of, IssuedForm},
    FenceAuthority, FenceId, FenceIncarnation, FenceIssuer, FenceKey, FenceLineage, FenceNamespace,
    FenceRegister, FenceSpan, FenceUpper, FenceValue, LineageStamp,
};
use rtdb_value::{
    coord::{DatabaseId, Version},
    error::Result,
    needed::counted,
    schema::{Schema, SchemaId},
};

use super::{folded_fields::{issuer_numbers, IssuerNumbers}, snapshots::{invalid, listed, malformed, SNAPSHOT}};
use crate::{
    proto::{self, fence_floors as wire},
    schemas::{FENCE_FLOORS_ID, FENCE_FLOORS_NAME},
};

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct FenceFloors(pub FenceRegister);

impl FenceFloors {
    #[allow(clippy::expect_used, reason = "The register keeps each entry, seal and confirmation in the group of its own ledger, and every group is listed first.")]
    fn wire(&self) -> proto::FenceFloors {
        let mut ledgers: BTreeMap<_, _> = self
            .0
            .ledgers()
            .map(|(namespace, ledger, enrollment)| {
                (
                    (namespace, ledger),
                    wire::Ledger {
                        namespace: Some(namespace.0.to_vec()),
                        ledger_id: Some(ledger.0.to_vec()),
                        enrolled: Some(enrollment.is_some()),
                        entries: Vec::new(),
                        seals: Vec::new(),
                        confirmations: Vec::new(),
                        enrollment: enrollment.map(issuer_to_wire),
                        active_enrollment: Some(self.0.claim_enrollment(namespace, ledger).is_some()),
                        entries_count: None,
                        seals_count: None,
                        confirmations_count: None,
                    },
                )
            })
            .collect();
        for entry in self.0.entries() {
            let scope = (entry.fence.namespace, entry.fence.key.lineage.ledger);
            let value = match entry.value {
                FenceValue::At(at) => wire::entry::Value::At(at.get()),
                FenceValue::Sealed => wire::entry::Value::Sealed(wire::Sealed {}),
            };
            ledgers
                .get_mut(&scope)
                .expect("entry's ledger")
                .entries
                .push(wire::Entry {
                    key: Some(entry.fence.key.bytes().to_vec()),
                    value: Some(value),
                    raised_at: Some(entry.raised_at.0),
                });
        }
        for range in self.0.seals() {
            let scope = (range.namespace, range.span.from().ledger);
            let upper = match range.span.upper() {
                FenceUpper::To(to) => wire::seal::Upper::To(to.bytes().to_vec()),
                FenceUpper::IdEnd => wire::seal::Upper::IdEnd(wire::Sealed {}),
            };
            ledgers
                .get_mut(&scope)
                .expect("range's ledger")
                .seals
                .push(wire::Seal {
                    from: Some(range.span.from().bytes().to_vec()),
                    upper: Some(upper),
                    raised_at: Some(range.raised_at.0),
                });
        }
        for confirmation in self.0.confirmations() {
            let range = confirmation.range;
            let scope = (range.namespace, range.span.from().ledger);
            ledgers
                .get_mut(&scope)
                .expect("confirmation's ledger")
                .confirmations
                .push(wire::Confirmation {
                    lineage: Some(range.span.from().bytes().to_vec()),
                    incarnation: Some(confirmation.incarnation.bytes().to_vec()),
                    raised_at: Some(range.raised_at.0),
                });
        }
        for ledger in ledgers.values_mut() {
            ledger.entries_count = Some(counted(&ledger.entries));
            ledger.seals_count = Some(counted(&ledger.seals));
            ledger.confirmations_count = Some(counted(&ledger.confirmations));
        }
        proto::FenceFloors {
            ledgers_count: Some(ledgers.len() as u64),
            ledgers: ledgers.into_values().collect(),
            authorities_count: Some(self.0.authorities().count() as u64),
            authorities: self
                .0
                .authorities()
                .map(|(namespace, authority)| wire::Authority {
                    namespace: Some(namespace.0.to_vec()),
                    floor: Some(issuer_to_wire(authority.floor())),
                    highest_stamp: authority.highest_stamp().map(|stamp| wire::Stamp {
                        issuer: Some(issuer_to_wire(stamp.issuer())),
                        sealed_ids_count: Some(stamp.sealed_ids().len() as u64),
                        sealed_ids: stamp.sealed_ids().iter().map(|id| id.0.to_vec()).collect(),
                        sealed_below: Some(stamp.sealed_below().bytes().to_vec()),
                    }),
                })
                .collect(),
        }
    }
}

impl Schema for FenceFloors {
    const NAME: &'static str = FENCE_FLOORS_NAME;
    const ID: SchemaId = FENCE_FLOORS_ID;

    fn encode(&self) -> Result<Vec<u8>> {
        if self.0.is_empty() {
            return Err(invalid("An empty fence floor image must be absent"));
        }
        Ok(self.wire().encode_to_vec())
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        let message = proto::FenceFloors::decode(bytes).map_err(malformed)?;
        let mut image = FenceRegister::default();
        for ledger in &message.ledgers {
            let namespace = FenceNamespace(SNAPSHOT.fixed(ledger.namespace.as_deref(), "a fence ledger's namespace")?);
            let id = DatabaseId(SNAPSHOT.fixed(ledger.ledger_id.as_deref(), "a fence ledger's id")?);
            image.remember_ledger(namespace, id);
            let enrolled = SNAPSHOT.required(ledger.enrolled, "whether a fence ledger is enrolled")?;
            let active = SNAPSHOT.required(ledger.active_enrollment, "whether a fence ledger's enrollment is active")?;
            if enrolled != ledger.enrollment.is_some() {
                return Err(invalid("A fence ledger is enrolled exactly where it names the issuer of its enrollment"));
            }
            if let Some(enrollment) = ledger.enrollment.as_ref() {
                let issuer = issuer_of(Some(enrollment))?;
                image.store_enrollment(namespace, id, issuer, active)
                    .map_err(|_| invalid("Conflicting enrollment stamps"))?;
            }
            for seal in &ledger.seals {
                let from = FenceLineage::from_bytes(SNAPSHOT.fixed(seal.from.as_deref(), "a fence seal's lower bound")?);
                let upper = match &seal.upper {
                    Some(wire::seal::Upper::To(to)) => {
                        FenceUpper::To(FenceLineage::from_bytes(SNAPSHOT.fixed(Some(to), "a fence seal's upper bound")?))
                    }
                    Some(wire::seal::Upper::IdEnd(_)) => FenceUpper::IdEnd,
                    None => return Err(invalid("A fence seal is missing its upper bound")),
                };
                let span = FenceSpan::new(from, upper)
                    .ok_or_else(|| invalid("A fence seal's bounds must define a ledger range"))?;
                image.seal(namespace, span, raised_at(seal.raised_at)?);
            }
            for entry in &ledger.entries {
                let key = FenceKey::from_bytes(SNAPSHOT.fixed(entry.key.as_deref(), "a fence's key")?);
                let value = match &entry.value {
                    Some(wire::entry::Value::At(at)) => FenceValue::at(*at)
                        .ok_or_else(|| invalid("A fence value must be positive"))?,
                    Some(wire::entry::Value::Sealed(_)) => FenceValue::Sealed,
                    None => return Err(invalid("A fence is missing its value")),
                };
                image.raise(
                    FenceId { namespace, key },
                    value,
                    raised_at(entry.raised_at)?,
                );
            }
            for confirmation in &ledger.confirmations {
                let lineage = FenceLineage::from_bytes(SNAPSHOT.fixed(confirmation.lineage.as_deref(), "a fence confirmation's lineage")?);
                let incarnation =
                    FenceIncarnation::from_bytes(SNAPSHOT.fixed(confirmation.incarnation.as_deref(), "a fence confirmation's incarnation")?);
                image.confirm(
                    namespace,
                    lineage,
                    incarnation,
                    raised_at(confirmation.raised_at)?,
                );
            }
        }
        for authority in &message.authorities {
            let namespace = FenceNamespace(SNAPSHOT.fixed(authority.namespace.as_deref(), "a fence authority's namespace")?);
            let floor = issuer_of(authority.floor.as_ref())?;
            let highest_stamp = authority.highest_stamp.as_ref().map(stamp_of).transpose()?;
            let authority = FenceAuthority::new(floor, highest_stamp).map_err(|_| {
                invalid("A fence authority checkpoint names inconsistent generations")
            })?;
            image.restore_authority(namespace, authority).map_err(|_| {
                invalid("Fence authority checkpoints disagree on a namespace generation")
            })?;
        }
        // The canonical form counts each of its lists, so one that got lost, or that lacks its count, is refused here.
        let section = Self(image);
        if section.0.is_empty() || section.wire() != message {
            return Err(invalid(
                "Fence floors must be nonempty and canonical within each distinct ordered ledger",
            ));
        }
        Ok(section)
    }
}

pub(super) fn issuer_to_wire(issuer: FenceIssuer) -> wire::Issuer {
    let issued = issuer.issued();
    let IssuedForm { store_epoch, generation, lineage } = issued_form(&issued);
    wire::Issuer { generation, lineage: Some(lineage.to_vec()), store_epoch }
}

pub(super) fn issuer_of(issuer: Option<&wire::Issuer>) -> Result<FenceIssuer> {
    let issuer = issuer.ok_or_else(|| invalid("Fence authority must name an issuer"))?;
    let lineage = issuer.lineage.as_deref().unwrap_or_default();
    let IssuerNumbers { generation, store_epoch } = issuer_numbers(issuer);
    issued_of(IssuedForm { store_epoch, generation, lineage })
        .map(FenceIssuer::from).map_err(|refused| invalid(refused.to_string()))
}

pub(super) fn stamp_of(stamp: &wire::Stamp) -> Result<LineageStamp> {
    let issuer = issuer_of(stamp.issuer.as_ref())?;
    let sealed_ids = SNAPSHOT.set(
        listed(stamp.sealed_ids_count, stamp.sealed_ids.clone(), "sealed_ids")?.iter().map(|id| SNAPSHOT.fixed(Some(id), "a sealed ledger's id").map(DatabaseId)),
        "a sealed ledger",
    )?;
    let sealed_below = FenceLineage::from_bytes(SNAPSHOT.fixed(stamp.sealed_below.as_deref(), "a fence stamp's seal")?);
    LineageStamp::new(issuer, sealed_ids, sealed_below)
        .ok_or_else(|| invalid("A fence stamp seals its current lineage"))
}

fn raised_at(at: Option<u64>) -> Result<Version> {
    at.and_then(NonZeroU64::new)
        .map(|at| Version(at.get()))
        .ok_or_else(|| invalid("A fence floor must name a positive change version"))
}

impl super::DbHead {
    pub fn fence_floors(&self) -> &FenceRegister {
        &self.index.fence_floors.0
    }

    pub fn fence_incarnation(&self) -> FenceIncarnation {
        FenceIncarnation {
            database: DatabaseId(self.index.cut.basis.database_id()),
            marker: rtdb_value::coord::Version(self.newest_incarnation()),
        }
    }

    /// Install this edition of the ordered register in the resulting head.
    pub fn with_fence_floors(&self, floors: FenceRegister) -> Self {
        let mut next = self.clone();
        next.index_mut().fence_floors = FenceFloors(floors);
        next
    }

    /// A birth or promotion joins the latest source listings before any admission in the new incarnation.
    pub fn with_inherited_fence_floors<'a>(
        &self,
        listings: impl IntoIterator<Item = &'a FenceRegister>,
    ) -> Result<Self> {
        let mut floors = self.fence_floors().clone();
        for listing in listings {
            floors
                .join(listing)
                .map_err(|_| invalid("Fence floor listings disagree on namespace authority"))?;
        }
        floors.reset_confirmations();
        floors.clear_claim_enrollments();
        Ok(self.with_fence_floors(floors))
    }
}

#[cfg(test)]
mod tests;
