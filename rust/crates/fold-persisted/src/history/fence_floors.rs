//! The optional checkpoint image of the non-rewound tenure-fence floors.

use std::collections::BTreeMap;

use prost::Message;
use rtdb_typed_model::fence::{
    issued::{issued_form, issued_of, IssuedForm}, FenceAuthority, FenceId, FenceIncarnation, FenceIssuer, FenceKey,
    FenceLineage, FenceNamespace, FenceRegister, FenceSpan, FenceUpper, FenceValue, LineageStamp,
};
use rtdb_storage_encoding::{coord::{DatabaseId, Version}, schema::{Schema, SchemaId}};
use rtdb_value::error::Result;

use super::{folded_fields::{issuer_numbers, IssuerNumbers}, snapshots::{invalid, listed, malformed, SNAPSHOT}};
use rtdb_tx_contract::fold::fence_floors as wire;
use crate::{
    schemas::{FENCE_FLOORS_ID, FENCE_FLOORS_NAME},
};

#[path = "fence_floors_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod fence_floors_step;

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct FenceFloors(pub FenceRegister);

impl FenceFloors {
    fn ledger_headers(&self) -> BTreeMap<(FenceNamespace, DatabaseId), wire::Ledger> {
        self
            .0
            .ledgers()
            .map(|(namespace, ledger, enrollment)| {
                let (enrolled, active_enrollment) = fence_floors_step::enrollment_flags(
                    enrollment.is_some(), self.0.claim_enrollment(namespace, ledger).is_some(),
                );
                (
                    (namespace, ledger),
                    wire::Ledger {
                        namespace: Some(namespace.0.to_vec()),
                        ledger_id: Some(ledger.0.to_vec()),
                        enrolled,
                        entries: Vec::new(),
                        seals: Vec::new(),
                        confirmations: Vec::new(),
                        enrollment: enrollment.map(issuer_to_wire),
                        active_enrollment,
                        entries_count: None,
                        seals_count: None,
                        confirmations_count: None,
                    },
                )
            })
            .collect()
    }

    #[allow(clippy::expect_used, reason = "The register keeps each entry, seal and confirmation in the group of its own ledger, and every group is listed first.")]
    fn write_floors(&self, ledgers: &mut BTreeMap<(FenceNamespace, DatabaseId), wire::Ledger>) {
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
    }

    #[allow(clippy::expect_used, reason = "The register keeps each entry, seal and confirmation in the group of its own ledger, and every group is listed first.")]
    fn wire(&self) -> rtdb_tx_contract::fold::FenceFloors {
        let mut ledgers = self.ledger_headers();
        self.write_floors(&mut ledgers);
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
            (ledger.entries_count, ledger.seals_count, ledger.confirmations_count) = fence_floors_step::ledger_counts(
                ledger.entries.len(), ledger.seals.len(), ledger.confirmations.len(),
            );
        }
        rtdb_tx_contract::fold::FenceFloors {
            ledgers_count: fence_floors_step::list_count(ledgers.len()),
            ledgers: ledgers.into_values().collect(),
            authorities_count: fence_floors_step::list_count(self.0.authorities().count()),
            authorities: self
                .0
                .authorities()
                .map(|(namespace, authority)| wire::Authority {
                    namespace: Some(namespace.0.to_vec()),
                    floor: Some(issuer_to_wire(authority.floor())),
                    highest_stamp: authority.highest_stamp().map(|stamp| wire::Stamp {
                        issuer: Some(issuer_to_wire(stamp.issuer())),
                        sealed_ids_count: fence_floors_step::list_count(stamp.sealed_ids().len()),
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
        if !fence_floors_step::write_image(self.0.is_empty()) {
            return Err(invalid("An empty fence floor image must be absent"));
        }
        Ok(self.wire().encode_to_vec())
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        let message = rtdb_tx_contract::fold::FenceFloors::decode(bytes).map_err(malformed)?;
        let mut image = FenceRegister::default();
        for ledger in &message.ledgers {
            restore_ledger(&mut image, ledger)?;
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
        let empty = section.0.is_empty();
        if !fence_floors_step::read_image(empty, !empty && section.wire() == message) {
            return Err(invalid(
                "Fence floors must be nonempty and canonical within each distinct ordered ledger",
            ));
        }
        Ok(section)
    }
}

fn restore_seal(image: &mut FenceRegister, namespace: FenceNamespace, seal: &wire::Seal) -> Result<()> {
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
    Ok(())
}

fn restore_entry(image: &mut FenceRegister, namespace: FenceNamespace, entry: &wire::Entry) -> Result<()> {
    let key = FenceKey::from_bytes(SNAPSHOT.fixed(entry.key.as_deref(), "a fence's key")?);
    let value = match &entry.value {
        Some(wire::entry::Value::At(at)) => fence_floors_step::floor_value(*at).and_then(FenceValue::at)
            .ok_or_else(|| invalid("A fence value must be positive"))?,
        Some(wire::entry::Value::Sealed(_)) => FenceValue::Sealed,
        None => return Err(invalid("A fence is missing its value")),
    };
    image.raise(
        FenceId { namespace, key },
        value,
        raised_at(entry.raised_at)?,
    );
    Ok(())
}

fn restore_confirmation(image: &mut FenceRegister, namespace: FenceNamespace, confirmation: &wire::Confirmation) -> Result<()> {
    let lineage = FenceLineage::from_bytes(SNAPSHOT.fixed(confirmation.lineage.as_deref(), "a fence confirmation's lineage")?);
    let incarnation =
        FenceIncarnation::from_bytes(SNAPSHOT.fixed(confirmation.incarnation.as_deref(), "a fence confirmation's incarnation")?);
    image.confirm(
        namespace,
        lineage,
        incarnation,
        raised_at(confirmation.raised_at)?,
    );
    Ok(())
}

fn restore_ledger(image: &mut FenceRegister, ledger: &wire::Ledger) -> Result<()> {
    let namespace = FenceNamespace(SNAPSHOT.fixed(ledger.namespace.as_deref(), "a fence ledger's namespace")?);
    let id = DatabaseId(SNAPSHOT.fixed(ledger.ledger_id.as_deref(), "a fence ledger's id")?);
    image.remember_ledger(namespace, id);
    let enrolled = SNAPSHOT.required(ledger.enrolled, "whether a fence ledger is enrolled")?;
    let active = SNAPSHOT.required(ledger.active_enrollment, "whether a fence ledger's enrollment is active")?;
    if !fence_floors_step::enrollment_matches(enrolled, ledger.enrollment.is_some()) {
        return Err(invalid("A fence ledger is enrolled exactly where it names the issuer of its enrollment"));
    }
    if let Some(enrollment) = ledger.enrollment.as_ref() {
        let issuer = issuer_of(Some(enrollment))?;
        image.store_enrollment(namespace, id, issuer, active)
            .map_err(|_| invalid("Conflicting enrollment stamps"))?;
    }
    for seal in &ledger.seals {
        restore_seal(image, namespace, seal)?;
    }
    for entry in &ledger.entries {
        restore_entry(image, namespace, entry)?;
    }
    for confirmation in &ledger.confirmations {
        restore_confirmation(image, namespace, confirmation)?;
    }
    Ok(())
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
    fence_floors_step::change_version(at)
        .map(Version)
        .ok_or_else(|| invalid("A fence floor must name a positive change version"))
}

impl super::DbHead {
    pub fn fence_floors(&self) -> &FenceRegister {
        &self.index.fence_floors.0
    }

    pub fn fence_incarnation(&self) -> FenceIncarnation {
        FenceIncarnation {
            database: DatabaseId(self.index.cut.basis.database_id()),
            marker: rtdb_storage_encoding::coord::Version(self.newest_incarnation()),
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
