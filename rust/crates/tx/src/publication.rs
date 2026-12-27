//! Assemble the authenticated cell-keyed parts of one staged publication into one typed decision.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod publication_step;

use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use rtdb_fold_persisted::snapshot::Snapshot;
use rtdb_typed::{erase::binding::BindingRef, judge::stage_rights::UnitWrite, fence::FenceIncarnation, submit::{Guard, HistoryWindow, Mutation, Submit}};
use {rtdb_value::{coord::LogId, hash::Digest, id::{KEY_PLACE_COLUMN, PlacementClass, TableRef}, key_id::{UnitAnchorKey, KeyId}}, rtdb_domain::retry_identity::RetryIdentity};
use rtdb_domain::{cell::{CellRange}};
use rtdb_domain::cell::Cell;
use rtdb_value::timestamp::Timestamp;
use sha2::{Digest as _, Sha256};

use rtdb_tx_contract::proto;
use crate::family::{array, fences, typed::{guard, guard_of, mutation, mutation_of}};

/// Scope of a publication and its receipt key.
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct PublicationId {
    pub database: LogId,
    pub principal: Digest,
    pub key: RetryIdentity,
}

impl PublicationId {
    /// An inline Submit and a staged Publish share the attempt's receipt and settle the same pins.
    pub fn receipt_key(&self) -> RetryIdentity {
        rtdb_typed::submit::receipt_key(&self.principal, &self.key)
    }
}

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod address;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod gathered;
mod stored_body;
pub use stored_body::StoredPartBody;
pub use address::{PartCell, PartKey, directory_end, parse_entry};

impl PartCell {
    pub const HOME: Self = Self(None);

    pub fn at(cell: Cell) -> Self {
        Self(publication_step::single_cell(cell.number()))
    }

    pub fn range(range: CellRange) -> Result<Self, PartError> {
        Self::span(range.start, range.end).ok_or(PartError::InvalidEncoding)
    }

    pub fn contains(self, cell: Cell) -> bool { self.holds(cell.number()) }
}

/// An immutable part of one decision, optionally carrying request-local Stage admission.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Part {
    pub(crate) guards: Vec<Guard>,
    pub(crate) primary: Vec<Mutation>,
    fence_claims: Vec<rtdb_typed::fence::FenceClaim>,
    expected_incarnation: Option<FenceIncarnation>,
    stage_lease: Option<StageLease>,
}

/// Stage admission is request-local; the directory leaf persists the admitted deadline.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StageLease {
    Requested { until: Timestamp },
    Admitted { until: Timestamp, witnessed_upper: Timestamp },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PartError {
    UnitIdTooShort,
    WriterControl,
    InvalidEncoding,
    MissingIncarnation,
    CellMismatch,
}

/// The units that the staged rows of one part carry, those that its binding references name included.
pub struct StageUnits {
    units: BTreeSet<Vec<u8>>,
    /// The unit of each binding reference, in part order.
    bound: Vec<(crate::anchors::StageBindingLocation, Vec<u8>)>,
    /// What the Stage of the part looked up of them.
    looked_up: Option<Arc<rtdb_erase_ledger::looked_up::OwnAnswers>>,
}

impl StageUnits {
    pub fn is_empty(&self) -> bool { self.units.is_empty() }

    /// The same units, asked with the answers that their Stage keeps.
    pub fn asking(self, own: Option<&Arc<rtdb_erase_ledger::looked_up::OwnAnswers>>) -> Self { Self { looked_up: own.cloned(), ..self } }

    pub(crate) fn looked_up(&self) -> Option<&Arc<rtdb_erase_ledger::looked_up::OwnAnswers>> { self.looked_up.as_ref() }

    pub(crate) fn units(&self) -> impl Iterator<Item = &Vec<u8>> { self.units.iter() }

    pub(crate) fn bound(&self) -> impl Iterator<Item = (crate::anchors::StageBindingLocation, &Vec<u8>)> {
        self.bound.iter().map(|(location, unit)| (*location, unit))
    }
}

fn is_writer_control(op: &Mutation) -> bool {
    publication_step::writer_control(
        matches!(op, Mutation::SweepExpired(_)), matches!(op, Mutation::ReclaimBounds(_)),
        matches!(op, Mutation::SeedBound(_)), matches!(op, Mutation::ExpireIndexStage(_)), matches!(op, Mutation::Fence(_)),
    )
}

impl Part {
    pub fn new(mut guards: Vec<Guard>, primary: Vec<Mutation>) -> Result<Self, PartError> {
        if primary.iter().any(is_writer_control) {
            return Err(PartError::WriterControl);
        }
        for guard in &mut guards { guard.resolve_literal_union(); }
        Ok(Self { guards, primary, fence_claims: Vec::new(), expected_incarnation: None, stage_lease: None })
    }

    pub fn with_fence_claims(mut self, claims: Vec<rtdb_typed::fence::FenceClaim>) -> Self {
        self.fence_claims = claims;
        self
    }

    pub fn fence_claims(&self) -> &[rtdb_typed::fence::FenceClaim] {
        &self.fence_claims
    }

    pub fn with_expected_incarnation(mut self, incarnation: Option<FenceIncarnation>) -> Result<Self, PartError> {
        self.expected_incarnation = incarnation;
        self.require_expected_incarnation()?;
        Ok(self)
    }

    pub fn expected_incarnation(&self) -> Option<FenceIncarnation> { self.expected_incarnation }

    fn require_expected_incarnation(&self) -> Result<(), PartError> {
        if self.expected_incarnation.is_none() && self.guards.iter().any(|guard| matches!(guard, Guard::Global { .. })) {
            return Err(PartError::MissingIncarnation);
        }
        Ok(())
    }

    pub fn with_stage_lease(mut self, lease: Option<StageLease>) -> Self {
        self.stage_lease = lease;
        self
    }

    pub fn stage_lease(&self) -> Option<StageLease> { self.stage_lease }

    pub fn guards(&self) -> impl Iterator<Item = &Guard> {
        self.guards.iter()
    }


    /// The canonical typed payload for durable part storage. Its enclosing stage record binds the publication and name.
    pub fn encode(&self) -> Vec<u8> {
        use prost::Message as _;
        publication_part(self).encode_to_vec()
    }

    /// Open a durable part's exact canonical bytes.
    pub fn decode(bytes: &[u8]) -> Result<Self, PartError> {
        use prost::Message as _;
        if bytes.first() == Some(&0) { return Err(PartError::InvalidEncoding); }
        let encoded = rtdb_tx_contract::proto::PublicationPart::decode(bytes).map_err(|_| PartError::InvalidEncoding)?;
        let part = publication_part_of(encoded)?;
        if part.encode() != bytes { return Err(PartError::InvalidEncoding); }
        Ok(part)
    }

    /// Units carried by rows this part can create and by removals it can make, including the condition's counter creations.
    pub fn new_units(&self) -> BTreeSet<Vec<u8>> {
        let mut units = rtdb_typed::submit::new_units(self.ops());
        units.extend(self.stage_binding_refs().map(|(_, binding)| binding.intent.unit().bytes()));
        units
    }

    /// Stable custody keys for the newly staged row bytes.
    pub fn units(&self) -> BTreeSet<KeyId> {
        self.new_units().into_iter().map(|unit| KeyId::of(&unit)).collect()
    }

    fn ops(&self) -> impl Iterator<Item = &Mutation> {
        self.primary.iter()
    }

    /// Binding references in part mutation order, with their index in each carrier.
    pub fn stage_binding_refs(&self) -> impl Iterator<Item = (crate::anchors::StageBindingLocation, &BindingRef)> {
        use crate::anchors::StageBindingLocation;
        self.ops().enumerate().flat_map(|(ordinal, op)| {
            op.binding_refs().iter().enumerate().map(move |(index, binding)| {
                (StageBindingLocation { mutation_ordinal: ordinal as u32, binding_ref_index: index as u32 }, binding)
            })
        })
    }

    /// Whether the answer to its publication tells the caller about stored rows, as a typed submission's does.
    pub fn reads_rows(&self) -> bool {
        !self.guards.is_empty() || rtdb_typed::submit::reads_rows(&self.primary)
    }

    pub fn carries_erasure(&self) -> bool {
        self.ops().any(|op| matches!(op, Mutation::Erase(_)))
    }

    pub fn require_interest_admission(&self) -> rtdb_value::error::Result<()> {
        rtdb_typed::submit::interest::require_admission(self.ops())
    }

    pub(crate) fn unit_writes(&self) -> impl Iterator<Item = UnitWrite<'_>> {
        self.ops().filter_map(UnitWrite::of)
    }

    /// Validate all operations before admitting durable bytes.
    pub fn validate_cell(&self, snapshot: &Snapshot, scope: PartCell) -> Result<(), PartError> {
        let placed = PlacementClass::PlaceBy { column: KEY_PLACE_COLUMN.into() };
        Self::check_cell(snapshot, scope, self.ops(), |table| stage_class(snapshot, scope, table, &placed))
    }

    /// Validate a Stage and locate every unit it can carry.
    pub fn validate_stage(&self, snapshot: &Snapshot, scope: PartCell) -> Result<StageUnits, PartError> {
        self.require_expected_incarnation()?;
        if self.carries_erasure() {
            return Err(PartError::WriterControl);
        }
        rtdb_typed::submit::validate_unit_ids(self.ops()).map_err(|_| PartError::UnitIdTooShort)?;
        self.validate_cell(snapshot, scope)?;
        let mut units = BTreeSet::new();
        for op in self.ops() {
            match op {
                Mutation::Put { row, .. } => units.extend(row.units.iter().cloned()),
                Mutation::Delete { units: carried, .. } | Mutation::Retract { units: carried, .. } => units.extend(carried.iter().cloned()),
                Mutation::PutBound { row, .. } => {
                    units.extend(row.units.iter().cloned());
                    units.extend(op.binding_refs().iter().map(|binding| binding.intent.unit().bytes()));
                }
                _ => {}
            }
        }
        if units.iter().any(|unit| UnitAnchorKey::of(unit).is_err()) { return Err(PartError::UnitIdTooShort); }
        let bound = self.stage_binding_refs().map(|(location, binding)| (location, binding.intent.unit().bytes())).collect();
        Ok(StageUnits { units, bound, looked_up: None })
    }

    /// Recheck a durable part under the complete publication's catalog declarations.
    pub fn validate_publish_cell(&self, snapshot: &Snapshot, scope: PartCell, placements: &PublicationPlacements) -> Result<(), PartError> {
        Self::check_cell(snapshot, scope, &self.primary, |table| {
            publication_step::placement(placements.primary.get(table), snapshot.placement(table))
        })
    }

    fn check_cell<'a>(
        snapshot: &Snapshot, scope: PartCell, ops: impl IntoIterator<Item = &'a Mutation>,
        class: impl Fn(&TableRef) -> &'a PlacementClass,
    ) -> Result<(), PartError> {
        let ops: Vec<_> = ops.into_iter().collect();
        if scope != PartCell::HOME && ops.iter().any(|op| matches!(op,
            Mutation::Define(_) | Mutation::DefineGoverned { .. } | Mutation::DefineWithCoverage { .. } | Mutation::PrepareIndex { .. }
            | Mutation::DropTable { .. } | Mutation::Erase(_) | Mutation::SetGlobal { .. })) {
            return Err(PartError::CellMismatch);
        }
        let keys = snapshot.lineage_keys();
        for (table, key) in rtdb_typed::submit::row_addresses(ops) {
            let table = table.table_ref();
            rtdb_value::place::split_key(&key).ok_or(PartError::InvalidEncoding)?;
            let cell = crate::typed::placer::cell_for_key(keys, class(&table), &table, &key);
            if !scope.contains(cell) {
                return Err(PartError::CellMismatch);
            }
        }
        Ok(())
    }
}

fn stage_class<'a>(
    snapshot: &'a Snapshot, scope: PartCell, table: &TableRef, provisional: &'a PlacementClass,
) -> &'a PlacementClass {
    if publication_step::use_catalog(snapshot.contains_table(table), scope == PartCell::HOME) {
        snapshot.placement(table)
    } else {
        // A definition can arrive in a different part. Verify its actual class again at Publish.
        provisional
    }
}

/// Placement declarations that can locate a staged row, indexed by batch.
pub struct PublicationPlacements {
    primary: BTreeMap<TableRef, PlacementClass>,
}

impl PublicationPlacements {
    pub fn new(submit: &Submit) -> Self {
        let primary = submit.ops.iter().filter_map(|op| {
            match op {
                Mutation::Define(definition) | Mutation::DefineGoverned { def: definition, .. } | Mutation::DefineWithCoverage { def: definition, .. } if definition.place_by.is_some() => {
                    Some((definition.table.table_ref(), PlacementClass::PlaceBy { column: KEY_PLACE_COLUMN.into() }))
                }
                _ => None,
            }
        }).collect();
        Self { primary }
    }
}

/// Commitment to the exact keyed parts of a publication. The input is in ascending cell/name order.
pub fn manifest_digest<'a>(parts: impl IntoIterator<Item = (&'a PartKey, &'a Digest)>) -> Digest {
    let mut manifest = rtdb_domain::publication::Manifest::default();
    for (key, part) in parts {
        manifest.append(key.cell.0, &key.name, part);
    }
    manifest.finish()
}

/// What a Publish retry can prove after the acknowledged staging release. The manifest is taken over salted commitments
/// ([`rtdb_fold_persisted::history::StagingPartRef::commit_body`]), so without the manifest the
/// intent confirms no guess of the terminal part, whose digest is plain. The manifest outlives the leaves in the release row and in
/// the frame (`SubmitFrame.publication_manifest`). Whoever holds it with the intent can test a guess of the terminal part, until
/// the receipt is redacted or expires and the frame is dropped (`spec/erasure.allium`, the weaker claim of a Publish).
pub fn publish_intent(manifest: Digest, tail: Option<&Part>, within: Option<HistoryWindow>) -> Digest {
    use prost::Message as _;

    let mut digest = Sha256::new_with_prefix(b"rtdb.tx/staged-publication/intent\0");
    digest.update(manifest);
    digest.update([u8::from(tail.is_some())]);
    if let Some(tail) = tail {
        digest.update(Sha256::digest(tail.encode()));
    }
    if let Some(window) = within {
        digest.update(crate::family::typed::history_window(window).encode_to_vec());
    }
    digest.finalize().into()
}

/// The intent a Publish receipt retains: its [`publish_intent`] bound to the request's custody dependency and client admission tag.
/// A retry is compared against it after the staged parts are released.
pub fn retained_intent(intent: Digest, custody_edep: Option<u64>, client_admission: Option<Digest>) -> Digest {
    crate::model::bind_client_admission_fingerprint(crate::model::bind_custody_edep_fingerprint(intent, custody_edep), client_admission)
}

/// A regular typed decision over every part, in manifest order, followed by Publish's own small part.
/// The caller judges this one submission, so all rows share the time, overlay, unit closure and branch.
pub fn join<'a>(
    database: LogId, retry_key: RetryIdentity, within: Option<HistoryWindow>, parts: impl IntoIterator<Item = &'a Part>,
) -> Result<Submit, PartError> {
    let parts: Vec<&Part> = parts.into_iter().collect();
    for part in &parts { part.require_expected_incarnation()?; }
    Ok(Submit {
        fence_lineage: None, blinding: None,
        database_id: database.bytes(), retry_key, guards: gather(&parts, |part| part.guards.as_slice()),
        ops: gather(&parts, |part| part.primary.as_slice()), within,
    })
}

/// One list of the publication, whole and in manifest order.
fn gather<'a, T: Clone + 'a>(parts: &[&'a Part], list: impl Fn(&'a Part) -> &'a [T]) -> Vec<T> {
    let lists: Vec<&[T]> = parts.iter().map(|&part| list(part)).collect();
    gathered::gathered(&lists).into_iter().cloned().collect()
}

fn publication_part(part: &Part) -> proto::PublicationPart {
    proto::PublicationPart {
        guards: part.guards.iter().map(guard).collect(),
        ops: part.primary.iter().map(mutation).collect(),
        fence_claims: part.fence_claims().iter().map(fences::claim).collect(),
        expected_incarnation: part.expected_incarnation().map(|incarnation| incarnation.bytes().to_vec()),
    }
}

fn publication_part_of(wire: proto::PublicationPart) -> Result<Part, PartError> {
    let guards = wire.guards.into_iter().map(guard_of).collect::<Result<_, _>>().map_err(|_| PartError::InvalidEncoding)?;
    let ops = wire.ops.into_iter().map(mutation_of).collect::<Result<_, _>>().map_err(|_| PartError::InvalidEncoding)?;
    let fence_claims = wire.fence_claims.into_iter().map(fences::claim_of)
        .collect::<Result<_, _>>().map_err(|_| PartError::InvalidEncoding)?;
    let incarnation = wire.expected_incarnation.map(|bytes| array(bytes, "publication incarnation")
        .map(rtdb_typed::fence::FenceIncarnation::from_bytes)).transpose().map_err(|_| PartError::InvalidEncoding)?;
    Part::new(guards, ops)?
        .with_fence_claims(fence_claims).with_expected_incarnation(incarnation)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn manifest_preserves_the_directory_encoding_including_the_last_cell() {
        let body = [6; 32];
        let parts = [
            PartKey { cell: PartCell::at(Cell::Home), name: vec![1] },
            PartKey { cell: PartCell::range(CellRange { start: 5, end: Some(9) }).unwrap(), name: vec![1, 2] },
            PartKey { cell: PartCell::at(Cell::At(u64::MAX)), name: vec![3] },
        ];
        let mut directory = Sha256::new_with_prefix(b"rtdb.tx/staged-publication/cell-manifest\0");
        for key in &parts {
            directory.update(key.cell.encode());
            directory.update((key.name.len() as u64).to_be_bytes());
            directory.update(&key.name);
            directory.update(body);
        }
        let expected: Digest = directory.finalize().into();
        assert_eq!(manifest_digest(parts.iter().map(|key| (key, &body))), expected);
    }

    #[test]
    fn a_publication_manifest_changes_if_only_the_cells_change() {
        let left = PartKey { cell: PartCell::at(Cell::At(0)), name: vec![2] };
        let right = PartKey { cell: PartCell::at(Cell::At(1)), name: left.name.clone() };
        let body = rtdb_fold_persisted::history::StagingPartRef::commit_body(&[6; 32], &[]);
        assert_ne!(manifest_digest([(&left, &body)]), manifest_digest([(&right, &body)]));
        assert_ne!(PartCell::at(Cell::Home), PartCell::at(Cell::At(0)));
        assert!(PartCell::range(CellRange { start: 0, end: Some(0) }).is_err());
    }
}
