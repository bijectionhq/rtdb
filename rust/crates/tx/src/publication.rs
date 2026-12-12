//! Assemble the authenticated cell-keyed parts of one staged publication into one typed decision.

use std::collections::{BTreeMap, BTreeSet};

use rtdb_fold_persisted::{history::StagingPartRef, snapshot::Snapshot};
use rtdb_typed::{erase::binding::{BindingRef, BoundUnit}, fence::FenceIncarnation, model::TableName, submit::{Alternative, AssertionGroup, BoundedAdd, BoundedAddGroup, Branch, Condition, Guard, HistoryWindow, Mutation, Submit}};
use rtdb_value::{cell::{Cell, CellRange}, coord::LogId, hash::Digest, id::{KEY_PLACE_COLUMN, PlacementClass, TableRef}, unit_digest::{UnitAnchorKey, UnitDigest}};
use rtdb_value::labels::ReaderScopeToken;
use rtdb_value::timestamp::Timestamp;
use sha2::{Digest as _, Sha256};

mod edit;
pub use edit::{Change, Edit, PublicationId};

/// A durable contribution has the same address when the owner of its cells moves.
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct PartKey {
    pub cell: PartCell,
    pub name: Vec<u8>,
}

/// A nonempty span of the placement space, or the unsplit home cell.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct PartCell(Option<(u64, u64)>);

impl PartCell {
    const HOME_TAG: u8 = 0xfe;
    const RANGE_TAG: u8 = 0xff;

    pub const HOME: Self = Self(None);

    pub fn at(cell: Cell) -> Self {
        Self(cell.number().map(|number| (number, number)))
    }

    pub fn range(range: CellRange) -> Result<Self, PartError> {
        let last = range.end_wide().checked_sub(1).ok_or(PartError::InvalidEncoding)? as u64;
        if range.start > last {
            return Err(PartError::InvalidEncoding);
        }
        Ok(Self(Some((range.start, last))))
    }

    pub fn cells(self) -> Option<CellRange> {
        self.0.map(|(start, last)| CellRange { start, end: last.checked_add(1) })
    }

    pub fn contains(self, cell: Cell) -> bool {
        match self.cells() {
            None => cell == Cell::Home,
            Some(range) => range.contains(cell),
        }
    }

    pub fn encoded_len(self) -> usize {
        if self.0.is_none() { 1 } else { 17 }
    }

    pub fn encode(self) -> Vec<u8> {
        match self.0 {
            None => vec![Self::HOME_TAG],
            Some((start, last)) => {
                let mut bytes = Vec::with_capacity(self.encoded_len());
                bytes.push(Self::RANGE_TAG);
                bytes.extend_from_slice(&start.to_be_bytes());
                bytes.extend_from_slice(&last.to_be_bytes());
                bytes
            }
        }
    }

    pub fn decode_prefix(bytes: &[u8]) -> Result<(Self, &[u8]), PartError> {
        match bytes.split_first() {
            Some((&Self::HOME_TAG, rest)) => Ok((Self::HOME, rest)),
            Some((&Self::RANGE_TAG, rest)) => {
                let (start, rest) = rest.split_first_chunk::<8>().ok_or(PartError::InvalidEncoding)?;
                let (last, rest) = rest.split_first_chunk::<8>().ok_or(PartError::InvalidEncoding)?;
                let (start, last) = (u64::from_be_bytes(*start), u64::from_be_bytes(*last));
                if last < start { return Err(PartError::InvalidEncoding); }
                Ok((Self(Some((start, last))), rest))
            }
            _ => Err(PartError::InvalidEncoding),
        }
    }
}

impl PartKey {
    pub fn charged_bytes(&self) -> u64 { (self.cell.encoded_len() + self.name.len()) as u64 }
}

/// An immutable part of one decision, optionally carrying request-local Stage admission.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Part {
    pub(crate) guards: Vec<Guard>,
    pub(crate) primary: Vec<Mutation>,
    pub(crate) condition: Option<Condition>,
    pub(crate) on_false: Vec<Mutation>,
    fence_claims: Vec<rtdb_typed::fence::FenceClaim>,
    tenancy_claims: Vec<rtdb_typed::tenancy::TenancyClaim>,
    expected_incarnation: Option<FenceIncarnation>,
    reader_scope_token: Option<ReaderScopeToken>,
    standing: rtdb_typed::reservation::Standing,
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
    MixedConditions,
    DuplicateAddCell,
    MissingCondition,
    MissingIncarnation,
    CellMismatch,
}

/// The tenancy premises of a Stage until its custodian installs the part.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StageTenancy {
    claims: Vec<rtdb_typed::tenancy::TenancyClaim>,
    rows: Vec<(TableRef, Vec<u8>)>,
}

impl StageTenancy {
    pub fn judge(
        &self, head: &rtdb_fold_persisted::head::HeadState, before: rtdb_value::coord::Cut,
    ) -> rtdb_value::error::Result<()> {
        head.judge_tenancy_claims_at(before, &self.claims, self.rows.iter().map(|(table, key)| (table, key.as_slice())))
            .map_err(crate::typed::tenancy::claim_refusal)
    }
}

/// Protected staged rows grouped by unit and exact writing cell.
/// The attach coordinator reads the owners of these cells at its grant.
pub struct StageUnits {
    attachments: BTreeMap<Vec<u8>, (UnitAnchorKey, BTreeSet<Cell>)>,
    pub(crate) binding_proposals: BTreeSet<BoundUnit>,
}

impl StageUnits {
    pub fn is_empty(&self) -> bool { self.attachments.is_empty() }

    pub(crate) fn units(&self) -> impl Iterator<Item = &Vec<u8>> { self.attachments.keys() }

    /// Each unit's anchor key beside the writing cell of each attachment.
    pub fn anchored_registrations(&self) -> impl Iterator<Item = (UnitAnchorKey, Cell)> + '_ {
        self.attachments.values().flat_map(|(anchor, cells)| cells.iter().map(move |cell| (*anchor, *cell)))
    }

    /// R97 routing evidence for each attached unit, including at the part custodian.
    pub fn anchor_keys(&self) -> impl Iterator<Item = UnitAnchorKey> + '_ {
        self.attachments.values().map(|(anchor, _)| *anchor)
    }

    /// The caller can still receive an erased-unit refusal naming one of its supplied units.
    pub fn into_units(self) -> BTreeSet<Vec<u8>> { self.attachments.into_keys().collect() }
}

impl Part {
    pub fn new(guards: Vec<Guard>, primary: Vec<Mutation>, alternative: Option<Alternative>) -> Result<Self, PartError> {
        let (condition, on_false) = alternative.map(|arm| (Some(arm.condition), arm.on_false)).unwrap_or_default();
        Self::fragment(guards, primary, condition, on_false)
    }

    /// Contributes operations to either arm and optionally part of the joint condition.
    pub fn fragment(
        mut guards: Vec<Guard>, mut primary: Vec<Mutation>, mut condition: Option<Condition>, mut on_false: Vec<Mutation>,
    ) -> Result<Self, PartError> {
        let mutations = primary.iter().chain(&on_false);
        if mutations.into_iter().any(|op| matches!(op, Mutation::SweepExpired(_) | Mutation::ExpireIndexStage(_) | Mutation::MoveBounds(_) | Mutation::ExternalEscrow(_) | Mutation::RaiseGenerationFloor { .. } | Mutation::Fence(_))) {
            return Err(PartError::WriterControl);
        }
        for guard in &mut guards { guard.resolve_literal_union(); }
        for op in primary.iter_mut().chain(&mut on_false) { op.resolve_observation(); }
        if let Some(condition) = &mut condition { condition.resolve_literal_unions(); }
        Ok(Self { guards, primary, condition, on_false, fence_claims: Vec::new(), tenancy_claims: Vec::new(), expected_incarnation: None, reader_scope_token: None, standing: Default::default(), stage_lease: None })
    }

    pub fn with_fence_claims(mut self, claims: Vec<rtdb_typed::fence::FenceClaim>) -> Self {
        self.fence_claims = claims;
        self
    }

    pub fn fence_claims(&self) -> &[rtdb_typed::fence::FenceClaim] {
        &self.fence_claims
    }

    pub fn with_tenancy_claims(mut self, claims: Vec<rtdb_typed::tenancy::TenancyClaim>) -> Self {
        self.tenancy_claims = claims;
        self
    }

    pub fn tenancy_claims(&self) -> &[rtdb_typed::tenancy::TenancyClaim] { &self.tenancy_claims }

    /// Claims are common to the part. Stage checks all of its potential writes.
    pub fn tenancy_stage(&self, snapshot: &Snapshot) -> Option<StageTenancy> {
        let rows: Vec<_> = rtdb_typed::submit::row_addresses(self.ops(), self.condition_adds()).into_iter()
            .map(|(table, key)| (table.table_ref(), key))
            .collect();
        if self.tenancy_claims.is_empty() && rows.iter().all(|(table, _)| snapshot.tenancy_namespace(table).is_none()) {
            return None;
        }
        Some(StageTenancy { claims: self.tenancy_claims.clone(), rows })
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

    pub fn with_reader_scope_token(mut self, admitted: Option<ReaderScopeToken>) -> Self {
        self.reader_scope_token = admitted;
        self
    }

    pub const fn reader_scope_token(&self) -> Option<ReaderScopeToken> { self.reader_scope_token }

    pub fn with_standing(mut self, standing: rtdb_typed::reservation::Standing) -> Self {
        self.standing = standing;
        self
    }

    pub fn standing(&self) -> &rtdb_typed::reservation::Standing { &self.standing }

    pub fn guards(&self) -> impl Iterator<Item = &Guard> {
        let condition = match self.condition.as_ref() {
            Some(Condition::Guards(group)) => group.guards(),
            Some(Condition::Adds(_) | Condition::RequireUnique(_) | Condition::RequireUniqueAll(_) | Condition::FitsBound(_)) | None => &[],
        };
        self.guards.iter().chain(condition)
    }

    /// Guards named on either arm, for admission only. Stage never checks their evidence.
    pub fn all_guards(&self) -> impl Iterator<Item = &Guard> {
        self.guards().chain(self.ops().filter_map(Mutation::observation))
    }

    /// The canonical typed payload for durable part storage. Its enclosing stage record binds the publication and name.
    pub fn encode(&self) -> Vec<u8> {
        use prost::Message as _;
        let payload = crate::family::typed::publication_part(self).encode_to_vec();
        let payload = crate::typed::sliced::qualify(self.primary.iter().chain(&self.on_false), payload);
        let payload = crate::typed::tenancy::seat_bytes(&self.primary, &self.on_false, payload);
        crate::typed::tenancy::stage_bytes(&self.tenancy_claims, payload)
    }

    /// Open a durable part's exact canonical bytes.
    pub fn decode(bytes: &[u8]) -> Result<Self, PartError> {
        use prost::Message as _;
        let (claims, payload) = crate::typed::tenancy::open_stage(bytes).ok_or(PartError::InvalidEncoding)?;
        let (seats, payload) = crate::typed::tenancy::open_seats(payload).ok_or(PartError::InvalidEncoding)?;
        let (sliced, payload) = crate::typed::sliced::open(payload).ok_or(PartError::InvalidEncoding)?;
        let encoded = crate::family::proto::PublicationPart::decode(payload).map_err(|_| PartError::InvalidEncoding)?;
        let mut part = crate::family::typed::publication_part_of(encoded)?;
        seats.restore(&mut part.primary, Some(&mut part.on_false)).ok_or(PartError::InvalidEncoding)?;
        crate::typed::sliced::restore(part.primary.iter_mut().chain(&mut part.on_false), sliced)
            .ok_or(PartError::InvalidEncoding)?;
        part.tenancy_claims = claims;
        if part.encode() != bytes { return Err(PartError::InvalidEncoding); }
        Ok(part)
    }

    /// Units of data carried by rows this part can create, including the condition's counter creations.
    pub fn new_units(&self) -> BTreeSet<Vec<u8>> {
        let mut units = rtdb_typed::submit::new_units(self.ops(), self.condition_adds());
        for op in self.ops() {
            if let Mutation::PutBound { bindings, .. } = op {
                units.extend(sealed_proposals(bindings).map(BoundUnit::bytes));
            }
        }
        units
    }

    /// Stable custody keys for the newly staged row bytes.
    pub fn units(&self) -> BTreeSet<UnitDigest> {
        self.new_units().into_iter().map(|unit| UnitDigest::of(&unit)).collect()
    }

    fn ops(&self) -> impl Iterator<Item = &Mutation> {
        self.primary.iter().chain(&self.on_false)
    }

    /// Binding references in part mutation order, with their index in each carrier.
    pub fn stage_binding_refs(&self) -> impl Iterator<Item = (crate::anchors::StageBindingLocation, &BindingRef)> {
        use crate::anchors::StageBindingLocation;
        self.ops().enumerate().flat_map(|(ordinal, op)| {
            let bindings = match op {
                Mutation::PutBound { bindings, .. } => bindings.as_slice(),
                _ => &[],
            };
            bindings.iter().enumerate().map(move |(index, binding)| {
                (StageBindingLocation { mutation_ordinal: ordinal as u32, binding_ref_index: index as u32 }, binding)
            })
        })
    }

    /// The exact sealed proposals a placed Stage must check in both of its arms.
    pub fn stage_bindings(&self) -> crate::anchors::StageBindings {
        let mut proposals = crate::anchors::StageBindings::new();
        for (location, binding) in self.stage_binding_refs() {
            proposals.entry(binding.intent.unit().anchor()).or_insert(location);
        }
        proposals
    }

    pub fn carries_erasure(&self) -> bool {
        self.ops().any(|op| matches!(op, Mutation::Erase(_)))
    }

    pub fn has_reaction_edits(&self) -> bool {
        self.ops().any(|op| matches!(op, Mutation::Reaction(_)))
    }

    fn condition_adds(&self) -> &[BoundedAdd] {
        match self.condition.as_ref() {
            Some(Condition::Adds(group)) => group.adds(),
            Some(Condition::Guards(_) | Condition::RequireUnique(_) | Condition::RequireUniqueAll(_) | Condition::FitsBound(_)) | None => &[],
        }
    }

    /// Validate both arms and condition adds before admitting durable bytes.
    pub fn validate_cell(&self, snapshot: &Snapshot, scope: PartCell) -> Result<(), PartError> {
        let placed = PlacementClass::PlaceBy { column: KEY_PLACE_COLUMN.into() };
        Self::check_cell(snapshot, scope, self.ops(), self.condition_adds(), |table| stage_class(snapshot, scope, table, &placed))
    }

    /// Validate a Stage and locate every unit it can carry in either arm or in a condition's counter creation.
    pub fn validate_stage(&self, snapshot: &Snapshot, scope: PartCell) -> Result<StageUnits, PartError> {
        self.require_expected_incarnation()?;
        if self.carries_erasure() {
            return Err(PartError::WriterControl);
        }
        rtdb_typed::submit::validate_unit_ids(self.ops(), self.condition_adds()).map_err(|_| PartError::UnitIdTooShort)?;
        self.validate_cell(snapshot, scope)?;
        let placed = PlacementClass::PlaceBy { column: KEY_PLACE_COLUMN.into() };
        let keys = snapshot.lineage_keys();
        let mut units: BTreeMap<_, BTreeSet<_>> = BTreeMap::new();
        let mut binding_proposals = BTreeSet::new();
        let mut collect = |table: &TableName, name: &[u8], id: &[u8], attached: &BTreeSet<Vec<u8>>| {
            if attached.is_empty() { return Ok(()); }
            let table = table.table_ref();
            let key = rtdb_value::place::row_key(name, id);
            let class = stage_class(snapshot, scope, &table, &placed);
            let cell = crate::typed::placer::cell_for_key(keys, class, snapshot.tenancy_namespace(&table), &table, &key)
                .map_err(|_| PartError::InvalidEncoding)?;
            for unit in attached { units.entry(unit.clone()).or_default().insert(cell); }
            Ok(())
        };
        for op in self.ops() {
            match op {
                Mutation::Put { table, row } => collect(table, &row.place, &row.id, &row.units)?,
                Mutation::PutBound { table, row, bindings } => {
                    let mut attached = row.units.clone();
                    attached.extend(sealed_proposals(bindings).map(BoundUnit::bytes));
                    binding_proposals.extend(sealed_proposals(bindings));
                    collect(table, &row.place, &row.id, &attached)?;
                }
                Mutation::Add(add) => collect(&add.table, &add.place, &add.id, &add.units_on_create)?,
                _ => {}
            }
        }
        for add in self.condition_adds() {
            collect(&add.table, &add.place, &add.id, &add.units_on_create)?;
        }
        let attachments = units.into_iter().map(|(unit, cells)| {
            let anchor = UnitAnchorKey::of(&unit).map_err(|_| PartError::UnitIdTooShort)?;
            Ok((unit, (anchor, cells)))
        }).collect::<Result<_, _>>()?;
        Ok(StageUnits { attachments, binding_proposals })
    }

    /// Recheck a durable part under the complete publication's catalog declarations.
    pub fn validate_publish_cell(&self, snapshot: &Snapshot, scope: PartCell, placements: &PublicationPlacements) -> Result<(), PartError> {
        Self::check_cell(snapshot, scope, &self.primary, self.condition_adds(), |table| {
            placements.primary.get(table).unwrap_or_else(|| snapshot.placement(table))
        })?;
        Self::check_cell(snapshot, scope, &self.on_false, &[], |table| {
            placements.alternative.get(table).unwrap_or_else(|| snapshot.placement(table))
        })
    }

    fn check_cell<'a>(
        snapshot: &Snapshot, scope: PartCell, ops: impl IntoIterator<Item = &'a Mutation>,
        adds: &[BoundedAdd], class: impl Fn(&TableRef) -> &'a PlacementClass,
    ) -> Result<(), PartError> {
        let ops: Vec<_> = ops.into_iter().collect();
        if scope != PartCell::HOME && ops.iter().any(|op| matches!(op,
            Mutation::Define(_) | Mutation::DefineGoverned { .. } | Mutation::DefineWithCoverage { .. } | Mutation::PrepareIndex { .. }
            | Mutation::DropTable { .. } | Mutation::Erase(_) | Mutation::SetGlobal { .. } | Mutation::SetTenancy(_))) {
            return Err(PartError::CellMismatch);
        }
        let keys = snapshot.lineage_keys();
        for (table, key) in rtdb_typed::submit::row_addresses(ops, adds) {
            let table = table.table_ref();
            rtdb_value::place::split_key(&key).ok_or(PartError::InvalidEncoding)?;
            let cell = crate::typed::placer::cell_for_key(keys, class(&table), snapshot.tenancy_namespace(&table), &table, &key)
                .map_err(|_| PartError::InvalidEncoding)?;
            if !scope.contains(cell) {
                return Err(PartError::CellMismatch);
            }
        }
        Ok(())
    }
}

/// Stage protects the sealed bytes in either arm. Publish still judges the selected binding at its ordered predecessor.
fn sealed_proposals(bindings: &[BindingRef]) -> impl Iterator<Item = BoundUnit> + '_ {
    bindings.iter().map(|binding| binding.intent.unit())
}

fn stage_class<'a>(
    snapshot: &'a Snapshot, scope: PartCell, table: &TableRef, provisional: &'a PlacementClass,
) -> &'a PlacementClass {
    if snapshot.contains_table(table) || scope == PartCell::HOME {
        snapshot.placement(table)
    } else {
        // A definition can arrive in a different part. Verify its actual class again at Publish.
        provisional
    }
}

/// Placement declarations that can locate a staged row, indexed by selected arm.
pub struct PublicationPlacements {
    primary: BTreeMap<TableRef, PlacementClass>,
    alternative: BTreeMap<TableRef, PlacementClass>,
}

impl PublicationPlacements {
    pub fn new(submit: &Submit) -> Self {
        let placements = |branch| submit.selected_ops(branch).into_iter().flatten().filter_map(|op| {
            match op {
                Mutation::Define(definition) | Mutation::DefineGoverned { def: definition, .. } | Mutation::DefineWithCoverage { def: definition, .. } if definition.place_by.is_some() => {
                    Some((definition.table.table_ref(), PlacementClass::PlaceBy { column: KEY_PLACE_COLUMN.into() }))
                }
                _ => None,
            }
        }).collect();
        Self { primary: placements(Branch::Primary), alternative: placements(Branch::Alternative) }
    }
}

/// Commitment to the exact keyed parts of a publication. The input is in ascending cell/name order.
pub fn manifest_digest<'a>(parts: impl IntoIterator<Item = (&'a PartKey, &'a Digest)>) -> Digest {
    let mut digest = Sha256::new_with_prefix(b"rtdb.tx/staged-publication/cell-manifest\0");
    for (key, part) in parts {
        digest.update(key.cell.encode());
        digest.update((key.name.len() as u64).to_be_bytes());
        digest.update(&key.name);
        digest.update(part);
    }
    digest.finalize().into()
}

/// One key per principal and publication within the database's receipt ledger.
pub fn receipt_key(principal: &Digest, key: &[u8]) -> Vec<u8> {
    Sha256::new_with_prefix(b"rtdb.data.v1/publish\0")
        .chain_update(principal)
        .chain_update(key)
        .finalize().to_vec()
}

/// What a Publish retry can prove after the acknowledged staging release.
pub fn publish_intent(manifest: Digest, tail: Option<&Part>, within: Option<HistoryWindow>) -> Digest {
    use prost::Message as _;

    let mut digest = Sha256::new_with_prefix(b"rtdb.tx/staged-publication/intent\0");
    digest.update(manifest);
    digest.update([u8::from(tail.is_some())]);
    if let Some(tail) = tail {
        digest.update(StagingPartRef::digest_body(&tail.encode()));
    }
    if let Some(window) = within {
        digest.update(crate::family::typed::history_window(window).encode_to_vec());
    }
    digest.finalize().into()
}

#[derive(Default)]
enum ConditionParts {
    #[default]
    None,
    Guards(Vec<Guard>),
    Adds(Vec<BoundedAdd>),
    Complete(Condition),
}

impl ConditionParts {
    fn append(&mut self, condition: &Condition) -> Result<(), PartError> {
        match (self, condition) {
            (slot @ Self::None, Condition::Guards(group)) => *slot = Self::Guards(group.guards().to_vec()),
            (slot @ Self::None, Condition::Adds(group)) => *slot = Self::Adds(group.adds().to_vec()),
            (slot @ Self::None, condition @ (Condition::RequireUnique(_) | Condition::RequireUniqueAll(_) | Condition::FitsBound(_))) => {
                *slot = Self::Complete(condition.clone());
            }
            (Self::Guards(guards), Condition::Guards(group)) => guards.extend_from_slice(group.guards()),
            (Self::Adds(adds), Condition::Adds(group)) => adds.extend_from_slice(group.adds()),
            (Self::Guards(_) | Self::Adds(_) | Self::Complete(_), _) => return Err(PartError::MixedConditions),
        }
        Ok(())
    }

    fn finish(self, on_false: Vec<Mutation>) -> Result<Option<Alternative>, PartError> {
        let condition = match self {
            Self::None if on_false.is_empty() => return Ok(None),
            Self::None => return Err(PartError::MissingCondition),
            Self::Guards(guards) => Condition::Guards(AssertionGroup::new(guards).ok_or(PartError::InvalidEncoding)?),
            Self::Adds(adds) => Condition::Adds(BoundedAddGroup::new(adds).ok_or(PartError::DuplicateAddCell)?),
            Self::Complete(condition) => condition,
        };
        Ok(Some(Alternative { condition, on_false }))
    }
}

/// A regular typed decision over every part, in manifest order, followed by Publish's own small part.
/// The caller judges this one submission, so all rows share the time, overlay, unit closure and branch.
pub fn join<'a>(
    database: LogId, retry_key: Vec<u8>, within: Option<HistoryWindow>, parts: impl IntoIterator<Item = &'a Part>,
) -> Result<Submit, PartError> {
    let mut guards = Vec::new();
    let mut ops = Vec::new();
    let mut condition = ConditionParts::default();
    let mut on_false = Vec::new();
    for part in parts {
        part.require_expected_incarnation()?;
        guards.extend_from_slice(&part.guards);
        ops.extend_from_slice(&part.primary);
        if let Some(member) = &part.condition {
            condition.append(member)?;
        }
        on_false.extend_from_slice(&part.on_false);
    }
    Ok(Submit {
        database_id: database.bytes(), retry_key, guards, ops, alternative: condition.finish(on_false)?, within,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_index::total::Overflow;
    use rtdb_typed::model::TableName;

    #[test]
    fn arm_observations_keep_their_scope_through_staging_and_join() {
        let guard = |byte| Guard::Witnessed { sealed: vec![byte; 32] };
        let condition = Condition::Guards(AssertionGroup::new(vec![guard(1)]).unwrap());
        let primary = Part::fragment(vec![], vec![Mutation::Observe(guard(2))], Some(condition), vec![]).unwrap();
        let fallback = Part::fragment(vec![], vec![], None, vec![Mutation::Observe(guard(3))]).unwrap();
        let primary = Part::decode(&primary.encode()).unwrap();
        let fallback = Part::decode(&fallback.encode()).unwrap();

        assert_eq!(primary.guards().cloned().collect::<Vec<_>>(), vec![guard(1)]);
        assert_eq!(fallback.guards().count(), 0);
        let submit = join(LogId::from_bytes([1; 32]), vec![1; 16], None, [&primary, &fallback]).unwrap();
        assert_eq!(submit.decision_guards(Branch::Primary).cloned().collect::<Vec<_>>(), vec![guard(1), guard(2)]);
        assert_eq!(submit.decision_guards(Branch::Alternative).cloned().collect::<Vec<_>>(), vec![guard(1), guard(3)]);
    }

    #[test]
    fn staged_standing_is_bound_to_the_canonical_part() {
        let part = Part::new(Vec::new(), Vec::new(), None).unwrap();
        let standing = rtdb_typed::reservation::Standing::new(&[[[2; 32], [1; 32]]], |set| set).unwrap();
        let admitted = part.clone().with_standing(standing.clone());
        assert_ne!(StagingPartRef::digest_body(&part.encode()), StagingPartRef::digest_body(&admitted.encode()));
        assert_eq!(Part::decode(&admitted.encode()).unwrap().standing(), &standing);
        assert!(Part::decode(&part.encode()).unwrap().standing().sets().is_empty());
    }

    #[test]
    fn a_publication_part_checks_condition_and_fallback_rows_against_its_cell() {
        use rtdb_typed::erase::binding::{BindingIntent, BoundUnit};

        let store = rtdb_unit_store::memory::writer();
        let memory = rtdb_budget::memory::MemoryBudget::new(1 << 20);
        let head = crate::transact::HeadState::empty(
            rtdb_value::coord::SpaceId([3; 32]), rtdb_fold_persisted::history::DbHead::genesis([1; 16]), &store,
            rtdb_fold_persisted::catalog::PageCache::new(memory), rtdb_format::trie::TrieConfig::default(),
            rtdb_keys::memory::lineage_keys(),
        );
        let table = TableName::new("app", "counter").unwrap();
        let class = PlacementClass::PlaceBy { column: KEY_PLACE_COLUMN.into() };
        let snapshot = head.snapshot().with_declared_placements(&[(table.table_ref(), class.clone())].into()).unwrap();
        let place = b"place";
        let cell = |id: &[u8]| {
            let keys = snapshot.lineage_keys();
            let place_at = crate::typed::placer::place_in(keys, &class, place);
            crate::typed::placer::cell_in(keys, &table.table_ref(), place_at, &rtdb_value::place::row_key(place, id))
        };
        let left = cell(b"left");
        let right = cell(b"right");
        assert_ne!(left, right);
        assert_eq!(left.place(), right.place());
        let span = CellRange::new(left.number().unwrap().min(right.number().unwrap()),
            left.number().unwrap().max(right.number().unwrap()).checked_add(1)).unwrap();
        let common = b"shared unit".to_vec();
        let other = b"other unit".to_vec();
        let binding = BoundUnit::new_dated(37, 0, [5; 10]).unwrap();
        let part = Part::new(Vec::new(), Vec::new(), Some(Alternative {
            condition: Condition::Adds(BoundedAddGroup::new(vec![BoundedAdd {
                table: table.clone(), place: place.to_vec(), id: b"left".to_vec(), column: "count".into(),
                delta: 1, min: 0, max: 10, overflow: Overflow::Refuse, expires: None,
                units_on_create: [common.clone()].into(),
            }]).unwrap()),
            on_false: vec![Mutation::PutBound { table, row: rtdb_typed::submit::PutRow {
                id: b"right".to_vec(), place: place.to_vec(), units: [common.clone(), other.clone()].into(),
                valid_from: None, valid_to: None, expires: None, columns: Default::default(),
            }, bindings: vec![BindingRef { place: place.to_vec(), subject: [7; 32], intent: BindingIntent::Existing(binding) }] }],
        })).unwrap();
        assert_eq!(part.validate_cell(&snapshot, PartCell::at(left)), Err(PartError::CellMismatch));
        assert_eq!(part.validate_cell(&snapshot, PartCell::at(right)), Err(PartError::CellMismatch));
        let units = part.validate_stage(&snapshot, PartCell::range(span).unwrap()).unwrap();
        assert_eq!(units.anchor_keys().collect::<BTreeSet<_>>(), BTreeSet::from([
            UnitAnchorKey::of(&common).unwrap(), UnitAnchorKey::of(&other).unwrap(), binding.anchor(),
        ]));
        assert_eq!(units.anchored_registrations().collect::<BTreeSet<_>>(), BTreeSet::from([
            (UnitAnchorKey::of(&common).unwrap(), left), (UnitAnchorKey::of(&common).unwrap(), right), (UnitAnchorKey::of(&other).unwrap(), right),
            (binding.anchor(), right),
        ]));
        assert_eq!(units.into_units(), part.new_units());

        let mut malformed = part;
        let Mutation::PutBound { row, .. } = &mut malformed.on_false[0] else { unreachable!() };
        row.units.insert(vec![0; 7]);
        assert!(matches!(malformed.validate_stage(&snapshot, PartCell::range(span).unwrap()), Err(PartError::UnitIdTooShort)));
    }

    fn assert_staged_condition_joined(table: TableName, condition: Condition) {
        let declaration = Part::fragment(vec![], vec![], Some(condition.clone()), vec![]).unwrap();
        let declaration = Part::decode(&declaration.encode()).unwrap();
        let row = |id: &[u8]| Mutation::Delete { table: table.clone(), place: b"registry".to_vec(), id: id.to_vec() };
        let mutations = Part::fragment(vec![], vec![row(b"primary")], None, vec![row(b"alternative")]).unwrap();
        let database = LogId::of(rtdb_value::coord::DatabaseId([1; 16]));
        let joined = join(database, vec![3; 16], None, [&declaration, &mutations]).unwrap();
        assert_eq!(joined.ops, vec![row(b"primary")]);
        assert_eq!(joined.alternative, Some(Alternative { condition, on_false: vec![row(b"alternative")] }));
        assert_eq!(join(database, vec![3; 16], None, [&declaration, &declaration]), Err(PartError::MixedConditions));
    }

    #[test]
    fn a_staged_unique_condition_is_joined_with_both_arms() {
        let table = TableName::new("app", "registry").unwrap();
        let condition = Condition::RequireUnique(rtdb_typed::submit::UniqueCondition {
            table: table.clone(), index: "by_name".into(), place: b"registry".to_vec(),
            values: vec![rtdb_typed::model::Value::Utf8("name".into())],
        });
        assert_staged_condition_joined(table, condition);
    }

    #[test]
    fn a_staged_unique_group_is_joined_with_both_arms() {
        use rtdb_typed::{model::Value, submit::{UniqueCondition, UniqueGroup}};

        let table = TableName::new("app", "registry").unwrap();
        let tuples = ["first", "second"].map(|name| UniqueCondition {
            table: table.clone(), index: "by_name".into(), place: b"registry".to_vec(), values: vec![Value::Utf8(name.into())],
        });
        let group = UniqueGroup::new(tuples.into()).unwrap();
        assert_staged_condition_joined(table, Condition::RequireUniqueAll(group));
    }

    #[test]
    fn a_staged_fit_condition_is_joined_with_both_arms() {
        let table = TableName::new("app", "registry").unwrap();
        use rtdb_typed::submit::{BoundGroup, FitCondition};
        let condition = Condition::FitsBound(FitCondition {
            bound: BoundGroup { table: table.clone(), index: "limit".into(), scope: vec![rtdb_typed::model::Value::Binary(vec![9; 32])] },
            additional_bounds: vec![BoundGroup { table: table.clone(), index: "ceiling".into(), scope: Vec::new() }],
        });
        assert_staged_condition_joined(table, condition);
    }

    #[test]
    fn a_publication_manifest_changes_if_only_the_cells_change() {
        let left = PartKey { cell: PartCell::at(Cell::At(0)), name: vec![2] };
        let right = PartKey { cell: PartCell::at(Cell::At(1)), name: left.name.clone() };
        let body = StagingPartRef::digest_body(&[]);
        assert_ne!(manifest_digest([(&left, &body)]), manifest_digest([(&right, &body)]));
        assert_ne!(PartCell::at(Cell::Home), PartCell::at(Cell::At(0)));
        assert!(PartCell::range(CellRange { start: 0, end: Some(0) }).is_err());
    }
}
