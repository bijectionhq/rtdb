//! Lazy tenancy edits and the rewindable owner register.

use std::{collections::BTreeMap, num::NonZeroU64, sync::{Arc, OnceLock}};

use prost::Message;
use rtdb_format::log_record::shard::ShardId;
use rtdb_history::{mark_fold::{TenancyLeaf, TrailKind, tree_of}, merkle::TreeRoot};
use rtdb_typed::{
    fence::{FenceIncarnation, FenceNamespace, LineageStamp},
    tenancy::{FamilyId, FamilyKey, SeatEdit, SetTenancy, Tenancy, TenancyClaim, TenancyMatch, TenancyRefusal, TenancySeat, TenancySpan},
};
use rtdb_value::{
    cell::{CellMask, CellRange, KeyHashRange},
    coord::Version,
    error::Result,
    id::{Place, TableRef},
    place::{family_of, member_coordinate, split_key},
    schema::{Schema, SchemaId},
};

use super::{
    DbHead, IndexHead, ShardPlacement, require_admitted_family,
    snapshots::{invalid, malformed, required},
};
use crate::{
    proto::{self, tenancy_edits as wire, tenancy_snapshot as snapshot},
    schemas::{TENANCY_EDITS_ID, TENANCY_EDITS_NAME, TENANCY_SNAPSHOT_ID, TENANCY_SNAPSHOT_NAME},
};

type FamilyHistory = BTreeMap<Version, Arc<Tenancy>>;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TenancyEdits {
    incarnation: FenceIncarnation,
    changes: BTreeMap<FamilyKey, SeatEdit>,
}

impl TenancyEdits {
    pub fn new(incarnation: FenceIncarnation, changes: BTreeMap<FamilyKey, SeatEdit>) -> Option<Self> {
        (!changes.is_empty()).then_some(Self { incarnation, changes })
    }

    /// Join independent seats judged at the same predecessor.
    pub fn join(&mut self, other: Self) -> std::result::Result<(), TenancyRefusal> {
        if self.incarnation != other.incarnation || other.changes.keys().any(|key| self.changes.contains_key(key)) {
            return Err(TenancyRefusal::InvalidRanges);
        }
        self.changes.extend(other.changes);
        Ok(())
    }

    fn changed_cells(&self) -> Result<CellRange> {
        let mut start = None;
        let mut end = 0;
        for (&key, change) in &self.changes {
            let place = u64::from(u32::from_be_bytes(key.prefix)) << 32;
            for range in change.seats.iter().map(|seat| seat.range).chain(change.vacate.iter().copied()) {
                let first = place | u64::from(range.start());
                start = Some(start.map_or(first, |prior: u64| prior.min(first)));
                end = end.max(u128::from(place) + u128::from(range.end()));
            }
        }
        CellRange::new(start.ok_or_else(|| invalid("A tenancy edit changes no cells"))?, u64::try_from(end).ok())
    }

    /// Projects a judged edit over the placement at its deciding predecessor. Home keeps the full edit.
    /// Other owners keep a whole span whenever any of its cells are theirs.
    pub fn owner_copies(&self, placement: &ShardPlacement, before: Version) -> Result<BTreeMap<ShardId, Self>> {
        let mut copies = BTreeMap::<ShardId, BTreeMap<FamilyKey, SeatEdit>>::new();
        for (&key, change) in &self.changes {
            let place = Place::At(key.prefix);
            let affected = || change.seats.iter().map(|seat| seat.range).chain(change.vacate.iter().copied());
            let mut cells = BTreeMap::<ShardId, Vec<CellRange>>::new();
            for (range, owner) in placement.owners_at(place, before.0)? {
                if owner.shard != ShardId::HOME {
                    cells.entry(owner.shard).or_default().push(range);
                }
            }
            let changed = CellMask::of(affected().map(coordinate_cells));
            for (shard, cells) in cells {
                let owned = CellMask::of(cells);
                let meets = |range: KeyHashRange| owned.meets(&range.in_place(key.prefix));
                if !affected().any(meets) { continue; }
                let seats: Vec<_> = change.seats.iter().copied().filter(|seat| meets(seat.range)).collect();
                let replaced = change.replaced.iter().copied().filter(|old| meets(old.range)).collect();
                // A former straddling seat is removed whole on each owner. Cover all its affected coordinates,
                // recording as vacant the parts where that owner receives no replacement seat.
                let kept = CellMask::of(seats.iter().map(|seat| coordinate_cells(seat.range)));
                let vacancy = changed.minus(&kept);
                let vacate = vacancy.runs().iter().map(|run| {
                    run.end.and_then(|end| KeyHashRange::new(run.start as u32, end))
                        .ok_or_else(|| invalid("A projected vacancy must lie within its place"))
                }).collect::<Result<_>>()?;
                copies.entry(shard).or_default().insert(key, SeatEdit { replaced, seats, vacate, decision: change.decision });
            }
        }
        let mut copies = copies.into_iter().map(|(shard, changes)| (shard, Self { incarnation: self.incarnation, changes }))
            .collect::<BTreeMap<_, _>>();
        copies.insert(ShardId::HOME, self.clone());
        Ok(copies)
    }
}

fn coordinate_cells(range: KeyHashRange) -> CellRange {
    CellRange { start: u64::from(range.start()), end: Some(range.end()) }
}

/// A checkpoint keeps the editions needed to read a retained cut and rewind to it.
#[derive(Clone, Debug, Default)]
pub(crate) struct TenancySnapshot {
    editions: BTreeMap<FamilyKey, Arc<FamilyHistory>>,
    // Clones share the derived root until an edit, adoption or rewind changes the latest editions.
    root: Arc<OnceLock<TreeRoot>>,
}

impl PartialEq for TenancySnapshot {
    fn eq(&self, other: &Self) -> bool { self.editions == other.editions }
}

impl Eq for TenancySnapshot {}

impl TenancySnapshot {
    pub(super) fn is_empty(&self) -> bool { self.editions.is_empty() }

    fn at(&self, key: FamilyKey, at: Version) -> Option<&Tenancy> {
        Self::edition_at(self.editions.get(&key)?, at)
    }

    fn edition_at(history: &FamilyHistory, at: Version) -> Option<&Tenancy> {
        history.range(..=at).next_back().map(|(_, spans)| spans.as_ref())
    }

    fn apply(&mut self, edit: &TenancyEdits, at: Version, max_spans: usize) -> Result<()> {
        let version = tenure(at.0)?;
        let mut staged = Vec::new();
        for (&key, change) in &edit.changes {
            let history = self.editions.get(&key);
            if history.and_then(|history| history.last_key_value()).is_some_and(|(&prior, _)| at <= prior) {
                return Err(invalid("A tenancy edition must advance its prior version"));
            }
            let empty = Tenancy::default();
            let before = self.at(key, at).unwrap_or(&empty);
            let seats = before.replace(change, version, edit.incarnation, max_spans)
                .map_err(|refusal| invalid(format!("A committed tenancy edit fails its compare-and-replace: {refusal:?}")))?;
            staged.push((key, Arc::new(seats)));
        }
        for (key, spans) in staged {
            self.insert(key, at, spans);
        }
        Ok(())
    }

    fn insert(&mut self, key: FamilyKey, at: Version, spans: Arc<Tenancy>) {
        Arc::make_mut(self.editions.entry(key).or_default()).insert(at, spans);
        *Arc::make_mut(&mut self.root) = OnceLock::new();
    }

    pub(super) fn rewind(&mut self, at: Version) {
        let mut changed = false;
        self.editions.retain(|_, history| {
            if history.last_key_value().is_some_and(|(&held, _)| held > at) {
                Arc::make_mut(history).retain(|held, _| *held <= at);
                changed = true;
            }
            !history.is_empty()
        });
        if changed {
            *Arc::make_mut(&mut self.root) = OnceLock::new();
        }
    }

    /// Keep the edition still in force at the floor and every later edition.
    pub(super) fn trim_below(&mut self, floor: Version) {
        for history in self.editions.values_mut() {
            if let Some((&baseline, _)) = history.range(..=floor).next_back()
                && history.first_key_value().is_some_and(|(&first, _)| first < baseline)
            {
                *history = Arc::new(history.range(baseline..).map(|(&at, spans)| (at, Arc::clone(spans))).collect());
            }
        }
    }

    pub(super) fn through(&self, at: Version) -> Self {
        let mut retained = self.clone();
        retained.rewind(at);
        retained
    }

    pub(super) fn require_through(&self, at: Version) -> Result<()> {
        if self.editions.values().any(|history| history.last_key_value().is_some_and(|(&held, _)| held > at)) {
            return Err(invalid("A tenancy snapshot has an edition above its checkpoint"));
        }
        Ok(())
    }

    fn leaves_at(&self, at: Version) -> Vec<TenancyLeaf> {
        let mut leaves = Vec::new();
        for (&key, history) in &self.editions {
            let Some(state) = Self::edition_at(history, at) else { continue };
            for span in state.spans() {
                leaves.push(TenancyLeaf {
                    cells: span.range.in_place(key.prefix), family: key.family, participant: span.participant, tenure: span.tenure.get(), decision: span.decision,
                    seated_database: span.seated_in.database.0, seated_marker: span.seated_in.marker.0,
                    claims_required: span.claims_required,
                });
            }
        }
        leaves
    }

    fn tree(&self) -> TreeRoot {
        *self.root.get_or_init(|| tree_of(&self.leaves_at(Version(u64::MAX))))
    }
}

fn fixed<const N: usize>(bytes: Vec<u8>) -> Result<[u8; N]> {
    bytes.try_into().map_err(|_| invalid("A tenancy field has the wrong width"))
}

fn tenure(value: u64) -> Result<NonZeroU64> {
    NonZeroU64::new(value).ok_or_else(|| invalid("A tenancy tenure is a positive commit version"))
}

fn range_wire(range: KeyHashRange) -> proto::TenancyRange {
    proto::TenancyRange { start: range.start(), end: range.end() }
}

fn range_of(range: proto::TenancyRange) -> Result<KeyHashRange> {
    KeyHashRange::new(range.start, range.end).ok_or_else(|| invalid("A tenancy range lies inside one place"))
}

fn seat_wire(seat: TenancySeat) -> proto::TenancySeat {
    proto::TenancySeat { range: Some(range_wire(seat.range)), participant_digest: seat.participant.to_vec(), claims_required: seat.claims_required }
}

fn seat_of(seat: proto::TenancySeat) -> Result<TenancySeat> {
    Ok(TenancySeat {
        range: range_of(required(seat.range, "a tenancy seat range")?)?,
        participant: fixed(seat.participant_digest)?,
        claims_required: seat.claims_required,
    })
}

impl Schema for TenancyEdits {
    const NAME: &'static str = TENANCY_EDITS_NAME;
    const ID: SchemaId = TENANCY_EDITS_ID;

    fn encode(&self) -> Result<Vec<u8>> {
        let changes = self.changes.iter().map(|(key, edit)| wire::Change {
            place: key.prefix.to_vec(), family: key.family.0.to_vec(), decision_digest: edit.decision.to_vec(),
            replaced: edit.replaced.iter().map(|span| proto::TenancyExpected {
                range: Some(range_wire(span.range)), participant_digest: span.participant.to_vec(), tenure: span.tenure.get(),
            }).collect(),
            seats: edit.seats.iter().copied().map(seat_wire).collect(),
            vacate: edit.vacate.iter().copied().map(range_wire).collect(),
        }).collect();
        Ok(proto::TenancyEdits { incarnation: self.incarnation.bytes().to_vec(), changes }.encode_to_vec())
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        let wire = proto::TenancyEdits::decode(bytes).map_err(malformed)?;
        let incarnation = FenceIncarnation::from_bytes(fixed(wire.incarnation)?);
        let mut changes = BTreeMap::new();
        for change in wire.changes {
            let key = FamilyKey { prefix: fixed(change.place)?, family: FamilyId(fixed(change.family)?) };
            if changes.last_key_value().is_some_and(|(&held, _)| held >= key) {
                return Err(invalid("Tenancy edits require distinct family keys in order"));
            }
            let replaced = change.replaced.into_iter().map(|span| Ok(TenancyMatch {
                range: range_of(required(span.range, "a replaced tenancy range")?)?,
                participant: fixed(span.participant_digest)?, tenure: tenure(span.tenure)?,
            })).collect::<Result<_>>()?;
            changes.insert(key, SeatEdit {
                replaced,
                seats: change.seats.into_iter().map(seat_of).collect::<Result<_>>()?,
                vacate: change.vacate.into_iter().map(range_of).collect::<Result<_>>()?,
                decision: fixed(change.decision_digest)?,
            });
        }
        Self::new(incarnation, changes).ok_or_else(|| invalid("An empty tenancy edit section is omitted"))
    }
}

impl Schema for TenancySnapshot {
    const NAME: &'static str = TENANCY_SNAPSHOT_NAME;
    const ID: SchemaId = TENANCY_SNAPSHOT_ID;

    fn encode(&self) -> Result<Vec<u8>> {
        let editions = self.editions.iter().flat_map(|(key, history)| history.iter().map(move |(&version, state)| {
            let spans = state.spans().map(|span| snapshot::Span {
                seat: Some(seat_wire(TenancySeat { range: span.range, participant: span.participant, claims_required: span.claims_required })),
                tenure: span.tenure.get(), decision_digest: span.decision.to_vec(), seated_in: span.seated_in.bytes().to_vec(),
            }).collect();
            snapshot::Edition { place: key.prefix.to_vec(), family: key.family.0.to_vec(), version: version.0, spans }
        })).collect();
        Ok(proto::TenancySnapshot { editions }.encode_to_vec())
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        let wire = proto::TenancySnapshot::decode(bytes).map_err(malformed)?;
        let mut state = Self::default();
        let mut last = None;
        for edition in wire.editions {
            let key = FamilyKey { prefix: fixed(edition.place)?, family: FamilyId(fixed(edition.family)?) };
            let version = Version(tenure(edition.version)?.get());
            if last.is_some_and(|previous| previous >= (key, version)) {
                return Err(invalid("Tenancy snapshots require ordered, distinct editions"));
            }
            let spans = edition.spans.into_iter().map(|row| {
                let seat = seat_of(required(row.seat, "a tenancy snapshot seat")?)?;
                let tenure = tenure(row.tenure)?;
                if tenure.get() > version.0 {
                    return Err(invalid("A tenancy snapshot seat postdates its edition"));
                }
                Ok(TenancySpan {
                    range: seat.range, participant: seat.participant, claims_required: seat.claims_required,
                    tenure, decision: fixed(row.decision_digest)?, seated_in: FenceIncarnation::from_bytes(fixed(row.seated_in)?),
                })
            }).collect::<Result<Vec<_>>>()?;
            let spans = Tenancy::from_ordered_spans(spans).map_err(|_| invalid("A tenancy edition's spans overlap or are out of order"))?;
            state.insert(key, version, Arc::new(spans));
            last = Some((key, version));
        }
        if state.is_empty() {
            return Err(invalid("An empty tenancy snapshot is omitted"));
        }
        Ok(state)
    }
}

impl IndexHead {
    pub(super) fn fold_tenancy(&mut self, edits: &TenancyEdits) -> Result<()> {
        let marker = Version(self.last_restore_marker().unwrap_or_default());
        self.fold_tenancy_at(edits, self.cut.basis.version(), marker)
    }

    fn fold_tenancy_at(&mut self, edits: &TenancyEdits, at: Version, marker: Version) -> Result<()> {
        require_admitted_family::<TenancyEdits>(&self.admitted)?;
        require_admitted_family::<TenancySnapshot>(&self.admitted)?;
        let incarnation = FenceIncarnation { database: self.cut.basis.database, marker };
        if edits.incarnation != incarnation {
            return Err(invalid("A committed tenancy edit names another incarnation"));
        }
        self.tenancy.apply(edits, at, self.limits.tenancy_spans_per_place)
    }
}

impl DbHead {
    pub fn tenancy_at(&self, key: FamilyKey, at: Version) -> Option<&Tenancy> {
        self.index.tenancy.at(key, at)
    }

    /// The physical prefixes with retained tenancy histories.
    pub fn tenancy_prefixes(&self) -> impl Iterator<Item = [u8; 4]> + '_ {
        let mut last = None;
        self.index.tenancy.editions.keys().filter_map(move |key| {
            (last.replace(key.prefix) != Some(key.prefix)).then_some(key.prefix)
        })
    }

    /// The editions of every family at one physical cell prefix.
    pub fn tenancies_at(&self, prefix: [u8; 4], at: Version) -> impl Iterator<Item = (FamilyId, &Tenancy)> {
        let first = FamilyKey { prefix, family: FamilyId([0; 32]) };
        let last = FamilyKey { prefix, family: FamilyId([u8::MAX; 32]) };
        self.index.tenancy.editions.range(first..=last).filter_map(move |(key, history)| {
            Some((key.family, TenancySnapshot::edition_at(history, at)?))
        })
    }

    /// The retained home register in prefix, family and span-start order at the selected version.
    pub fn tenancy_leaves_at(&self, at: Version) -> Result<Vec<TenancyLeaf>> {
        Ok(self.index.tenancy.leaves_at(at))
    }

    /// The cached root of the latest folded tenancy edition, including inherited spans.
    pub fn tenancy_tree(&self) -> TreeRoot {
        self.index.tenancy.tree()
    }

    /// The root that an in-place restore to `cap` will carry.
    pub fn tenancy_tree_at(&self, cap: Version) -> TreeRoot {
        tree_of(&self.index.tenancy.leaves_at(cap))
    }

    /// Replaces the moved cells' tenancy shares at the Place without reissuing anyone's tenure.
    pub(crate) fn with_flushed_tenancy_shares(
        &self, place: Version, moved: &CellMask, givers: &[(&DbHead, CellMask)],
    ) -> Result<Self> {
        let predecessor = Version(place.0.saturating_sub(1));
        let own = &self.index.tenancy;
        let keys: std::collections::BTreeSet<_> = own.editions.keys().copied()
            .chain(givers.iter().flat_map(|(giver, _)| giver.index.tenancy.editions.keys().copied())).collect();
        let mut next = self.clone();
        for key in keys {
            let before = own.at(key, predecessor);
            let mut spans: Vec<_> = before.into_iter().flat_map(Tenancy::spans).copied()
                .filter(|span| !moved.meets(&span.range.in_place(key.prefix))).collect();
            for (giver, cells) in givers {
                spans.extend(giver.tenancy_at(key, predecessor).into_iter().flat_map(Tenancy::spans).copied()
                    .filter(|span| cells.meets(&span.range.in_place(key.prefix))));
            }
            spans.sort_unstable_by_key(|span| span.range.start());
            spans.dedup();
            let edition = Tenancy::from_ordered_spans(spans)
                .map_err(|_| invalid("Adopted tenancy shares disagree on an overlapping span"))?;
            if before.is_some_and(|held| *held == edition) || (before.is_none() && edition.spans().next().is_none()) {
                continue;
            }
            let tenancy = &mut next.index_mut().tenancy;
            if tenancy.editions.get(&key).and_then(|history| history.last_key_value()).is_some_and(|(&at, _)| at >= place) {
                return Err(invalid("A flushed tenure share cannot replace a later edition"));
            }
            tenancy.insert(key, place, Arc::new(edition));
        }
        Ok(next)
    }

    pub fn with_tenancy_edits(&self, edits: &TenancyEdits) -> Result<Self> {
        let mut next = self.clone();
        next.index_mut().fold_tenancy(edits)?;
        Ok(next)
    }

    /// The home transaction copy commits the new edition into the placement trail at its own version.
    pub fn with_home_tenancy_edits(&self, edits: &TenancyEdits) -> Result<Self> {
        let mut next = self.with_tenancy_edits(edits)?;
        next.publish_tenancy_trail(next.head().basis.version(), edits)?;
        Ok(next)
    }

    /// Advances the sequencer's independent copy of the Home trail without moving the data head's cut.
    pub fn fold_home_tenancy_at(&self, at: Version, marker: Version, edits: &TenancyEdits) -> Result<Self> {
        let mut next = self.clone();
        next.index_mut().fold_tenancy_at(edits, at, marker)?;
        next.publish_tenancy_trail(at, edits)?;
        Ok(next)
    }

    fn publish_tenancy_trail(&mut self, at: Version, edits: &TenancyEdits) -> Result<()> {
        if self.shard_placement().mark_fold_state().placed_from() != 0 {
            let root = tree_of(&self.tenancy_leaves_at(at)?);
            self.rest.1.push_tenancy_trail(at.0, edits.changed_cells()?, root);
        }
        Ok(())
    }

    /// Rewinds the sequencer's tenancy projection after it records a restored incarnation.
    pub fn rewind_home_tenancy(&self, marker: Version, cap: Version) -> Result<Self> {
        let mut next = self.clone();
        next.index_mut().tenancy.rewind(cap);
        next.stamp_tenancy_trail_root(TrailKind::Restored, marker.0, cap)?;
        Ok(next)
    }

    pub(super) fn tenancy_trail_root(&self, at: Version) -> Result<Option<TreeRoot>> {
        let had_root = self.shard_placement().mark_fold_state().trail().last_key_value()
            .is_some_and(|(_, leaf)| leaf.tenancy.is_some());
        let has_edition = self.index.tenancy.editions.values().any(|history| history.range(..=at).next_back().is_some());
        if had_root || has_edition {
            return Ok(Some(tree_of(&self.tenancy_leaves_at(at)?)));
        }
        Ok(None)
    }

    pub(super) fn stamp_tenancy_trail_root(&mut self, kind: TrailKind, version: u64, at: Version) -> Result<()> {
        if let Some(root) = self.tenancy_trail_root(at)? {
            self.rest.1.set_tenancy_trail_root(version, kind, root);
        }
        Ok(())
    }
}

impl crate::head::HeadState {
    /// The declared namespace is the authority for the family and part of both its addresses.
    pub fn tenancy_family(&self, table: &TableRef, namespace: FenceNamespace, family: &[u8]) -> FamilyKey {
        let snapshot = self.snapshot();
        let group = snapshot.placement(table).group();
        FamilyKey {
            prefix: snapshot.lineage_keys().slice_place(group, &namespace.0, family),
            family: FamilyId::derive(group, &namespace.0, family),
        }
    }

    /// Reconstructs the selected seat decision from the canonical request for replay validation.
    pub fn recorded_tenancy_edits<'a>(
        &self, before: rtdb_value::coord::Cut, edits: impl Iterator<Item = &'a SetTenancy>,
    ) -> Result<Option<TenancyEdits>> {
        let mut changes = BTreeMap::new();
        for edit in edits {
            let table = edit.table.table_ref();
            let declared = self.meta.index().tenancy_namespace(&table, before)
                .ok_or_else(|| invalid("A tenancy edit names an undeclared sliced table"))?;
            let key = self.tenancy_family(&table, declared, &edit.family);
            if changes.insert(key, edit.edit.clone()).is_some() {
                return Err(invalid("An ordered decision edits the same tenancy family twice"));
            }
        }
        Ok(TenancyEdits::new(self.meta.fence_incarnation(), changes))
    }

    /// The possible copy participants for a seat edit at this placement. Admission rechecks the affected owners at the grant.
    pub fn tenancy_owners(&self, edit: &SetTenancy) -> Result<std::collections::BTreeSet<ShardId>> {
        let table = edit.table.table_ref();
        let placement = self.meta.shard_placement();
        let Some(namespace) = self.meta.index().tenancy_namespace(&table, self.cut().basis) else {
            return Ok([ShardId::HOME].into());
        };
        let key = self.tenancy_family(&table, namespace, &edit.family);
        let selected = CellMask::of(edit.edit.seats.iter().map(|seat| seat.range).chain(edit.edit.vacate.iter().copied())
            .map(|range| range.in_place(key.prefix)));
        let mut owners: std::collections::BTreeSet<_> = placement.partition_cells_at(&selected, placement.version())?.into_keys().collect();
        owners.insert(ShardId::HOME);
        Ok(owners)
    }

    /// Judge the claims and selected row keys at this owner's ordered predecessor.
    /// A caller passes only the keys this leg can write and the claims this leg judges.
    pub fn judge_tenancy_claims<'a>(
        &self, claims: &[TenancyClaim], rows: impl IntoIterator<Item = (&'a TableRef, &'a [u8])>,
    ) -> std::result::Result<(), TenancyRefusal> {
        self.judge_tenancy_claims_at(self.cut().basis, claims, rows)
    }

    /// Judge at a retained ordered predecessor even when the opened owner has applied a later frame.
    pub fn judge_tenancy_claims_at<'a>(
        &self, before: rtdb_value::coord::Cut, claims: &[TenancyClaim],
        rows: impl IntoIterator<Item = (&'a TableRef, &'a [u8])>,
    ) -> std::result::Result<(), TenancyRefusal> {
        let namespace = |table: &TableRef| self.meta.index().tenancy_namespace(table, before);
        let mut families = BTreeMap::<FamilyKey, (Vec<TenancyMatch>, Vec<u32>)>::new();
        for claim in claims {
            let table = claim.table.table_ref();
            let declared = namespace(&table).ok_or(TenancyRefusal::NotSliced)?;
            let key = self.tenancy_family(&table, declared, &claim.family);
            families.entry(key).or_default().0.push(claim.expected);
        }
        for (table, row) in rows {
            let Some(declared) = namespace(table) else { continue; };
            let (place, _) = split_key(row).ok_or(TenancyRefusal::MalformedMember)?;
            let coordinate = member_coordinate(place).ok_or(TenancyRefusal::MalformedMember)?;
            let key = self.tenancy_family(table, declared, family_of(place));
            families.entry(key).or_default().1.push(coordinate);
        }
        let incarnation = self.meta.fence_incarnation();
        let vacant = Tenancy::default();
        for (key, (claims, writes)) in families {
            let held = self.meta.tenancy_at(key, before.version()).unwrap_or(&vacant);
            held.judge_claims(incarnation, &claims, writes)?;
        }
        Ok(())
    }

    /// Judge one seat edit at the caller's ordered home predecessor, before recording the owner section.
    /// The caller must hold home's stream through the decision or be its sole writer.
    pub fn judge_set_tenancy(
        &self, principal: FenceNamespace, expected: Option<FenceIncarnation>, version: NonZeroU64,
        change: SetTenancy, current: &LineageStamp,
    ) -> std::result::Result<TenancyEdits, TenancyRefusal> {
        use rtdb_typed::tenancy::SeatPredecessor;

        let before = self.cut().basis;
        if version.get() <= before.position() {
            return Err(TenancyRefusal::PredecessorTooNew);
        }
        let SetTenancy { table, family, edit, issued_under } = change;
        let table = table.table_ref();
        let class = self.snapshot().placement(&table);
        let namespace = self.meta.index().tenancy_namespace(&table, before)
            .filter(|_| class.placed_by_key_place()).ok_or(TenancyRefusal::NotSliced)?;
        let incarnation = self.meta.fence_incarnation();
        SeatPredecessor { namespace, incarnation, fences: self.meta.fence_floors() }
            .authorize(principal, expected, issued_under, current)?;
        let key = self.tenancy_family(&table, namespace, &family);
        let vacant = Tenancy::default();
        let held = self.meta.tenancy_at(key, before.version()).unwrap_or(&vacant);
        held.replace(&edit, version, incarnation, self.meta.limits().tenancy_spans_per_place)?;
        Ok(TenancyEdits { incarnation, changes: [(key, edit)].into() })
    }
}

#[cfg(test)]
mod tests {
    use rtdb_typed::tenancy;
    use rtdb_value::{coord::{Cut, TimedCut}, schema::Framed, timestamp::Timestamp};

    use super::*;

    fn family(prefix: [u8; 4], id: u8) -> FamilyKey {
        FamilyKey { prefix, family: FamilyId([id; 32]) }
    }
    use crate::{catalog::{publish::ForkEdge, roots::host_inventory}, history::Restore, meta::HeadLimits, sections::TxBatch};

    #[test]
    fn colocation_carries_whole_family_seats_and_vacancy_at_the_place() -> Result<()> {
        use rtdb_format::log_record::shard::{PlaceRange, ShardRecord};

        let db = [1; 16];
        let inventory = host_inventory();
        let genesis = DbHead::genesis(db);
        let admission = genesis.admitted_schemas().lazy_admissions(&inventory)?.unwrap();
        let open = genesis.admit_schemas(admission, &inventory)?;
        let left = family([0; 4], 1);
        let right = family([0; 4], 2);
        let stale = family([0; 4], 3);
        let unaffected = family([0; 4], 4);
        let seat = |head: &DbHead, key, at, start, end| -> Result<DbHead> {
            let head = head.advance(TimedCut { basis: Cut::new(db, at), system_time: Timestamp(at as i64) })?;
            let edit = SeatEdit {
                seats: vec![TenancySeat { range: KeyHashRange::new(start, end).unwrap(), participant: [1; 32], claims_required: true }],
                vacate: vec![], replaced: vec![], decision: [2; 32],
            };
            head.with_tenancy_edits(&TenancyEdits::new(head.fence_incarnation(), [(key, edit)].into()).unwrap())
        };
        let receiver = seat(&seat(&open, stale, 1, 10, 20)?, unaffected, 2, 60, 80)?
            .fold_shard_record(&ShardRecord::Place {
                places: vec![PlaceRange::of_cells(10, 30)], shard: ShardId(3), epoch: 1, seat: None,
            }, 5)?;
        let give_left = seat(&open, left, 3, 10, 24)?;
        let give_right = seat(&seat(&open, left, 3, 10, 24)?, right, 4, 20, 40)?;
        let cells = |start, end| CellMask::of([CellRange::new(start, Some(end)).unwrap()]);
        let adopted = receiver.with_flushed_tenancy_shares(
            Version(5), &cells(10, 30), &[(&give_left, cells(10, 20)), (&give_right, cells(20, 30))],
        )?;
        let reopened = DbHead::restore(&adopted.snapshots()?, &inventory)?;
        assert!(reopened.tenancy_at(left, Version(4)).is_none());
        assert_eq!(reopened.tenancy_at(left, Version(5)).unwrap().covering(23).unwrap().tenure.get(), 3);
        assert!(reopened.tenancy_at(right, Version(5)).unwrap().covering(39).unwrap().claims_required);
        assert!(reopened.tenancy_at(stale, Version(5)).unwrap().spans().next().is_none());
        assert!(reopened.tenancy_at(unaffected, Version(5)).unwrap().covering(60).is_some());
        Ok(())
    }

    #[test]
    fn a_straddling_tenancy_edit_removes_the_whole_old_seat_from_both_owners() -> Result<()> {
        use rtdb_format::log_record::shard::{PlaceRange, ShardRecord};

        let home = DbHead::genesis([1; 16]);
        let place = |start: u64, end: u64, shard| ShardRecord::Place {
            places: vec![PlaceRange::Cells { start: start.to_be_bytes(), end: Some(end.to_be_bytes()) }],
            shard: ShardId(shard), epoch: 1, seat: None,
        };
        let placed = home.fold_shard_record(&place(0, 20, 1), 2)?.fold_shard_record(&place(20, 40, 2), 3)?;
        let incarnation = home.fence_incarnation();
        let range = |start, end| KeyHashRange::new(start, end).unwrap();
        let original = TenancySpan {
            range: range(10, 30), participant: [1; 32], tenure: tenure(1)?, decision: [2; 32],
            seated_in: incarnation, claims_required: true,
        };
        let seat = |start, end, participant| TenancySeat { range: range(start, end), participant, claims_required: true };
        let split = SeatEdit {
            replaced: vec![TenancyMatch { range: original.range, participant: original.participant, tenure: original.tenure }],
            seats: vec![seat(10, 20, [3; 32]), seat(20, 30, [4; 32])], vacate: vec![], decision: [5; 32],
        };
        let edits = TenancyEdits::new(incarnation, [(family([0; 4], 1), split.clone())].into()).unwrap();
        let copies = edits.owner_copies(placed.shard_placement(), Version(3))?;
        assert_eq!(copies.keys().copied().collect::<Vec<_>>(), [ShardId::HOME, ShardId(1), ShardId(2)]);
        assert_eq!(copies[&ShardId::HOME], edits);
        let prior = Tenancy::from_ordered_spans([original]).unwrap();
        for (shard, held, vacant) in [(ShardId(1), 19, 20), (ShardId(2), 20, 19)] {
            let edit = &copies[&shard].changes[&family([0; 4], 1)];
            assert_eq!(edit.replaced, split.replaced);
            let next = prior.replace(edit, tenure(4)?, incarnation, 2).unwrap();
            assert_eq!(next.covering(held).unwrap().tenure.get(), 4);
            assert!(next.covering(vacant).is_none());
        }
        Ok(())
    }

    #[test]
    fn the_tenancy_trail_uses_the_home_edition_at_split_copy_and_restore() -> Result<()> {
        use rtdb_format::log_record::shard::{PlaceRange, ShardId, ShardRecord};
        use rtdb_history::mark_fold::FoldLeaf;

        let database = [1; 16];
        let at = |version| TimedCut { basis: Cut::new(database, version), system_time: Timestamp(version as i64) };
        let genesis = DbHead::genesis(database);
        let inventory = host_inventory();
        let open = genesis.admit_schemas(genesis.admitted_schemas().lazy_admissions(&inventory)?.unwrap(), &inventory)?;
        let range = KeyHashRange::new(u32::MAX, 1 << 32).unwrap();
        let place = family([u8::MAX; 4], 1);
        let participant = tenancy::digest(b"participant");
        let change = |replaced, seats, vacate| TenancyEdits::new(open.fence_incarnation(), [(place, SeatEdit {
            replaced, seats, vacate, decision: tenancy::digest(b"decision"),
        })].into()).unwrap();
        let seat = TenancySeat { range, participant, claims_required: true };
        let initial = open.advance(at(1))?.with_home_tenancy_edits(&change(vec![], vec![seat], vec![]))?;
        assert!(initial.shard_placement().mark_fold_state().trail().is_empty());
        let split = ShardRecord::Place {
            places: vec![PlaceRange::Cells { start: u64::MAX.to_be_bytes(), end: None }],
            shard: ShardId(1), epoch: 1, seat: None,
        };
        let placed = initial.fold_shard_record(&split, 2)?;
        let expected = tree_of(&initial.tenancy_leaves_at(Version(1))?);
        let last = |head: &DbHead| *head.shard_placement().mark_fold_state().trail().last_key_value().unwrap().1;
        assert_eq!(last(&placed).tenancy, Some(expected));
        assert_eq!(last(&open.fold_shard_record(&split, 2)?).encode().len(), 129);

        let remove = change(vec![TenancyMatch { range, participant, tenure: tenure(1)? }], vec![], vec![range]);
        let predecessor = placed.advance(at(3))?;
        let owner = predecessor.with_tenancy_edits(&remove)?;
        assert_eq!(last(&owner).version, 2);
        let home = predecessor.with_home_tenancy_edits(&remove)?;
        let leaf = last(&home);
        assert_eq!(leaf.kind, TrailKind::Tenancy { changed: CellRange::new(u64::MAX, None)? });
        assert_eq!(leaf.tenancy, Some(TreeRoot::empty()));
        assert_eq!(leaf.encode().len(), 186);
        assert_eq!(home.shard_placement().mark_fold_state().trail_hashes().last(), Some(&leaf.leaf()));

        let streamed = home.fold_shard_record(&ShardRecord::Stream { shard: ShardId(1), database: uuid::Uuid::from_u128(2) }, 4)?;
        assert_eq!(last(&streamed).tenancy, Some(TreeRoot::empty()));
        let restored = streamed.restored(Restore {
            position: 1, cap: Timestamp(1), at: 5, through: 4, root: [4; 32],
            kept: None, scope_change: None, previous_marker: None,
        })?;
        assert_eq!(last(&restored).tenancy, Some(expected));
        assert_eq!(last(&restored).kind, TrailKind::Restored);
        Ok(())
    }

    #[test]
    fn set_tenancy_judges_the_declared_namespace_and_home_stamp_before_recording() -> Result<()> {
        use rtdb_typed::{fence::{FenceAuthority, FenceIssuer, FenceLineage, FenceNamespace, FenceRegister, LineageStamp}, model::TableName,
            tenancy::{SetTenancy, TenancyRefusal}};
        use rtdb_value::{coord::{DatabaseId, SpaceId}, id::{KEY_PLACE_COLUMN, PlacementClass}};

        let table = TableName::new("app", "custody").unwrap();
        let store = rtdb_unit_store::memory::writer();
        let namespace = FenceNamespace([5; 32]);
        let database = DatabaseId([1; 16]);
        let cut = |version| TimedCut { basis: Cut::new(database.0, version), system_time: Timestamp(version as i64) };
        let meta = DbHead::genesis(database.0);
        let inventory = host_inventory();
        let admissions = meta.admitted_schemas().lazy_admissions(&inventory)?.unwrap();
        let sliced = crate::history::SlicedDefinitions::new([(0, namespace)].into()).unwrap();
        let meta = meta.admit_schemas(admissions, &inventory)?.advance(cut(1))?.with_table_definitions(
            &[(table.table_ref(), crate::meta::BranchTable::default())], Some(&sliced), Timestamp::MIN,
        )?;
        let lineage = FenceLineage::first(database);
        let older = FenceIssuer { generation: NonZeroU64::MIN, store_epoch: 0, lineage };
        let newest = FenceIssuer { generation: tenure(2)?, ..older };
        let mut register = FenceRegister::default();
        let stamp = LineageStamp::new(newest, Default::default(), lineage).unwrap();
        register.restore_authority(namespace, FenceAuthority::new(newest, Some(stamp.clone())).unwrap()).unwrap();
        let meta = meta.with_fence_floors(register);
        let incarnation = meta.fence_incarnation();
        let head = crate::head::HeadState::empty(SpaceId([3; 32]), meta, &store,
            crate::catalog::PageCache::new(rtdb_budget::memory::MemoryBudget::new(1 << 20)),
            rtdb_format::trie::TrieConfig::default(), rtdb_keys::memory::lineage_keys(),
        ).with_declared_placements(&[(table.table_ref(), PlacementClass::PlaceBy { column: KEY_PLACE_COLUMN.into() })].into())?;
        let range = KeyHashRange::new(10, 20).unwrap();
        let participant = tenancy::digest(b"participant");
        let change = SetTenancy { table, family: b"custody".to_vec(), issued_under: Some(newest),
            edit: SeatEdit { seats: vec![TenancySeat { range, participant, claims_required: true }],
                vacate: vec![], replaced: vec![], decision: tenancy::digest(b"decision") } };
        let judge = |principal, expected, change| head.judge_set_tenancy(principal, expected, tenure(2).unwrap(), change, &stamp);
        assert_eq!(judge(namespace, None, change.clone()), Err(TenancyRefusal::IncarnationRequired));
        assert_eq!(judge(FenceNamespace([9; 32]), Some(incarnation), change.clone()), Err(TenancyRefusal::Forbidden));
        let next_lineage = FenceLineage::first(DatabaseId([4; 16]));
        let superseded = FenceIssuer { lineage: next_lineage, ..older };
        assert_eq!(judge(namespace, Some(incarnation), SetTenancy { issued_under: Some(superseded), ..change.clone() }),
            Err(TenancyRefusal::Authority(rtdb_typed::fence::FenceAuthorityRefusal::Superseded)));
        let old_cell = LineageStamp::new(older, Default::default(), lineage).unwrap();
        assert_eq!(head.judge_set_tenancy(namespace, Some(incarnation), tenure(2)?,
            SetTenancy { issued_under: Some(older), ..change.clone() }, &old_cell), Err(TenancyRefusal::LineageSuperseded));
        let edits = judge(namespace, Some(incarnation), change.clone()).unwrap();
        let after = head.meta.advance(cut(2))?.with_tenancy_edits(&edits)?;
        let key = FamilyKey {
            prefix: head.snapshot().lineage_keys().slice_place("", &namespace.0, &change.family),
            family: FamilyId::derive("", &namespace.0, &change.family),
        };
        assert_eq!(after.tenancy_at(key, Version(2)).unwrap().covering(10).unwrap().tenure.get(), 2);
        assert_eq!(head.with_meta(Arc::new(after)).judge_set_tenancy(namespace, Some(incarnation), tenure(3)?, change, &stamp),
            Err(TenancyRefusal::ExpectMismatch));
        Ok(())
    }

    #[test]
    fn tenancy_codecs_keep_colliding_families_independent_and_require_the_digest() -> Result<()> {
        let home = DbHead::genesis([1; 16]);
        let left = family([0; 4], 1);
        let right = family([0; 4], 2);
        let range = KeyHashRange::new(0, 40).unwrap();
        let seat = |participant| TenancySeat { range, participant: [participant; 32], claims_required: true };
        let change = |participant| SeatEdit {
            replaced: vec![], seats: vec![seat(participant)], vacate: vec![], decision: [participant; 32],
        };
        let edits = TenancyEdits::new(home.fence_incarnation(), [(left, change(3)), (right, change(4))].into()).unwrap();
        let encoded = edits.encode()?;
        assert_eq!(TenancyEdits::try_decode(&encoded)?, edits);
        let mut wire = proto::TenancyEdits::decode(encoded.as_slice()).unwrap();
        wire.changes.swap(0, 1);
        assert!(TenancyEdits::try_decode(&wire.encode_to_vec()).is_err());
        wire.changes.swap(0, 1);
        wire.changes[1].family.clear();
        assert!(TenancyEdits::try_decode(&wire.encode_to_vec()).is_err());

        let mut register = TenancySnapshot::default();
        register.apply(&edits, Version(1), 1)?;
        let predecessor = register.clone();
        let remove = SeatEdit {
            seats: vec![], vacate: vec![range], replaced: vec![TenancyMatch {
                range, participant: seat(3).participant, tenure: NonZeroU64::MIN,
            }], decision: [9; 32],
        };
        let other = TenancyEdits::new(home.fence_incarnation(), [(right, remove.clone())].into()).unwrap();
        assert!(register.apply(&other, Version(2), 1).is_err());
        let remove = TenancyEdits::new(home.fence_incarnation(), [(left, remove)].into()).unwrap();
        register.apply(&remove, Version(2), 1)?;
        assert_eq!(predecessor.tree().size, 2);
        assert_eq!(register.tree().size, 1);
        assert_eq!(register.through(Version(1)).tree(), predecessor.tree());
        let encoded = register.encode()?;
        let decoded = TenancySnapshot::try_decode(&encoded)?;
        assert_eq!(decoded, register);
        assert_eq!(decoded.tree(), register.tree());
        assert!(decoded.at(left, Version(2)).unwrap().covering(0).is_none());
        assert_eq!(decoded.at(right, Version(2)).unwrap().covering(0).unwrap().participant, seat(4).participant);
        let mut wire = proto::TenancySnapshot::decode(encoded.as_slice()).unwrap();
        wire.editions.reverse();
        assert!(TenancySnapshot::try_decode(&wire.encode_to_vec()).is_err());
        wire.editions.reverse();
        wire.editions[0].family.truncate(31);
        assert!(TenancySnapshot::try_decode(&wire.encode_to_vec()).is_err());
        Ok(())
    }

    const FAMILY: &[u8] = b"custody";
    const LEFT: FenceNamespace = FenceNamespace([5; 32]);
    const RIGHT: FenceNamespace = FenceNamespace([6; 32]);

    fn tenancy_fixture() -> Result<(crate::head::HeadState, [rtdb_typed::model::TableName; 2])> {
        use rtdb_typed::model::TableName;
        use rtdb_value::{coord::SpaceId, id::{KEY_PLACE_COLUMN, PlacementClass}};

        let tables = [TableName::new("app", "left").unwrap(), TableName::new("app", "right").unwrap()];
        let initial = DbHead::genesis([1; 16]);
        let inventory = host_inventory();
        let admission = initial.admitted_schemas().lazy_admissions(&inventory)?.unwrap();
        let declared = crate::history::SlicedDefinitions::new([(0, LEFT), (1, RIGHT)].into()).unwrap();
        let definitions = tables.each_ref().map(|table| (table.table_ref(), crate::meta::BranchTable::default()));
        let meta = initial.admit_schemas(admission, &inventory)?.advance(TimedCut {
            basis: Cut::new([1; 16], 1), system_time: Timestamp(10),
        })?.with_table_definitions(&definitions, Some(&declared), Timestamp::MIN)?;
        let head = crate::head::HeadState::empty(
            SpaceId([3; 32]), meta, &rtdb_unit_store::memory::writer(),
            crate::catalog::PageCache::new(rtdb_budget::memory::MemoryBudget::new(1 << 20)),
            rtdb_format::trie::TrieConfig::default(), rtdb_keys::memory::lineage_keys(),
        ).with_declared_placements(&tables.iter().map(|table| (table.table_ref(),
            PlacementClass::PlaceBy { column: KEY_PLACE_COLUMN.into() })).collect())?;
        Ok((head, tables))
    }

    fn apply_seat(
        head: crate::head::HeadState, table: &rtdb_typed::model::TableName, namespace: FenceNamespace,
        previous: Option<TenancyMatch>, participant: Option<u8>,
    ) -> Result<crate::head::HeadState> {
        use rtdb_typed::fence::{FenceIssuer, FenceLineage};

        let incarnation = head.meta.fence_incarnation();
        let lineage = FenceLineage::first(incarnation.database);
        let issued = FenceIssuer { generation: NonZeroU64::MIN, store_epoch: 0, lineage };
        let current = LineageStamp::new(issued, Default::default(), lineage).unwrap();
        let version = tenure(head.cut().basis.position() + 1)?;
        let range = KeyHashRange::new(10, 20).unwrap();
        let change = SetTenancy {
            table: table.clone(), family: FAMILY.to_vec(), issued_under: Some(issued),
            edit: SeatEdit {
                replaced: previous.into_iter().collect(), decision: [version.get() as u8; 32],
                seats: participant.into_iter().map(|seat| TenancySeat { range, participant: [seat; 32], claims_required: true }).collect(),
                vacate: participant.is_none().then_some(range).into_iter().collect(),
            },
        };
        let edit = head.judge_set_tenancy(namespace, Some(incarnation), version, change, &current).unwrap();
        let cut = TimedCut { basis: Cut::new(incarnation.database.0, version.get()), system_time: Timestamp(10 * version.get() as i64) };
        let meta = head.meta.advance(cut)?.with_home_tenancy_edits(&edit)?;
        Ok(head.with_meta(Arc::new(meta)))
    }

    fn claim(table: &rtdb_typed::model::TableName, owner: u8, at: u64) -> TenancyClaim {
        TenancyClaim { table: table.clone(), family: FAMILY.to_vec(), expected: TenancyMatch {
            range: KeyHashRange::new(10, 20).unwrap(), participant: [owner; 32], tenure: tenure(at).unwrap(),
        } }
    }

    #[test]
    fn a_claim_of_the_same_family_name_cannot_cover_another_namespace() -> Result<()> {
        let (head, [left, right]) = tenancy_fixture()?;
        let head = apply_seat(head, &left, LEFT, None, Some(5))?;
        let head = apply_seat(head, &right, RIGHT, None, Some(6))?;
        let (left_ref, right_ref) = (left.table_ref(), right.table_ref());
        let row = rtdb_value::place::row_key(b"custody\00000000f-member", b"row");
        let rows = [(&left_ref, row.as_slice()), (&right_ref, row.as_slice())];
        let left_claim = claim(&left, 5, 2);
        assert_eq!(head.judge_tenancy_claims(std::slice::from_ref(&left_claim), rows), Err(TenancyRefusal::ClaimMissing));
        assert_eq!(head.judge_tenancy_claims(&[left_claim, claim(&right, 6, 3)], rows), Ok(()));
        Ok(())
    }

    #[test]
    fn a_transferred_tenure_refuses_the_previous_claim_and_is_unseated_in_a_fork() -> Result<()> {
        let (head, [left, _]) = tenancy_fixture()?;
        let head = apply_seat(head, &left, LEFT, None, Some(5))?;
        let row = rtdb_value::place::row_key(b"custody\00000000f-member", b"row");
        let table = left.table_ref();
        let rows = [(&table, row.as_slice())];
        let old = claim(&left, 5, 2);
        assert_eq!(head.judge_tenancy_claims(std::slice::from_ref(&old), rows), Ok(()));
        let head = apply_seat(head, &left, LEFT, Some(old.expected), Some(6))?;
        let transferred = claim(&left, 6, 3);
        assert_eq!(head.judge_tenancy_claims(&[old], rows), Err(TenancyRefusal::TenureChanged {
            current: Some((transferred.expected.tenure, [3; 32])),
        }));
        assert_eq!(head.judge_tenancy_claims(std::slice::from_ref(&transferred), rows), Ok(()));
        let parent = head.cut().basis.database_id();
        let child = DbHead::fork_child(&head.meta, parent, [2; 16], 4, Some(head.cut()), ForkEdge {
            predecessor: crate::catalog::database_id(uuid::Uuid::from_bytes(parent)),
            through: rtdb_value::coord::Lsn(4), evidence: [5; 32],
        }, HeadLimits::default())?;
        let head = head.with_meta(Arc::new(child));
        assert_eq!(head.judge_tenancy_claims(std::slice::from_ref(&transferred), rows), Err(TenancyRefusal::Unseated));
        assert_eq!(head.judge_tenancy_claims(&[], rows), Err(TenancyRefusal::Unseated));
        let head = apply_seat(head, &left, LEFT, Some(transferred.expected), None)?;
        assert_eq!(head.judge_tenancy_claims(&[], rows), Ok(()));
        Ok(())
    }

    #[test]
    fn a_later_open_owner_checks_the_tenure_at_the_ordered_predecessor() -> Result<()> {
        let (head, [table, _]) = tenancy_fixture()?;
        let seated = apply_seat(head, &table, LEFT, None, Some(5))?;
        let before = seated.cut().basis;
        let old = claim(&table, 5, 2);
        let transferred = apply_seat(seated, &table, LEFT, Some(old.expected), Some(6))?;
        let key = rtdb_value::place::row_key(b"custody\00000000f-member", b"row");
        let table = table.table_ref();
        let rows = [(&table, key.as_slice())];
        assert_eq!(transferred.judge_tenancy_claims_at(before, std::slice::from_ref(&old), rows), Ok(()));
        assert_eq!(transferred.judge_tenancy_claims_at(before, &[], rows), Err(TenancyRefusal::ClaimMissing));
        assert_eq!(transferred.judge_tenancy_claims(&[old], rows), Err(TenancyRefusal::TenureChanged {
            current: Some((tenure(3)?, [3; 32])),
        }));
        Ok(())
    }

    #[test]
    fn tenancy_snapshots_rewind_and_keep_the_original_seating_at_birth() -> Result<()> {
        let database = [1; 16];
        let timed = |n| TimedCut { basis: Cut::new(database, n), system_time: Timestamp(n as i64) };
        let open = DbHead::genesis(database);
        assert!(open.snapshots()?.section(TenancySnapshot::NAME).is_none());
        let inventory = host_inventory();
        let admission = open.admitted_schemas().lazy_admissions(&inventory)?.unwrap();
        let open = open.admit_schemas(admission, &inventory)?;
        let place = family([1, 2, 3, 4], 1);
        let range = KeyHashRange::new(0, 40).unwrap();
        let participant = tenancy::digest(b"participant");
        let incarnation = open.fence_incarnation();
        let set = |replaced| TenancyEdits::new(incarnation, [(place, SeatEdit {
            replaced, seats: vec![TenancySeat { range, participant, claims_required: true }],
            vacate: Vec::new(), decision: tenancy::digest(b"decision"),
        })].into()).unwrap();
        let first = set(vec![]);
        let section = Framed::encode(&first)?.into_untyped();
        let orphan = rtdb_history::Entry::new(vec![section.clone()])?;
        assert!(open.fold(timed(1).basis, Some(Timestamp(1)), None, &orphan, &inventory).is_err());
        let batch = Framed::encode(&TxBatch { payload: vec![], objects: vec![] })?.into_untyped();
        let entry = rtdb_history::Entry::new(vec![section, batch])?;
        let one = open.fold(timed(1).basis, Some(Timestamp(1)), None, &entry, &inventory)?;
        let predecessor = TenancyMatch { range, participant, tenure: tenure(1)? };
        let two = one.advance(timed(2))?.with_tenancy_edits(&set(vec![predecessor]))?;
        let loaded = DbHead::restore(&two.snapshots()?, &inventory)?;
        assert!(loaded.tenancy_leaves_at(Version(0))?.is_empty());
        let at_one = loaded.tenancy_leaves_at(Version(1))?;
        assert_eq!(at_one.len(), 1);
        assert_eq!(at_one[0].tenure, 1);
        assert_eq!(at_one[0].cells.start, u64::from(u32::from_be_bytes(place.prefix)) << 32);
        assert_eq!(loaded.tenancy_leaves_at(Version(2))?[0].tenure, 2);

        let rewind = Restore {
            position: 1, cap: Timestamp(1), at: 3, through: 2, root: [4; 32],
            kept: None, scope_change: None, previous_marker: None,
        };
        let restored = loaded.restored(rewind)?;
        let at = restored.tenancy_at(place, Version(3)).unwrap().covering(0).unwrap();
        assert_eq!(at.tenure.get(), 1);
        assert!(!at.is_seated(restored.fence_incarnation()));

        let child = DbHead::fork_child(&loaded, database, [2; 16], 2, Some(timed(1)), ForkEdge {
            predecessor: crate::catalog::database_id(uuid::Uuid::from_bytes(database)), through: rtdb_value::coord::Lsn(2), evidence: [5; 32],
        }, HeadLimits::default())?;
        let successor = loaded.rebase_fork_birth([3; 16])?.succeeding_loss(database)
            .with_succession(1, Timestamp(1), 3, 2, [4; 32])?;
        for heir in [child, successor] {
            let at = heir.tenancy_at(place, Version(3)).unwrap().covering(0).unwrap();
            assert_eq!(at.tenure.get(), 1);
            assert_eq!(at.seated_in, incarnation);
            assert!(!at.is_seated(heir.fence_incarnation()));
            let admissions = heir.inherited_birth_admission()?.unwrap();
            assert!(admissions.schemas().any(|(name, id)| name == TenancyEdits::NAME && id == TenancyEdits::ID));
            assert!(admissions.schemas().any(|(name, id)| name == TenancySnapshot::NAME && id == TenancySnapshot::ID));
        }
        Ok(())
    }
}
