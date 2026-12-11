//! A unit's family, registered at its anchor (SHARD-v2 §5.1 §2, R56): the state an erase by unit is scoped by.
//!
//! The engine does not tie a unit to a place, so the family of a unit `U` is the set of places `U` has been written into,
//! made exact at the erase:
//!
//! - **The anchor table.** `a(U)` is the cell in `U`'s [`UnitAnchorKey`]:
//!   the anchor table is a system table placed by the minter's cell, whose row lies at the shard that owns that cell. It names units
//!   by cell and digest and places only by their iid place prefix (`Place`), which resolves to the place's cells with no lookup
//!   table. It holds `U`'s registered places, its parent link and child list, `Erasing{plan}` while an erase is frozen on
//!   it, and its closure. It is exempt from registration, from `EraseMask`, from the erasing transaction's no-write rule,
//!   and from witness and certified-read surfaces; it is not exempt from the post-purge compaction ([`AnchorChange::Compact`]),
//!   which reduces it to the tombstone `{cell, digest, closed, plan history}`.
//! - **Registration (K3).** The first write or stage of a row carrying `U` into a place `X`, at the owner of the writing
//!   cell, attaches: in one `Xact` with `a(U)`'s owner it registers `(U, X)` at the anchor ([`AnchorChange::Register`]) and
//!   writes a marker `(U, X)` at the writing owner ([`UnitScopes::fold_marker`]). A marker never exists without its
//!   registration. A `Place` copies every marker of a moved place to its receiver, and moves the anchors of the cells it
//!   moves ([`UnitScopes::moved`], [`UnitScopes::with_carried`]).
//! - **The freeze (K4).** `Erasing{plan}` stands at the anchor from the freeze until the erase closes the unit or the
//!   anchor's owner clears it after `slot_window_max` (X8); an attach at or above it is refused, and each anchor holds at
//!   most one plan.
//!
//! - **Registration's start (R56).** A database registers from its first split on: the first `Prepare` turns registration on,
//!   home's registration scan registers the rows and staged parts written before it, and only then the first `Place` appends,
//!   from which an erase by unit is a scoped `Xact` ([`Registration`]). The state is one-way: a database merged back to one
//!   shard keeps registering and scoping.
//!
//! A database never placed (N = 1) registers nothing: it folds no anchor and no marker, and encodes no byte of either.

use std::collections::{BTreeMap, BTreeSet};

use rtdb_format::log_record::shard::{ScopedErase, ShardId};
use rtdb_typed::erase::binding::{BindingPoint, BoundUnit};
use rtdb_value::{cell::Cell, error::{Anomaly, Result}, id::Place, unit_digest::UnitAnchorKey};
use serde::{Deserialize, Serialize};

use crate::errors::ANCHOR_INVALID;

/// The place a row lies in as a unit's registration names it: `Home` for a row of a table no placement places, otherwise
/// its iid place prefix.
pub fn registered_place(cell: Cell) -> Place { cell.place() }

/// The coordinator's identity and durable head when it starts a scoped erase attempt.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct FreezeAttempt {
    pub coordinator: ShardId,
    pub epoch: u64,
    pub h: u64,
}

impl FreezeAttempt {
    pub fn supersedes(self, old: Self) -> bool {
        self.coordinator == old.coordinator && self > old
    }
}

/// The qualifier of an anchor effect. A clear can explicitly name an attemptless freeze.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub enum AnchorAttempt {
    Unqualified,
    Attemptless,
    Known(FreezeAttempt),
}

impl AnchorAttempt {
    pub fn identity(self) -> Option<FreezeAttempt> {
        match self {
            Self::Known(attempt) => Some(attempt),
            Self::Unqualified | Self::Attemptless => None,
        }
    }
}

/// An erase frozen on an anchor (K4): the coordinator's plan, and the system time the freeze committed at, from which the
/// anchor's owner may clear it once `slot_window_max` passed (X8).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Erasing {
    pub plan: [u8; 32],
    pub since_micros: i64,
    #[serde(default)]
    pub attempt: Option<FreezeAttempt>,
}

/// One row of the anchor table (`a(U)`), as the shard that owns its cell holds it.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct UnitAnchor {
    /// The places `U` has been written into: its family's places (`Fam`, exact at the freeze).
    pub places: BTreeSet<Place>,
    /// `U`'s parent unit, by digest.
    pub parent: Option<UnitAnchorKey>,
    /// `U`'s child units, by digest.
    pub children: BTreeSet<UnitAnchorKey>,
    pub erasing: Option<Erasing>,
    /// The version of the scoped erase that closed `U`.
    pub closed: Option<u64>,
    /// Every plan an erase froze `U` under, oldest first: the plan history the tombstone keeps.
    pub plans: Vec<[u8; 32]>,
    /// Whether the post-purge compaction reduced the row to its tombstone.
    pub compacted: bool,
}

impl UnitAnchor {
    /// Whether an attach under this anchor is refused (K2): a closed unit is refused `Erased`, which is final; a frozen one is
    /// refused [`UNIT_ERASING`], retryably.
    pub fn refuses_attach(&self) -> Option<AnchorRefusal> {
        if self.closed.is_some() {
            return Some(AnchorRefusal::Closed);
        }
        self.erasing.map(|_| AnchorRefusal::Erasing)
    }

    /// Whether `plan` stands frozen on this anchor: what X2 at the anchor's owner requires at `v − 1` before the erase's
    /// `Xact` commits (K5).
    pub fn frozen_under(&self, plan: &[u8; 32], attempt: FreezeAttempt) -> bool {
        self.closed.is_none() && self.erasing.is_some_and(|erasing| erasing.plan == *plan && erasing.attempt == Some(attempt))
    }
}

impl UnitAnchor {
    /// The tombstone `{cell, digest, closed, plan history}` of this anchor (§2), once the unit's purge receipt landed: `None` for a
    /// unit not closed, which has no tombstone. Holds no place, parent, child or freeze.
    pub fn tombstone(&self) -> Option<Self> {
        self.closed.map(|closed| Self { closed: Some(closed), plans: self.plans.clone(), compacted: true, ..Self::default() })
    }
}

/// Why an attach is refused at an anchor (K2).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AnchorRefusal {
    /// The unit is closed: the write carries an erased unit.
    Closed,
    /// An erase is frozen on the unit: retryable.
    Erasing,
}

/// One change of an anchor table row (K2, K4, K6). Each is written at the anchor's owner, by the `Xact` or write that
/// decides it, and folded there.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub enum AnchorChange {
    /// Registers `place` in the unit's family (an attach).
    Register { place: Place },
    /// Freezes the unit under `plan` (K4).
    Erasing { plan: [u8; 32], since_micros: i64, attempt: AnchorAttempt },
    /// Clears the freeze of `plan`, by the anchor's current owner after `slot_window_max` (K4, X8); a freeze of another plan
    /// stays.
    Clear { plan: [u8; 32], attempt: AnchorAttempt },
    /// Closes the unit: the scoped erase of `plan` committed at the version `at` (K6).
    Close { plan: [u8; 32], at: u64, attempt: AnchorAttempt },
    /// Reduces the row to its tombstone, once the unit's purge receipt landed (§2).
    Compact,
    /// Sets the unit's parent link: a re-parent's write at `a(Y)` (K2).
    Parent { parent: Option<UnitAnchorKey> },
    /// Adds or removes a child: a re-parent's write at `a(P₁)` (removing) and `a(P₂)` (adding) (K2).
    Child { child: UnitAnchorKey, present: bool },
}

impl UnitAnchor {
    /// This row with `change` folded. Refused [`ANCHOR_INVALID`] where the row's state forbids it: a registration or a child
    /// under a freeze or a closure, a second plan frozen on one anchor, a freeze of a closed unit, the compaction of an open
    /// one, and any change but a closure of the same plan, or a compaction, of a compacted row. A repeated change is folded
    /// as it was the first time: a registration, a freeze of the same attempt, a clear and a closure folded twice change nothing.
    pub fn folded(&self, change: &AnchorChange) -> Result<Self> {
        let mut next = self.clone();
        let refuse = |message: &str| Err(Anomaly::from_code(ANCHOR_INVALID, message.to_owned()));
        if self.compacted && !matches!(change, AnchorChange::Compact | AnchorChange::Close { .. }) {
            return refuse("A compacted anchor is a tombstone and takes no change");
        }
        match change {
            AnchorChange::Register { place } => {
                if !self.places.contains(place) {
                    if self.refuses_attach().is_some() {
                        return refuse("An anchor under a freeze or a closure registers no place");
                    }
                    next.places.insert(*place);
                }
            }
            AnchorChange::Erasing { plan, since_micros, attempt } => {
                if self.closed.is_some() {
                    return refuse("A closed unit is frozen by no erase");
                }
                let attempt = attempt.identity();
                if let Some(erasing) = self.erasing {
                    if erasing.plan == *plan && erasing.attempt == attempt {
                        return Ok(next);
                    }
                    if erasing.plan != *plan || !attempt.zip(erasing.attempt).is_some_and(|(new, old)| new.supersedes(old)) {
                        return refuse("A freeze rewrite requires a later attempt by the same coordinator for the same plan");
                    }
                }
                next.erasing = Some(Erasing { plan: *plan, since_micros: *since_micros, attempt });
                if !next.plans.contains(plan) {
                    next.plans.push(*plan);
                }
            }
            AnchorChange::Clear { plan, attempt } => {
                if self.erasing.is_some_and(|erasing| erasing.plan == *plan && erasing.attempt == attempt.identity()) {
                    next.erasing = None;
                }
            }
            AnchorChange::Close { plan, at, attempt } => {
                if self.closed.is_none() {
                    if let AnchorAttempt::Known(attempt) = attempt && !self.frozen_under(plan, *attempt) {
                        return refuse("An anchor closes only under the decision's attempt");
                    }
                    next.closed = Some(*at);
                    if !next.plans.contains(plan) {
                        next.plans.push(*plan);
                    }
                }
                if self.erasing.is_some_and(|erasing| erasing.plan == *plan && erasing.attempt == attempt.identity()) {
                    next.erasing = None;
                }
            }
            AnchorChange::Compact => {
                if self.closed.is_none() {
                    return refuse("Only a closed unit's anchor is compacted");
                }
                next = UnitAnchor { closed: self.closed, plans: self.plans.clone(), compacted: true, ..UnitAnchor::default() };
            }
            AnchorChange::Parent { parent } => next.parent = *parent,
            AnchorChange::Child { child, present } => {
                if *present {
                    if self.refuses_attach().is_some() {
                        return refuse("An anchor under a freeze or a closure takes no child");
                    }
                    next.children.insert(*child);
                } else {
                    next.children.remove(child);
                }
            }
        }
        Ok(next)
    }
}

/// The anchor path of a unit (K2): the unit and its ancestors, nearest first, as their anchors read at `u − 1`. An attach
/// is refused when any anchor of the path refuses it, so a unit whose ancestor is frozen or closed takes no new place.
pub fn path_refusal<'a>(path: impl IntoIterator<Item = Option<&'a UnitAnchor>>) -> Option<AnchorRefusal> {
    let mut erasing = None;
    for anchor in path.into_iter().flatten() {
        match anchor.refuses_attach() {
            Some(AnchorRefusal::Closed) => return Some(AnchorRefusal::Closed),
            Some(AnchorRefusal::Erasing) => erasing = Some(AnchorRefusal::Erasing),
            None => {}
        }
    }
    erasing
}

/// Refuses a re-parent of `unit` under `parent` whose new path holds `unit` itself (K2): `parent_path` is `parent` and its
/// ancestors, nearest first, as read at `u − 1`.
pub fn reparent_cycle(unit: &UnitAnchorKey, parent: &UnitAnchorKey, parent_path: &[UnitAnchorKey]) -> Result<()> {
    if unit == parent || parent_path.contains(unit) {
        return Err(Anomaly::from_code(ANCHOR_INVALID, "A re-parent that puts a unit under itself makes a cycle"));
    }
    Ok(())
}

/// A scoped erase's grant as home's log recorded it (`ScopedGrant`, K5): the entry home owes until the masking mark passes
/// its version.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScopedGrantEntry {
    pub coordinator: u32,
    pub participants: BTreeSet<u32>,
    pub units: Vec<UnitAnchorKey>,
    pub plan: [u8; 32],
    pub resolves: Option<([u8; 16], u64)>,
}

impl ScopedGrantEntry {
    pub fn participants(&self) -> BTreeSet<ShardId> { self.participants.iter().map(|&shard| ShardId(shard)).collect() }

    pub fn scope(&self) -> ScopedErase { ScopedErase { units: self.units.clone(), plan: self.plan, resolves: self.resolves } }
}

/// What a `Place` carries of the giver's unit scopes to its receiver (K13): the anchors of the cells it moves, every marker
/// of a place any range it moves meets, and every closure the giver folded.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct CarriedScopes {
    pub anchors: BTreeMap<UnitAnchorKey, UnitAnchor>,
    pub markers: BTreeSet<([u8; 32], Place)>,
    pub closures: BTreeMap<[u8; 32], u64>,
    binding_premises: BindingPremises,
}

impl CarriedScopes {
    pub fn is_empty(&self) -> bool { self.anchors.is_empty() && self.markers.is_empty() && self.closures.is_empty() }
}

/// Positive live bindings authenticated by this owner's fold, indexed for lookup and erasure.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct BindingPremises {
    by_point: imbl::OrdMap<BindingPoint, BoundUnit>,
    by_unit: imbl::OrdMap<[u8; 32], BindingPoint>,
}

impl BindingPremises {
    pub(super) fn insert(&mut self, point: BindingPoint, unit: BoundUnit) -> bool {
        let anchor = unit.anchor();
        let digest = anchor.digest().0;
        if anchor.cell_number() != point.cell
            || self.by_point.get(&point).is_some_and(|held| *held != unit)
            || self.by_unit.get(&digest).is_some_and(|held| *held != point)
        {
            return false;
        }
        self.by_point.insert(point, unit);
        self.by_unit.insert(digest, point);
        true
    }

    fn remove(&mut self, digest: &[u8; 32]) {
        if let Some(point) = self.by_unit.remove(digest) {
            self.by_point.remove(&point);
        }
    }

    fn is_empty(&self) -> bool { self.by_point.is_empty() }

    pub(super) fn iter(&self) -> impl Iterator<Item = (&BindingPoint, &BoundUnit)> { self.by_point.iter() }
}

/// Where a database stands in registering its units (SHARD-v2 §5.1 K1, K3, R56), one way: it never goes back, not even when the
/// database is merged back to one shard.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub enum Registration {
    /// Never placed: no write registers, and an erase by unit is home's own (N = 1, §9).
    #[default]
    Never,
    /// The first split's `Prepare` folded: every write and stage registers the units it lands (K3) while home's registration
    /// scan covers what was written before, and an erase by unit is still home's own.
    Scanning,
    /// The first `Place` folded, after the scan completed: an erase by unit is a scoped `Xact` (K1).
    Placed,
}

impl Registration {
    /// The snapshot's code of it: none for `Never`, so a database never placed encodes no byte of it.
    pub(crate) fn code(self) -> Option<u32> {
        match self { Self::Never => None, Self::Scanning => Some(1), Self::Placed => Some(2) }
    }

    /// The registration a snapshot's code names.
    pub(crate) fn of_code(code: Option<u32>) -> Option<Self> {
        match code { None => Some(Self::Never), Some(1) => Some(Self::Scanning), Some(2) => Some(Self::Placed), Some(_) => None }
    }
}

/// A shard's unit scopes (SHARD-v2 §5.1 §2): where the database stands in registering, which every shard folds from home's
/// `Prepare` and `Place`, the anchor table rows whose cells it owns, and the markers of the units it wrote into each place.
/// Home also holds the scoped grants its log records and whose entries it owes.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct UnitScopes {
    #[serde(default)]
    registration: Registration,
    #[serde(default)]
    anchors: BTreeMap<UnitAnchorKey, UnitAnchor>,
    #[serde(default)]
    markers: BTreeSet<([u8; 32], Place)>,
    #[serde(default)]
    grants: BTreeMap<u64, ScopedGrantEntry>,
    #[serde(default, skip_serializing_if = "BindingPremises::is_empty")]
    binding_premises: BindingPremises,
}

impl UnitScopes {
    /// Whether the placement snapshot records nothing of these scopes: no registration, marker or grant. The anchors are
    /// never in it; a root names them on a page of their own (SHARD-v2 §5.1 §2).
    pub(crate) fn snapshot_is_empty(&self) -> bool {
        self.registration == Registration::Never && self.markers.is_empty() && self.grants.is_empty()
            && self.binding_premises.is_empty()
    }

    pub fn registration(&self) -> Registration { self.registration }

    /// Whether every write and stage registers the units it lands (K3): from the first split's `Prepare` on.
    pub fn registers(&self) -> bool { self.registration >= Registration::Scanning }

    /// Whether an erase by unit is a scoped `Xact` (K1): from the first `Place` on.
    pub fn scoped(&self) -> bool { self.registration >= Registration::Placed }

    /// `registration` folded: it never goes back, so a `Prepare` folded after the first `Place`, or either folded twice,
    /// changes nothing.
    pub fn registered(&self, registration: Registration) -> Self {
        Self { registration: self.registration.max(registration), ..self.clone() }
    }

    pub fn anchor(&self, unit: &UnitAnchorKey) -> Option<&UnitAnchor> { self.anchors.get(unit) }

    /// The tombstone of every anchor the post-purge compaction already reduced (§2): what the anchor table a root names holds of
    /// a purged unit once the owner's next root is written ([`crate::catalog::AnchorTable::compactable`]).
    pub fn tombstones(&self) -> BTreeMap<UnitAnchorKey, UnitAnchor> {
        self.anchors.iter().filter(|(_, anchor)| anchor.compacted).map(|(unit, anchor)| (*unit, anchor.clone())).collect()
    }

    pub fn anchors(&self) -> &BTreeMap<UnitAnchorKey, UnitAnchor> { &self.anchors }

    /// These scopes holding `anchors` as their anchor table: the rows an install reads from the anchor-table page a root names
    /// (SHARD-v2 §5.1 §2), which the placement snapshot does not carry.
    pub(crate) fn with_anchors(&self, anchors: BTreeMap<UnitAnchorKey, UnitAnchor>) -> Self { Self { anchors, ..self.clone() } }

    /// Whether this owner holds the marker `(unit, place)`: `unit` is registered at `place` by a write of this owner (K3).
    pub fn is_marked(&self, unit: &[u8; 32], place: Place) -> bool { self.markers.contains(&(*unit, place)) }

    pub fn markers(&self) -> &BTreeSet<([u8; 32], Place)> { &self.markers }

    /// Path R requires both the positive premise and a marker at the carrier place.
    pub fn binding_at(&self, point: &BindingPoint, carrier: Place) -> Option<BoundUnit> {
        let unit = *self.binding_premises.by_point.get(point)?;
        self.is_marked(&unit.anchor().digest().0, carrier).then_some(unit)
    }

    pub(super) fn binding_premises(&self) -> &BindingPremises { &self.binding_premises }

    pub(super) fn record_binding(&mut self, point: BindingPoint, unit: BoundUnit, carrier: Place) -> bool {
        self.is_marked(&unit.anchor().digest().0, carrier) && self.binding_premises.insert(point, unit)
    }

    pub(super) fn erase_binding(&mut self, digest: &[u8; 32]) {
        self.binding_premises.remove(digest);
    }

    /// Once the owner set of a registered place changes, its prior premises must be carried or rejudged.
    pub(super) fn displace_binding_premises(&mut self, ranges: &[(u64, u128)]) {
        if self.binding_premises.is_empty() || ranges.is_empty() { return; }
        for (digest, place) in &self.markers {
            let Place::At(prefix) = place else { continue; };
            if meets_place(*prefix, ranges) {
                self.binding_premises.remove(digest);
            }
        }
    }

    /// The anchor of `unit` with `change` folded ([`UnitAnchor::folded`]); a unit with no row starts from an empty one.
    pub fn fold_anchor(&self, unit: &UnitAnchorKey, change: &AnchorChange) -> Result<Self> {
        let anchor = self.anchors.get(unit).cloned().unwrap_or_default().folded(change)?;
        let mut next = self.clone();
        next.anchors.insert(*unit, anchor);
        Ok(next)
    }

    /// The marker `(unit, place)` written at this owner (K3).
    pub fn fold_marker(&self, unit: &[u8; 32], place: Place) -> Self {
        let mut next = self.clone();
        next.markers.insert((*unit, place));
        next
    }

    /// The scoped grants home's log recorded whose entries home still owes, by version.
    pub fn grants(&self) -> &BTreeMap<u64, ScopedGrantEntry> { &self.grants }

    pub(super) fn with_home_grants(mut self, home: &Self) -> Self {
        self.grants.clone_from(&home.grants);
        self
    }

    /// Folds home's `ScopedGrant` at `v`: the grant is owed, and every grant at or below `marked` is forgotten, since its
    /// entry is written and the masking mark passed it.
    pub fn granted(&self, v: u64, entry: ScopedGrantEntry, marked: u64) -> Self {
        let mut next = self.clone();
        next.grants.retain(|&at, _| at > marked);
        if v > marked {
            next.grants.insert(v, entry);
        }
        next
    }

    /// What a `Place` that moves `moved_cells` (each `[start, end)`, `end` up to `2^64`) or `Home` (`moves_home`) carries from
    /// this giver (K13): the anchors whose cells it moves, the markers of every place a moved range meets, and every closure.
    pub fn moved(&self, moved_cells: &[(u64, u128)], moves_home: bool, closures: &BTreeMap<[u8; 32], u64>) -> CarriedScopes {
        let holds = |cell: Cell| match cell {
            Cell::Home => moves_home,
            Cell::At(cell) => moved_cells.iter().any(|&(start, end)| cell >= start && u128::from(cell) < end),
        };
        let meets = |place: Place| match place {
            Place::Home => moves_home,
            Place::At(prefix) => meets_place(prefix, moved_cells),
        };
        let markers: BTreeSet<_> = self.markers.iter().filter(|(_, place)| meets(*place)).copied().collect();
        let mut binding_premises = BindingPremises::default();
        for (digest, _) in &markers {
            if let Some(point) = self.binding_premises.by_unit.get(digest) {
                binding_premises.insert(*point, self.binding_premises.by_point[point]);
            }
        }
        CarriedScopes {
            anchors: self.anchors.iter().filter(|(unit, _)| holds(unit.cell())).map(|(unit, anchor)| (*unit, anchor.clone())).collect(),
            markers,
            closures: closures.clone(),
            binding_premises,
        }
    }

    /// These scopes with `carried` joined, the receiver's side of a `Place` (K13): a moved anchor replaces the receiver's
    /// row of it (the receiver owned none of its cell before), and the markers join. A carry folded twice changes nothing.
    pub(super) fn with_carried(&self, carried: &CarriedScopes, closed: &BTreeMap<[u8; 32], u64>) -> Self {
        let mut next = self.clone();
        for (unit, anchor) in &carried.anchors {
            next.anchors.insert(*unit, anchor.clone());
        }
        next.markers.extend(carried.markers.iter().copied());
        for digest in carried.closures.keys() {
            next.erase_binding(digest);
        }
        for (point, unit) in carried.binding_premises.iter() {
            if !closed.contains_key(&unit.anchor().digest().0) {
                // The receiver's own positive evidence remains authoritative on a clash.
                next.binding_premises.insert(*point, *unit);
            }
        }
        next
    }

    /// The scopes a placement snapshot records, which hold no anchor: an install restores those from the root's anchor-table
    /// page ([`Self::with_anchors`]).
    pub(super) fn from_snapshot(
        registration: Registration, markers: BTreeSet<([u8; 32], Place)>, grants: BTreeMap<u64, ScopedGrantEntry>,
        binding_premises: BindingPremises,
    ) -> Self {
        Self { registration, anchors: BTreeMap::new(), markers, grants, binding_premises }
    }
}

fn meets_place(prefix: [u8; 4], cells: &[(u64, u128)]) -> bool {
    let first = u64::from(u32::from_be_bytes(prefix)) << 32;
    let end = u128::from(first) + (1u128 << 32);
    cells.iter().any(|&(start, stop)| u128::from(start) < end && stop > u128::from(first))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn unit(byte: u8) -> [u8; 32] { [byte; 32] }

    fn test_attempt(h: u64) -> FreezeAttempt { FreezeAttempt { coordinator: ShardId::HOME, epoch: 1, h } }

    fn key(byte: u8) -> UnitAnchorKey { UnitAnchorKey::of(&[byte; 8]).unwrap() }

    fn place(byte: u8) -> Place { Place::At([byte, 0, 0, 0]) }

    #[test]
    fn k2_an_attach_is_refused_under_a_freeze_and_after_a_closure() {
        let anchor = UnitAnchor::default().folded(&AnchorChange::Register { place: place(1) }).unwrap();
        assert_eq!(anchor.refuses_attach(), None);
        let frozen = anchor.folded(&AnchorChange::Erasing { plan: [7; 32], since_micros: 5, attempt: AnchorAttempt::Known(test_attempt(1)) }).unwrap();
        assert_eq!(frozen.refuses_attach(), Some(AnchorRefusal::Erasing));
        assert!(frozen.folded(&AnchorChange::Register { place: place(2) }).is_err(), "a frozen family takes no new place");
        assert_eq!(frozen.folded(&AnchorChange::Register { place: place(1) }).unwrap(), frozen, "a place registered already is no attach");
        let closed = frozen.folded(&AnchorChange::Close { plan: [7; 32], at: 9, attempt: AnchorAttempt::Known(test_attempt(1)) }).unwrap();
        assert_eq!(closed.refuses_attach(), Some(AnchorRefusal::Closed));
        assert_eq!(closed.erasing, None);
        assert!(closed.folded(&AnchorChange::Child { child: key(3), present: true }).is_err());
    }

    #[test]
    fn k4_an_anchor_holds_at_most_one_plan_and_only_its_own_plan_clears_it() {
        let frozen = UnitAnchor::default().folded(&AnchorChange::Erasing { plan: [7; 32], since_micros: 5, attempt: AnchorAttempt::Known(test_attempt(1)) }).unwrap();
        assert!(frozen.frozen_under(&[7; 32], test_attempt(1)) && !frozen.frozen_under(&[8; 32], test_attempt(1)));
        assert!(frozen.folded(&AnchorChange::Erasing { plan: [8; 32], since_micros: 6, attempt: AnchorAttempt::Known(test_attempt(1)) }).is_err());
        assert_eq!(frozen.folded(&AnchorChange::Erasing { plan: [7; 32], since_micros: 6, attempt: AnchorAttempt::Known(test_attempt(1)) }).unwrap(), frozen, "a freeze folded twice");
        assert_eq!(frozen.folded(&AnchorChange::Clear { plan: [8; 32], attempt: AnchorAttempt::Known(test_attempt(1)) }).unwrap(), frozen, "another plan's clear leaves it");
        let cleared = frozen.folded(&AnchorChange::Clear { plan: [7; 32], attempt: AnchorAttempt::Known(test_attempt(1)) }).unwrap();
        assert_eq!(cleared.erasing, None);
        assert_eq!(cleared.plans, vec![[7; 32]], "the plan history keeps a cleared plan");
        assert!(cleared.folded(&AnchorChange::Register { place: place(2) }).is_ok(), "a cleared freeze attaches again");
    }

    #[test]
    fn only_a_later_attempt_by_the_same_coordinator_rewrites_a_freeze() {
        let plan = [7; 32];
        let first = test_attempt(1);
        let fresh = test_attempt(4);
        let other = FreezeAttempt { coordinator: ShardId(1), ..fresh };
        let freeze = |attempt, since_micros| AnchorChange::Erasing { plan, since_micros, attempt: AnchorAttempt::Known(attempt) };
        let frozen = UnitAnchor::default().folded(&freeze(first, 5)).unwrap();
        assert_eq!(frozen.folded(&freeze(first, 7)).unwrap(), frozen);
        assert!(frozen.folded(&freeze(other, 7)).is_err());

        let rewritten = frozen.folded(&freeze(fresh, 9)).unwrap();
        assert!(rewritten.frozen_under(&plan, fresh));
        assert!(!rewritten.frozen_under(&plan, first));
        assert_eq!(rewritten.erasing.unwrap().since_micros, 9);
        assert_eq!(rewritten.plans, vec![plan]);
        assert!(rewritten.folded(&freeze(first, 11)).is_err());
        assert_eq!(rewritten.folded(&AnchorChange::Clear { plan, attempt: AnchorAttempt::Known(first) }).unwrap(), rewritten);
        assert!(rewritten.folded(&AnchorChange::Close { plan, attempt: AnchorAttempt::Known(first), at: 12 }).is_err());
    }

    #[test]
    fn an_attemptless_freeze_never_matches_a_live_attempt() {
        let plan = [8; 32];
        let anchor = UnitAnchor::default().folded(&AnchorChange::Erasing {
            plan, since_micros: 1, attempt: AnchorAttempt::Unqualified,
        }).unwrap();
        assert!(!anchor.frozen_under(&plan, test_attempt(0)));
        assert!(anchor.folded(&AnchorChange::Clear { plan, attempt: AnchorAttempt::Attemptless }).unwrap().erasing.is_none());
    }

    #[test]
    fn the_post_purge_compaction_leaves_the_tombstone_of_a_closed_unit_only() {
        let anchor = UnitAnchor::default().folded(&AnchorChange::Register { place: place(1) }).unwrap()
            .folded(&AnchorChange::Child { child: key(4), present: true }).unwrap();
        assert!(anchor.folded(&AnchorChange::Compact).is_err(), "an open unit is not compacted");
        let closed = anchor.folded(&AnchorChange::Erasing { plan: [7; 32], since_micros: 1, attempt: AnchorAttempt::Known(test_attempt(1)) }).unwrap()
            .folded(&AnchorChange::Close { plan: [7; 32], at: 9, attempt: AnchorAttempt::Known(test_attempt(1)) }).unwrap();
        let tombstone = closed.folded(&AnchorChange::Compact).unwrap();
        assert!(tombstone.places.is_empty() && tombstone.children.is_empty() && tombstone.parent.is_none());
        assert_eq!((tombstone.closed, tombstone.plans.clone(), tombstone.compacted), (Some(9), vec![[7; 32]], true));
        assert!(tombstone.folded(&AnchorChange::Register { place: place(1) }).is_err());
        assert_eq!(tombstone.folded(&AnchorChange::Compact).unwrap(), tombstone);
    }

    #[test]
    fn the_tombstones_are_the_compacted_anchors_alone_and_keep_no_place_id() {
        let open = UnitScopes::default().fold_anchor(&key(1), &AnchorChange::Register { place: place(7) }).unwrap()
            .fold_anchor(&key(2), &AnchorChange::Register { place: place(8) }).unwrap()
            .fold_marker(&unit(1), place(7));
        let closed = open.fold_anchor(&key(1), &AnchorChange::Erasing { plan: [9; 32], since_micros: 1, attempt: AnchorAttempt::Known(test_attempt(1)) }).unwrap()
            .fold_anchor(&key(1), &AnchorChange::Close { plan: [9; 32], at: 4, attempt: AnchorAttempt::Known(test_attempt(1)) }).unwrap()
            .fold_anchor(&key(1), &AnchorChange::Compact).unwrap();
        let tombstones = closed.tombstones();
        assert_eq!(tombstones.keys().copied().collect::<Vec<_>>(), vec![key(1)]);
        let row = &tombstones[&key(1)];
        assert!(row.places.is_empty() && row.compacted && row.closed == Some(4) && row.plans == vec![[9; 32]], "{row:?}");
        assert_eq!(closed.anchor(&key(2)), open.anchor(&key(2)), "an anchor no erase closed stays");
        assert!(open.tombstones().is_empty());
        assert_eq!(UnitAnchor::default().tombstone(), None, "an open unit has no tombstone");
    }

    /// SHARD-v2 §5.1 §2: the anchors are restored apart from the snapshot, which records no anchor.
    #[test]
    fn scopes_hold_the_restored_anchors_and_a_snapshot_records_none_of_them() {
        let anchored = UnitScopes::default().fold_anchor(&key(1), &AnchorChange::Register { place: place(7) }).unwrap();
        assert!(!anchored.anchors().is_empty() && anchored.snapshot_is_empty(), "an anchor alone is not in the snapshot");
        let restored = UnitScopes::from_snapshot(Registration::Never, BTreeSet::new(), BTreeMap::new(), BindingPremises::default()).with_anchors(anchored.anchors().clone());
        assert_eq!(restored, anchored);
    }

    /// A held copy's registered units (legal-hold contract, final rule, R75): its hold's unit and its image's exact generation unit,
    /// by digest, each registered at the place of the copy's source row and no other, as a live write of the copy marks them.
    fn held_registered(source: Place) -> (UnitScopes, UnitAnchorKey, UnitAnchorKey, [u8; 32]) {
        use rtdb_value::unit_digest::{GenerationUnit, UnitDigest};
        let hold = UnitAnchorKey::of(&rtdb_typed::erase::hold_unit(b"legal")).unwrap();
        let generation = UnitAnchorKey::of(&GenerationUnit { protection: [3; 32], generation: 2 }.to_unit()).unwrap();
        let subject = UnitDigest::of(b"subject").0;
        let scopes = UnitScopes::default()
            .fold_anchor(&hold, &AnchorChange::Register { place: source }).unwrap()
            .fold_anchor(&generation, &AnchorChange::Register { place: source }).unwrap()
            .fold_marker(&hold.digest().0, source).fold_marker(&generation.digest().0, source);
        (scopes, hold, generation, subject)
    }

    /// Legal-hold contract over R57 §6, R75, K13: a `Place` that moves the source place of a held copy carries the copy's hold unit
    /// and its generation unit with it, keyed by those units and never by a subject unit, which the copy does not carry; a place the
    /// copy is not at carries neither. Folded twice a carry changes nothing, so a repeated handoff is the same handoff.
    #[test]
    fn a_held_copy_s_hold_and_generation_units_follow_its_source_place_through_a_handoff() {
        let (scopes, hold, generation, subject) = held_registered(place(0x20));
        let scopes = scopes.fold_marker(&subject, place(0x70));
        let carried = scopes.moved(&[(0x2000_0000_0000_0000, 0x2100_0000_0000_0000)], false, &BTreeMap::new());
        assert_eq!(carried.markers, BTreeSet::from([(hold.digest().0, place(0x20)), (generation.digest().0, place(0x20))]),
            "the copy's units follow its place; the subject's marker at another place stays");
        let receiver = UnitScopes::default().with_carried(&carried, &carried.closures);
        assert!(receiver.is_marked(&hold.digest().0, place(0x20)) && receiver.is_marked(&generation.digest().0, place(0x20)));
        assert!(!receiver.is_marked(&subject, place(0x20)) && !receiver.is_marked(&subject, place(0x70)), "no subject unit is carried for the copy");
        assert_eq!(receiver.with_carried(&carried, &carried.closures), receiver, "a carry folded twice");
        let away = scopes.moved(&[(0x7000_0000_0000_0000, 0x7100_0000_0000_0000)], false, &BTreeMap::new());
        assert_eq!(away.markers, BTreeSet::from([(subject, place(0x70))]), "a place the copy is not at carries none of its units");
    }

    /// Legal-hold contract over R57 §6, R75: the anchor of a hold's unit lies at its R97 cell, whichever place its copies are
    /// at, and it moves with that cell. Its family, the places its copies lie at, is carried whole, so a hold erased after the move
    /// still reaches the owners of every place its copies are at.
    #[test]
    fn a_hold_s_anchor_moves_with_its_cell_and_keeps_every_place_its_copies_lie_at() {
        let hold = UnitAnchorKey::of(&rtdb_typed::erase::hold_unit(b"legal")).unwrap();
        let scopes = UnitScopes::default()
            .fold_anchor(&hold, &AnchorChange::Register { place: place(0x20) }).unwrap()
            .fold_anchor(&hold, &AnchorChange::Register { place: place(0x70) }).unwrap();
        let cell = u128::from(hold.cell_number());
        let moved = scopes.moved(&[(u64::try_from(cell).unwrap(), cell + 1)], false, &BTreeMap::new());
        let receiver = UnitScopes::default().with_carried(&moved, &moved.closures);
        assert_eq!(receiver.anchor(&hold).map(|anchor| anchor.places.clone()), Some(BTreeSet::from([place(0x20), place(0x70)])),
            "the receiver of the anchor's cell holds the hold's whole family");
        let elsewhere = scopes.moved(&[(0, 1)], false, &BTreeMap::new());
        assert!(elsewhere.anchors.is_empty(), "a range that does not hold the anchor's cell moves no anchor");
    }

    /// Legal-hold contract over R60 restore in place, R75: the scopes a restore installs at the cut are the scopes the cut recorded:
    /// a hold's markers and anchor, through a snapshot and its anchor-table page, are exactly as they stood at the cut, and a hold
    /// registered above the cut is not there. Keyed by the hold's unit and the exact generation unit.
    #[test]
    fn a_restore_installs_a_hold_s_registrations_as_they_stood_at_the_cut() {
        let (at_cut, hold, generation, _) = held_registered(place(0x20));
        let later = UnitAnchorKey::of(&rtdb_typed::erase::hold_unit(b"later")).unwrap();
        let above = at_cut.fold_anchor(&later, &AnchorChange::Register { place: place(0x20) }).unwrap().fold_marker(&later.digest().0, place(0x20));
        let installed = UnitScopes::from_snapshot(at_cut.registration(), at_cut.markers().clone(), at_cut.grants().clone(), at_cut.binding_premises().clone())
            .with_anchors(at_cut.anchors().clone());
        assert_eq!(installed, at_cut, "the cut's snapshot and anchor page install exactly the cut's scopes");
        assert!(installed.is_marked(&hold.digest().0, place(0x20)) && installed.is_marked(&generation.digest().0, place(0x20)));
        assert!(!installed.is_marked(&later.digest().0, place(0x20)) && installed.anchor(&later).is_none(), "a registration above the cut is undone");
        assert!(above.is_marked(&later.digest().0, place(0x20)), "control: the head above the cut held it");
    }

    #[test]
    fn k2_a_path_refuses_an_attach_where_any_anchor_on_it_is_frozen_or_closed() {
        let open = UnitAnchor::default();
        let frozen = open.folded(&AnchorChange::Erasing { plan: [7; 32], since_micros: 1, attempt: AnchorAttempt::Known(test_attempt(1)) }).unwrap();
        let closed = frozen.folded(&AnchorChange::Close { plan: [7; 32], at: 2, attempt: AnchorAttempt::Known(test_attempt(1)) }).unwrap();
        assert_eq!(path_refusal([Some(&open), None]), None);
        assert_eq!(path_refusal([Some(&open), Some(&frozen)]), Some(AnchorRefusal::Erasing));
        assert_eq!(path_refusal([Some(&frozen), Some(&closed)]), Some(AnchorRefusal::Closed), "a closure is final");
    }

    #[test]
    fn k2_a_re_parent_under_its_own_descendant_is_refused() {
        assert!(reparent_cycle(&key(1), &key(2), &[key(3)]).is_ok());
        assert!(reparent_cycle(&key(1), &key(1), &[]).is_err());
        assert!(reparent_cycle(&key(1), &key(2), &[key(3), key(1)]).is_err());
    }

    #[test]
    fn registration_never_goes_back_and_precedes_the_scoped_erase() {
        let never = UnitScopes::default();
        assert!(!never.registers() && !never.scoped() && never.snapshot_is_empty());
        let scanning = never.registered(Registration::Scanning);
        assert!(scanning.registers() && !scanning.scoped(), "the first split's scan runs while erases stay home's own");
        let placed = scanning.registered(Registration::Placed);
        assert!(placed.registers() && placed.scoped());
        assert_eq!(placed.registered(Registration::Scanning), placed, "a later split's Prepare changes nothing");
        assert_eq!(placed.registered(Registration::Never), placed, "registration is one-way");
        for registration in [Registration::Never, Registration::Scanning, Registration::Placed] {
            assert_eq!(Registration::of_code(registration.code()), Some(registration));
        }
        assert_eq!(Registration::of_code(Some(3)), None);
    }

    #[test]
    fn a_scoped_grant_is_owed_until_the_mark_passes_it() {
        let entry = ScopedGrantEntry { coordinator: 1, participants: BTreeSet::from([1, 2]), units: vec![key(1)], plan: [7; 32], resolves: None };
        let scopes = UnitScopes::default().granted(10, entry.clone(), 0).granted(14, entry.clone(), 3);
        assert_eq!(scopes.grants().keys().copied().collect::<Vec<_>>(), vec![10, 14]);
        let marked = scopes.granted(20, entry.clone(), 10);
        assert_eq!(marked.grants().keys().copied().collect::<Vec<_>>(), vec![14, 20], "the mark passed 10");
        assert_eq!(marked.granted(20, entry, 10), marked, "a grant folded twice");
    }

    #[test]
    fn k13_a_place_carries_the_moved_anchors_every_marker_of_a_place_it_meets_and_every_closure() {
        use rtdb_value::unit_digest::UnitDigest;
        let low = UnitAnchorKey::from_parts(0x1000_0000_0000_0000, UnitDigest([0x90; 32]));
        let high = UnitAnchorKey::from_parts(0x9000_0000_0000_0000, UnitDigest([0x10; 32]));
        let scopes = UnitScopes::default()
            .fold_anchor(&low, &AnchorChange::Register { place: place(0x10) }).unwrap()
            .fold_anchor(&high, &AnchorChange::Register { place: place(0x90) }).unwrap()
            .fold_marker(&low.digest().0, place(0x10)).fold_marker(&high.digest().0, place(0x90)).fold_marker(&high.digest().0, Place::Home);
        let closures = BTreeMap::from([(unit(9), 4)]);
        // Half of place 0x10 moves: its every marker is carried, though the marker's writing cell may stay.
        let carried = scopes.moved(&[(0x1000_0000_8000_0000, 0x1100_0000_0000_0000)], false, &closures);
        assert!(carried.anchors.is_empty(), "the anchor of `low` lies at cell 0x1000_0000_0000_0000, which stays");
        assert_eq!(carried.markers, BTreeSet::from([(low.digest().0, place(0x10))]));
        assert_eq!(carried.closures, closures);
        let whole = scopes.moved(&[(0x1000_0000_0000_0000, 0x1100_0000_0000_0000)], true, &BTreeMap::new());
        assert_eq!(whole.anchors.keys().copied().collect::<Vec<_>>(), vec![low]);
        assert_eq!(whole.markers, BTreeSet::from([(low.digest().0, place(0x10)), (high.digest().0, Place::Home)]));
        let receiver = UnitScopes::default().with_carried(&whole, &whole.closures);
        assert!(receiver.is_marked(&low.digest().0, place(0x10)) && receiver.anchor(&low).is_some());
        assert_eq!(receiver.with_carried(&whole, &whole.closures), receiver, "a carry folded twice");
    }
}
