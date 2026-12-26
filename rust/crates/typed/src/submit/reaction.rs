use std::collections::{BTreeMap, BTreeSet};

use rtdb_history::row_deadline::{Armed, REACTION_PURPOSE, RowAddress, Slot, Slots};
use rtdb_value::{
    coord::Version,
    id::TableRef,
    error::{Anomaly, BusyKind, ConflictKind, ForbiddenKind, IncorrectKind, Kind, Result},
    hash::Digest,
    labels::ReaderScope,
    place::Selector,
};
use rtdb_domain::{
    cell::KeyHashRange,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};
use uuid::Uuid;

use crate::{
    changes::{DeclaredReactionKey, KeySelector, LossReason, LostHistory, WriterChangeCursor, lanes::{Lane, LaneCommit, LaneCount, LaneCursor, LaneProgress, LaneWork, Layout, stale_layout}},
    model::{MAX_KEY_BYTES, TableDef, TableName, declared_identifier},
};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod debt;
mod decision;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod edits;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod enrolled;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod key;
mod layout;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod reaction_step;
use debt::ReactionDebtSlot;
use edits::{Given, Repartition, has_room, layout_fits, may_give_up, may_withdraw};
pub use debt::{ReactionDebt, ReactionDebtCounts};
pub use layout::{LayoutRead, LayoutToken, LayoutWitness};
pub use decision::{EnrollmentEdit, InterestIndex, ReactionDecision, ReactionRegistry, ReactionSlotEdit};

pub const MAX_OWNER_INTERESTS: u32 = 32;
pub const MAX_DATABASE_INTERESTS: u32 = 256;

pub fn require_stock(owner: u32, database: u32) -> Result<()> {
    if !has_room(owner, database, MAX_OWNER_INTERESTS, MAX_DATABASE_INTERESTS) {
        return Err(Anomaly::from_code(Kind::Busy(BusyKind::Busy).code(), "The reaction enrollment quota is full"));
    }
    Ok(())
}

pub fn require_read_scope(scope: Option<&ReaderScope>) -> Result<()> {
    if !reaction_step::read_scope_is_unrestricted(scope == Some(&ReaderScope::Unrestricted)) {
        return Err(Anomaly::from_code(Kind::Forbidden(ForbiddenKind::PermissionDenied).code(),
            "Reaction operations require unrestricted database read authority"));
    }
    Ok(())
}

/// The charged principal and the first version the interest can observe.
#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
pub struct AdmittedInterest {
    pub principal: Digest,
    pub interest: ReactionInterest,
    pub enrolled_at: Version,
    layout_generation: Option<Version>,
}

impl AdmittedInterest {
    pub fn new(principal: Digest, interest: ReactionInterest, enrolled_at: Version) -> Self {
        let layout_generation = interest.keyed().map(|_| enrolled_at);
        Self { principal, interest, enrolled_at, layout_generation }
    }

    pub fn layout(&self) -> Option<Layout> {
        self.interest.keyed().zip(self.layout_generation).map(|(keyed, generation)| {
            Layout { generation, count: keyed.lane_count() }
        })
    }

    pub fn check(&self) -> Result<()> {
        self.interest.check()?;
        if !layout_fits(self.interest.keyed().is_some(), self.layout_generation.map(|generation| generation.0), self.enrolled_at.0) {
            return Err(Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(),
                "The enrollment does not have a valid keyed layout generation"));
        }
        Ok(())
    }

    pub fn reopen(&mut self, generation: Version) {
        if let Some(current) = &mut self.layout_generation {
            *current = generation;
        }
    }

    pub fn repartition(&mut self, principal: Digest, expected: Version, count: LaneCount, at: Version) -> Result<()> {
        self.require_principal(principal)?;
        let layout = self.layout_generation.map(|generation| generation.0);
        let same_count = self.interest.keyed().is_some_and(|keyed| keyed.count == count);
        match (edits::repartition(self.interest.keyed().is_some(), layout, expected.0, same_count, at.0), &mut self.interest.keyed) {
            (Repartition::Moves, Some(keyed)) => {
                keyed.count = count;
                self.layout_generation = Some(at);
                Ok(())
            }
            (Repartition::NotKeyed, _) | (_, None) => Err(Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(),
                "Repartition requires a keyed enrollment")),
            (Repartition::Stale, _) => Err(stale_layout()),
            (Repartition::Unchanged, _) => Err(Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(),
                "Repartition must change the lane count at a later ordered version")),
        }
    }

    pub fn require_principal(&self, principal: Digest) -> Result<()> {
        require_enroller(self.principal, principal)
    }

    pub fn check_retry(&self, principal: Digest, interest: &ReactionInterest) -> Result<()> {
        self.require_principal(principal)?;
        let same_keyed = matches!((self.interest.keyed(), interest.keyed()), (Some(prior), Some(requested))
            if prior.key == requested.key && self.interest.table == interest.table && self.interest.members == interest.members);
        match reaction_step::retry_conflict_kind(self.interest == *interest, same_keyed) {
            reaction_step::RetryConflictKind::Matches => Ok(()),
            reaction_step::RetryConflictKind::UseRepartition => Err(Anomaly::from_code(
                Kind::Conflict(ConflictKind::Conflict).code(),
                "Use Repartition to change a keyed reaction's lane count",
            )),
            reaction_step::RetryConflictKind::OtherConflict => Err(interest_conflict()),
        }
    }
}

pub fn require_enroller(enroller: Digest, principal: Digest) -> Result<()> {
    if enroller != principal {
        return Err(Anomaly::from_code(Kind::Forbidden(ForbiddenKind::PermissionDenied).code(),
            "The authenticated principal does not own the reaction interest"));
    }
    Ok(())
}

pub fn interest_conflict() -> Anomaly {
    Anomaly::from_code(Kind::Conflict(ConflictKind::Conflict).code(), "The reaction interest id is already bound to another selection")
}

/// The immutable selection bound to a reaction enrollment.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ReactionInterest {
    pub id: Uuid,
    pub table: TableName,
    pub members: Option<Selector>,
    pub range: Option<KeyHashRange>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    keyed: Option<KeyedReaction>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct KeyedReaction {
    key: KeySelector,
    count: LaneCount,
}

impl KeyedReaction {
    pub fn key(&self) -> &KeySelector { &self.key }

    pub fn lane_count(&self) -> LaneCount { self.count }
}

/// Distinct column names protected by the enrollments at an ordered predecessor.
#[derive(Clone, Debug, Default)]
pub struct DeclaredReactionKeys(BTreeSet<(TableName, String)>);

impl DeclaredReactionKeys {
    pub fn from_interests<'a>(interests: impl IntoIterator<Item = &'a ReactionInterest>) -> Self {
        let mut keys = Self::default();
        keys.extend(interests);
        keys
    }

    pub fn extend<'a>(&mut self, interests: impl IntoIterator<Item = &'a ReactionInterest>) {
        self.0.extend(interests.into_iter().filter_map(|interest| {
            let KeySelector::DeclaredColumn(column) = interest.keyed()?.key() else { return None; };
            Some((interest.table.clone(), column.clone()))
        }));
    }

    pub fn bind<'def>(
        &self, mut definition: impl FnMut(&TableName) -> Option<&'def TableDef>,
    ) -> Result<BTreeMap<TableName, Vec<DeclaredReactionKey>>> {
        let mut keys = BTreeMap::<_, Vec<_>>::new();
        for (table, column) in &self.0 {
            if let Some(definition) = definition(table) {
                keys.entry(table.clone()).or_default().push(DeclaredReactionKey::bind(definition, column)?);
            }
        }
        Ok(keys)
    }

    pub fn is_empty(&self) -> bool { self.0.is_empty() }

    pub fn retained_bytes(&self) -> u64 {
        self.0.iter().map(|(table, column)| (2 * std::mem::size_of::<(TableName, String)>()
            + table.schema.len() + table.name.len() + column.len()) as u64).sum()
    }
}

impl ReactionInterest {
    pub fn new(id: Uuid, table: TableName, members: Option<Selector>, range: Option<KeyHashRange>) -> Result<Self> {
        let interest = Self { id, table, members, range, keyed: None };
        interest.check()?;
        Ok(interest)
    }

    pub fn new_keyed(id: Uuid, table: TableName, members: Option<Selector>, key: KeySelector, count: LaneCount) -> Result<Self> {
        let interest = Self { id, table, members, range: None, keyed: Some(KeyedReaction { key, count }) };
        interest.check()?;
        Ok(interest)
    }

    pub fn keyed(&self) -> Option<&KeyedReaction> { self.keyed.as_ref() }

    fn check_members(&self) -> Result<bool> {
        let Some(selector) = &self.members else { return Ok(true); };
        selector.check().map_err(|msg| Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(), msg))?;
        Ok(match selector {
            Selector::Places(places) => places.iter().all(|p| reaction_step::place_len_valid(p.len(), MAX_KEY_BYTES)),
            Selector::Family(family) => reaction_step::family_len_valid(family.len(), MAX_KEY_BYTES),
        })
    }

    fn declared_key_valid(&self) -> bool {
        match self.keyed.as_ref().map(KeyedReaction::key) {
            Some(KeySelector::DeclaredColumn(column)) => declared_identifier(column),
            _ => true,
        }
    }

    pub fn check(&self) -> Result<()> {
        let invalid = |message| Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(), message);
        let members_ok = self.check_members()?;
        let table_ok = TableName::new(&self.table.schema, &self.table.name).is_some();
        match reaction_step::interest_check_verdict(
            self.id.is_nil(), table_ok, members_ok, self.keyed.is_some(), self.range.is_some(), self.declared_key_valid(),
        ) {
            reaction_step::InterestCheckVerdict::Ok => Ok(()),
            reaction_step::InterestCheckVerdict::NilId => Err(invalid("A reaction interest needs an id")),
            reaction_step::InterestCheckVerdict::InvalidTable => Err(invalid("A reaction interest needs a typed table")),
            reaction_step::InterestCheckVerdict::InvalidMembers => Err(invalid("The member selector exceeds the typed place bounds")),
            reaction_step::InterestCheckVerdict::RangeAndKeyed =>
                Err(invalid("An enrollment cannot have both an ordered reaction range and a keyed layout")),
            reaction_step::InterestCheckVerdict::InvalidDeclaredKey => Err(invalid("A reaction key must name a declared column")),
        }
    }
}

/// Decodes the nonzero UUID shared by reaction enrollment and custody addresses.
pub fn reaction_id(bytes: &[u8]) -> Option<Uuid> {
    Uuid::from_slice(bytes).ok().filter(|id| !id.is_nil())
}

/// The R63 row address reserved for a reaction wake: of a place, of a lane of it, or of the whole enrollment.
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd, serde::Serialize, serde::Deserialize)]
#[serde(try_from = "RowAddress")]
pub struct ReactionAddress(RowAddress);

impl TryFrom<RowAddress> for ReactionAddress {
    type Error = &'static str;

    fn try_from(row: RowAddress) -> std::result::Result<Self, &'static str> {
        if Self::parts(&row.row_key).is_some() { Ok(Self(row)) } else { Err("A reaction address names an interest") }
    }
}

impl ReactionAddress {
    pub fn new(table: TableRef, place: &[u8], interest: Uuid) -> Option<Self> {
        if interest.is_nil() { return None; }
        Some(Self(RowAddress { table, row_key: key::of_place(interest.as_bytes(), place, MAX_KEY_BYTES)? }))
    }

    /// The address of the one wake that tells an enrollment of a loss without naming a place
    /// ([`LossReason::Erased`]). A caller can settle such a wake. It cannot arm one.
    pub fn of_enrollment(table: TableRef, interest: Uuid) -> Option<Self> {
        if interest.is_nil() { return None; }
        Some(Self(RowAddress { table, row_key: key::of_enrollment(interest.as_bytes()) }))
    }

    /// Whether `row_key` is that of a whole enrollment.
    pub fn is_of_enrollment(row_key: &[u8]) -> bool { Self::parts(row_key).is_some_and(|(place, _)| place.is_empty()) }

    pub fn prefix(interest: Uuid) -> Vec<u8> { key::start_of(interest.as_bytes(), false) }

    pub fn lane_prefix(interest: Uuid) -> Vec<u8> { key::start_of(interest.as_bytes(), true) }

    pub fn layout_prefix(interest: Uuid, generation: Version) -> Vec<u8> {
        key::start_of_layout(interest.as_bytes(), generation.0)
    }

    #[allow(clippy::expect_used, reason = "`new` writes the key from a place and an interest, and `try_from` refuses any other key.")]
    pub fn lane(&self, generation: Version, start: u32) -> Self {
        let (place, interest) = Self::parts(&self.0.row_key).expect("a reaction address has a place and interest");
        let row_key = key::write(interest.as_bytes(), Some((generation.0, start)), place);
        Self(RowAddress { table: self.0.table.clone(), row_key })
    }

    pub fn lane_parts(row_key: &[u8]) -> Option<(&[u8], Uuid, Version, u32)> {
        let key = key::read(row_key, MAX_KEY_BYTES)?;
        let (generation, start) = key.lane?;
        Some((key.place, Uuid::from_bytes(key.id), Version(generation), start))
    }

    /// Only a canonical lane of the checkpoint layout reopens under the restore marker.
    pub fn reopened_lane(row: &RowAddress, layout: Option<Layout>, marker: Version) -> Option<RowAddress> {
        let layout = layout?;
        let (place, id, generation, start) = Self::lane_parts(&row.row_key)?;
        if generation != layout.generation || layout.count.range(start).is_none() {
            return None;
        }
        Some(Self::new(row.table.clone(), place, id)?.lane(marker, start).0)
    }

    /// The place of a keyed wake and the start of its lane in `layout`, or `None` in its stead for a wake of another layout.
    pub fn waiting_lane(row: &RowAddress, layout: Layout) -> Option<(Self, Option<u32>)> {
        let (place, id, generation, start) = Self::lane_parts(&row.row_key)?;
        Some((Self::new(row.table.clone(), place, id)?, (generation == layout.generation).then_some(start)))
    }

    /// The place and the enrollment. The place is empty for the address of the whole enrollment.
    pub fn parts(row_key: &[u8]) -> Option<(&[u8], Uuid)> {
        let key = key::read(row_key, MAX_KEY_BYTES)?;
        Some((key.place, Uuid::from_bytes(key.id)))
    }

    pub fn row(&self) -> &RowAddress { &self.0 }

    /// The event of the wake that a matching commit at `at` arms where none is pending.
    pub fn wake_event(&self, at: Version) -> Uuid {
        deterministic_reaction_event_id(b"rtdb/reaction-observe/v1\0", at, &self.0, Uuid::nil())
    }
}

/// One enrollment and exact member place, independent of lane and layout generation.
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct ReactionDebtSelection(ReactionAddress);

impl ReactionDebtSelection {
    pub fn new(table: TableRef, place: &[u8], id: Uuid) -> Option<Self> {
        ReactionAddress::new(table, place, id).map(Self)
    }

    pub fn ordinary(&self) -> &RowAddress { self.0.row() }

    #[allow(clippy::expect_used, reason = "`ReactionAddress::new` made this key from a place and an interest.")]
    pub fn enrollment(&self) -> Uuid {
        ReactionAddress::parts(&self.ordinary().row_key).expect("a reaction address has an enrollment").1
    }
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum ReactionDebtAddress {
    Ordinary,
    Keyed(Version, u32),
}

impl ReactionDebtSlot {
    fn at(slots: &Slots) -> Option<Self> {
        match slots.get(REACTION_PURPOSE)? {
            Slot::Armed(armed) => Some(Self::Armed(armed.at_micros)),
            Slot::FiredPending(_) => Some(Self::Fired),
        }
    }
}

/// The projection change of one authoritative slot, shared by both deadline folds.
pub struct ReactionDebtChange {
    pub place: ReactionDebtSelection,
    pub address: ReactionDebtAddress,
    before: Option<ReactionDebtSlot>,
    after: Option<ReactionDebtSlot>,
}

impl ReactionDebtChange {
    pub fn between(row: &RowAddress, before: &Slots, after: &Slots) -> Option<Self> {
        let before = ReactionDebtSlot::at(before);
        let after = ReactionDebtSlot::at(after);
        if before == after { return None; }
        let (place, id) = ReactionAddress::parts(&row.row_key)?;
        let place = ReactionDebtSelection::new(row.table.clone(), place, id)?;
        let address = match ReactionAddress::lane_parts(&row.row_key) {
            Some((_, _, generation, start)) => ReactionDebtAddress::Keyed(generation, start),
            None => ReactionDebtAddress::Ordinary,
        };
        Some(Self { place, address, before, after })
    }

    pub fn before_due(&self) -> Option<i64> { self.before.and_then(ReactionDebtSlot::due) }

    pub fn after_due(&self) -> Option<i64> { self.after.and_then(ReactionDebtSlot::due) }
}

impl ReactionDebtCounts {
    /// The counts of the change's place once its slot changes.
    pub fn apply(self, change: &ReactionDebtChange) -> Option<Self> { self.turned(change.before, change.after) }
}

/// A keyed slot address and the particular firing that must still occupy it.
pub struct ReactionFiring {
    address: ReactionAddress,
    generation: Version,
    start: u32,
    event: Uuid,
}

#[derive(Debug)]
pub struct ReactionLaneLookup<C> {
    pub key: KeySelector,
    pub lane: Lane<C>,
}

/// A whole enrollment's exact firing, whether its individual members are keyed or not.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct EnrollmentFiring {
    address: ReactionAddress,
    interest: Uuid,
    event: Uuid,
}

impl EnrollmentFiring {
    pub fn new(table: TableRef, interest: Uuid, event: Uuid) -> Option<Self> {
        if event.is_nil() { return None; }
        Some(Self { address: ReactionAddress::of_enrollment(table, interest)?, interest, event })
    }

    pub fn address(&self) -> &ReactionAddress { &self.address }

    pub fn interest(&self) -> Uuid { self.interest }

    pub fn event(&self) -> Uuid { self.event }

    /// The caller reads the enrollment and the deadline slot from one committed root.
    pub fn admit(&self, entry: Option<&AdmittedInterest>, principal: Digest) -> Result<()> {
        let entry = entry.ok_or_else(firing_not_pending)?;
        entry.require_principal(principal)?;
        if entry.interest.id != self.interest || entry.interest.table.table_ref() != self.address.row().table {
            return Err(firing_not_pending());
        }
        Ok(())
    }

    /// A loss can grow without replacing its pending event. An armed, consumed
    /// or superseded event grants no view of another firing's debt.
    pub fn pending_loss(&self, slots: Option<&Slots>) -> Result<LostHistory> {
        let slots = slots.ok_or_else(firing_not_pending)?;
        if !slots.get(REACTION_PURPOSE).is_some_and(|slot| slot.is_pending_event(self.event)) {
            return Err(firing_not_pending());
        }
        LostHistory::owed_by_enrollment(slots).ok_or_else(firing_not_pending)
    }
}

/// A pending wake of an unkeyed reaction, with the cursor that its host keeps.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct MemberWake {
    pub address: ReactionAddress,
    pub event: Uuid,
    pub host: WriterChangeCursor,
}

/// Where the host of a pending unkeyed wake can start to read. It holds as long as that wake is pending.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MemberStart {
    /// Every change that the host is owed lies after this version, however far the history floor has moved.
    After(Version),
    /// The host consumed through this version, ahead of its cursor. It still owes itself what lies in between.
    OwesEarlier { through: Version },
    /// Nothing more is proved. The host reads after its own cursor.
    OwnCursor,
}

/// A current lane with work owed at the head that is converting a superseded wake.
pub struct ReactionWake {
    pub row: RowAddress,
    observed_at: Version,
}

/// Deterministic reaction wake event identity derived from domain, commit version, row address, and previous event.
/// Guarantees non-nil and distinct from `previous`, so live decisions, journal installs (`install_decided`),
/// and failover replays produce identical reaction wake identities.
pub(crate) fn deterministic_reaction_event_id(
    domain: &[u8],
    version: Version,
    row: &RowAddress,
    previous: Uuid,
) -> Uuid {
    let mut hasher = Sha256::new_with_prefix(domain);
    hasher.update(version.0.to_be_bytes());
    hasher.update((row.table.schema.len() as u64).to_be_bytes());
    hasher.update(row.table.schema.as_bytes());
    hasher.update((row.table.table.len() as u64).to_be_bytes());
    hasher.update(row.table.table.as_bytes());
    hasher.update((row.row_key.len() as u64).to_be_bytes());
    hasher.update(&row.row_key);
    hasher.update(previous.as_bytes());
    let digest: [u8; 32] = hasher.finalize().into();
    let mut bytes = [0u8; 16];
    bytes.copy_from_slice(&digest[..16]);
    if reaction_step::event_bytes_need_tweak(bytes == [0u8; 16], bytes == *previous.as_bytes()) {
        bytes[0] ^= 1;
    }
    uuid::Builder::from_custom_bytes(bytes).into_uuid()
}

impl ReactionWake {
    pub fn observe(&self, slots: &mut Slots) -> Result<Option<Armed>> {
        let event = deterministic_reaction_event_id(b"rtdb/reaction-wake/v1\0", self.observed_at, &self.row, Uuid::nil());
        slots.observe_reaction(self.observed_at.0, || event).map_err(|error| {
            Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(), format!("Could not arm a converted reaction: {error:?}"))
        })
    }
}

impl ReactionFiring {
    pub fn new(table: TableRef, row_key: &[u8], event: Uuid) -> Option<Self> {
        if event.is_nil() { return None; }
        let (place, reaction, generation, start) = ReactionAddress::lane_parts(row_key)?;
        Some(Self { address: ReactionAddress::new(table, place, reaction)?, generation, start, event })
    }

    pub fn address(&self) -> &ReactionAddress { &self.address }

    pub fn generation(&self) -> Version { self.generation }

    pub fn event(&self) -> Uuid { self.event }

    pub fn lane_address(&self) -> ReactionAddress { self.address.lane(self.generation, self.start) }

    /// Conversion can retire the exact event whether it is armed or already pending.
    pub fn exact_slot(&self, slot: Option<Slot>) -> Option<Slot> {
        slot.filter(|slot| slot.schedule().event_id == self.event())
    }

    pub fn is_superseded_by(&self, layout: Layout) -> bool { self.generation() < layout.generation }

    /// Seek each canonical lane through its exact constituent windows, at the caller's captured head.
    pub fn conversion_wakes<'a, C: LaneCursor + 'a>(
        &'a self, layout: Layout, progress: &'a LaneProgress<C>, at: Version,
        mut newest: impl FnMut(&Lane<C>) -> Result<Option<LaneWork<C>>> + 'a,
    ) -> impl Iterator<Item = Result<ReactionWake>> + 'a {
        Self::conversion_lanes(layout, progress).filter_map(move |lane| match newest(&lane) {
            Ok(Some(work)) => Some(self.conversion_wake(layout, &lane, work, at)),
            Ok(None) => None,
            Err(error) => Some(Err(error)),
        })
    }

    /// The lanes of `layout`, each of which can owe what the converted wake stood for.
    pub fn conversion_lanes<C: LaneCursor>(layout: Layout, progress: &LaneProgress<C>) -> impl Iterator<Item = Lane<C>> {
        #[allow(clippy::expect_used, reason = "`ranges` gives only the starts of lanes of this layout.")]
        layout.count.ranges().map(move |range| progress.lane(layout, range.start()).expect("canonical lane"))
    }

    /// The wake of a lane that owes `work`.
    pub fn conversion_wake<C: LaneCursor>(&self, layout: Layout, lane: &Lane<C>, work: LaneWork<C>, at: Version) -> Result<ReactionWake> {
        if !work.is_owed(lane, at) {
            return Err(Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(),
                "A converted reaction wake lies outside its unconsumed history"));
        }
        Ok(ReactionWake { row: self.address.lane(layout.generation, lane.range().start()).0, observed_at: work.version() })
    }

    pub fn is_pending(&self, slot: Option<Slot>) -> bool {
        slot.is_some_and(|slot| slot.is_pending_event(self.event))
    }

    pub fn require_pending(&self, slot: Option<Slot>) -> Result<()> {
        self.is_pending(slot).then_some(()).ok_or_else(firing_not_pending)
    }

    pub fn current_lane<C: Copy + Ord>(&self, layout: Layout, progress: &LaneProgress<C>) -> Result<Lane<C>> {
        (layout.generation == self.generation).then(|| progress.lane(layout, self.start)).flatten()
            .ok_or_else(firing_not_pending)
    }
}

fn firing_not_pending() -> Anomaly {
    Anomaly::from_code(Kind::Conflict(ConflictKind::ReactionFiringNotPending).code(),
        "The exact reaction firing is no longer pending")
}

/// What a withdrawal does with the work its enrollment still owes: a wake that is armed or fired and not yet consumed.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum OwedWork {
    /// Nothing is owed, or the withdrawal is refused.
    Refuse,
    /// Every such wake ends, and no reaction follows for the changes behind it.
    GiveUp,
}

impl OwedWork {
    /// Judges a withdrawal against the slots its enrollment holds. A consumed wake holds none.
    pub fn admit(self, owes: bool) -> Result<()> {
        if !may_withdraw(owes, self == Self::GiveUp) {
            return Err(Anomaly::from_code(Kind::Conflict(ConflictKind::Conflict).code(), "The reaction enrollment still owes work"));
        }
        Ok(())
    }
}

/// An enrollment edit or guarded advance of one member's consumer cursor.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum ReactionMutation {
    Enroll(ReactionInterest),
    Withdraw { id: Uuid, owed: OwedWork },
    Advance {
        interest: Uuid,
        place: Vec<u8>,
        event: Uuid,
        through: Version,
        /// What the caller gives up at the start of the range. The rest is consumed and judged. `None` claims the whole
        /// range as consumed.
        ///
        /// For [`LossReason::Erased`] the edit settles the loss of the whole enrollment. `place` is empty then, also where
        /// the reaction is keyed, and `through` is exactly the loss.
        lost: Option<LostHistory>,
    },
    Lane(ReactionLaneMutation),
    Repartition { id: Uuid, expected_generation: Version, lane_count: LaneCount },
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ReactionLaneMutation {
    pub reaction: Uuid,
    pub place: Vec<u8>,
    pub commit: LaneCommit<WriterChangeCursor>,
}

impl ReactionMutation {
    pub fn id(&self) -> Uuid {
        match self {
            Self::Enroll(interest) => interest.id,
            Self::Withdraw { id, .. } | Self::Advance { interest: id, .. } | Self::Repartition { id, .. } => *id,
            Self::Lane(lane) => lane.reaction,
        }
    }

    /// What this edit gives up at the start of its range.
    pub fn lost(&self) -> Option<LostHistory> {
        match self {
            Self::Advance { lost, .. } => *lost,
            Self::Lane(lane) => lane.commit.lost(),
            Self::Enroll(_) | Self::Withdraw { .. } | Self::Repartition { .. } => None,
        }
    }

    fn check_advance(interest: Uuid, place: &[u8], event: Uuid, through: Version, lost: Option<LostHistory>) -> bool {
        let whole = lost.is_some_and(|lost| lost.reason == LossReason::Erased);
        !interest.is_nil() && !event.is_nil() && key::advance_names(place, MAX_KEY_BYTES, whole)
            && may_give_up(lost.map(|lost| Given { whole, through: lost.through.0 }), through.0)
    }

    fn check_lane(edit: &ReactionLaneMutation) -> bool {
        let (lane, firing) = edit.commit.firing();
        let through = edit.commit.through();
        let cursor_valid = through.version() != Version(0) || through.receipt().is_none();
        let lost_ok = edit.commit.lost().is_none_or(|lost| {
            lost.reason != LossReason::Erased && WriterChangeCursor::commit(lost.through) <= through
        });
        reaction_step::lane_mutation_valid(
            !edit.reaction.is_nil(),
            reaction_step::place_len_valid(edit.place.len(), MAX_KEY_BYTES),
            lane.layout_generation.0,
            lane.revised_at.0,
            !firing.is_nil(),
            cursor_valid,
            lost_ok,
        )
    }

    pub fn check(&self) -> Result<()> {
        let valid = match self {
            Self::Enroll(interest) => return interest.check(),
            Self::Withdraw { id, .. } => !id.is_nil(),
            Self::Repartition { id, expected_generation, .. } =>
                reaction_step::repartition_mutation_valid(!id.is_nil(), expected_generation.0),
            Self::Advance { interest, place, event, through, lost } =>
                Self::check_advance(*interest, place, *event, *through, *lost),
            Self::Lane(edit) => Self::check_lane(edit),
        };
        if !valid {
            return Err(Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(), "Invalid reaction interest, place, or event id"));
        }
        Ok(())
    }
}

/// Check both request arms before ordering or storing any mutation.
pub fn require_admission<'a>(ops: impl IntoIterator<Item = &'a super::Mutation>, publication: bool) -> Result<()> {
    for op in ops {
        let super::Mutation::Reaction(edit) = op else { continue; };
        edit.check()?;
        if !publication && matches!(edit, ReactionMutation::Repartition { .. }) {
            return Err(Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(),
                "Repartition requires a selected Publish or PublishPages arm"));
        }
    }
    Ok(())
}

/// One source-consuming reaction edit of an arm: a keyed lane edit, or a non-keyed member advance.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SourceConsume<'a> {
    Keyed(&'a ReactionLaneMutation),
    Member { interest: Uuid, place: &'a [u8], event: Uuid, through: Version, lost: Option<LostHistory> },
}

enum OpGateClass<'a> {
    Consume(SourceConsume<'a>),
    GuardOnly,
    Effect,
}

fn classify_gated_op(op: &super::Mutation) -> OpGateClass<'_> {
    use super::Mutation;
    match op {
        Mutation::Reaction(ReactionMutation::Lane(edit)) => OpGateClass::Consume(SourceConsume::Keyed(edit)),
        Mutation::Reaction(ReactionMutation::Advance { interest, place, event, through, lost }) => {
            OpGateClass::Consume(SourceConsume::Member {
                interest: *interest, place, event: *event, through: *through, lost: *lost,
            })
        }
        Mutation::Observe(_) | Mutation::RequireUnique(_) => OpGateClass::GuardOnly,
        Mutation::Reaction(ReactionMutation::Enroll(_) | ReactionMutation::Withdraw { .. } | ReactionMutation::Repartition { .. })
        | Mutation::InstantSeries(_) | Mutation::Define(_) | Mutation::DefineGoverned { .. } | Mutation::DefineWithCoverage { .. }
        | Mutation::PrepareIndex { .. } | Mutation::ExpireIndexStage(_) | Mutation::DropTable { .. } | Mutation::Put { .. }
        | Mutation::PutBound { .. } | Mutation::Delete { .. } | Mutation::Retract { .. } | Mutation::Add(_) | Mutation::Erase(_)
        | Mutation::RowDeadline(_) | Mutation::SweepExpired(_) | Mutation::ReclaimBounds(_) | Mutation::SeedBound(_)
        | Mutation::Fence(_) | Mutation::SetGlobal { .. } | Mutation::AddOwnerCounter(_) | Mutation::SettleOwnerCounter(_)
        | Mutation::Delta(_) => OpGateClass::Effect,
    }
}

/// The source-consuming edits the firing gate must re-authorize in one arm: present exactly when the arm carries at
/// least one source-consuming edit and at least one effect-bearing mutation. Guards (`Observe`, `RequireUnique`) bear no
/// effect; every other mutation does, including a registry edit beside a consume. A bare consume is not gated.
pub fn gated_consumes(ops: &[super::Mutation]) -> Option<Vec<SourceConsume<'_>>> {
    let mut consumes = Vec::new();
    let mut effects = false;
    for op in ops {
        match classify_gated_op(op) {
            OpGateClass::Consume(consume) => consumes.push(consume),
            OpGateClass::GuardOnly => {}
            OpGateClass::Effect => effects = true,
        }
    }
    reaction_step::arm_is_gated(effects, consumes.len()).then_some(consumes)
}

#[cfg(test)]
mod gated_tests {
    use super::*;
    use crate::submit::Mutation;

    fn advance() -> Mutation {
        Mutation::Reaction(ReactionMutation::Advance {
            interest: Uuid::from_u128(1), place: b"p".to_vec(), event: Uuid::from_u128(2), through: Version(3), lost: None,
        })
    }

    fn lane() -> Mutation {
        let commit = LaneCommit::CheckFiring {
            lane: crate::changes::lanes::LaneGuard { start: 0, layout_generation: Version(1), revised_at: Version(1) },
            firing: Uuid::from_u128(4), through: WriterChangeCursor::commit(Version(2)),
        };
        Mutation::Reaction(ReactionMutation::Lane(ReactionLaneMutation { reaction: Uuid::from_u128(1), place: b"p".to_vec(), commit }))
    }

    #[test]
    fn a_loss_never_reaches_past_the_cursor_that_states_it() {
        let given_up = |through| Some(LostHistory { through: Version(through), reason: crate::changes::LossReason::Inherited });
        let member = |lost| ReactionMutation::Advance {
            interest: Uuid::from_u128(1), place: b"p".to_vec(), event: Uuid::from_u128(2), through: Version(3), lost: given_up(lost),
        };
        let keyed = |lost, through| ReactionMutation::Lane(ReactionLaneMutation {
            reaction: Uuid::from_u128(1), place: b"p".to_vec(),
            commit: LaneCommit::Advance {
                lane: crate::changes::lanes::LaneGuard { start: 0, layout_generation: Version(1), revised_at: Version(1) },
                firing: Uuid::from_u128(4), through, lost: given_up(lost),
            },
        });
        assert!(member(3).check().is_ok() && member(4).check().is_err());
        assert!(keyed(3, WriterChangeCursor::commit(Version(3))).check().is_ok());
        assert!(keyed(3, WriterChangeCursor::event(Version(3), [1; 32])).check().is_err(), "the commit is lost only as a whole");
        assert_eq!([member(2).lost(), keyed(2, WriterChangeCursor::commit(Version(3))).lost()], [given_up(2); 2]);
    }

    #[test]
    fn only_the_loss_of_an_enrollment_is_settled_without_a_place_and_exactly() {
        use crate::changes::{Lost, LostTo};

        let (principal, id) = ([4; 32], Uuid::from_u128(1));
        let table = crate::model::TableName::new("app", "seats").unwrap();
        let advance = |place: &[u8], event, through, lost: u64, reason| ReactionMutation::Advance {
            interest: id, place: place.to_vec(), event, through: Version(through), lost: Some(LostHistory { through: Version(lost), reason }),
        };
        let event = Uuid::from_u128(2);
        assert!(advance(b"", event, 9, 9, LossReason::Erased).check().is_ok());
        for refused in [advance(b"", event, 9, 9, LossReason::Inherited), advance(b"p", event, 9, 9, LossReason::Erased),
            advance(b"", event, 9, 8, LossReason::Erased),
            ReactionMutation::Advance { interest: id, place: Vec::new(), event, through: Version(9), lost: None }]
        {
            assert!(refused.check().is_err(), "{refused:?}");
        }

        let ordinary = ReactionInterest::new(id, table.clone(), Some(Selector::Places([b"p".to_vec()].into())), None).unwrap();
        let keyed = ReactionInterest::new_keyed(id, table.clone(), None, KeySelector::RowId, LaneCount::ONE).unwrap();
        for interest in [ordinary, keyed] {
            let registry = ReactionRegistry::from_enrollments([AdmittedInterest::new(principal, interest, Version(1))]).unwrap();
            let address = ReactionAddress::of_enrollment(table.table_ref(), id).unwrap();
            assert!(registry.unnamed_losses(&[TableRef::new("app", "other")].into(), Version(9)).is_empty());
            let told = |slots: &mut Slots, at| {
                let losses = registry.unnamed_losses(&[table.table_ref()].into(), Version(at));
                assert_eq!(losses, [Lost { what: LostHistory { through: Version(at), reason: LossReason::Erased }, to: LostTo::Enrollment(id) }]);
                let mut decision = ReactionDecision::new(Version(at));
                registry.tell(&losses[0], &mut decision).unwrap();
                decision.slots()[&address].apply(Version(at), slots).unwrap()
            };
            let settle = |slots: &mut Slots, event, through| {
                let ops = [Mutation::Reaction(advance(b"", event, through, through, LossReason::Erased))];
                let decision = registry.decide(Version(50), Some((principal, &ops)), |_, _| Ok(())).unwrap();
                decision.slots()[&address].apply(Version(50), slots)
            };
            let mut slots = Slots::default();
            let first = told(&mut slots, 9).expect("the loss arms one wake").event_id;
            let firing = EnrollmentFiring::new(table.table_ref(), id, first).unwrap();
            assert!(firing.pending_loss(Some(&slots)).is_err(), "still armed");
            slots.fire(REACTION_PURPOSE, first, 1).unwrap();
            assert_eq!(firing.pending_loss(Some(&slots)).unwrap().through, Version(9));
            assert_eq!(told(&mut slots, 20), None, "a later loss joins the one that is owed");
            assert_eq!(firing.pending_loss(Some(&slots)).unwrap().through, Version(20));
            let stale = EnrollmentFiring::new(table.table_ref(), id, Uuid::from_u128(77)).unwrap();
            assert!(stale.pending_loss(Some(&slots)).is_err());
            for through in [9, 21] {
                let refused = settle(&mut slots, first, through).unwrap_err();
                assert_eq!(LostHistory::of_anomaly(&refused), Some(LostHistory { through: Version(20), reason: LossReason::Erased }));
            }
            assert_eq!(settle(&mut slots, first, 20).unwrap(), None);
            assert!(slots.is_empty(), "the enrollment owes nothing more");
            assert!(firing.pending_loss(Some(&slots)).is_err());
            assert!(settle(&mut slots, first, 20).is_err(), "a loss is settled once");
        }
    }

    #[test]
    fn an_advance_that_gives_history_up_ends_the_wake_like_one_that_consumed_it() {
        let table = crate::model::TableName::new("app", "seats").unwrap();
        let interest = ReactionInterest::new(Uuid::from_u128(1), table, None, None).unwrap();
        let registry = ReactionRegistry::from_enrollments([AdmittedInterest::new([4; 32], interest, Version(1))]).unwrap();
        let ended = |lost| {
            let ops = [Mutation::Reaction(ReactionMutation::Advance {
                interest: Uuid::from_u128(1), place: b"p".to_vec(), event: Uuid::from_u128(2), through: Version(3), lost,
            })];
            let decision = registry.decide(Version(5), Some(([4; 32], &ops)), |_, _| Ok(())).unwrap();
            decision.slots().values().map(ReactionSlotEdit::consumed).collect::<Vec<_>>()
        };
        let given_up = LostHistory { through: Version(3), reason: crate::changes::LossReason::BelowFloor };
        assert_eq!(ended(None), [Some((Uuid::from_u128(2), Version(3)))]);
        assert_eq!(ended(Some(given_up)), ended(None));
    }

    #[test]
    fn only_an_arm_with_a_consume_and_an_effect_is_gated() {
        let erase = Mutation::Reaction(ReactionMutation::Withdraw { id: Uuid::from_u128(9), owed: OwedWork::GiveUp });
        assert_eq!(gated_consumes(&[advance()]), None, "a bare consume is not gated");
        assert_eq!(gated_consumes(&[lane()]), None);
        assert_eq!(gated_consumes(&[erase.clone()]), None, "an arm without a consume is not gated");
        assert_eq!(gated_consumes(&[advance(), erase.clone()]).map(|consumes| consumes.len()), Some(1),
            "a registry edit beside a consume is an effect");
        let ops = [lane(), advance(), erase];
        let consumes = gated_consumes(&ops).unwrap();
        assert!(matches!(consumes[0], SourceConsume::Keyed(_)) && matches!(consumes[1], SourceConsume::Member { .. }));
    }
}
