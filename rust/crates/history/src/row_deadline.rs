pub mod armings;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod ended_slot;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod removal;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod restored_wake;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod role;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod row_deadline_w33_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod slot_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod stored;

pub use role::valid_role;
pub use slot_step::Refusal;
use slot_step::{Asked, AtCut, Origin, Restored, Shown};

use std::{collections::{BTreeMap, btree_map::Entry}, convert::Infallible, ops::Range};

use rtdb_value::{codec::image, id::TableRef, index_key::ordered_instant, timestamp::Timestamp};
use sha2::{Digest as _, Sha256};

use serde::{Deserialize, Serialize};
use uuid::Uuid;

pub const MAX_ROW_DEADLINES: usize = 8;
/// The fired deadline page a zero request is given.
pub const DEFAULT_FIRED_PAGE_SIZE: usize = 64;
/// The largest fired deadline page a request is admitted with (`rtdb_typed::request_limit::admitted_limit`): one
/// page is copied out of the head and answered in one reply, so a larger request is refused, never clamped.
pub const MAX_FIRED_PAGE_SIZE: u32 = 128;
/// The purpose reserved for the deadline of a wakeup lane. [`Slots::edit`] refuses it, so it differs from the purpose of every
/// deadline that a caller names, `rtdb_typed::wakeup::PURPOSE` among them.
pub const WAKEUP_PURPOSE: &str = "wakeup-lane";

pub use removal::valid_time;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Armed {
    pub at_micros: i64,
    pub event_id: Uuid,
}

impl Armed {
    /// One edit identity travels from the receipt through firing and cancellation.
    /// No adapter derives a second identity from the event or the current head.
    pub fn edit_generation(&self) -> [u8; 16] { *self.event_id.as_bytes() }
}

#[test]
fn edit_identity_is_the_armed_event() {
    let armed = Armed { at_micros: 42, event_id: Uuid::from_bytes([7; 16]) };
    assert_eq!(armed.edit_generation(), [7; 16]);
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct FiredPending {
    pub armed: Armed,
    pub fired_at_micros: i64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum Slot {
    Armed(Armed),
    FiredPending(FiredPending),
}

impl Slot {
    /// Matches the exact event of a fired-pending slot.
    pub fn is_pending_event(self, event_id: Uuid) -> bool {
        matches!(self, Self::FiredPending(fired) if fired.armed.event_id == event_id)
    }

    pub fn schedule(self) -> Armed {
        match self {
            Self::Armed(armed) | Self::FiredPending(FiredPending { armed, .. }) => armed,
        }
    }

    fn shown(self) -> Shown {
        let Armed { at_micros, event_id } = self.schedule();
        let fired = match self { Self::Armed(_) => None, Self::FiredPending(fired) => Some(fired.fired_at_micros) };
        Shown { event: event_id.as_u128(), at: at_micros, fired }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum Edit<Offset = Infallible> {
    Set { at_micros: i64 },
    Move { event_id: Uuid, at_micros: i64 },
    Cancel { event_id: Uuid },
    SetAtCommit { plus_micros: Offset },
    MoveAtCommit { event_id: Uuid, plus_micros: Offset },
    SetMinimum { at_micros: i64, plus_micros: Offset },
}

pub enum CommitTimeTerms {
    Offset(i64),
    Minimum { at_micros: i64, plus_micros: i64 },
}

impl Edit<i64> {
    /// Turns a submitted edit into an absolute slot edit using the supplied schedule.
    pub fn resolve_relative(self, instant: impl FnOnce(CommitTimeTerms) -> Option<i64>) -> Option<Edit> {
        Some(match self {
            Self::Set { at_micros } => Edit::Set { at_micros },
            Self::Move { event_id, at_micros } => Edit::Move { event_id, at_micros },
            Self::Cancel { event_id } => Edit::Cancel { event_id },
            Self::SetAtCommit { plus_micros } => Edit::Set { at_micros: instant(CommitTimeTerms::Offset(plus_micros))? },
            Self::MoveAtCommit { event_id, plus_micros } =>
                Edit::Move { event_id, at_micros: instant(CommitTimeTerms::Offset(plus_micros))? },
            Self::SetMinimum { at_micros, plus_micros } =>
                Edit::Set { at_micros: instant(CommitTimeTerms::Minimum { at_micros, plus_micros })? },
        })
    }
}

impl Edit {
    fn asked(self) -> Asked {
        match self {
            Self::Set { at_micros } => Asked::Set { at: at_micros },
            Self::Move { event_id, at_micros } => Asked::Move { event: event_id.as_u128(), at: at_micros },
            Self::Cancel { event_id } => Asked::Cancel { event: event_id.as_u128() },
            Self::SetAtCommit { plus_micros } | Self::MoveAtCommit { plus_micros, .. }
                | Self::SetMinimum { plus_micros, .. } => match plus_micros {},
        }
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct Slots(BTreeMap<String, IndexedSlot>);

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
enum IndexedSlot {
    ArmedByWrite(Slot),
    RekeyedByRestore { slot: Slot, arming_event_id: Uuid, marker: u64 },
    Wakeup { slot: Slot, observed_through: u64 },
}

impl IndexedSlot {
    fn slot(&self) -> Slot {
        match *self {
            Self::ArmedByWrite(slot) | Self::RekeyedByRestore { slot, .. } | Self::Wakeup { slot, .. } => slot,
        }
    }

    fn slot_mut(&mut self) -> &mut Slot {
        match self {
            Self::ArmedByWrite(slot) | Self::RekeyedByRestore { slot, .. } | Self::Wakeup { slot, .. } => slot,
        }
    }

    fn origin(&self) -> Origin {
        match *self {
            Self::ArmedByWrite(_) => Origin::Write,
            Self::RekeyedByRestore { arming_event_id, marker, .. } => Origin::Restore { arming: arming_event_id.as_u128(), marker },
            Self::Wakeup { .. } => Origin::Wakeup,
        }
    }

    /// Whether the slot came from `armed`, which stood at the cut of a restore to `cap`.
    fn came_from(&self, armed: Armed, cap: u64) -> bool {
        slot_step::came_from(self.slot().shown(), self.origin(), armed.event_id.as_u128(), armed.at_micros, cap)
    }

    fn arming_event_id(&self) -> Uuid {
        match *self {
            Self::ArmedByWrite(slot) | Self::Wakeup { slot, .. } => slot.schedule().event_id,
            Self::RekeyedByRestore { arming_event_id, .. } => arming_event_id,
        }
    }
}

impl Slots {
    pub fn is_empty(&self) -> bool { self.0.is_empty() }

    pub fn get(&self, role: &str) -> Option<Slot> { self.0.get(role).map(IndexedSlot::slot) }

    /// The newest change an outstanding interest wake covers.
    pub fn wake_observed_through(&self) -> Option<u64> {
        match self.0.get(WAKEUP_PURPOSE)? {
            IndexedSlot::Wakeup { observed_through, .. } => Some(*observed_through),
            IndexedSlot::ArmedByWrite(_) | IndexedSlot::RekeyedByRestore { .. } => None,
        }
    }

    pub fn arming_events(&self) -> impl Iterator<Item = Uuid> + '_ {
        self.0.values().map(IndexedSlot::arming_event_id)
    }

    /// Arming facts from the ordered history, including a slot whose effective id was rekeyed.
    fn folded_armings(&self) -> impl Iterator<Item = (&str, Armed)> {
        self.0.iter().map(|(role, indexed)| {
            (role.as_str(), Armed { event_id: indexed.arming_event_id(), ..indexed.slot().schedule() })
        })
    }

    pub fn retain_armings(&mut self, mut keep: impl FnMut(Uuid) -> bool) {
        self.0.retain(|_, indexed| keep(indexed.arming_event_id()));
    }

    /// The head's event for the arming recorded by history, when a restore changed that event's identity.
    pub fn rekeyed_event(&self, role: &str, armed: Armed) -> Option<Armed> {
        let indexed = self.0.get(role)?;
        (matches!(indexed, IndexedSlot::RekeyedByRestore { .. }) && indexed.came_from(armed, u64::MAX)).then(|| indexed.slot().schedule())
    }

    /// The restored incarnation of an arming that already existed at the restore cut.
    pub fn surviving_event(&self, role: &str, armed: Armed, cap: u64) -> Option<(Slot, Option<u64>)> {
        let indexed = self.0.get(role)?;
        if !indexed.came_from(armed, cap) { return None; }
        let marker = match *indexed { IndexedSlot::RekeyedByRestore { marker, .. } => Some(marker), _ => None };
        Some((indexed.slot(), marker))
    }

    pub fn insert_restored(&mut self, role: String, armed: Armed, slot: Slot, marker: u64) {
        let entry = if slot.schedule().event_id == armed.event_id {
            IndexedSlot::ArmedByWrite(slot)
        } else {
            IndexedSlot::RekeyedByRestore { slot, arming_event_id: armed.event_id, marker }
        };
        self.0.insert(role, entry);
    }

    pub fn armed(&self) -> impl Iterator<Item = (&str, Armed)> {
        self.0.iter().filter_map(|(role, slot)| match slot.slot() {
            Slot::Armed(armed) => Some((role.as_str(), armed)),
            Slot::FiredPending(_) => None,
        })
    }

    pub fn pending(&self) -> impl Iterator<Item = (&str, FiredPending)> {
        self.0.iter().filter_map(|(role, slot)| match slot.slot() {
            Slot::Armed(_) => None,
            Slot::FiredPending(fired) => Some((role.as_str(), fired)),
        })
    }

    /// Every slot with its current event, armed or fired.
    pub fn events(&self) -> impl Iterator<Item = (&str, Uuid)> {
        self.0.iter().map(|(role, slot)| (role.as_str(), slot.slot().schedule().event_id))
    }

    pub fn edit(&mut self, role: &str, edit: Edit, new_event: impl FnOnce() -> Uuid)
        -> Result<Option<Armed>, Refusal>
    {
        let wakeup = matches!(self.0.get(role), Some(IndexedSlot::Wakeup { .. }));
        if !row_deadline_w33_step::is_editable(valid_role(role), wakeup) { return Err(Refusal::InvalidRole); }
        let current = self.get(role).map(|slot| slot.shown().event);
        let full = row_deadline_w33_step::is_full(self.0.len(), MAX_ROW_DEADLINES);
        let Some(at_micros) = slot_step::judge_edit(current, edit.asked(), full)? else {
            self.0.remove(role);
            return Ok(None);
        };
        let armed = Armed { at_micros, event_id: new_event() };
        if !slot_step::is_new_event(armed.event_id.as_u128(), current) { return Err(Refusal::StaleEvent); }
        self.0.insert(role.to_owned(), IndexedSlot::ArmedByWrite(Slot::Armed(armed)));
        Ok(Some(armed))
    }

    /// Ends the slot `role` of an application, armed or fired, and returns it. A wakeup's slot is no deadline of a row.
    pub fn end(&mut self, role: &str) -> Option<Slot> {
        if matches!(self.0.get(role), Some(IndexedSlot::Wakeup { .. })) { return None; }
        self.0.remove(role).map(|slot| slot.slot())
    }

    /// Rebuilds the archived wakeup generation at a restore cap using the same R63 event identity rules.
    /// A current firing of that generation is usable only if the cap contains its firing.
    pub fn rewind_wakeup(&self, current: Option<&Self>, cap: Timestamp, marker: u64, position: u64) -> Self {
        let Some(IndexedSlot::Wakeup { slot, observed_through }) = self.0.get(WAKEUP_PURPOSE).copied() else {
            return Self::default();
        };
        let armed = slot.schedule();
        let now = current.and_then(|slots| slots.get(WAKEUP_PURPOSE));
        let at_cap = match (slot_step::at_cut(slot.shown(), now.map(Slot::shown), cap.0), now) {
            (AtCut::Held, _) => slot,
            (AtCut::Current, Some(now)) => now,
            (AtCut::Again | AtCut::Current, _) => Slot::Armed(Armed {
                event_id: restored_deadline_event_id(armed.event_id, marker, position),
                ..armed
            }),
        };
        Self(BTreeMap::from([(WAKEUP_PURPOSE.to_owned(), IndexedSlot::Wakeup { slot: at_cap, observed_through })]))
    }

    /// A fork owns its inherited wake under a generation scoped to the child birth.
    pub fn fork_wakeup(&self, birth: [u8; 32]) -> Self {
        let Some(IndexedSlot::Wakeup { slot, observed_through }) = self.0.get(WAKEUP_PURPOSE).copied() else {
            return Self::default();
        };
        let armed = slot.schedule();
        let digest: [u8; 32] = Sha256::new_with_prefix(b"rtdb/forked-wakeup/v1\0")
            .chain_update(birth).chain_update(armed.event_id.as_bytes()).finalize().into();
        let mut bytes = [0; 16];
        bytes.copy_from_slice(&digest[..16]);
        let event_id = uuid::Builder::from_custom_bytes(bytes).into_uuid();
        let slot = Slot::Armed(Armed { event_id, ..armed });
        Self(BTreeMap::from([(WAKEUP_PURPOSE.to_owned(), IndexedSlot::Wakeup { slot, observed_through })]))
    }

    /// Apply one matching commit at the wakeup's custody address. Once a wake is owed, only its
    /// observed position changes, including while its original firing is pending.
    pub fn observe_wakeup(
        &mut self, changed_at: u64, new_event: impl FnOnce() -> Uuid,
    ) -> Result<Option<Armed>, Refusal> {
        let full = self.0.len() >= MAX_ROW_DEADLINES;
        match self.0.entry(WAKEUP_PURPOSE.to_owned()) {
            Entry::Occupied(mut entry) => {
                let IndexedSlot::Wakeup { observed_through, .. } = entry.get_mut() else {
                    return Err(Refusal::InvalidRole);
                };
                *observed_through = (*observed_through).max(changed_at);
                Ok(None)
            }
            Entry::Vacant(_) if full => Err(Refusal::Limit),
            Entry::Vacant(entry) => {
                let (slot, armed) = Self::immediate_wakeup(changed_at, Uuid::nil(), new_event())?;
                entry.insert(slot);
                Ok(Some(armed))
            }
        }
    }

    /// Consume the exact firing whose handler advances the cursor. An uncovered change produces a
    /// fresh arming in this same transition, eligible to fire as soon as the cursor commit lands.
    pub fn consume_wakeup(
        &mut self, event_id: Uuid, consumed_through: u64, new_event: impl FnOnce() -> Uuid,
    ) -> Result<Option<Armed>, Refusal> {
        let Entry::Occupied(mut entry) = self.0.entry(WAKEUP_PURPOSE.to_owned()) else {
            return Err(Refusal::StaleEvent);
        };
        let IndexedSlot::Wakeup { slot, observed_through } = *entry.get() else { return Err(Refusal::StaleEvent) };
        if !slot_step::wakes_again(slot.shown(), event_id.as_u128(), consumed_through, observed_through)? {
            entry.remove();
            return Ok(None);
        }
        let (slot, armed) = Self::immediate_wakeup(observed_through, event_id, new_event())?;
        entry.insert(slot);
        Ok(Some(armed))
    }

    fn immediate_wakeup(observed_through: u64, previous: Uuid, event_id: Uuid) -> Result<(IndexedSlot, Armed), Refusal> {
        if !slot_step::is_new_event(event_id.as_u128(), Some(previous.as_u128())) { return Err(Refusal::StaleEvent); }
        let armed = Armed { at_micros: 0, event_id };
        Ok((IndexedSlot::Wakeup { slot: Slot::Armed(armed), observed_through }, armed))
    }

    pub fn fire(&mut self, role: &str, event_id: Uuid, witnessed_micros: i64) -> Option<FiredPending> {
        let slot = self.0.get_mut(role)?.slot_mut();
        if !slot_step::fires(slot.shown(), event_id.as_u128(), witnessed_micros) { return None; }
        let armed = slot.schedule();
        let fired = FiredPending { armed, fired_at_micros: witnessed_micros };
        *slot = Slot::FiredPending(fired);
        Some(fired)
    }
}

/// Deterministic replacement event identity derived from an in-place restore marker `(restore_at, cap_position)`.
/// Used when a row deadline that fired above the restore cap comes back armed after the restore (rtdb-8c).
pub fn restored_deadline_event_id(previous: Uuid, restore_at: u64, cap_position: u64) -> Uuid {
    let mut digest = Sha256::new();
    digest.update(b"rtdb.adapter.v1/row-deadline-restored\0");
    digest.update(image(&stored::RestoredArming { previous: previous.into_bytes(), restore_at, cap_position }));
    let bytes: [u8; 32] = digest.finalize().into();
    let mut id = [0; 16];
    id.copy_from_slice(&bytes[..16]);
    let id = removal::fallback_id_nonzero(id, *previous.as_bytes());
    uuid::Builder::from_custom_bytes(id).into_uuid()
}

/// The event a child that continues its parent gives an arming it inherits. The parent's own event may have fired before
/// the parent was lost, so no consumer may take the child's firing for a repeat of it.
pub fn continued_deadline_event_id(previous: Uuid, child: Uuid, birth: [u8; 32]) -> Uuid {
    let digest: [u8; 32] = Sha256::new_with_prefix(b"rtdb/continued-deadline/v1\0")
        .chain_update(child.as_bytes()).chain_update(birth).chain_update(previous.as_bytes()).finalize().into();
    let mut bytes = [0; 16];
    bytes.copy_from_slice(&digest[..16]);
    uuid::Builder::from_custom_bytes(bytes).into_uuid()
}

/// The slots of a child that continues its parent, from the armings live at the inherited cut, born at version `born`.
///
/// Each is armed, whatever its slot in the parent came to: a deadline the parent had fired and nobody had handled at the
/// cut is past due, so it fires again and reaches the child's due feed. One handled, moved, cancelled or removed with its
/// row at the cut is in no arming, and one handled only above the cut is owed again with the row it was handled on.
/// The slot keeps the arming event, by which the ordered history and a later restore of the child still find it.
pub fn continued_slots(folded: armings::Armings, child: Uuid, birth: [u8; 32], born: u64) -> BTreeMap<RowAddress, Slots> {
    folded.into_iter().filter(|(_, roles)| !roles.is_empty()).map(|(row, roles)| {
        let mut slots = Slots::default();
        for (role, armed) in roles {
            let event_id = continued_deadline_event_id(armed.event_id, child, birth);
            slots.insert_restored(role, armed, Slot::Armed(Armed { event_id, ..armed }), born);
        }
        (row, slots)
    }).collect()
}

/// Reconciles the folded row-deadline slots at `cap` against the pre-restore slot index.
///
/// Restore rules (rtdb-8c):
/// - (a) A deadline armed above the cap is absent from `folded` and is dropped.
/// - (b) A deadline disarmed or moved above the cap returns as it was at the cap.
/// - (c) A deadline that fired above the cap (`fired_at_micros > cap`, or an elapsed deadline that may have fired
///   before being disarmed or moved above the cap) comes back armed with a new event id derived from the restore
///   marker `(restore_at, cap_position)`, and its stale `FiredPending` is dropped.
/// - (d) A deadline that fired at or before the cap (`fired_at_micros <= cap`) keeps its `FiredPending`; no stale
///   `FiredPending` from above the cap survives.
pub fn reconcile_restored_slots(
    folded: armings::Armings,
    pre_restore: &BTreeMap<RowAddress, Slots>,
    cap: Timestamp,
    restore_at: u64,
    cap_position: u64,
    witnessed_upper: Timestamp,
) -> BTreeMap<RowAddress, Slots> {
    let restore = Restore { cap, restore_at, cap_position, witnessed_upper };
    folded.into_iter().map(|(row, roles)| {
        let slots = restore.slots_after(roles, pre_restore.get(&row));
        (row, slots)
    }).filter(|(_, slots)| !slots.is_empty()).collect()
}

/// The cut and the marker of one restore, for [`reconcile_restored_slots`].
#[derive(Clone, Copy)]
struct Restore {
    cap: Timestamp,
    restore_at: u64,
    cap_position: u64,
    witnessed_upper: Timestamp,
}

impl Restore {
    fn slots_after(self, roles: BTreeMap<String, Armed>, pre: Option<&Slots>) -> Slots {
        let mut next = Slots::default();
        for (role, folded_armed) in roles {
            let (slot, own) = self.slot_after(&role, folded_armed, pre);
            next.insert_restored(role, folded_armed, slot, row_deadline_w33_step::kept_marker(own, self.restore_at));
        }
        next
    }

    /// The slot that the arming of `role` at the cut comes back as, and the marker that it carries already.
    fn slot_after(self, role: &str, folded_armed: Armed, pre: Option<&Slots>) -> (Slot, Option<u64>) {
        let surviving = pre.and_then(|slots| slots.surviving_event(role, folded_armed, self.cap_position));
        let fired = pre.and_then(|slots| slots.get(role)).is_some_and(|slot| matches!(slot, Slot::FiredPending(_)));
        let step = slot_step::restored(
            surviving.map(|(slot, _)| slot.shown()), folded_armed.at_micros, fired, self.cap.0, self.witnessed_upper.0,
        );
        match (step, surviving) {
            (Restored::Survives, Some(standing)) => standing,
            (Restored::AsArmed, _) => (Slot::Armed(folded_armed), None),
            (Restored::Again | Restored::Survives, _) => {
                let event_id = restored_deadline_event_id(folded_armed.event_id, self.restore_at, self.cap_position);
                (Slot::Armed(Armed { at_micros: folded_armed.at_micros, event_id }), Some(self.restore_at))
            }
        }
    }
}

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
pub struct RowAddress {
    pub table: TableRef,
    pub row_key: Vec<u8>,
}

/// The largest row key an explicit row-deadline edit can name.
pub const MAX_ROW_DEADLINE_KEY_BYTES: usize = 4096;

/// When and under which event a slot fired: the last component of its [`FiredKey`].
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
struct FiredPosition {
    fired_at_micros: i64,
    event_id: Uuid,
}

impl FiredPosition {
    fn key(self) -> [u8; 24] {
        let mut key = [0; 24];
        key[..8].copy_from_slice(&ordered_instant(self.fired_at_micros));
        key[8..].copy_from_slice(self.event_id.as_bytes());
        key
    }
}

/// Persisted leading bytes for the deadline slot tree.
/// The fired tree uses only the row namespace.
#[repr(u8)]
#[derive(Clone, Copy)]
pub enum KeyNamespace {
    Row = 1,
    AutomaticByTime = 2,
    AutomaticByRow = 3,
    AutomaticCoverage = 4,
    EnrollmentById = 5,
    EnrollmentByTable = 6,
    OwnerStock = 7,
    DatabaseStock = 8,
    WakeupCut = 9,
    // 10 was assigned to a row restore marker. It and 12 are reserved.
    WakeupLaneProgress = 11,
    WakeupLaneOrigin = 13,
    WakeupDebt = 14,
    /// A non-keyed wakeup's consumed position at one member place.
    WakeupMemberProgress = 15,
    /// What a forked database took of its parent's deadlines at birth.
    Birth = 16,
    /// The row and role of each slot, under the name that its timer carries outside the index.
    NamedSlot = 17,
    MaskedArming = 255,
}

impl KeyNamespace {
    pub fn byte(self) -> u8 { self as u8 }

    pub fn key(self) -> Vec<u8> { vec![self.byte()] }

    #[allow(clippy::indexing_slicing, reason = "Every key starts with the byte of its namespace, as `table_prefix` writes it.")]
    pub fn retag(self, mut row_key: Vec<u8>) -> Vec<u8> {
        row_key[0] = self.byte();
        row_key
    }

    /// The exclusive end of a namespace with a following tag.
    pub fn end(self) -> Vec<u8> {
        removal::next_namespace_byte(self.byte()).map_or_else(Vec::new, |next| vec![next])
    }
}

/// A fired slot's place in the fired index: its row's table (schema, then name), its row key, then when and under
/// which event it fired, in an encoding whose byte order is that order. One table's key range is one contiguous
/// range of fired keys ([`RowRange`]), so a reader of some rows' pending dues reads only their part of the index.
///
/// Each component but the last is escaped (`0x00` becomes `0x00 0xFF`) and ends with `0x00 0x00`, so no component's
/// encoding is a prefix of a greater one's.
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct FiredKey(Vec<u8>);

impl FiredKey {
    pub fn new(row: &RowAddress, fired_at_micros: i64, event_id: Uuid) -> Self {
        let position = FiredPosition { fired_at_micros, event_id };
        let mut key = row_prefix(row);
        key.extend_from_slice(&position.key());
        Self(key)
    }

    /// The key a continuation carries back: only ever compared with the keys of the index it was read from.
    pub fn from_bytes(bytes: Vec<u8>) -> Self { Self(bytes) }

    pub fn as_bytes(&self) -> &[u8] { &self.0 }

    pub fn into_bytes(self) -> Vec<u8> { self.0 }
}

pub fn table_prefix(table: &TableRef) -> Vec<u8> {
    let mut key = KeyNamespace::Row.key();
    for part in [table.schema.as_bytes(), table.table.as_bytes()] {
        removal::escape_into(&mut key, part);
        key.extend_from_slice(&[0, 0]);
    }
    key
}

/// A row's place in every deadline index: its table's prefix, then its escaped row key and a terminator. One table's
/// rows are one contiguous range of these keys, and no row's prefix is a prefix of another row's.
pub fn row_prefix(row: &RowAddress) -> Vec<u8> {
    let mut key = table_prefix(&row.table);
    removal::escape_into(&mut key, &row.row_key);
    key.extend_from_slice(&[0, 0]);
    key
}

/// The rows a reader of pending dues asks for: one table's row keys in `[start, end)`, or, with no table, those keys
/// of every table.
#[derive(Clone, Copy, Debug)]
pub struct RowRange<'a> {
    pub table: Option<&'a TableRef>,
    pub start: &'a [u8],
    pub end: Option<&'a [u8]>,
}

impl RowRange<'_> {
    pub fn contains(&self, row: &RowAddress) -> bool {
        removal::slot_key_in_range(
            !self.table.is_some_and(|table| *table != row.table),
            row.row_key.as_slice() >= self.start,
            !self.end.is_some_and(|end| row.row_key.as_slice() >= end),
        )
    }

    /// The fired keys this range's rows can hold. Named a table, exactly that table's `[start, end)`; with no table,
    /// every fired key, as its rows span every table.
    pub fn fired_keys(&self) -> Range<Vec<u8>> {
        let Some(table) = self.table else { return KeyNamespace::Row.key()..KeyNamespace::Row.end() };
        let prefix = table_prefix(table);
        let mut start = prefix.clone();
        removal::escape_into(&mut start, self.start);
        let end = match self.end {
            Some(end) => {
                let mut bound = prefix;
                removal::escape_into(&mut bound, end);
                bound
            }
            // Past every key of the table: its prefix ends `0x00 0x00`, and no key of it reaches `.. 0x00 0x01`.
            None => {
                let mut bound = prefix;
                bound.pop();
                bound.push(1);
                bound
            }
        };
        start..end
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct FiredRow {
    pub row: RowAddress,
    pub role: String,
    pub slot: FiredPending,
}

impl FiredRow {
    pub fn key(&self) -> FiredKey {
        FiredKey::new(&self.row, self.slot.fired_at_micros, self.slot.armed.event_id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_wakeup_slot_coalesces_later_changes_and_rearms_only_for_uncovered_work() {
        let first = Uuid::from_u128(1);
        let next = Uuid::from_u128(2);
        let mut slots = Slots::default();
        let armed = slots.observe_wakeup(10, || first).unwrap().unwrap();
        assert_eq!(slots.consume_wakeup(first, 10, || unreachable!()), Err(Refusal::StaleEvent));
        assert_eq!(slots.observe_wakeup(12, || unreachable!()), Ok(None));
        let fired = slots.fire(WAKEUP_PURPOSE, first, 20).unwrap();
        assert_eq!(fired.armed, armed);
        assert_eq!(slots.observe_wakeup(15, || unreachable!()), Ok(None));
        assert_eq!(slots.observe_wakeup(11, || unreachable!()), Ok(None));
        assert_eq!(slots.pending().collect::<Vec<_>>(), vec![(WAKEUP_PURPOSE, fired)]);
        assert_eq!(slots.consume_wakeup(first, 12, || first), Err(Refusal::StaleEvent));

        assert_eq!(slots.consume_wakeup(first, 12, || next), Ok(Some(Armed { at_micros: 0, event_id: next })));
        assert!(slots.fire(WAKEUP_PURPOSE, next, 20).is_some());
        assert_eq!(slots.consume_wakeup(first, 15, || unreachable!()), Err(Refusal::StaleEvent));
        assert_eq!(slots.consume_wakeup(next, 15, || unreachable!()), Ok(None));
        assert!(slots.is_empty());
    }

    #[test]
    fn an_ordinary_deadline_edit_cannot_replace_or_consume_a_wakeup() {
        let event_id = Uuid::from_u128(1);
        let mut slots = Slots::default();
        slots.observe_wakeup(10, || event_id).unwrap();
        assert_eq!(slots.edit(WAKEUP_PURPOSE, Edit::Cancel { event_id }, || unreachable!()), Err(Refusal::InvalidRole));
        assert!(slots.fire(WAKEUP_PURPOSE, event_id, 20).is_some());
        assert_eq!(slots.edit(WAKEUP_PURPOSE, Edit::Set { at_micros: 30 }, || Uuid::from_u128(2)), Err(Refusal::InvalidRole));
    }

    #[test]
    fn fired_keys_preserve_the_persisted_encoding() {
        let row = RowAddress {
            table: TableRef::new("s", "t"),
            row_key: b"a\0b".to_vec(),
        };
        let event_id = Uuid::from_bytes([0x42; 16]);
        let mut expected = b"\x01s\0\0t\0\0a\0\xffb\0\0\x80\0\0\0\0\0\0\x07".to_vec();
        expected.extend_from_slice(&[0x42; 16]);
        assert_eq!(FiredKey::new(&row, 7, event_id).as_bytes(), expected.as_slice());
    }

    #[test]
    fn a_fired_slot_stays_pending_until_a_matching_acknowledgement_or_rearm() {
        let first = Uuid::from_u128(1);
        let second = Uuid::from_u128(2);
        let mut slots = Slots::default();
        slots.edit("expire", Edit::Set { at_micros: 5_000 }, || first).unwrap();
        assert_eq!(slots.fire("expire", first, 4_999), None);
        let fired = slots.fire("expire", first, 5_001).unwrap();
        assert_eq!(slots.fire("expire", first, 5_002), None);
        assert_eq!(slots.pending().collect::<Vec<_>>(), vec![("expire", fired)]);
        assert_eq!(slots.edit("expire", Edit::Cancel { event_id: second }, || second), Err(Refusal::StaleEvent));
        slots.edit("expire", Edit::Move { event_id: first, at_micros: 10_000 }, || second).unwrap();
        assert_eq!(slots.pending().count(), 0);
        assert_eq!(slots.fire("expire", first, 10_000), None);
        slots.fire("expire", second, 11_000).unwrap();
        slots.edit("expire", Edit::Cancel { event_id: second }, || unreachable!()).unwrap();
        assert!(slots.is_empty());
    }

    #[test]
    fn the_row_cap_counts_armed_and_pending_slots() {
        let mut slots = Slots::default();
        for n in 1..=MAX_ROW_DEADLINES {
            let event_id = Uuid::from_u128(n as u128);
            let role = n.to_string();
            slots.edit(&role, Edit::Set { at_micros: 1_000 }, || event_id).unwrap();
            slots.fire(&role, event_id, 2_000).unwrap();
        }
        let fresh = || Uuid::from_u128(MAX_ROW_DEADLINES as u128 + 1);
        assert_eq!(slots.edit("new", Edit::Set { at_micros: 3_000 }, fresh), Err(Refusal::Limit));
        slots.edit("1", Edit::Set { at_micros: 3_000 }, fresh).unwrap();
        assert_eq!(slots.pending().count(), MAX_ROW_DEADLINES - 1);
    }
}
