pub mod armings;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod ended_slot;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod removal;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod retired_erase;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod role;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod row_deadline_w33_step;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod row_deadline_w40_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod slot_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod stored;

pub use role::valid_role;
pub use slot_step::Refusal;
use row_deadline_w33_step::Keeps;
use slot_step::{Asked, InterestEnd, Origin, Restored, Shown};

use std::{collections::BTreeMap, convert::Infallible, ops::Range};

use rtdb_value::{codec::image, id::TableRef, index_key::ordered_instant, timestamp::Timestamp};
use sha2::{Digest as _, Sha256};

use serde::{Deserialize, Serialize};
use uuid::Uuid;

pub const MAX_ROW_DEADLINES: usize = 8;
/// The fired deadline page a zero request is given.
pub const DEFAULT_FIRED_PAGE_SIZE: usize = 64;
/// The largest fired deadline page a request is admitted with (`rtdb_typed_model::request_limit::admitted_limit`): one
/// page is copied out of the head and answered in one reply, so a larger request is refused, never clamped.
pub const MAX_FIRED_PAGE_SIZE: u32 = 128;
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

    fn fired(self, event_id: Uuid, witnessed_micros: i64) -> Option<FiredPending> {
        slot_step::fires(self.shown(), event_id.as_u128(), witnessed_micros)
            .then(|| FiredPending { armed: self.schedule(), fired_at_micros: witnessed_micros })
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
    Interest(InterestSlot),
}

/// The slot that a declared change interest keeps on its row. It stays while the interest is declared, so a change that the
/// interest selects always finds room for its deadline.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
enum InterestSlot {
    /// No selected change waits.
    Quiet,
    Armed(Armed),
    /// `again` says that a selected change was committed after the firing.
    Fired { fired: FiredPending, again: bool },
}

impl InterestSlot {
    fn slot(self) -> Option<Slot> {
        match self {
            Self::Quiet => None,
            Self::Armed(armed) => Some(Slot::Armed(armed)),
            Self::Fired { fired, .. } => Some(Slot::FiredPending(fired)),
        }
    }

    fn fire(self, event_id: Uuid, witnessed_micros: i64) -> Option<(Self, FiredPending)> {
        let fired = self.slot()?.fired(event_id, witnessed_micros)?;
        Some((Self::Fired { fired, again: false }, fired))
    }

    /// One selected change was committed. It arms a quiet slot, and a slot that is armed already covers it.
    fn observe(self, new_event: impl FnOnce() -> Uuid) -> (Self, Option<Armed>) {
        match self {
            Self::Quiet => {
                let armed = Armed { at_micros: 0, event_id: new_event() };
                (Self::Armed(armed), Some(armed))
            }
            Self::Armed(_) => (self, None),
            Self::Fired { fired, .. } => (Self::Fired { fired, again: true }, None),
        }
    }

    /// The end of the named event. The change that the firing did not cover arms the slot again.
    fn cancel(self, event_id: Uuid) -> Result<Self, Refusal> {
        let again = matches!(self, Self::Fired { again: true, .. });
        let current = self.slot().map(|slot| slot.shown().event);
        Ok(match slot_step::end_interest_event(current, event_id.as_u128(), again)? {
            InterestEnd::Quiet => Self::Quiet,
            InterestEnd::Again => Self::Armed(Armed { at_micros: 0, event_id: next_interest_event_id(event_id) }),
        })
    }
}

impl IndexedSlot {
    fn slot(&self) -> Option<Slot> {
        match *self {
            Self::ArmedByWrite(slot) | Self::RekeyedByRestore { slot, .. } => Some(slot),
            Self::Interest(interest) => interest.slot(),
        }
    }

    fn origin(&self) -> Origin {
        match *self {
            Self::ArmedByWrite(_) => Origin::Write,
            Self::RekeyedByRestore { arming_event_id, marker, .. } => Origin::Restore { arming: arming_event_id.as_u128(), marker },
            Self::Interest(_) => Origin::Interest,
        }
    }

    /// Whether the slot came from `armed`, which stood at the cut of a restore to `cap`.
    fn came_from(&self, armed: Armed, cap: u64) -> bool {
        self.slot().is_some_and(|slot| {
            slot_step::came_from(slot.shown(), self.origin(), armed.event_id.as_u128(), armed.at_micros, cap)
        })
    }

    /// The event under which the ordered history holds the arming. An interest arms no event of the history.
    fn arming_event_id(&self) -> Option<Uuid> {
        match *self {
            Self::ArmedByWrite(slot) => Some(slot.schedule().event_id),
            Self::RekeyedByRestore { arming_event_id, .. } => Some(arming_event_id),
            Self::Interest(_) => None,
        }
    }
}

impl Slots {
    pub fn is_empty(&self) -> bool { self.0.is_empty() }

    pub fn get(&self, role: &str) -> Option<Slot> { self.0.get(role).and_then(IndexedSlot::slot) }

    /// The purposes whose slots declared interests keep.
    pub fn interests(&self) -> impl Iterator<Item = &str> {
        self.0.iter().filter(|(_, slot)| matches!(slot, IndexedSlot::Interest(_))).map(|(role, _)| role.as_str())
    }

    pub fn keeps_interest(&self, role: &str) -> bool { matches!(self.0.get(role), Some(IndexedSlot::Interest(_))) }

    pub fn arming_events(&self) -> impl Iterator<Item = Uuid> + '_ {
        self.0.values().filter_map(IndexedSlot::arming_event_id)
    }

    /// Arming facts from the ordered history, including a slot whose effective id was rekeyed.
    fn folded_armings(&self) -> impl Iterator<Item = (&str, Armed)> {
        self.0.iter().filter_map(|(role, indexed)| {
            Some((role.as_str(), Armed { event_id: indexed.arming_event_id()?, ..indexed.slot()?.schedule() }))
        })
    }

    /// Drops each deadline whose arming `keep` refuses. The slot of an interest is no arming of the history and stays.
    pub fn retain_armings(&mut self, mut keep: impl FnMut(Uuid) -> bool) {
        self.0.retain(|_, indexed| indexed.arming_event_id().is_none_or(&mut keep));
    }

    /// The head's event for the arming recorded by history, when a restore changed that event's identity.
    pub fn rekeyed_event(&self, role: &str, armed: Armed) -> Option<Armed> {
        let indexed = self.0.get(role)?;
        if !matches!(indexed, IndexedSlot::RekeyedByRestore { .. }) || !indexed.came_from(armed, u64::MAX) { return None; }
        indexed.slot().map(Slot::schedule)
    }

    /// The restored incarnation of an arming that already existed at the restore cut.
    pub fn surviving_event(&self, role: &str, armed: Armed, cap: u64) -> Option<(Slot, Option<u64>)> {
        let indexed = self.0.get(role)?;
        if !indexed.came_from(armed, cap) { return None; }
        let marker = match *indexed { IndexedSlot::RekeyedByRestore { marker, .. } => Some(marker), _ => None };
        Some((indexed.slot()?, marker))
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
        self.0.iter().filter_map(|(role, slot)| match slot.slot()? {
            Slot::Armed(armed) => Some((role.as_str(), armed)),
            Slot::FiredPending(_) => None,
        })
    }

    pub fn pending(&self) -> impl Iterator<Item = (&str, FiredPending)> {
        self.0.iter().filter_map(|(role, slot)| match slot.slot()? {
            Slot::Armed(_) => None,
            Slot::FiredPending(fired) => Some((role.as_str(), fired)),
        })
    }

    /// Every slot with its current event, armed or fired.
    pub fn events(&self) -> impl Iterator<Item = (&str, Uuid)> {
        self.0.iter().filter_map(|(role, slot)| Some((role.as_str(), slot.slot()?.schedule().event_id)))
    }

    pub fn edit(&mut self, role: &str, edit: Edit, new_event: impl FnOnce() -> Uuid)
        -> Result<Option<Armed>, Refusal>
    {
        if let Some(IndexedSlot::Interest(interest)) = self.0.get_mut(role) {
            // A caller ends an event of the interest. Only a selected change arms one.
            let Edit::Cancel { event_id } = edit else { return Err(Refusal::InvalidRole); };
            *interest = interest.cancel(event_id)?;
            return Ok(None);
        }
        if !valid_role(role) { return Err(Refusal::InvalidRole); }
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

    /// Ends the slot `role` with its row, and returns the deadline that it held. The interest that kept the slot ends too.
    pub fn end(&mut self, role: &str) -> Option<Slot> { self.0.remove(role)?.slot() }

    /// Keeps the slot `role` for a declared interest. It is quiet until a selected change is committed. A slot that the
    /// interest keeps already stays as it is, and one that holds a deadline of the row is refused.
    pub fn declare_interest(&mut self, role: &str) -> Result<(), Refusal> {
        let held = self.0.get(role).map(|slot| matches!(slot, IndexedSlot::Interest(_)));
        let full = row_deadline_w33_step::is_full(self.0.len(), MAX_ROW_DEADLINES);
        match row_deadline_w33_step::keeps_interest(valid_role(role), held, full) {
            Keeps::New => { self.0.insert(role.to_owned(), IndexedSlot::Interest(InterestSlot::Quiet)); }
            Keeps::Already => {}
            Keeps::Refused => return Err(Refusal::InvalidRole),
            Keeps::Full => return Err(Refusal::Limit),
        }
        Ok(())
    }

    /// Gives up the slot of a withdrawn interest with the event that it holds. A deadline of the row stays.
    pub fn withdraw_interest(&mut self, role: &str) {
        if self.keeps_interest(role) { self.0.remove(role); }
    }

    /// Notes one committed change that the interest at `role` selects, and returns the deadline that it armed.
    /// `None` where the interest's pending event covers the change, or is armed again once that event ends.
    pub fn observe_interest(&mut self, role: &str, new_event: impl FnOnce() -> Uuid) -> Option<Armed> {
        let Some(IndexedSlot::Interest(interest)) = self.0.get_mut(role) else { return None; };
        let (next, armed) = interest.observe(new_event);
        *interest = next;
        armed
    }

    /// Keeps the slot of an interest that a restore or a continuing child brings back, armed under `event_id`. What its
    /// handler had consumed at the cut is not known to the new history, so it runs once more.
    pub fn rearm_interest(&mut self, role: String, event_id: Uuid) {
        self.0.insert(role, IndexedSlot::Interest(InterestSlot::Armed(Armed { at_micros: 0, event_id })));
    }

    pub fn fire(&mut self, role: &str, event_id: Uuid, witnessed_micros: i64) -> Option<FiredPending> {
        match self.0.get_mut(role)? {
            IndexedSlot::ArmedByWrite(slot) | IndexedSlot::RekeyedByRestore { slot, .. } => {
                let fired = slot.fired(event_id, witnessed_micros)?;
                *slot = Slot::FiredPending(fired);
                Some(fired)
            }
            IndexedSlot::Interest(interest) => {
                let (next, fired) = interest.fire(event_id, witnessed_micros)?;
                *interest = next;
                Some(fired)
            }
        }
    }
}

/// The event that arms an interest again once `previous` ends, where a change came after its firing. It follows from the
/// ended event alone, so a decision, its replay and a failover give the same one.
pub fn next_interest_event_id(previous: Uuid) -> Uuid {
    let digest: [u8; 32] = Sha256::new_with_prefix(b"rtdb/interest-again/v1\0").chain_update(previous.as_bytes()).finalize().into();
    let id = removal::fallback_id_nonzero(row_deadline_w40_step::leading_id(&digest), *previous.as_bytes());
    uuid::Builder::from_custom_bytes(id).into_uuid()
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
    /// The declared change interests, by the address of their deadline.
    Interest = 5,
    // 6 to 8 and 10 to 15 are reserved.
    /// The slot root that a decision on interests found, by the version of the decision.
    InterestCut = 9,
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
    fn a_declared_interest_coalesces_changes_and_rearms_only_for_one_after_its_firing() {
        let first = Uuid::from_u128(1);
        let mut slots = Slots::default();
        assert_eq!(slots.observe_interest("changed", || unreachable!()), None);
        slots.declare_interest("changed").unwrap();
        assert_eq!(slots.get("changed"), None);
        assert!(!slots.is_empty());
        let armed = slots.observe_interest("changed", || first).unwrap();
        assert_eq!(armed, Armed { at_micros: 0, event_id: first });
        assert_eq!(slots.observe_interest("changed", || unreachable!()), None);
        let fired = slots.fire("changed", first, 20).unwrap();
        assert_eq!(slots.pending().collect::<Vec<_>>(), vec![("changed", fired)]);

        let mut covered = slots.clone();
        assert_eq!(covered.edit("changed", Edit::Cancel { event_id: first }, || unreachable!()), Ok(None));
        assert_eq!((covered.get("changed"), covered.keeps_interest("changed")), (None, true));

        assert_eq!(slots.observe_interest("changed", || unreachable!()), None);
        assert_eq!(slots.edit("changed", Edit::Cancel { event_id: Uuid::from_u128(9) }, || unreachable!()), Err(Refusal::StaleEvent));
        assert_eq!(slots.edit("changed", Edit::Cancel { event_id: first }, || unreachable!()), Ok(None));
        let next = next_interest_event_id(first);
        assert_ne!(next, first);
        assert_eq!(slots.get("changed"), Some(Slot::Armed(Armed { at_micros: 0, event_id: next })));
        assert_eq!(slots.arming_events().count(), 0);
    }

    #[test]
    fn an_interest_and_a_deadline_of_the_row_never_share_a_purpose() {
        let event_id = Uuid::from_u128(1);
        let mut slots = Slots::default();
        slots.declare_interest("changed").unwrap();
        slots.declare_interest("changed").unwrap();
        assert_eq!(slots.edit("changed", Edit::Set { at_micros: 30 }, || event_id), Err(Refusal::InvalidRole));
        slots.edit("expire", Edit::Set { at_micros: 30 }, || event_id).unwrap();
        assert_eq!(slots.declare_interest("expire"), Err(Refusal::InvalidRole));
        slots.withdraw_interest("expire");
        slots.withdraw_interest("changed");
        assert_eq!(slots.events().collect::<Vec<_>>(), vec![("expire", event_id)]);
    }

    #[test]
    fn a_declared_interest_reserves_its_place_in_the_row_cap() {
        let mut slots = Slots::default();
        for n in 0..MAX_ROW_DEADLINES { slots.declare_interest(&n.to_string()).unwrap(); }
        assert_eq!(slots.declare_interest("new"), Err(Refusal::Limit));
        assert_eq!(slots.edit("new", Edit::Set { at_micros: 1 }, || Uuid::from_u128(1)), Err(Refusal::Limit));
        assert!(slots.observe_interest("0", || Uuid::from_u128(2)).is_some());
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

/// The pair of roots published by a row-deadline index at a committed head.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RowDeadlineRoots {
    pub slots: Option<[u8; 32]>,
    pub fired: Option<[u8; 32]>,
}
