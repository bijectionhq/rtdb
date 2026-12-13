use std::{collections::{BTreeMap, btree_map::Entry}, convert::Infallible, ops::Range};

use rtdb_value::{id::TableRef, timestamp::Timestamp};
use sha2::{Digest as _, Sha256};

use serde::{Deserialize, Serialize};
use uuid::Uuid;

pub fn valid_role(role: &str) -> bool {
    (1..=64).contains(&role.len())
        && role.bytes().all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
}

pub const MAX_ROW_DEADLINES: usize = 8;
pub const DEFAULT_FIRED_PAGE_SIZE: usize = 64;
pub const MAX_FIRED_PAGE_SIZE: u32 = 128;
pub const REACTION_PURPOSE: &str = "reaction";

pub fn valid_time(at_micros: i64) -> bool { at_micros >= 0 }

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Armed {
    pub at_micros: i64,
    pub event_id: Uuid,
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

/// What [`Slots::cover_reaction`] did to a sibling custody slot of an advanced logical cursor.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Covered {
    /// No slot, or an armed one with work above the cursor.
    Unchanged,
    /// The slot was covered and ended: its armed timer or its fired entry ends.
    Ended(Slot),
    /// The fired slot had uncovered work: `ended` ends and `armed` is armed at once.
    Rearmed { ended: Slot, armed: Armed },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Refusal {
    InvalidRole,
    InvalidTime,
    Limit,
    StaleEvent,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct Slots(BTreeMap<String, IndexedSlot>);

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
enum IndexedSlot {
    ArmedByWrite(Slot),
    RekeyedByRestore { slot: Slot, arming_event_id: Uuid, marker: u64 },
    Reaction { slot: Slot, observed_through: u64 },
}

impl IndexedSlot {
    fn slot(&self) -> Slot {
        match *self {
            Self::ArmedByWrite(slot) | Self::RekeyedByRestore { slot, .. } | Self::Reaction { slot, .. } => slot,
        }
    }

    fn slot_mut(&mut self) -> &mut Slot {
        match self {
            Self::ArmedByWrite(slot) | Self::RekeyedByRestore { slot, .. } | Self::Reaction { slot, .. } => slot,
        }
    }

    fn arming_event_id(&self) -> Uuid {
        match *self {
            Self::ArmedByWrite(slot) | Self::Reaction { slot, .. } => slot.schedule().event_id,
            Self::RekeyedByRestore { arming_event_id, .. } => arming_event_id,
        }
    }
}

impl Slots {
    pub fn is_empty(&self) -> bool { self.0.is_empty() }

    pub fn get(&self, role: &str) -> Option<Slot> { self.0.get(role).map(IndexedSlot::slot) }

    pub fn arming_events(&self) -> impl Iterator<Item = Uuid> + '_ {
        self.0.values().map(IndexedSlot::arming_event_id)
    }

    /// Arming facts from the ordered history, including a slot whose effective id was rekeyed.
    pub fn folded_armings(&self) -> impl Iterator<Item = (&str, Armed)> {
        self.0.iter().map(|(role, indexed)| {
            (role.as_str(), Armed { event_id: indexed.arming_event_id(), ..indexed.slot().schedule() })
        })
    }

    pub fn retain_armings(&mut self, mut keep: impl FnMut(Uuid) -> bool) {
        self.0.retain(|_, indexed| keep(indexed.arming_event_id()));
    }

    /// The head's event for the arming recorded by history, when a restore changed that event's identity.
    pub fn rekeyed_event(&self, role: &str, armed: Armed) -> Option<Armed> {
        let IndexedSlot::RekeyedByRestore { slot, arming_event_id, .. } = self.0.get(role)? else { return None };
        let current = slot.schedule();
        (armed.event_id == *arming_event_id && armed.at_micros == current.at_micros).then_some(current)
    }

    /// The restored incarnation of an arming that already existed at the restore cut.
    pub fn surviving_event(&self, role: &str, armed: Armed, cap: u64) -> Option<(Slot, Option<u64>)> {
        let indexed = self.0.get(role)?;
        let slot = indexed.slot();
        if indexed.arming_event_id() != armed.event_id || slot.schedule().at_micros != armed.at_micros { return None; }
        match *indexed {
            IndexedSlot::ArmedByWrite(_) => Some((slot, None)),
            IndexedSlot::RekeyedByRestore { marker, .. } => (marker <= cap).then_some((slot, Some(marker))),
            IndexedSlot::Reaction { .. } => None,
        }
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

    pub fn edit(&mut self, role: &str, edit: Edit, new_event: impl FnOnce() -> Uuid)
        -> Result<Option<Armed>, Refusal>
    {
        if !valid_role(role) { return Err(Refusal::InvalidRole); }
        if matches!(self.0.get(role), Some(IndexedSlot::Reaction { .. })) { return Err(Refusal::InvalidRole); }
        let current = self.get(role);
        let at_micros = match edit {
            Edit::Set { at_micros } => at_micros,
            Edit::Move { event_id, at_micros } if current.is_some_and(|slot| slot.schedule().event_id == event_id) => at_micros,
            Edit::Move { .. } => return Err(Refusal::StaleEvent),
            Edit::Cancel { event_id } => {
                if current.is_some_and(|slot| slot.schedule().event_id != event_id) {
                    return Err(Refusal::StaleEvent);
                }
                self.0.remove(role);
                return Ok(None);
            }
            Edit::SetAtCommit { plus_micros } | Edit::MoveAtCommit { plus_micros, .. }
                | Edit::SetMinimum { plus_micros, .. } => match plus_micros {},
        };
        if !valid_time(at_micros) { return Err(Refusal::InvalidTime); }
        if current.is_none() && self.0.len() >= MAX_ROW_DEADLINES { return Err(Refusal::Limit); }
        let armed = Armed { at_micros, event_id: new_event() };
        if armed.event_id.is_nil() || current.is_some_and(|slot| slot.schedule().event_id == armed.event_id) {
            return Err(Refusal::StaleEvent);
        }
        self.0.insert(role.to_owned(), IndexedSlot::ArmedByWrite(Slot::Armed(armed)));
        Ok(Some(armed))
    }

    /// Rebuilds the archived reaction generation at a restore cap using the same R63 event identity rules.
    /// A current firing of that generation is usable only if the cap contains its firing.
    pub fn rewind_reaction(&self, current: Option<&Self>, cap: Timestamp, marker: u64, position: u64) -> Self {
        let Some(IndexedSlot::Reaction { slot, observed_through }) = self.0.get(REACTION_PURPOSE).copied() else {
            return Self::default();
        };
        let armed = slot.schedule();
        let same_generation = current.and_then(|slots| slots.get(REACTION_PURPOSE))
            .filter(|current| current.schedule() == armed);
        let at_cap = match (slot, same_generation) {
            (Slot::FiredPending(fired), _) if fired.fired_at_micros <= cap.0 => slot,
            (_, Some(Slot::FiredPending(fired))) if fired.fired_at_micros <= cap.0 => Slot::FiredPending(fired),
            (Slot::Armed(_), Some(Slot::Armed(_))) => slot,
            _ => Slot::Armed(Armed {
                event_id: restored_deadline_event_id(armed.event_id, marker, position),
                ..armed
            }),
        };
        Self(BTreeMap::from([(REACTION_PURPOSE.to_owned(), IndexedSlot::Reaction { slot: at_cap, observed_through })]))
    }

    /// A fork owns its inherited wake under a generation scoped to the child birth.
    pub fn fork_reaction(&self, birth: [u8; 32]) -> Self {
        let Some(IndexedSlot::Reaction { slot, observed_through }) = self.0.get(REACTION_PURPOSE).copied() else {
            return Self::default();
        };
        let armed = slot.schedule();
        let digest = Sha256::new_with_prefix(b"rtdb/forked-reaction/v1\0")
            .chain_update(birth).chain_update(armed.event_id.as_bytes()).finalize();
        let mut bytes = [0; 16];
        bytes.copy_from_slice(&digest[..16]);
        let event_id = uuid::Builder::from_custom_bytes(bytes).into_uuid();
        let slot = Slot::Armed(Armed { event_id, ..armed });
        Self(BTreeMap::from([(REACTION_PURPOSE.to_owned(), IndexedSlot::Reaction { slot, observed_through })]))
    }

    /// Apply one matching commit at the reaction's custody address. Once a wake is owed, only its
    /// observed position changes, including while its original firing is pending.
    pub fn observe_reaction(
        &mut self, changed_at: u64, new_event: impl FnOnce() -> Uuid,
    ) -> Result<Option<Armed>, Refusal> {
        let full = self.0.len() >= MAX_ROW_DEADLINES;
        match self.0.entry(REACTION_PURPOSE.to_owned()) {
            Entry::Occupied(mut entry) => {
                let IndexedSlot::Reaction { observed_through, .. } = entry.get_mut() else {
                    return Err(Refusal::InvalidRole);
                };
                *observed_through = (*observed_through).max(changed_at);
                Ok(None)
            }
            Entry::Vacant(_) if full => Err(Refusal::Limit),
            Entry::Vacant(entry) => {
                let (slot, armed) = Self::immediate_reaction(changed_at, Uuid::nil(), new_event())?;
                entry.insert(slot);
                Ok(Some(armed))
            }
        }
    }

    /// Consume the exact firing whose handler advances the cursor. An uncovered change produces a
    /// fresh arming in this same transition, eligible to fire as soon as the cursor commit lands.
    pub fn consume_reaction(
        &mut self, event_id: Uuid, consumed_through: u64, new_event: impl FnOnce() -> Uuid,
    ) -> Result<Option<Armed>, Refusal> {
        let Entry::Occupied(mut entry) = self.0.entry(REACTION_PURPOSE.to_owned()) else {
            return Err(Refusal::StaleEvent);
        };
        let IndexedSlot::Reaction { slot: Slot::FiredPending(fired), observed_through } = *entry.get() else {
            return Err(Refusal::StaleEvent);
        };
        if fired.armed.event_id != event_id { return Err(Refusal::StaleEvent); }
        if consumed_through >= observed_through {
            entry.remove();
            return Ok(None);
        }
        let (slot, armed) = Self::immediate_reaction(observed_through, event_id, new_event())?;
        entry.insert(slot);
        Ok(Some(armed))
    }

    /// Advance this custody slot of a logical cursor whose guard another custody slot of the same transaction judged
    /// (SHARD-v2 R73 at N > 1): the handler read the whole logical place through `consumed_through`, so every change this
    /// owner observed at or below it is covered. A covered wake ends, armed or fired; a fired one with uncovered work
    /// re-arms at once under a fresh event; an armed one with uncovered work stays. Never refuses on the guard, which this
    /// slot does not hold.
    pub fn cover_reaction(&mut self, consumed_through: u64, new_event: impl FnOnce() -> Uuid) -> Result<Covered, Refusal> {
        let Entry::Occupied(mut entry) = self.0.entry(REACTION_PURPOSE.to_owned()) else { return Ok(Covered::Unchanged) };
        let IndexedSlot::Reaction { slot, observed_through } = *entry.get() else { return Err(Refusal::InvalidRole) };
        if observed_through <= consumed_through {
            entry.remove();
            return Ok(Covered::Ended(slot));
        }
        match slot {
            Slot::Armed(_) => Ok(Covered::Unchanged),
            Slot::FiredPending(fired) => {
                let (rearmed, armed) = Self::immediate_reaction(observed_through, fired.armed.event_id, new_event())?;
                entry.insert(rearmed);
                Ok(Covered::Rearmed { ended: slot, armed })
            }
        }
    }

    /// The one custody slot of a logical cursor at a receiver after a handoff hands it `self`, the giver's (SHARD-v2 R73,
    /// R57 §3.1): the receiver may hold its own slot of the same cursor from the cells it already owned. The kept generation
    /// is a pending firing when exactly one side has one, else the giver's, so a handler's guard in flight stays valid;
    /// the observed position is the maximum of both, so no observed change is lost to the race. Answers the reconciled
    /// slots and the generation it drops, whose timer or fired entry ends. Idempotent: reconciled again with the same giver
    /// slot it answers the same slots, and drops nothing new (at most the same generation again, whose end is idempotent).
    pub fn reconcile_reaction(&self, receiver: &Self) -> (Self, Option<Slot>) {
        let reaction = |slots: &Self| match slots.0.get(REACTION_PURPOSE) {
            Some(IndexedSlot::Reaction { slot, observed_through }) => Some((*slot, *observed_through)),
            _ => None,
        };
        let (kept, dropped, observed) = match (reaction(self), reaction(receiver)) {
            (None, None) => return (Self::default(), None),
            (Some((slot, observed)), None) | (None, Some((slot, observed))) => (slot, None, observed),
            (Some((giver, given)), Some((held, observed))) => {
                let receiver_fired = matches!(held, Slot::FiredPending(_)) && !matches!(giver, Slot::FiredPending(_));
                let (kept, other) = if receiver_fired { (held, giver) } else { (giver, held) };
                let dropped = (other.schedule().event_id != kept.schedule().event_id).then_some(other);
                (kept, dropped, given.max(observed))
            }
        };
        (Self(BTreeMap::from([(REACTION_PURPOSE.to_owned(), IndexedSlot::Reaction { slot: kept, observed_through: observed })])), dropped)
    }

    /// Whether these slots hold a reaction custody slot.
    pub fn holds_reaction(&self) -> bool { matches!(self.0.get(REACTION_PURPOSE), Some(IndexedSlot::Reaction { .. })) }

    fn immediate_reaction(observed_through: u64, previous: Uuid, event_id: Uuid) -> Result<(IndexedSlot, Armed), Refusal> {
        if event_id.is_nil() || event_id == previous { return Err(Refusal::StaleEvent); }
        let armed = Armed { at_micros: 0, event_id };
        Ok((IndexedSlot::Reaction { slot: Slot::Armed(armed), observed_through }, armed))
    }

    pub fn fire(&mut self, role: &str, event_id: Uuid, witnessed_micros: i64) -> Option<FiredPending> {
        let slot = self.0.get_mut(role)?.slot_mut();
        let Slot::Armed(armed) = *slot else { return None };
        if armed.event_id != event_id || armed.at_micros > witnessed_micros { return None; }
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
    digest.update(previous.as_bytes());
    digest.update(restore_at.to_be_bytes());
    digest.update(cap_position.to_be_bytes());
    let bytes: [u8; 32] = digest.finalize().into();
    let mut id: [u8; 16] = bytes[..16].try_into().expect("a SHA-256 digest has sixteen bytes");
    if id == [0; 16] || id == *previous.as_bytes() {
        id[0] ^= 1;
    }
    uuid::Builder::from_custom_bytes(id).into_uuid()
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
    folded: BTreeMap<RowAddress, BTreeMap<String, Armed>>,
    pre_restore: &BTreeMap<RowAddress, Slots>,
    cap: Timestamp,
    restore_at: u64,
    cap_position: u64,
    witnessed_upper: Timestamp,
) -> BTreeMap<RowAddress, Slots> {
    let mut restored = BTreeMap::new();
    for (row, roles) in folded {
        let pre = pre_restore.get(&row);
        let mut next = Slots::default();
        for (role, folded_armed) in roles {
            let surviving = pre.and_then(|slots| slots.surviving_event(&role, folded_armed, cap_position));
            let (slot, marker) = match surviving {
                Some((slot @ Slot::FiredPending(fired), marker)) if fired.fired_at_micros <= cap.0 => (slot, marker),
                Some((slot @ Slot::Armed(_), marker)) => (slot, marker),
                _ if folded_armed.at_micros <= witnessed_upper.0
                    || pre.and_then(|slots| slots.get(&role)).is_some_and(|slot| matches!(slot, Slot::FiredPending(_))) =>
                {
                    let event_id = restored_deadline_event_id(folded_armed.event_id, restore_at, cap_position);
                    (Slot::Armed(Armed { at_micros: folded_armed.at_micros, event_id }), Some(restore_at))
                }
                _ => (Slot::Armed(folded_armed), None),
            };
            next.insert_restored(role, folded_armed, slot, marker.unwrap_or(restore_at));
        }
        if !next.is_empty() {
            restored.insert(row, next);
        }
    }
    restored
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
        let time = (self.fired_at_micros as u64) ^ (1 << 63);
        let mut key = [0; 24];
        key[..8].copy_from_slice(&time.to_be_bytes());
        key[8..].copy_from_slice(self.event_id.as_bytes());
        key
    }
}

/// The leading byte of every fired key: every key sorts below `[FIRED_TAG + 1]`.
const FIRED_TAG: u8 = 1;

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

fn escape_into(key: &mut Vec<u8>, bytes: &[u8]) {
    for &byte in bytes {
        key.push(byte);
        if byte == 0 { key.push(0xFF); }
    }
}

pub fn table_prefix(table: &TableRef) -> Vec<u8> {
    let mut key = vec![FIRED_TAG];
    for part in [table.schema.as_bytes(), table.table.as_bytes()] {
        escape_into(&mut key, part);
        key.extend_from_slice(&[0, 0]);
    }
    key
}

/// A row's place in every deadline index: its table's prefix, then its escaped row key and a terminator. One table's
/// rows are one contiguous range of these keys, and no row's prefix is a prefix of another row's.
pub fn row_prefix(row: &RowAddress) -> Vec<u8> {
    let mut key = table_prefix(&row.table);
    escape_into(&mut key, &row.row_key);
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
        !self.table.is_some_and(|table| *table != row.table)
            && row.row_key.as_slice() >= self.start
            && !self.end.is_some_and(|end| row.row_key.as_slice() >= end)
    }

    /// The fired keys this range's rows can hold. Named a table, exactly that table's `[start, end)`; with no table,
    /// every fired key, as its rows span every table.
    pub fn fired_keys(&self) -> Range<Vec<u8>> {
        let Some(table) = self.table else { return vec![FIRED_TAG]..vec![FIRED_TAG + 1] };
        let prefix = table_prefix(table);
        let mut start = prefix.clone();
        escape_into(&mut start, self.start);
        let end = match self.end {
            Some(end) => {
                let mut bound = prefix;
                escape_into(&mut bound, end);
                bound
            }
            // Past every key of the table: its prefix ends `0x00 0x00`, and no key of it reaches `.. 0x00 0x01`.
            None => {
                let mut bound = prefix;
                *bound.last_mut().expect("a table prefix ends with its terminator") = 1;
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
    fn a_reaction_slot_coalesces_later_changes_and_rearms_only_for_uncovered_work() {
        let first = Uuid::from_u128(1);
        let next = Uuid::from_u128(2);
        let mut slots = Slots::default();
        let armed = slots.observe_reaction(10, || first).unwrap().unwrap();
        assert_eq!(slots.consume_reaction(first, 10, || unreachable!()), Err(Refusal::StaleEvent));
        assert_eq!(slots.observe_reaction(12, || unreachable!()), Ok(None));
        let fired = slots.fire(REACTION_PURPOSE, first, 20).unwrap();
        assert_eq!(fired.armed, armed);
        assert_eq!(slots.observe_reaction(15, || unreachable!()), Ok(None));
        assert_eq!(slots.observe_reaction(11, || unreachable!()), Ok(None));
        assert_eq!(slots.pending().collect::<Vec<_>>(), vec![(REACTION_PURPOSE, fired)]);
        assert_eq!(slots.consume_reaction(first, 12, || first), Err(Refusal::StaleEvent));

        assert_eq!(slots.consume_reaction(first, 12, || next), Ok(Some(Armed { at_micros: 0, event_id: next })));
        assert!(slots.fire(REACTION_PURPOSE, next, 20).is_some());
        assert_eq!(slots.consume_reaction(first, 15, || unreachable!()), Err(Refusal::StaleEvent));
        assert_eq!(slots.consume_reaction(next, 15, || unreachable!()), Ok(None));
        assert!(slots.is_empty());
    }

    #[test]
    fn a_sibling_custody_slot_is_covered_by_a_cursor_guarded_elsewhere() {
        let (first, next) = (Uuid::from_u128(1), Uuid::from_u128(2));
        let mut quiet = Slots::default();
        assert_eq!(quiet.cover_reaction(5, || unreachable!()), Ok(Covered::Unchanged));

        let mut armed = Slots::default();
        let arming = armed.observe_reaction(10, || first).unwrap().unwrap();
        assert_eq!(armed.cover_reaction(9, || unreachable!()), Ok(Covered::Unchanged), "uncovered armed work stays armed");
        assert_eq!(armed.cover_reaction(10, || unreachable!()), Ok(Covered::Ended(Slot::Armed(arming))));
        assert!(armed.is_empty());

        let mut fired = Slots::default();
        fired.observe_reaction(10, || first).unwrap();
        fired.observe_reaction(14, || unreachable!()).unwrap();
        let firing = fired.fire(REACTION_PURPOSE, first, 20).unwrap();
        assert_eq!(fired.cover_reaction(12, || next),
            Ok(Covered::Rearmed { ended: Slot::FiredPending(firing), armed: Armed { at_micros: 0, event_id: next } }));
        assert!(fired.fire(REACTION_PURPOSE, next, 30).is_some());
        assert!(matches!(fired.cover_reaction(14, || unreachable!()), Ok(Covered::Ended(Slot::FiredPending(_)))));
        assert!(fired.is_empty());
    }

    #[test]
    fn a_handed_custody_slot_keeps_the_firing_generation_and_the_maximum_observed_position() {
        let (given, held) = (Uuid::from_u128(1), Uuid::from_u128(2));
        let mut giver = Slots::default();
        giver.observe_reaction(10, || given).unwrap();
        let giver_firing = giver.fire(REACTION_PURPOSE, given, 20).unwrap();
        let mut receiver = Slots::default();
        let receiver_arming = receiver.observe_reaction(15, || held).unwrap().unwrap();

        let (merged, dropped) = giver.reconcile_reaction(&receiver);
        assert_eq!(dropped, Some(Slot::Armed(receiver_arming)), "the receiver's newer arming ends");
        assert_eq!(merged.get(REACTION_PURPOSE), Some(Slot::FiredPending(giver_firing)), "the firing in flight is kept");
        let mut consumed = merged.clone();
        assert_eq!(consumed.consume_reaction(given, 12, || Uuid::from_u128(3)).unwrap().map(|armed| armed.at_micros), Some(0),
            "the receiver's observation at 15 survives the merge and re-arms past a cursor at 12");
        assert_eq!(giver.reconcile_reaction(&merged), (merged.clone(), None), "reconciled again it changes nothing");

        let mut quiet_giver = Slots::default();
        quiet_giver.observe_reaction(30, || given).unwrap();
        let mut fired_receiver = Slots::default();
        fired_receiver.observe_reaction(5, || held).unwrap();
        let receiver_firing = fired_receiver.fire(REACTION_PURPOSE, held, 9).unwrap();
        let (merged, dropped) = quiet_giver.reconcile_reaction(&fired_receiver);
        assert_eq!(merged.get(REACTION_PURPOSE), Some(Slot::FiredPending(receiver_firing)), "a pending firing on one side wins");
        assert!(matches!(dropped, Some(Slot::Armed(armed)) if armed.event_id == given));
        assert_eq!(quiet_giver.reconcile_reaction(&merged).0, merged, "reconciled again it answers the same slots");
        assert_eq!(Slots::default().reconcile_reaction(&Slots::default()), (Slots::default(), None));
    }

    #[test]
    fn an_ordinary_deadline_edit_cannot_replace_or_consume_a_reaction() {
        let event_id = Uuid::from_u128(1);
        let mut slots = Slots::default();
        slots.observe_reaction(10, || event_id).unwrap();
        assert_eq!(slots.edit(REACTION_PURPOSE, Edit::Cancel { event_id }, || unreachable!()), Err(Refusal::InvalidRole));
        assert!(slots.fire(REACTION_PURPOSE, event_id, 20).is_some());
        assert_eq!(slots.edit(REACTION_PURPOSE, Edit::Set { at_micros: 30 }, || Uuid::from_u128(2)), Err(Refusal::InvalidRole));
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
