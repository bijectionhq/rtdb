use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use uuid::Uuid;

pub fn valid_role(role: &str) -> bool {
    (1..=64).contains(&role.len())
        && role.bytes().all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
}

pub const MAX_ROW_DEADLINES: usize = 8;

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
    pub fn schedule(self) -> Armed {
        match self {
            Self::Armed(armed) | Self::FiredPending(FiredPending { armed, .. }) => armed,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum Edit {
    Set { at_micros: i64 },
    Move { event_id: Uuid, at_micros: i64 },
    Cancel { event_id: Uuid },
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
}

impl IndexedSlot {
    fn slot(&self) -> Slot {
        match *self {
            Self::ArmedByWrite(slot) | Self::RekeyedByRestore { slot, .. } => slot,
        }
    }

    fn slot_mut(&mut self) -> &mut Slot {
        match self {
            Self::ArmedByWrite(slot) | Self::RekeyedByRestore { slot, .. } => slot,
        }
    }

    fn arming_event_id(&self) -> Uuid {
        match *self {
            Self::ArmedByWrite(slot) => slot.schedule().event_id,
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

    pub fn fire(&mut self, role: &str, event_id: Uuid, witnessed_micros: i64) -> Option<FiredPending> {
        let slot = self.0.get_mut(role)?.slot_mut();
        let Slot::Armed(armed) = *slot else { return None };
        if armed.event_id != event_id || armed.at_micros > witnessed_micros { return None; }
        let fired = FiredPending { armed, fired_at_micros: witnessed_micros };
        *slot = Slot::FiredPending(fired);
        Some(fired)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
