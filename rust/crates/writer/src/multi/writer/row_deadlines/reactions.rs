//! Passive selection of reaction wakes from one owner's decided row effects.

use std::collections::{BTreeMap, BTreeSet};

use rtdb_tx::{transact::{Effect, HeadState, ResolvedTransact}, typed::placer::{coordinate_of, place_in}};
use rtdb_typed::model::{MAX_KEY_BYTES, TableName};
use rtdb_value::{coord::Version, error::Result, id::{EntityId, TableRef}, place::{Selector, split_key}, value::Value};
use uuid::Uuid;

use super::{ReactionAddress, ReactionDecision, invalid_frame, reaction_edit_refused};

/// A half-open window over the same keyed hash used for a typed row's placement coordinate.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct KeyHashRange {
    start: u32,
    end: u64,
}

impl KeyHashRange {
    pub fn new(start: u32, end: u64) -> Option<Self> {
        (u64::from(start) < end && end <= 1 << 32).then_some(Self { start, end })
    }

    pub fn start(self) -> u32 { self.start }
    pub fn end(self) -> u64 { self.end }
}

/// The immutable selector an enrollment binds to its id.
pub struct ReactionInterest {
    id: Uuid,
    table: TableRef,
    members: Option<Selector>,
    range: Option<KeyHashRange>,
}

impl ReactionInterest {
    pub fn new(id: Uuid, table: TableName, members: Option<Selector>, range: Option<KeyHashRange>) -> Result<Self> {
        if id.is_nil() { return Err(reaction_edit_refused("A reaction interest needs an id")); }
        if let Some(selector) = &members {
            selector.check().map_err(reaction_edit_refused)?;
            let valid = match selector {
                Selector::Places(places) => places.iter().all(|place| !place.is_empty() && place.len() <= MAX_KEY_BYTES),
                Selector::Family(family) => family.len() <= MAX_KEY_BYTES,
            };
            if !valid { return Err(reaction_edit_refused("The member selector exceeds the typed place bounds")); }
        }
        Ok(Self { id, table: table.table_ref(), members, range })
    }
}

/// The owner reads an immutable set of admitted enrollments. Within each table, selecting the
/// observed ranges sweeps one ordered list of range starts against one ordered list of changed hashes.
#[derive(Default)]
pub struct ReactionInterests(BTreeMap<TableRef, TableInterests>);

#[derive(Default)]
struct TableInterests {
    ordered: Vec<ReactionInterest>,
    ranged: bool,
}

impl ReactionInterests {
    pub fn from_enrollments(enrollments: impl IntoIterator<Item = ReactionInterest>) -> Result<Self> {
        let mut ids = BTreeSet::new();
        let mut tables = BTreeMap::<_, TableInterests>::new();
        for interest in enrollments {
            if !ids.insert(interest.id) { return Err(reaction_edit_refused("A reaction interest id is enrolled twice")); }
            let table = tables.entry(interest.table.clone()).or_default();
            table.ranged |= interest.range.is_some();
            table.ordered.push(interest);
        }
        for table in tables.values_mut() {
            table.ordered.sort_unstable_by_key(|interest| (interest.range.map_or(0, KeyHashRange::start), interest.id));
        }
        Ok(Self(tables))
    }

    /// Call while deciding the frame, on the owner's own resolved effects (its share for an Xact).
    /// The projected decision is ready for the same frame's deadline-root reservation.
    pub fn decide(&self, owner: &ResolvedTransact, head: &HeadState) -> Result<ReactionDecision> {
        let snapshot = head.snapshot();
        let keys = snapshot.lineage_keys();
        self.decide_effects(
            owner.receipt().basis.version(), owner.effects(),
            |table, key| coordinate_of(keys, table, key),
            |table, place| {
                let located = place_in(keys, snapshot.placement(table), place);
                head.meta.shard_placement().require_sole_owner(located).map(|_| ())
            },
        )
    }

    fn decide_effects(
        &self, at: Version, effects: &[Effect], hash: impl Fn(&TableRef, &[u8]) -> u32,
        admit_place: impl Fn(&TableRef, &[u8]) -> Result<()>,
    ) -> Result<ReactionDecision> {
        let mut decision = ReactionDecision::new(at);
        if self.0.is_empty() { return Ok(decision); }
        let mut groups = BTreeMap::<_, (&TableInterests, Vec<u32>)>::new();
        for effect in effects {
            let Some((table, key)) = changed_key(effect) else { continue; };
            let Some(interests) = self.0.get(table) else { continue; };
            let (place, _) = split_key(key).ok_or_else(invalid_frame)?;
            let (_, hashes) = groups.entry((table, place)).or_insert_with(|| (interests, Vec::new()));
            if interests.ranged { hashes.push(hash(table, key)); }
        }
        for ((table, place), (interests, mut hashes)) in groups {
            hashes.sort_unstable();
            let mut hashes = hashes.into_iter().peekable();
            let mut admitted = false;
            for interest in &interests.ordered {
                if interest.members.as_ref().is_some_and(|members| !members.admits(place)) { continue; }
                if let Some(range) = interest.range {
                    while hashes.peek().is_some_and(|key| *key < range.start()) {
                        let _ = hashes.next();
                    }
                    if hashes.peek().is_none_or(|key| u64::from(*key) >= range.end()) { continue; }
                }
                if !admitted {
                    admit_place(table, place)?;
                    admitted = true;
                }
                let address = ReactionAddress::new(table.clone(), place, interest.id).ok_or_else(invalid_frame)?;
                decision.observe(address);
            }
        }
        Ok(decision)
    }
}

fn changed_key(effect: &Effect) -> Option<(&TableRef, &[u8])> {
    match effect {
        Effect::Put { table, cells, .. } => match cells.get("_id") {
            Some(Value::Binary(key)) => Some((table, key)),
            _ => None,
        },
        Effect::Delete { table, id: EntityId::Binary(key), .. }
        | Effect::Erase { table, id: EntityId::Binary(key) }
        | Effect::EraseIid { table, id: EntityId::Binary(key), .. }
        | Effect::EraseVersions { table, id: EntityId::Binary(key), .. }
        | Effect::DeletePlaced { table, id: EntityId::Binary(key), .. } => Some((table, key)),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_value::{place::row_key, time::Interval};

    #[test]
    fn owner_matching_coalesces_rows_by_table_member_and_half_open_key_range() {
        let jobs = TableName::new("app", "jobs").unwrap();
        let other = TableName::new("app", "other").unwrap();
        let enrollment = |id, table, members, range| ReactionInterest::new(Uuid::from_u128(id), table, members, range).unwrap();
        let matching = ReactionInterests::from_enrollments([
            enrollment(1, jobs.clone(), None, None),
            enrollment(2, jobs.clone(), Some(Selector::Family(b"a".to_vec())), KeyHashRange::new(1, 3)),
            enrollment(3, jobs.clone(), Some(Selector::Family(b"a".to_vec())), KeyHashRange::new(3, 5)),
            enrollment(4, jobs.clone(), Some(Selector::Family(b"a".to_vec())), KeyHashRange::new(4, 5)),
            enrollment(5, other, None, None),
        ]).unwrap();
        let touch = |place, id| Effect::Delete { table: jobs.table_ref(), id: EntityId::Binary(row_key(place, &[id])), valid: Interval::ALL };
        let commit = [touch(b"a\0one", 1), touch(b"a\0one", 3), touch(b"a\0one", 3), touch(b"b\0two", 4)];
        let decision = matching.decide_effects(Version(10), &commit, |_, key| u32::from(key[key.len() - 1]), |_, _| Ok(())).unwrap();
        let keys: BTreeSet<_> = decision.slots.keys().map(|address| {
            let (place, interest) = ReactionAddress::parts(&address.row().row_key).unwrap();
            (place.to_vec(), interest.as_u128())
        }).collect();
        assert_eq!(keys, BTreeSet::from([
            (b"a\0one".to_vec(), 1), (b"a\0one".to_vec(), 2), (b"a\0one".to_vec(), 3), (b"b\0two".to_vec(), 1),
        ]));
    }
}
