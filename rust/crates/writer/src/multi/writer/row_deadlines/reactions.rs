//! Passive selection of reaction wakes from one owner's decided row effects.

use std::collections::{BTreeMap, BTreeSet};

use rtdb_keys::lineage::LineageKeys;
use rtdb_tx::{transact::{Effect, ResolvedTransact}, typed::placer::coordinate_of};
use rtdb_typed::submit::reaction::{KeyHashRange, ReactionAddress, ReactionInterest};
use rtdb_value::{coord::Version, error::Result, id::{EntityId, TableRef}, place::split_key, value::Value};
use uuid::Uuid;

use rtdb_fold_persisted::row_deadlines::enrollments::ReactionEnrollment;

use super::{ReactionDecision, invalid_frame, reaction_edit_refused};

/// The owner reads an immutable set of admitted enrollments. Within each table, selecting the
/// observed ranges sweeps one ordered list of range starts against one ordered list of changed hashes.
#[derive(Default)]
pub struct ReactionInterests(BTreeMap<TableRef, TableInterests>);

#[derive(Default)]
struct TableInterests {
    ordered: Vec<ReactionInterest>,
    ranged: bool,
    /// The version each interest was enrolled at, where the enrollment was read with it.
    enrolled_at: BTreeMap<Uuid, Version>,
}

impl ReactionInterests {
    pub fn from_enrollments(enrollments: impl IntoIterator<Item = ReactionInterest>) -> Result<Self> {
        Self::from_admitted(enrollments.into_iter().map(|interest| (interest, None)))
    }

    /// The durable enrollments of an owner's custody root, each observing only changes ordered after its enrollment.
    pub fn from_durable(enrollments: &[ReactionEnrollment]) -> Result<Self> {
        Self::from_admitted(enrollments.iter().map(|entry| (entry.interest.clone(), Some(entry.enrolled_at))))
    }

    pub(super) fn from_admitted(enrollments: impl IntoIterator<Item = (ReactionInterest, Option<Version>)>) -> Result<Self> {
        let mut ids = BTreeSet::new();
        let mut tables = BTreeMap::<_, TableInterests>::new();
        for (interest, enrolled_at) in enrollments {
            interest.check()?;
            if !ids.insert(interest.id) { return Err(reaction_edit_refused("A reaction interest id is enrolled twice")); }
            let table = tables.entry(interest.table.table_ref()).or_default();
            table.ranged |= interest.range.is_some();
            if let Some(enrolled_at) = enrolled_at { table.enrolled_at.insert(interest.id, enrolled_at); }
            table.ordered.push(interest);
        }
        for table in tables.values_mut() {
            table.ordered.sort_unstable_by_key(|interest| (interest.range.map_or(0, KeyHashRange::start), interest.id));
        }
        Ok(Self(tables))
    }

    /// Call while deciding the frame, on the owner's own resolved effects (its share for an Xact), with the database's
    /// lineage keys, which locate a row's placement coordinate. Custody is cell-scoped (SHARD-v2 R73, R57 §1): an owner
    /// observes a matched place through the changes of the cells it owns, a split place included, in its own custody
    /// slot of the place; no other owner's effects ever reach it. The projected decision is ready for the same frame's
    /// deadline-root reservation.
    pub fn decide(&self, owner: &ResolvedTransact, keys: &LineageKeys) -> Result<ReactionDecision> {
        let mut decision = ReactionDecision::new(owner.receipt().basis.version());
        self.observe(owner, keys, &mut decision)?;
        Ok(decision)
    }

    /// Whether no interest is enrolled: a decision over this set observes nothing.
    pub fn is_empty(&self) -> bool { self.0.is_empty() }

    pub(super) fn observe(&self, owner: &ResolvedTransact, keys: &LineageKeys, decision: &mut ReactionDecision) -> Result<()> {
        self.observe_effects(decision, owner.effects(), |table, key| coordinate_of(keys, table, key))
    }

    fn observe_effects(
        &self, decision: &mut ReactionDecision, effects: &[Effect], hash: impl Fn(&TableRef, &[u8]) -> u32,
    ) -> Result<()> {
        if self.0.is_empty() { return Ok(()); }
        let at = decision.version;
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
            for interest in &interests.ordered {
                // An enrollment observes only the changes ordered after it (SHARD-v2 R73): an owner may append a frame
                // below an enrollment it already reads.
                if interests.enrolled_at.get(&interest.id).is_some_and(|enrolled| *enrolled >= at) { continue; }
                if interest.members.as_ref().is_some_and(|members| !members.admits(place)) { continue; }
                if let Some(range) = interest.range {
                    while hashes.peek().is_some_and(|key| *key < range.start()) {
                        let _ = hashes.next();
                    }
                    if hashes.peek().is_none_or(|key| u64::from(*key) >= range.end()) { continue; }
                }
                let address = ReactionAddress::new(table.clone(), place, interest.id).ok_or_else(invalid_frame)?;
                decision.observe(address);
            }
        }
        Ok(())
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
    use rtdb_typed::model::TableName;
    use rtdb_value::{coord::Version, place::{Selector, row_key}, time::Interval};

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
        let mut decision = ReactionDecision::new(Version(10));
        matching.observe_effects(&mut decision, &commit, |_, key| u32::from(key[key.len() - 1])).unwrap();
        let keys: BTreeSet<_> = decision.slots.keys().map(|address| {
            let (place, interest) = ReactionAddress::parts(&address.row().row_key).unwrap();
            (place.to_vec(), interest.as_u128())
        }).collect();
        assert_eq!(keys, BTreeSet::from([
            (b"a\0one".to_vec(), 1), (b"a\0one".to_vec(), 2), (b"a\0one".to_vec(), 3), (b"b\0two".to_vec(), 1),
        ]));
    }
}
