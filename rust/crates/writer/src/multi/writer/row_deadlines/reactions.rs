//! Projects the resolved effects of one log owner into the shared reaction decision.

use std::collections::{BTreeMap, BTreeSet};

use rtdb_fold_persisted::row_deadlines::{RowDeadlineIndex, enrollments::ReactionEnrollment};
use rtdb_keys::lineage::LineageKeys;
use rtdb_log::deadline::RowDeadlineRoots;
use rtdb_tx::{transact::{Effect, ResolvedTransact}, typed::placer::coordinate_of};
use rtdb_typed::submit::reaction::{AdmittedInterest, EnrollmentEdit, InterestIndex, ReactionAddress, ReactionDecision, ReactionInterest};
use rtdb_value::{coord::Version, error::Result, hash::Digest, id::{EntityId, TableRef}, place::split_key, value::Value};

/// The admitted interest view supplied by a log owner for its transaction share.
#[derive(Default)]
pub struct ReactionInterests(InterestIndex);

impl ReactionInterests {
    pub fn from_enrollments(enrollments: impl IntoIterator<Item = ReactionInterest>) -> Result<Self> {
        InterestIndex::new(enrollments).map(Self)
    }

    pub fn from_durable(enrollments: &[ReactionEnrollment]) -> Result<Self> {
        Self::from_admitted(enrollments.iter().map(|entry| (entry.interest.clone(), Some(entry.enrolled_at))))
    }

    pub(super) fn from_admitted(enrollments: impl IntoIterator<Item = (ReactionInterest, Option<Version>)>) -> Result<Self> {
        InterestIndex::from_admitted(enrollments).map(Self)
    }

    /// The caller supplies only this owner's resolved effects, including its share of a split place.
    pub fn decide(&self, owner: &ResolvedTransact, keys: &LineageKeys) -> Result<ReactionDecision> {
        let mut decision = ReactionDecision::new(owner.receipt().basis.version());
        self.observe(owner, keys, &mut decision)?;
        Ok(decision)
    }

    pub fn is_empty(&self) -> bool { self.0.is_empty() }

    pub(super) fn observe(&self, owner: &ResolvedTransact, keys: &LineageKeys, decision: &mut ReactionDecision) -> Result<()> {
        observe(&self.0, owner, keys, decision)
    }

    /// Observes `rows`, the rows an erase ends at this owner without a row effect naming them (SHARD-v2 R73): a scoped erase's
    /// closure or an inherited family mask. Each interest whose selection holds one observes the erase at the decision's version,
    /// as an erase that names its row is observed.
    pub fn observe_rows<'a>(
        &self, rows: impl IntoIterator<Item = (&'a TableRef, &'a [u8])>, keys: &LineageKeys, decision: &mut ReactionDecision,
    ) -> Result<()> {
        self.0.observe(decision, rows, |table, key| coordinate_of(keys, table, key, false).expect("ordinary keys always have a digest coordinate"))
    }
}

pub(super) fn observe(index: &InterestIndex, owner: &ResolvedTransact, keys: &LineageKeys, decision: &mut ReactionDecision) -> Result<()> {
    index.observe(decision, owner.effects().iter().filter_map(changed_key), |table, key| coordinate_of(keys, table, key, false).expect("ordinary keys always have a digest coordinate"))
}

/// A decided frame's signed observations, before the deadline reservation resolves their current lanes.
struct KeyedPlace {
    address: ReactionAddress,
    principal: Digest,
    hashes: BTreeSet<u32>,
}

pub(super) struct KeyedObservations {
    at: Version,
    places: Vec<KeyedPlace>,
}

impl KeyedObservations {
    pub(super) fn of<'a>(
        entries: impl Iterator<Item = &'a AdmittedInterest>, decision: &ReactionDecision, tx: &ResolvedTransact, keys: &LineageKeys,
    ) -> Option<Self> {
        let addresses = tx.row_addresses()?;
        let withdrawn = decision.enrollments().iter().filter_map(|edit| match edit {
            EnrollmentEdit::Withdraw { id, .. } => Some(*id),
            EnrollmentEdit::Enroll { .. } => None,
        }).collect::<BTreeSet<_>>();
        let at = decision.version();
        let selected = entries.filter(|entry| {
            entry.enrolled_at < at && entry.interest.keyed().is_some() && !withdrawn.contains(&entry.interest.id)
        })
            .collect::<Vec<_>>();
        if selected.is_empty() { return None; }
        let mut places = BTreeMap::new();
        for (table, key) in tx.effects().iter().filter_map(changed_key) {
            if let Some((place, _)) = split_key(key) {
                places.entry(table).or_insert_with(BTreeMap::new).insert(keys.change_place(table, place), place);
            }
        }
        let mut observations = BTreeMap::<_, KeyedPlace>::new();
        for (table, route) in addresses.keyed_rows() {
            let Some(&place) = places.get(table).and_then(|places| places.get(&route.place_digest)) else { continue; };
            for entry in selected.iter().filter(|entry| entry.interest.table.table_ref() == *table) {
                let keyed = entry.interest.keyed().expect("selected keyed enrollments");
                if entry.interest.members.as_ref().is_some_and(|members| !members.admits(place)) { continue; }
                let Some(hash) = route.coordinate(keyed.key()).filter(|hash| keyed.range().contains(*hash)) else { continue; };
                let Some(address) = ReactionAddress::new(table.clone(), place, entry.interest.id) else { continue; };
                let observation = observations.entry(address.clone()).or_insert_with(|| KeyedPlace {
                    address, principal: entry.principal, hashes: BTreeSet::new(),
                });
                observation.hashes.insert(hash);
            }
        }
        (!observations.is_empty()).then(|| Self { at, places: observations.into_values().collect() })
    }

    pub(super) async fn decide(&self, index: &RowDeadlineIndex<'_>, roots: RowDeadlineRoots) -> Result<ReactionDecision> {
        let mut decision = ReactionDecision::new(self.at);
        for place in &self.places {
            let (_, partition) = index.reaction_lanes(roots, &place.address, place.principal, self.at).await?;
            for &hash in &place.hashes {
                if let Some(lane) = partition.covering(hash) {
                    decision.observe(place.address.lane(lane.guard().start));
                }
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
    use std::collections::BTreeSet;
    use rtdb_typed::{model::TableName, submit::reaction::ReactionAddress};
    use uuid::Uuid;
    use rtdb_value::{cell::KeyHashRange, coord::Version, place::{Selector, row_key}, time::Interval};

    #[tokio::test]
    async fn signed_hashes_coalesce_at_the_current_lane_addresses() {
        use rtdb_budget::memory::MemoryBudget;
        use rtdb_store::register::{Db, Pool, RegisterStore};
        use rtdb_typed::changes::{KeySelector, lanes::{LaneCommit, LaneGuard}};

        let store = RegisterStore::in_memory();
        let memory = MemoryBudget::new(1 << 22);
        let pool = Pool::new("pool");
        let index = RowDeadlineIndex::new(&store, &memory, &pool, Db(Uuid::from_u128(1)));
        let table = TableName::new("app", "jobs").unwrap();
        let id = Uuid::from_u128(2);
        let parent = ReactionAddress::new(table.table_ref(), b"queue", id).unwrap();
        let principal = [3; 32];
        let enrollment = ReactionInterest::new_keyed(id, table, None, KeySelector::RowId, KeyHashRange::new(0, 100).unwrap()).unwrap();
        let roots = index.stage_reaction_enroll(RowDeadlineRoots::default(), principal, enrollment, Version(1)).await.unwrap();
        let split = index.stage_reaction_lane(
            roots, &parent, principal, LaneCommit::Split { lane: LaneGuard { start: 0, revised_at: Version(1) }, at_hash: 40 },
            Version(3), crate::due::DueTarget::Unsharded, |_, _| Ok(None),
        ).await.unwrap();
        let observations = KeyedObservations {
            at: Version(4),
            places: vec![KeyedPlace { address: parent.clone(), principal, hashes: [2, 3, 40, 90].into() }],
        };
        let decided = observations.decide(&index, split.roots).await.unwrap();
        assert_eq!(decided.slots().keys().cloned().collect::<BTreeSet<_>>(), BTreeSet::from([parent.lane(0), parent.lane(40)]));
    }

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
        matching.0.observe(&mut decision, commit.iter().filter_map(changed_key), |_, key| u32::from(key[key.len() - 1])).unwrap();
        let keys: BTreeSet<_> = decision.slots().keys().map(|address| {
            let (place, interest) = ReactionAddress::parts(&address.row().row_key).unwrap();
            (place.to_vec(), interest.as_u128())
        }).collect();
        assert_eq!(keys, BTreeSet::from([
            (b"a\0one".to_vec(), 1), (b"a\0one".to_vec(), 2), (b"a\0one".to_vec(), 3), (b"b\0two".to_vec(), 1),
        ]));
    }
}
