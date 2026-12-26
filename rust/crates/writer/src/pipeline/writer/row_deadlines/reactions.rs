//! Projects the resolved effects of one log owner into the shared reaction decision.

#[path = "reactions_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod reactions_step;

use std::collections::{BTreeMap, BTreeSet};

use rtdb_row_deadlines::{RowDeadlineIndex, enrollments::ReactionEnrollment};
use rtdb_keys::lineage::LineageKeys;
use rtdb_log::deadline::RowDeadlineRoots;
use rtdb_tx::{record_effect::Effect, transact::ResolvedTransact};
use rtdb_fold_persisted::head::ErasedRow;
use rtdb_typed::submit::reaction::{AdmittedInterest, InterestIndex, KeyedReaction, ReactionAddress, ReactionDecision, ReactionInterest, ReactionRegistry};
use rtdb_value::{coord::Version, error::Result, hash::Digest, id::{Iid, TableRef}, place::split_key};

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
}

pub(super) fn observe(index: &InterestIndex, owner: &ResolvedTransact, keys: &LineageKeys, decision: &mut ReactionDecision) -> Result<()> {
    if index.is_empty() { return Ok(()); }
    // A series edit is no row effect. The transaction carries it beside them.
    let series = owner.metadata().instant_edits().iter()
        .map(|edit| (edit.table.table_ref(), edit.row_key())).collect::<Vec<_>>();
    let changed = owner.effects().iter().filter_map(Effect::changed_row).chain(series.iter().map(|(table, key)| (table, key.as_slice())));
    index.observe(decision, changed, |table, key| keys.row_coordinate(table, key))
}

/// What an erase of an ancestor takes from this database, by the place that each reaction follows. The mask that records the
/// erase is no transaction: no effect of it names a row, and it signs no address.
#[derive(Clone, Debug, Default)]
pub struct MaskedPlaces {
    pub rows: Vec<ErasedRow>,
    /// The places of instant series that lose a sample.
    pub series: Vec<(TableRef, Vec<u8>)>,
    /// The tables that lost something whose place nothing names any more.
    pub unnamed: BTreeSet<TableRef>,
}

impl MaskedPlaces {
    pub fn is_empty(&self) -> bool {
        reactions_step::takes_nothing(self.rows.is_empty(), self.series.is_empty(), self.unnamed.is_empty())
    }

    /// The wakes of the mask at `at`, as an erase of this database's own has them. What it takes without a name is told to each
    /// enrollment on the table, once however much that is.
    pub(super) fn decide(
        &self, registry: &ReactionRegistry, at: Version, keys: &LineageKeys,
    ) -> Result<(ReactionDecision, Option<KeyedObservations>)> {
        let mut decision = registry.decide(at, None, |interests, decision| {
            interests.observe(decision, self.rows.iter().map(|row| (&row.table, row.key.as_slice())),
                |table, key| keys.row_coordinate(table, key))?;
            interests.observe_places(decision, self.series.iter().map(|(table, place)| (table, place.as_slice())))
        })?;
        for lost in registry.unnamed_losses(&self.unnamed, at) { registry.tell(&lost, &mut decision)?; }
        Ok((decision, KeyedObservations::of_mask(registry.enrollments(), at, &self.rows)))
    }
}

/// A decided frame's signed observations, before the deadline reservation resolves their current lanes.
struct KeyedPlace {
    address: ReactionAddress,
    principal: Digest,
    /// `None` for every lane, where the frame signs no address that says which one holds the row.
    hashes: Option<BTreeSet<u32>>,
}

/// The keyed enrollments that observe a change at `at`.
fn keyed_entries<'a>(
    entries: impl Iterator<Item = &'a AdmittedInterest>, at: Version,
) -> Vec<(&'a AdmittedInterest, &'a KeyedReaction)> {
    entries.filter(|entry| reactions_step::is_enrolled(entry.enrolled_at.0, at.0))
        .filter_map(|entry| Some((entry, entry.interest.keyed()?))).collect()
}

fn takes_place(entry: &AdmittedInterest, place: &[u8]) -> bool {
    reactions_step::takes_place(entry.interest.members.as_ref().map(|members| members.admits(place)))
}

fn follows(entry: &AdmittedInterest, table: &TableRef, place: &[u8]) -> bool {
    entry.interest.table.table_ref() == *table && takes_place(entry, place)
}

/// The places of the rows that `tx` changes, by the digest that a signed address names them with.
fn changed_places<'a>(tx: &'a ResolvedTransact, keys: &LineageKeys) -> BTreeMap<&'a TableRef, BTreeMap<Iid, &'a [u8]>> {
    let mut places = BTreeMap::<_, BTreeMap<_, _>>::new();
    for (table, key) in tx.effects().iter().filter_map(Effect::changed_row) {
        if let Some((place, _)) = split_key(key) {
            places.entry(table).or_default().insert(keys.change_place(table, place), place);
        }
    }
    places
}

pub(super) struct KeyedObservations {
    at: Version,
    places: Vec<KeyedPlace>,
}

impl KeyedObservations {
    pub(super) fn at(&self) -> Version { self.at }

    pub(super) fn of<'a>(
        entries: impl Iterator<Item = &'a AdmittedInterest>, at: Version, tx: &ResolvedTransact, keys: &LineageKeys,
    ) -> Option<Self> {
        let addresses = tx.row_addresses()?;
        let selected = keyed_entries(entries, at);
        if selected.is_empty() { return None; }
        let places = changed_places(tx, keys);
        let mut observations = BTreeMap::new();
        for (table, route) in addresses.keyed_rows() {
            let Some(&place) = places.get(table).and_then(|places| places.get(&route.place_digest)) else { continue; };
            for (entry, keyed) in selected.iter().filter(|(entry, _)| follows(entry, table, place)) {
                let hash = route.coordinate(keyed.key());
                // An erase whose images had more than one value names no lane. The feed of each lane ends there.
                if hash.is_none() && !route.erases_in(table) { continue; }
                Self::note(&mut observations, table, place, entry, hash);
            }
        }
        Self::told(at, observations)
    }

    /// Notes that `entry` observes `place`, on the lane of `hash` or on each of them.
    fn note(
        observations: &mut BTreeMap<ReactionAddress, KeyedPlace>, table: &TableRef, place: &[u8], entry: &AdmittedInterest,
        hash: Option<u32>,
    ) {
        let Some(address) = ReactionAddress::new(table.clone(), place, entry.interest.id) else { return };
        let observation = observations.entry(address.clone()).or_insert_with(|| KeyedPlace {
            address, principal: entry.principal, hashes: Some(BTreeSet::new()),
        });
        match (&mut observation.hashes, hash) {
            (Some(hashes), Some(hash)) => { hashes.insert(hash); }
            (hashes, None) => *hashes = None,
            (None, Some(_)) => {}
        }
    }

    fn told(at: Version, places: BTreeMap<ReactionAddress, KeyedPlace>) -> Option<Self> {
        reactions_step::observed(places.is_empty(), Self { at, places: places.into_values().collect() })
    }

    /// The observations of a mask that takes `rows`. The feed of each lane of such a place ends there
    /// (`check_unsigned_erases`), so each one is woken.
    fn of_mask<'a>(entries: impl Iterator<Item = &'a AdmittedInterest>, at: Version, rows: &[ErasedRow]) -> Option<Self> {
        let mut places = BTreeMap::new();
        for (entry, _) in keyed_entries(entries, at) {
            let table = entry.interest.table.table_ref();
            for (place, _) in rows.iter().filter(|row| row.table == table).filter_map(|row| split_key(&row.key)) {
                if !takes_place(entry, place) { continue; }
                let Some(address) = ReactionAddress::new(table.clone(), place, entry.interest.id) else { continue; };
                places.insert(address.clone(), KeyedPlace { address, principal: entry.principal, hashes: None });
            }
        }
        Self::told(at, places)
    }

    pub(super) async fn stage(
        &self, index: &RowDeadlineIndex<'_>, mut roots: RowDeadlineRoots,
    ) -> Result<(RowDeadlineRoots, ReactionDecision)> {
        let mut decision = ReactionDecision::new(self.at);
        for place in &self.places {
            let (next, layout) = index.stage_reaction_observation(roots, &place.address, place.principal, self.at).await?;
            roots = next;
            match &place.hashes {
                Some(hashes) => for &hash in hashes {
                    decision.observe(place.address.lane(layout.generation, layout.count.covering(hash).start()));
                },
                None => for lane in layout.count.ranges() {
                    decision.observe(place.address.lane(layout.generation, lane.start()));
                },
            }
        }
        Ok((roots, decision))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeSet;
    use rtdb_typed::{model::TableName, submit::reaction::ReactionAddress};
    use uuid::Uuid;
    use rtdb_value::{coord::Version, id::EntityId, place::{Selector, row_key}, time::Interval};
    use rtdb_domain::{cell::KeyHashRange};

    #[tokio::test]
    async fn signed_hashes_materialize_first_progress_using_the_boundary_layout() {
        use rtdb_budget::memory::MemoryBudget;
        use rtdb_row_deadlines::DeadlineStore;
        use rtdb_store::register::Db;
        use rtdb_typed::changes::{KeySelector, lanes::LaneCount};

        let store = DeadlineStore::in_memory();
        let memory = MemoryBudget::new(1 << 22);
        let index = RowDeadlineIndex::new(&store, &memory, "cell", Db(Uuid::from_u128(1)))
            .with_lineage(&rtdb_keys::memory::lineage_keys());
        let table = TableName::new("app", "jobs").unwrap();
        let id = Uuid::from_u128(2);
        let place = ReactionAddress::new(table.table_ref(), b"queue", id).unwrap();
        let principal = [3; 32];
        let count = LaneCount::try_from(2).unwrap();
        let enrollment = ReactionInterest::new_keyed(id, table, None, KeySelector::RowId, LaneCount::ONE).unwrap();
        let roots = index.stage_reaction_enroll(RowDeadlineRoots::default(), principal, enrollment, Version(1)).await.unwrap();
        let boundary = Version(3);
        let roots = index.stage_repartition(roots, principal, id, Version(1), count, boundary).await.unwrap();
        let pivot = 1 << 31;
        let observations = KeyedObservations {
            at: boundary,
            places: vec![KeyedPlace { address: place.clone(), principal, hashes: Some([0, pivot - 1, pivot, u32::MAX].into()) }],
        };
        let unsigned = KeyedObservations {
            at: boundary, places: vec![KeyedPlace { address: place.clone(), principal, hashes: None }],
        };
        let (_, every) = unsigned.stage(&index, roots).await.unwrap();
        let (progress, decided) = observations.stage(&index, roots).await.unwrap();
        assert!(every.slots().keys().eq(decided.slots().keys()), "a frame that signs no address wakes each lane");
        assert_ne!(progress, roots);
        assert_eq!(decided.slots().keys().cloned().collect::<BTreeSet<_>>(),
            BTreeSet::from([place.lane(boundary, 0), place.lane(boundary, pivot)]));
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
        let touch = |place, id| Effect::Delete { table: jobs.table_ref(), id: EntityId::Binary(row_key(place, &[id])), valid: Interval::ALL, units: Default::default() };
        let commit = [touch(b"a\0one", 1), touch(b"a\0one", 3), touch(b"a\0one", 3), touch(b"b\0two", 4)];
        let mut decision = ReactionDecision::new(Version(10));
        matching.0.observe(&mut decision, commit.iter().filter_map(Effect::changed_row), |_, key| u32::from(key[key.len() - 1])).unwrap();
        let keys: BTreeSet<_> = decision.slots().keys().map(|address| {
            let (place, interest) = ReactionAddress::parts(&address.row().row_key).unwrap();
            (place.to_vec(), interest.as_u128())
        }).collect();
        assert_eq!(keys, BTreeSet::from([
            (b"a\0one".to_vec(), 1), (b"a\0one".to_vec(), 2), (b"a\0one".to_vec(), 3), (b"b\0two".to_vec(), 1),
        ]));
    }
}
