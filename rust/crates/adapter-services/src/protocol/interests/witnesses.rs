#[path = "witnesses_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod witnesses_step;

use std::collections::{BTreeMap, BTreeSet};

use rtdb_adapter_feeds::read_progress::{FeedActivity, FeedTouch, FeedWatch, WatchChange};
use bijection_effects::WallTime;
use rtdb_query::interest::WitnessInterest;
use rtdb_storage_encoding::id::Iid;
use {rtdb_storage_encoding::id::TableRef, rtdb_value::timestamp::Timestamp};

use super::{InterestId, interval_step::{Told, Touch}, posting_step::Found, recheck_step::{Due, Roll, all_again, earliest, enter, judged, leave, no_roll, to_judge}, witness_step::{Depends, Watchers, disturbed, no_watchers, unwatch, watch as watch_table}};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(super) mod premise;

/// A redeemed witness with its conservative table and place postings.
pub struct WatchedWitness {
    pub interest: WitnessInterest,
    dependencies: BTreeMap<TableRef, Places>,
}

#[derive(Default)]
struct Places {
    router: bool,
    whole: bool,
    exact: BTreeSet<Iid>,
}

impl Places {
    fn depends(&self) -> Depends<Iid> { Depends { router: self.router, whole: self.whole, places: self.exact.iter().copied().collect() } }

    fn include_root(&mut self, coverage: witnesses_step::Root<&BTreeSet<Vec<u8>>>, digest: impl Fn(&TableRef, &[u8]) -> Iid, data: &TableRef) {
        use witnesses_step::Root;
        match coverage {
            Root::Exact(places) => {
                for place in places {
                    self.include(&digest, data, Some(place));
                }
            }
            Root::Membership => {}
            Root::Whole => self.include(&digest, data, None),
        }
    }

    fn include(&mut self, digest: impl Fn(&TableRef, &[u8]) -> Iid, table: &TableRef, place: Option<&[u8]>) {
        self.whole = witnesses_step::whole_after(self.whole, place.is_some());
        if let Some(place) = witnesses_step::exact_addition(self.whole, place) {
            self.exact.insert(digest(table, place));
        } else if place.is_none() {
            self.exact.clear();
        }
    }
}

impl WatchedWitness {
    fn amend_watch(&self, watch: &mut FeedWatch, change: WatchChange) {
        for (table, places) in &self.dependencies {
            watch.witness_table(table.clone(), change);
            let (router, whole) = witnesses_step::amendments(places.router, places.whole, change);
            if let Some(change) = router { watch.router_table(table.clone(), change); }
            if let Some(change) = whole { watch.whole(table.clone(), change); }
            for &place in &places.exact { watch.place_digest(table.clone(), place, change); }
        }
    }

    /// `digest` names a place of a table as the change feed of the database names it.
    pub fn new(interest: WitnessInterest, digest: impl Fn(&TableRef, &[u8]) -> Iid) -> Self {
        let selection = interest.evidence.selection();
        let data = selection.table.table_ref();
        let footprint = interest.evidence.footprint();
        let mut dependencies = BTreeMap::<TableRef, Places>::new();
        // Always index the data definition, including a selection whose membership set is empty.
        let root = dependencies.entry(data.clone()).or_default();
        let coverage = witnesses_step::root(
            footprint.row_scope().map(|(places, _)| places), || footprint.membership().is_some(),
            &selection.partition_in, || selection.predicate().grows(),
        );
        root.include_root(coverage, &digest, &data);
        footprint.visit_watch_places(|section, place| {
            let table = &section.table;
            dependencies.entry(table.clone()).or_default().include(&digest, table, place);
        });
        for section in footprint.router_sections() {
            dependencies.entry(section.table.clone()).or_default().router = true;
        }
        Self { interest, dependencies }
    }
}

/// The place that a touch of a table's definition names. Nothing reads it.
const NO_PLACE: Iid = Iid([0; 16]);

fn touch_parts(touch: &FeedTouch) -> (Touch, &TableRef, &Iid) {
    match touch {
        FeedTouch::Table(table) => (Touch::Definition, table, &NO_PLACE),
        FeedTouch::Router(table, place) => (Touch::Router, table, place),
        FeedTouch::Place(table, place) => (Touch::Place, table, place),
    }
}

pub(super) struct Witnesses {
    roll: Roll,
    tables: BTreeMap<TableRef, Watchers<Iid>>,
}

impl Default for Witnesses {
    fn default() -> Self { Self { roll: no_roll(), tables: BTreeMap::new() } }
}

impl Witnesses {
    pub(super) fn insert(&mut self, id: InterestId, witness: &WatchedWitness, watch: &mut FeedWatch) {
        assert!(enter(&mut self.roll, id), "a new witness has a fresh registration");
        witness.amend_watch(watch, WatchChange::Register);
        for (table, places) in &witness.dependencies {
            watch_table(self.tables.entry(table.clone()).or_insert_with(no_watchers), &places.depends(), id);
        }
    }

    /// Whether the witness was here to remove.
    pub(super) fn remove(&mut self, id: InterestId, witness: &WatchedWitness, watch: &mut FeedWatch) -> bool {
        if !leave(&mut self.roll, id) { return false; }
        witness.amend_watch(watch, WatchChange::Withdraw);
        for (table, places) in &witness.dependencies {
            // A posting that is already absent is what the removal asks for.
            let Some(watchers) = self.tables.get_mut(table) else { continue };
            unwatch(watchers, &places.depends(), id);
            if watchers.all.is_empty() { self.tables.remove(table); }
        }
        true
    }

    pub(super) fn require_judgment(&mut self) { all_again(&mut self.roll); }

    pub(super) fn is_empty(&self) -> bool { witnesses_step::no_live_witnesses(self.roll.live.len()) }

    /// The witnesses a page must judge: fresh ones, those its activity touched, every one whose premise the keeper
    /// lower bound `judged` or the ordered cut has passed, and every one whose wake the node clock `woken` has passed. The node clock only
    /// selects for rescheduling: the judgment uses the later of ordered time and the keeper bound.
    pub(super) fn candidates(&self, activity: &FeedActivity, ordered: Timestamp, judged: Option<Timestamp>, woken: WallTime) -> BTreeSet<InterestId> {
        let mut found = Found { ids: Vec::new(), sets: Vec::new() };
        to_judge(&self.roll, activity.is_uncertain(), ordered.0, judged.map(|lower| lower.0), woken.as_micros(), &mut found);
        let mut told = BTreeMap::<&TableRef, Told>::new();
        for touch in activity.touches() {
            let (touch, table, place) = touch_parts(touch);
            let Some(watchers) = self.tables.get(table) else { continue };
            disturbed(watchers, touch, place, told.entry(table).or_default(), &mut found);
        }
        let mut ids: BTreeSet<_> = found.ids.into_iter().collect();
        for set in found.sets { ids.extend(set); }
        ids
    }

    pub(super) fn observed(&mut self, id: InterestId, recheck: Option<Recheck>) {
        let due = recheck.map(|at| {
            let (premise, wake) = witnesses_step::due_times(at.premise.0, at.wake.as_micros());
            Due { premise, wake }
        });
        judged(&mut self.roll, id, due);
    }

    pub(super) fn recheck(&self, id: InterestId) -> Option<Recheck> {
        let due = self.roll.of.get(&id).map(|due| (due.premise, due.wake));
        witnesses_step::restore_times(due, |premise, wake| Recheck {
            premise: Timestamp(premise),
            wake: WallTime::from_micros(wake),
        })
    }

    pub(super) fn next_premise(&self) -> Option<Timestamp> {
        witnesses_step::next_deadline(earliest(&self.roll.premises), Timestamp)
    }

    /// The node-clock instant at which the feed next asks the keepers whether a premise has passed.
    pub(super) fn next_wake(&self) -> Option<WallTime> { witnesses_step::next_deadline(earliest(&self.roll.wakes), WallTime::from_micros) }
}

/// The ordered cut or a fresh keeper floor can reach the Store premise.
/// The node wake only schedules a keeper round.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Recheck {
    pub premise: Timestamp,
    pub wake: WallTime,
}

#[cfg(test)]
mod tests {
    use rtdb_index::section::SectionKey;
    use rtdb_keys::lineage::LineageKeys;
    use rtdb_index_witness::witness::{DerivedFootprint, MembershipRange, WitnessEvidence};
    use rtdb_read::{filter::{ValidSelect, WitnessSelection}, summary_witness::SummaryWitness};
    use rtdb_schema::model::TableName;
    use {rtdb_storage_encoding::{index_key::{ordered_component, prefix_range}, coord::{Cut, TimedCut}}, rtdb_value::timestamp::Timestamp, rtdb_domain::scope::ScopeFilter};

    use super::*;

    fn witnessed(
        keys: &LineageKeys, table: &str, place: &[u8], footprint: DerivedFootprint<SummaryWitness>,
    ) -> WatchedWitness {
        selecting(keys, table, BTreeSet::from([place.to_vec()]), footprint)
    }

    fn selecting(
        keys: &LineageKeys, table: &str, places: BTreeSet<Vec<u8>>, footprint: DerivedFootprint<SummaryWitness>,
    ) -> WatchedWitness {
        let selection = WitnessSelection {
            table: TableName::new("app", table).unwrap(), partition_in: places, partition_prefixes: BTreeSet::new(), valid: ValidSelect::All,
        };
        let cut = TimedCut { basis: Cut::new([1; 16], 4), system_time: Timestamp(10) };
        let evidence = WitnessEvidence::new(cut, 0, &ScopeFilter::Database, selection, footprint, Timestamp(10));
        WatchedWitness::new(WitnessInterest::new(evidence, None, false), |table, place| keys.change_place(table, place))
    }

    #[test]
    fn an_empty_captured_scope_does_not_expand_to_the_original_selection() {
        let keys = LineageKeys::derive(&[7; 32]).unwrap();
        for selected in [BTreeSet::new(), BTreeSet::from([b"home".to_vec()])] {
            let scope = DerivedFootprint::rows(BTreeSet::new(), None);
            let witness = selecting(&keys, "data", selected, scope);
            let root = &witness.dependencies[&TableRef::new("app", "data")];
            assert!(!root.whole);
            assert!(root.exact.is_empty());
        }
    }

    #[test]
    fn a_touched_page_selects_only_witnesses_of_its_table_place_or_membership() {
        let keys = LineageKeys::derive(&[7; 32]).unwrap();
        let data = TableRef::new("app", "data");
        let registry = TableRef::new("app", "registry");
        let member = MembershipRange {
            section: SectionKey { table: registry.clone(), identity: [7; 32], generation: 1 },
            range: prefix_range(ordered_component(b"roster")), place: b"roster".to_vec(),
            family: b"team".to_vec(), arity: 1, member_column: 0, valid: None,
        };
        let mut witnesses = Witnesses::default();
        let mut watch = FeedWatch::default();
        for (id, table, place, footprint) in [
            (1, "data", b"home".as_slice(), DerivedFootprint::rows(BTreeSet::from([b"home".to_vec()]), None).with_membership(member)),
            (2, "other", b"home".as_slice(), DerivedFootprint::place_selection()),
            (3, "data", b"away".as_slice(), DerivedFootprint::place_selection()),
        ] {
            witnesses.insert(id, &witnessed(&keys, table, place, footprint), &mut watch);
            witnesses.observed(id, None);
        }

        let mut page = FeedActivity::default();
        page.record(FeedTouch::Place(data.clone(), keys.change_place(&data, b"home")));
        assert_eq!(witnesses.candidates(&page, Timestamp(10), None, WallTime::from_micros(20)), BTreeSet::from([1]));

        let mut membership = FeedActivity::default();
        membership.record(FeedTouch::Place(registry.clone(), keys.change_place(&registry, b"roster")));
        assert_eq!(witnesses.candidates(&membership, Timestamp(10), None, WallTime::from_micros(20)), BTreeSet::from([1]));
    }

    #[test]
    fn a_touch_at_a_new_place_selects_an_answer_over_every_place() {
        let keys = LineageKeys::derive(&[7; 32]).unwrap();
        let data = TableRef::new("app", "data");
        let found = || {
            let section = SectionKey { table: data.clone(), identity: [7; 32], generation: 1 };
            DerivedFootprint::ranges(section, vec![prefix_range(ordered_component(b"home"))])
        };
        let mut witnesses = Witnesses::default();
        let mut watch = FeedWatch::default();
        for (id, places) in [(1, BTreeSet::new()), (2, BTreeSet::from([b"home".to_vec()]))] {
            witnesses.insert(id, &selecting(&keys, "data", places, found()), &mut watch);
            witnesses.observed(id, None);
        }
        let mut page = FeedActivity::default();
        page.record(FeedTouch::Place(data.clone(), keys.change_place(&data, b"away")));
        assert_eq!(witnesses.candidates(&page, Timestamp(10), None, WallTime::from_micros(20)), BTreeSet::from([1]));
    }

    #[test]
    fn exact_membership_watches_keep_registry_corrections_without_router_wakes() {
        let keys = LineageKeys::derive(&[7; 32]).unwrap();
        let data = TableRef::new("app", "data");
        let section = SectionKey { table: data.clone(), identity: [1; 32], generation: 1 };
        let member = MembershipRange {
            section: SectionKey { table: data.clone(), identity: [2; 32], generation: 1 },
            range: prefix_range(ordered_component(b"roster")), place: b"roster".to_vec(),
            family: b"team".to_vec(), arity: 1, member_column: 0, valid: None,
        };
        let footprint = DerivedFootprint::exact_vector_ranges(section, vec![prefix_range(ordered_component(b"home"))])
            .with_membership(member);
        let witness = witnessed(&keys, "data", b"home", footprint);
        let mut witnesses = Witnesses::default();
        let mut watch = FeedWatch::default();
        witnesses.insert(1, &witness, &mut watch);
        witnesses.observed(1, None);
        assert!(!watch.watches_router_table(&data));
        let mut page = FeedActivity::default();
        let wall = WallTime::from_micros(20);
        page.record(FeedTouch::Router(data.clone(), keys.change_place(&data, b"home")));
        assert!(witnesses.candidates(&page, Timestamp(10), None, wall).is_empty());
        page.record(FeedTouch::Place(data.clone(), keys.change_place(&data, b"roster")));
        assert_eq!(witnesses.candidates(&page, Timestamp(10), None, wall), BTreeSet::from([1]));
    }

    #[test]
    fn many_places_share_whole_table_candidates_without_losing_exact_or_fresh_ids() {
        let keys = LineageKeys::derive(&[7; 32]).unwrap();
        let data = TableRef::new("app", "data");
        let mut witnesses = Witnesses::default();
        let mut watch = FeedWatch::default();
        let section = SectionKey { table: data.clone(), identity: [1; 32], generation: 1 };
        let wide = witnessed(&keys, "data", b"home", DerivedFootprint::ranges(section, vec![(vec![], vec![])]));
        witnesses.insert(1, &wide, &mut watch);
        witnesses.observed(1, None);
        for (id, place) in [(2, b"a"), (3, b"b"), (4, b"c"), (5, b"d")] {
            witnesses.insert(id, &witnessed(&keys, "data", place, DerivedFootprint::place_selection()), &mut watch);
            if id != 5 { witnesses.observed(id, None); }
        }
        let mut page = FeedActivity::default();
        for place in [b"a", b"b", b"x", b"y"] {
            page.record(FeedTouch::Place(data.clone(), keys.change_place(&data, place)));
        }
        let now = WallTime::from_micros(20);
        assert_eq!(witnesses.candidates(&page, Timestamp(10), None, now), BTreeSet::from([1, 2, 3, 5]));
        witnesses.remove(1, &wide, &mut watch);
        assert_eq!(witnesses.candidates(&page, Timestamp(10), None, now), BTreeSet::from([2, 3, 5]));
        page.record(FeedTouch::Table(data));
        assert_eq!(witnesses.candidates(&page, Timestamp(10), None, now), BTreeSet::from([2, 3, 4, 5]));
    }

    #[test]
    fn the_keeper_bound_selects_passed_premises_and_the_node_clock_only_reschedules() {
        let keys = LineageKeys::derive(&[7; 32]).unwrap();
        let witness = witnessed(&keys, "data", b"home", DerivedFootprint::place_selection());
        let recheck = |premise, wake| Some(Recheck { premise: Timestamp(premise), wake: WallTime::from_micros(wake) });
        let mut witnesses = Witnesses::default();
        let mut watch = FeedWatch::default();
        // Witness 8's wake was converted under a lead the node clock has since lost: its premise has passed the
        // keeper bound although its wake has not.
        for (id, premise, wake) in [(7, 45, 45), (8, 30, 90), (9, 60, 60), (10, 40, 40)] {
            witnesses.insert(id, &witness, &mut watch);
            witnesses.observed(id, recheck(premise, wake));
        }
        witnesses.observed(9, recheck(70, 70));
        witnesses.remove(10, &witness, &mut watch);
        assert_eq!(witnesses.next_wake(), Some(WallTime::from_micros(45)));
        let idle = FeedActivity::default();
        assert!(witnesses.candidates(&idle, Timestamp(10), None, WallTime::from_micros(44)).is_empty());
        assert_eq!(witnesses.candidates(&idle, Timestamp(10), Some(Timestamp(35)), WallTime::from_micros(44)), BTreeSet::from([8]),
            "a premise the keeper bound passed is judged although the node clock has not reached its wake");
        assert_eq!(witnesses.candidates(&idle, Timestamp(10), None, WallTime::from_micros(50)), BTreeSet::from([7]),
            "a passed wake with no keeper answer is rescheduled, judged at the cut");
        assert_eq!(witnesses.candidates(&idle, Timestamp(10), Some(Timestamp(45)), WallTime::from_micros(46)), BTreeSet::from([7, 8]));
        assert_eq!(witnesses.next_premise(), Some(Timestamp(30)));
        assert_eq!(witnesses.candidates(&idle, Timestamp(30), None, WallTime::from_micros(0)), BTreeSet::from([8]));
        assert_eq!(witnesses.candidates(&idle, Timestamp(40), Some(Timestamp(35)), WallTime::from_micros(0)), BTreeSet::from([8]));
        witnesses.observed(7, None);
        witnesses.observed(8, None);
        assert_eq!(witnesses.next_premise(), Some(Timestamp(70)));
        assert_eq!(witnesses.next_wake(), Some(WallTime::from_micros(70)));
        assert!(witnesses.candidates(&idle, Timestamp(10), Some(Timestamp(69)), WallTime::from_micros(69)).is_empty());
        assert_eq!(witnesses.candidates(&idle, Timestamp(10), Some(Timestamp(70)), WallTime::from_micros(0)), BTreeSet::from([9]));
    }

    #[test]
    fn approximate_vector_witnesses_watch_routers_while_exact_vector_witnesses_do_not() {
        let keys = LineageKeys::derive(&[7; 32]).unwrap();
        let exact_table = TableRef::new("app", "exact_vecs");
        let approx_table = TableRef::new("app", "approx_vecs");
        let range = prefix_range(ordered_component(b"home"));
        let exact_section = SectionKey { table: exact_table.clone(), identity: [1; 32], generation: 1 };
        let approx_section = SectionKey { table: approx_table.clone(), identity: [2; 32], generation: 1 };

        let mut witnesses = Witnesses::default();
        let mut watch = FeedWatch::default();
        let exact_witness = witnessed(&keys, "exact_vecs", b"home", DerivedFootprint::exact_vector_ranges(exact_section, vec![range.clone()]));
        witnesses.insert(1, &exact_witness, &mut watch);
        witnesses.observed(1, None);
        assert!(!watch.watches_router_table(&exact_table));

        let approx_witness = witnessed(&keys, "approx_vecs", b"home", DerivedFootprint::ranges(approx_section, vec![range]));
        witnesses.insert(2, &approx_witness, &mut watch);
        witnesses.observed(2, None);
        assert!(!watch.watches_router_table(&exact_table));
        assert!(watch.watches_router_table(&approx_table));
        witnesses.insert(3, &approx_witness, &mut watch);
        witnesses.remove(3, &approx_witness, &mut watch);
        witnesses.remove(3, &approx_witness, &mut watch);
        assert!(watch.watches_router_table(&approx_table));

        let same_table = SectionKey { table: approx_table.clone(), identity: [2; 32], generation: 1 };
        let exact = witnessed(&keys, "approx_vecs", b"home", DerivedFootprint::exact_vector_ranges(
            same_table, vec![prefix_range(ordered_component(b"home"))],
        ));
        witnesses.insert(4, &exact, &mut watch);
        witnesses.observed(4, None);
        let mut calibration = FeedActivity::default();
        calibration.record(FeedTouch::Router(approx_table.clone(), keys.change_place(&approx_table, b"away")));
        assert!(witnesses.candidates(&calibration, Timestamp(10), None, WallTime::from_micros(20)).is_empty());
        calibration.record(FeedTouch::Router(approx_table.clone(), keys.change_place(&approx_table, b"home")));
        assert_eq!(witnesses.candidates(&calibration, Timestamp(10), None, WallTime::from_micros(20)), BTreeSet::from([2]));
        calibration.record(FeedTouch::Place(approx_table.clone(), keys.change_place(&approx_table, b"home")));
        assert_eq!(witnesses.candidates(&calibration, Timestamp(10), None, WallTime::from_micros(20)), BTreeSet::from([2, 4]));
        witnesses.remove(2, &approx_witness, &mut watch);
        assert_eq!(witnesses.candidates(&calibration, Timestamp(10), None, WallTime::from_micros(20)), BTreeSet::from([4]));
        assert!(!watch.watches_router_table(&approx_table));
    }
}
