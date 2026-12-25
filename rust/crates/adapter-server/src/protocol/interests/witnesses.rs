use std::collections::{BTreeMap, BTreeSet, HashMap};

use rtdb_database::read_progress::{FeedActivity, FeedTouch, FeedWatch, WatchChange};
use logkeeper_contract::effects::WallTime;
use rtdb_keys::lineage::LineageKeys;
use rtdb_typed::interest::WitnessInterest;
use rtdb_value::{
    id::{Iid, TableRef},
    timestamp::Timestamp,
};

use super::{InterestId, interval_step::{Selects, Told, Touch, selects}};

mod premise;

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
    fn include(&mut self, keys: &LineageKeys, table: &TableRef, place: Option<&[u8]>) {
        match place {
            Some(place) if !self.whole => { self.exact.insert(keys.change_place(table, place)); }
            None => {
                self.whole = true;
                self.exact.clear();
            }
            Some(_) => {}
        }
    }
}

impl WatchedWitness {
    fn amend_watch(&self, watch: &mut FeedWatch, change: WatchChange) {
        for (table, places) in &self.dependencies {
            watch.witness_table(table.clone(), change);
            if places.router { watch.router_table(table.clone(), change); }
            if places.whole { watch.whole(table.clone(), change); }
            for &place in &places.exact { watch.place_digest(table.clone(), place, change); }
        }
    }

    pub fn new(interest: WitnessInterest, keys: &LineageKeys) -> Self {
        let selection = interest.evidence.selection();
        let data = selection.table.table_ref();
        let footprint = interest.evidence.footprint();
        let mut dependencies = BTreeMap::<TableRef, Places>::new();
        // Always index the data definition, including a selection whose membership set is empty.
        let root = dependencies.entry(data.clone()).or_default();
        if let Some((places, _)) = footprint.row_scope() {
            for place in places {
                root.include(keys, &data, Some(place));
            }
        } else if footprint.membership().is_none() {
            if selection.predicate().grows() {
                root.include(keys, &data, None);
            }
            for place in &selection.places {
                root.include(keys, &data, Some(place));
            }
        }
        footprint.visit_watch_places(|section, place| {
            let table = &section.table;
            dependencies.entry(table.clone()).or_default().include(keys, table, place);
        });
        for section in footprint.router_sections() {
            dependencies.entry(section.table.clone()).or_default().router = true;
        }
        Self { interest, dependencies }
    }
}

/// A table definition change selects every witness registered under the table; a row touch
/// selects its place and the table-wide witnesses. An unlocated address selects the whole table.
#[derive(Default)]
struct TableWitnesses {
    // Definition posting, with each owner's router dependency on this table.
    all: BTreeMap<InterestId, bool>,
    whole: BTreeSet<InterestId>,
    places: HashMap<Iid, BTreeSet<InterestId>>,
}

#[derive(Default)]
pub(super) struct Witnesses {
    live: BTreeSet<InterestId>,
    fresh: BTreeSet<InterestId>,
    tables: BTreeMap<TableRef, TableWitnesses>,
    rechecks: Rechecks,
}

impl Witnesses {
    pub(super) fn insert(&mut self, id: InterestId, witness: &WatchedWitness, watch: &mut FeedWatch) {
        assert!(self.live.insert(id), "a new witness has a fresh registration");
        witness.amend_watch(watch, WatchChange::Register);
        self.fresh.insert(id);
        for (table, places) in &witness.dependencies {
            let watchers = self.tables.entry(table.clone()).or_default();
            watchers.all.insert(id, places.router);
            if places.whole { watchers.whole.insert(id); }
            for &place in &places.exact {
                watchers.places.entry(place).or_default().insert(id);
            }
        }
    }

    /// Whether the witness was here to remove.
    pub(super) fn remove(&mut self, id: InterestId, witness: &WatchedWitness, watch: &mut FeedWatch) -> bool {
        if !self.live.remove(&id) { return false; }
        witness.amend_watch(watch, WatchChange::Withdraw);
        self.fresh.remove(&id);
        self.rechecks.remove(id);
        for (table, places) in &witness.dependencies {
            // A posting that is already absent is what the removal asks for.
            let Some(watchers) = self.tables.get_mut(table) else { continue };
            watchers.all.remove(&id);
            watchers.whole.remove(&id);
            for place in &places.exact {
                let Some(ids) = watchers.places.get_mut(place) else { continue };
                ids.remove(&id);
                if ids.is_empty() { watchers.places.remove(place); }
            }
            if watchers.all.is_empty() { self.tables.remove(table); }
        }
        true
    }

    pub(super) fn require_judgment(&mut self) { self.fresh.extend(&self.live); }

    pub(super) fn is_empty(&self) -> bool { self.live.is_empty() }

    /// The witnesses a page must judge: fresh ones, those its activity touched, every one whose premise the keeper
    /// lower bound `judged` or the ordered cut has passed, and every one whose wake the node clock `woken` has passed. The node clock only
    /// selects for rescheduling: the judgment uses the later of ordered time and the keeper bound.
    pub(super) fn candidates(&self, activity: &FeedActivity, ordered: Timestamp, judged: Option<Timestamp>, woken: WallTime) -> BTreeSet<InterestId> {
        if activity.is_uncertain() { return self.live.clone(); }
        let mut ids = self.fresh.clone();
        self.rechecks.due(ordered, judged, woken, &mut ids);
        // A definition touch already selects every place in that table.
        // Each other table pays for its whole-table posting only once.
        let mut all = BTreeSet::new();
        let mut whole = BTreeSet::new();
        let mut routed = BTreeSet::new();
        for touch in activity.touches() {
            let (FeedTouch::Table(table) | FeedTouch::Router(table, _) | FeedTouch::Place(table, _)) = touch;
            let Some(watchers) = self.tables.get(table) else { continue; };
            let told = Told { all: all.contains(table), whole: whole.contains(table), routed: routed.contains(table) };
            match touch {
                FeedTouch::Table(_) => {
                    if selects(Touch::Definition, told).all {
                        all.insert(table);
                        ids.extend(watchers.all.keys().copied());
                    }
                }
                FeedTouch::Router(_, place) => {
                    let selected: Selects = selects(Touch::Router, told);
                    let depends = |id: &&InterestId| watchers.all.get(*id) == Some(&true);
                    if selected.whole {
                        routed.insert(table);
                        ids.extend(watchers.whole.iter().filter(depends).copied());
                    }
                    if selected.place && let Some(matches) = watchers.places.get(place) {
                        ids.extend(matches.iter().filter(depends).copied());
                    }
                }
                FeedTouch::Place(_, place) => {
                    let selected = selects(Touch::Place, told);
                    if selected.whole {
                        whole.insert(table);
                        ids.extend(&watchers.whole);
                    }
                    if selected.place && let Some(matches) = watchers.places.get(place) { ids.extend(matches); }
                }
            }
        }
        ids
    }

    pub(super) fn observed(&mut self, id: InterestId, recheck: Option<Recheck>) {
        self.fresh.remove(&id);
        if self.rechecks.of.get(&id).copied() == recheck { return; }
        self.rechecks.remove(id);
        if self.live.contains(&id) && let Some(recheck) = recheck {
            self.rechecks.insert(id, recheck);
        }
    }

    pub(super) fn recheck(&self, id: InterestId) -> Option<Recheck> {
        self.rechecks.of.get(&id).copied()
    }

    pub(super) fn next_premise(&self) -> Option<Timestamp> {
        self.rechecks.by_premise.first().map(|&(at, _)| at)
    }

    /// The node-clock instant at which the feed next asks the keepers whether a premise has passed.
    pub(super) fn next_wake(&self) -> Option<WallTime> { self.rechecks.next_wake() }
}

/// The ordered cut or a fresh keeper floor can reach the Store premise.
/// The node wake only schedules a keeper round.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Recheck {
    pub premise: Timestamp,
    pub wake: WallTime,
}

/// Every stable witness's recheck, ordered both by premise and by wake. Replacing or removing an interest leaves no
/// stale entry in either order.
#[derive(Default)]
struct Rechecks {
    by_premise: BTreeSet<(Timestamp, InterestId)>,
    by_wake: BTreeSet<(WallTime, InterestId)>,
    of: HashMap<InterestId, Recheck>,
}

impl Rechecks {
    fn insert(&mut self, id: InterestId, recheck: Recheck) {
        self.by_premise.insert((recheck.premise, id));
        self.by_wake.insert((recheck.wake, id));
        self.of.insert(id, recheck);
    }

    fn remove(&mut self, id: InterestId) {
        let Some(recheck) = self.of.remove(&id) else { return; };
        self.by_premise.remove(&(recheck.premise, id));
        self.by_wake.remove(&(recheck.wake, id));
    }

    fn next_wake(&self) -> Option<WallTime> { self.by_wake.first().map(|&(at, _)| at) }

    /// The premises ordered time or a keeper lower bound has passed, which must be judged, and the wakes the node clock has passed,
    /// which must be rescheduled.
    fn due(&self, ordered: Timestamp, judged: Option<Timestamp>, woken: WallTime, ids: &mut BTreeSet<InterestId>) {
        // `deadline_selected` is monotone in the premise, so the selected premises are a prefix of the premise order.
        let lower = judged.map(|lower| lower.0);
        ids.extend(self.by_premise.iter().take_while(|&&(premise, _)| {
            premise::deadline_selected(ordered.0, lower, premise.0)
        }).map(|&(_, id)| id));
        ids.extend(self.by_wake.iter().take_while(|&&(wake, _)| wake <= woken).map(|&(_, id)| id));
    }
}

#[cfg(test)]
mod tests {
    use rtdb_index::section::SectionKey;
    use rtdb_index_witness::witness::{DerivedFootprint, MembershipRange, WitnessEvidence};
    use rtdb_typed::{filter::{ValidSelect, WitnessSelection}, model::TableName, summary_witness::SummaryWitness};
    use rtdb_value::{index_key::{ordered_place, prefix_range}, coord::{Cut, TimedCut}, labels::ReaderScope, timestamp::Timestamp};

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
            table: TableName::new("app", table).unwrap(), places, families: BTreeSet::new(), valid: ValidSelect::All,
        };
        let cut = TimedCut { basis: Cut::new([1; 16], 4), system_time: Timestamp(10) };
        let evidence = WitnessEvidence::new(cut, 0, &ReaderScope::Unrestricted, selection, footprint, Timestamp(10));
        WatchedWitness::new(WitnessInterest::new(evidence, None, false), keys)
    }

    #[test]
    fn a_touched_page_selects_only_witnesses_of_its_table_place_or_membership() {
        let keys = LineageKeys::derive(&[7; 32]).unwrap();
        let data = TableRef::new("app", "data");
        let registry = TableRef::new("app", "registry");
        let member = MembershipRange {
            section: SectionKey { table: registry.clone(), identity: [7; 32], generation: 1 },
            range: prefix_range(ordered_place(b"roster")), place: b"roster".to_vec(),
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
            DerivedFootprint::ranges(section, vec![prefix_range(ordered_place(b"home"))])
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
            range: prefix_range(ordered_place(b"roster")), place: b"roster".to_vec(),
            family: b"team".to_vec(), arity: 1, member_column: 0, valid: None,
        };
        let footprint = DerivedFootprint::exact_vector_ranges(section, vec![prefix_range(ordered_place(b"home"))])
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
        let range = prefix_range(ordered_place(b"home"));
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
            same_table, vec![prefix_range(ordered_place(b"home"))],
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
