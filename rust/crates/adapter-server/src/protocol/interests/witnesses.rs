use std::collections::{BTreeMap, BTreeSet, HashMap};

use rtdb_database::read_progress::{FeedActivity, FeedTouch, FeedWatch};
use rtdb_effects::WallTime;
use rtdb_keys::lineage::LineageKeys;
use rtdb_typed::interest::WitnessInterest;
use rtdb_value::{
    id::{Iid, TableRef},
    index_key::{ordered_place, prefix_range, split_ordered_place},
};

use super::InterestId;

/// A redeemed witness with its conservative table and place postings.
pub struct WatchedWitness {
    pub interest: WitnessInterest,
    dependencies: BTreeMap<TableRef, Places>,
    router_tables: BTreeSet<TableRef>,
}

#[derive(Default)]
struct Places {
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
            if !selection.families.is_empty() || footprint.is_place_selection() && selection.places.is_empty() {
                root.include(keys, &data, None);
            }
            for place in &selection.places {
                root.include(keys, &data, Some(place));
            }
        }
        for membership in footprint.memberships() {
            let table = &membership.section.table;
            dependencies.entry(table.clone()).or_default().include(keys, table, Some(&membership.place));
        }
        let mut ranged = BTreeSet::new();
        footprint.visit_ranges(|section, (lo, hi)| {
            ranged.insert(section.clone());
            if footprint.memberships().any(|membership| membership.section == *section && membership.range.0.as_slice() == lo.as_slice()
                && membership.range.1.as_slice() == hi.as_slice())
            {
                return;
            }
            let table = &section.table;
            let single_place = split_ordered_place(lo).and_then(|(place, _)| {
                let (_, end) = prefix_range(ordered_place(&place));
                (!hi.is_empty() && hi.as_slice() <= end.as_slice()).then_some(place)
            });
            dependencies.entry(table.clone()).or_default().include(keys, table, single_place.as_deref());
        });
        for section in footprint.sections() {
            // Some routing or summary premises carry a section even when they visit no finite range.
            if !ranged.contains(section) {
                dependencies.entry(section.table.clone()).or_default().include(keys, &section.table, None);
            }
        }
        let router_tables = footprint.router_sections().map(|section| section.table.clone()).collect();
        Self { interest, dependencies, router_tables }
    }
}

/// A table definition change selects every witness registered under the table; a row touch
/// selects its place and the table-wide witnesses. An unlocated address selects the whole table.
#[derive(Default)]
struct TableWitnesses {
    all: BTreeSet<InterestId>,
    whole: BTreeSet<InterestId>,
    router: BTreeSet<InterestId>,
    places: HashMap<Iid, BTreeSet<InterestId>>,
}

#[derive(Default)]
pub(super) struct Witnesses {
    live: BTreeSet<InterestId>,
    fresh: BTreeSet<InterestId>,
    tables: BTreeMap<TableRef, TableWitnesses>,
    next_expiry: Expiries,
}

impl Witnesses {
    pub(super) fn insert(&mut self, id: InterestId, witness: &WatchedWitness) {
        self.live.insert(id);
        self.fresh.insert(id);
        for (table, places) in &witness.dependencies {
            let watchers = self.tables.entry(table.clone()).or_default();
            watchers.all.insert(id);
            if places.whole { watchers.whole.insert(id); }
            if witness.router_tables.contains(table) { watchers.router.insert(id); }
            for &place in &places.exact {
                watchers.places.entry(place).or_default().insert(id);
            }
        }
    }

    pub(super) fn remove(&mut self, id: InterestId, witness: &WatchedWitness) {
        if !self.live.remove(&id) { return; }
        self.fresh.remove(&id);
        self.next_expiry.remove(id);
        for (table, places) in &witness.dependencies {
            let watchers = self.tables.get_mut(table).expect("a witness indexes its tables");
            watchers.all.remove(&id);
            watchers.whole.remove(&id);
            watchers.router.remove(&id);
            for place in &places.exact {
                let ids = watchers.places.get_mut(place).expect("a witness indexes its places");
                ids.remove(&id);
                if ids.is_empty() { watchers.places.remove(place); }
            }
            if watchers.all.is_empty() { self.tables.remove(table); }
        }
    }

    pub(super) fn require_judgment(&mut self) { self.fresh.extend(&self.live); }

    pub(super) fn is_empty(&self) -> bool { self.live.is_empty() }

    pub(super) fn add_to(&self, watch: &mut FeedWatch) {
        for (table, witnesses) in &self.tables {
            watch.witness_table(table.clone());
            if !witnesses.router.is_empty() {
                watch.router_table(table.clone());
            }
            if !witnesses.whole.is_empty() {
                watch.whole(table.clone());
            } else {
                for &place in witnesses.places.keys() { watch.place_digest(table.clone(), place); }
            }
        }
    }

    pub(super) fn candidates(&self, activity: &FeedActivity, now: WallTime) -> BTreeSet<InterestId> {
        if activity.is_uncertain() { return self.live.clone(); }
        let mut ids = self.fresh.clone();
        self.next_expiry.due(now, &mut ids);
        for touch in activity.touches() {
            let (table, place) = match touch {
                FeedTouch::Table(table) => (table, None),
                FeedTouch::Place(table, place) => (table, Some(place)),
            };
            let Some(watchers) = self.tables.get(table) else { continue; };
            if let Some(place) = place {
                ids.extend(&watchers.whole);
                if let Some(matches) = watchers.places.get(place) { ids.extend(matches); }
            } else {
                ids.extend(&watchers.all);
            }
        }
        ids
    }

    pub(super) fn observed(&mut self, id: InterestId, expires: Option<WallTime>) {
        self.fresh.remove(&id);
        self.next_expiry.remove(id);
        if self.live.contains(&id) && let Some(at) = expires {
            self.next_expiry.insert(at, id);
        }
    }

    pub(super) fn next_expiry(&self) -> Option<WallTime> { self.next_expiry.heap.first().map(|(at, _)| *at) }
}

/// Indexed min-heap. Removing an interest or replacing a deadline leaves no stale entries.
#[derive(Default)]
struct Expiries {
    heap: Vec<(WallTime, InterestId)>,
    positions: HashMap<InterestId, usize>,
}

impl Expiries {
    fn insert(&mut self, at: WallTime, id: InterestId) {
        let slot = self.heap.len();
        self.heap.push((at, id));
        self.positions.insert(id, slot);
        self.up(slot);
    }

    fn remove(&mut self, id: InterestId) {
        let Some(slot) = self.positions.remove(&id) else { return; };
        self.heap.swap_remove(slot);
        if let Some(&(_, moved)) = self.heap.get(slot) {
            self.positions.insert(moved, slot);
            if self.up(slot) == slot { self.down(slot); }
        }
    }

    fn swap(&mut self, left: usize, right: usize) {
        self.heap.swap(left, right);
        self.positions.insert(self.heap[left].1, left);
        self.positions.insert(self.heap[right].1, right);
    }

    fn up(&mut self, mut slot: usize) -> usize {
        while slot > 0 {
            let parent = (slot - 1) / 2;
            if self.heap[parent] <= self.heap[slot] { break; }
            self.swap(parent, slot);
            slot = parent;
        }
        slot
    }

    fn down(&mut self, mut slot: usize) {
        loop {
            let left = slot * 2 + 1;
            let right = left + 1;
            let Some(first) = self.heap.get(left) else { break; };
            let child = if self.heap.get(right).is_some_and(|second| second < first) { right } else { left };
            if self.heap[slot] <= self.heap[child] { break; }
            self.swap(slot, child);
            slot = child;
        }
    }

    fn due(&self, now: WallTime, ids: &mut BTreeSet<InterestId>) {
        fn visit(heap: &[(WallTime, InterestId)], at: usize, now: WallTime, ids: &mut BTreeSet<InterestId>) {
            let Some(&(expires, id)) = heap.get(at).filter(|(expires, _)| *expires <= now) else { return; };
            debug_assert!(expires <= now);
            ids.insert(id);
            visit(heap, at * 2 + 1, now, ids);
            visit(heap, at * 2 + 2, now, ids);
        }
        visit(&self.heap, 0, now, ids);
    }
}

#[cfg(test)]
mod tests {
    use rtdb_index::section::SectionKey;
    use rtdb_index_witness::witness::{DerivedFootprint, MembershipRange, WitnessEvidence};
    use rtdb_typed::{filter::{ValidSelect, WitnessSelection}, model::TableName, summary_witness::SummaryWitness};
    use rtdb_value::{coord::{Cut, TimedCut}, labels::ReaderScope, timestamp::Timestamp};

    use super::*;

    fn witnessed(
        keys: &LineageKeys, table: &str, place: &[u8], footprint: DerivedFootprint<SummaryWitness>,
    ) -> WatchedWitness {
        let selection = WitnessSelection {
            table: TableName::new("app", table).unwrap(),
            places: BTreeSet::from([place.to_vec()]), families: BTreeSet::new(), valid: ValidSelect::All,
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
        for (id, table, place, footprint) in [
            (1, "data", b"home".as_slice(), DerivedFootprint::rows(BTreeSet::from([b"home".to_vec()]), None).with_membership(member)),
            (2, "other", b"home".as_slice(), DerivedFootprint::place_selection()),
            (3, "data", b"away".as_slice(), DerivedFootprint::place_selection()),
        ] {
            witnesses.insert(id, &witnessed(&keys, table, place, footprint));
            witnesses.observed(id, None);
        }

        let mut page = FeedActivity::default();
        page.record(FeedTouch::Place(data.clone(), keys.change_place(&data, b"home")));
        assert_eq!(witnesses.candidates(&page, WallTime::from_micros(20)), BTreeSet::from([1]));

        let mut membership = FeedActivity::default();
        membership.record(FeedTouch::Place(registry.clone(), keys.change_place(&registry, b"roster")));
        assert_eq!(witnesses.candidates(&membership, WallTime::from_micros(20)), BTreeSet::from([1]));
    }

    #[test]
    fn the_clock_selects_due_witnesses_without_a_touch_and_replacement_removes_old_deadlines() {
        let keys = LineageKeys::derive(&[7; 32]).unwrap();
        let witness = witnessed(&keys, "data", b"home", DerivedFootprint::place_selection());
        let mut witnesses = Witnesses::default();
        for (id, at) in [(7, 45), (8, 30), (9, 60), (10, 40)] {
            witnesses.insert(id, &witness);
            witnesses.observed(id, Some(WallTime::from_micros(at)));
        }
        witnesses.observed(8, Some(WallTime::from_micros(80)));
        witnesses.remove(10, &witness);
        assert_eq!(witnesses.next_expiry(), Some(WallTime::from_micros(45)));
        let idle = FeedActivity::default();
        assert!(witnesses.candidates(&idle, WallTime::from_micros(44)).is_empty());
        assert_eq!(witnesses.candidates(&idle, WallTime::from_micros(60)), BTreeSet::from([7, 9]));
        witnesses.observed(7, None);
        assert_eq!(witnesses.next_expiry(), Some(WallTime::from_micros(60)));
        assert_eq!(witnesses.candidates(&idle, WallTime::from_micros(60)), BTreeSet::from([9]));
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
        let exact_witness = witnessed(&keys, "exact_vecs", b"home", DerivedFootprint::exact_vector_ranges(exact_section, vec![range.clone()]));
        witnesses.insert(1, &exact_witness);
        witnesses.observed(1, None);
        let mut watch = FeedWatch::default();
        witnesses.add_to(&mut watch);
        assert!(!watch.watches_router_table(&exact_table));

        let approx_witness = witnessed(&keys, "approx_vecs", b"home", DerivedFootprint::ranges(approx_section, vec![range]));
        witnesses.insert(2, &approx_witness);
        witnesses.observed(2, None);
        let mut watch = FeedWatch::default();
        witnesses.add_to(&mut watch);
        assert!(!watch.watches_router_table(&exact_table));
        assert!(watch.watches_router_table(&approx_table));

        // Calibration activity routed to (approx_table, home) selects the approximate vector watcher.
        let mut calibration = FeedActivity::default();
        calibration.record(FeedTouch::Place(approx_table.clone(), keys.change_place(&approx_table, b"home")));
        assert_eq!(witnesses.candidates(&calibration, WallTime::from_micros(20)), BTreeSet::from([2]));
    }
}
