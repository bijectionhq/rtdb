//! Where a typed submission reaches (SHARD-v2): the physical places its rows, guards and reads lie at, by the placement
//! each table it names holds.
//!
//! A submission over no table the database places is home's work, decided at home as it was before placement ([`Reach::is_home`]).
//! One over placed tables names the places it can name before it reads: each row it writes, each explicit place of a
//! guard, at the [`Place`] the table's placement gives the key's logical place ([`super::placer::place_in`]), and a table
//! not placed at `Home`. What it cannot name before it reads (a family of places, every place, an erase by unit, which
//! reaches every table's versions of a unit, a sealed witness) is `open`: read at every owner at the version below the
//! decision's, as any read of another shard is.
//!
//! A submission is decided by one coordinator, the owner of its [`Reach::anchor`], and the owners of the other places it
//! writes are the participants of the cross-shard transaction it becomes (SHARD-v2 §4). A submission that defines or drops
//! a table, or erases by unit, writes a global record that gates every shard (V6'), decided at `Home`: it names no place
//! another shard owns, since a global mixed with placed writes stays refused (§5, [`Reach::anchor`]).

use std::collections::BTreeSet;

use rtdb_format::log_record::shard::ShardId;
use rtdb_fold_persisted::{history::ShardPlacement, snapshot::Snapshot};
use rtdb_typed::{model::TableName, submit::{Guard, Mutation, Submit}};
use rtdb_value::{cell::Cell, id::{KEY_PLACE_COLUMN, Place, PlacementClass}};

use super::placer::{cell_in, place_in};

/// The places a typed submission reaches.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Reach {
    /// Whether it names a table the database places, or defines one placed.
    placed: bool,
    /// The places it writes: each row's, and `Home` for a table not placed and for the registry.
    places: BTreeSet<Place>,
    /// The cells it writes (SHARD-v2 R57): each row's own, which one owner holds, and the `Home` cell for a table not placed
    /// and for the registry. A row is routed by its cell, never by its place alone.
    cells: BTreeSet<Cell>,
    /// The places its guards read that it names: another owner's places are read at the version below the decision's.
    reads: BTreeSet<Place>,
    /// Whether it reads places it cannot name before it reads.
    open: bool,
    /// Whether it defines or drops a table, or erases by unit: a global record that gates every shard (V6'), decided at `Home`.
    gating: bool,
}

impl Reach {
    /// Whether it touches no placed table: home's work, as before placement.
    pub fn is_home(&self) -> bool { !self.placed }

    /// The places it writes.
    pub fn places(&self) -> &BTreeSet<Place> { &self.places }

    /// The cells it writes: each row's own.
    pub fn cells(&self) -> &BTreeSet<Cell> { &self.cells }

    /// Whether it reads places it cannot name before it reads.
    pub fn is_open(&self) -> bool { self.open }

    /// Whether it writes a global record that gates every shard (V6'): a definition, a drop or an erase by unit.
    pub fn is_gating(&self) -> bool { self.gating }

    /// The place its receipt is anchored at, whose owner coordinates it (SHARD-v2 §4): `Home` for a global record, which
    /// only home decides, and otherwise the least place it writes that is not `Home`, or `Home` where it writes none.
    /// A pure function of the submission and the placement, so a retry anchors where the first attempt did.
    ///
    /// `None` for a global record that writes a place another shard owns: a global mixed with placed writes stays refused
    /// in a cross-shard transaction (SHARD-v2 §5).
    pub fn anchor(&self, placement: &ShardPlacement) -> Option<Place> {
        if self.gating {
            return self.places.iter().all(|place| placement.owner_shards(*place).iter().all(|shard| *shard == ShardId::HOME)).then_some(Place::Home);
        }
        Some(self.places.iter().copied().find(|place| !place.is_home()).unwrap_or(Place::Home))
    }

    /// The shards that own the cells it writes, and its anchor's first cell: its coordinator and its participants.
    pub fn owners(&self, placement: &ShardPlacement) -> BTreeSet<ShardId> {
        let mut owners: BTreeSet<ShardId> = self.cells.iter().map(|cell| placement.owner(*cell).shard).collect();
        owners.extend(self.anchor(placement).map(|anchor| placement.owner(anchor.anchor_cell()).shard));
        owners
    }

    /// Whether deciding it reads or writes anything a shard other than `own` holds, which a writer with no peers cannot do:
    /// a place it names that another shard owns, or any place at all where it is open and another shard holds one.
    pub fn reaches_beyond(&self, placement: &ShardPlacement, own: ShardId) -> bool {
        let other = |place: &Place| placement.owner_shards(*place).iter().any(|shard| *shard != own);
        self.cells.iter().any(|cell| placement.owner(*cell).shard != own) || self.reads.iter().any(other)
            || (self.open && placement.shards().chain([ShardId::HOME]).any(|shard| {
                shard != own && (shard == ShardId::HOME || !placement.ranges_of(shard).is_empty())
            }))
    }
}

/// Where `submit` reaches, by `snapshot`'s placement of each table it names (and the placement each of its own defines
/// declares). A submission that names no placed table, and defines none, reaches no place: [`Reach::is_home`].
pub fn reach(snapshot: &Snapshot, submit: &Submit) -> Reach {
    let defined: std::collections::BTreeMap<TableName, PlacementClass> = submit.all_ops().filter_map(|op| match op {
        Mutation::Define(def) | Mutation::DefineGoverned { def, .. } | Mutation::DefineWithCoverage { def, .. } => def.place_by.as_ref()
            .map(|_| (def.table.clone(), PlacementClass::PlaceBy { column: KEY_PLACE_COLUMN.into() })),
        _ => None,
    }).collect();
    let class = |table: &TableName| defined.get(table).cloned().unwrap_or_else(|| snapshot.placement(&table.table_ref()).clone());
    let placed_tables: BTreeSet<TableName> = submit.tables().into_iter().filter(|table| !class(table).is_home()).collect();
    let erases = submit.erases() && snapshot.has_placed_tables();
    let witnessed = submit.all_guards().any(|guard| matches!(guard, Guard::Witnessed { .. } | Guard::Answer { .. })) && snapshot.has_placed_tables();
    if placed_tables.is_empty() && !erases && !witnessed {
        return Reach::default();
    }
    let keys = snapshot.lineage_keys();
    let gating = submit.all_ops().any(|op| matches!(op,
        Mutation::Define(_) | Mutation::DefineGoverned { .. } | Mutation::DefineWithCoverage { .. } | Mutation::Stage { .. } | Mutation::DropTable { .. } | Mutation::Erase(_)));
    let mut reach = Reach { placed: true, places: BTreeSet::new(), cells: BTreeSet::new(), reads: BTreeSet::new(), open: erases || witnessed, gating };
    let place_of = |places: &mut BTreeSet<Place>, table: &TableName, place: &[u8]| {
        places.insert(place_in(keys, &class(table), place));
    };
    for condition in submit.unique_conditions() {
        place_of(&mut reach.reads, &condition.table, &condition.place);
    }
    // The tables whose rows the submission writes: each lies at Home where no `place_by` places it, with its registry.
    let mut written: BTreeSet<TableName> = BTreeSet::new();
    for (table, key) in submit.rows() {
        written.insert(table.clone());
        match rtdb_value::place::split_key(&key) {
            Some((place, _)) => {
                place_of(&mut reach.places, &table, place);
                let located = place_in(keys, &class(&table), place);
                reach.cells.insert(cell_in(keys, &table.table_ref(), located, &key));
            }
            None => reach.open = true,
        }
    }
    for guard in submit.all_guards() {
        let Some(predicate) = guard.predicate() else { continue };
        if class(&predicate.table).is_home() {
            reach.reads.insert(Place::Home);
        } else if predicate.every_place() || !predicate.families.is_empty() {
            reach.open = true;
        } else {
            for place in &predicate.places {
                place_of(&mut reach.reads, &predicate.table, place);
            }
        }
    }
    for op in submit.all_ops() {
        match op {
            // A definition and a drop write the registry row, which lies at `Home`; a drop empties every place of its table.
            Mutation::Define(def) | Mutation::DefineGoverned { def, .. } | Mutation::DefineWithCoverage { def, .. } => {
                written.insert(def.table.clone());
                reach.places.insert(Place::Home);
                reach.cells.insert(Cell::Home);
            }
            Mutation::Stage { table, .. } | Mutation::DropTable { table, .. } => {
                written.insert(table.clone());
                reach.places.insert(Place::Home);
                reach.cells.insert(Cell::Home);
            }
            Mutation::RequireUnique(condition) => place_of(&mut reach.reads, &condition.table, &condition.place),
            Mutation::Put { .. } | Mutation::Delete { .. } | Mutation::Add(_) | Mutation::Erase(_)
            | Mutation::RowDeadline(_) | Mutation::Reaction(_) | Mutation::SweepExpired(_) | Mutation::Retract { .. } | Mutation::MoveBounds(_) => {}
        }
    }
    for add in submit.all_adds() { written.insert(add.table.clone()); }
    if written.iter().any(|table| class(table).is_home()) {
        reach.places.insert(Place::Home);
        reach.cells.insert(Cell::Home);
    }
    reach
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use rtdb_format::log_record::shard::{PlaceRange, ShardRecord};
    use rtdb_fold_persisted::history::DbHead;
    use rtdb_typed::submit::{Key, RowDeadlineAddress, RowDeadlineEdit};
    use rtdb_history::row_deadline::Edit;
    use rtdb_value::place::row_key;

    use super::*;

    fn placement(shard: u32, start: u8, end: u8) -> ShardPlacement {
        let record = ShardRecord::Place {
            places: vec![PlaceRange::Prefixes { start: [start, 0, 0, 0], end: Some([end, 0, 0, 0]) }], shard: ShardId(shard), epoch: 1, seat: None,
        };
        DbHead::genesis([1; 16]).fold_shard_record(&record, 5).unwrap().shard_placement().clone()
    }

    fn reaching(places: &[Place], open: bool) -> Reach {
        let cells = places.iter().map(|place| Cell::in_place(*place, 0)).collect();
        Reach { placed: true, places: places.iter().copied().collect(), cells, reads: BTreeSet::new(), open, gating: false }
    }

    fn global(places: &[Place]) -> Reach { Reach { gating: true, ..reaching(places, true) } }

    #[test]
    fn a_submission_naming_no_placed_table_is_home_s_work_and_reaches_no_place() {
        assert!(Reach::default().is_home());
        assert!(!reaching(&[], false).is_home());
    }

    #[test]
    fn a_deadline_only_submit_routes_to_the_owner_of_its_row() {
        let store = rtdb_unit_store::memory::writer();
        let budget = rtdb_budget::memory::MemoryBudget::new(1 << 20);
        let head = crate::transact::HeadState::empty(
            rtdb_value::coord::SpaceId([3; 32]), DbHead::genesis([1; 16]), &store,
            rtdb_fold_persisted::catalog::PageCache::new(Arc::clone(&budget)), rtdb_format::trie::TrieConfig::default(),
            rtdb_keys::memory::lineage_keys(),
        );
        let table = TableName::new("app", "wake").unwrap().table_ref();
        let class = PlacementClass::PlaceBy { column: KEY_PLACE_COLUMN.into() };
        let snapshot = head.snapshot().with_declared_placements(&[(table.clone(), class.clone())].into()).unwrap();
        let two = placement(2, 0x40, 0x80);
        let (place, anchor) = (0u16..).map(|id| {
            let place = id.to_be_bytes();
            (place, place_in(snapshot.lineage_keys(), &class, &place))
        }).find(|(_, anchor)| two.sole_owner(*anchor).is_some_and(|owner| owner.shard == ShardId(2))).unwrap();
        let submit = Submit {
            database_id: [0; 32], retry_key: vec![1], guards: vec![], alternative: None, within: None,
            ops: vec![Mutation::RowDeadline(RowDeadlineEdit {
                address: RowDeadlineAddress {
                    key: Key { table, bytes: row_key(&place, b"duty").into() }, role: "work".into(),
                },
                edit: Edit::Cancel { event_id: uuid::Uuid::from_u128(1) },
            })],
        };
        let reach = reach(&snapshot, &submit);
        assert_eq!(reach.places(), &BTreeSet::from([anchor]));
        assert_eq!(reach.cells().len(), 1, "a row is one cell");
        assert_eq!(reach.cells().iter().next().unwrap().place(), anchor, "in its place");
        assert_eq!(reach.anchor(&two), Some(anchor));
        assert_eq!(reach.owners(&two), BTreeSet::from([ShardId(2)]));
    }

    #[test]
    fn a_submission_anchors_at_the_least_place_it_writes_that_is_not_home_and_its_owner_coordinates() {
        let two = placement(2, 0x40, 0x80);
        let (a, b) = (Place::At([0x50, 0, 0, 1]), Place::At([0x50, 0, 0, 2]));
        let reach = reaching(&[b, a], false);
        assert_eq!(reach.anchor(&two), Some(a), "the anchor is the least place it writes");
        assert_eq!(reach.owners(&two), BTreeSet::from([ShardId(2)]));
        let at_home = reaching(&[Place::Home, Place::At([0x10, 0, 0, 0])], false);
        assert_eq!(at_home.anchor(&two), Some(Place::At([0x10, 0, 0, 0])), "home coordinates a submission whose places it owns");
        assert_eq!(at_home.owners(&two), BTreeSet::from([ShardId::HOME]));
        assert_eq!(reaching(&[Place::Home], false).anchor(&two), Some(Place::Home), "a Home table anchors at Home");
        assert_eq!(reaching(&[], false).anchor(&two), Some(Place::Home), "a submission that writes no place anchors at Home");
    }

    #[test]
    fn a_submission_across_owners_is_anchored_and_every_owner_is_a_participant() {
        let two = placement(2, 0x40, 0x80);
        let across = reaching(&[Place::At([0x50, 0, 0, 0]), Place::At([0x10, 0, 0, 0])], false);
        assert_eq!(across.anchor(&two), Some(Place::At([0x10, 0, 0, 0])), "the least place coordinates");
        assert_eq!(across.owners(&two), BTreeSet::from([ShardId::HOME, ShardId(2)]));
        let with_home_table = reaching(&[Place::At([0x50, 0, 0, 0]), Place::Home], false);
        assert_eq!(with_home_table.anchor(&two), Some(Place::At([0x50, 0, 0, 0])));
        assert_eq!(with_home_table.owners(&two), BTreeSet::from([ShardId::HOME, ShardId(2)]), "a Home table is home's share");
    }

    #[test]
    fn a_global_record_anchors_at_home_and_is_refused_where_it_writes_a_place_another_shard_owns() {
        let two = placement(2, 0x40, 0x80);
        assert_eq!(global(&[]).anchor(&two), Some(Place::Home), "an erase writes no place of its own");
        assert_eq!(global(&[Place::Home, Place::At([0x10, 0, 0, 0])]).anchor(&two), Some(Place::Home));
        assert_eq!(global(&[Place::Home, Place::At([0x50, 0, 0, 0])]).anchor(&two), None, "a global mixed with placed writes stays refused");
        assert_eq!(global(&[Place::At([0x50, 0, 0, 0])]).anchor(&ShardPlacement::default()), Some(Place::Home), "at N = 1 home owns every place");
    }

    #[test]
    fn a_submission_reaches_beyond_a_shard_by_the_places_it_writes_reads_or_may_read() {
        let two = placement(2, 0x40, 0x80);
        let near = Place::At([0x10, 0, 0, 0]);
        let far = Place::At([0x50, 0, 0, 0]);
        assert!(!reaching(&[near], false).reaches_beyond(&two, ShardId::HOME));
        assert!(reaching(&[near, far], false).reaches_beyond(&two, ShardId::HOME));
        assert!(reaching(&[far], false).reaches_beyond(&two, ShardId::HOME));
        let reading = Reach { reads: BTreeSet::from([far]), ..reaching(&[near], false) };
        assert!(reading.reaches_beyond(&two, ShardId::HOME), "a guard read of another shard's place needs its peer");
        assert!(reaching(&[], true).reaches_beyond(&two, ShardId::HOME), "an open read reaches every owner");
        assert!(!reaching(&[], true).reaches_beyond(&ShardPlacement::default(), ShardId::HOME), "at N = 1 nothing is another shard's");
    }
}
