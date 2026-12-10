//! Where a typed submission reaches (SHARD-v2): the physical places its rows, guards and reads lie at, by the placement
//! each table it names holds.
//!
//! A submission over no table the database places is home's work, decided at home as it was before placement ([`Reach::is_home`]).
//! One over placed tables names the places it can name before it reads: each row it writes or reads, each explicit place
//! of a guard, at the [`Place`] the table's placement gives the key's logical place ([`super::placer::place_in`]), and a
//! table not placed at `Home`. What it cannot name before it reads (a family of places, every place, an erase by unit,
//! which reaches every table's versions of a unit, a dropped table, a sealed witness) is `open`.
//!
//! The submission is decided by the one owner of all its places. A submission that spans owners, or is open where another
//! shard owns a place, is a cross-shard typed transaction, which this lane refuses (SHARD-v2 §4, lane 2): the writer admits
//! only [`Reach::single_owner`].

use std::collections::BTreeSet;

use rtdb_format::log_record::shard::ShardId;
use rtdb_fold_persisted::{history::ShardPlacement, snapshot::Snapshot};
use rtdb_typed::{model::TableName, submit::{Guard, Mutation, Submit}};
use rtdb_value::id::{KEY_PLACE_COLUMN, Place, PlacementClass};

use super::placer::place_in;

/// The places a typed submission reaches.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Reach {
    /// Whether it names a table the database places, or defines one placed.
    placed: bool,
    /// The places it names: each row's, each explicit guard place's, and `Home` for a table not placed and for the registry.
    places: BTreeSet<Place>,
    /// Whether it reaches places it cannot name before it reads.
    open: bool,
}

impl Reach {
    /// Whether it touches no placed table: home's work, as before placement.
    pub fn is_home(&self) -> bool { !self.placed }

    /// The places it names.
    pub fn places(&self) -> &BTreeSet<Place> { &self.places }

    /// Whether it reaches places it cannot name before it reads.
    pub fn is_open(&self) -> bool { self.open }

    /// The shard that owns every place the submission reaches under `placement`, `None` where it spans owners or is open
    /// where another shard holds a range. A submission that names no place has its anchor's owner: `Home`.
    pub fn single_owner(&self, placement: &ShardPlacement) -> Option<ShardId> {
        let mut owners: BTreeSet<ShardId> = self.places.iter().map(|place| placement.owner(*place).shard).collect();
        if self.open {
            // It can reach any place, so one shard must own them all: home, which owns every place no range names.
            if placement.shards().any(|shard| shard != ShardId::HOME && !placement.ranges_of(shard).is_empty()) {
                return None;
            }
            owners.insert(ShardId::HOME);
        }
        let mut owners = owners.into_iter();
        let owner = owners.next().unwrap_or(ShardId::HOME);
        owners.next().is_none().then_some(owner)
    }

    /// The place its receipt is anchored at: the least place it names that its owner holds, `Home` where home is the
    /// owner. A pure function of the submission and the placement, so a retry anchors where the first attempt did.
    pub fn anchor(&self, placement: &ShardPlacement) -> Option<Place> {
        let owner = self.single_owner(placement)?;
        if owner == ShardId::HOME { return Some(Place::Home); }
        self.places.iter().copied().find(|place| placement.owner(*place).shard == owner)
    }
}

/// Where `submit` reaches, by `snapshot`'s placement of each table it names (and the placement each of its own defines
/// declares). A submission that names no placed table, and defines none, reaches no place: [`Reach::is_home`].
pub fn reach(snapshot: &Snapshot, submit: &Submit) -> Reach {
    let defined: std::collections::BTreeMap<TableName, PlacementClass> = submit.all_ops().filter_map(|op| match op {
        Mutation::Define(def) | Mutation::DefineGoverned { def, .. } => def.place_by.as_ref()
            .map(|_| (def.table.clone(), PlacementClass::PlaceBy { column: KEY_PLACE_COLUMN.into() })),
        _ => None,
    }).collect();
    let class = |table: &TableName| defined.get(table).cloned().unwrap_or_else(|| snapshot.placement(&table.table_ref()).clone());
    let placed_tables: BTreeSet<TableName> = submit.tables().into_iter().filter(|table| !class(table).is_home()).collect();
    let erases = submit.erases() && snapshot.has_placed_tables();
    let witnessed = submit.all_guards().any(|guard| matches!(guard, Guard::Witnessed { .. })) && snapshot.has_placed_tables();
    if placed_tables.is_empty() && !erases && !witnessed {
        return Reach::default();
    }
    let keys = snapshot.lineage_keys();
    let mut reach = Reach { placed: true, places: BTreeSet::new(), open: erases || witnessed };
    let place_of = |reach: &mut Reach, table: &TableName, place: &[u8]| {
        reach.places.insert(place_in(keys, &class(table), place));
    };
    for (table, key) in submit.rows() {
        match rtdb_value::place::split_key(&key) {
            Some((place, _)) => place_of(&mut reach, &table, place),
            None => reach.open = true,
        }
    }
    for guard in submit.all_guards() {
        let Some(predicate) = guard.predicate() else { continue };
        if class(&predicate.table).is_home() {
            reach.places.insert(Place::Home);
        } else if predicate.every_place() || !predicate.families.is_empty() {
            reach.open = true;
        } else {
            for place in &predicate.places {
                place_of(&mut reach, &predicate.table, place);
            }
        }
    }
    for op in submit.all_ops() {
        match op {
            // A definition and a drop write the registry row, which lies at `Home`; a drop empties every place of its table.
            Mutation::Define(_) | Mutation::DefineGoverned { .. } => { reach.places.insert(Place::Home); }
            Mutation::DropTable { table, .. } => {
                reach.places.insert(Place::Home);
                if !class(table).is_home() { reach.open = true; }
            }
            Mutation::Put { .. } | Mutation::Delete { .. } | Mutation::Add(_) | Mutation::Erase(_)
            | Mutation::RowDeadline(_) | Mutation::SweepExpired(_) => {}
        }
    }
    // A table the submission names that is not placed lies at Home with its registry.
    let unplaced = submit.tables().into_iter().any(|table| class(&table).is_home());
    if unplaced { reach.places.insert(Place::Home); }
    reach
}

#[cfg(test)]
mod tests {
    use rtdb_format::log_record::shard::{PlaceRange, ShardRecord};
    use rtdb_fold_persisted::history::DbHead;

    use super::*;

    fn placement(shard: u32, start: u8, end: u8) -> ShardPlacement {
        let record = ShardRecord::Place {
            places: vec![PlaceRange::Prefixes { start: [start, 0, 0, 0], end: Some([end, 0, 0, 0]) }], shard: ShardId(shard), epoch: 1, seat: None,
        };
        DbHead::genesis([1; 16]).fold_shard_record(&record, 5).unwrap().shard_placement().clone()
    }

    fn reaching(places: &[Place], open: bool) -> Reach { Reach { placed: true, places: places.iter().copied().collect(), open } }

    #[test]
    fn a_submission_naming_no_placed_table_is_home_s_work_and_reaches_no_place() {
        assert!(Reach::default().is_home());
        assert!(!reaching(&[], false).is_home());
    }

    #[test]
    fn a_submission_whose_places_one_shard_owns_is_that_shard_s_and_anchors_at_its_least_place() {
        let two = placement(2, 0x40, 0x80);
        let (a, b) = (Place::At([0x50, 0, 0, 1]), Place::At([0x50, 0, 0, 2]));
        let reach = reaching(&[b, a], false);
        assert_eq!(reach.single_owner(&two), Some(ShardId(2)));
        assert_eq!(reach.anchor(&two), Some(a), "the anchor is the least place the owner holds");
        let at_home = reaching(&[Place::Home, Place::At([0x10, 0, 0, 0])], false);
        assert_eq!(at_home.single_owner(&two), Some(ShardId::HOME));
        assert_eq!(at_home.anchor(&two), Some(Place::Home), "a submission home owns anchors at Home");
    }

    #[test]
    fn a_submission_across_owners_has_no_single_owner() {
        let two = placement(2, 0x40, 0x80);
        let across = reaching(&[Place::At([0x50, 0, 0, 0]), Place::At([0x10, 0, 0, 0])], false);
        assert_eq!(across.single_owner(&two), None);
        assert_eq!(across.anchor(&two), None);
        assert_eq!(reaching(&[Place::At([0x50, 0, 0, 0]), Place::Home], false).single_owner(&two), None, "a Home table is home's");
    }

    #[test]
    fn an_open_submission_is_single_owner_only_where_no_other_shard_holds_a_range() {
        let two = placement(2, 0x40, 0x80);
        assert_eq!(reaching(&[], true).single_owner(&two), None);
        assert_eq!(reaching(&[], true).single_owner(&ShardPlacement::default()), Some(ShardId::HOME));
        assert_eq!(reaching(&[Place::At([0x50, 0, 0, 0])], true).single_owner(&two), None);
    }
}
