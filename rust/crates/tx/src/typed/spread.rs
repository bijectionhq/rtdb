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
//! a table writes a global record decided at `Home`, including when it also writes at another owner (R114).
//! An erase by unit is a global only in
//! a database that does not scope its erases; in one that does (from its first `Place` on) it is a scoped `Xact` (§5.1 K1)
//! that may write beside it at any owner, so it anchors as any other submission does (SHARD-v2 R71).

use std::collections::BTreeSet;

use rtdb_format::log_record::shard::ShardId;
use rtdb_fold_persisted::{history::ShardPlacement, snapshot::Snapshot};
use rtdb_typed::{model::TableName, submit::{Guard, Mutation, Submit}};
use rtdb_value::{cell::Cell, id::{KEY_PLACE_COLUMN, Place, PlacementClass}};

use super::placer::{cell_for_key, cell_in, family_place, place_in};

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
    /// Whether its guards read places they cannot name before they read: a family of places, every place, a sealed witness.
    guards_open: bool,
    /// Whether it defines, stages or drops a table: a global record that gates every shard (V6'), decided at `Home`.
    gating: bool,
    mixed_global: bool,
    seats_tenancy: bool,
    /// Whether it erases by unit: a gating global where the database does not scope its erases, and where it does a scoped
    /// `Xact` over the unit's family (SHARD-v2 §5.1 K1) that writes beside it on any owner (R71).
    erasing: bool,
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

    /// Whether it writes a global record that gates every shard (V6') under `placement`: a definition, a stage or a drop, and
    /// an erase by unit where the database does not scope its erases (SHARD-v2 §5.1 K1).
    pub fn is_gating(&self, placement: &ShardPlacement) -> bool { self.gating || (self.erasing && !placement.scopes_erasure()) }

    /// The owners of the places its guards and conditions read (SHARD-v2 §5.1 K5): every owner of each place they name, and
    /// every owner that holds a range, home included, where its guards read places they cannot name. A plain cross-shard
    /// transaction never holds them (R56: each is read at `v − 1` on its durable prefix); a scoped erase does (K5, R71). An
    /// erase's own reach is its family, which the scoped erase reads at its anchors, never this.
    pub fn read_owners(&self, placement: &ShardPlacement) -> BTreeSet<ShardId> {
        let mut owners: BTreeSet<ShardId> = self.reads.iter().flat_map(|place| placement.owner_shards(*place)).collect();
        if self.guards_open {
            owners.extend(placement.shards().chain([ShardId::HOME]).filter(|shard| *shard == ShardId::HOME || !placement.ranges_of(*shard).is_empty()));
        }
        owners
    }

    /// The place its receipt is anchored at, whose owner coordinates it (SHARD-v2 §4): `Home` for a global record, which
    /// only home decides, and otherwise the least place it writes that is not `Home`, or `Home` where it writes none.
    /// A pure function of the submission and the placement, so a retry anchors where the first attempt did.
    ///
    /// R114 definitions, drops and named globals keep Home as coordinator with remote writes.
    /// Other globals still require their writes to lie at Home.
    pub fn anchor(&self, placement: &ShardPlacement) -> Option<Place> {
        if self.seats_tenancy || self.mixed_global && !self.erasing {
            return Some(Place::Home);
        }
        if self.is_gating(placement) {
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

/// Whether a typed submission can order a visible global together with placed effects (R114).
/// Erases by unit take the scope-first path and tenure-fence writes keep their R84 path.
pub fn can_commit_global(submit: &Submit) -> bool {
    !submit.erases() && !submit.has_fence_writes() && !submit.explicitly_raises_generation_floor()
        && has_mixed_global(submit)
}

/// Whether either branch names an R114 global.
pub fn has_mixed_global(submit: &Submit) -> bool {
    submit.all_ops().any(|op| matches!(op, Mutation::Define(_) | Mutation::DefineGoverned { .. }
            | Mutation::DefineWithCoverage { .. } | Mutation::DropTable { .. } | Mutation::SetGlobal { .. }))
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
    let raises_floor = submit.explicitly_raises_generation_floor();
    let writes_fences = submit.has_fence_writes();
    let sets_global = submit.sets_global();
    let has_bindings = submit.binding_points().next().is_some();
    let seats_tenancy = submit.tenancy_edits().next().is_some();
    if !seats_tenancy && placed_tables.is_empty() && !erases && !witnessed && !raises_floor && !writes_fences && !sets_global && !has_bindings {
        return Reach::default();
    }
    let keys = snapshot.lineage_keys();
    let sliced: std::collections::BTreeMap<_, _> = submit.all_ops().filter_map(|op| {
        let def = op.definition()?;
        let namespace = def.place_by.as_ref()?.tenancy_namespace()?;
        Some((&def.table, namespace))
    }).collect();
    let namespace = |table: &TableName| sliced.get(table).copied()
        .or_else(|| snapshot.tenancy_namespace(&table.table_ref()));
    let gating = submit.all_ops().any(|op| matches!(op,
        Mutation::Define(_) | Mutation::DefineGoverned { .. } | Mutation::DefineWithCoverage { .. } | Mutation::PrepareIndex { .. } | Mutation::ExpireIndexStage(_) | Mutation::DropTable { .. }));
    let erasing = submit.all_ops().any(|op| matches!(op, Mutation::Erase(_)));
    let mut reach = Reach {
        placed: true, places: BTreeSet::new(), cells: BTreeSet::new(), reads: BTreeSet::new(), open: erases || witnessed,
        guards_open: witnessed, gating: gating || raises_floor || writes_fences || sets_global,
        mixed_global: can_commit_global(submit), seats_tenancy, erasing,
    };
    let place_of = |places: &mut BTreeSet<Place>, table: &TableName, place: &[u8]| {
        places.insert(family_place(keys, &class(table), namespace(table), place));
    };
    let bound_parent = |bound: &rtdb_typed::submit::BoundGroup| {
        let table = rtdb_typed::bound::bounds_table().table;
        let place = place_in(keys, &class(&table), rtdb_typed::bound::BOUND_PLACE);
        (place, cell_in(keys, &table.table_ref(), place, &bound.bound_key().parent_key()))
    };
    if let Some(rtdb_typed::escrow::Order::Reservation { fit, .. }) = submit.external_escrow() {
        // Either branch may move installation capacity. Only application reach and the role parent anchor the receipt.
        let (_, installation_cell) = bound_parent(&fit.bound);
        reach.cells.insert(installation_cell);
    }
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
                match cell_for_key(keys, &class(&table), namespace(&table), &table.table_ref(), &key) {
                    Ok(cell) => { reach.cells.insert(cell); }
                    Err(_) => reach.open = true,
                }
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
            reach.guards_open = true;
        } else {
            for place in &predicate.places {
                place_of(&mut reach.reads, &predicate.table, place);
            }
        }
    }
    for op in submit.all_ops() {
        match op {
            // A definition and a drop write the registry row, which lies at `Home`; a drop empties every place of its table.
            Mutation::Define(def) | Mutation::DefineGoverned { def, .. } | Mutation::DefineWithCoverage { def, .. } | Mutation::PrepareIndex { def, .. } => {
                written.insert(def.table.clone());
                reach.places.insert(Place::Home);
                reach.cells.insert(Cell::Home);
            }
            Mutation::DropTable { table, .. } => {
                written.insert(table.clone());
                reach.places.insert(Place::Home);
                reach.cells.insert(Cell::Home);
            }
            Mutation::SetGlobal { .. } | Mutation::SetTenancy(_) => {
                reach.places.insert(Place::Home);
                reach.cells.insert(Cell::Home);
            }
            Mutation::RequireUnique(condition) => place_of(&mut reach.reads, &condition.table, &condition.place),
            Mutation::ExternalEscrow(movement) => {
                let (place, role_cell) = bound_parent(&movement.bound);
                reach.places.insert(place);
                reach.cells.insert(role_cell);
            }
            Mutation::Put { .. } | Mutation::PutBound { .. } | Mutation::Delete { .. } | Mutation::Add(_) | Mutation::Erase(_)
            | Mutation::RowDeadline(_) | Mutation::Reaction(_) | Mutation::SweepExpired(_) | Mutation::ExpireIndexStage(_) | Mutation::Retract { .. } | Mutation::MoveBounds(_)
            | Mutation::RaiseGenerationFloor { .. } | Mutation::Fence(_) | Mutation::AddOwnerCounter(_) | Mutation::SettleOwnerCounter(_) | Mutation::Observe(_) => {}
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
        Reach { placed: true, places: places.iter().copied().collect(), cells, reads: BTreeSet::new(), open, guards_open: open, gating: false, mixed_global: false, seats_tenancy: false, erasing: false }
    }

    fn global(places: &[Place]) -> Reach { Reach { gating: true, mixed_global: true, ..reaching(places, true) } }

    /// An erase by unit writing `places` beside it: open by its erase, not by any guard.
    fn erasing(places: &[Place]) -> Reach { Reach { erasing: true, guards_open: false, ..reaching(places, true) } }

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
    fn external_redemption_predicts_the_role_reservation_and_installation_cells_together() {
        use rtdb_typed::{
            escrow::{AccountId, Action, Movement, Request, reservation_address},
            filter::{Column, Compare, Filter, Predicate, ValidSelect},
            model::Value,
            submit::{Alternative, BoundGroup, Condition, FitCondition, Instant, PutRow},
        };

        let store = rtdb_unit_store::memory::writer();
        let budget = rtdb_budget::memory::MemoryBudget::new(1 << 20);
        let head = crate::transact::HeadState::empty(
            rtdb_value::coord::SpaceId([3; 32]), DbHead::genesis([1; 16]), &store,
            rtdb_fold_persisted::catalog::PageCache::new(budget), rtdb_format::trie::TrieConfig::default(),
            rtdb_keys::memory::lineage_keys(),
        );
        let role = TableName::new("app", "roles").unwrap();
        let bookings = TableName::new("app", "bookings").unwrap();
        let group = |table| BoundGroup { table, index: "charges".into(), scope: Vec::new() };
        let role = group(role);
        let installation = group(bookings.clone());
        let class = PlacementClass::PlaceBy { column: KEY_PLACE_COLUMN.into() };
        let snapshot = head.snapshot().with_declared_placements(&[(bookings.table_ref(), class.clone())].into()).unwrap();
        let keys = snapshot.lineage_keys();
        let row = PutRow {
            id: b"one".to_vec(), place: b"attempt".to_vec(), units: Default::default(), valid_from: None, valid_to: None,
            expires: Some(Instant::At(100)), columns: Default::default(),
        };
        let key = row_key(&row.place, &row.id);
        let table = rtdb_typed::bound::bounds_table().table.table_ref();
        let bound_place = place_in(keys, snapshot.placement(&table), rtdb_typed::bound::BOUND_PLACE);
        let attempt_place = place_in(keys, &class, &row.place);
        let Cell::At(role_cell) = cell_in(keys, &table, bound_place, &role.bound_key().parent_key()) else { panic!("placed bound") };
        let Cell::At(installation_cell) = cell_in(keys, &table, bound_place, &installation.bound_key().parent_key()) else { panic!("placed bound") };
        let Cell::At(reservation_cell) = cell_in(keys, &bookings.table_ref(), attempt_place, &key) else { panic!("placed row") };
        let placement = [role_cell, installation_cell, reservation_cell].into_iter().enumerate()
            .fold(ShardPlacement::default(), |placement, (i, cell)| {
                placement.fold_record(&ShardRecord::Place {
                    places: vec![PlaceRange::Cells { start: cell.to_be_bytes(), end: cell.checked_add(1).map(u64::to_be_bytes) }],
                    shard: ShardId(i as u32 + 1), epoch: 1, seat: None,
                }, i as u64 + 1).unwrap()
            });
        let submit = Submit {
            database_id: [0; 32], retry_key: vec![1; 16], within: None,
            guards: vec![Guard::Absent { predicate: Predicate {
                table: bookings.clone(), places: BTreeSet::from([row.place.clone()]), families: BTreeSet::new(),
                valid: ValidSelect::All, filter: Some(Filter::Compare {
                    column: Column::Id, op: Compare::Eq, value: Value::Id(row.id.clone()),
                }),
            } }],
            ops: vec![
                Mutation::ExternalEscrow(Movement {
                    bound: role,
                    request: Request { account: AccountId { issuer: [1; 32], account: [2; 32] }, generation: 1,
                        action: Action::Redeem { reservation: reservation_address(&bookings, &key), units: 1 } },
                }),
                Mutation::Put { table: bookings, row },
            ],
            alternative: Some(Alternative {
                condition: Condition::FitsBound(FitCondition { bound: installation, additional_bounds: Vec::new() }),
                on_false: Vec::new(),
            }),
        };
        let reach = reach(&snapshot, &submit);
        assert_eq!(reach.cells(), &BTreeSet::from([Cell::At(role_cell), Cell::At(installation_cell), Cell::At(reservation_cell)]));
        assert_eq!(reach.owners(&placement), BTreeSet::from([ShardId::HOME, ShardId(1), ShardId(2), ShardId(3)]));
        assert_eq!(reach.owners(&ShardPlacement::default()), BTreeSet::from([ShardId::HOME]));
        assert_eq!(reach.anchor(&placement), Some(bound_place.min(attempt_place)));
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
    fn an_r114_global_anchors_at_home_with_writes_at_another_owner() {
        let two = placement(2, 0x40, 0x80);
        assert_eq!(global(&[]).anchor(&two), Some(Place::Home), "an erase writes no place of its own");
        assert_eq!(global(&[Place::Home, Place::At([0x10, 0, 0, 0])]).anchor(&two), Some(Place::Home));
        assert_eq!(global(&[Place::Home, Place::At([0x50, 0, 0, 0])]).anchor(&two), Some(Place::Home), "Home coordinates the mixed global");
        assert_eq!(global(&[Place::At([0x50, 0, 0, 0])]).anchor(&ShardPlacement::default()), Some(Place::Home), "at N = 1 home owns every place");
    }

    /// SHARD-v2 §5.1 K1, R71: in a placed database, which scopes its erases from its first `Place`, an erase by unit is a scoped
    /// `Xact`, not a global: beside placed writes on another owner it anchors at the least place it writes, as any submission
    /// does. Where the database does not scope its erases it stays the gating global, anchored at home. A definition stays a
    /// global whatever the database scopes.
    #[test]
    fn r71_an_erase_by_unit_writes_beside_it_on_any_owner_only_where_the_database_scopes_its_erases() {
        let two = placement(2, 0x40, 0x80);
        assert!(two.scopes_erasure(), "a database that folded a Place scopes its erases");
        let far = Place::At([0x50, 0, 0, 0]);
        let near = Place::At([0x10, 0, 0, 0]);
        assert!(!erasing(&[far]).is_gating(&two));
        assert_eq!(erasing(&[far, near]).anchor(&two), Some(near), "the least place it writes coordinates");
        assert_eq!(erasing(&[far]).anchor(&two), Some(far), "an erase beside a write on shard 2 is shard 2's to coordinate");
        assert_eq!(erasing(&[far]).owners(&two), BTreeSet::from([ShardId(2)]));
        assert_eq!(erasing(&[]).anchor(&two), Some(Place::Home), "an erase alone writes no place of its own");
        assert!(erasing(&[far]).read_owners(&two).is_empty(), "an erase's own reach is its family, never every owner");
        let unscoped = ShardPlacement::default();
        assert!(!unscoped.scopes_erasure());
        assert!(erasing(&[]).is_gating(&unscoped), "where the database does not scope its erases, an erase is the gating global");
        assert_eq!(erasing(&[far]).anchor(&unscoped), Some(Place::Home), "at N = 1 home owns every place");
        assert!(global(&[]).is_gating(&two), "a definition gates whatever the database scopes");
        assert_eq!(Reach { erasing: true, ..global(&[far]) }.anchor(&two), None, "a definition beside an unscoped erase takes no global Xact");
    }

    /// SHARD-v2 §5.1 K5, R71: the owners a submission's guards read are every owner of each place they name, and every owner that
    /// holds a range where they read places they cannot name; its write owners never include them (R56).
    #[test]
    fn r71_the_read_owners_are_those_of_the_places_its_guards_read_and_every_owner_where_they_are_open() {
        let two = placement(2, 0x40, 0x80);
        let far = Place::At([0x50, 0, 0, 0]);
        let near = Place::At([0x10, 0, 0, 0]);
        let reading = Reach { reads: BTreeSet::from([far]), ..reaching(&[near], false) };
        assert_eq!(reading.read_owners(&two), BTreeSet::from([ShardId(2)]));
        assert_eq!(reading.owners(&two), BTreeSet::from([ShardId::HOME]), "a guard's owner is no write owner");
        assert_eq!(reaching(&[near], true).read_owners(&two), BTreeSet::from([ShardId::HOME, ShardId(2)]), "an open guard reads every owner");
        assert!(reaching(&[near], false).read_owners(&two).is_empty());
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
