//! Where a held copy lies: the cell of the source row of the version it copies (SHARD-v2 R33, R57 §6).
//!
//! A source-place hold copies each erased version into `sys.held` at that version's own row, named by the copy's
//! `source_table`, `source_place` and `source_id` columns: the source row's key is `row_key(source_place, source_id)`, so no
//! column is added (the public typed wire is unchanged). That cell is stable across ownership moves, so a split, a merge or
//! a seat transfer that moves the row's cell moves the copies held at it, whichever shard's iid prefix their keys would
//! otherwise lie at. The cell is located by the source table's placement ([`super::placer`]), as a row's is, so a place that
//! several shards own holds each copy at one owner.
//!
//! **Together** (SHARD-v2 R57 §1, R75). A held copy's index entries (its `sys.held$units` postings, its changes and places
//! entries) are derived entries of the copy, so they lie at the copy's cell, its source row's, and never at the cell of their
//! own keys: every share, adopted tail and replay keeps the copy and its entries at one owner ([`HeldSources`]). A posting
//! names the source by its own columns; any other entry names the copy by its `row` cell, located through the copy its
//! record writes beside it.

use std::collections::{BTreeMap, BTreeSet};

use rtdb_fold_persisted::history::ShardPlacement;
use rtdb_format::log_record::shard::ShardId;
use rtdb_typed::model::{TableName, legal_hold_definition};
use rtdb_value::{coord::Version, error::{Anomaly, Result}, id::TableRef, value::Value};

use super::placer::Locator;
use crate::transact::Effect;

/// Whether `table` is `sys.held` or one of its index tables (`sys.held$units`, `$places`, `$changes`, `$expires`): the tables
/// whose rows lie at a held copy's source row's cell.
pub fn is_legal_hold_storage(table: &TableRef) -> bool {
    let base = table.table.split_once('$').map_or(table.table.as_str(), |(base, _)| base);
    rtdb_value::id::matches_legal_hold_table(&table.schema, base)
}

/// The source rows of the held copies one record writes, keyed by each copy's storage key (SHARD-v2 R33, R57 §1, R75): what
/// locates every put of a held copy and of each of its index entries at the copy's source row's cell, so the copy and its
/// entries are kept by one owner in every share, adopted tail and replay of the record.
#[derive(Clone, Debug, Default)]
pub struct HeldSources {
    copies: BTreeMap<Vec<u8>, (TableRef, Vec<u8>)>,
}

impl HeldSources {
    /// The held copies `effects`, one record's effects, write.
    pub fn of(effects: &[Effect]) -> Self {
        let held = legal_hold_definition().table.table_ref();
        let copies = effects.iter().filter_map(|effect| match effect {
            Effect::Put { table, cells, .. } if *table == held => match cells.get("_id") {
                Some(Value::Binary(key)) => Some((key.clone(), hold_source_cells(cells)?)),
                _ => None,
            },
            _ => None,
        }).collect();
        Self { copies }
    }

    /// The source table and source row's key of the held copy `effect` puts, or of the copy whose index entry it puts: a copy
    /// and a unit posting by their own columns, any other entry of a held table by the copy its `row` cell names among this
    /// record's copies. `None` for any other effect, and for an entry whose copy this record does not write, which stays at
    /// its own key's cell.
    pub fn source(&self, effect: &Effect) -> Option<(TableRef, Vec<u8>)> {
        let Effect::Put { table, cells, .. } = effect else { return None };
        if !is_legal_hold_storage(table) {
            return None;
        }
        hold_source_cells(cells).or_else(|| match cells.get(rtdb_typed::seek::ROW_CELL) {
            Some(Value::Binary(row)) if *table != legal_hold_definition().table.table_ref() => self.copies.get(row).cloned(),
            _ => None,
        })
    }
}

pub fn hold_source_cells(cells: &rtdb_value::ordered::StructFields<Value>) -> Option<(TableRef, Vec<u8>)> {
    let Some(Value::Utf8(source)) = cells.get("source_table") else { return None };
    let source = TableName::try_from(source.clone()).ok()?.table_ref();
    match (cells.get("source_place"), cells.get("source_id")) {
        (Some(Value::Binary(place)), Some(Value::Binary(id))) => Some((source, rtdb_value::place::row_key(place, id))),
        _ => None,
    }
}

/// The shard that owns the source row of each held copy `effects` write at `grant`, `places` locating a row under its source
/// table (SHARD-v2 R33, R57 §6): the owners whose serial decisions order the copies, as the owner of any row is. A copy lies
/// at its source row's cell, so a place several shards own gives each copy to the owner of that row's cell.
pub fn hold_owners(effects: &[Effect], placement: &ShardPlacement, grant: Version, places: &Locator) -> Result<BTreeSet<ShardId>> {
    let held = HeldSources::of(effects);
    effects.iter().filter_map(|effect| held.source(effect))
        .map(|(table, key)| Ok(placement.owner_at(places.cell(&table, &key), grant.0)?.shard))
        .collect()
}

/// The owners of the cells the held copies of `copies` are written at, at `at` (§2.10-H.15.0): [`hold_owners`] of the copies
/// before their decision. A copy lies at its source row's cell, located under the source table by `places`, as the decision's
/// `sys.held` put of it is; a system table's version is never copied. These owners join the exact P of the hold's `Xact`.
pub fn copy_owners(
    copies: &[rtdb_typed::submit::FamilyHoldVersion], placement: &ShardPlacement, at: Version, places: &Locator,
) -> Result<BTreeSet<ShardId>> {
    copies.iter()
        .filter(|copy| !rtdb_typed::erase::binding::is_system_table(&copy.source.table))
        .map(|copy| Ok(placement.owner_at(places.cell(&copy.source.table.table_ref(), &copy.source.row.key()), at.0)?.shard))
        .collect()
}

/// Refuses a decision by `deciding` whose held copies lie at a source row's cell another shard owns at `grant` (SHARD-v2 R33,
/// R57 §6): a held copy is ordered by the serial decision of the owner of its source row's cell, so a decision by the owner holds
/// exactly its own cells, and an erase that holds copies at another owner's places is a global record (V6') mixed with
/// placed writes. R114 §4.2 keeps this as the scope-first assertion. Refused [`GLOBAL_MIXED`](crate::errors::GLOBAL_MIXED),
/// definitely: nothing was appended, and the erase retries over the units each owner holds. At N = 1 the placement map
/// answers home at every cut and the check always passes.
pub fn require_owned_holds(
    effects: &[Effect], placement: &ShardPlacement, grant: Version, places: &Locator, deciding: ShardId,
) -> Result<()> {
    if hold_owners(effects, placement, grant, places)?.iter().any(|owner| *owner != deciding) {
        return Err(Anomaly::from_code(
            crate::errors::GLOBAL_MIXED,
            "A hold's source row is owned by a shard other than the one deciding the erase, and a global record mixed with placed writes is refused",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use rtdb_format::log_record::shard::{PlaceRange, ShardRecord};
    use rtdb_fold_persisted::history::DbHead;
    use rtdb_unit_store::unit_store::UnitStore;
    use rtdb_value::{id::Place, ordered::StructFields, time::Interval};

    use super::*;
    use crate::transact::HeadState;
    use crate::typed::placer::TypedPlaces;

    fn head() -> HeadState {
        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
        let budget = rtdb_budget::memory::MemoryBudget::new(1 << 20);
        HeadState::empty(
            rtdb_value::coord::SpaceId([3; 32]), DbHead::genesis([1; 16]), &store,
            rtdb_fold_persisted::catalog::PageCache::new(Arc::clone(&budget)), rtdb_format::trie::TrieConfig::default(),
            rtdb_keys::memory::lineage_keys(),
        )
    }

    fn at(places: TypedPlaces) -> Locator { Locator::new(&head(), places) }

    fn home(_: &HeadState, _: &TableRef, _: &[u8]) -> Place { Place::Home }

    fn copy_of(place: &[u8]) -> Effect { copy_of_row(place, b"r1") }

    fn copy_of_row(place: &[u8], id: &[u8]) -> Effect {
        let cells = StructFields::from([
            ("source_table".into(), Value::Utf8("app.items".into())),
            ("source_place".into(), Value::Binary(place.to_vec())),
            ("source_id".into(), Value::Binary(id.to_vec())),
        ]);
        Effect::Put { table: legal_hold_definition().table.table_ref(), valid: Interval::ALL, cells }
    }

    fn items() -> TableRef { TableRef::new("app", "items") }

    /// The source one effect names on its own, with no other copy of its record beside it.
    fn hold_source(effect: &Effect) -> Option<(TableRef, Vec<u8>)> { HeldSources::of(std::slice::from_ref(effect)).source(effect) }

    #[test]
    fn held_copy_and_index_routing_use_the_exact_shared_table_identity() {
        let held = legal_hold_definition().table;
        assert_eq!(held.table_ref(), TableRef::new("sys", "held"));
        assert!(held.is_legal_hold());
        assert!(held.table_ref().is_legal_hold());
        assert!(is_legal_hold_storage(&held.table_ref()));

        for index in rtdb_typed::seek::Index::ALL {
            let backing_table = index.of(&held);
            assert!(is_legal_hold_storage(&backing_table));
            assert!(!backing_table.is_legal_hold());
        }

        let Effect::Put { valid, cells, .. } = copy_of(b"far") else { unreachable!() };
        for table in [TableRef::new("app", "held"), TableRef::new("app", "held$units"), TableRef::new("sys", "held_other$units")] {
            assert!(!table.is_legal_hold());
            assert!(!is_legal_hold_storage(&table));
            assert_eq!(hold_source(&Effect::Put { table, valid, cells: cells.clone() }), None);
        }
    }

    #[test]
    fn a_held_copy_lies_at_its_source_row_of_its_source_table_and_no_other_row_does() {
        let held = copy_of(b"alpha");
        assert_eq!(hold_source(&held), Some((items(), rtdb_value::place::row_key(b"alpha", b"r1"))));
        let cells = StructFields::from([("source_place".into(), Value::Binary(b"alpha".to_vec()))]);
        let other = Effect::Put { table: items(), valid: Interval::ALL, cells };
        assert_eq!(hold_source(&other), None);
        let unnamed = Effect::Put {
            table: legal_hold_definition().table.table_ref(), valid: Interval::ALL,
            cells: StructFields::from([("source_place".into(), Value::Binary(b"alpha".to_vec()))]),
        };
        assert_eq!(hold_source(&unnamed), None, "a copy with no source table lies nowhere a placer can locate");
    }

    #[test]
    fn a_held_unit_posting_follows_the_source_row_cell() {
        let Effect::Put { cells, .. } = copy_of(b"far") else { unreachable!() };
        let posting = Effect::Put {
            table: rtdb_typed::seek::Index::Units.of(&legal_hold_definition().table), valid: Interval::ALL, cells,
        };
        let placement = shard_two_owns_the_upper_half();
        assert_eq!(hold_owners(&[posting], &placement, Version(9), &at(far_for_far)).unwrap(), BTreeSet::from([ShardId(2)]));
    }

    fn shard_two_owns_the_upper_half() -> ShardPlacement {
        let record = ShardRecord::Place {
            places: vec![PlaceRange::Prefixes { start: [0x80, 0, 0, 0], end: None }], shard: ShardId(2), epoch: 1, seat: None,
        };
        DbHead::genesis([1; 16]).fold_shard_record(&record, 5).unwrap().shard_placement().clone()
    }

    fn near(_: &HeadState, _: &TableRef, _: &[u8]) -> Place { Place::At([0x10, 0, 0, 0]) }
    fn far_for_far(_: &HeadState, _: &TableRef, name: &[u8]) -> Place {
        if name == b"far" { Place::At([0x90, 0, 0, 0]) } else { Place::At([0x10, 0, 0, 0]) }
    }
    fn far(_: &HeadState, _: &TableRef, _: &[u8]) -> Place { Place::At([0x90, 0, 0, 0]) }

    #[test]
    fn a_hold_whose_source_place_the_deciding_shard_owns_is_decided() {
        let placement = shard_two_owns_the_upper_half();
        assert!(require_owned_holds(&[copy_of(b"near")], &placement, Version(9), &at(near), ShardId::HOME).is_ok());
        assert!(require_owned_holds(&[copy_of(b"near")], &placement, Version(9), &at(home), ShardId::HOME).is_ok());
        assert!(require_owned_holds(&[copy_of(b"far")], &placement, Version(9), &at(far), ShardId(2)).is_ok(), "shard 2 decides its own holds");
        assert!(require_owned_holds(&[], &placement, Version(9), &at(near), ShardId::HOME).is_ok(), "no hold, nothing to check");
    }

    /// §2.10-H.15.0: a held copy's owner, which P adds, is the owner of its source row's cell, whoever owns `Fam`; a descendant-only
    /// row's copy commits there. GUESSED fixture: the `FamilyHoldVersion`, `UnitVersion` and `Row` literals.
    #[test]
    fn a_copy_owner_is_the_owner_of_its_source_cell() {
        let placement = shard_two_owns_the_upper_half();
        let copy = |place: &[u8]| rtdb_typed::submit::FamilyHoldVersion {
            source: rtdb_typed::submit::UnitVersion {
                table: TableName::try_from("app.items".to_owned()).unwrap(),
                version: rtdb_typed::submit::VersionAt { system_from: rtdb_value::timestamp::Timestamp(1), version: 3, ordinal: 0 },
                row: rtdb_typed::model::Row {
                    id: b"r1".to_vec(), place: place.to_vec(), units: BTreeSet::new(), valid: rtdb_typed::model::ValidTime::ALWAYS,
                    expires: None, columns: Default::default(),
                },
                origin: 3,
            },
            database: rtdb_value::coord::DatabaseId([1; 16]),
            label_column: None,
            presence: Default::default(),
        };
        let copies = [copy(b"near"), copy(b"far")];
        assert_eq!(copy_owners(&copies, &placement, Version(9), &at(far_for_far)).unwrap(), BTreeSet::from([ShardId::HOME, ShardId(2)]));
        assert_eq!(copy_owners(&copies[1..], &placement, Version(9), &at(far_for_far)).unwrap(), BTreeSet::from([ShardId(2)]),
            "the copy commits at its source cell's owner, never at C");
        assert!(copy_owners(&[], &placement, Version(9), &at(far)).unwrap().is_empty());
    }

    #[test]
    fn the_owners_of_the_held_copies_are_the_owners_of_their_source_places() {
        let placement = shard_two_owns_the_upper_half();
        let held = [copy_of(b"near"), copy_of(b"far")];
        assert_eq!(hold_owners(&held, &placement, Version(9), &at(far_for_far)).unwrap(), BTreeSet::from([ShardId::HOME, ShardId(2)]));
        assert_eq!(hold_owners(&held[..1], &placement, Version(9), &at(far_for_far)).unwrap(), BTreeSet::from([ShardId::HOME]));
        assert!(hold_owners(&[], &placement, Version(9), &at(far)).unwrap().is_empty());
    }

    #[test]
    fn a_hold_whose_source_place_another_shard_owns_is_refused_as_a_global_mixed_with_placed_writes() {
        let placement = shard_two_owns_the_upper_half();
        let held = [copy_of(b"near"), copy_of(b"far")];
        let refused = require_owned_holds(&held, &placement, Version(9), &at(far_for_far), ShardId::HOME).unwrap_err();
        assert_eq!(refused.code, crate::errors::GLOBAL_MIXED);
        assert!(refused.is(&rtdb_value::error::Kind::Unsupported(rtdb_value::error::UnsupportedKind::Unsupported)));
        let refused = require_owned_holds(&held[..1], &placement, Version(9), &at(far_for_far), ShardId(2)).unwrap_err();
        assert_eq!(refused.code, crate::errors::GLOBAL_MIXED, "a shard decides only the holds at its own places");
    }

    #[test]
    fn at_one_shard_the_check_always_passes() {
        assert!(require_owned_holds(&[copy_of(b"far")], &ShardPlacement::default(), Version(9), &at(far), ShardId::HOME).is_ok());
    }

    /// Guessed fixture: shard 2 owns the upper half of the cells of place `0x90000000`, home the lower half.
    fn shard_two_owns_half_of_the_far_place() -> ShardPlacement {
        let record = ShardRecord::Place {
            places: vec![PlaceRange::Cells { start: (0x9000_0000u64 << 32 | 0x8000_0000).to_be_bytes(), end: Some((0x9000_0001u64 << 32).to_be_bytes()) }],
            shard: ShardId(2), epoch: 1, seat: None,
        };
        DbHead::genesis([1; 16]).fold_shard_record(&record, 5).unwrap().shard_placement().clone()
    }

    #[test]
    fn a_hold_is_decided_by_the_owner_of_its_source_row_s_cell_in_a_split_place() {
        let placement = shard_two_owns_half_of_the_far_place();
        let places = at(far);
        let mut owners = BTreeSet::new();
        for id in 0u8..64 {
            let copy = copy_of_row(b"far", &[id]);
            let (table, key) = hold_source(&copy).unwrap();
            let expected = placement.owner_at(places.cell(&table, &key), 9).unwrap().shard;
            assert_eq!(hold_owners(std::slice::from_ref(&copy), &placement, Version(9), &places).unwrap(), BTreeSet::from([expected]));
            let deciding = if expected == ShardId(2) { ShardId::HOME } else { ShardId(2) };
            assert_eq!(require_owned_holds(std::slice::from_ref(&copy), &placement, Version(9), &places, deciding).unwrap_err().code, crate::errors::GLOBAL_MIXED);
            assert!(require_owned_holds(std::slice::from_ref(&copy), &placement, Version(9), &places, expected).is_ok());
            owners.insert(expected);
        }
        assert_eq!(owners, BTreeSet::from([ShardId::HOME, ShardId(2)]), "the rows of one place lie in both halves, so both owners decide holds");
        assert!(placement.owner_at(places.cell(&items(), &rtdb_value::place::row_key(b"far", b"x")), 4).unwrap().shard == ShardId::HOME, "before the Place every cell is home's");
    }

    /// A held copy keyed `key`, as the lowering puts it: its storage key as `_id`, and its source row's columns.
    fn keyed_copy(key: &[u8], place: &[u8]) -> Effect {
        let Effect::Put { table, valid, mut cells } = copy_of(place) else { unreachable!() };
        cells.insert("_id".into(), Value::Binary(key.to_vec()));
        Effect::Put { table, valid, cells }
    }

    /// An entry of `index` of `sys.held` at `entry`, naming the copy keyed `row` by its `row` cell alone.
    fn entry_of(index: rtdb_typed::seek::Index, entry: &[u8], row: &[u8]) -> Effect {
        Effect::Put {
            table: index.of(&legal_hold_definition().table), valid: Interval::ALL,
            cells: StructFields::from([
                ("_id".into(), Value::Binary(entry.to_vec())), (rtdb_typed::seek::ROW_CELL.into(), Value::Binary(row.to_vec())),
            ]),
        }
    }

    /// SHARD-v2 R57 §1, R75: every index entry of a held copy lies at the copy's source row, the entry naming the copy by its `row`
    /// cell, so the copy and its entries have one owner; an entry whose copy the record does not write names no source.
    #[test]
    fn every_index_entry_of_a_held_copy_lies_at_the_copy_s_source_row() {
        use rtdb_typed::seek::Index;
        let copy = keyed_copy(b"held-key", b"far");
        let changes = entry_of(Index::Changes, b"change-entry", b"held-key");
        let places = entry_of(Index::Places, b"place-entry", b"held-key");
        let stray = entry_of(Index::Changes, b"other-entry", b"another-copy");
        let record = [copy.clone(), changes.clone(), places.clone(), stray.clone()];
        let sources = HeldSources::of(&record);
        let source = Some((items(), rtdb_value::place::row_key(b"far", b"r1")));
        for effect in [&copy, &changes, &places] {
            assert_eq!(sources.source(effect), source, "{effect:?} lies at the copy's source row");
        }
        assert_eq!(sources.source(&stray), None, "an entry of a copy this record does not write stays at its own key's cell");
        let placement = shard_two_owns_the_upper_half();
        assert_eq!(hold_owners(&record[1..3], &placement, Version(9), &at(far_for_far)).unwrap(), BTreeSet::new(),
            "an entry alone, its copy outside the record, orders no hold");
        assert_eq!(hold_owners(&record, &placement, Version(9), &at(far_for_far)).unwrap(), BTreeSet::from([ShardId(2)]),
            "the copy and its entries are ordered by the one owner of the source row");
        let plain = Effect::Put {
            table: items(), valid: Interval::ALL,
            cells: StructFields::from([(rtdb_typed::seek::ROW_CELL.into(), Value::Binary(b"held-key".to_vec()))]),
        };
        assert_eq!(sources.source(&plain), None, "a row of another table is no held entry, whatever cell it names");
        assert!(is_legal_hold_storage(&Index::Units.of(&legal_hold_definition().table)) && is_legal_hold_storage(&legal_hold_definition().table.table_ref()));
        assert!(!is_legal_hold_storage(&TableRef::new("app", "held")) && !is_legal_hold_storage(&TableRef::new("sys", "holds")));
    }
}
