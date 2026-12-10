//! Where a held copy lies: the source place of the version it copies (SHARD-v2 R33).
//!
//! A source-place hold copies each erased version into `sys.held` at that version's own place, named by the copy's
//! `source_place` column within its `source_table`. That place is stable across ownership moves, so a split, a merge or
//! a seat transfer that moves the place moves the copies held at it, whichever shard's iid prefix their keys would
//! otherwise lie at. The place is located by its source table's placement ([`super::placer`]).

use std::collections::BTreeSet;

use rtdb_fold_persisted::history::ShardPlacement;
use rtdb_format::log_record::shard::ShardId;
use rtdb_typed::model::{TableName, held_table};
use rtdb_value::{coord::Version, error::{Anomaly, Result}, id::TableRef, value::Value};

use super::placer::Locator;
use crate::transact::Effect;

/// The source table and source place bytes of the held copy `effect` writes, `None` for any other effect and for a copy
/// whose source table is no typed table.
pub fn hold_place(effect: &Effect) -> Option<(TableRef, Vec<u8>)> {
    let Effect::Put { table, cells, .. } = effect else { return None };
    if *table != held_table().table.table_ref() {
        return None;
    }
    let Some(Value::Utf8(source)) = cells.get("source_table") else { return None };
    let source = TableName::try_from(source.clone()).ok()?.table_ref();
    match cells.get("source_place") {
        Some(Value::Binary(place)) => Some((source, place.clone())),
        _ => None,
    }
}

/// The shard that owns the source place of each held copy `effects` write at `grant`, `places` locating a place name under
/// its source table (SHARD-v2 R33): the owners whose serial decisions order the copies, as the owner of any row is.
pub fn hold_owners(effects: &[Effect], placement: &ShardPlacement, grant: Version, places: &Locator) -> Result<BTreeSet<ShardId>> {
    effects.iter().filter_map(hold_place)
        // R57-L3: a held copy lies at its source row's cell, which the hold does not yet carry; until it does the source place is
        // asked of one owner, and refused PLACE_SPLIT where several shards own it.
        .map(|(table, place)| Ok(placement.require_sole_owner_at(places.place(&table, &place), grant.0)?.shard))
        .collect()
}

/// Refuses a decision by `deciding` whose held copies lie at a source place another shard owns at `grant` (SHARD-v2 R33,
/// §5): a held copy is ordered by the serial decision of the owner of its source place, so a decision by the owner holds
/// exactly its own places, and an erase that holds copies at another owner's places is a global record (V6') mixed with
/// placed writes, which stays refused in a cross-shard transaction. Refused [`GLOBAL_MIXED`](crate::errors::GLOBAL_MIXED),
/// definitely: nothing was appended, and the erase retries over the units each owner holds. At N = 1 the placement map
/// answers home at every cut and the check always passes.
pub fn require_owned_holds(
    effects: &[Effect], placement: &ShardPlacement, grant: Version, places: &Locator, deciding: ShardId,
) -> Result<()> {
    if hold_owners(effects, placement, grant, places)?.iter().any(|owner| *owner != deciding) {
        return Err(Anomaly::from_code(
            crate::errors::GLOBAL_MIXED,
            "A hold's source place is owned by a shard other than the one deciding the erase, and a global record mixed with placed writes is refused",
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

    fn copy_of(place: &[u8]) -> Effect {
        let cells = StructFields::from([
            ("source_table".into(), Value::Utf8("app.items".into())),
            ("source_place".into(), Value::Binary(place.to_vec())),
        ]);
        Effect::Put { table: held_table().table.table_ref(), valid: Interval::ALL, cells }
    }

    fn items() -> TableRef { TableRef::new("app", "items") }

    #[test]
    fn a_held_copy_lies_at_its_source_place_of_its_source_table_and_no_other_row_does() {
        let held = copy_of(b"alpha");
        assert_eq!(hold_place(&held), Some((items(), b"alpha".to_vec())));
        let cells = StructFields::from([("source_place".into(), Value::Binary(b"alpha".to_vec()))]);
        let other = Effect::Put { table: items(), valid: Interval::ALL, cells };
        assert_eq!(hold_place(&other), None);
        let unnamed = Effect::Put {
            table: held_table().table.table_ref(), valid: Interval::ALL,
            cells: StructFields::from([("source_place".into(), Value::Binary(b"alpha".to_vec()))]),
        };
        assert_eq!(hold_place(&unnamed), None, "a copy with no source table lies nowhere a placer can locate");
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
}
