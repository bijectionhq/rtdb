//! Where a held copy lies: the source place of the version it copies (SHARD-v2 R33).
//!
//! A source-place hold copies each erased version into `sys.held` at that version's own place, named by the copy's
//! `source_place` column. That place is stable across ownership moves, so a split, a merge or a seat transfer that moves
//! the place moves the copies held at it, whichever shard's iid prefix their keys would otherwise lie at.

use rtdb_fold_persisted::history::ShardPlacement;
use rtdb_format::log_record::shard::ShardId;
use rtdb_typed::model::held_table;
use rtdb_value::{coord::Version, error::{Anomaly, Result}, id::Place, value::Value};

use crate::transact::Effect;

/// The place a typed row's place name lies at, until typed places are placed: home's, as every shard writer locates them.
pub fn home_place(_: &[u8]) -> Place { Place::Home }

/// The source place bytes of the held copy `effect` writes, `None` for any other effect.
pub fn hold_place(effect: &Effect) -> Option<Vec<u8>> {
    let Effect::Put { table, cells, .. } = effect else { return None };
    if *table != held_table().table.table_ref() {
        return None;
    }
    match cells.get("source_place") {
        Some(Value::Binary(place)) => Some(place.clone()),
        _ => None,
    }
}

/// Refuses a decision whose held copies lie at a source place that `placement` does not give home at `grant`
/// (SHARD-v2 R33): `owner_at(source_place, grant)` must be home for each, `places` locating the place name. Home decides
/// every hold, since typed submissions are home's work and every typed place is Home until placed, so a hold decided
/// here is sound only where home also owns the source place; any other owner is refused Busy
/// [`HOLD_OFF_HOME`](crate::errors::HOLD_OFF_HOME), retryable. This is the hook the owner-shard port of a hold replaces
/// once placed typed places land. At N = 1 the placement map answers home at every cut and the check always passes.
pub fn require_home_holds(
    effects: &[Effect], placement: &ShardPlacement, grant: Version, places: fn(&[u8]) -> Place,
) -> Result<()> {
    for place in effects.iter().filter_map(hold_place) {
        if placement.owner_at(places(&place), grant.0)?.shard != ShardId::HOME {
            return Err(Anomaly::from_code(
                crate::errors::HOLD_OFF_HOME,
                "A hold's source place is owned by a shard other than home at the grant, and only home decides a hold",
            ));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use rtdb_format::log_record::shard::{PlaceRange, ShardRecord};
    use rtdb_value::{ordered::StructFields, time::Interval};

    use super::*;

    #[test]
    fn a_held_copy_lies_at_its_source_place_and_no_other_row_does() {
        let cells = StructFields::from([("source_place".into(), Value::Binary(b"alpha".to_vec()))]);
        let held = Effect::Put { table: held_table().table.table_ref(), valid: Interval::ALL, cells: cells.clone() };
        assert_eq!(hold_place(&held), Some(b"alpha".to_vec()));
        let other = Effect::Put { table: rtdb_value::id::TableRef::new("app", "items"), valid: Interval::ALL, cells };
        assert_eq!(hold_place(&other), None);
    }

    fn copy(place: &[u8]) -> Effect {
        let cells = StructFields::from([("source_place".into(), Value::Binary(place.to_vec()))]);
        Effect::Put { table: held_table().table.table_ref(), valid: Interval::ALL, cells }
    }

    fn shard_two_owns_the_upper_half() -> ShardPlacement {
        let record = ShardRecord::Place {
            places: vec![PlaceRange::Prefixes { start: [0x80, 0, 0, 0], end: None }], shard: ShardId(2), epoch: 1, seat: None,
        };
        rtdb_fold_persisted::history::DbHead::genesis([1; 16]).fold_shard_record(&record, 5).unwrap().shard_placement().clone()
    }

    #[test]
    fn a_hold_whose_source_place_home_owns_is_decided() {
        let placement = shard_two_owns_the_upper_half();
        let places = |_: &[u8]| Place::At([0x10, 0, 0, 0]);
        assert!(require_home_holds(&[copy(b"near")], &placement, Version(9), places).is_ok());
        assert!(require_home_holds(&[copy(b"near")], &placement, Version(9), home_place).is_ok());
        assert!(require_home_holds(&[], &placement, Version(9), places).is_ok(), "no hold, nothing to check");
    }

    #[test]
    fn a_hold_whose_source_place_shard_2_owns_is_refused_busy() {
        let placement = shard_two_owns_the_upper_half();
        let places = |name: &[u8]| if name == b"far" { Place::At([0x90, 0, 0, 0]) } else { Place::At([0x10, 0, 0, 0]) };
        let refused = require_home_holds(&[copy(b"near"), copy(b"far")], &placement, Version(9), places).unwrap_err();
        assert_eq!(refused.code, crate::errors::HOLD_OFF_HOME);
        assert!(refused.is(&rtdb_value::error::Kind::Busy(rtdb_value::error::BusyKind::Busy)));
    }

    #[test]
    fn at_one_shard_the_check_always_passes() {
        let places = |_: &[u8]| Place::At([0x90, 0, 0, 0]);
        assert!(require_home_holds(&[copy(b"far")], &ShardPlacement::default(), Version(9), places).is_ok());
    }
}
