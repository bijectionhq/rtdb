//! Where a held copy lies: the source place of the version it copies (SHARD-v2 R33).
//!
//! A source-place hold copies each erased version into `sys.held` at that version's own place, named by the copy's
//! `source_place` column. That place is stable across ownership moves, so a split, a merge or a seat transfer that moves
//! the place moves the copies held at it, whichever shard's iid prefix their keys would otherwise lie at.

use rtdb_typed::model::held_table;
use rtdb_value::value::Value;

use crate::transact::Effect;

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

#[cfg(test)]
mod tests {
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
}
