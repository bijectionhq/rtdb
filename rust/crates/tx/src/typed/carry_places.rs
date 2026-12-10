//! Where a kept-total carry lies: the logical typed place of the row whose erase counted it (SHARD-v2 ix-guard, R28).
//!
//! An erase of a row under a total that keeps erased contributions counts one payload-free contribution at the row's
//! logical place (`Effect::EraseVersions::kept_counts`, folded by `DbHead::keep_total_count`). The place is stable
//! across ownership moves, so a split, a merge or a seat transfer that moves it moves the carry with it, whichever
//! shard's iid prefix the row's key would otherwise lie at. It is located by the erased row's table
//! ([`super::placer`]).

use rtdb_value::id::{EntityId, TableRef};

use crate::transact::Effect;

/// The erased row's table and the logical place bytes of the carry `effect` counts, `None` for any effect that counts none.
pub fn carry_place(effect: &Effect) -> Option<(TableRef, Vec<u8>)> {
    if let Effect::FoldExpired { table, place, .. } = effect {
        return Some((table.table_ref(), place.clone()));
    }
    let Effect::EraseVersions { table, id: EntityId::Binary(key), kept_counts, .. } = effect else { return None };
    if kept_counts.is_empty() {
        return None;
    }
    rtdb_value::place::split_key(key).map(|(place, _)| (table.clone(), place.to_vec()))
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use rtdb_value::id::{Iid, TableRef};

    use super::*;
    use crate::transact::db_writer::KeptCount;

    fn erase(place: &[u8], kept: bool) -> Effect {
        let key = rtdb_value::place::row_key(place, b"r1");
        let kept_counts = if kept { BTreeSet::from([KeptCount { index: "total".into(), projection: [1; 32] }]) } else { BTreeSet::new() };
        Effect::EraseVersions {
            table: TableRef::new("app", "items"), id: EntityId::Binary(key), iid: Iid([2; 16]), versions: Vec::new(),
            ends_visible: true, kept_counts,
        }
    }

    #[test]
    fn a_carry_lies_at_the_place_of_the_row_whose_erase_counted_it_and_no_other_erase_does() {
        assert_eq!(carry_place(&erase(b"alpha", true)), Some((TableRef::new("app", "items"), b"alpha".to_vec())));
        assert_eq!(carry_place(&erase(b"alpha", false)), None, "an erase that kept no count carries nothing");
        let delete = Effect::Delete {
            table: TableRef::new("app", "items"), id: EntityId::Binary(rtdb_value::place::row_key(b"alpha", b"r1")),
            valid: rtdb_value::time::Interval::ALL,
        };
        assert_eq!(carry_place(&delete), None);
    }
}
