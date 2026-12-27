//! How a batch moves the signed count of the holders of a unique tuple. The Verus area is `adapter_submit_judge`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn one(holds: bool) -> int { if holds { 1 } else { 0 } }

}

/// The holders after a key whose stored row held the tuple as `before` says holds it as `after` says. Nothing where the
/// count lacks the stored holder or has no room for the new one, so the count is no evidence.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match out {
        Some(next) => next as int == count as int - one(before) + one(after) && count as int >= one(before),
        None => (count as int) < one(before) || count as int - one(before) + one(after) > u64::MAX as int,
    },
))]
pub(super) fn counted(count: u64, before: bool, after: bool) -> Option<u64> {
    match (before, after) {
        (false, false) => Some(count),
        (false, true) => count.checked_add(1),
        (true, false) => count.checked_sub(1),
        (true, true) => if count == 0 { None } else { Some(count) },
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};

    use super::{super::UniqueTuple, counted};
    use crate::{model::{ColumnDef, ColumnType, F64, Row, TableDef, TableName, ValidTime, Value}, seek::ordered_tuple_key};

    fn one_column(ty: ColumnType) -> TableDef {
        TableDef {
            table: TableName::new("app", "holders").unwrap(),
            columns: vec![ColumnDef { name: "v".into(), ty, nullable: true, backfill: None }],
            indexes: Vec::new(), valid_mode: false.into(), expires: false, place_by: None, domain: None, rewind_exempt: false,
        }
    }

    #[test]
    fn a_row_holds_a_tuple_exactly_where_its_entry_lies_under_the_prefix() {
        let columns = ["v".to_owned()];
        let texts = ["", "a", "a\0", "\u{e9}", "e\u{301}", "\u{c9}", "5"].map(|text| Value::Utf8(text.into()));
        let floats = [0, 1 << 63, 5.0_f64.to_bits(), f64::NAN.to_bits(), 0x7fff_ffff_ffff_ffff, 0xfff0_0000_0000_0001]
            .map(|bits| Value::Float64(F64(f64::from_bits(bits))));
        for (ty, mut values) in [
            (ColumnType::Utf8, texts.to_vec()),
            (ColumnType::Float64, floats.to_vec()),
            (ColumnType::Int64, [i64::MIN, -5, 0, 5].map(Value::Int64).to_vec()),
            (ColumnType::Binary, vec![Value::Binary(vec![]), Value::Binary(vec![0]), Value::Binary(vec![0, 0])]),
        ] {
            values.push(Value::Null);
            let def = one_column(ty);
            for wanted in &values {
                let wanted = std::slice::from_ref(wanted);
                let tuple = UniqueTuple::admitted(&def, &columns, b"home", wanted, 7).unwrap();
                let prefix = ordered_tuple_key(b"home", wanted).unwrap();
                for held in &values {
                    let row = Row {
                        id: vec![1], place: b"home".to_vec(), units: BTreeSet::new(), valid: ValidTime::ALWAYS, expires: None,
                        columns: BTreeMap::from([("v".into(), held.clone())]),
                    };
                    let mut entry = ordered_tuple_key(b"home", [held]).unwrap();
                    rtdb_value::index_key::ordered_bytes(&row.id, &mut entry);
                    assert_eq!(tuple.held_by(&row), entry.starts_with(&prefix), "{held:?} {wanted:?}");
                }
            }
        }
    }

    #[test]
    fn a_unique_tuple_takes_no_number_of_another_scale() {
        let columns = ["v".to_owned()];
        let five = [Value::Decimal { scale: 1, unscaled: 50 }];
        assert!(UniqueTuple::admitted(&one_column(ColumnType::Int64), &columns, b"home", &five, 7).is_none());
        assert!(ordered_tuple_key(b"home", &five).is_none());
    }

    #[test]
    fn a_key_moves_the_count_by_what_it_held_and_holds() {
        assert_eq!(counted(1, true, false), Some(0));
        assert_eq!(counted(1, true, true), Some(1));
        assert_eq!(counted(1, false, true), Some(2));
        assert_eq!(counted(1, false, false), Some(1));
        assert_eq!((counted(0, true, true), counted(0, true, false), counted(u64::MAX, false, true)), (None, None, None));
    }
}
