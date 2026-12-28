//! What a filter lets a read seek: the unit that every selected row carries, and the instants at which it can expire.

use rtdb_schema::model::{Row, TableName, Value};
use rtdb_storage_encoding::key_id::KeyId;

use super::{Column, Compare, Filter, needs::conjuncts};

/// A unit that a row carries, whose `units` entries name the row by the unit's digest, at every place at once.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Posting(pub Vec<u8>);

impl Posting {
    pub fn digest(&self) -> [u8; 32] { KeyId::of(&self.0).0 }

    /// Whether `row` of `table` carries this.
    pub fn is_on(&self, table: &TableName, row: &Row) -> bool { row.units.contains(&self.0) }
}

/// The unit that a top-level conjunct of `filter` requires: every row the filter admits carries it, so a seek of
/// its `units` entries finds every row the filter can match, at every place.
/// Where several conjuncts each require one, the first is sought and the filter applies the rest.
pub fn sought_posting(filter: &Filter) -> Option<Posting> {
    conjuncts(filter).into_iter().find_map(|term| match term {
        Filter::Contains { column: Column::Units, value: Value::Binary(unit) } => Some(Posting(unit.clone())),
        _ => None,
    })
}

/// The expiry range `[from, to)` a filter's top-level conjunction bounds `_expires` to, when it requires a timestamp: the
/// rows outside it never match, so an `expires` seek finds every row it can match.
pub fn expiry_range(filter: &Filter) -> Option<(Option<i64>, Option<i64>)> {
    let terms: Vec<(Compare, i64)> = conjuncts(filter).into_iter().filter_map(|term| match term {
        Filter::Compare { column: Column::Expires, op, value: Value::Timestamp(at) } => Some((*op, *at)),
        _ => None,
    }).collect();
    super::term::expiry_window(&terms)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn expiry_comparisons_select_open_and_closed_index_ranges() {
        let compare = |op, at| Filter::Compare { column: Column::Expires, op, value: Value::Timestamp(at) };
        let between = Filter::And(vec![compare(Compare::Gt, 100), compare(Compare::Le, 200)]);
        assert_eq!(expiry_range(&between), Some((Some(101), Some(201))));
        assert_eq!(expiry_range(&compare(Compare::Gt, 100)), Some((Some(101), None)));
        for op in [Compare::Le, Compare::Eq] {
            assert_eq!(expiry_range(&compare(op, i64::MAX)), Some(((op == Compare::Eq).then_some(i64::MAX), None)));
            assert!(matches!(expiry_range(&compare(op, i64::MAX - 1)), Some((_, Some(i64::MAX)))));
        }
        assert_eq!(expiry_range(&Filter::Or(vec![compare(Compare::Lt, 5)])), None, "only the top-level conjunction bounds");
    }

    #[test]
    fn a_seek_chosen_from_a_filter_holds_every_row_the_filter_selects() {
        let instants = [i64::MIN, -1, 0, 1, i64::MAX - 1, i64::MAX];
        let ops = [Compare::Eq, Compare::Ne, Compare::Lt, Compare::Le, Compare::Gt, Compare::Ge];
        let compares: Vec<_> = ops.iter().flat_map(|op| instants.iter().map(|at| {
            Filter::Compare { column: Column::Expires, op: *op, value: Value::Timestamp(*at) }
        })).collect();
        fn row(expires: Option<i64>, unit: &'static [u8]) -> impl Fn(&Column) -> Value {
            move |column| match column {
                Column::Expires => expires.map_or(Value::Null, Value::Timestamp),
                Column::Units => Value::List(vec![Value::Binary(b"u0".to_vec()), Value::Binary(unit.to_vec())]),
                _ => Value::Null,
            }
        }
        let unit = Filter::Contains { column: Column::Units, value: Value::Binary(b"u1".to_vec()) };
        for first in &compares {
            for second in &compares {
                let filter = Filter::And(vec![unit.clone(), first.clone(), second.clone()]);
                assert_eq!(sought_posting(&filter), Some(Posting(b"u1".to_vec())));
                assert!(!filter.matches_columns(&row(Some(0), b"u2")), "a row without the unit");
                assert!(!filter.matches_columns(&row(None, b"u1")), "a row without an expiry");
                for expires in instants.into_iter().filter(|at| filter.matches_columns(&row(Some(*at), b"u1"))) {
                    let Some((from, to)) = expiry_range(&filter) else { continue };
                    assert!(from.is_none_or(|from| from <= expires) && to.is_none_or(|to| expires < to), "{filter:?} selects {expires}");
                }
            }
        }
    }

    #[test]
    fn conjuncts_keep_their_order_over_empty_and_nested_groups() {
        let leaf = Filter::IsNull(Column::Id);
        let other = Filter::IsNull(Column::Field("x".into()));
        let filter = Filter::And(vec![
            Filter::And(vec![leaf.clone(), Filter::And(vec![])]),
            other.clone(),
            Filter::And(vec![leaf.clone()]),
        ]);
        assert_eq!(conjuncts(&filter), vec![&leaf, &other, &leaf]);
    }
}
