//! What an index may take for granted of every row that passes a filter.
//!
//! An index of filters files each under one thing that it asks of a row, and a changed row finds only the filters that are
//! filed under what it holds. So whatever is read off a filter here is true of every row that passes it: otherwise a reader
//! would never hear of a change, without a word. What is read off may say less than the filter, whose own test follows.
//!
//! The Verus area is `filter_shape`.

#![allow(unexpected_cfgs)]
#![allow(clippy::ptr_arg, reason = "The contracts speak of the vectors that a filter holds.")]

use std::cmp::Ordering;

use super::{meaning::{is_null, named_ids}, needs::{Needs, conjuncts, needed}};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use super::{leaf, meaning::{a_selected_row_has_a_named_id, lists, names, null, placed, truth}, needs::{all_true, meets}};
use crate::filter::{Column, Filter, Keyset, KeysetSide, OrderKey};
use crate::model::Value;
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use vstd::prelude::*;

/// What a filter asks of a row, as far as an index can tell rows apart by it.
pub enum Asked<'f> {
    /// The id of the row is one of these.
    Ids(Vec<&'f Vec<u8>>),
    /// Each field ties with its value, and neither is null.
    Equal(Vec<(&'f Column, &'f Value)>),
    /// The row stands past `after` and not past `through` in the order.
    Between { order: &'f Vec<OrderKey>, after: Option<&'f Keyset>, through: Option<&'f Keyset> },
    /// Nothing that an index can use.
    Anything,
}

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

pub open spec fn holds_all(terms: Seq<(&Column, &Value)>, row: spec_fn(Column) -> Value) -> bool {
    forall|i: int| 0 <= i < terms.len() ==> {
        let (column, value) = #[trigger] terms[i];
        !null(row(*column)) && !null(*value) && leaf::order(row(*column), *value) == Ordering::Equal
    }
}

pub open spec fn stands_between(
    order: Seq<OrderKey>, after: Option<&Keyset>, through: Option<&Keyset>, row: spec_fn(Column) -> Value,
) -> bool {
    &&& after matches Some(key) ==> placed(order, *key, row) == Ordering::Greater
    &&& through matches Some(key) ==> placed(order, *key, row) != Ordering::Greater
}

pub open spec fn has_id_of(ids: Seq<&Vec<u8>>, row: spec_fn(Column) -> Value) -> bool {
    row(Column::Id) matches Value::Id(id) ==> lists(ids, id@)
}

/// The row meets what was read off the filter.
pub open spec fn fits(asked: Asked<'_>, row: spec_fn(Column) -> Value) -> bool {
    match asked {
        Asked::Ids(ids) => has_id_of(ids@, row),
        Asked::Equal(terms) => holds_all(terms@, row),
        Asked::Between { order, after, through } => stands_between(order@, after, through, row),
        Asked::Anything => true,
    }
}

}

/// The ids of the first term that names one, or no more than `most`.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out matches Some(ids) ==>
    forall|row: spec_fn(Column) -> Value| #[trigger] all_true(terms@, row) ==> has_id_of(ids@, row),
))]
fn listed_ids<'f>(terms: &Vec<&'f Filter>, most: usize) -> Option<Vec<&'f Vec<u8>>> {
    let mut at = 0usize;
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant at <= terms@.len(),
        decreases terms@.len() - at,
    ))]
    while at < terms.len() {
        if let Some(ids) = named_ids(terms[at]) {
            if ids.len() == 1 || (ids.len() > 1 && ids.len() <= most) {
                #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
                proof! {
                    assert forall|row: spec_fn(Column) -> Value| #[trigger] all_true(terms@, row) implies has_id_of(ids@, row) by {
                        if let Value::Id(id) = row(Column::Id) {
                            let term = *terms@[at as int];
                            assert(truth(term, row) == Some(true));
                            a_selected_row_has_a_named_id(term, row, id);
                            assert(names(term, id@));
                        }
                    }
                }
                return Some(ids);
            }
        }
        at += 1;
    }
    None
}

/// The fields that equal a value, term by term.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    forall|row: spec_fn(Column) -> Value| #[trigger] all_true(terms@, row) ==> holds_all(out@, row),
))]
fn equalities<'f>(terms: &Vec<&'f Filter>) -> Vec<(&'f Column, &'f Value)> {
    let mut out: Vec<(&'f Column, &'f Value)> = Vec::new();
    let mut at = 0usize;
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant
            at <= terms@.len(),
            forall|row: spec_fn(Column) -> Value| #[trigger] all_true(terms@, row) ==> holds_all(out@, row),
        decreases terms@.len() - at,
    ))]
    while at < terms.len() {
        if let Some((column, Needs::Equal(value))) = needed(terms[at]) {
            let indexed = matches!(column, Column::Field(_)) && !is_null(value);
            if indexed {
                #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
                proof_decl! { let ghost earlier = out@; }
                out.push((column, value));
                #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
                proof! {
                    assert forall|row: spec_fn(Column) -> Value| #[trigger] all_true(terms@, row) implies holds_all(out@, row) by {
                        assert(truth(*terms@[at as int], row) == Some(true));
                        assert(meets(Needs::Equal(value), row(*column)));
                        assert(holds_all(earlier, row));
                        assert forall|i: int| 0 <= i < out@.len() implies ({
                            let (column, value) = #[trigger] out@[i];
                            !null(row(*column)) && !null(*value) && leaf::order(row(*column), *value) == Ordering::Equal
                        }) by {
                            if i < earlier.len() { assert(out@[i] == earlier[i]); }
                        }
                    }
                }
            }
        }
        at += 1;
    }
    out
}

/// The stretch of the first of the orders that the filter names a position in. `by` compares two orders, and `beside` two
/// positions of one order: it only picks the tighter bound.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    requires
        forall|a: &Vec<OrderKey>, b: &Vec<OrderKey>| #[trigger] by.requires((a, b)),
        forall|a: &Vec<OrderKey>, b: &Vec<OrderKey>| #[trigger] by.ensures((a, b), Ordering::Equal) ==> *a == *b,
        forall|o: &Vec<OrderKey>, a: &Keyset, b: &Keyset| #[trigger] beside.requires((o, a, b)),
    ensures out matches Some((order, after, through)) ==>
        forall|row: spec_fn(Column) -> Value| #[trigger] all_true(terms@, row) ==> stands_between(order@, after, through, row),
))]
fn stretch<'f, By: Fn(&Vec<OrderKey>, &Vec<OrderKey>) -> Ordering, Beside: Fn(&Vec<OrderKey>, &Keyset, &Keyset) -> Ordering>(
    terms: &Vec<&'f Filter>, by: By, beside: Beside,
) -> Option<(&'f Vec<OrderKey>, Option<&'f Keyset>, Option<&'f Keyset>)> {
    let mut held: Option<(&'f Vec<OrderKey>, Option<&'f Keyset>, Option<&'f Keyset>)> = None;
    let mut at = 0usize;
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant
            at <= terms@.len(),
            forall|a: &Vec<OrderKey>, b: &Vec<OrderKey>| #[trigger] by.requires((a, b)),
            forall|a: &Vec<OrderKey>, b: &Vec<OrderKey>| #[trigger] by.ensures((a, b), Ordering::Equal) ==> *a == *b,
            forall|o: &Vec<OrderKey>, a: &Keyset, b: &Keyset| #[trigger] beside.requires((o, a, b)),
            held matches Some((order, after, through)) ==>
                forall|row: spec_fn(Column) -> Value| #[trigger] all_true(terms@, row) ==> stands_between(order@, after, through, row),
        decreases terms@.len() - at,
    ))]
    while at < terms.len() {
        if let Filter::Keyset { order, key, side } = terms[at] {
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! {
                assert forall|row: spec_fn(Column) -> Value| #[trigger] all_true(terms@, row)
                    implies truth(*terms@[at as int], row) == Some(true) by {}
            }
            let (under, after, through) = match held {
                None => (order, None, None),
                Some((under, after, through)) => match by(order, under) {
                    Ordering::Less => (order, None, None),
                    Ordering::Equal => (under, after, through),
                    Ordering::Greater => {
                        at += 1;
                        continue;
                    }
                },
            };
            held = Some(match side {
                KeysetSide::After => {
                    let keeps = match after { Some(bound) => !matches!(beside(under, bound, key), Ordering::Less), None => false };
                    (under, if keeps { after } else { Some(key) }, through)
                }
                KeysetSide::Through => {
                    let keeps = match through { Some(bound) => !matches!(beside(under, bound, key), Ordering::Greater), None => false };
                    (under, after, if keeps { through } else { Some(key) })
                }
            });
        }
        at += 1;
    }
    held
}

/// Reads off the filter what an index files it under: its ids, if it names one or no more than `most`, and otherwise the
/// fields that equal a value, and otherwise a stretch of an order.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    requires
        forall|a: &Vec<OrderKey>, b: &Vec<OrderKey>| #[trigger] by.requires((a, b)),
        forall|a: &Vec<OrderKey>, b: &Vec<OrderKey>| #[trigger] by.ensures((a, b), Ordering::Equal) ==> *a == *b,
        forall|o: &Vec<OrderKey>, a: &Keyset, b: &Keyset| #[trigger] beside.requires((o, a, b)),
    ensures forall|row: spec_fn(Column) -> Value| #[trigger] truth(*filter, row) == Some(true) ==> fits(out, row),
))]
pub(super) fn asked<By: Fn(&Vec<OrderKey>, &Vec<OrderKey>) -> Ordering, Beside: Fn(&Vec<OrderKey>, &Keyset, &Keyset) -> Ordering>(
    filter: &Filter, most: usize, by: By, beside: Beside,
) -> Asked<'_> {
    let terms = conjuncts(filter);
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        assert forall|row: spec_fn(Column) -> Value| #[trigger] truth(*filter, row) == Some(true) implies all_true(terms@, row) by {}
    }
    if let Some(ids) = listed_ids(&terms, most) { return Asked::Ids(ids); }
    let equal = equalities(&terms);
    if equal.len() > 0 { return Asked::Equal(equal); }
    match stretch(&terms, by, beside) {
        Some((order, after, through)) => Asked::Between { order, after, through },
        None => Asked::Anything,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;
    use crate::filter::{Compare, index_shape};

    fn field(name: &str, value: Value) -> Filter {
        Filter::Compare { column: Column::Field(name.into()), op: Compare::Eq, value }
    }

    fn ids(ids: &[&[u8]]) -> Filter { Filter::In { column: Column::Id, values: ids.iter().map(|id| Value::Id(id.to_vec())).collect() } }

    #[test]
    fn a_filter_is_filed_under_its_ids_then_its_equalities_then_a_stretch() {
        let equal = field("a", Value::Int64(1));
        let nested = Filter::And(vec![Filter::And(vec![equal.clone()]), ids(&[b"x", b"y"])]);
        assert!(matches!(index_shape(&nested, 2), Asked::Ids(ids) if ids == [&b"x".to_vec(), &b"y".to_vec()]));
        assert!(matches!(index_shape(&nested, 1), Asked::Equal(terms) if terms == [(&Column::Field("a".into()), &Value::Int64(1))]));
        assert!(matches!(index_shape(&ids(&[b"x"]), 0), Asked::Ids(_)));
        for loose in [ids(&[]), field("a", Value::Null), Filter::Or(vec![equal.clone()]), Filter::Not(Box::new(equal))] {
            assert!(matches!(index_shape(&loose, 4), Asked::Anything));
        }
    }

    #[test]
    fn a_stretch_keeps_the_tightest_bounds_of_the_first_order() {
        let order = |name: &str| vec![OrderKey { column: Column::Field(name.into()), descending: false }];
        let key = |at| Keyset(vec![Value::Int64(at)]);
        let bound = |name, at, side| Filter::Keyset { order: order(name), key: key(at), side };
        let filter = Filter::And(vec![
            bound("b", 0, KeysetSide::After), bound("a", 1, KeysetSide::After), bound("a", 9, KeysetSide::Through),
            bound("a", 3, KeysetSide::After), bound("a", 7, KeysetSide::Through), bound("a", 2, KeysetSide::After),
        ]);
        let Asked::Between { order: under, after, through } = index_shape(&filter, 4) else { panic!("a stretch") };
        assert_eq!((under, after, through), (&order("a"), Some(&key(3)), Some(&key(7))));
    }
}
