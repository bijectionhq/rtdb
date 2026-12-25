//! One order of values that also tells apart how a number is written.
//!
//! [`compare_values`] ties 5, 5.0 and 5.00, so a group of rows can hold several forms of its key, and of its least and its
//! greatest value. Which form an answer shows depends on the rows alone: this order puts an integer before a decimal that
//! ties with it, and a decimal before one with more places. MIN shows its least value, MAX its greatest, and a group shows
//! in each column of its key what MIN over that column shows. A query folds its rows by [`takes_over`], in any order, and a
//! live view keeps the values that it holds in an ordered map by [`WrittenValue`]. The Verus area is `written_order`.
//!
//! A vector, a point, a list, a struct and a geometry have no order. Whatever answers which of two values comes first
//! refuses them by [`in_order`]: MIN, MAX and the terms of an ORDER BY and of a rank. Groups, DISTINCT and partitions
//! admit them, since they ask only whether two values are equal.

#![allow(unexpected_cfgs)]

use std::cmp::Ordering;

use rtdb_value::{extremum, truth::Order};

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use super::value_order::order;
use super::value_order::{compare_values, numbers};
use crate::model::Value;
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use crate::seek::term::ordered;
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use vstd::prelude::*;

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

/// Whether the value is of a type that has an order.
pub open spec fn is_ordered(value: Value) -> bool {
    !(value is Vector || value is Point || value is List || value is Struct || value is Geometry)
}

/// The places of a decimal, and one form that comes before them for every other value.
pub open spec fn form_of(value: Value) -> i64 {
    match value {
        Value::Decimal { scale, .. } => scale as i64,
        _ => -1,
    }
}

pub open spec fn written(left: Value, right: Value) -> Ordering {
    if order(left, right) == Ordering::Equal { ordered(form_of(left), form_of(right)) } else { order(left, right) }
}

pub open spec fn asked(order: Ordering) -> Order {
    match order {
        Ordering::Less => Order::Less,
        Ordering::Equal => Order::Equal,
        Ordering::Greater => Order::Greater,
    }
}

/// What MIN (`minimum`) or MAX holds after one more value.
pub open spec fn over(value: Value, held: Option<Value>, minimum: bool) -> bool {
    extremum::replacement(match held { None => None, Some(held) => Some(asked(written(value, held))) }, minimum)
}

}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out == form_of(*value)))]
fn form(value: &Value) -> i64 {
    match value {
        Value::Decimal { scale, .. } => i64::from(*scale),
        _ => -1,
    }
}

/// The order of two values, and of two that tie the one with fewer places first.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out == written(*left, *right)))]
pub fn compare_written(left: &Value, right: &Value) -> Ordering {
    match compare_values(left, right) {
        Ordering::Equal => numbers(form(left), form(right)),
        decided => decided,
    }
}

/// A value was asked for its place among others, and its type has no order.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Copy, Debug, Eq, PartialEq))]
pub struct NoOrder {
    pub kind: &'static str,
}

#[cfg(not(verus_keep_ghost))]
impl std::fmt::Display for NoOrder {
    fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(out, "MIN, MAX and ORDER BY ask which value comes first, and a {} has no order. Name one of its fields, or a \
            column of a type that has an order", self.kind)
    }
}

#[cfg(not(verus_keep_ghost))]
impl NoOrder {
    pub fn into_anomaly(self) -> rtdb_value::error::Anomaly {
        rtdb_value::error::Anomaly::from_code(crate::errors::INVALID_PREDICATE, self.to_string())
    }
}

/// Refuses a value of a type that has no order.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out is Ok == is_ordered(*value)))]
pub fn in_order(value: &Value) -> Result<(), NoOrder> {
    let kind = match value {
        Value::Null | Value::Bool(_) | Value::Int64(_) | Value::Float64(_) | Value::Utf8(_) | Value::Binary(_)
        | Value::Timestamp(_) | Value::Id(_) | Value::Decimal { .. } => return Ok(()),
        Value::Vector(_) => "vector",
        Value::Point { .. } => "point",
        Value::List(_) => "list",
        Value::Struct(_) => "struct",
        Value::Geometry(_) => "geometry",
    };
    Err(NoOrder { kind })
}

/// Whether MIN (`minimum`) or MAX shows `value` instead of what it holds. Refuses a value that has no order, also as the
/// first one.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    out is Ok == is_ordered(*value),
    out matches Ok(said) ==> said == over(*value, match held { None => None, Some(held) => Some(*held) }, minimum),
))]
pub fn takes_over(value: &Value, held: Option<&Value>, minimum: bool) -> Result<bool, NoOrder> {
    match in_order(value) { Ok(()) => {}, Err(refused) => return Err(refused) }
    let found = match held {
        None => None,
        Some(held) => Some(match compare_written(value, held) {
            Ordering::Less => Order::Less,
            Ordering::Equal => Order::Equal,
            Ordering::Greater => Order::Greater,
        }),
    };
    Ok(extremum::replaces(found, minimum))
}

/// [`takes_over`] of MIN for a value that is known to tie with the one held, as two values of one group's key do.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    requires order(*value, *held) == Ordering::Equal,
    ensures out == over(*value, Some(*held), true),
))]
pub(crate) fn is_written_before(value: &Value, held: &Value) -> bool { form(value) < form(held) }

/// A value of a live MIN or MAX, or of a live group's key, in the order of [`compare_written`].
#[cfg(not(verus_keep_ghost))]
#[derive(Clone, Debug)]
pub struct WrittenValue(Value);

#[cfg(not(verus_keep_ghost))]
impl WrittenValue {
    /// The value in its canonical form: one NaN, and two zeros.
    pub fn canonical(value: Value) -> Self { Self(value.canonical()) }

    /// One form for all values that tie, so an ordered set of them has an entry for each distinct value.
    pub fn distinct(value: Value) -> Self { Self(super::number_form(value.canonical())) }

    pub fn as_value(&self) -> &Value { &self.0 }

    pub fn held_bytes(&self) -> usize { self.0.held_bytes() }
}

#[cfg(not(verus_keep_ghost))]
impl PartialEq for WrittenValue {
    fn eq(&self, other: &Self) -> bool { self.cmp(other).is_eq() }
}

#[cfg(not(verus_keep_ghost))]
impl Eq for WrittenValue {}

#[cfg(not(verus_keep_ghost))]
impl PartialOrd for WrittenValue {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> { Some(self.cmp(other)) }
}

#[cfg(not(verus_keep_ghost))]
impl Ord for WrittenValue {
    fn cmp(&self, other: &Self) -> Ordering { compare_written(&self.0, &other.0) }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn what_ties_is_shown_with_the_fewest_places_by_min_and_the_most_by_max() {
        let decimal = |unscaled, scale| Value::Decimal { scale, unscaled };
        let forms = [Value::Int64(5), decimal(5, 0), decimal(50, 1), decimal(500, 2)];
        for (at, left) in forms.iter().enumerate() {
            for (other, right) in forms.iter().enumerate() {
                assert_eq!(compare_values(left, right), Ordering::Equal);
                assert_eq!(compare_written(left, right), at.cmp(&other));
                assert_eq!(takes_over(left, Some(right), true), Ok(at < other));
                assert_eq!(takes_over(left, Some(right), false), Ok(at > other));
                assert_eq!(is_written_before(left, right), at < other);
                assert_eq!(WrittenValue::distinct(left.clone()), WrittenValue::distinct(right.clone()));
            }
        }
        assert_eq!(compare_written(&decimal(501, 2), &Value::Int64(5)), Ordering::Greater);
    }

    #[test]
    fn min_and_max_refuse_a_value_without_an_order_by_its_type() {
        use crate::model::F64;
        let open = [
            (Value::Vector(vec![]), "vector"), (Value::Point { lon: F64(0.0), lat: F64(0.0) }, "point"),
            (Value::List(vec![]), "list"), (Value::Struct(Default::default()), "struct"), (Value::Geometry(vec![]), "geometry"),
        ];
        for (value, kind) in open {
            for minimum in [true, false] {
                assert_eq!(takes_over(&value, None, minimum), Err(NoOrder { kind }));
                assert_eq!(takes_over(&value, Some(&Value::Int64(1)), minimum), Err(NoOrder { kind }));
            }
            let told = NoOrder { kind }.to_string();
            assert!(told.contains(&format!("a {kind} has no order")) && told.contains("one of its fields"), "{told}");
        }
    }
}
