//! What a live view holds in an ordered map: the values of a MIN or MAX and of a group's key, by the order of
//! [`compare_written`], and the values of a distinct count, by the bytes that tell them apart.
//!
//! A map answers by the order of its keys, so that order must be lawful for each value that a map can hold. It is for every
//! type that has an order, and no other value gets in. A distinct count takes a value of any type, and holds its bytes.
//! The Verus area is `written_value`.

#![allow(unexpected_cfgs)]

use std::cmp::Ordering;

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use super::{group_key::said_of, value_order::rank_of, written_order::{is_ordered, written}};
use super::{group_key::distinct_bytes, written_order::{NoOrder, compare_written, in_order}};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use crate::{count_contributors::value_bytes::{Said, code, sound}, seek::term::ordered};
use crate::model::Value;
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use vstd::{prelude::*, std_specs::cmp as orders};

/// A value of a type that has an order, by its place and then by the places that it is written with.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug))]
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
pub struct WrittenValue(Value);

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

/// The order of all values. It is [`compare_written`] where both have an order. The others, which no [`WrittenValue`] holds,
/// stand behind those and tie with their own kind.
pub open spec fn held_order(a: Value, b: Value) -> Ordering {
    if is_ordered(a) && is_ordered(b) { written(a, b) } else { ordered(rank_of(a), rank_of(b)) }
}

/// Whether `held` stands for `value` in a distinct count.
pub open spec fn is_counted_as(held: Value, value: Value) -> bool {
    match held {
        Value::Binary(bytes) => exists|said: Said| #[trigger] said_of(said, value) && bytes@ == code(said),
        _ => false,
    }
}

impl WrittenValue {
    pub closed spec fn value(self) -> Value { self.0 }

    #[verifier::type_invariant]
    closed spec fn has_its_place(&self) -> bool { is_ordered(self.0) }
}

impl orders::PartialEqSpecImpl for WrittenValue {
    open spec fn obeys_eq_spec() -> bool { true }
    open spec fn eq_spec(&self, other: &Self) -> bool { held_order(self.value(), other.value()) == Ordering::Equal }
}

impl orders::PartialOrdSpecImpl for WrittenValue {
    open spec fn obeys_partial_cmp_spec() -> bool { true }
    open spec fn partial_cmp_spec(&self, other: &Self) -> Option<Ordering> { Some(held_order(self.value(), other.value())) }
}

impl orders::OrdSpecImpl for WrittenValue {
    open spec fn obeys_cmp_spec() -> bool { true }
    open spec fn cmp_spec(&self, other: &Self) -> Ordering { held_order(self.value(), other.value()) }
}

}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl WrittenValue {
    /// Refuses a value of a type that has no order.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
        out is Ok == is_ordered(value),
        out matches Ok(held) ==> held.value() == value,
    ))]
    pub fn of(value: Value) -> Result<Self, NoOrder> {
        match in_order(&value) { Ok(()) => Ok(Self(value)), Err(refused) => Err(refused) }
    }

    /// What a distinct count holds for a value: one entry for all that a group holds together. Only a value whose bytes no
    /// memory holds has none.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
        requires sound(*value),
        ensures out matches Some(held) ==> is_counted_as(held.value(), *value),
    ))]
    pub fn distinct(value: &Value) -> Option<Self> {
        let bytes = distinct_bytes(value)?;
        Some(Self(Value::Binary(bytes)))
    }

    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures *out == self.value()))]
    pub fn as_value(&self) -> &Value { &self.0 }
}

impl PartialEq for WrittenValue {
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
        out == (held_order(self.value(), other.value()) == Ordering::Equal)))]
    fn eq(&self, other: &Self) -> bool { matches!(self.cmp(other), Ordering::Equal) }
}

impl Eq for WrittenValue {}

impl PartialOrd for WrittenValue {
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
        out == Some(held_order(self.value(), other.value()))))]
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> { Some(self.cmp(other)) }
}

impl Ord for WrittenValue {
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
        out == held_order(self.value(), other.value())))]
    fn cmp(&self, other: &Self) -> Ordering {
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! { use_type_invariant(self); use_type_invariant(other); }
        compare_written(&self.0, &other.0)
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_count_holds_a_number_once_and_an_extremum_holds_each_form() {
        let forms = [Value::Int64(5), Value::Decimal { scale: 0, unscaled: 5 }, Value::Decimal { scale: 2, unscaled: 500 }];
        for (at, left) in forms.iter().enumerate() {
            for (other, right) in forms.iter().enumerate() {
                assert_eq!(WrittenValue::distinct(left), WrittenValue::distinct(right));
                let [left, right] = [left, right].map(|value| WrittenValue::of(value.clone()).unwrap());
                assert_eq!(left.cmp(&right), at.cmp(&other));
            }
        }
    }

    #[test]
    fn a_value_without_an_order_is_counted_and_has_no_place() {
        let lists = [vec![], vec![Value::Int64(1)], vec![Value::Int64(2)]].map(Value::List);
        for (at, left) in lists.iter().enumerate() {
            assert_eq!(WrittenValue::of(left.clone()).unwrap_err(), NoOrder { kind: "list" });
            for (other, right) in lists.iter().enumerate() {
                assert_eq!(WrittenValue::distinct(left) == WrittenValue::distinct(right), at == other);
            }
        }
    }
}
