//! The order of time stamps, as their numbers.
//!
//! A limit of time is taken with [`crate::tighter_limit::tighter_limit`], and caps, deadlines and floors are looked up in ordered
//! maps under a time. Both answer by this order, which is the one that the derived comparison had. The Verus area is `named_keys`.

#![allow(unexpected_cfgs)]

use std::cmp::Ordering;

use crate::timestamp::Timestamp;
#[cfg(verus_keep_ghost)]
use crate::lawful_keys::lawful_through;
#[cfg(verus_keep_ghost)]
use vstd::{
    laws_cmp::{group_laws_cmp, obeys_cmp, obeys_cmp_concrete_eq}, prelude::*,
    std_specs::cmp::{self as orders, OrdSpec, PartialEqSpec, PartialOrdSpec},
};

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn time_order(a: Timestamp, b: Timestamp) -> Ordering {
    if a.0 < b.0 { Ordering::Less } else if a.0 > b.0 { Ordering::Greater } else { Ordering::Equal }
}

/// What an ordered set or map of times needs. Two that compare equal are one.
pub proof fn times_are_ordered()
    ensures obeys_cmp::<Timestamp>(), obeys_cmp_concrete_eq::<Timestamp>(),
{
    broadcast use group_laws_cmp;
    let number = |at: Timestamp| at.0;
    assert forall|x: Timestamp, y: Timestamp| #[trigger] x.eq_spec(&y) == number(x).eq_spec(&number(y)) by {}
    assert forall|x: Timestamp, y: Timestamp| #[trigger] x.partial_cmp_spec(&y) == number(x).partial_cmp_spec(&number(y)) by {}
    assert forall|x: Timestamp, y: Timestamp| #[trigger] x.cmp_spec(&y) == number(x).cmp_spec(&number(y)) by {}
    lawful_through::<Timestamp, i64>(number);
    assert forall|a: Timestamp, b: Timestamp| (#[trigger] a.cmp_spec(&b) == Ordering::Equal) <==> a == b by {}
}

/// The comparison spec of `Timestamp` is `time_order`.
pub proof fn time_cmp_is_order(a: Timestamp, b: Timestamp)
    ensures
        a.eq_spec(&b) == (a == b),
        a.partial_cmp_spec(&b) == Some(time_order(a, b)),
        a.cmp_spec(&b) == time_order(a, b),
{}

impl orders::PartialEqSpecImpl for Timestamp {
    open spec fn obeys_eq_spec() -> bool { true }
    closed spec fn eq_spec(&self, other: &Self) -> bool { self.0 == other.0 }
}

impl orders::PartialOrdSpecImpl for Timestamp {
    open spec fn obeys_partial_cmp_spec() -> bool { true }
    closed spec fn partial_cmp_spec(&self, other: &Self) -> Option<Ordering> { Some(time_order(*self, *other)) }
}

impl orders::OrdSpecImpl for Timestamp {
    open spec fn obeys_cmp_spec() -> bool { true }
    closed spec fn cmp_spec(&self, other: &Self) -> Ordering { time_order(*self, *other) }
}

}

impl PartialEq for Timestamp {
    #[inline]
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (*self == *other)))]
    fn eq(&self, other: &Self) -> bool { self.0 == other.0 }
}

impl Eq for Timestamp {}

impl PartialOrd for Timestamp {
    #[inline]
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == Some(time_order(*self, *other))))]
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> { Some(self.cmp(other)) }
}

impl Ord for Timestamp {
    #[inline]
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == time_order(*self, *other)))]
    fn cmp(&self, other: &Self) -> Ordering {
        if self.0 < other.0 { Ordering::Less } else if other.0 < self.0 { Ordering::Greater } else { Ordering::Equal }
    }
}

#[cfg(test)]
mod tests {
    use super::Timestamp;

    #[test]
    fn times_compare_as_their_numbers() {
        let numbers = [i64::MIN, -1, 0, 1, i64::MAX];
        for left in numbers {
            for right in numbers {
                let (one, other) = (Timestamp(left), Timestamp(right));
                assert_eq!((one.cmp(&other), one == other, one < other), (left.cmp(&right), left == right, left < right));
            }
        }
    }
}
