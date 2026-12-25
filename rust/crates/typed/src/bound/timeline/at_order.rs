//! The order of the instants of a timeline.
//!
//! A batch nets the changes of a timed bound in an ordered map under their instants, and that map answers by this order.
//! [`instants_are_ordered`] proves it lawful, and that only one instant ties with itself. The Verus area is `named_keys`.

#![allow(unexpected_cfgs)]

use std::cmp::Ordering;

use super::scan::At;
#[cfg(verus_keep_ghost)]
use rtdb_value::lawful_keys::lawful_through;
#[cfg(verus_keep_ghost)]
use vstd::{
    laws_cmp::{group_laws_cmp, obeys_cmp, obeys_cmp_concrete_eq}, prelude::*,
    std_specs::cmp::{self as orders, OrdSpec, PartialEqSpec, PartialOrdSpec},
};

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn instant_order(a: At, b: At) -> Ordering {
    if a.0 < b.0 { Ordering::Less } else if a.0 > b.0 { Ordering::Greater } else { Ordering::Equal }
}

/// What an ordered map of instants needs. Two that compare equal are one.
pub proof fn instants_are_ordered()
    ensures obeys_cmp::<At>(), obeys_cmp_concrete_eq::<At>(),
{
    broadcast use group_laws_cmp;
    let number = |at: At| at.0;
    assert forall|x: At, y: At| #[trigger] x.eq_spec(&y) == number(x).eq_spec(&number(y)) by {}
    assert forall|x: At, y: At| #[trigger] x.partial_cmp_spec(&y) == number(x).partial_cmp_spec(&number(y)) by {}
    assert forall|x: At, y: At| #[trigger] x.cmp_spec(&y) == number(x).cmp_spec(&number(y)) by {}
    lawful_through::<At, u64>(number);
    assert forall|a: At, b: At| (#[trigger] a.cmp_spec(&b) == Ordering::Equal) <==> a == b by {}
}

impl orders::PartialEqSpecImpl for At {
    open spec fn obeys_eq_spec() -> bool { true }
    closed spec fn eq_spec(&self, other: &Self) -> bool { self.0 == other.0 }
}

impl orders::PartialOrdSpecImpl for At {
    open spec fn obeys_partial_cmp_spec() -> bool { true }
    closed spec fn partial_cmp_spec(&self, other: &Self) -> Option<Ordering> { Some(instant_order(*self, *other)) }
}

impl orders::OrdSpecImpl for At {
    open spec fn obeys_cmp_spec() -> bool { true }
    closed spec fn cmp_spec(&self, other: &Self) -> Ordering { instant_order(*self, *other) }
}

}

impl PartialEq for At {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (*self == *other)))]
    fn eq(&self, other: &Self) -> bool { self.0 == other.0 }
}

impl Eq for At {}

impl PartialOrd for At {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == Some(instant_order(*self, *other))))]
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> { Some(self.cmp(other)) }
}

impl Ord for At {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == instant_order(*self, *other)))]
    fn cmp(&self, other: &Self) -> Ordering {
        if self.0 < other.0 { Ordering::Less } else if other.0 < self.0 { Ordering::Greater } else { Ordering::Equal }
    }
}

#[cfg(test)]
mod tests {
    use super::At;

    #[test]
    fn instants_compare_as_their_numbers() {
        let numbers = [0, 1, u64::MAX / 2, u64::MAX];
        for left in numbers {
            for right in numbers {
                assert_eq!((At(left).cmp(&At(right)), At(left) == At(right)), (left.cmp(&right), left == right));
            }
        }
    }
}
