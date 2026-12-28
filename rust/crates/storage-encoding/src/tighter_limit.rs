//! The tighter of two optional limits. An absent limit limits nothing.
//!
//! `verification/verus/tighter_limit` mounts this file.

#![allow(unexpected_cfgs)]

use std::cmp::Ordering;
#[cfg(verus_keep_ghost)]
use vstd::{prelude::*, std_specs::cmp::OrdSpec};

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn tighter<T: Ord>(left: Option<T>, right: Option<T>) -> Option<T> {
    match (left, right) {
        (Some(a), Some(b)) => Some(if a.cmp_spec(&b) == Ordering::Greater { b } else { a }),
        (Some(a), None) => Some(a),
        (None, right) => right,
    }
}

} // verus!

/// The lower of two limits, or the one that is present.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures T::obeys_cmp_spec() ==> out == tighter(left, right)))]
pub fn tighter_limit<T: Ord>(left: Option<T>, right: Option<T>) -> Option<T> {
    match (left, right) {
        (Some(a), Some(b)) => match a.cmp(&b) {
            Ordering::Greater => Some(b),
            Ordering::Less | Ordering::Equal => Some(a),
        },
        (Some(a), None) => Some(a),
        (None, right) => right,
    }
}

#[cfg(test)]
#[test]
fn an_absent_limit_never_hides_a_present_one() {
    assert_eq!(tighter_limit(Some(3), Some(5)), Some(3));
    assert_eq!(tighter_limit(Some(5), Some(3)), Some(3));
    assert_eq!(tighter_limit(Some(3), None), Some(3));
    assert_eq!(tighter_limit(None, Some(3)), Some(3));
    assert_eq!(tighter_limit::<i64>(None, None), None);
}
