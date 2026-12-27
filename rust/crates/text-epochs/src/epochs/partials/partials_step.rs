//! How an owner's signed counts move, and which sum of them is a count of the corpus.
//!
//! `verification/verus/w36_c09_steps` mounts this file and `rust/crates/text-epochs` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// Whether an owner's signed count can hold `value`.
pub open spec fn holds(value: int) -> bool { i64::MIN <= value <= i64::MAX }

/// Whether a partial folded up to `through` has seen nothing after `cut`.
pub open spec fn within(through: u64, cut: u64) -> bool { through <= cut }

/// The count of the corpus that a sum of every owner's share gives.
pub open spec fn corpus_count(sum: Option<i128>) -> Option<i128> {
    match sum {
        Some(count) => if count >= 0 { Some(count) } else { None },
        None => None,
    }
}

}

/// `value` as an owner's signed count, or none where that type does not hold it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> holds(value as int),
    out matches Some(held) ==> held as int == value as int,
))]
pub(super) fn narrowed(value: i128) -> Option<i64> {
    if i64::MIN as i128 <= value && value <= i64::MAX as i128 { Some(value as i64) } else { None }
}

/// `count` moved by `change`, or none where the change or the count after it is out of range.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> holds(change as int) && holds(count as int + change as int),
    out matches Some(after) ==> after as int == count as int + change as int,
))]
pub(super) fn moved(count: i64, change: i128) -> Option<i64> {
    match narrowed(change) {
        Some(by) => narrowed(count as i128 + by as i128),
        None => None,
    }
}

/// The sum of every owner's share as a count of the corpus. One owner's share may be negative, their sum may not.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == corpus_count(sum)))]
pub(super) fn whole_count(sum: Option<i128>) -> Option<i128> {
    match sum {
        Some(count) => if count >= 0 { Some(count) } else { None },
        None => None,
    }
}

/// Whether a partial folded up to `through` has seen nothing after `cut`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> within(through, cut)))]
pub(super) fn is_within(through: u64, cut: u64) -> bool {
    through <= cut
}
