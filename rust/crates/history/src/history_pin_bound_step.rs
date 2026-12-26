//! Rules by which a pin register bounds its windows and finds the fence that ends first.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn least(held: Option<i64>, fence: i64) -> i64 {
    match held {
        Some(held) => if held <= fence { held } else { fence },
        None => fence,
    }
}
}

/// A window in the signed microseconds of an instant. One past that range is as long as the range.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out >= 0,
        out as int == if window <= i64::MAX as u128 { window as int } else { i64::MAX as int },
))]
pub(super) fn bounded_window(window: u128) -> i64 {
    if window <= i64::MAX as u128 { window as i64 } else { i64::MAX }
}

/// The earlier of the fence found so far and one more.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == least(held, fence), out <= fence,
        held matches Some(held) ==> out <= held,
))]
pub(super) fn earlier_fence(held: Option<i64>, fence: i64) -> i64 {
    match held {
        Some(held) if held <= fence => held,
        _ => fence,
    }
}
