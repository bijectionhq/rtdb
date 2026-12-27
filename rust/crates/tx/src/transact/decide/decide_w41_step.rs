//! When a declaration has changed since the cut of a claim.
//!
//! `verification/verus/w41_c10_steps` mounts this file and `rust/crates/tx` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use std::cmp::Ordering;

/// Each clock defaults independently to the retained cut.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        specified is None ==> out == at_cut,
        specified matches Some(time) ==> out == time,
))]
pub(super) fn claim_clock<T>(specified: Option<T>, at_cut: T) -> T {
    match specified { Some(time) => time, None => at_cut }
}

/// The lower endpoint belongs to the range and the upper endpoint does not.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (lower != Some(Ordering::Less) && (upper is None || upper == Some(Ordering::Less))),
))]
pub(super) fn in_claim_range(lower: Option<Ordering>, upper: Option<Ordering>) -> bool {
    !matches!(lower, Some(Ordering::Less)) && matches!(upper, None | Some(Ordering::Less))
}

/// Whether a declaration changed after the cut that a claim was judged at. `covered` says whether the cut covers the newest change
/// of it, and is `None` where the head knows of none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> covered == Some(false)))]
pub(super) fn is_changed(covered: Option<bool>) -> bool {
    match covered {
        Some(stands) => !stands,
        None => false,
    }
}
