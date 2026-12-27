//! Rules by which the evidence of a late placement moves the end of a fence that the pin register keeps.
//!
//! `verification/verus/w29_c15_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
/// `expires` lies after the end that is known. A fence without one takes the first that is seen.
// lean-link: pin_charge = RTDB.Core.PinSettlement.Closed.holds
pub open spec fn ends_later(known: Option<i64>, expires: i64) -> bool {
    match known {
        Some(end) => end < expires,
        None => true,
    }
}

/// The earlier of two instants, of which either can be missing.
pub open spec fn earliest(one: Option<i64>, other: Option<i64>) -> Option<i64> {
    match (one, other) {
        (Some(one), Some(other)) => Some(if one <= other { one } else { other }),
        (Some(one), None) => Some(one),
        (None, other) => other,
    }
}
}

/// Whether a placement that ends at `expires` is evidence that the fence does not have yet. An equal or an earlier end is none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == ends_later(known, expires)))]
pub(super) fn outlasts(known: Option<i64>, expires: i64) -> bool {
    match known {
        Some(end) => end < expires,
        None => true,
    }
}

/// Whether a record moves the end of a fence. One that has lapsed stays so, whatever a late record says.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (holds && ends_later(known, expires))))]
pub(super) fn extends_fence(holds: bool, known: Option<i64>, expires: i64) -> bool {
    holds && outlasts(known, expires)
}

/// The instant before which a rejection has to be recorded: the end of the old fence or that of the arming, whichever is first.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == earliest(one, other)))]
pub(super) fn earliest_end(one: Option<i64>, other: Option<i64>) -> Option<i64> {
    match (one, other) {
        (Some(one), Some(other)) => if one <= other { Some(one) } else { Some(other) },
        (Some(one), None) => Some(one),
        (None, other) => other,
    }
}
