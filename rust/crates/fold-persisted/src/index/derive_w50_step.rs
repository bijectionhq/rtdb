//! Distinguish a missing history slot from one already consumed.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn ownership<T>(slot: Option<Option<T>>) -> (bool, Option<T>) {
    match slot {
        None => (false, None),
        Some(original) => (true, original),
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == ownership(slot),
        out.0 == slot.is_some(),
        out.1.is_some() ==> out.0,
))]
pub(super) fn claim_input<T>(slot: Option<Option<T>>) -> (bool, Option<T>) {
    match slot {
        Some(original) => (true, original),
        None => (false, None),
    }
}
