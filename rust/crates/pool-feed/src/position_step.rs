//! The presence tag of a stored position.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn tagged(present: bool) -> u8 { if present { 1 } else { 0 } }

pub open spec fn told(tag: u8) -> Option<bool> {
    if tag == 0 { Some(false) } else if tag == 1 { Some(true) } else { None }
}
}

/// The byte that says whether a value follows it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == tagged(present)))]
pub(crate) fn presence_tag(present: bool) -> u8 {
    if present { 1 } else { 0 }
}

/// Whether a value follows the tag. `None` for a byte that no writer writes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == told(tag)))]
pub(crate) fn is_present(tag: u8) -> Option<bool> {
    if tag == 0 {
        Some(false)
    } else if tag == 1 {
        Some(true)
    } else {
        None
    }
}
