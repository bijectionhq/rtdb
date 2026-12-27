//! How a receipt names an operation and what a deadline edit settles.
//!
//! `verification/verus/w29_c03_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
/// The operations of one arm that a receipt can name.
pub open spec fn nameable(ordinal: usize) -> bool { ordinal <= u32::MAX }
}

/// The ordinal by which a receipt names an operation. `None` past the last one that it can name.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> nameable(ordinal),
    out matches Some(named) ==> named as int == ordinal as int,
))]
pub(super) fn operation_ordinal(ordinal: usize) -> Option<u32> {
    if ordinal <= u32::MAX as usize { Some(ordinal as u32) } else { None }
}

/// Whether an edit moves a deadline without naming the event that it moves.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> moved_event == Some(true)))]
pub(super) fn moves_unnamed(moved_event: Option<bool>) -> bool {
    match moved_event {
        Some(nil) => nil,
        None => false,
    }
}
