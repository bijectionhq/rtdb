//! Which slot of a row a declared interest may keep, and the marker that a restored slot keeps.
//!
//! `verification/verus/w33_c07_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The marker under which a slot stands after a restore: its own, if an earlier restore had rekeyed it.
pub(super) open spec fn marked(own: Option<u64>, restore_at: u64) -> u64 {
    match own { Some(marker) => marker, None => restore_at }
}

}

/// What a role answers to an interest that asks to keep its slot.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Copy, Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Keeps {
    /// It takes a new slot.
    New,
    /// The interest keeps it already.
    Already,
    /// It is no name of a slot, or a deadline of the row holds it.
    Refused,
    Full,
}

/// What a role answers to an interest. `held` says whose slot it has, if it has one: `true` for that of an interest.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is New <==> valid_role && held is None && !full,
    out is Already <==> valid_role && held == Some(true),
    out is Full <==> valid_role && held is None && full,
))]
pub(super) fn keeps_interest(valid_role: bool, held: Option<bool>, full: bool) -> Keeps {
    if !valid_role { return Keeps::Refused; }
    match held {
        Some(true) => Keeps::Already,
        Some(false) => Keeps::Refused,
        None => if full { Keeps::Full } else { Keeps::New },
    }
}

/// Whether a row that has `held` slots takes no other.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> held < limit))]
pub(super) fn is_full(held: usize, limit: usize) -> bool {
    held >= limit
}

/// The marker that a slot keeps after the restore at `restore_at`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == marked(own, restore_at)))]
pub(super) fn kept_marker(own: Option<u64>, restore_at: u64) -> u64 {
    match own {
        Some(marker) => marker,
        None => restore_at,
    }
}
