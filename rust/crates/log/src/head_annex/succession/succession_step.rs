//! How many children a split may have, and which tag stands before each kind of succession.
//!
//! `verification/verus/w39_c09_steps` mounts this file and `rust/crates/log` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How the annex tells what follows an ended head.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Told {
    Nothing,
    Split,
    /// A declared loss without a successor.
    Lost,
    LostTo,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn tag(told: Told) -> u8 {
    match told { Told::Nothing => 0, Told::Split => 1, Told::Lost => 2, Told::LostTo => 3 }
}

/// Between two and `most` children, and no two of them one database.
pub(super) open spec fn splits(children: usize, distinct: usize, most: usize) -> bool {
    2 <= children && children <= most && distinct == children
}

}

/// Whether a head may end with a split into `children`, of which `distinct` differ.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> splits(children, distinct, most)))]
pub(super) fn may_split(children: usize, distinct: usize, most: usize) -> bool {
    children >= 2 && children <= most && distinct == children
}

/// The byte that counts a name or the children of a split. Both have at most 255.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures count <= 255 ==> out == count))]
pub(super) fn count_byte(count: usize) -> u8 {
    count as u8
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == tag(told)))]
pub(super) fn tag_of(told: Told) -> u8 {
    match told {
        Told::Nothing => 0,
        Told::Split => 1,
        Told::Lost => 2,
        Told::LostTo => 3,
    }
}

/// What a tag tells, or None for one that nothing writes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> found <= 3,
    out matches Some(told) ==> tag(told) == found,
))]
pub(super) fn told_by(found: u8) -> Option<Told> {
    match found {
        0 => Some(Told::Nothing),
        1 => Some(Told::Split),
        2 => Some(Told::Lost),
        3 => Some(Told::LostTo),
        _ => None,
    }
}
