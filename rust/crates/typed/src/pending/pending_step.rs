//! Which pending deadlines a scope admits.
//!
//! `verification/verus/w25_c02_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn owned(owner: Option<u32>, home: u32) -> bool {
    match owner { Some(owner) => owner == home, None => true }
}

pub open spec fn slot(addressed: bool, for_reaction: bool, unrestricted: bool) -> Option<bool> {
    if addressed { Some(for_reaction && unrestricted) } else { None }
}

}

/// Whether a scope takes the rows of Home. One that names no owner takes those of every owner.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> owned(owner, home)))]
pub(crate) fn admits_owner(owner: Option<u32>, home: u32) -> bool {
    match owner {
        Some(owner) => owner == home,
        None => true,
    }
}

/// Whether a scope takes a coordinate. `within` is `None` where the scope names no range.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> within != Some(false)))]
pub(crate) fn admits_place(within: Option<bool>) -> bool {
    match within {
        Some(within) => within,
        None => true,
    }
}

/// Whether a reader sees the slot of a reaction. `None` says that the row is no address of a reaction.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == slot(addressed, for_reaction, unrestricted)))]
pub(crate) fn reaction_slot(addressed: bool, for_reaction: bool, unrestricted: bool) -> Option<bool> {
    if addressed { Some(for_reaction && unrestricted) } else { None }
}
