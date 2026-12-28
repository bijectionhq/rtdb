//! Which new names an order may bind under a role.
//!
//! `verification/verus/w41_c02_steps` mounts this file and `rust/crates/trust` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn may_bind(cell: bool, under: Option<bool>) -> bool {
    cell || under == Some(true)
}

}

/// `cell` says that the role covers the whole cell. `under` says whether the name begins with the id of the one database that
/// the role covers, and is `None` where it covers no single database.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> may_bind(cell, under)))]
pub(super) fn binds(cell: bool, under: Option<bool>) -> bool {
    if cell {
        return true;
    }
    match under {
        Some(under) => under,
        None => false,
    }
}
