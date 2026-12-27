//! Whether two placements name one database.
//!
//! `verification/verus/w39_c10_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn one_database(one: u128, other: u128, cell: bool, domain: bool) -> bool {
    one == other && cell && domain
}

}

/// `cell` and `domain` say whether both placements name the same one. The pool takes no part, since a move changes it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> one_database(one, other, cell, domain)))]
pub(super) fn is_one_database(one: u128, other: u128, cell: bool, domain: bool) -> bool {
    one == other && cell && domain
}
