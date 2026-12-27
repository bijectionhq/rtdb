//! Which declarations of SQL indexes a transaction has to activate.
//!
//! `verification/verus/w38_c03_steps` mounts this file and `rust/crates/tx` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// A declaration is active already only when a held one has the same definition.
pub open spec fn stands(same: Option<bool>) -> bool {
    same == Some(true)
}

}

/// Whether the held definition of a table is of the incarnation that the transaction writes. Of another one, no index stands.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !dropped && held == next))]
pub(super) fn is_current(dropped: bool, held: u64, next: u64) -> bool {
    !dropped && held == next
}

/// Whether an index has to be activated: it is kept in sections, and the held declaration of its name, if there is one,
/// is not the same.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> maintained && !stands(same)))]
pub(super) fn is_new(maintained: bool, same: Option<bool>) -> bool {
    match same {
        Some(same) => maintained && !same,
        None => maintained,
    }
}
