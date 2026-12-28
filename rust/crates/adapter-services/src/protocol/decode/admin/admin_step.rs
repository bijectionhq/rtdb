//! What the orders of a database require of the ids that they name.
//!
//! `verification/verus/w39_c06_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a fork makes another database. One onto its own parent would overwrite it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> parent != child))]
pub(super) fn makes_another(parent: u128, child: u128) -> bool {
    parent != child
}

/// A recognized scope alone does not admit a noncanonical encoding.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> canonical && valid_epoch))]
pub(super) fn suspension_token(canonical: bool, valid_epoch: bool) -> bool {
    canonical && valid_epoch
}
