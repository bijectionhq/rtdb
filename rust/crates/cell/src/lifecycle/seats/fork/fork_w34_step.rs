//! What the head of a child says of the birth image that a discard order names.
//!
//! `verification/verus/w34_c03_steps` mounts this file, and its crate verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether an ended child ended over its birth image. `same_root` is `None` for an end that names no root.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (at_image && same_root != Some(false)),
))]
pub(super) fn ended_over_image(at_image: bool, same_root: Option<bool>) -> bool {
    match same_root {
        Some(same) => at_image && same,
        None => at_image,
    }
}
