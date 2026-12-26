//! Whether a fence stands behind the root of a restored history.
//!
//! `verification/verus/w28_c16_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether the checkpoint was masked exactly through the position that the root states. A later mask is another root.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> held == stated))]
pub(crate) fn masked_through(held: u64, stated: u64) -> bool {
    held == stated
}

/// Whether the basis of a root names the fence. `names` is `None` for a basis that cannot be read, and that one names nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> names == Some(true)))]
pub(crate) fn basis_names(names: Option<bool>) -> bool {
    match names {
        Some(same) => same,
        None => false,
    }
}
