//! Whether a head can define a staged index at all.
//!
//! `verification/verus/w13_c08_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (catalog || live),
))]
pub(super) fn registry_needed(catalog: bool, live: bool) -> bool {
    catalog || live
}
