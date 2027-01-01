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

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> stages@.len() == 0,
    out matches Some(stage) ==> stages@.len() > 0 && *stage == stages@[0],
))]
pub(super) fn first_stage<T>(stages: &[T]) -> Option<&T> {
    stages.first()
}
