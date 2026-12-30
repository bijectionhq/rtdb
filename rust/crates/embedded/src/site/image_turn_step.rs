//! Admission to the shared and exclusive image turns of an in-memory site.
//!
//! `verification/verus/w32_c04_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether the images in memory go to one writer. `exclusive` and `shared` count the live holders of each mark.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> exclusive == 0 && shared == 0))]
pub(super) fn may_take(exclusive: usize, shared: usize) -> bool {
    exclusive == 0 && shared == 0
}

/// Whether one more reply shares the images in memory. Other replies never keep it out.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> exclusive == 0))]
pub(super) fn may_share(exclusive: usize) -> bool {
    exclusive == 0
}
