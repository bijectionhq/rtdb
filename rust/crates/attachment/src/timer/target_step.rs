//! Whether a due target names the home owner.
//!
//! `verification/verus/coord_engine_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Pure mirror of `DueTarget` for verified routing decisions.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum TargetKind {
    Unsharded,
    Shard(u32),
}

/// Whether a due target names an unsharded home owner.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> target is Unsharded,
))]
pub fn target_is_unsharded(target: TargetKind) -> bool {
    matches!(target, TargetKind::Unsharded)
}
