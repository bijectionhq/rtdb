//! Where the served log of an ended node may end. `verification/verus/ended_node` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The last position of the log, if everything in it was replayed here and nothing is owed. `own`: this node's own seal
/// installed the head, so the replay went to right below its `base`. `owed`: the replay shows a claim without an end, and no
/// operator gave it up.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if own && !owed && base > 0 { Some((base - 1) as u64) } else { None }),
))]
pub fn covered_end(own: bool, base: u64, owed: bool) -> Option<u64> {
    if own && !owed && base > 0 { Some(base - 1) } else { None }
}
