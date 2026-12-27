//! Which deletes of a row a materialized checkpoint keeps beside the versions that a reader finds.
//!
//! `verification/verus/w41_c09_steps` mounts this file and `rust/crates/typed-memory` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a checkpoint keeps a delete although no reader finds it: an erase of its units still can. The `first` delete of one
/// set of units stands for each later one, and a delete that rests on no unit is erased with none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (units == 0 || !first)))]
pub(super) fn is_delete_kept(units: usize, first: bool) -> bool {
    units != 0 && first
}
