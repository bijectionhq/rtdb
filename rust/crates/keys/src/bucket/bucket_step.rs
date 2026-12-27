//! What a drifted key service still guarantees.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether the service says that its replica is in step. `ceiling` is what its media guarantee while they show no drift.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (ceiling && !drifted)))]
pub(super) fn is_in_step(drifted: bool, ceiling: bool) -> bool {
    ceiling && !drifted
}
