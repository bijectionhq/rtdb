//! Whether a maintenance publication may take its place at the ordering point, by the bounds that moved while it was built.
//!
//! The Verus area `compaction_step` mounts this file. Its law and `RTDB.Read.MaintenanceStep` say what the reads keep.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Copy, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Bounds {
    Kept,
    /// It drops versions from a time a hold, a pin, a reader or the history floor still keeps.
    AboveHolds,
    /// It read its input files before a restore capped them, so its output would bring undone rows back.
    BeforeRestore,
}

#[cfg(verus_keep_ghost)]
verus! {

/// `horizon` is the first time the publication leaves readable, `kept` the first time anything may still read, `base` the
/// position it was planned at, and `restore` the position of the last restore. `rewrites`: it replaces files.
// lean-link: compaction_step = RTDB.Read.MaintenanceStep.admits
pub open spec fn bounds_hold(horizon: Option<i64>, kept: i64, rewrites: bool, base: u64, restore: Option<u64>) -> bool {
    (match horizon { Some(first) => first <= kept, None => true })
        && (!rewrites || match restore { Some(at) => at <= base, None => true })
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Kept <==> bounds_hold(horizon, kept, rewrites, base, restore),
        out is AboveHolds <==> (horizon is Some && horizon->Some_0 > kept),
))]
pub(crate) fn bounds(horizon: Option<i64>, kept: i64, rewrites: bool, base: u64, restore: Option<u64>) -> Bounds {
    if let Some(first) = horizon {
        if first > kept { return Bounds::AboveHolds; }
    }
    if let Some(at) = restore {
        if rewrites && base < at { return Bounds::BeforeRestore; }
    }
    Bounds::Kept
}
