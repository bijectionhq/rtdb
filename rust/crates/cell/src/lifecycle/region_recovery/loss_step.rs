//! Evidence needed to keep a loss certificate across an independent witness read.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: loss_view
pub(super) enum Recheck {
    Changed,
    Regressed,
    Stable,
}

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: loss_view = RTDB.System.RegionLoss.recheck
pub(super) open spec fn recheck_spec(head: bool, manifest: bool, writer: bool, cell: bool, before: i64, now: i64) -> Recheck {
    if head && manifest && writer {
        if cell && before <= now { Recheck::Stable } else { Recheck::Regressed }
    } else { Recheck::Changed }
}
}

/// Movement of the cut takes precedence over a regression in the observation.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == recheck_spec(head, manifest, writer, cell, before, now),
        out is Stable <==> head && manifest && writer && cell && before <= now,
        out is Changed <==> !head || !manifest || !writer,
))]
pub(super) fn recheck(head: bool, manifest: bool, writer: bool, cell: bool, before: i64, now: i64) -> Recheck {
    if !head || !manifest || !writer { return Recheck::Changed; }
    if !cell || now < before { return Recheck::Regressed; }
    Recheck::Stable
}
