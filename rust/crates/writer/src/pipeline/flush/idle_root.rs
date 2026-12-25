//! Whether a writer with nothing to flush cuts another root.
//!
//! `verification/verus/idle_root` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the writer knows of its newest root while no row waits.
#[derive(Clone, Copy)]
pub(super) struct NewestRoot {
    /// No table was flushed past the root's frontier.
    pub complete: bool,
    /// The root is not in the root history yet, so no fork or job may read it.
    pub withheld: bool,
    /// The root names the catalog at the head.
    pub current: bool,
    /// A rolled segment stays only because the root ends before it does.
    pub leaves_tail: bool,
    /// A stored turn has lapsed.
    pub lapsed_turn: bool,
    /// The head could not name the root's checkpoint, or the root's object was found damaged.
    pub unusable: bool,
}

/// What an idle writer does about its newest root.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum IdleRoot {
    /// A table was flushed past the root, so a root of the catalog alone does not follow it.
    Behind,
    Stands,
    Replace,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn sound(root: NewestRoot) -> bool {
    root.current && !root.withheld && !root.leaves_tail && !root.lapsed_turn && !root.unusable
}

} // verus!

/// Whether a root of the catalog alone may be cut: the writer has settled, cuts no root, and nothing waits to be flushed.
/// Rows and batch times that wait need a flush, which cuts its own root.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (settled && !cutting && !rows_wait && !times_wait),
))]
pub(super) fn may_cut_catalog(settled: bool, cutting: bool, rows_wait: bool, times_wait: bool) -> bool {
    settled && !cutting && !rows_wait && !times_wait
}

/// Whether a writer without a root of its own cuts the first. Nothing forks from a birth root, which names no position in
/// this log, nor from the root of a fork child, which names its parent's pages. An empty database has nothing to root yet.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (fork_child || withheld || floor <= head),
))]
pub(super) fn first_root_due(fork_child: bool, withheld: bool, head: u64, floor: u64) -> bool {
    fork_child || withheld || head >= floor
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Behind == !root.complete,
        out is Stands == (root.complete && sound(root)),
))]
pub(super) fn idle_root(root: NewestRoot) -> IdleRoot {
    if !root.complete { return IdleRoot::Behind; }
    if root.withheld || !root.current || root.leaves_tail || root.lapsed_turn || root.unusable {
        IdleRoot::Replace
    } else {
        IdleRoot::Stands
    }
}

/// Whether a root through the head frees a rolled segment that the newest root, which ends at `through`, does not.
/// `rolled` says that a rolled segment is left, `end` is where the last of them ends, and `limit` bounds what may drop.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (rolled && through < end && end <= limit && end <= head),
))]
pub(super) fn leaves_tail(rolled: bool, end: u64, through: u64, limit: u64, head: u64) -> bool {
    rolled && end > through && end <= limit && head >= end
}
