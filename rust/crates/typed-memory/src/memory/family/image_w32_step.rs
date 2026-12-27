//! Which births, routes and copies a reopened family image may hold, and what a journal writes of a member.
//!
//! `verification/verus/w32_c02_steps` mounts this file and `rust/crates/typed-memory` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// What was not compared does not differ.
pub(super) open spec fn agrees(compared: Option<bool>) -> bool { compared != Some(false) }

/// A copy that keeps the positions of its source has its root at the very position that it was taken at.
pub(super) open spec fn rooted(kept_root: Option<u64>, position: u64) -> bool {
    kept_root matches Some(root) ==> root == position
}

}

/// Whether the log of a child begins at a version that its source has. `excluded` says that the source's own birth skipped it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> root <= head && !excluded))]
pub(super) fn root_follows(root: u64, head: u64, excluded: bool) -> bool {
    root <= head && !excluded
}

/// Whether a child has the restores of its source. `restores` is `None` for a filtered child, which inherits none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (restores matches Some(same) ==> same && reported)))]
pub(super) fn inherits(restores: Option<bool>, reported: bool) -> bool {
    match restores {
        Some(same) => same && reported,
        None => true,
    }
}

/// Whether a member still has the entry at `at`. Below its floor the journal has a deletion.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> floor <= at))]
pub(super) fn is_journaled(at: u64, floor: u64) -> bool {
    at >= floor
}

/// Whether an entry has to be written. `same` compares it with the one written before at its position, if there was one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> same != Some(true)))]
pub(super) fn is_new(same: Option<bool>) -> bool {
    match same {
        Some(same) => !same,
        None => true,
    }
}

/// Whether the ledger and the directory agree on a parent. The edge of a live member is checked with its history.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (!active ==> same_parent)))]
pub(super) fn edge_holds(active: bool, same_parent: bool) -> bool {
    active || same_parent
}

/// Whether the child of a terminal route is the successor that the route promised: the whole database, at the last cut.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> forked && published && !filtered && at_cut))]
pub(super) fn successor_stands(forked: bool, published: bool, filtered: bool, at_cut: bool) -> bool {
    forked && published && !filtered && at_cut
}

/// Whether the child of a split is the one that the route named. One that is no longer live shows only its edge.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> published && at_cut && (live ==> same_source && same_filter),
))]
pub(super) fn target_stands(published: bool, at_cut: bool, live: bool, same_source: bool, same_filter: bool) -> bool {
    published && at_cut && (!live || same_source && same_filter)
}

/// Whether a copy is what its order says. A filtered copy, and no other, is `bare` of the restores of its source.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> same_edge && filtered == bare && rooted(kept_root, position),
))]
pub(super) fn copy_stands(same_edge: bool, filtered: bool, bare: bool, kept_root: Option<u64>, position: u64) -> bool {
    let at_root = match kept_root {
        Some(root) => root == position,
        None => true,
    };
    same_edge && filtered == bare && at_root
}

/// Whether the cut of a copy has one time in both histories. `own` is `None` once the copy no longer has that entry, and
/// `source` once its source retired.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> agrees(own) && agrees(source)))]
pub(super) fn copy_timed(own: Option<bool>, source: Option<bool>) -> bool {
    match (own, source) {
        (Some(false), _) | (_, Some(false)) => false,
        _ => true,
    }
}
