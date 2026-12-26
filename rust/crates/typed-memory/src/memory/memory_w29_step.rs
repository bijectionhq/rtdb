//! When a sealed member needs a retained read, which versions a child leaves out, what it inherits, where a feed cursor stands beside a restore, and which touch a
//! registration gap reports.
//!
//! `verification/verus/w29_c16_steps` mounts this file and `rust/crates/typed-memory` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A sealed member is read through its hold once it has one, or once its head is past the seal.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (retained || sealed < head)))]
pub(super) fn needs_retained_read(retained: bool, sealed: u64, head: u64) -> bool {
    retained || head > sealed
}

/// The versions of the parent above the cut and up to its root are never frames of the child.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (cut < version && version <= root)))]
pub(super) fn between_lines(cut: u64, root: u64, version: u64) -> bool {
    cut < version && version <= root
}

/// The cut itself is a position of the child where its floor still stands there.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if floor == cut && cut <= head { Some(cut) } else { None::<u64> }),
))]
pub(super) fn inherited_position(cut: u64, floor: u64, head: u64) -> Option<u64> {
    if floor == cut && floor <= head { Some(floor) } else { None }
}

/// A child of a filter lacks rows that the parent's restores tell of, so it reports none of them.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == !(branches && filtered)))]
pub(super) fn inherits_restores(branches: bool, filtered: bool) -> bool {
    !branches || !filtered
}

/// Only a reader at the start of the log, before any commit, holds no row.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (after == 0 && !mid_commit)))]
pub(super) fn starts_empty(after: u64, mid_commit: bool) -> bool {
    after == 0 && !mid_commit
}

/// A cursor inside the commit at the cap first reads the rest of that commit, which the restore kept.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (cap == after && mid_commit)))]
pub(super) fn finishes_cap(cap: u64, after: u64, mid_commit: bool) -> bool {
    cap == after && mid_commit
}

/// What a certified registration gap `(basis, cursor]` answers of the first touch of its witness.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Copy, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum GapTouch {
    /// The witness was touched at or before its basis, so the gap says nothing of it.
    Stale,
    /// The first touch is in the gap.
    At(u64),
    /// The gap touched nothing. A later touch is for the live page.
    Untouched,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is Stale) == (touch matches Some(at) && at <= basis),
        out matches GapTouch::At(at) ==> touch == Some(at) && basis < at && at <= cursor,
        (out is Untouched) == (touch matches Some(at) ==> basis < at && cursor < at),
))]
pub(super) fn gap_touch(touch: Option<u64>, basis: u64, cursor: u64) -> GapTouch {
    match touch {
        None => GapTouch::Untouched,
        Some(at) => {
            if at <= basis {
                GapTouch::Stale
            } else if at <= cursor {
                GapTouch::At(at)
            } else {
                GapTouch::Untouched
            }
        }
    }
}
