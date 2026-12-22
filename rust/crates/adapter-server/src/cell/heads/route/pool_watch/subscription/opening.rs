//! What a subscription owes for the history between its starting cut and the feed position it opened at.
//!
//! A subscription without a sampled feed position starts at the feed's tail, so the feed never reports a commit at or
//! below that tail. The subscription asks for the database's committed end in a round sent after the sample: every commit
//! is then at or below that end, or becomes a feed entry after the sample. This decides what the round adds.
//!
//! `verification/verus/watch_opening` mounts this file; the link area `watch_opening` proves `unreported` equal to
//! Lean `RTDB.Read.WatchOpening.unreported`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The position to report before any feed entry, or none when the subscriber already holds the committed end.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if held < committed { Some(committed) } else { None },
))]
pub(crate) fn unreported(held: u64, committed: u64) -> Option<u64> {
    if held < committed { Some(committed) } else { None }
}

#[test]
fn a_starting_cut_below_the_committed_end_owes_that_end() {
    assert_eq!(unreported(3, 9), Some(9));
    assert_eq!(unreported(9, 9), None);
    assert_eq!(unreported(10, 9), None);
}
