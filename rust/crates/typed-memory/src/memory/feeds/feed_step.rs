//! Admission boundaries of a whole-commit read under one immutable opening.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Only the resumed commit loses the events named by the cursor.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (if commit == after { ordinal } else { 0 }),
))]
// lean-link: feed_delivery = RTDB.Read.FeedPage.Assembly.resumeSkip
pub(crate) fn resume_skip(commit: u64, after: u64, ordinal: usize) -> usize {
    if after != commit { 0 } else { ordinal }
}

/// A quiet interval is valid. An empty set of registrations cannot attest to it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (after <= through && through <= head && count > 0),
))]
// lean-link: feed_delivery = RTDB.Read.FeedPage.Assembly.openWindow
pub(crate) fn open_window(after: u64, through: u64, head: u64, count: usize) -> bool {
    count != 0 && after <= through && through <= head
}

/// The marker can lie past the requested ceiling. It must still be in the opening.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (cap <= after && after < marker && marker <= head),
))]
// lean-link: feed_delivery = RTDB.Read.FeedPage.Assembly.restoreHere
pub(crate) fn restore_here(cap: u64, after: u64, marker: u64, head: u64) -> bool {
    after >= cap && marker > after && head >= marker
}

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: feed_delivery = RTDB.Read.FeedPage.Assembly.witnessEnd
pub open spec fn witness_bound(after: u64, invalidated: u64, upper: u64) -> u64 {
    let stop = if invalidated < upper { invalidated } else { upper };
    if stop < after { after } else { stop }
}

// lean-link: feed_delivery = RTDB.Read.FeedPage.Assembly.rangeUnion
pub open spec fn range_union(prior: u64, offered: u64, same_end: bool) -> Option<u64> {
    if same_end { Some(if prior < offered { offered } else { prior }) } else { None }
}
}

/// The caller has already matched the registration and start key.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == range_union(prior, offered, same_end),
))]
pub(crate) fn extend_range(prior: u64, offered: u64, same_end: bool) -> Option<u64> {
    if !same_end { return None; }
    if offered <= prior { Some(prior) } else { Some(offered) }
}

/// A drained witness can predate the opening cursor. It cannot rewind that cursor.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == witness_bound(after, invalidated, upper),
    after <= out,
    after <= upper ==> out <= upper,
))]
pub(crate) fn witness_end(after: u64, invalidated: u64, upper: u64) -> u64 {
    if invalidated <= after || upper <= after { return after; }
    if upper < invalidated { upper } else { invalidated }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn quiet_windows_restore_boundaries_and_drained_witnesses() {
    assert!(open_window(4, 4, 4, 1));
    assert!(!open_window(4, 4, 4, 0));
    assert!(!open_window(5, 4, 6, 1));
    assert!(!open_window(3, 5, 4, 1));
    assert!(restore_here(4, 4, 8, 8));
    assert!(!restore_here(4, 3, 8, 8));
    assert!(!restore_here(4, 8, 8, 8));
    assert!(!restore_here(4, 7, 8, 7));
    assert_eq!(witness_end(4, 3, 8), 4);
    assert_eq!(witness_end(4, 6, 8), 6);
    assert_eq!(witness_end(4, u64::MAX, 8), 8);
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn a_resumed_ordinal_never_skips_the_next_commit() {
    assert_eq!(resume_skip(5, 5, 3), 3);
    assert_eq!(resume_skip(6, 5, 3), 0);
}
