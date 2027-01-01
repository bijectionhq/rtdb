//! Submission identity and change page continuity for one database.
//!
//! `verification/verus/w37_c09_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn names_log(named: Seq<u8>, own: Seq<u8>) -> bool {
    named == own
}

}

/// Whether a request names the log `own`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> names_log(named@, own@)))]
pub(super) fn same_log(named: &[u8], own: &[u8]) -> bool {
    if named.len() != own.len() {
        return false;
    }
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= named@.len(),
            named@.len() == own@.len(),
            forall|j: int| 0 <= j < at ==> #[trigger] named@[j] == own@[j],
        decreases named@.len() - at,
    ))]
    while at < named.len() {
        if named[at] != own[at] {
            return false;
        }
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(named@ =~= own@); }
    true
}

/// An empty selection may span a nonempty interval of history.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if same_database && after == requested && after < end { Some(after) } else { None },
))]
pub(super) fn page_start(same_database: bool, requested: u64, after: u64, end: u64) -> Option<u64> {
    if !same_database || requested != after || end <= after { return None; }
    Some(after)
}

/// Selected commits may skip versions, but must advance within the page.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if previous < at && at <= end && events > 0 { Some(at) } else { None },
))]
pub(super) fn commit_cursor(previous: u64, at: u64, end: u64, events: usize) -> Option<u64> {
    if at <= previous || at > end || events == 0 { return None; }
    Some(at)
}

/// The upper bound of the time around a head: the latest of what was witnessed before it, its cut, and what was witnessed after.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out >= before && out >= cut && out >= after,
    out == before || out == cut || out == after,
))]
pub(super) fn latest_of(before: i64, cut: i64, after: i64) -> i64 {
    let later = if cut > before { cut } else { before };
    if after > later { after } else { later }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (rows > 1),
))]
pub(super) fn can_shrink(rows: u32) -> bool {
    rows > 1
}
