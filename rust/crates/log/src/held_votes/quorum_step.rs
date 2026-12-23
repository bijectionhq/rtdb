//! Which end a round of votes shows, and which of two kept sets stays.
//!
//! `verification/verus/kept_votes` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// How many of the first `to` members accepted `end`.
pub open spec fn holders(accepted: Seq<u64>, end: u64, to: nat) -> nat
    decreases to,
{
    if to == 0 {
        0
    } else {
        holders(accepted, end, (to - 1) as nat) + if accepted[to - 1] >= end { 1nat } else { 0nat }
    }
}

pub open spec fn held(accepted: Seq<u64>, end: u64, quorum: usize) -> bool {
    holders(accepted, end, accepted.len()) >= quorum
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == holders(accepted@, end, accepted@.len())))]
fn count(accepted: &[u64], end: u64) -> usize {
    let mut members = 0;
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= accepted@.len(), members <= at, members == holders(accepted@, end, at as nat),
        decreases accepted@.len() - at,
    ))]
    while at < accepted.len() {
        if accepted[at] >= end { members += 1; }
        at += 1;
    }
    members
}

/// The highest position that `quorum` members accepted, where `accepted` has the last position of each open one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        Some(end) => quorum > 0 && accepted@.contains(end) && held(accepted@, end, quorum)
            && forall|i: int| 0 <= i < accepted@.len() && held(accepted@, #[trigger] accepted@[i], quorum) ==> accepted@[i] <= end,
        None => quorum == 0
            || forall|i: int| 0 <= i < accepted@.len() ==> !held(accepted@, #[trigger] accepted@[i], quorum),
    },
))]
pub(super) fn quorum_end(accepted: &[u64], quorum: usize) -> Option<u64> {
    if quorum == 0 { return None; }
    let mut highest: Option<u64> = None;
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            quorum > 0,
            at <= accepted@.len(),
            match highest {
                Some(end) => accepted@.contains(end) && held(accepted@, end, quorum)
                    && forall|i: int| 0 <= i < at && held(accepted@, #[trigger] accepted@[i], quorum) ==> accepted@[i] <= end,
                None => forall|i: int| 0 <= i < at ==> !held(accepted@, #[trigger] accepted@[i], quorum),
            },
        decreases accepted@.len() - at,
    ))]
    while at < accepted.len() {
        let end = accepted[at];
        if count(accepted, end) >= quorum && reaches_past(highest, end) { highest = Some(end); }
        at += 1;
    }
    highest
}

/// Whether a set that ends at `next` adds to the kept one, which also holds every batch before its end.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (kept matches Some(kept) ==> kept < next)))]
pub(super) fn reaches_past(kept: Option<u64>, next: u64) -> bool {
    match kept {
        Some(kept) => kept < next,
        None => true,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::quorum_end;

    #[test]
    fn the_end_is_the_highest_one_that_a_quorum_reached() {
        assert_eq!(quorum_end(&[9, 5, 7], 2), Some(7));
        assert_eq!(quorum_end(&[5, 5, 9], 2), Some(5));
        assert_eq!(quorum_end(&[9, 5, 7], 1), Some(9));
        assert_eq!(quorum_end(&[9, 7], 3), None, "too few members are open");
        assert_eq!(quorum_end(&[9, 7], 0), None);
    }
}
