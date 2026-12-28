//! Which log segments a writer may let go, and which it holds back.
//!
//! `verification/verus/drop_scope` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the drops of a pass rest on.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Rest {
    /// The newest root, which the register calls published.
    Root,
    /// The seal of the park that this writer woke from, before it published a root of its own.
    Seal,
    /// Nothing, so no segment goes.
    Nothing,
}

/// Where one of the writer's older segments ends and the next one begins. `protected` says that the register keeps a root
/// at `end`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Boundary {
    pub end: u64,
    pub protected: bool,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The log may begin after `boundary`: its records may go, and a recovery finds the root there that says what the first
/// kept record may use.
pub(super) open spec fn may_begin_after(boundary: Boundary, drop_end: u64) -> bool {
    boundary.protected && boundary.end <= drop_end
}

/// A reader opens the newest root and reads the log from there, and so does a recovery. A suspension reads every record
/// before it goes. So the records through `end` may go where the root holds them and the suspension has read them.
pub open spec fn needed_by_no_one(end: u64, covered: u64, read: u64) -> bool {
    end <= covered && end <= read
}

} // verus!

/// The last position whose records may go: `covered` is the end of the root's checkpoint, and `read` the end of what a
/// suspension has read.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        needed_by_no_one(out, covered, read),
        forall|end: u64| end <= out <==> #[trigger] needed_by_no_one(end, covered, read),
))]
pub(super) fn drop_end(covered: u64, read: u64) -> u64 {
    if covered < read { covered } else { read }
}

/// The end of the last segment that the writer gives up, whose `boundaries` go up.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        Some(end) => exists|i: int| {
            &&& 0 <= i < boundaries@.len()
            &&& (#[trigger] boundaries@[i]).end == end
            &&& may_begin_after(boundaries@[i], drop_end)
            &&& forall|j: int| i < j < boundaries@.len() ==> !may_begin_after(#[trigger] boundaries@[j], drop_end)
        },
        None => forall|j: int| 0 <= j < boundaries@.len() ==> !may_begin_after(#[trigger] boundaries@[j], drop_end),
    },
))]
pub(super) fn drop_through(boundaries: &[Boundary], drop_end: u64) -> Option<u64> {
    let mut at = boundaries.len();
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= boundaries@.len(),
            forall|j: int| at <= j < boundaries@.len() ==> !may_begin_after(#[trigger] boundaries@[j], drop_end),
        decreases at,
    ))]
    while at > 0 {
        at -= 1;
        let boundary = boundaries[at];
        if boundary.protected && boundary.end <= drop_end { return Some(boundary.end); }
    }
    None
}

/// `published` says of the writer's newest covered root whether the register calls it published, and `sealed` of the park's
/// checkpoint whether the register selects it. Each is absent where there is none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Root <==> published == Some(true),
        out is Seal <==> published is None && sealed == Some(true),
))]
pub(super) fn rests_on(published: Option<bool>, sealed: Option<bool>) -> Rest {
    match (published, sealed) {
        (Some(true), _) => Rest::Root,
        (None, Some(true)) => Rest::Seal,
        _ => Rest::Nothing,
    }
}

/// Whether a pass has anything to do: the log can be given up through `end`, above what the row says, or an earlier pass left
/// something (`owed`).
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (owed || (end matches Some(end) && end > given_up))))]
pub(super) fn owes_retirement(owed: bool, end: Option<u64>, given_up: u64) -> bool {
    owed || match end { Some(end) => end > given_up, None => false }
}

/// Resume an owed pass even without a new boundary, never below the durable row.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> (owed || (boundary matches Some(end) && end > recorded)),
    out matches Some(through) ==> recorded <= through &&
        (boundary matches Some(end) ==> end <= through) &&
        (through == recorded || boundary == Some(through)),
))]
pub(super) fn retirement_step(owed: bool, boundary: Option<u64>, recorded: u64) -> Option<u64> {
    if !owes_retirement(owed, boundary, recorded) { return None; }
    match boundary {
        Some(end) if end > recorded => Some(end),
        _ => Some(recorded),
    }
}

/// A park already archived exactly the segment named by its seal.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (parked != Some(ended))))]
pub(super) fn archive_step(parked: Option<u128>, ended: u128) -> bool {
    match parked {
        Some(id) => id != ended,
        None => true,
    }
}

#[cfg(test)]
mod tests {
    use super::{Boundary, Rest, drop_through, owes_retirement, rests_on};

    #[test]
    fn a_limit_below_the_protected_boundary_does_not_move_the_floor_to_an_unprotected_one() {
        let tail = [Boundary { end: 10, protected: false }, Boundary { end: 20, protected: true }];
        assert_eq!(drop_through(&tail, 20), Some(20));
        assert_eq!(drop_through(&tail, 19), None);
        let tail = [Boundary { end: 10, protected: true }, Boundary { end: 20, protected: true }, Boundary { end: 30, protected: false }];
        assert_eq!(drop_through(&tail, 30), Some(20));
        assert_eq!(drop_through(&tail, 15), Some(10));
    }

    #[test]
    fn a_pass_runs_for_a_new_end_or_for_what_an_earlier_one_left() {
        assert!(!owes_retirement(false, None, 7));
        assert!(!owes_retirement(false, Some(7), 7));
        assert!(owes_retirement(false, Some(8), 7));
        assert!(owes_retirement(true, None, 7));
    }

    #[test]
    fn a_published_root_that_the_register_lost_is_not_replaced_by_the_seal_before_it() {
        assert_eq!(rests_on(Some(true), None), Rest::Root);
        assert_eq!(rests_on(None, Some(true)), Rest::Seal);
        assert_eq!(rests_on(Some(false), Some(true)), Rest::Nothing);
        assert_eq!(rests_on(None, None), Rest::Nothing);
    }
}
