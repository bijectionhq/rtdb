//! What an arm does with an item that its subject already holds.
//!
//! An act that runs may have read before the arm, so an arm that meets a claim has to leave a mark, which the end of the fire
//! reads. `verification/verus/due_meeting` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether an item answers an arm of its kind that has another key. `by_name`: the kind names each obligation by its id, and both
/// have the same one. `plain`: the arm's id has no token. `same_deadline`: both were armed for one time. `for_now`: the arm is for
/// now, and one act of the kind does all that is owed. `retimed`: the item stands under an id that a fire gave it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        by_name || (plain && same_deadline) ==> out,
        out && !by_name ==> plain && (same_deadline || (for_now && retimed)),
        plain && for_now && retimed ==> out,
))]
pub(crate) fn answers(by_name: bool, plain: bool, same_deadline: bool, for_now: bool, retimed: bool) -> bool {
    by_name || (plain && same_deadline) || (plain && for_now && retimed)
}

/// What the arm writes.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Meeting {
    /// The item moves to the time of the arm.
    Forward,
    /// The item gets a new generation at the time it stands at, so that the earlier arm cannot clear it.
    Renewed,
    /// The index is written once more: a mark on the claim, a later expiry, or only another write for a clear to find.
    Written,
    /// The item stands as the arm wants it.
    Kept,
}

/// `forward`: the arm moves the item. `renews`: each arm of the kind is a generation of its own. `claimed`: a node holds the
/// item. `marks`: its claim has no mark yet. `extends`: the arm brings a later expiry. `always`: a clear of this kind compares
/// the write that it listed.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        claimed ==> !(out is Forward) && !(out is Renewed),
        claimed && (marks || extends) ==> out is Written,
        always ==> !(out is Kept),
        !claimed && forward ==> out is Forward,
        !claimed && !forward && renews ==> out is Renewed,
        out is Kept ==> !always && !(claimed && (marks || extends)) && !(renews && !claimed),
))]
pub(crate) fn meeting(forward: bool, renews: bool, claimed: bool, marks: bool, extends: bool, always: bool) -> Meeting {
    if claimed {
        return if marks || extends || always { Meeting::Written } else { Meeting::Kept };
    }
    if forward {
        Meeting::Forward
    } else if renews {
        Meeting::Renewed
    } else if always {
        Meeting::Written
    } else {
        Meeting::Kept
    }
}

#[test]
fn an_arm_moves_nothing_that_is_claimed_and_marks_it_once() {
    assert_eq!(meeting(true, true, true, true, false, false), Meeting::Written);
    assert_eq!(meeting(true, true, true, false, false, false), Meeting::Kept);
    assert_eq!(meeting(true, true, false, false, false, false), Meeting::Forward);
    assert_eq!(meeting(false, true, false, false, true, false), Meeting::Renewed);
    assert_eq!(meeting(false, false, false, false, false, true), Meeting::Written);
    assert!(answers(true, false, false, false, false) && answers(false, true, false, true, true));
    assert!(!answers(false, false, true, true, true) && !answers(false, true, false, true, false));
}
