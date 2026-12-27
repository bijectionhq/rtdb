//! What a request hears of a database's attachment, by what the request was already bound to.
//!
//! `verification/verus/statement_choices` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a request does whose database has no attachment on this node now.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Absent {
    /// It is told that it is not admitted, as for a name that does not exist.
    NotAdmitted,
    /// It waits for the reopen of the attachment that it is bound to.
    Follows,
    /// It is told that its placement is gone.
    Lost,
}

/// `bound` is a request that is bound to an attachment. `same_name` says whether that attachment, while anything still holds
/// it, has the name that the request gives.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is NotAdmitted <==> !bound,
    out is Follows <==> bound && same_name == Some(true),
))]
pub(super) fn absent(bound: bool, same_name: Option<bool>) -> Absent {
    match (bound, same_name) {
        (false, _) => Absent::NotAdmitted,
        (true, Some(true)) => Absent::Follows,
        (true, _) => Absent::Lost,
    }
}

/// Whether a request takes the attachment that is there. One that is bound takes no other than its own, so an attachment that
/// replaced it is told as lost, and the session binds to the replacement before it asks again.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (own != Some(false))))]
pub(super) fn takes(own: Option<bool>) -> bool {
    match own {
        Some(own) => own,
        None => true,
    }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Refusal { NotAdmitted, Lost }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if !bound { Err(Refusal::NotAdmitted) } else {
        match candidate {
            Some((prior, true)) => Ok(prior),
            _ => Err(Refusal::Lost),
        }
    },
))]
pub(super) fn reopen_target<A>(bound: bool, candidate: Option<(A, bool)>) -> Result<A, Refusal> {
    let same = match &candidate { Some((_, same)) => Some(*same), None => None };
    match (absent(bound, same), candidate) {
        (Absent::NotAdmitted, _) => Err(Refusal::NotAdmitted),
        (Absent::Follows, Some((prior, _))) => Ok(prior),
        (Absent::Follows, None) | (Absent::Lost, _) => Err(Refusal::Lost),
    }
}

#[cfg(test)]
#[test]
fn only_a_bound_request_hears_that_its_placement_is_gone() {
    assert_eq!(absent(false, None), Absent::NotAdmitted);
    assert_eq!(absent(true, None), Absent::Lost);
    assert_eq!(absent(true, Some(false)), Absent::Lost);
    assert_eq!(absent(true, Some(true)), Absent::Follows);
    assert!(takes(None) && takes(Some(true)) && !takes(Some(false)));
}

#[cfg(test)]
#[test]
fn only_a_live_same_name_binding_can_follow_a_reopen() {
    assert!(matches!(reopen_target(false, Some((7, true))), Err(Refusal::NotAdmitted)));
    assert!(matches!(reopen_target::<u8>(true, None), Err(Refusal::Lost)));
    assert!(matches!(reopen_target(true, Some((7, false))), Err(Refusal::Lost)));
    assert!(matches!(reopen_target(true, Some((7, true))), Ok(7)));
}
