//! Which sends a call has left, and what an unanswered one leaves in doubt.
//!
//! `verification/verus/w37_c04_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The first pause is the shortest, each later one is twice the one before it, and the last send has none.
pub(super) open spec fn doubled(sent: u32, sends: u32) -> Option<int> {
    if sent >= sends { None } else if sent == 0 { Some(0) } else { Some(sent - 1) }
}

/// A send without an answer can still be applied, whatever the later ones say.
pub(super) open spec fn doubt(open: bool, unanswered: bool) -> bool { open || unanswered }

/// Only a decision of the key itself speaks for a send whose answer was lost.
pub(super) open spec fn unsettled(open: bool, settles: bool) -> bool { open && !settles }

}

/// How often the first pause is doubled after `sent` sends out of `sends`. `None` if no send is left.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> doubled(sent, sends) is Some,
    out matches Some(times) ==> doubled(sent, sends) == Some(times as int),
))]
pub(super) fn doublings(sent: u32, sends: u32) -> Option<u32> {
    if sent >= sends {
        None
    } else if sent == 0 {
        Some(0)
    } else {
        Some(sent - 1)
    }
}

/// Whether the same call is worth another send: the cut is not merely `ahead` of the copy, and the refusal names another
/// place, a remedy that changes nothing, or a time.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !ahead && (elsewhere || remedied || passing)))]
pub(super) fn repeats(ahead: bool, elsewhere: bool, remedied: bool, passing: bool) -> bool {
    !ahead && (elsewhere || remedied || passing)
}

/// Whether some send can still be applied after one more answer, which was none if `unanswered`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> doubt(open, unanswered)))]
pub(super) fn stays_open(open: bool, unanswered: bool) -> bool {
    open || unanswered
}

/// Whether a decision leaves the submission in doubt.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> unsettled(open, settles)))]
pub(super) fn leaves_unsettled(open: bool, settles: bool) -> bool {
    open && !settles
}

/// Whether a caller that waits at most `budget` nanoseconds waits out a pause. One without a budget waits out each.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (budget is None || pause <= budget->Some_0),
))]
pub(super) fn affords(pause: u128, budget: Option<u128>) -> bool {
    match budget {
        Some(most) => pause <= most,
        None => true,
    }
}
