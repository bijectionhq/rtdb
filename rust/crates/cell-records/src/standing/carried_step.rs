//! What the next standing of a database keeps of the one before it.
//!
//! [`super::lawful_step`] judges where a database goes. This judges what the head says of the suspension, of a refused move and
//! of a quarantine on the way there: [`super::Standing::step`] asks [`carries`] before it answers. The Verus area
//! `standing_carried` proves it.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::lawful_step::{Act, Place};

/// Two standings, one written over the other, compared in what they carry. What one of them does not have counts as the same.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Carried {
    /// Both name the order of the same suspension.
    pub same_order: bool,
    /// Both name the same fence, with the seal that is kept of it.
    pub same_fence: bool,
    /// Control ordered the suspension that the later one names, for a fence rebuild that goes on from it.
    pub rebuild: bool,
    pub relied_before: bool,
    pub relied_after: bool,
    /// Both name the same refused move, or neither names one.
    pub same_move: bool,
    /// Both quarantines rest on the same evidence.
    pub same_evidence: bool,
    pub verified_before: Option<u64>,
    pub verified_after: Option<u64>,
}

/// Whether the standing at `to` keeps what `act` may not change in the standing at `from`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out && !(act is End) ==> {
        &&& from.is_held() && to.is_held() ==> both.same_fence && (both.same_order || act is WithdrawResume)
        &&& from is Suspended && to is Suspended ==> both.relied_after == both.relied_before
        &&& !(from is Suspended) && to is Suspended ==> both.relied_after == both.rebuild
        &&& both.same_move || act is RetireMove || act is TakeBack
        &&& act is ClearQuarantine || both.same_evidence
        &&& act is ClearQuarantine || (both.verified_before matches Some(before)
            ==> both.verified_after matches Some(after) && before <= after)
    },
    // Nothing is refused that keeps everything.
    both.same_order && both.same_fence && both.same_move && both.same_evidence && both.verified_before == both.verified_after
        && both.relied_after == (if from is Suspended { both.relied_before } else { both.rebuild }) ==> out,
))]
pub fn carries(from: Place, act: Act, to: Place, both: Carried) -> bool {
    if matches!(act, Act::End) { return true; }
    let held = matches!(from, Place::Suspending | Place::Suspended | Place::Resuming)
        && matches!(to, Place::Suspending | Place::Suspended | Place::Resuming);
    let suspension = !held || (both.same_fence && (both.same_order || matches!(act, Act::WithdrawResume)));
    let relied = match (from, to) {
        (Place::Suspended, Place::Suspended) => both.relied_after == both.relied_before,
        (_, Place::Suspended) => both.relied_after == both.rebuild,
        _ => true,
    };
    let refused = both.same_move || matches!(act, Act::RetireMove | Act::TakeBack);
    let verified = match (both.verified_before, both.verified_after) {
        (None, _) => true,
        (Some(before), Some(after)) => before <= after,
        (Some(_), None) => false,
    };
    suspension && relied && refused && (matches!(act, Act::ClearQuarantine) || both.same_evidence && verified)
}

#[cfg(verus_keep_ghost)]
verus! {

impl Place {
    /// The head names a suspension.
    pub open spec fn is_held(self) -> bool { self is Suspending || self is Suspended || self is Resuming }
}

}
