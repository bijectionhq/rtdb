//! What an event may change in the standing that it finds.
//!
//! `super::Standing::next` builds the next standing from these answers, and `lawful_step` judges what it built.
//! `verification/verus/w28_c16_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

use super::lawful_step::Act;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether the selection of a Resume may be sealed over the suspension that it names.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Selection {
    Admitted,
    /// It holds another seal than the one kept with the suspension.
    OtherSeal,
    /// Its positions, versions and epochs do not follow each other.
    Unordered,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The acts that a selected Resume does not refuse before its own state is read.
pub open spec fn passes(act: Act) -> bool {
    act is CompleteResume || act is RecordQuarantine || act is QuarantineUnseatedResume || act is WithdrawResume || act is Move
}

/// How far a quarantined log is verified once it is verified `through`.
pub open spec fn verified(held: Option<u64>, through: u64) -> u64 {
    match held { Some(at) => if at < through { through } else { at }, None => through }
}

}

/// Whether `act` is judged by its own rule while a Resume is selected. Every other act is busy.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> passes(act)))]
pub(super) fn passes_resume(act: Act) -> bool {
    matches!(act, Act::CompleteResume | Act::RecordQuarantine | Act::QuarantineUnseatedResume | Act::WithdrawResume | Act::Move)
}

/// The act that refuses a pool move for good: over the fence that it `names`, or else under a quarantine.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures names ==> out is TakeBack, !names ==> out is RetireMove,
))]
pub(super) fn retiring_act(names: bool) -> Act {
    if names { Act::TakeBack } else { Act::RetireMove }
}

/// The time in the retry key of the order that began a suspension. The key of Control has none, whatever its bytes are.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures by_control ==> out is None, !by_control ==> out == issued,
))]
pub(super) fn order_time(by_control: bool, issued: Option<i64>) -> Option<i64> {
    if by_control { None } else { issued }
}

/// Whether the suspension that takes over from a withdrawn Resume is one of the same database.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> held == named))]
pub(super) fn same_database(held: u128, named: u128) -> bool {
    held == named
}

/// A selection is refused for its seal first, and then for its order.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Admitted <==> same_seal && ordered,
        out is OtherSeal <==> !same_seal,
))]
pub(super) fn selection(same_seal: bool, ordered: bool) -> Selection {
    if !same_seal {
        Selection::OtherSeal
    } else if ordered {
        Selection::Admitted
    } else {
        Selection::Unordered
    }
}

/// How far the log is verified now. An earlier answer never takes a later one back.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == verified(held, through)))]
pub(super) fn verified_through(held: Option<u64>, through: u64) -> u64 {
    match held {
        Some(at) => if at < through { through } else { at },
        None => through,
    }
}

/// Whether two suspended standings show one suspension: one order, one fence and one seal of it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> same_order && same_fence && same_seal))]
pub(super) fn one_suspension(same_order: bool, same_fence: bool, same_seal: bool) -> bool {
    same_order && same_fence && same_seal
}
