//! What a receipt of a lifecycle verb must say to be the answer to its order.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// A writer took up the database in an epoch, and the scope that serves it now is of that epoch or a later one.
pub open spec fn reached(born: u64, serving: u64) -> bool { 0 < born <= serving }

/// A receipt above version zero has a seal and the frame that it opens. No batch holds version zero, so it has neither.
pub open spec fn proved(version: u64, sealed: bool, framed: bool) -> bool {
    if version == 0 { !sealed && !framed } else { sealed && framed }
}

/// The cut has a position, and it is at or after the fence.
pub open spec fn past(at: Option<u64>, fence: u64) -> bool { at matches Some(at) && fence <= at }

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> reached(born, serving)))]
pub(super) fn epoch_serves(born: u64, serving: u64) -> bool {
    born > 0 && born <= serving
}

/// Whether birth evidence is that of the database that the reply says was created.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> same_subject && reached(born, serving) && same_place && same_key,
))]
pub(super) fn names_birth(same_subject: bool, born: u64, serving: u64, same_place: bool, same_key: bool) -> bool {
    same_subject && epoch_serves(born, serving) && same_place && same_key
}

/// Whether two cuts tell the same time, or neither tells one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> one == other))]
pub(super) fn same_time(one: Option<i64>, other: Option<i64>) -> bool {
    match (one, other) {
        (Some(one), Some(other)) => one == other,
        (None, None) => true,
        _ => false,
    }
}

/// Whether a told cut is the one that an order named. A position that is missing on both sides is no match.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> same_database && asked is Some && asked == told && asked_time == told_time,
))]
pub(super) fn cut_matches(
    same_database: bool, asked: Option<u64>, told: Option<u64>, asked_time: Option<i64>, told_time: Option<i64>,
) -> bool {
    let same_position = match (asked, told) {
        (Some(asked), Some(told)) => asked == told,
        _ => false,
    };
    same_database && same_position && same_time(asked_time, told_time)
}

/// Whether birth evidence is that of the child that was attached. A child that branched from nothing is no fork.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> same_child && branched && same_cell))]
pub(super) fn names_child(same_child: bool, branched: bool, same_cell: bool) -> bool {
    same_child && branched && same_cell
}

/// Whether a receipt is under the retry key asked. `same` is none where no key was asked.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> same != Some(false)))]
pub(super) fn key_answers(same: Option<bool>) -> bool {
    match same {
        Some(same) => same,
        None => true,
    }
}

/// Whether the version of a fence's head can be one that the suspended epoch reached.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> head > 0 && (suspended matches Some(epoch) ==> epoch <= head),
))]
pub(super) fn fence_stands(head: u64, suspended: Option<u64>) -> bool {
    head > 0 && match suspended {
        Some(epoch) => epoch <= head,
        None => true,
    }
}

/// Whether the anchor of a cut is what its fence stands on: the frame that it opened, or the genesis where it opened none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    opened ==> out == same_frame,
    !opened ==> out == genesis,
))]
pub(super) fn anchor_fits(opened: bool, genesis: bool, same_frame: bool) -> bool {
    if opened { same_frame } else { genesis }
}

/// Whether the epoch of a resumption comes after the suspended one, which is retired.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> suspended < successor))]
pub(super) fn succeeds(successor: u64, suspended: u64) -> bool {
    successor > suspended
}

/// Whether a resumption took up its database at the fence or after it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> past(at, fence)))]
pub(super) fn reaches_fence(at: Option<u64>, fence: u64) -> bool {
    match at {
        Some(at) => at >= fence,
        None => false,
    }
}

/// Whether a receipt holds the evidence that its version asks for.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> proved(version, sealed, framed)))]
pub(super) fn proof_fits(version: u64, sealed: bool, framed: bool) -> bool {
    if version > 0 { sealed && framed } else { !sealed && !framed }
}
