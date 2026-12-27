//! When an armed item fires sooner than the time it stands at.
//!
//! A subject holds one item of a kind that does all its database owes. An arm for now that finds the item waiting as an
//! earlier act asked brings it forward. An arm that meets a claim marks it, and the end of the fire reads that mark,
//! because the act may have read before the arm.
//!
//! `verification/verus/due_arming` mounts this file, and link area `due_arming` proves `request`, `forward` and `again` equal to Lean
//! `RTDB.Due.Arming`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// An immediate or explicitly delayed request brings new debt to a pass that pays all owed work.
// lean-link: due_arming = RTDB.Due.Arming.request
pub open spec fn request(immediate: bool, delayed: bool, pays_all: bool) -> bool {
    (immediate || delayed) && pays_all
}

/// `advance`: the arm may move any item. `owes_now`: it is for now, and one act does all that is owed. `as_asked`: the
/// item stands at the time it was armed for. `sooner`: the arm is for an earlier time than that.
// lean-link: due_arming = RTDB.Due.Arming.forward
pub open spec fn forward(advance: bool, owes_now: bool, as_asked: bool, claimed: bool, sooner: bool) -> bool {
    (advance || (owes_now && as_asked)) && !claimed && sooner
}

/// `every_end`: an arm counts whatever the fire answered. `succeeded`: the act made its progress and named a later time.
/// `pays_all`: one act does all that is owed. `rearmed`: an arm met the claim.
// lean-link: due_arming = RTDB.Due.Arming.again
pub open spec fn again(every_end: bool, succeeded: bool, pays_all: bool, rearmed: bool) -> bool {
    rearmed && (every_end || (succeeded && pays_all))
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == request(at == 0, delayed, pays_all)))]
pub(crate) fn signals_owed_work(at: i64, delayed: bool, pays_all: bool) -> bool {
    (at == 0 || delayed) && pays_all
}

/// Whether an arm moves the item that its subject already holds to the arm's own time.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == forward(advance, owes_now, as_asked, claimed, sooner)))]
pub(crate) fn brings_forward(advance: bool, owes_now: bool, as_asked: bool, claimed: bool, sooner: bool) -> bool {
    (advance || (owes_now && as_asked)) && !claimed && sooner
}

/// Whether an item whose fire ended without settling it fires again now, and not at the time the fire named.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == again(every_end, succeeded, pays_all, rearmed)))]
pub(crate) fn fires_again_now(every_end: bool, succeeded: bool, pays_all: bool, rearmed: bool) -> bool {
    rearmed && (every_end || (succeeded && pays_all))
}
