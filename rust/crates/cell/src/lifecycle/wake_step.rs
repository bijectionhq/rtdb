//! What a wake and the writer tick do with a writer, over plain facts of the head and of the seat.
//!
//! The Verus area `wake_step` proves that a wake never goes over another node's writer without evidence for it, that a
//! refused seal is never answered by a redirect to the node itself, and that its waits end. `crate::decide` reads the facts
//! and carries what an answer names.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Where the head leaves an act of this node.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum HeadAt {
    /// Ended, by a drop or a declared loss.
    Ended,
    /// In another pool.
    OtherPool,
    /// `Open`, with the writer of another node.
    OtherWriter,
    /// `Open`, with this node's writer.
    Here,
    Parked,
}

/// What a wake does with the head it read.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum WakeStep {
    Gone,
    Elsewhere,
    Redirect,
    Seal,
}

/// What a wake does once its seal was refused.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum RefusedStep {
    /// Read the head again.
    Again,
    /// Wait as long as the keepers said, then read it again.
    Wait,
    Redirect,
    Fail,
}

/// What the writer tick does with a writer of this node, by what storage reports of it.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Reseal {
    /// Its segment needs no reseal.
    Keep,
    /// Its seat no longer holds it (`SeatOccupancy` is handed off or vacated: an adapter handoff, a fence, a failed roll
    /// or recovery withdrew it) and its segment is fenced or owes a boundary cut: resealing would take the head back
    /// from under a successor's seal or roll a writer that is gone. Drop it; if no successor seals, the `awake` timer
    /// seals the head onward.
    Drop,
    /// Its segment must roll: in place when it is unfenced, else by a teardown onto fresh members with this node as
    /// writer.
    Reseal,
}

/// `reached` says that the wake holds evidence for the writer that the head names, at the version it read.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Gone <==> at is Ended,
        out is Elsewhere <==> at is OtherPool,
        out is Redirect <==> at is OtherWriter && !reached,
))]
pub(crate) fn wake_step(at: HeadAt, reached: bool) -> WakeStep {
    match at {
        HeadAt::OtherPool => WakeStep::Elsewhere,
        HeadAt::Ended => WakeStep::Gone,
        HeadAt::OtherWriter => if reached { WakeStep::Seal } else { WakeStep::Redirect },
        HeadAt::Here | HeadAt::Parked => WakeStep::Seal,
    }
}

/// `not_silent` says that the keepers still heard a writer of the segment, `not_here` that the refusal is another one of the
/// lifecycle, and `hinted` that it says how long to wait. The wake already waited `waited` times, of at most `limit`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        !not_silent && !not_here ==> out is Fail,
        not_silent || not_here ==> {
            &&& out is Redirect <==> at is OtherWriter
            &&& out is Wait <==> at is Here && not_silent && hinted && waited < limit
            &&& out is Fail <==> at is Here && not_silent && !(hinted && waited < limit)
        },
))]
pub(crate) fn refused_step(at: HeadAt, not_silent: bool, not_here: bool, hinted: bool, waited: usize, limit: usize) -> RefusedStep {
    if !not_silent && !not_here {
        return RefusedStep::Fail;
    }
    match at {
        HeadAt::OtherWriter => RefusedStep::Redirect,
        HeadAt::Here => {
            if !not_silent {
                RefusedStep::Again
            } else if hinted && waited < limit {
                RefusedStep::Wait
            } else {
                RefusedStep::Fail
            }
        }
        HeadAt::Ended | HeadAt::OtherPool | HeadAt::Parked => RefusedStep::Again,
    }
}

/// Whether a wake keeps the writer this node holds. A takeover or the `awake` timer drops one storage withdrew on its
/// own (an adapter handoff whose successor never sealed), and seals the head onward like any `Open{me}` with no writer.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == !(drops_withdrawn && withdrawn)))]
pub fn keeps_writer(drops_withdrawn: bool, withdrawn: bool) -> bool { !(drops_withdrawn && withdrawn) }

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Keep <==> !needs_reseal,
        out is Drop <==> needs_reseal && withdrawn,
))]
pub fn reseal(needs_reseal: bool, withdrawn: bool) -> Reseal {
    match (needs_reseal, withdrawn) {
        (false, _) => Reseal::Keep,
        (true, true) => Reseal::Drop,
        (true, false) => Reseal::Reseal,
    }
}
