//! What a wake and the writer tick do with a writer, over plain facts of the head and of the seat.
//!
//! The Verus area `wake_step` proves that a wake never goes over another node's writer without evidence for it, and that a
//! refused seal is never answered by a redirect to the node itself. `crate::decide` reads the facts and carries what an answer
//! names.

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
    Redirect,
    Fail,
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

/// `not_here` says that the refusal is one of the lifecycle, which another act on the database can cause.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Fail <==> !not_here,
        out is Redirect <==> not_here && at is OtherWriter,
))]
pub(crate) fn refused_step(at: HeadAt, not_here: bool) -> RefusedStep {
    if !not_here { return RefusedStep::Fail; }
    match at {
        HeadAt::OtherWriter => RefusedStep::Redirect,
        HeadAt::Here | HeadAt::Ended | HeadAt::OtherPool | HeadAt::Parked => RefusedStep::Again,
    }
}

/// Whether a wake keeps the writer this node holds. A takeover or the `awake` timer drops one storage withdrew on its
/// own (an adapter handoff whose successor never sealed), and seals the head onward like any `Open{me}` with no writer.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == !(drops_withdrawn && withdrawn)))]
pub fn keeps_writer(drops_withdrawn: bool, withdrawn: bool) -> bool { !(drops_withdrawn && withdrawn) }
