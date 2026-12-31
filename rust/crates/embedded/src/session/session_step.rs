//! Where a read stands and where a page of a feed ends, for one database of this process.
//!
//! `verification/verus/w37_c04_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use crate::submission::SubmitError;

/// A volatile branch inherits the handle's authority and the database's read limit.
#[derive(Clone)]
pub(super) struct ForkContext<S> {
    pub(super) principal: [u8; 32],
    pub(super) scope: S,
    pub(super) budget: usize,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.principal == principal,
    out.scope == scope,
    out.budget == image_limit,
))]
pub(super) fn fork_context<S>(principal: [u8; 32], scope: S, image_limit: usize) -> ForkContext<S> {
    ForkContext { principal, scope, budget: image_limit }
}

/// The cut that a read asks for, by its version.
#[derive(Clone, Copy)]
pub(super) enum Asked {
    Head,
    Exact(u64),
    AtLeast(u64),
}

pub(super) enum CutCheck {
    No,
    Record,
    Certified,
}

pub(super) enum ReadTurn {
    Quiet,
    Record,
}

pub(super) struct ReadPlan {
    pub(super) turn: ReadTurn,
    pub(super) verify: bool,
}

/// Where the answer to one query begins.
pub(super) enum Start<T> {
    /// The query names a section itself, beside the continuation that its caller may give.
    Twice,
    First,
    After(T),
}

/// What a reader of a feed gets after one look at the changes.
pub(super) enum PageEnd {
    /// Nothing follows the cursor.
    Nothing,
    Whole,
    /// The limits cut the commit of this version in two, and the rest of it belongs to the same page.
    Rest(u64),
}

/// Why a submission has no decision to return.
#[derive(Clone, Copy)]
pub(super) enum Fault {
    Reserved,
    TooLarge,
    Rejected,
    Refused,
    Unsettled,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn exact_of(asked: Asked) -> Option<u64> {
    match asked {
        Asked::Exact(version) => Some(version),
        _ => None,
    }
}

pub(super) open spec fn least_of(asked: Asked) -> Option<u64> {
    match asked {
        Asked::AtLeast(version) => Some(version),
        _ => None,
    }
}

/// The page ends only at the end of a commit, and one that ends where the reader stands is no page.
pub(super) open spec fn ends_at(cut_commit: Option<u64>, through: u64, after: u64) -> PageEnd {
    match cut_commit {
        Some(version) => PageEnd::Rest(version),
        None => if through == after { PageEnd::Nothing } else { PageEnd::Whole },
    }
}

/// Only a submission whose fate nobody knows can have been decided.
pub(super) open spec fn undecided(fault: Fault) -> bool { !(fault is Unsettled) }

}

/// Checking a cut uses the local log. Only recording an answer needs a writer turn.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> check is Certified,
    out matches Some(plan) ==> (plan.verify <==> check is Record),
    out matches Some(plan) ==> (plan.turn is Record <==> record),
))]
pub(super) fn read_plan(check: CutCheck, record: bool) -> Option<ReadPlan> {
    let verify = match check {
        CutCheck::No => false,
        CutCheck::Record => true,
        CutCheck::Certified => return None,
    };
    let turn = if record { ReadTurn::Record } else { ReadTurn::Quiet };
    Some(ReadPlan { turn, verify })
}

/// The version of the one cut that answers, if the read names one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == exact_of(asked)))]
pub(super) fn exact(asked: Asked) -> Option<u64> {
    match asked {
        Asked::Exact(version) => Some(version),
        Asked::Head | Asked::AtLeast(_) => None,
    }
}

/// The version that the head must have reached before it answers.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == least_of(asked)))]
pub(super) fn least(asked: Asked) -> Option<u64> {
    match asked {
        Asked::AtLeast(version) => Some(version),
        Asked::Head | Asked::Exact(_) => None,
    }
}

/// Whether the head lies before the version that a read needs.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> head < least))]
pub(super) fn is_behind(head: u64, least: u64) -> bool {
    head < least
}

/// Where a query starts, where `named` says that it holds a section of its own and `after` is the continuation beside it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Twice <==> named,
    !named ==> out == match after { Some(after) => Start::After(after), None => Start::First },
))]
pub(super) fn start<T>(named: bool, after: Option<T>) -> Start<T> {
    if named {
        return Start::Twice;
    }
    match after {
        Some(after) => Start::After(after),
        None => Start::First,
    }
}

/// Where the page of a reader who stands at `after` ends, once it holds the changes through `through`. `cut_commit` is the
/// commit that the limits cut in two.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == ends_at(cut_commit, through, after)))]
pub(super) fn page_end(cut_commit: Option<u64>, through: u64, after: u64) -> PageEnd {
    match cut_commit {
        Some(version) => PageEnd::Rest(version),
        None => {
            if through == after {
                PageEnd::Nothing
            } else {
                PageEnd::Whole
            }
        }
    }
}

/// The session may report non-application only for failures that exclude a decision.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Reserved <==> *error is Reserved,
    out is TooLarge <==> *error is TooLarge,
    out is Rejected <==> *error is Rejected,
    out is Refused <==> *error is Refused,
    undecided(out) <==> crate::submission::undecided_attempt(*error),
))]
pub(super) fn fault_of<R, C, L, T, E, A>(error: &SubmitError<R, C, L, T, E, A>) -> Fault {
    match error {
        SubmitError::Reserved => Fault::Reserved,
        SubmitError::TooLarge => Fault::TooLarge,
        SubmitError::Rejected(_) => Fault::Rejected,
        SubmitError::Refused(_) => Fault::Refused,
        SubmitError::Unknown(_) | SubmitError::DeclaredLoss(_) | SubmitError::Withheld { .. } | SubmitError::Storage(_) => Fault::Unsettled,
    }
}

/// Whether the submission can be decided although it was answered with this fault.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !undecided(fault)))]
pub(super) fn may_be_decided(fault: Fault) -> bool {
    match fault {
        Fault::Unsettled => true,
        Fault::Reserved | Fault::TooLarge | Fault::Rejected | Fault::Refused => false,
    }
}

/// The upper bound of the head's time beside a clock reading: no earlier than either.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out >= cut, out >= now, out == cut || out == now,
))]
pub(super) fn time_upper(cut: i64, now: i64) -> i64 {
    if cut < now { now } else { cut }
}
