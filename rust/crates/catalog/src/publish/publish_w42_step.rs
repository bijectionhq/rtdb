//! Which evidence accompanies the fold's verdict in a publication decision.
#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

use rtdb_fold_core::publish::Verdict;
use rtdb_storage_encoding::coord::Version;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(super) enum Report<T> {
    Applied,
    AlreadyApplied,
    Empty,
    NotAfterPlan,
    TailMismatch,
    File(FileFault<T>),
    History(HistoryFault),
}

pub(super) enum FileFault<T> {
    InputNotLive(T),
    OutputNotFresh(T),
    Tainted(T, Version),
    WrongHeldEvidence(T),
    Unread(T),
}

pub(super) enum HistoryFault {
    FalseWitness(Version),
    ErasedSincePlan(Version),
    PlanForgotten(Version),
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn recorded(version: Option<Version>) -> Version {
    match version { Some(at) => at, None => Version(0) }
}

pub(super) open spec fn evidence<T>(
    verdict: Verdict<T>, witness: Option<Version>, erase: Option<Version>, forgotten: Version,
) -> Report<T> {
    match verdict {
        Verdict::Applied => Report::Applied,
        Verdict::AlreadyApplied => Report::AlreadyApplied,
        Verdict::Empty => Report::Empty,
        Verdict::NotAfterPlan => Report::NotAfterPlan,
        Verdict::TailMismatch => Report::TailMismatch,
        Verdict::InputNotLive(name) => Report::File(FileFault::InputNotLive(name)),
        Verdict::OutputNotFresh(name) => Report::File(FileFault::OutputNotFresh(name)),
        Verdict::Tainted(name) => Report::File(FileFault::Tainted(name, recorded(erase))),
        Verdict::WrongHeldEvidence(name) => Report::File(FileFault::WrongHeldEvidence(name)),
        Verdict::Unread(name) => Report::File(FileFault::Unread(name)),
        Verdict::FalseWitness => Report::History(HistoryFault::FalseWitness(recorded(witness))),
        Verdict::ErasedSincePlan => Report::History(HistoryFault::ErasedSincePlan(recorded(erase))),
        Verdict::PlanForgotten => Report::History(HistoryFault::PlanForgotten(forgotten)),
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == recorded(version)))]
pub(super) fn version_or_zero(version: Option<Version>) -> Version {
    match version {
        Some(at) => at,
        None => Version(0),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == evidence(verdict, witness, erase, forgotten),
))]
pub(super) fn report<T>(
    verdict: Verdict<T>, witness: Option<Version>, erase: Option<Version>, forgotten: Version,
) -> Report<T> {
    match verdict {
        Verdict::Applied => Report::Applied,
        Verdict::AlreadyApplied => Report::AlreadyApplied,
        Verdict::Empty => Report::Empty,
        Verdict::NotAfterPlan => Report::NotAfterPlan,
        Verdict::TailMismatch => Report::TailMismatch,
        Verdict::InputNotLive(name) => Report::File(FileFault::InputNotLive(name)),
        Verdict::OutputNotFresh(name) => Report::File(FileFault::OutputNotFresh(name)),
        Verdict::Tainted(name) => Report::File(FileFault::Tainted(name, version_or_zero(erase))),
        Verdict::WrongHeldEvidence(name) => Report::File(FileFault::WrongHeldEvidence(name)),
        Verdict::Unread(name) => Report::File(FileFault::Unread(name)),
        Verdict::FalseWitness => Report::History(HistoryFault::FalseWitness(version_or_zero(witness))),
        Verdict::ErasedSincePlan => Report::History(HistoryFault::ErasedSincePlan(version_or_zero(erase))),
        Verdict::PlanForgotten => Report::History(HistoryFault::PlanForgotten(forgotten)),
    }
}
