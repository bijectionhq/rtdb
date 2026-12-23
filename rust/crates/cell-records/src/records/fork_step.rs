//! What may replace a reserved fork's disposition.
//!
//! The register is a compare-and-set, so the tag alone lets a writer put any value over the one it read. A fork is
//! attached or discarded, never both, and an attach publishes exactly the binding it claimed: its audience admits the
//! fork's readers for life. The Verus area `fork_step` proves both of this decision.
//!
//! [`over_fork`] decides what a discard says of a fork that something else ended.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
pub enum Phase {
    /// An attach chose its binding and does not hold its name yet. Nothing of the fork has moved.
    Claimed,
    Attaching,
    Attached,
    /// The attach is over for good, and nothing is reserved for it any more.
    Ended,
    Expired,
    Discarding,
    Discarded,
}

/// What is still kept about the fork that a discard names: its parent, cut, birth key and whether it has a filter.
#[derive(Clone, Copy)]
pub enum ForkShown {
    /// The birth record or the signed birth names exactly this fork.
    Named,
    /// Something names another fork under the id.
    Another,
    /// Nothing that is left names all of it.
    Forgotten,
    /// The signed birth could not be read, and nothing else names the fork. A later try may find it.
    Unread,
}

/// How a fork ended that its discard did not end.
#[derive(Clone, Copy)]
pub enum ForkEnd {
    /// Its id was retired before any birth.
    Unborn,
    /// It was dropped, or other databases carry its data on.
    Ended,
    /// It was lost, so a successor continues it.
    Lost,
}

/// What the discard of an ended fork answers.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub enum OverFork {
    /// The order names another fork.
    Another,
    /// The fork that the order names was never born and never will be.
    Unborn,
    /// The fork that the order names was born, and its end is told.
    Told,
    /// No fork exists under the id and none ever will. Whether it was the one that the order names is not known.
    Spent,
    /// Nothing is told. Ask again.
    Unknown,
}

#[cfg(verus_keep_ghost)]
verus! {

/// Which fork it was is told only where the evidence names it.
pub proof fn no_end_is_told_on_a_guess(shown: ForkShown, end: ForkEnd)
    ensures
        (over(shown, end) is Unborn || over(shown, end) is Told) ==> shown is Named,
        over(shown, end) is Told ==> !(end is Unborn),
        over(shown, end) is Unborn ==> end is Unborn,
{}

/// A lost fork has a successor, so its id is never told as one under which nothing was left.
pub proof fn a_lost_fork_is_never_called_spent(shown: ForkShown)
    ensures !(over(shown, ForkEnd::Lost) is Spent),
{}

pub open spec fn over(shown: ForkShown, end: ForkEnd) -> OverFork {
    match shown {
        ForkShown::Another => OverFork::Another,
        ForkShown::Unread => OverFork::Unknown,
        ForkShown::Named => if end is Unborn { OverFork::Unborn } else { OverFork::Told },
        ForkShown::Forgotten => if end is Lost { OverFork::Unknown } else { OverFork::Spent },
    }
}

/// The dispositions that hold the fork's binding.
pub open spec fn bound(phase: Phase) -> bool { phase is Attaching || phase is Attached || phase is Ended }

/// `keeps` says that `next` repeats the claim of `prior`: the binding of an attach, or the order and target of a
/// discard.
pub open spec fn step(prior: Option<Phase>, next: Phase, keeps: bool) -> bool {
    match prior {
        None => next is Claimed || next is Expired || next is Discarding,
        Some(Phase::Claimed) => next is Expired || ((next is Attaching || next is Ended) && keeps),
        Some(Phase::Attaching) => (next is Attached || next is Ended) && keeps,
        Some(Phase::Attached) => next is Ended && keeps,
        Some(Phase::Ended) => next is Ended && keeps,
        Some(Phase::Discarding) => next is Discarded && keeps,
        Some(_) => false,
    }
}

/// The binding is written once: every later disposition holds it unchanged, and a fork that was given up never gets one.
pub proof fn a_binding_is_written_once(prior: Phase, next: Phase, keeps: bool)
    requires step(Some(prior), next, keeps),
    ensures
        keeps || (prior is Claimed && next is Expired),
        bound(prior) ==> bound(next),
        bound(next) ==> bound(prior) || prior is Claimed,
{}

/// Once an attach goes on, no expiry and no discard takes the fork from it. Before that its expiry still can. Only the
/// fork's own end stops it, and that says so in the register.
pub proof fn an_attach_that_goes_on_is_published_or_ended(next: Phase, keeps: bool)
    requires step(Some(Phase::Attaching), next, keeps),
    ensures next is Attached || next is Ended,
{}

/// Only the end itself follows an ended attach, with the time at which the recovery saw it. So whoever reserved something for it and then reads `Ended` or nothing gives the
/// reservation back, and nobody who reads later takes the attach up again.
pub proof fn an_ended_attach_stays_ended(next: Phase, keeps: bool)
    requires step(Some(Phase::Ended), next, keeps),
    ensures next is Ended, keeps,
{}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == step(prior, next, keeps)))]
pub const fn may_follow(prior: Option<Phase>, next: Phase, keeps: bool) -> bool {
    match (prior, next) {
        (None, Phase::Claimed | Phase::Expired | Phase::Discarding) => true,
        (Some(Phase::Claimed), Phase::Expired) => true,
        (Some(Phase::Claimed), Phase::Attaching) => keeps,
        (Some(Phase::Attaching), Phase::Attached) => keeps,
        (Some(Phase::Claimed | Phase::Attaching | Phase::Attached | Phase::Ended), Phase::Ended) => keeps,
        (Some(Phase::Discarding), Phase::Discarded) => keeps,
        _ => false,
    }
}

/// What a discard says of a fork that ended without it, by its expiry, a drop or a loss.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == over(shown, end)))]
pub const fn over_fork(shown: ForkShown, end: ForkEnd) -> OverFork {
    match (shown, end) {
        (ForkShown::Another, _) => OverFork::Another,
        (ForkShown::Named, ForkEnd::Unborn) => OverFork::Unborn,
        (ForkShown::Named, ForkEnd::Ended | ForkEnd::Lost) => OverFork::Told,
        (ForkShown::Forgotten, ForkEnd::Unborn | ForkEnd::Ended) => OverFork::Spent,
        (ForkShown::Forgotten, ForkEnd::Lost) | (ForkShown::Unread, _) => OverFork::Unknown,
    }
}
