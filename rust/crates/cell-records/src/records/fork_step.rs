//! What may replace a reserved fork's disposition.
//!
//! The register is a compare-and-set, so the tag alone lets a writer put any value over the one it read. A fork is
//! attached or discarded, never both, and an attach publishes exactly the binding it claimed: its audience admits the
//! fork's readers for life. The Verus area `fork_step` proves both of this decision.
//!
//! [`over_fork`] decides what a discard says of a fork that something else ended.
//!
//! [`attach_step`] decides what an attach may do with the fork, and [`attach_told`] tells a reader the same by it.
//! [`attach_start`] adds whose fork it is, and [`never_attached`] says when a refused attach did nothing for certain.
//!
//! [`fork_audience`] decides whose audience says who hears of a fork.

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
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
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

/// What an attach may do with a fork whose disposition stands as it was read.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum AttachStep {
    /// Nothing took the fork. An attach may claim it.
    Claim,
    /// An attach claimed the fork, and only that one goes on.
    GoOn,
    Published,
    /// The fork ended before its attach did.
    Over,
    /// Its expiry or a discard took the fork.
    GivenUp,
}

/// What the reservation that an attach shows says of the child, by its receipt.
#[derive(Clone, Copy)]
pub enum Reservation {
    /// It has no receipt, or one of another child.
    Silent,
    /// Its fork of the child has no outcome yet.
    Open,
    Forked,
}

/// Where an attach begins.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum AttachStart {
    /// It may claim the fork.
    Claim,
    /// The claim that stands decides.
    Follow,
    /// The fork ended, perhaps after an attach had published it.
    Over,
    /// The fork's expiry or a discard took it, so no attach ever published it and none will.
    GivenUp,
    /// The fork is not prepared yet. Its outcome or its expiry decides.
    UnderWay,
    /// The reservation holds no prepared fork of the child.
    Never,
}

/// What stands under the head of a reserved fork.
#[derive(Clone, Copy)]
pub enum AttachHead {
    /// The fork was not born yet.
    Missing,
    Lives,
    /// It has an End, or its id was retired before any birth.
    Ended,
}

/// What the audience of a fork itself says of a caller.
#[derive(Clone, Copy)]
// lean-link: audience_step
pub enum OwnAudience {
    /// The fork has none. An attach gives a reserved fork its audience, once.
    Closed,
    Admits,
    Refuses,
}

/// Who says whether a caller hears of a fork.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: audience_step
pub enum ForkAudience {
    Admits,
    Refuses,
    /// The audience of the parent, whose rows the fork holds.
    AsksParent,
}

/// What a reader hears of a fork that was reserved for an attach.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum AttachTold {
    /// Nobody claimed the fork when it was read. An expiry, a discard or another attach may take it at once.
    Attachable,
    Attaching,
    Discarding,
    Attached,
    Ended,
    Expired,
    Discarded,
    /// Nothing is told. Ask again.
    Unknown,
}

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: audience_step = RTDB.Cell.FixedAudience.forkListener
pub open spec fn fork_audience_spec(own: OwnAudience, reserved: bool) -> ForkAudience {
    match own {
        OwnAudience::Closed => if reserved { ForkAudience::AsksParent } else { ForkAudience::Refuses },
        OwnAudience::Refuses => ForkAudience::Refuses,
        OwnAudience::Admits => ForkAudience::Admits,
    }
}

// lean-link: audience_step = RTDB.Cell.FixedAudience.reservationPool
pub open spec fn reservation_pool_spec<P>(source: bool, key: bool, pool: Option<P>) -> Option<P> {
    if source && key { pool } else { None }
}

pub open spec fn attach(phase: Option<Phase>) -> AttachStep {
    match phase {
        None => AttachStep::Claim,
        Some(Phase::Claimed) | Some(Phase::Attaching) => AttachStep::GoOn,
        Some(Phase::Attached) => AttachStep::Published,
        Some(Phase::Ended) => AttachStep::Over,
        Some(_) => AttachStep::GivenUp,
    }
}

pub open spec fn told(phase: Option<Phase>, head: AttachHead) -> AttachTold {
    match attach(phase) {
        AttachStep::GivenUp => if phase == Some(Phase::Expired) { AttachTold::Expired }
            else if phase == Some(Phase::Discarded) || head is Ended { AttachTold::Discarded }
            else { AttachTold::Discarding },
        AttachStep::Over => AttachTold::Ended,
        _ => if head is Ended { AttachTold::Ended }
            else if head is Missing { AttachTold::Unknown }
            else if attach(phase) is Claim { AttachTold::Attachable }
            else if attach(phase) is Published { AttachTold::Attached }
            else { AttachTold::Attaching },
    }
}

pub open spec fn is_final(told: AttachTold) -> bool {
    told is Attached || told is Ended || told is Expired || told is Discarded
}

/// A reader is told "attachable" of exactly the living forks that an attach may claim.
pub proof fn a_reader_hears_what_an_attach_would_find(phase: Option<Phase>, head: AttachHead)
    ensures told(phase, head) is Attachable <==> attach(phase) is Claim && head is Lives,
{}

/// No later disposition and no later head makes a fork attachable again, or leaves it open, after a final answer. `keeps` is that
/// of [`step`]. An End stays, and a head that was read does not go missing.
pub proof fn a_final_answer_stays_final(prior: Phase, next: Phase, keeps: bool, head: AttachHead, later: AttachHead)
    requires
        is_final(told(Some(prior), head)),
        next == prior || step(Some(prior), next, keeps),
        head is Ended ==> later is Ended,
        head is Lives ==> !(later is Missing),
    ensures is_final(told(Some(next), later)),
{}

/// An End decides without any disposition too.
pub proof fn an_ended_head_is_a_final_answer(phase: Option<Phase>)
    ensures is_final(told(phase, AttachHead::Ended)),
{}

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

/// An expiry or a discard only ever takes a fork that no attach published, and nothing follows it but the end of that discard.
/// So a refusal over such a fork speaks of every attempt at its attach, also of one that is still under way.
pub proof fn a_given_up_fork_was_never_attached(prior: Phase, next: Phase, keeps: bool)
    requires step(Some(prior), next, keeps),
    ensures
        attach(Some(next)) is GivenUp ==> prior is Claimed || attach(Some(prior)) is GivenUp,
        attach(Some(prior)) is GivenUp ==> attach(Some(next)) is GivenUp,
{}

pub open spec fn start(phase: Option<Phase>, own: bool, reservation: Reservation, recorded: bool) -> AttachStart {
    let forked = reservation is Forked;
    match attach(phase) {
        AttachStep::GivenUp => if reservation is Silent { AttachStart::Never } else { AttachStart::GivenUp },
        AttachStep::Over => if own || forked { AttachStart::Over } else { AttachStart::Never },
        AttachStep::GoOn | AttachStep::Published => if own || forked { AttachStart::Follow } else { AttachStart::Never },
        AttachStep::Claim => match reservation {
            Reservation::Forked => if recorded { AttachStart::Claim } else { AttachStart::Over },
            Reservation::Open => if recorded { AttachStart::UnderWay } else { AttachStart::Never },
            Reservation::Silent => AttachStart::Never,
        },
    }
}

/// An attach is told that its fork ended only where that is recorded: in the disposition, or by a forked child whose birth
/// record a disposal deleted. It claims only the prepared fork of its own reservation.
pub proof fn an_end_is_told_only_where_it_is_recorded(phase: Option<Phase>, own: bool, reservation: Reservation, recorded: bool)
    ensures
        start(phase, own, reservation, recorded) is GivenUp ==> attach(phase) is GivenUp,
        start(phase, own, reservation, recorded) is Over ==>
            attach(phase) is Over || (reservation is Forked && !recorded),
        start(phase, own, reservation, recorded) is Claim ==> phase is None && reservation is Forked && recorded,
{}

/// Of a child that the reservation did not fork, an attach hears one answer, whatever became of that child.
pub proof fn another_ones_fork_is_told_as_none(phase: Option<Phase>, recorded: bool)
    ensures start(phase, false, Reservation::Silent, recorded) is Never,
{}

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

/// What an attach may do with a fork. The attach itself and [`attach_told`] both follow it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == attach(phase)))]
pub const fn attach_step(phase: Option<Phase>) -> AttachStep {
    match phase {
        None => AttachStep::Claim,
        Some(Phase::Claimed | Phase::Attaching) => AttachStep::GoOn,
        Some(Phase::Attached) => AttachStep::Published,
        Some(Phase::Ended) => AttachStep::Over,
        Some(Phase::Expired | Phase::Discarding | Phase::Discarded) => AttachStep::GivenUp,
    }
}

/// Where an attach begins. `own`: the claim that stands is of the shown reservation. `recorded`: the child has a birth record,
/// read after the disposition and the receipt.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == start(phase, own, reservation, recorded)))]
pub const fn attach_start(phase: Option<Phase>, own: bool, reservation: Reservation, recorded: bool) -> AttachStart {
    match (attach_step(phase), reservation) {
        (AttachStep::GivenUp, Reservation::Open | Reservation::Forked) => AttachStart::GivenUp,
        (AttachStep::Over, Reservation::Forked) => AttachStart::Over,
        (AttachStep::Over, _) if own => AttachStart::Over,
        (AttachStep::GoOn | AttachStep::Published, Reservation::Forked) => AttachStart::Follow,
        (AttachStep::GoOn, _) if own => AttachStart::Follow,
        (AttachStep::Published, _) if own => AttachStart::Follow,
        (AttachStep::Claim, Reservation::Forked) => if recorded { AttachStart::Claim } else { AttachStart::Over },
        (AttachStep::Claim, Reservation::Open) if recorded => AttachStart::UnderWay,
        _ => AttachStart::Never,
    }
}

/// Whether no attach of the fork ever took effect and none will, by the disposition that stands.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (attach(phase) is GivenUp)))]
pub const fn never_attached(phase: Option<Phase>) -> bool {
    matches!(attach_step(phase), AttachStep::GivenUp)
}

/// What a reader hears of the fork. The disposition was read before the head.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == told(phase, head)))]
pub const fn attach_told(phase: Option<Phase>, head: AttachHead) -> AttachTold {
    match (attach_step(phase), phase, head) {
        (AttachStep::GivenUp, Some(Phase::Expired), _) => AttachTold::Expired,
        (AttachStep::GivenUp, Some(Phase::Discarded), _) | (AttachStep::GivenUp, _, AttachHead::Ended) => AttachTold::Discarded,
        (AttachStep::GivenUp, _, _) => AttachTold::Discarding,
        (AttachStep::Over, _, _) | (_, _, AttachHead::Ended) => AttachTold::Ended,
        (_, _, AttachHead::Missing) => AttachTold::Unknown,
        (AttachStep::Claim, _, AttachHead::Lives) => AttachTold::Attachable,
        (AttachStep::GoOn, _, AttachHead::Lives) => AttachTold::Attaching,
        (AttachStep::Published, _, AttachHead::Lives) => AttachTold::Attached,
    }
}

/// Return the original pool only for the recorded source and the child's birth key.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == reservation_pool_spec(source, key, pool)))]
pub fn reservation_pool<P>(source: bool, key: bool, pool: Option<P>) -> Option<P> {
    if !source || !key { None } else { pool }
}

/// Whose audience decides who hears of a fork. That of the parent does only while the fork waits for its attach. A fork that has
/// an audience never asks another, and one that is closed and waits for nothing admits nobody.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == fork_audience_spec(own, reserved),
        out is Admits <==> own is Admits,
        out is AsksParent <==> own is Closed && reserved,
))]
pub const fn fork_audience(own: OwnAudience, reserved: bool) -> ForkAudience {
    match own {
        OwnAudience::Admits => ForkAudience::Admits,
        OwnAudience::Closed if reserved => ForkAudience::AsksParent,
        OwnAudience::Closed | OwnAudience::Refuses => ForkAudience::Refuses,
    }
}
