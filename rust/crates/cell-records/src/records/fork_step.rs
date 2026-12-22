//! What may replace a reserved fork's disposition.
//!
//! The register is a compare-and-set, so the tag alone lets a writer put any value over the one it read. A fork is
//! attached or discarded, never both, and an attach publishes exactly the binding it claimed: its audience admits the
//! fork's readers for life. The Verus area `fork_step` proves both of this decision.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
pub enum Phase {
    /// An attach chose its binding and does not hold its name yet. Nothing of the fork has moved.
    Claimed,
    Attaching,
    Attached,
    Expired,
    Discarding,
    Discarded,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The dispositions that hold the fork's binding.
pub open spec fn bound(phase: Phase) -> bool { phase is Attaching || phase is Attached }

/// `keeps` says that `next` repeats the claim of `prior`: the binding of an attach, or the order and target of a
/// discard.
pub open spec fn step(prior: Option<Phase>, next: Phase, keeps: bool) -> bool {
    match prior {
        None => next is Claimed || next is Expired || next is Discarding,
        Some(Phase::Claimed) => next is Expired || (next is Attaching && keeps),
        Some(Phase::Attaching) => next is Attached && keeps,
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

/// Once an attach goes on, no expiry and no discard takes the fork from it. Before that its expiry still can.
pub proof fn an_attach_that_goes_on_only_ends_attached(next: Phase, keeps: bool)
    requires step(Some(Phase::Attaching), next, keeps),
    ensures next is Attached,
{}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == step(prior, next, keeps)))]
pub const fn may_follow(prior: Option<Phase>, next: Phase, keeps: bool) -> bool {
    match (prior, next) {
        (None, Phase::Claimed | Phase::Expired | Phase::Discarding) => true,
        (Some(Phase::Claimed), Phase::Expired) => true,
        (Some(Phase::Claimed), Phase::Attaching) => keeps,
        (Some(Phase::Attaching), Phase::Attached) => keeps,
        (Some(Phase::Discarding), Phase::Discarded) => keeps,
        _ => false,
    }
}
