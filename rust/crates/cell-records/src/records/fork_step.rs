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
        None => next is Attaching || next is Expired || next is Discarding,
        Some(Phase::Attaching) => next is Attached && keeps,
        Some(Phase::Discarding) => next is Discarded && keeps,
        Some(_) => false,
    }
}

/// The binding is written once: every later disposition holds it unchanged, and a fork that was given up never gets one.
pub proof fn a_binding_is_written_once(prior: Phase, next: Phase, keeps: bool)
    requires step(Some(prior), next, keeps),
    ensures
        keeps,
        bound(prior) <==> bound(next),
{}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == step(prior, next, keeps)))]
pub const fn may_follow(prior: Option<Phase>, next: Phase, keeps: bool) -> bool {
    match (prior, next) {
        (None, Phase::Attaching | Phase::Expired | Phase::Discarding) => true,
        (Some(Phase::Attaching), Phase::Attached) => keeps,
        (Some(Phase::Discarding), Phase::Discarded) => keeps,
        _ => false,
    }
}
