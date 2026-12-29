//! How the claim on a fired due item ends. `verification/verus/due_claim` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Result of firing one due item. Only `Failed` counts toward escalation (T34): an act whose precondition never comes
/// and which must escalate as an incident (an admitted drop that never seals, Pass C §3.3) answers `Failed`.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum FireOutcome {
    Done,
    Superseded,
    /// The due is armed in the pool that holds its database, and ends here.
    HandedOver,
    /// The pool that holds the database did not take the due, so it stays here. A failure, whatever the kind of the due:
    /// nothing runs it until that pool has it.
    NotHandedOver { error: String },
    /// Precondition not yet satisfied, with no time it will be (e.g. a pin or fork whose
    /// time the cell's fork floor has not passed): re-checked at the escalation ceiling, and not a failure.
    NotYet,
    /// The act made its progress and asks to fire again at `at` (milliseconds), as disposal does while storage remains:
    /// re-armed at `at`, and not a failure.
    Later { at: i64 },
    /// Deferred without dropping (Amendment 7: row deadline while database is `Suspended`): re-checked at the escalation
    /// ceiling, and not a failure.
    Deferred,
    /// The act belongs to the shard's next owner (a control replica's membership view ranks another node first during
    /// churn), or a row deadline found no free wake here: re-checked after a shard review, and not a failure.
    Rerouted,
    /// The node drains and stopped the act, or the act failed because the node drains. The item is due at once for the
    /// shard's next owner, and it is no failure.
    GivenBack,
    /// Transient/outage failure: advances T34 backoff toward `Escalated`.
    Failed { error: String },
}

/// What the act of a due item answered. A failure that a node gives back while it drains is `GivenBack`.
#[derive(Clone, Copy)]
pub(super) enum Fired {
    /// The act is done, or its subject is gone.
    Done,
    /// The pool that holds the database took the due.
    HandedOver,
    Later,
    /// Its time has not come, or its subject is suspended.
    NotYet,
    GivenBack,
    /// The act belongs to the next owner of the shard.
    Rerouted,
    Failed,
    /// The pool that holds the database did not take the due.
    NotHandedOver,
}

/// Where the database of the item is once the act answered.
#[derive(Clone, Copy)]
pub(super) enum PlaceAfter {
    Here,
    /// It left this pool, or a move of it is not settled.
    Away,
    Unread,
}

/// What becomes of the item.
#[derive(Clone, Copy)]
pub(super) enum ClaimEnd {
    /// It is settled and never fires again.
    Discharge,
    /// It fires again at the time that the act named.
    AtTime,
    /// It fires again one claim later, and no failure counts.
    AfterClaim,
    /// It is due at once for another node.
    AtOnce,
    /// It fires again after a review of the shards.
    AfterReview,
    /// The failure counts, and it backs off.
    BackOff,
    /// Nothing is written. The item stands under its claim until the claim runs out.
    Unsettled,
}

/// Whether the place of the database is read before the claim ends. A hand-over begins with the database elsewhere, and an item
/// that goes back says nothing of its act.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == !(fired is HandedOver || fired is NotHandedOver || fired is GivenBack)))]
pub(super) fn asks_place(fired: Fired) -> bool {
    !matches!(fired, Fired::HandedOver | Fired::NotHandedOver | Fired::GivenBack)
}

/// `after` counts only where [`asks_place`] asks for it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Discharge <==> fired is HandedOver || (fired is Done && after is Here),
    out is BackOff <==> fired is NotHandedOver || (fired is Failed && !(after is Away)),
    out is AtOnce <==> fired is GivenBack,
    out is AtTime <==> fired is Later && after is Here,
    out is AfterReview <==> fired is Rerouted && after is Here,
    out is Unsettled <==> after is Unread && (fired is Done || fired is Later || fired is NotYet || fired is Rerouted),
))]
pub(super) fn claim_end(fired: Fired, after: PlaceAfter) -> ClaimEnd {
    match (fired, after) {
        (Fired::HandedOver, _) => ClaimEnd::Discharge,
        (Fired::NotHandedOver, _) => ClaimEnd::BackOff,
        (Fired::GivenBack, _) => ClaimEnd::AtOnce,
        (_, PlaceAfter::Away) => ClaimEnd::AfterClaim,
        (Fired::Failed, _) => ClaimEnd::BackOff,
        (_, PlaceAfter::Unread) => ClaimEnd::Unsettled,
        (Fired::Done, PlaceAfter::Here) => ClaimEnd::Discharge,
        (Fired::Later, PlaceAfter::Here) => ClaimEnd::AtTime,
        (Fired::NotYet, PlaceAfter::Here) => ClaimEnd::AfterClaim,
        (Fired::Rerouted, PlaceAfter::Here) => ClaimEnd::AfterReview,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> fired is NotYet || after is Away))]
pub(super) fn waits_after_fire(fired: Fired, after: PlaceAfter) -> bool {
    matches!(fired, Fired::NotYet) || matches!(after, PlaceAfter::Away)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out >= now, out >= requested, out == now || out == requested))]
fn next_fire_at(requested: i64, now: i64) -> i64 {
    if requested < now { now } else { requested }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.0 is Done <==> (outcome is Done || outcome is Superseded),
        out.0 is HandedOver <==> outcome is HandedOver,
        out.0 is Later <==> outcome is Later,
        out.0 is NotYet <==> (outcome is NotYet || outcome is Deferred),
        out.0 is GivenBack <==> outcome is GivenBack,
        out.0 is Rerouted <==> outcome is Rerouted,
        out.0 is Failed <==> outcome is Failed,
        out.0 is NotHandedOver <==> outcome is NotHandedOver,
        outcome matches FireOutcome::Later { at } ==> out.1 == if at >= now { at } else { now },
        !(outcome is Later) ==> out.1 == now,
        outcome matches FireOutcome::Failed { error } ==> out.2 == error,
        outcome matches FireOutcome::NotHandedOver { error } ==> out.2 == error,
))]
pub(super) fn fired_outcome(outcome: FireOutcome, now: i64) -> (Fired, i64, String) {
    match outcome {
        FireOutcome::Done | FireOutcome::Superseded => (Fired::Done, now, String::new()),
        FireOutcome::HandedOver => (Fired::HandedOver, now, String::new()),
        FireOutcome::Later { at } => (Fired::Later, next_fire_at(at, now), String::new()),
        FireOutcome::NotYet | FireOutcome::Deferred => (Fired::NotYet, now, String::new()),
        FireOutcome::GivenBack => (Fired::GivenBack, now, String::new()),
        FireOutcome::Rerouted => (Fired::Rerouted, now, String::new()),
        FireOutcome::Failed { error } => (Fired::Failed, now, error),
        FireOutcome::NotHandedOver { error } => (Fired::NotHandedOver, now, error),
    }
}
