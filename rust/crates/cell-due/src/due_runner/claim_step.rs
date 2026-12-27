//! How the claim on a fired due item ends. `verification/verus/due_claim` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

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
