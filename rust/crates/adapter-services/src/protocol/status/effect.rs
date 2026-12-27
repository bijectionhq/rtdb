//! How far the write behind a refusal may have come.
//!
//! `rtdb_value::ending::WriteState::effect` alone decides which states answer `MAY_HAVE_APPLIED`. The pin register frees a
//! request's refusal-armed pins on `NOT_APPLIED` (RTDB.Core.PinSettlement `refuse`), so a wrong one lets a later applying
//! retry hold a pin that nobody keeps. Four situations leave an attempt possibly applied:
//!
//! - a Submit whose speculative basis ended: its key is unresolved at every boundary;
//! - a keyed write refused before hand-off: nothing compared its key's receipt, so an earlier attempt under the key may
//!   have applied;
//! - a lifecycle order of which this process does not know that no attempt was ever recorded, at every boundary;
//! - a mutating verb refused after hand-off with a reason that leaves the backend's outcome unknown.
//!
//! Changes reads, but an open that enrols a cursor pin changes state, so [`FeedPin`] decides the effect of what ends a feed.
//!
//! `verification/verus/refusal_effect` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use rtdb_value::ending::WriteState;

/// What the refusing process knows about earlier attempts of this lifecycle order.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: write_told
pub(crate) enum OrderKnowledge {
    Nothing,
    /// Only this attempt is known to have ordered nothing.
    ThisOne,
    Settled,
}

/// A spent fork id may name a fork that was born and later ended.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Nothing <==> spent, out is Settled <==> !spent,
))]
pub(crate) fn replay_knowledge(spent: bool) -> OrderKnowledge {
    if spent { OrderKnowledge::Nothing } else { OrderKnowledge::Settled }
}

/// An answer about a used key overrides local evidence that no attempt was recorded.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == order_settled_spec(known, decided, used),
))]
pub(crate) fn order_settled(known: OrderKnowledge, decided: bool, used: bool) -> bool {
    match known {
        OrderKnowledge::Nothing | OrderKnowledge::ThisOne => decided,
        OrderKnowledge::Settled => decided || !used,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> known is ThisOne && may_have_applied,
))]
pub(crate) fn order_unappended(known: OrderKnowledge, may_have_applied: bool) -> bool {
    matches!(known, OrderKnowledge::ThisOne) && may_have_applied
}

/// The state of the write that a refusal speaks for. `ended_submit`: a Submit refused because its basis generation ended;
/// `order_open`: a lifecycle order is refused, and what an earlier attempt at it did is not known;
/// `unknown_outcome`: the reason leaves a backend's outcome unknown.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is MaybeHeld == (ended_submit || order_open || (keyed_write && !after_handoff) || (after_handoff && mutating && unknown_outcome)),
        !(out is Committed),
))]
pub(crate) fn write_behind(
    ended_submit: bool, order_open: bool, keyed_write: bool, mutating: bool, after_handoff: bool, unknown_outcome: bool,
) -> WriteState {
    if ended_submit || order_open {
        return WriteState::MaybeHeld;
    }
    if !after_handoff {
        return if keyed_write { WriteState::MaybeHeld } else { WriteState::NotSent };
    }
    if !mutating {
        WriteState::Reads
    } else if unknown_outcome {
        WriteState::MaybeHeld
    } else {
        // The writer refused it.
        WriteState::NotSent
    }
}

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: write_told = RTDB.Core.WriteTold.orderSettled
pub(crate) open spec fn order_settled_spec(known: OrderKnowledge, decided: bool, used: bool) -> bool {
    decided || (known is Settled && !used)
}

/// Whether a refusal has to leave its write open. `RTDB.System.NotTaken.answer_settles` says what a refusal settles that does not.
// lean-link: write_told = RTDB.Core.WriteTold.leftOpen
pub(crate) open spec fn left_open(prior_use_unknown: bool, open: bool) -> bool {
    prior_use_unknown || open
}

// lean-link: write_told = RTDB.Core.WriteTold.bareReasonOpen
pub(crate) open spec fn reason_leaves_open_spec(writes: bool, handed: bool) -> bool {
    writes && handed
}

// lean-link: write_told = RTDB.Core.WriteTold.endSession
pub(crate) open spec fn ends_session_spec(detached: bool, unresolved: bool, final_retry: bool) -> bool {
    detached || (unresolved && !final_retry)
}

} // verus!

/// Whether the reason of a refusal, without the error that it tells, leaves the write open. After the hand-off of a mutating
/// verb it does, since the same reason is told of a write that was refused and of one whose later step failed.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == reason_leaves_open_spec(mutating, after_handoff)))]
pub(crate) fn reason_leaves_open(mutating: bool, after_handoff: bool) -> bool {
    mutating && after_handoff
}

/// The write behind an error. `prior_use_unknown`: the error says that an earlier use of the key cannot be excluded;
/// `open`: the verb and the reason leave open whether the write applied. Either is enough.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is MaybeHeld == left_open(prior_use_unknown, open),
        out is NotSent == !left_open(prior_use_unknown, open),
))]
pub(crate) fn behind_error(prior_use_unknown: bool, open: bool) -> WriteState {
    if prior_use_unknown || open { WriteState::MaybeHeld } else { WriteState::NotSent }
}

/// Whether the error detail of a refusal has to say that prior use of the key is unknown. A caller that reads only the
/// detail of a refused order must not take the order for undone when the refusal leaves it open.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (order && may_have_applied)))]
pub(crate) fn detail_leaves_key_open(order: bool, may_have_applied: bool) -> bool {
    order && may_have_applied
}

/// Whether a submit session ends after a refusal. `unbound`: its writer binding serves no later request;
/// `may_have_applied`: the refusal leaves open whether the request applied; `retry_is_final`: no retry of it applies.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ends_session_spec(unbound, may_have_applied, retry_is_final),
))]
pub(crate) fn ends_session(unbound: bool, may_have_applied: bool, retry_is_final: bool) -> bool {
    unbound || (may_have_applied && !retry_is_final)
}

/// The cursor pin that an open of Changes asks its writer for. The verb reads, but an open that enrols a pin changes state.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum FeedPin {
    Unasked,
    /// The writer may have enrolled the pin.
    Asked,
    /// The writer granted the pin.
    Held,
}

/// Presence alone asks for enrolment, including a request whose id is zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Asked <==> cursor is Some,
        out is Unasked <==> cursor is None,
        !(out is Held),
))]
pub(crate) fn requested_pin(cursor: Option<u64>) -> FeedPin {
    match cursor {
        Some(_) => FeedPin::Asked,
        None => FeedPin::Unasked,
    }
}

/// Owner-scoped reads do not enter the writer's enrolment path.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !owner_scoped && cursor is Some,
))]
pub(crate) fn pin_needs_write(owner_scoped: bool, cursor: Option<u64>) -> bool {
    !owner_scoped && matches!(requested_pin(cursor), FeedPin::Asked)
}

/// A registry-only read still owes the caller its dependencies on refusal.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> cover || owners > 0,
))]
pub(crate) fn has_read_evidence(cover: bool, owners: usize) -> bool {
    cover || owners != 0
}

/// The state of the pin behind a refusal that ends a change feed.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Reads == (pin is Unasked),
        out is NotSent == (pin is Asked && !unknown_outcome),
        out is MaybeHeld == (pin is Asked && unknown_outcome),
        out is Committed == (pin is Held),
))]
pub(crate) fn feed_write(pin: FeedPin, unknown_outcome: bool) -> WriteState {
    match pin {
        FeedPin::Unasked => WriteState::Reads,
        FeedPin::Asked => if unknown_outcome { WriteState::MaybeHeld } else { WriteState::NotSent },
        FeedPin::Held => WriteState::Committed,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_zero_pin_still_needs_write_authority_and_may_have_been_enrolled() {
        assert!(pin_needs_write(false, Some(0)));
        assert!(!pin_needs_write(true, Some(0)));
        assert!(!pin_needs_write(false, None));
        assert!(matches!(feed_write(requested_pin(Some(0)), true), WriteState::MaybeHeld));
        assert!(matches!(feed_write(requested_pin(None), true), WriteState::Reads));
    }

    #[test]
    fn either_cover_requires_refusal_evidence() {
        assert!(!has_read_evidence(false, 0));
        assert!(has_read_evidence(true, 0));
        assert!(has_read_evidence(false, 1));
        assert!(has_read_evidence(true, usize::MAX));
    }
}
