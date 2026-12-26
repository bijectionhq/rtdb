//! What the parts of a durable Submit frame may say together.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Why a frame without an effect is still ordered.
#[derive(Clone, Copy)]
pub(super) enum Ordered {
    /// It has an effect, so it says nothing.
    ByEffect,
    ProcedureDenial,
    Reaction,
    /// Nothing gives it a place in the order.
    Unfounded,
}

#[cfg(verus_keep_ghost)]
verus! {

/// Each ordinal is higher than every one before it.
pub(super) open spec fn rising(ordinals: Seq<u32>) -> bool {
    forall|i: int, j: int| 0 <= i < j < ordinals.len() ==> #[trigger] ordinals[i] < #[trigger] ordinals[j]
}

/// No ordinal is lower than one before it.
pub(super) open spec fn climbing(ordinals: Seq<u32>) -> bool {
    forall|i: int, j: int| 0 <= i < j < ordinals.len() ==> #[trigger] ordinals[i] <= #[trigger] ordinals[j]
}

/// Each ordinal is its own place.
pub(super) open spec fn dense(ordinals: Seq<u32>) -> bool {
    forall|i: int| 0 <= i < ordinals.len() ==> #[trigger] ordinals[i] == i
}

/// Why a frame is ordered. `bare` says that a denial comes with no operation and no write.
pub(super) open spec fn founded(denial: bool, bare: bool, needs: bool, reacts: bool) -> Ordered {
    if denial && !bare {
        Ordered::Unfounded
    } else if !needs {
        Ordered::ByEffect
    } else if denial {
        Ordered::ProcedureDenial
    } else if reacts {
        Ordered::Reaction
    } else {
        Ordered::Unfounded
    }
}

}

/// Whether every ordinal is higher than the one before it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> rising(ordinals@),
))]
pub(super) fn rises(ordinals: &[u32]) -> bool {
    if ordinals.is_empty() {
        return true;
    }
    let mut at = 1;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            1 <= at <= ordinals@.len(),
            forall|i: int, j: int| 0 <= i < j < at ==> #[trigger] ordinals@[i] < #[trigger] ordinals@[j],
        decreases ordinals@.len() - at,
    ))]
    while at < ordinals.len() {
        if ordinals[at - 1] >= ordinals[at] {
            return false;
        }
        at += 1;
    }
    true
}

/// Whether no ordinal is lower than the one before it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> climbing(ordinals@),
))]
pub(super) fn never_falls(ordinals: &[u32]) -> bool {
    if ordinals.is_empty() {
        return true;
    }
    let mut at = 1;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            1 <= at <= ordinals@.len(),
            forall|i: int, j: int| 0 <= i < j < at ==> #[trigger] ordinals@[i] <= #[trigger] ordinals@[j],
        decreases ordinals@.len() - at,
    ))]
    while at < ordinals.len() {
        if ordinals[at - 1] > ordinals[at] {
            return false;
        }
        at += 1;
    }
    true
}

/// Whether the ordinals count from zero without a gap.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> dense(ordinals@),
))]
pub(super) fn counts_up(ordinals: &[u32]) -> bool {
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= ordinals@.len(),
            forall|i: int| 0 <= i < at ==> #[trigger] ordinals@[i] == i,
        decreases ordinals@.len() - at,
    ))]
    while at < ordinals.len() {
        if ordinals[at] as usize != at {
            return false;
        }
        at += 1;
    }
    true
}

/// Whether adds of the conditions may stand: only the primary branch has any, and only beside a write.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (adds > 0 && (!primary || writes == 0)),
))]
pub(super) fn condition_adds_stand(adds: usize, primary: bool, writes: usize) -> bool {
    adds == 0 || (primary && writes != 0)
}

/// Whether cancelled deadlines may stand: a write ended them, and each ended another address.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> ((cancelled > 0 ==> writes > 0) && addresses == cancelled),
))]
pub(super) fn cancelled_stand(cancelled: usize, writes: usize, addresses: usize) -> bool {
    (cancelled == 0 || writes != 0) && addresses == cancelled
}

/// Whether a deadline that a write ended was armed: it had an event, at a time that a deadline can have.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (nil_event || !valid_time),
))]
pub(super) fn was_armed(nil_event: bool, valid_time: bool) -> bool {
    !nil_event && valid_time
}

/// Whether the outcome of an applied batch holds nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (writes == 0 && adds == 0 && deadlines == 0 && erasures == 0 && denials == 0),
))]
pub(super) fn is_effectless(writes: usize, adds: usize, deadlines: usize, erasures: usize, denials: usize) -> bool {
    writes == 0 && adds == 0 && deadlines == 0 && erasures == 0 && denials == 0
}

/// Whether a frame has to say why it is ordered: it applied nothing, and nothing beside the outcome is bound to it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (!effectless || manifest || metadata || fences),
))]
pub(super) fn needs_order(effectless: bool, manifest: bool, metadata: bool, fences: bool) -> bool {
    effectless && !manifest && !metadata && !fences
}

/// Why a frame is ordered, where `denial` says that its alternative denies a procedure and `reacts` that it edits a reaction.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == founded(denial, ops == 0 && writes == 0, needs, reacts),
))]
pub(super) fn order_of(denial: bool, ops: usize, writes: usize, needs: bool, reacts: bool) -> Ordered {
    if denial && (ops != 0 || writes != 0) {
        return Ordered::Unfounded;
    }
    if !needs {
        return Ordered::ByEffect;
    }
    if denial {
        Ordered::ProcedureDenial
    } else if reacts {
        Ordered::Reaction
    } else {
        Ordered::Unfounded
    }
}

/// Whether what a frame says of its order stands: it says so exactly where it has to, and only an alternative denies.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (needs == stated && (denies ==> alternative)),
))]
pub(super) fn order_stands(needs: bool, stated: bool, denies: bool, alternative: bool) -> bool {
    needs == stated && (!denies || alternative)
}

/// Whether the companions of an outcome may stand. A refusal has neither metadata nor fences, and `fences` says whether those
/// that are stated are in order.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> ((metadata && !applied) || (fences matches Some(sorted) && !(applied && sorted))),
))]
pub(super) fn companions_stand(metadata: bool, fences: Option<bool>, applied: bool) -> bool {
    match fences {
        Some(sorted) => applied && sorted,
        None => !metadata || applied,
    }
}

/// Whether bounds that were reclaimed may stand: only a denial by a bound reports any.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (bounds > 0 && !denied),
))]
pub(super) fn bounds_stand(bounds: usize, denied: bool) -> bool {
    bounds == 0 || denied
}

/// Whether a publication may be recorded at `position`: it settles, and the position is after its predecessor.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (settles && position > through),
))]
pub(super) fn may_publish(position: u64, through: u64, settles: bool) -> bool {
    settles && through < position
}
