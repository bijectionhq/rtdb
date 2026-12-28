//! What the parts of a durable Submit frame may say together.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// Each ordinal is higher than every one before it.
pub(super) open spec fn rising(ordinals: Seq<u32>) -> bool {
    forall|i: int, j: int| 0 <= i < j < ordinals.len() ==> #[trigger] ordinals[i] < #[trigger] ordinals[j]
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

/// Whether the outcome of an applied batch holds nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (writes == 0 && adds == 0 && erasures == 0),
))]
pub(super) fn is_effectless(writes: usize, adds: usize, erasures: usize) -> bool {
    writes == 0 && adds == 0 && erasures == 0
}

/// Whether a frame has to say why it is ordered: it applied nothing, and nothing beside the outcome is bound to it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (!effectless || manifest || metadata),
))]
pub(super) fn needs_order(effectless: bool, manifest: bool, metadata: bool) -> bool {
    effectless && !manifest && !metadata
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (metadata && !applied),
))]
pub(super) fn companions_stand(metadata: bool, applied: bool) -> bool {
    !metadata || applied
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
