//! What the parts of a recorded submission say of each other. A record whose parts disagree does not open.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A withheld arm has only its digest. Blinding belongs to retained operations.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (primary == !kept && (blinded ==> kept)),
))]
pub(super) fn arm_fields(kept: bool, primary: bool, blinded: bool) -> bool {
    if kept { !primary } else { primary && !blinded }
}

/// A retained arm must account for its fence lineage and its binding marker.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (lineage && (named == writes_binding)),
))]
pub(super) fn arm_writes(lineage: bool, named: bool, writes_binding: bool) -> bool {
    lineage && named == writes_binding
}

/// Whether a record names an actor exactly where its fences need one, and a lineage where the batch writes a fence.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (actor == needs_actor && (writes_fence ==> lineage)),
))]
pub(super) fn fences_named(actor: bool, needs_actor: bool, writes_fence: bool, lineage: bool) -> bool {
    actor == needs_actor && (lineage || !writes_fence)
}

/// Whether a publication's intent stands beside the manifest that it is for.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (intent ==> manifest)))]
pub(super) fn intent_stands(intent: bool, manifest: bool) -> bool {
    manifest || !intent
}

/// Whether a record keeps the actor of its fences. The counters of a withheld arm took no add, so only the kept arm's need it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (!lineage && !counts)))]
pub(super) fn keeps_actor(lineage: bool, counts: bool) -> bool {
    lineage || counts
}

/// Whether an erase's custody may stand. An ordinary request takes none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (custody ==> typed)))]
pub(super) fn custody_stands(custody: bool, typed: bool) -> bool {
    typed || !custody
}
