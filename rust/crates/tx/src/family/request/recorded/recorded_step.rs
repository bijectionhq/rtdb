//! What the parts of a recorded submission say of each other. A record whose parts disagree does not open.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The primary arm is kept and nothing was withheld, so what the kept arm says is all that the submission says.
pub open spec fn whole(primary: bool, withheld: bool) -> bool { primary && !withheld }

/// Whether a submission had a second arm, which a record keeps or commits to.
pub open spec fn second(committed: bool, kept: bool) -> bool { committed || kept }

}

/// Whether a record names an actor exactly where its fences need one, and a lineage where the kept arm writes a fence.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (actor == needs_actor && (writes_fence ==> lineage)),
))]
pub(super) fn fences_named(actor: bool, needs_actor: bool, writes_fence: bool, lineage: bool) -> bool {
    actor == needs_actor && (lineage || !writes_fence)
}

/// Whether the lineage may stand. It may be for a fence that a withheld arm writes. With no arm withheld it is the kept arm's.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (whole(primary, withheld) ==> matches_writes)))]
pub(super) fn lineage_stands(primary: bool, withheld: bool, matches_writes: bool) -> bool {
    !primary || withheld || matches_writes
}

/// Whether a publication's intent stands beside the manifest that it is for.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (intent ==> manifest)))]
pub(super) fn intent_stands(intent: bool, manifest: bool) -> bool {
    manifest || !intent
}

/// Whether a submission had an alternative arm.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> second(committed, kept)))]
pub(super) fn has_second(committed: bool, kept: bool) -> bool {
    committed || kept
}

/// Whether the premises are committed to where they must be: an alternative has a condition, which they hold.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (alternative ==> premises)))]
pub(super) fn condition_committed(alternative: bool, premises: bool) -> bool {
    premises || !alternative
}

/// Whether the adds of a condition may stand: only beside a kept primary arm whose alternative was withheld.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (adds > 0 ==> primary && withheld)))]
pub(super) fn adds_stand(adds: usize, primary: bool, withheld: bool) -> bool {
    adds == 0 || (primary && withheld)
}

/// Whether what selects the alternative arm stands beside that arm: a fit, or the denial of a procedure.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (fit || denies ==> alternative)))]
pub(super) fn selection_stands(fit: bool, denies: bool, alternative: bool) -> bool {
    alternative || (!fit && !denies)
}

/// Whether a record keeps the whole submission: it applied the primary arm, and committed to nothing else.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (applied && !premises && !alternative)))]
pub(super) fn keeps_whole(applied: bool, premises: bool, alternative: bool) -> bool {
    applied && !premises && !alternative
}

/// Whether an applied arm did nothing but its operations.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (applied && adds == 0)))]
pub(super) fn applied_alone(applied: bool, adds: usize) -> bool {
    applied && adds == 0
}

/// Whether a record keeps the actor of its fences. The counters of a withheld arm took no add, so only the kept arm's need it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (!lineage && !counts)))]
pub(super) fn keeps_actor(lineage: bool, counts: bool) -> bool {
    lineage || counts
}

/// Whether the kept arm is the denial of a procedure. Only the alternative one can be.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out ==> alternative, alternative ==> out == procedure))]
pub(super) fn denies(alternative: bool, procedure: bool) -> bool {
    alternative && procedure
}

/// Whether an erase's custody may stand. An ordinary request takes none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (custody ==> typed)))]
pub(super) fn custody_stands(custody: bool, typed: bool) -> bool {
    typed || !custody
}
