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

/// Whether a publication's intent stands beside the manifest that it is for.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (intent ==> manifest)))]
pub(super) fn intent_stands(intent: bool, manifest: bool) -> bool {
    manifest || !intent
}

/// Keep the premises commitment and only the digest of a withheld arm.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0 == premises,
    out.1 == (if kept { None } else { Some(primary) }),
))]
pub(super) fn precomputed_fields<D>(kept: bool, premises: Option<D>, primary: D) -> (Option<D>, Option<D>) {
    if kept { (premises, None) } else { (premises, Some(primary)) }
}

/// What belongs to the kept arm is kept with it alone.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    kept ==> out == part,
    !kept ==> out is None,
))]
pub(super) fn kept_part<T>(kept: bool, part: Option<T>) -> Option<T> {
    if kept { part } else { None }
}

/// A submessage that could not be written whole leaves exactly the bytes before it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    complete ==> out == end,
    !complete ==> out == start,
))]
pub(super) fn written_end(start: usize, end: usize, complete: bool) -> usize {
    if complete { end } else { start }
}

#[cfg(test)]
#[test]
fn an_incomplete_submessage_leaves_only_the_bytes_before_it() {
    assert_eq!(written_end(5, 12, false), 5);
    assert_eq!(written_end(5, 12, true), 12);
}
