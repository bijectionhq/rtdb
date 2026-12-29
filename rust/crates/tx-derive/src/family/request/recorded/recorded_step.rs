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

