#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn reads_images_spec(selection: bool, row_scope: bool) -> bool {
    !(!selection && !row_scope)
}

pub(super) open spec fn recheck_group_spec(moving: bool, kept: bool) -> bool {
    !(!moving || !kept)
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == reads_images_spec(selection, row_scope),
))]
pub(super) fn reads_images(selection: bool, row_scope: bool) -> bool {
    selection || row_scope
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == recheck_group_spec(moving, kept),
))]
pub(super) fn recheck_group(moving: bool, kept: bool) -> bool {
    moving && kept
}

/// What tells whether a learned router changed since a witness.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum RouterEvidence {
    /// The witness read no learned router, or the database keeps none.
    Unrouted,
    /// A mask is not resolved, so the router rows cannot be trusted.
    Unresolved,
    /// The lifecycle and calibration rows.
    Rows,
}

/// Only a witness that read a learned router asks for evidence, and an unresolved mask comes before any row.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Unrouted <==> !learned || !lifecycle,
        out is Unresolved <==> learned && lifecycle && unresolved,
))]
pub(super) fn router_evidence(learned: bool, lifecycle: bool, unresolved: bool) -> RouterEvidence {
    if !learned || !lifecycle { return RouterEvidence::Unrouted; }
    if unresolved { RouterEvidence::Unresolved } else { RouterEvidence::Rows }
}

/// Whether the text epochs of a table count all that a reader can see. An inherited mask hides rows without an epoch of its own.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> !statistics || (inherited && masked),
))]
pub(super) fn epochs_count(statistics: bool, inherited: bool, masked: bool) -> bool {
    statistics && !(inherited && masked)
}

/// Whether the end of a row is judged. A changed witness already ended, and a table without expiry ends no row.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> !expires || !unchanged,
))]
pub(super) fn judges_ends(expires: bool, unchanged: bool) -> bool {
    expires && unchanged
}

/// The earlier of two positions, of which each can be missing.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> held is None && next is None,
        out is Some ==> out == held || out == next,
        held is Some && out is Some ==> out->0 <= held->0,
        next is Some && out is Some ==> out->0 <= next->0,
))]
pub(super) fn earliest(held: Option<u64>, next: Option<u64>) -> Option<u64> {
    match (held, next) {
        (Some(a), Some(b)) => if b < a { Some(b) } else { Some(a) },
        (Some(a), None) => Some(a),
        (None, other) => other,
    }
}
