//! How the marker of a retirement is told.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The version of a retirement's marker, where the marker's own position does not say it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> version == marker,
        out matches Some(told) ==> told == version,
))]
pub(super) fn marker_version(marker: u64, version: u64) -> Option<u64> {
    if version == marker { None } else { Some(version) }
}

/// A challenged lineage observation always needs a signature.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    !out <==> (challenged && !signs),
))]
pub(super) fn can_seal_retained(challenged: bool, signs: bool) -> bool {
    !challenged || signs
}
