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

/// Configured accounts have no local signing authority when roots could not be observed.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match observed { Ok(roots) => out == Some(roots), Err(_) => out is None },
))]
pub(super) fn signing_roots<R, E>(observed: Result<R, E>) -> Option<R> {
    match observed { Ok(roots) => Some(roots), Err(_) => None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> result == Ok::<bool, E>(true),
))]
pub(super) fn footprint_covered<E>(result: Result<bool, E>) -> bool {
    matches!(result, Ok(true))
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn footprint_needs_positive_rights() {
    assert!(footprint_covered::<()>(Ok(true)));
    assert!(!footprint_covered::<()>(Ok(false)));
    assert!(!footprint_covered(Err(())));
    assert_eq!(signing_roots::<u8, _>(Err(())), None);
}
