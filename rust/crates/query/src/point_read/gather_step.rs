//! What the gathering of point rows charges for, when it reads a file, and whether a stored row is the one that was resolved.
//!
//! `verification/verus/w26_c04_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The bytes that the lists of so many rows take, before a count is too large to hold.
pub(super) open spec fn workspace(rows: int) -> int { 4096 + 768 * rows }

/// The stored row is the one that was resolved: a put of its version, and of its origin where the resolved row tells one.
pub(super) open spec fn is_resolved(same_version: bool, put: bool, same_origin: Option<bool>) -> bool {
    same_version && put && same_origin != Some(false)
}

}

/// The bytes that the gathering charges for its lists. A count that is too large stays too large.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (if workspace(rows as int) <= usize::MAX { workspace(rows as int) } else { usize::MAX as int }),
))]
pub(super) fn scratch_bytes(rows: usize) -> usize {
    let bytes = 4096u128 + 768u128 * (rows as u128);
    if bytes <= usize::MAX as u128 { bytes as usize } else { usize::MAX }
}

/// Whether the file is read. `kept` says that pages of an earlier read were taken first, and `missing` counts those that are
/// left. Without kept pages the file is read whatever is asked of it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (!kept || missing > 0),
))]
pub(super) fn reads_file(kept: bool, missing: usize) -> bool {
    !kept || missing != 0
}

/// Whether the origin of the stored row is read: only where it can still decide.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (told && is_resolved(same_version, put, None)),
))]
pub(super) fn reads_origin(same_version: bool, put: bool, told: bool) -> bool {
    same_version && put && told
}

/// Whether the stored row is the one that was resolved. `same_origin` is none where the origin was not read.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> is_resolved(same_version, put, same_origin),
))]
pub(super) fn names_row(same_version: bool, put: bool, same_origin: Option<bool>) -> bool {
    match same_origin {
        Some(same_origin) => same_version && put && same_origin,
        None => same_version && put,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn a_workspace_too_large_to_count_is_charged_as_the_most_that_a_count_holds() {
    assert_eq!((scratch_bytes(0), scratch_bytes(2)), (4096, 5632));
    let most = (usize::MAX - 4096) / 768;
    assert_eq!(scratch_bytes(most), 4096 + 768 * most);
    assert_eq!((scratch_bytes(most + 1), scratch_bytes(usize::MAX)), (usize::MAX, usize::MAX));
}
