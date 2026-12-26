//! The memory that a sort reserves for the types of its keys.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// `bytes`, if a machine word can say it.
pub open spec fn sized(bytes: int) -> Option<int> {
    if bytes <= usize::MAX { Some(bytes) } else { None }
}

/// Sixteen times what the schemas and expressions hold, and one page.
pub open spec fn workspace(bound: int) -> int { bound * 16 + 4096 }

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        Some(bytes) => sized(bound + part) == Some(bytes as int),
        None => sized(bound + part) is None,
    },
))]
pub(super) fn with_part(bound: usize, part: usize) -> Option<usize> {
    if part > usize::MAX - bound { None } else { Some(bound + part) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        Some(bytes) => sized(workspace(bound as int)) == Some(bytes as int),
        None => sized(workspace(bound as int)) is None,
    },
))]
pub(super) fn workspace_bytes(bound: usize) -> Option<usize> {
    if bound > (usize::MAX - 4096) / 16 { None } else { Some(bound * 16 + 4096) }
}
