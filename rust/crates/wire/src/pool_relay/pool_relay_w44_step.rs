//! Directory membership uses the same full-path comparison as relay routing.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

use super::pool_relay_step::same_path;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(crate) open spec fn listed(directory: Seq<&[u8]>, path: Seq<u8>) -> bool {
    exists|i: int| 0 <= i < directory.len() && (#[trigger] directory[i])@ == path
}

}

#[allow(clippy::indexing_slicing, reason = "The loop guard bounds the directory index.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> listed(directory@, path@),
))]
pub(super) fn in_directory(directory: &[&[u8]], path: &[u8]) -> bool {
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= directory.len(),
            forall|i: int| 0 <= i < at ==> (#[trigger] directory@[i])@ != path@,
        decreases directory.len() - at,
    ))]
    while at < directory.len() {
        if same_path(directory[at], path) { return true; }
        at += 1;
    }
    false
}
