//! Versions and bytes of the records beside a head.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn published(last_seal: u64) -> Option<u64> {
    if last_seal == 0 { None } else { Some((last_seal - 1) as u64) }
}
}

/// The head version that the last seal was made over. No seal was ever made at zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == published(last_seal),
))]
pub(crate) fn published_version(last_seal: u64) -> Option<u64> {
    if last_seal == 0 { None } else { Some(last_seal - 1) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (stored@ == wanted@),
))]
pub(crate) fn same_bytes(stored: &[u8], wanted: &[u8]) -> bool {
    if stored.len() != wanted.len() {
        return false;
    }
    let mut left = stored.len();
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            left <= stored@.len(),
            stored@.len() == wanted@.len(),
            forall|i: int| left <= i < stored@.len() ==> #[trigger] stored@[i] == wanted@[i],
        decreases left,
    ))]
    while left > 0 {
        left -= 1;
        if stored[left] != wanted[left] {
            return false;
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(stored@ =~= wanted@); }
    true
}

/// A record is its tag and then its body.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires tag@.len() + body@.len() <= usize::MAX,
    ensures out@ == tag@ + body@,
))]
pub(crate) fn tagged_record(tag: &[u8], body: &[u8]) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(tag.len() + body.len());
    bytes.extend_from_slice(tag);
    bytes.extend_from_slice(body);
    bytes
}

/// Whether the drafts are written again: a new one came, or old ones were let go.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (first || retired),
))]
pub(crate) fn drafts_changed(first: bool, retired: bool) -> bool {
    first || retired
}
