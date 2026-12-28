//! Exclusive member-account pages and the register keys they accept.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

const DEFAULT_PAGE_SIZE: u32 = 100;
pub(crate) const MAX_PAGE_SIZE: u32 = 256;

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn size(limit: u32) -> u32 {
    if limit == 0 { 100 } else { limit }
}

pub(crate) open spec fn page(limit: u32) -> Option<usize> {
    if limit <= 256 { Some(size(limit) as usize) } else { None }
}

pub(crate) open spec fn prefixed(key: Seq<u8>, prefix: Seq<u8>) -> bool {
    prefix.len() <= key.len() &&
        forall|i: int| 0 <= i < prefix.len() ==> #[trigger] key[i] == prefix[i]
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (limit <= 256),
))]
pub(crate) fn within_limit(limit: u32) -> bool {
    limit <= MAX_PAGE_SIZE
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == size(limit),
))]
pub(crate) fn requested_size(limit: u32) -> u32 {
    if limit == 0 { DEFAULT_PAGE_SIZE } else { limit }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == page(limit),
))]
pub(crate) fn page_limit(limit: u32) -> Option<usize> {
    if within_limit(limit) { Some(requested_size(limit) as usize) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (prefix_len <= key_len),
))]
pub(crate) fn prefix_fits(key_len: usize, prefix_len: usize) -> bool {
    prefix_len <= key_len
}

#[allow(clippy::indexing_slicing, reason = "The loop bounds the index by both slice lengths.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> prefixed(key@, prefix@),
))]
pub(crate) fn has_prefix(key: &[u8], prefix: &[u8]) -> bool {
    if !prefix_fits(key.len(), prefix.len()) { return false; }
    let mut i = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= prefix@.len() <= key@.len(),
            forall|j: int| 0 <= j < i ==> #[trigger] key@[j] == prefix@[j],
        decreases prefix@.len() - i,
    ))]
    while i < prefix.len() {
        if key[i] != prefix[i] {
            #[cfg(verus_keep_ghost)]
            proof! { assert(key@[i as int] != prefix@[i as int]); }
            return false;
        }
        i += 1;
    }
    true
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if prefixed(key@, prefix@) { Some(prefix@.len() as usize) } else { None },
))]
pub(crate) fn suffix_start(key: &[u8], prefix: &[u8]) -> Option<usize> {
    if has_prefix(key, prefix) { Some(prefix.len()) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !home,
))]
pub(crate) fn member_account(home: bool) -> bool {
    !home
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if home { None } else { Some(account) },
))]
pub(crate) fn listed<T>(account: T, home: bool) -> Option<T> {
    if member_account(home) { Some(account) } else { None }
}
