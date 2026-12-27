//! Whether bytes stand at their place in others: how one commitment of an audited read is found in the bytes that commit to it.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[path = "placed_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(super) mod placed_step;

/// Whether `needle` stands in `haystack` at `offset`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (offset + needle@.len() <= haystack@.len()
        && haystack@.subrange(offset as int, offset + needle@.len()) =~= needle@),
))]
pub(super) fn contains_at(haystack: &[u8], offset: u32, needle: &[u8]) -> bool {
    let start = offset as usize;
    if !placed_step::has_room(haystack.len(), start, needle.len()) { return false; }
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            start == offset, start + needle@.len() <= haystack@.len() <= usize::MAX, at <= needle@.len(),
            forall|i: int| 0 <= i < at ==> haystack@.subrange(offset as int, offset + needle@.len())[i] == #[trigger] needle@[i],
        decreases needle@.len() - at,
    ))]
    while at < needle.len() {
        #[cfg(verus_keep_ghost)]
        proof! { assert(haystack@.subrange(offset as int, offset + needle@.len())[at as int] == haystack@[start + at]); }
        if haystack[start + at] != needle[at] { return false; }
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(haystack@.subrange(offset as int, offset + needle@.len()) =~= needle@); }
    true
}
