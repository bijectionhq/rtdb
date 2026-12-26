//! Which rows and labels a read scope reaches, and the tag that keeps the digests of two scopes apart.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
/// The tag of a scope: public, everything, or by labels.
pub(crate) open spec fn tag(everything: bool, scoped: bool) -> u8 {
    if scoped { 2 } else if everything { 1 } else { 0 }
}
}

/// Whether the first and least of some labels is there and not empty. Then none of them is empty.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (least matches Some(length) && length > 0)))]
pub(super) fn named(least: Option<usize>) -> bool {
    match least {
        Some(length) => length > 0,
        None => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (!every && !listed)))]
pub(super) fn admits_write(every: bool, listed: bool) -> bool {
    every || listed
}

/// Whether some row of a table can be out of a reader's sight.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (everything || !governed)))]
pub(super) fn restricts(everything: bool, governed: bool) -> bool {
    governed && !everything
}

/// Whether the label of a row decides if a reader sees it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (governed && scoped)))]
pub(super) fn wants_label(scoped: bool, governed: bool) -> bool {
    scoped && governed
}

/// Whether a reader sees no row of a table, whatever label the row has.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (everything || scoped || !governed)))]
pub(super) fn hides(everything: bool, scoped: bool, governed: bool) -> bool {
    governed && !everything && !scoped
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == tag(everything, scoped)))]
pub(super) fn reader_tag(everything: bool, scoped: bool) -> u8 {
    if scoped {
        2
    } else if everything {
        1
    } else {
        0
    }
}

/// Where the digest of a scope is kept. One by labels has no such place, since its digest depends on them.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> tag < 2,
    out matches Some(slot) ==> slot == tag,
))]
pub(super) fn kept_slot(tag: u8) -> Option<usize> {
    if tag < 2 { Some(tag as usize) } else { None }
}

/// The identity that a digest gives: its first half.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == digest@.subrange(0, 16)))]
pub(super) fn first_half(digest: &[u8; 32]) -> [u8; 16] {
    let half = [
        digest[0], digest[1], digest[2], digest[3], digest[4], digest[5], digest[6], digest[7],
        digest[8], digest[9], digest[10], digest[11], digest[12], digest[13], digest[14], digest[15],
    ];
    #[cfg(verus_keep_ghost)]
    proof! { assert(half@ =~= digest@.subrange(0, 16)); }
    half
}
