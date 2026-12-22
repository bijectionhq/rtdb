//! The decision every catalog page decoder ends with: stored bytes name a page only when they are exactly the encoding of
//! the page they decode to.
//! Bincode alone reads a page from a prefix of its input and takes map keys in any order, so without it several byte
//! strings would decode to one page.
//! With it, the decoder accepts exactly the encodings (`RTDB.Format.Canonical.checked_iff`, given only that bincode
//! decodes what it encoded).

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether `stored` is exactly `encoded`, the encoding of the page `stored` decoded to.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (stored@ == encoded@)))]
pub(crate) fn is_encoding(stored: &[u8], encoded: &[u8]) -> bool {
    if stored.len() != encoded.len() {
        #[cfg(verus_keep_ghost)]
        proof! { assert(stored@.len() != encoded@.len()); }
        return false;
    }
    let mut at: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            stored@.len() == encoded@.len(), at <= stored@.len(),
            forall|k: int| 0 <= k < at ==> stored@[k] == encoded@[k],
        decreases stored@.len() - at,
    ))]
    while at < stored.len() {
        if stored[at] != encoded[at] {
            #[cfg(verus_keep_ghost)]
            proof! { assert(stored@[at as int] != encoded@[at as int]); }
            return false;
        }
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(stored@ =~= encoded@); }
    true
}
