//! Whether an object is the one its catalog entry records, by the digest of the bytes the store returned for it.
//!
//! `verification/verus/event_page` mounts this file. A reader that streams an object uses what it read only when this
//! answers true, so what is built from the object is built from the published bytes.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether `read` is the digest `published` records.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (published@ =~= read@),
))]
pub fn digest_is(published: &[u8; 32], read: &[u8; 32]) -> bool {
    let mut at: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= 32,
            forall|byte: int| 0 <= byte < at ==> #[trigger] published@[byte] == read@[byte],
        decreases 32 - at,
    ))]
    while at < 32 {
        if published[at] != read[at] { return false; }
        at += 1;
    }
    true
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_digest_is_compared_whole() {
        let published = [7; 32];
        assert!(digest_is(&published, &published));
        for byte in 0..32 {
            let mut read = published;
            read[byte] ^= 1;
            assert!(!digest_is(&published, &read));
        }
    }
}
