//! Whether a page is the one its published directory records.
//!
//! `verification/verus/event_page` mounts this file. `RTDB.Read.PageBytes.read_is_written_or_refused` takes the answer: a
//! page is decoded only when the digest of its bytes is the published one.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether `published` records `read` for `page`. A page past its end is recorded nowhere.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (page < published@.len() && published@[page as int]@ =~= read@),
))]
pub fn frame_is(published: &[[u8; 32]], page: usize, read: &[u8; 32]) -> bool {
    if page >= published.len() { return false; }
    let held = &published[page];
    let mut at: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            page < published@.len(), *held == published@[page as int], at <= 32,
            forall|byte: int| 0 <= byte < at ==> #[trigger] held@[byte] == read@[byte],
        decreases 32 - at,
    ))]
    while at < 32 {
        if held[at] != read[at] { return false; }
        at += 1;
    }
    true
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn only_the_recorded_digest_of_the_same_page_is_admitted() {
        let published = [[1; 32], [2; 32]];
        assert!(frame_is(&published, 1, &[2; 32]));
        assert!(!frame_is(&published, 0, &[2; 32]));
        assert!(!frame_is(&published, 2, &[2; 32]));
        let mut last = [2; 32];
        last[31] ^= 1;
        assert!(!frame_is(&published, 1, &last));
    }
}
