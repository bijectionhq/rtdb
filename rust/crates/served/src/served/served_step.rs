//! The database identifier of a node’s served journal.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The first 16 bytes of a digest, which name a node's own database.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires digest@.len() >= 16,
    ensures out@ =~= digest@.subrange(0, 16),
))]
#[allow(clippy::indexing_slicing, reason = "Both hold 16 bytes or more, and `at` stays below 16.")]
pub fn database_bytes(digest: &[u8]) -> [u8; 16] {
    let mut id = [0u8; 16];
    let mut at: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= 16, digest@.len() >= 16,
            forall|i: int| 0 <= i < at ==> #[trigger] id@[i] == digest@[i],
        decreases 16 - at,
    ))]
    while at < 16 {
        id[at] = digest[at];
        at += 1;
    }
    id
}
