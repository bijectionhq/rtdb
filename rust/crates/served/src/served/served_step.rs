//! The database identifier of a node’s served journal, and what a replay of the journal accepts.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether the durable root is the one that the journal was `born` on. No journal is folded, so its root lies before the
/// first row.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (born && through == 0),
))]
pub fn stands_on_birth(born: bool, through: u64) -> bool { born && through == 0 }

/// Whether the row at `at` is the one after `seen`, under the cut of its own position.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (at == seen + 1 && same_cut),
))]
pub fn follows(seen: u64, at: u64, same_cut: bool) -> bool { seen < u64::MAX && at == seen + 1 && same_cut }

/// Whether what was read, or committed, ends exactly at `through`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> last == through,
))]
pub fn reaches(last: u64, through: u64) -> bool { last == through }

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
