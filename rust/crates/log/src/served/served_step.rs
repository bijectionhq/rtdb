//! What a served claim needs, when the served log is opened again, and which walk a settlement goes on with.
//!
//! `verification/verus/w14_c06_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How often an open waits for the silence of the process before it, and the longest of these waits.
const SILENT_WAITS: u8 = 4;
const LONGEST_WAIT_MS: u64 = 5_000;

#[cfg(verus_keep_ghost)]
verus! {

/// A settlement still owes the log a record or a walk.
pub open spec fn owing(records: nat, walks: nat) -> bool { records + walks > 0 }

/// A position at or above the segment's base lies in the segment, so that a claim must stand for it.
pub open spec fn unended(position: u64, base: u64) -> bool { base <= position }

}

/// Whether a reader's position needs a claim. One below the base of the segment lies on sealed predecessors.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == unended(position, base)))]
pub(super) fn needs_claim(position: u64, base: u64) -> bool { position >= base }

/// Whether a reader stops serving a position: `own` says that this process keeps the claim, and `leased` that the lease of
/// another node's answer still runs.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == !(own || leased)))]
pub(super) fn standing_lapsed(own: bool, leased: bool) -> bool { !own && !leased }

/// Whether two names are of one segment.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (named == asked)))]
pub(super) fn same_segment(named: u128, asked: u128) -> bool { named == asked }

/// Whether a refusal leaves a break that the settler has to end.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (refused && broken)))]
pub(super) fn left_to_settler(refused: bool, broken: bool) -> bool { refused && broken }

/// Whether an open or an append that is dropped was cancelled, so that nobody else opens the log again.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == !judged))]
pub(super) fn cancelled(judged: bool) -> bool { !judged }

/// Whether a settlement still owes the log something.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == owing(records as nat, walks as nat)))]
pub(super) fn owes(records: usize, walks: usize) -> bool { records != 0 || walks != 0 }

/// Whether a pass of the settler takes the log: for the records it owes, and also for a break alone.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (broken || owing(records as nat, 0))))]
pub(super) fn takes_log(broken: bool, records: usize) -> bool { broken || records != 0 }

/// Whether an open or a terminal seal waits once more for the previous process to fall silent.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (waited < 4)))]
pub(crate) fn waits_again(waited: u8) -> bool { waited < SILENT_WAITS }

/// How long to wait when `remaining_ms` of the silence are left.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        1 <= out <= 5_000,
        remaining_ms < 5_000 ==> out == remaining_ms + 1,
        remaining_ms >= 5_000 ==> out == 5_000,
))]
pub(crate) fn silent_wait_ms(remaining_ms: u64) -> u64 {
    if remaining_ms < LONGEST_WAIT_MS { remaining_ms + 1 } else { LONGEST_WAIT_MS }
}

/// The first 16 bytes of a digest, which name a node's own database.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires digest@.len() >= 16,
    ensures out@ =~= digest@.subrange(0, 16),
))]
#[allow(clippy::indexing_slicing, reason = "Both hold 16 bytes or more, and `at` stays below 16.")]
pub(super) fn database_bytes(digest: &[u8]) -> [u8; 16] {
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
