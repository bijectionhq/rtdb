//! What a served claim needs, when the served log is opened again, and which walk a settlement goes on with.
//!
//! `verification/verus/w14_c06_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The number of waits for one opening or terminal seal.
const SILENT_WAITS: u8 = 4;

#[cfg(verus_keep_ghost)]
verus! {

/// A settlement still owes the log a record or a walk.
pub open spec fn owing(records: nat, walks: nat) -> bool { records + walks > 0 }

/// A position at or above the segment's base lies in the segment, so that a claim must stand for it.
pub open spec fn unended(position: u64, base: u64) -> bool { base <= position }

}

/// Whether a reader's position needs a claim. One below the base of the segment lies on sealed predecessors.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == unended(position, base)))]
pub fn needs_claim(position: u64, base: u64) -> bool { position >= base }

/// Only an installed writer lets a turn use the ledger without a fresh fenced replay.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> *writer is None))]
pub(super) fn needs_replay<T>(writer: &Option<T>) -> bool { writer.is_none() }

/// Whether a reader stops serving a position: `own` says that this process keeps the claim, and `leased` that the lease of
/// another node's answer still runs.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == !(own || leased)))]
pub fn standing_lapsed(own: bool, leased: bool) -> bool { !own && !leased }

/// Whether two names are of one segment.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (named == asked)))]
pub fn same_segment(named: u128, asked: u128) -> bool { named == asked }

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
pub fn waits_again(waited: u8) -> bool { waited < SILENT_WAITS }

/// The count after accepting one more silence wait, or none when the opener must return the refusal.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> waited < 4,
        out matches Some(next) ==> next == waited + 1,
))]
pub(super) fn next_wait(waited: u8) -> Option<u8> {
    if waits_again(waited) { Some(waited + 1) } else { None }
}

/// How long one opening or terminal seal sleeps in all: `SILENT_WAITS` whole intervals of `full_us`, the interval that
/// Logkeeper asks for after a keeper heard the former writer just now.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == 4 * full_us))]
pub(super) fn wait_budget(full_us: u64) -> u128 { full_us as u128 * 4 }

/// A retry must fit the entire interval supplied by Logkeeper.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (spent + wait <= budget)))]
pub(super) fn fits_wait_budget(spent: u128, wait: u128, budget: u128) -> bool {
    spent <= budget && wait <= budget - spent
}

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
