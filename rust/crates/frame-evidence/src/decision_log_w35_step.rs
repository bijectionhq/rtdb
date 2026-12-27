//! Which append a claim can stand for, and which batch shows the tip that it proposed.
//!
//! `verification/verus/w35_c07_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// `sequence` after `more` further decisions, where the counter holds it.
pub(super) open spec fn advanced(sequence: u64, more: u64) -> Option<u64> {
    if sequence + more <= u64::MAX { Some((sequence + more) as u64) } else { None }
}

/// How far `last` is behind `base`, where it is not before it.
pub(super) open spec fn behind(last: u64, base: u64) -> Option<u64> {
    if base <= last { Some((last - base) as u64) } else { None }
}

}

/// Whether an append at `at` can be claimed: it is behind the genesis, and its last frame is a decision of that segment.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> base < at && same_segment && decides))]
pub(super) fn is_claimable(at: u64, base: u64, same_segment: bool, decides: bool) -> bool {
    at > base && same_segment && decides
}

/// The sequence behind `more` further decisions. `None` where the counter is used up.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == advanced(sequence, more)))]
pub(super) fn sequence_after(sequence: u64, more: u64) -> Option<u64> {
    if more <= u64::MAX - sequence { Some(sequence + more) } else { None }
}

/// How many positions the segment has up to `last`. `None` where `last` is before its genesis.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == behind(last, base)))]
pub(super) fn positions_to(last: u64, base: u64) -> Option<u64> {
    if base <= last { Some(last - base) } else { None }
}

/// Whether a batch shows the claimed tip: it holds the claimed decision, and its opening leads to the claimed sequence.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> same_commitment && advanced(opening, count) == Some(claimed),
))]
pub(super) fn shows_tip(same_commitment: bool, opening: u64, count: u64, claimed: u64) -> bool {
    match sequence_after(opening, count) {
        Some(reached) => same_commitment && reached == claimed,
        None => false,
    }
}
