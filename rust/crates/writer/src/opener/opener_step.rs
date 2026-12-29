//! Whether a directory answers for a receipt, the skew that a member's reads allow, and the sizes of a placed node.
//!
//! `verification/verus/w14_c06_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The sizes that every placed node uses.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Sizes {
    pub unpublished_bytes: u64,
    pub staging_stock_bytes: u64,
    pub buffer_bytes: usize,
    pub flush_max_age_secs: u64,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The larger of the allowance in force and a ceiling that a lineage used.
pub open spec fn widest(current: Option<u128>, ceiling: u128) -> u128 {
    match current {
        Some(skew) => if skew < ceiling { ceiling } else { skew },
        None => ceiling,
    }
}

}

/// The sizes of a placed node: a quarter of what may stay unpublished may wait in staging.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.unpublished_bytes == 256 * 1024 * 1024,
        4 * out.staging_stock_bytes == out.unpublished_bytes,
        out.buffer_bytes == out.unpublished_bytes,
        out.flush_max_age_secs == 60,
))]
pub(super) fn placed_sizes() -> Sizes {
    Sizes {
        unpublished_bytes: 268_435_456,
        staging_stock_bytes: 67_108_864,
        buffer_bytes: 268_435_456,
        flush_max_age_secs: 60,
    }
}

/// Whether a ceiling of a member's lineage, in nanoseconds, replaces the skew allowance found so far.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out ==> widest(current, ceiling) == ceiling,
        !out ==> current == Some(widest(current, ceiling)),
))]
pub(super) fn raises_skew(current: Option<u128>, ceiling: u128) -> bool {
    match current {
        Some(skew) => skew < ceiling,
        None => true,
    }
}

/// Whether a directory answers for a key by itself. A placed database keeps its receipts at the place of each key.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == !placed))]
pub(super) fn answers_receipts(placed: bool) -> bool { !placed }

/// Whether the birth of a child arms the erase job of an issuer: where `erased` ledger objects of it are listed.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (erased > 0)))]
pub(super) fn arms_erase(erased: usize) -> bool { erased != 0 }
