#![allow(unexpected_cfgs)]

//! The top-page subspace uses two tag bits. The name alone loses those
//! bits of an oversized cut, so readers must check the inverse as well.

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(super) const TOP_PAGE_SEQ: u64 = 0xc000_0000_0000_0000;

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out >= 0xc000_0000_0000_0000u64,
        through < 0x4000_0000_0000_0000u64 ==> out as int == 0xc000_0000_0000_0000u64 + through,
))]
pub(super) fn sequence(through: u64) -> u64 {
    let seq = TOP_PAGE_SEQ | through;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(seq >= TOP_PAGE_SEQ) by (bit_vector)
            requires seq == (TOP_PAGE_SEQ | through);
        assert(through < 0x4000_0000_0000_0000u64 ==> seq == TOP_PAGE_SEQ + through) by (bit_vector)
            requires seq == (TOP_PAGE_SEQ | through);
    }
    seq
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (through < 0x4000_0000_0000_0000u64),
))]
pub(crate) fn representable(through: u64) -> bool {
    TOP_PAGE_SEQ.checked_add(through).is_some()
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (left@ == right@),
))]
fn same_digest(left: &[u8; 32], right: &[u8; 32]) -> bool {
    let equal = *left == *right;
    #[cfg(verus_keep_ghost)]
    proof! {
        if equal { assert(left@ =~= right@); }
    }
    equal
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (seq as int == 13_835_058_055_282_163_712u64 + through && stored@ == expected@),
))]
pub(super) fn names_publication(seq: u64, through: u64, stored: &[u8; 32], expected: &[u8; 32]) -> bool {
    seq.checked_sub(TOP_PAGE_SEQ) == Some(through) && same_digest(stored, expected)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (observed_top@ == top@ && observed_fold@ == fold@),
))]
pub(super) fn same_image(
    observed_top: &[u8; 32], observed_fold: &[u8; 32], top: &[u8; 32], fold: &[u8; 32],
) -> bool {
    same_digest(observed_top, top) && same_digest(observed_fold, fold)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (applied <= frontier && recorded == published),
))]
pub(super) fn covered_head(applied: u64, frontier: u64, recorded: i64, published: i64) -> bool {
    applied <= frontier && recorded == published
}
