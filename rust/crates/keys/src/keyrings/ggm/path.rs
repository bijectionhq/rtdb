//! Where a subtree of a keyring's seed tree lies, and the way down to one inside it.
//!
//! The tree has `2 ^ 32` leaves. The subtree of `prefix` at `depth` has the leaves whose top `depth` bits are `prefix`. One
//! step down from it takes one of its two halves and leaves the other (`turn`). A puncture leaves a seed for each half that
//! it does not take, so it keeps every leaf of the subtree but the punctured ones.
//!
//! The Verus area `puncture_cover` proves this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::{
    arithmetic::{div_mod::{lemma_basic_div, lemma_fundamental_div_mod, lemma_mod_pos_bound}, power2::{lemma2_to64, lemma_pow2_adds, lemma_pow2_pos, pow2}},
    bits::{lemma_u64_shl_is_mul, lemma_u64_shr_is_div},
    prelude::*,
};

/// The bits of an object ordinal, and the depth of an object's subtree.
#[cfg_attr(verus_keep_ghost, verus_spec(ensures OBJECT_BITS == 16))]
pub const OBJECT_BITS: u8 = 16;
/// The bits of a page ordinal.
#[cfg_attr(verus_keep_ghost, verus_spec(ensures PAGE_BITS == 16))]
pub const PAGE_BITS: u8 = 16;
/// The depth of a leaf.
#[cfg_attr(verus_keep_ghost, verus_spec(ensures DEPTH == 32))]
pub(super) const DEPTH: u8 = OBJECT_BITS + PAGE_BITS;

#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
const _: () = assert!(OBJECT_BITS == 16 && PAGE_BITS == 16 && DEPTH == 32);

/// One step down a path.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Turn {
    /// The half that the path takes: zero is the lower, one the upper.
    pub(super) bit: u64,
    /// The prefix of the other half.
    pub(super) left: u64,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The tree has a subtree of `prefix` at `depth`.
pub(super) open spec fn planted(depth: u8, prefix: u64) -> bool { depth <= 32 && prefix < pow2(depth as nat) }

/// The number of leaves of a subtree at `depth`.
pub(super) open spec fn width(depth: nat) -> nat { pow2((32 - depth) as nat) }

/// The other half of the subtree that has `taken` as one half.
pub(super) open spec fn beside(taken: nat) -> nat { if taken % 2 == 0 { taken + 1 } else { (taken - 1) as nat } }

} // verus!

/// The leaf of `page` of `object`, `None` for an ordinal past its bits.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> object < 65536 && page < 65536,
        out matches Some(out) ==> out == object * 65536 + page,
))]
pub(super) fn leaf_index(object: u32, page: u32) -> Option<u64> {
    if object >= 65536 || page >= 65536 { None } else { Some(object as u64 * 65536 + page as u64) }
}

/// Whether the tree has a subtree of `prefix` at `depth`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == planted(depth, prefix)))]
pub(super) fn in_tree(depth: u8, prefix: u64) -> bool {
    if depth > DEPTH {
        return false;
    }
    let shift = depth as u64;
    #[cfg(verus_keep_ghost)]
    proof! {
        let size = pow2(depth as nat) as int;
        let high = prefix as int / size;
        lemma_pow2_pos(depth as nat);
        lemma_u64_shr_is_div(prefix, shift);
        lemma_fundamental_div_mod(prefix as int, size);
        lemma_mod_pos_bound(prefix as int, size);
        if prefix < size { lemma_basic_div(prefix as int, size); }
        assert(high == 0 ==> size * high == 0) by (nonlinear_arith);
    }
    prefix >> shift == 0
}

/// Whether the subtree of `prefix` at `depth` holds that of `inner` at `below`.
#[inline]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires below <= 32,
    ensures out == (depth <= below && inner as nat / pow2((below - depth) as nat) == prefix),
))]
pub(super) fn holds(depth: u8, prefix: u64, below: u8, inner: u64) -> bool {
    if below < depth {
        return false;
    }
    let shift = (below - depth) as u64;
    #[cfg(verus_keep_ghost)]
    proof! { lemma_u64_shr_is_div(inner, shift); }
    inner >> shift == prefix
}

/// The first leaf of the subtree of `prefix` at `depth`, and the one after its last.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires planted(depth, prefix),
    ensures
        out.0 == prefix * width(depth as nat),
        out.1 == out.0 + width(depth as nat),
        out.1 <= 0x1_0000_0000,
))]
pub(super) fn leaves(depth: u8, prefix: u64) -> (u64, u64) {
    let free = (DEPTH - depth) as u64;
    #[cfg(verus_keep_ghost)]
    proof! {
        let size = pow2(depth as nat) as int;
        let wide = pow2(free as nat) as int;
        lemma2_to64();
        lemma_pow2_pos(depth as nat);
        lemma_pow2_pos(free as nat);
        lemma_pow2_adds(depth as nat, free as nat);
        assert(depth as nat + free as nat == 32);
        assert(size * wide == 0x1_0000_0000);
        assert(prefix * wide + wide <= size * wide) by (nonlinear_arith) requires prefix + 1 <= size, wide > 0;
        assert(0 <= prefix * wide) by (nonlinear_arith) requires prefix >= 0, wide > 0;
        assert(1 * wide == wide);
        lemma_u64_shl_is_mul(1, free);
    }
    let wide = 1u64 << free;
    let start = prefix * wide;
    (start, start + wide)
}

/// The step from the depth `above` towards the subtree of `prefix` at `depth`.
#[inline]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires above < depth <= 32,
    ensures
        out.bit == (prefix as nat / pow2((depth - above - 1) as nat)) % 2,
        out.left == beside((prefix as nat / pow2((depth - above - 1) as nat)) as nat),
))]
pub(super) fn turn(prefix: u64, depth: u8, above: u8) -> Turn {
    let shift = (depth - above - 1) as u64;
    let taken = prefix >> shift;
    #[cfg(verus_keep_ghost)]
    proof! {
        lemma_u64_shr_is_div(prefix, shift);
        assert(taken & 1 == taken % 2) by (bit_vector);
        assert(taken % 2 == 0 ==> taken < 0xffff_ffff_ffff_ffff && taken ^ 1 == add(taken, 1)) by (bit_vector);
        assert(taken % 2 == 1 ==> taken >= 1 && taken ^ 1 == sub(taken, 1)) by (bit_vector);
    }
    Turn { bit: taken & 1, left: taken ^ 1 }
}
