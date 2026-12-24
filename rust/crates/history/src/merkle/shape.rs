//! Where a tree of leaves is parted into its two subtrees.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::{prelude::*, std_specs::bits::{axiom_u64_leading_zeros, u64_leading_zeros}};

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn power(k: u64) -> u64 { 1u64 << k }

} // verus!

/// The size of the left subtree of a tree of `n > 1` leaves: the largest power of two below `n`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires n > 1,
    ensures
        exists|k: u64| k < 64 && out == #[trigger] power(k),
        out < n <= 2 * out,
))]
pub(super) fn split(n: u64) -> u64 {
    let last = n - 1;
    #[cfg(verus_keep_ghost)]
    proof! { axiom_u64_leading_zeros(last); }
    let bit = u64::from(63 - last.leading_zeros());
    #[cfg(verus_keep_ghost)]
    proof! {
        let lead = u64_leading_zeros(last) as u64;
        assert(bit == sub(63u64, lead));
        if bit < 63 { assert(sub(64u64, lead) == add(bit, 1)); }
        assert((1u64 << bit) <= last && (last >> 1u64) < (1u64 << bit)) by (bit_vector)
            requires
                bit < 64, (last >> bit) & 1u64 != 0u64,
                bit == 63 || last >> add(bit, 1) == 0u64;
        assert(last >> 1u64 == last / 2) by (bit_vector);
        assert(power(bit) == 1u64 << bit);
    }
    1 << bit
}
