//! The place blocks that index the changed keys: 1, 16, 256 and so on up to all 2^32 places.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[path = "prefix_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(super) mod prefix_step;

/// The block of `2^suffix_bits` places from `start` on.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, Ord, PartialEq, PartialOrd))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Prefix {
    pub(super) start: u32,
    pub(super) suffix_bits: u32,
}

#[cfg(verus_keep_ghost)]
verus! {

/// A block of `2^bits` places can begin at `start` and end by `end`.
pub open spec fn fits(start: int, end: int, bits: u32) -> bool {
    start % ((1u64 << bits) as int) == 0 && start + (1u64 << bits) <= end
}

proof fn four_more_bits(bits: u32)
    requires bits <= 28,
    ensures
        (1u64 << bits) * 16 == 1u64 << ((bits + 4) as u32),
        1 <= (1u64 << ((bits + 4) as u32)) <= 0x1_0000_0000,
{
    assert(mul(1u64 << bits, 16) == 1u64 << add(bits, 4) && (1u64 << bits) <= 0x1000_0000
        && 1 <= (1u64 << add(bits, 4)) && (1u64 << add(bits, 4)) <= 0x1_0000_0000) by (bit_vector)
        requires bits <= 28;
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Prefix {
    /// The widest block that begins at `start` and ends by `end`, and the place after it. Nothing where `start` has reached
    /// `end`. A walk that goes on from that place covers each place of the range once.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
        None => start >= end,
        Some((prefix, next)) => {
            &&& prefix.suffix_bits <= 32 && prefix.suffix_bits % 4 == 0
            &&& fits(start as int, end as int, prefix.suffix_bits)
            &&& prefix.suffix_bits < 32 ==> !fits(start as int, end as int, (prefix.suffix_bits + 4) as u32)
            &&& next == start + (1u64 << prefix.suffix_bits) && start < next <= end
            &&& end <= 0x1_0000_0000 ==> prefix.start == start
        },
    }))]
    pub(super) fn widest(start: u64, end: u64) -> Option<(Self, u64)> {
        if start >= end { return None; }
        let mut suffix_bits: u32 = 0;
        let mut places: u64 = 1;
        #[cfg(verus_keep_ghost)]
        proof! {
            four_more_bits(0);
            assert((1u64 << 0u32) == 1) by (bit_vector);
            assert(start as int % 1 == 0);
        }
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                start < end, suffix_bits <= 32, suffix_bits % 4 == 0, 1 <= places <= 0x1_0000_0000,
                places == 1u64 << suffix_bits, suffix_bits < 32 ==> places * 16 == 1u64 << ((suffix_bits + 4) as u32),
                fits(start as int, end as int, suffix_bits),
            decreases 32 - suffix_bits,
        ))]
        while prefix_step::widens(start, end, places, suffix_bits) {
            #[cfg(verus_keep_ghost)]
            proof! { four_more_bits(suffix_bits); }
            let (wider, bits) = prefix_step::widened(places, suffix_bits);
            places = wider;
            suffix_bits = bits;
            #[cfg(verus_keep_ghost)]
            proof! {
                assert((1u64 << suffix_bits) <= 0x1_0000_0000) by (bit_vector) requires suffix_bits <= 32;
                if suffix_bits < 32 { four_more_bits(suffix_bits); }
            }
        }
        Some((Self { start: start as u32, suffix_bits }, start + places))
    }
}

#[cfg(test)]
mod tests {
    use super::Prefix;

    /// The width as the bit counts of the standard library give it.
    fn counted(start: u64, end: u64) -> u32 { start.trailing_zeros().min(32).min((end - start).ilog2()) / 4 * 4 }

    #[test]
    fn the_widest_block_agrees_with_the_bit_counts_and_the_walk_ends_at_the_end() {
        let edges = [0, 1, 15, 16, 17, 255, 256, 4096, 65_535, 65_536, 1 << 28, (1 << 28) + 16, (1 << 32) - 16, (1 << 32) - 1, 1 << 32];
        for start in edges {
            for end in edges {
                let mut at = start;
                while let Some((prefix, next)) = Prefix::widest(at, end) {
                    assert_eq!((u64::from(prefix.start), prefix.suffix_bits), (at, counted(at, end)), "{at} {end}");
                    assert_eq!(next, at + (1 << prefix.suffix_bits));
                    at = next;
                }
                assert_eq!(at, start.max(end));
            }
        }
    }
}
