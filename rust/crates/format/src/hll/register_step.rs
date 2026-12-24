//! One register of a HyperLogLog sketch: which one a hash belongs to, what the hash says there, and what two sketches make.
//!
//! A register holds the longest run of leading zero bits seen, plus one, or zero while it saw nothing. It only rises, so
//! the union of two sketches is the sketch of the values of both, whatever the order and however often a value repeats.
//! `verification/verus/sketch_registers` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::{prelude::*, std_specs::bits::{axiom_u32_leading_zeros, u32_leading_zeros}};

/// The bits of a hash, plus one. A rank leaves out the bits that choose the register.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const MAX_RANK: i32 = 33;

#[cfg(verus_keep_ghost)]
verus! {

/// The part of `hash` below its `bits` index bits.
pub open spec fn below(hash: u32, bits: u32) -> u32 {
    hash & sub(1u32 << sub(32, bits), 1)
}

pub open spec fn raised(held: i32, rank: i32) -> i32 { if held < rank { rank } else { held } }

/// The union of two sketches of one size.
pub open spec fn union(left: Seq<i32>, right: Seq<i32>) -> Seq<i32> {
    Seq::new(left.len(), |i: int| raised(left[i], right[i]))
}

/// The sketch after one value that says `rank` at `place`.
pub open spec fn seen(sketch: Seq<i32>, place: int, rank: i32) -> Seq<i32> {
    sketch.update(place, raised(sketch[place], rank))
}

/// A value seen by either side is seen by the union, and sides do not matter.
pub proof fn a_union_is_the_sketch_of_both(left: Seq<i32>, right: Seq<i32>, place: int, rank: i32)
    requires left.len() == right.len(), 0 <= place < left.len(),
    ensures
        union(seen(left, place, rank), right) == seen(union(left, right), place, rank),
        union(left, seen(right, place, rank)) == seen(union(left, right), place, rank),
        union(left, right) == union(right, left),
        union(left, left) == left,
{
    assert(union(seen(left, place, rank), right) =~= seen(union(left, right), place, rank));
    assert(union(left, seen(right, place, rank)) =~= seen(union(left, right), place, rank));
    assert(union(left, right) =~= union(right, left));
    assert(union(left, left) =~= left);
}

pub proof fn unions_group(a: Seq<i32>, b: Seq<i32>, c: Seq<i32>)
    requires a.len() == b.len() == c.len(),
    ensures union(union(a, b), c) == union(a, union(b, c)),
{
    assert(union(union(a, b), c) =~= union(a, union(b, c)));
}

}

/// The register that `hash` belongs to in a sketch of `2^bits` registers, and the rank it says there.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires 1 <= bits <= 20,
    ensures
        out.0 == hash >> sub(32, bits),
        out.0 < 1u32 << bits,
        out.1 == u32_leading_zeros(below(hash, bits)) + 1 - bits,
        1 <= out.1 <= MAX_RANK - bits,
))]
pub(super) fn place(hash: u32, bits: u32) -> (u32, i32) {
    let rest = 32 - bits;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(1u32 << sub(32, bits) >= 1) by (bit_vector) requires 1 <= bits <= 20;
        assert(hash >> sub(32, bits) < 1u32 << bits) by (bit_vector) requires 1 <= bits <= 20;
        let low = below(hash, bits);
        axiom_u32_leading_zeros(low);
        let zeros = u32_leading_zeros(low);
        if zeros < bits {
            let at = sub(31, zeros);
            assert((low >> at) & 1 == 0) by (bit_vector)
                requires
                    low == hash & sub(1u32 << sub(32, bits), 1), 1 <= bits <= 20, zeros < bits, at == sub(31, zeros);
            assert(false);
        }
    }
    let low = hash & ((1u32 << rest) - 1);
    (hash >> rest, (low.leading_zeros() + 1 - bits) as i32)
}

/// What a register holds after a value, or another sketch's register, that says `rank`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == raised(held, rank)))]
pub(crate) fn raise(held: i32, rank: i32) -> i32 {
    if held < rank { rank } else { held }
}

/// Whether a sketch of `2^bits` registers can store `register`: every rank that [`place`] gives is one, and so is zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires bits <= 20,
    ensures out == (0 <= register <= MAX_RANK - bits),
))]
pub(super) fn is_register(register: i32, bits: u32) -> bool {
    0 <= register && register <= MAX_RANK - bits as i32
}

/// How many bits of a hash choose the register in a sketch of `count` registers. `None` where no sketch has that many.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        Some(bits) => 1 <= bits <= 20 && count == (1u32 << bits) as int,
        None => forall|bits: u32| 1 <= bits <= 20 ==> count != (#[trigger] (1u32 << bits)) as int,
    },
))]
pub(super) fn index_bits(count: usize) -> Option<u32> {
    let mut bits = 1u32;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant 1 <= bits <= 21, forall|each: u32| 1 <= each < bits ==> count != (#[trigger] (1u32 << each)) as int,
        decreases 21 - bits,
    ))]
    while bits <= 20 {
        if count == (1u32 << bits) as usize { return Some(bits); }
        bits += 1;
    }
    None
}
