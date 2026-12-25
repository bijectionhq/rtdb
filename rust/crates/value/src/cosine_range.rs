//! The range of a cosine distance: from 0, one direction, to 2, the opposite one.
//!
//! The quotient of the dot product and the two lengths is rounded, so it can pass 1 by a little, and the distance would then
//! lie below 0. The range is held on the bits, which need no premise about floating-point arithmetic: those of the floats
//! that are not negative are in the order of their values. Verus area `cosine_range` checks the code.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The bits of a NaN of either sign.
pub open spec fn not_a_number(bits: u64) -> bool {
    0x7ff0_0000_0000_0000 < bits < 0x8000_0000_0000_0000 || 0xfff0_0000_0000_0000 < bits
}

/// The bits of a float from 0, the positive zero, to 2.
pub open spec fn a_distance(bits: u64) -> bool { bits <= 0x4000_0000_0000_0000 }

/// The bits of a float below 0, or of the negative zero.
pub open spec fn negative(bits: u64) -> bool { 0x8000_0000_0000_0000 <= bits <= 0xfff0_0000_0000_0000 }

}

/// The bits of the nearest distance: 0 for a float below it, 2 for one above it, and the float itself between them. A NaN
/// stays, since nothing says which distance it is.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        not_a_number(bits) ==> out == bits,
        !not_a_number(bits) ==> a_distance(out),
        a_distance(bits) ==> out == bits,
        negative(bits) ==> out == 0,
        !not_a_number(bits) && !negative(bits) && !a_distance(bits) ==> out == 0x4000_0000_0000_0000u64,
))]
fn in_range(bits: u64) -> u64 {
    if bits <= 0x4000_0000_0000_0000 { return bits; }
    if bits < 0x8000_0000_0000_0000 {
        return if bits <= 0x7ff0_0000_0000_0000 { 0x4000_0000_0000_0000 } else { bits };
    }
    if bits <= 0xfff0_0000_0000_0000 { 0 } else { bits }
}

/// The cosine distance of two vectors whose cosine was computed as `similarity`.
#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::external)]
pub fn distance(similarity: f64) -> f64 { f64::from_bits(in_range((1.0 - similarity).to_bits())) }

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    /// (Unrun.)
    #[test]
    fn a_distance_lies_from_zero_to_two() {
        let past = 1.0 + f64::EPSILON;
        let given = [f64::NEG_INFINITY, -past, -1.0, -0.5, 0.0, 0.25, 1.0, past, f64::INFINITY];
        assert_eq!(given.map(|similarity| distance(similarity).to_bits()),
            [2.0, 2.0, 2.0, 1.5, 1.0, 0.75, 0.0, 0.0, 0.0_f64].map(f64::to_bits));
        assert_eq!(in_range((-0.0_f64).to_bits()), 0);
        assert!(distance(f64::NAN).is_nan());
        for step in 0..=1000_u32 {
            let similarity = (f64::from(step) - 500.0) / 400.0;
            assert_eq!(distance(similarity), 1.0 - similarity.clamp(-1.0, 1.0));
        }
    }
}
