//! Which method a declaration names, and by which component a vector is scaled before it is narrowed.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]
#![allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The bits of a binary64 without its sign.
pub open spec fn unsigned(bits: u64) -> u64 {
    if bits >= 0x8000_0000_0000_0000 { (bits - 0x8000_0000_0000_0000) as u64 } else { bits }
}

pub open spec fn greater(held: u64, bits: u64) -> u64 {
    if unsigned(bits) > held { unsigned(bits) } else { held }
}

pub open spec fn lowered(byte: u8) -> u8 {
    if 65 <= byte && byte <= 90 { (byte + 32) as u8 } else { byte }
}

/// `ivf`, in letters of any case.
pub open spec fn spells_ivf(name: Seq<u8>) -> bool {
    name.len() == 3 && lowered(name[0]) == 105 && lowered(name[1]) == 118 && lowered(name[2]) == 102
}

}

/// A letter of ASCII in its lower case, and any other byte as it is.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == lowered(byte)))]
pub(super) fn lower(byte: u8) -> u8 {
    if 65 <= byte && byte <= 90 { byte + 32 } else { byte }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> spells_ivf(name@)))]
pub(super) fn names_ivf(name: &[u8]) -> bool {
    name.len() == 3 && lower(name[0]) == 105 && lower(name[1]) == 118 && lower(name[2]) == 102
}

/// Only an index over the whole table is a vector index.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> columns == 0))]
pub(super) fn is_unpartitioned(columns: usize) -> bool {
    columns == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> 1 <= components <= 4096))]
pub(super) fn is_operand_length(components: usize) -> bool {
    components != 0 && components <= 4096
}

/// The bits of the absolute value. Those of two finite numbers without a sign are in the order of the numbers.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == unsigned(bits), out < 0x8000_0000_0000_0000))]
pub(super) fn magnitude(bits: u64) -> u64 {
    if bits >= 0x8000_0000_0000_0000 { bits - 0x8000_0000_0000_0000 } else { bits }
}

/// The greatest magnitude so far, after one more component.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == greater(held, bits),
    out >= held,
    out >= unsigned(bits),
))]
pub(super) fn raised(held: u64, bits: u64) -> u64 {
    let next = magnitude(bits);
    if next > held { next } else { held }
}

/// A vector whose greatest magnitude is zero points nowhere, and nothing can be divided by it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> scale == 0))]
pub(super) fn has_direction(scale: u64) -> bool {
    scale != 0
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn the_greatest_magnitude_is_that_of_the_numbers() {
        let values = [-0.0, f64::from_bits(1), -f64::MIN_POSITIVE, 0.75, -3.0, 2.5, f64::MAX, -f64::MAX];
        for end in 0..=values.len() {
            let bits = values[..end].iter().fold(0, |held, value| raised(held, value.to_bits()));
            let scale = values[..end].iter().fold(0.0f64, |held, value| held.max(value.abs()));
            assert_eq!(f64::from_bits(bits).to_bits(), scale.to_bits());
            assert_eq!(has_direction(bits), scale != 0.0);
        }
    }

    #[test]
    fn a_method_is_named_in_letters_of_any_case() {
        for name in ["ivf", "IVF", "iVf"] { assert!(names_ivf(name.as_bytes()), "{name}"); }
        for name in ["", "iv", "ivff", "hnsw", "ıvf", "ivF "] { assert!(!names_ivf(name.as_bytes()), "{name}"); }
    }
}
