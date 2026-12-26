//! Which columns, options and orders a vector index takes, and which row bound its claim carries.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const MAX_DIMENSIONS: u32 = 4096;
/// The most rows that a claim bounds a search by. A claim holds the number in one byte.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const MAX_BOUND: usize = 128;
/// The bits of 1.0. A double above zero is at most 1.0 exactly if its bits are at most these.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const ONE: u64 = 0x3ff0_0000_0000_0000;

/// A vector index stands over one stored column of the user.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> columns == 1 && !unnamed && !reserved))]
pub(super) fn vector_column(columns: usize, unnamed: bool, reserved: bool) -> bool {
    columns == 1 && !unnamed && !reserved
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(count) ==> count as int == value as int,
    out is Some <==> 1 <= value <= MAX_DIMENSIONS,
))]
pub(super) fn dimension_count(value: i128) -> Option<u32> {
    if 1 <= value && value <= MAX_DIMENSIONS as i128 { Some(value as u32) } else { None }
}

/// Whether a recall lies above 0 and not above 1, by the bits of the double. A negative one has its highest bit, and an
/// infinite one or one that is no number has larger bits than 1.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> 0 < bits <= ONE))]
pub(super) fn recall_fits(bits: u64) -> bool {
    0 < bits && bits <= ONE
}

/// An index reads the nearest rows first, so it answers no order that starts with the farthest.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> cosine && !descending))]
pub(super) fn reads_nearest(descending: bool, cosine: bool) -> bool {
    cosine && !descending
}

/// Whether the vector to search from is the same for every row.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> literal || parameter))]
pub(super) fn probe_is_fixed(literal: bool, parameter: bool) -> bool {
    literal || parameter
}

/// The bound that a claim carries, where 0 says that it has none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == 0 <==> !(top_k is Some && 1 <= top_k->0 <= MAX_BOUND),
    out != 0 ==> top_k == Some(out as usize),
))]
pub(super) fn row_bound(top_k: Option<usize>) -> u8 {
    match top_k {
        Some(rows) => if 1 <= rows && rows <= MAX_BOUND { rows as u8 } else { 0 },
        None => 0,
    }
}

/// The search functions that this plug-in registers: the cosine distance at either width.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> cosine || cosine_f32))]
pub(super) fn registers(cosine: bool, cosine_f32: bool) -> bool {
    cosine || cosine_f32
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_recall_is_judged_by_its_bits_as_by_its_value() {
        for recall in [0.0, -0.0, f64::from_bits(1), 0.5, 1.0, 1.0 + f64::EPSILON, 2.0, -0.5, -1.0, f64::INFINITY, f64::NEG_INFINITY, f64::NAN, -f64::NAN] {
            assert_eq!(recall_fits(recall.to_bits()), recall.is_finite() && recall > 0.0 && recall <= 1.0, "{recall}");
        }
    }

    #[test]
    fn a_bound_that_no_byte_of_a_claim_holds_is_left_out() {
        let bounds = [None, Some(0), Some(1), Some(128), Some(129), Some(257)].map(row_bound);
        assert_eq!(bounds, [0, 0, 1, 128, 0, 0]);
    }
}
