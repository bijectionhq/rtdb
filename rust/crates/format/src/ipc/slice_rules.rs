//! What a slice of a column becomes where it is written as a column of its own.
//!
//! Its offsets count from its own first value, and the bits of a bitmap behind its last row are clear. So the bytes of a
//! slice do not depend on the column that it was cut from. `verification/verus/arrow_slice_rules` mounts this file.

#![allow(unexpected_cfgs)]

use crate::packed_bits::last_byte_mask;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// Whether bit `at` of the last byte of a bitmap belongs to one of `rows` rows.
pub open spec fn in_front(rows: usize, at: u8) -> bool { rows % 8 == 0 || at < rows % 8 }

/// An offset, counted from `first` and behind `before` other values.
pub open spec fn moved(offset: int, first: int, before: int) -> int { before + offset - first }

}

/// Where a list ends whose offset was `offset`, in a column whose first offset was `first`, behind `before` values.
/// `None` where the offsets fall, or where the sum fits no `usize`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match out {
        Some(place) => first <= offset && place == moved(offset as int, first as int, before as int),
        None => offset < first || moved(offset as int, first as int, before as int) > usize::MAX,
    },
))]
pub fn moved_offset(offset: usize, first: usize, before: usize) -> Option<usize> {
    if offset < first { return None; }
    before.checked_add(offset - first)
}

/// The last byte of a bitmap of `rows` bits with nothing behind them. `None` where `last` is that byte already.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(clean) ==> clean != last,
    ({
        let clean = match out { Some(clean) => clean, None => last };
        forall|at: u8| at < 8 ==> (#[trigger] (clean >> at) & 1u8 == 1u8 <==> in_front(rows, at) && (last >> at) & 1u8 == 1u8)
    }),
))]
pub fn cleaned_last_byte(last: u8, rows: usize) -> Option<u8> {
    let mask = last_byte_mask(rows);
    let clean = last & mask;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(forall|at: u8| at < 8 ==> (#[trigger] (clean >> at) & 1u8 == 1u8
            <==> (mask >> at) & 1u8 == 1u8 && (last >> at) & 1u8 == 1u8)) by (bit_vector) requires clean == last & mask;
        assert forall|at: u8| at < 8 implies (#[trigger] (clean >> at) & 1u8 == 1u8
            <==> in_front(rows, at) && (last >> at) & 1u8 == 1u8) by {
            assert((mask >> at) & 1u8 == 1u8 <==> in_front(rows, at));
        }
    }
    if clean == last { None } else { Some(clean) }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn offsets_count_from_the_slice() {
        assert_eq!((moved_offset(7, 5, 0), moved_offset(7, 5, 10), moved_offset(5, 5, 0)), (Some(2), Some(12), Some(0)));
        assert_eq!((moved_offset(4, 5, 0), moved_offset(1, 0, usize::MAX)), (None, None));
    }

    #[test]
    fn only_bits_behind_the_rows_are_cleared() {
        assert_eq!((cleaned_last_byte(0xff, 3), cleaned_last_byte(0b101, 3), cleaned_last_byte(0xff, 8)), (Some(0b111), None, None));
        assert_eq!((cleaned_last_byte(0b1000, 11), cleaned_last_byte(0b0100, 11)), (Some(0), None));
    }
}
