//! The number of a cell: the four bytes of its place, then its coordinate there.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use rtdb_value::big_endian::word32;
#[cfg(verus_keep_ghost)]
use rtdb_value::big_endian::{bytes, bytes32, bytes_value32, value32};

#[cfg(verus_keep_ghost)]
verus! {

proof fn halves(high: u32, low: u32, cell: u64)
    requires cell == ((high as u64) << 32u64) | low as u64,
    ensures bytes(cell) == bytes32(high) + bytes32(low),
{
    assert((cell >> 56u64) as u8 == (high >> 24u32) as u8 && (cell >> 48u64) as u8 == (high >> 16u32) as u8
        && (cell >> 40u64) as u8 == (high >> 8u32) as u8 && (cell >> 32u64) as u8 == high as u8
        && (cell >> 24u64) as u8 == (low >> 24u32) as u8 && (cell >> 16u64) as u8 == (low >> 16u32) as u8
        && (cell >> 8u64) as u8 == (low >> 8u32) as u8 && cell as u8 == low as u8) by (bit_vector)
        requires cell == ((high as u64) << 32u64) | low as u64;
    assert(bytes(cell) =~= bytes32(high) + bytes32(low));
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    bytes(out) == place@ + bytes32(coordinate),
    out == value32(place@) * 0x1_0000_0000 + coordinate,
))]
pub(super) fn joined(place: [u8; 4], coordinate: u32) -> u64 {
    let high = word32(place);
    let cell = (high as u64) << 32 | coordinate as u64;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(cell == (high as u64) * 0x1_0000_0000u64 + coordinate as u64) by (bit_vector)
            requires cell == ((high as u64) << 32u64) | coordinate as u64;
        halves(high, coordinate, cell);
        bytes_value32(place@);
        assert(place@.take(4) =~= place@);
    }
    cell
}

/// The place that the first four bytes of `cell` name.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == bytes(cell).take(4)))]
pub(super) fn place(cell: u64) -> [u8; 4] {
    let out = [(cell >> 56) as u8, (cell >> 48) as u8, (cell >> 40) as u8, (cell >> 32) as u8];
    #[cfg(verus_keep_ghost)]
    proof! { assert(out@ =~= bytes(cell).take(4)); }
    out
}

/// The number that the last four bytes of `cell` spell.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures bytes32(out) == bytes(cell).skip(4)))]
pub(super) fn coordinate(cell: u64) -> u32 {
    let low = cell as u32;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert((low >> 24u32) as u8 == (cell >> 24u64) as u8 && (low >> 16u32) as u8 == (cell >> 16u64) as u8
            && (low >> 8u32) as u8 == (cell >> 8u64) as u8 && low as u8 == cell as u8) by (bit_vector)
            requires low == cell as u32;
        assert(bytes32(low) =~= bytes(cell).skip(4));
    }
    low
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    #[test]
    fn a_cell_is_its_place_and_then_its_coordinate() {
        let cell = super::joined([0x01, 0x23, 0x45, 0xff], 0x89ab_cdef);
        assert_eq!(cell, 0x0123_45ff_89ab_cdef);
        assert_eq!((super::place(cell), super::coordinate(cell)), ([0x01, 0x23, 0x45, 0xff], 0x89ab_cdef));
    }
}
