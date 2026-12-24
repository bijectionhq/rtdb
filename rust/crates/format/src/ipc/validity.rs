//! How many rows of a column are null by its validity bitmap.
//!
//! A row is null where its bit is clear. The bits behind the last row say nothing, whatever a writer left there, and a
//! bitmap with fewer bits than rows has no answer. `verification/verus/arrow_allocation` mounts this file.

#![allow(unexpected_cfgs)]

use crate::packed_bits::last_byte_mask;
#[cfg(verus_keep_ghost)]
use {
    rtdb_columnar::builders::bit_run::{bit, cleared},
    vstd::{prelude::*, std_specs::bits::nat_count_ones},
};

#[cfg(verus_keep_ghost)]
verus! {

/// The first `count` bits.
pub(super) open spec fn flags(bitmap: Seq<u8>, count: int) -> Seq<bool> {
    Seq::new(count as nat, |at: int| bit(bitmap, at))
}

spec fn on(byte: u8, at: int) -> nat { if (byte >> (at as u8)) & 1u8 == 1u8 { 1 } else { 0 } }

/// The set bits among the first `count` ones of a byte.
spec fn front(byte: u8, count: int) -> nat
    decreases count,
{
    if count <= 0 { 0 } else { front(byte, count - 1) + on(byte, count - 1) }
}

proof fn halved(byte: u8, at: u8)
    requires at < 8,
    ensures nat_count_ones((byte >> at) as nat)
        == on(byte, at as int) + if at == 7 { 0 } else { nat_count_ones((byte >> ((at + 1) as u8)) as nat) },
{
    let here = byte >> at;
    assert(here % 2 == here & 1 && (here & 1 == 0 || here & 1 == 1)) by (bit_vector);
    if at == 7 {
        assert(here < 2) by (bit_vector) requires here == byte >> at, at == 7u8;
    } else {
        let next = (at + 1) as u8;
        assert(here / 2 == byte >> next) by (bit_vector) requires here == byte >> at, at < 7u8, next == add(at, 1u8);
    }
    reveal_with_fuel(nat_count_ones, 2);
}

/// The processor counts the eight bits.
proof fn a_byte_counts_its_bits(byte: u8)
    ensures nat_count_ones(byte as nat) == front(byte, 8), front(byte, 8) <= 8,
{
    assert(byte >> 0u8 == byte) by (bit_vector);
    halved(byte, 0); halved(byte, 1); halved(byte, 2); halved(byte, 3);
    halved(byte, 4); halved(byte, 5); halved(byte, 6); halved(byte, 7);
    reveal_with_fuel(front, 9);
}

/// A mask leaves the bits that it holds.
proof fn a_masked_byte_counts_its_front(byte: u8, mask: u8, kept: int, count: int)
    requires
        0 <= count <= 8, 0 <= kept <= 8,
        forall|k: u8| k < 8 ==> (#[trigger] (mask >> k) & 1u8 == 1u8 <==> k < kept),
    ensures front(byte & mask, count) == front(byte, if count < kept { count } else { kept }),
    decreases count,
{
    if count > 0 {
        a_masked_byte_counts_its_front(byte, mask, kept, count - 1);
        let k = (count - 1) as u8;
        assert((mask >> k) & 1u8 == 1u8 <==> k < kept);
        assert(((byte & mask) >> k) & 1u8 == 1u8 <==> ((byte >> k) & 1u8 == 1u8 && (mask >> k) & 1u8 == 1u8))
            by (bit_vector) requires k < 8u8;
    }
}

/// The rows of one byte add those of its bits that are clear.
proof fn one_byte_more(bitmap: Seq<u8>, byte: int, count: int)
    requires 0 <= byte, 0 <= count <= 8,
    ensures
        cleared(flags(bitmap, 8 * byte + count)) + front(bitmap[byte], count) == cleared(flags(bitmap, 8 * byte)) + count,
        front(bitmap[byte], count) <= count,
    decreases count,
{
    if count > 0 {
        one_byte_more(bitmap, byte, count - 1);
        let last = 8 * byte + count - 1;
        assert(last / 8 == byte && last % 8 == count - 1);
        assert(flags(bitmap, last + 1).drop_last() =~= flags(bitmap, last));
        assert(flags(bitmap, last + 1).last() == bit(bitmap, last));
    }
}

}

/// How many of the first `rows` bits are clear. `None` where the bitmap holds fewer.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> rows <= 8 * bitmap@.len(),
    out matches Some(nulls) ==> nulls == cleared(flags(bitmap@, rows as int)) && nulls <= rows,
))]
pub(super) fn null_rows(bitmap: &[u8], rows: usize) -> Option<usize> {
    let whole = rows / 8;
    let rest = rows % 8;
    if bitmap.len() < whole || (rest != 0 && bitmap.len() == whole) { return None; }
    let mut nulls = 0;
    let mut at = 0;
    #[cfg(verus_keep_ghost)]
    proof! { assert(flags(bitmap@, 0) =~= Seq::empty()); }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= whole <= bitmap@.len(), whole == rows / 8,
            nulls == cleared(flags(bitmap@, 8 * at)), nulls <= 8 * at,
        decreases whole - at,
    ))]
    while at < whole {
        #[cfg(verus_keep_ghost)]
        proof! {
            a_byte_counts_its_bits(bitmap@[at as int]);
            one_byte_more(bitmap@, at as int, 8);
        }
        nulls += 8 - bitmap[at].count_ones() as usize;
        at += 1;
    }
    if rest != 0 {
        let mask = last_byte_mask(rows);
        let last = bitmap[whole] & mask;
        #[cfg(verus_keep_ghost)]
        proof! {
            a_byte_counts_its_bits(last);
            a_masked_byte_counts_its_front(bitmap@[whole as int], mask, rest as int, 8);
            one_byte_more(bitmap@, whole as int, rest as int);
        }
        nulls += rest - last.count_ones() as usize;
    }
    Some(nulls)
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::null_rows;

    #[test]
    fn the_clear_bits_of_the_rows_are_counted_and_no_other() {
        let bitmap = [0b1010_1010, 0b1111_0001];
        for rows in 0..=16 {
            let clear = (0..rows).filter(|at| (bitmap[at / 8] >> (at % 8)) & 1 == 0).count();
            assert_eq!(null_rows(&bitmap, rows), Some(clear), "{rows}");
        }
        assert_eq!((null_rows(&bitmap, 17), null_rows(&[], 1), null_rows(&[], 0)), (None, None, Some(0)));
        assert_eq!(null_rows(&bitmap, usize::MAX), None);
    }
}
