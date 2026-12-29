//! How many rows of a column are null by its validity bitmap.
//!
//! A row is null where its bit is clear. The bits behind the last row say nothing, whatever a writer left there, and a
//! bitmap with fewer bits than rows has no answer. `verification/verus/arrow_allocation` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_scalar::packed_bits::last_byte_mask;
#[cfg(verus_keep_ghost)]
use {
    rtdb_columnar::builders::bit_run::{bit, cleared},
    vstd::{prelude::*, std_specs::bits::nat_count_ones},
};

#[cfg(verus_keep_ghost)]
verus! {

/// The first `count` bits.
pub open spec fn flags(bitmap: Seq<u8>, count: int) -> Seq<bool> {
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
    reveal(cleared);
    if count > 0 {
        one_byte_more(bitmap, byte, count - 1);
        let last = 8 * byte + count - 1;
        assert(last / 8 == byte && last % 8 == count - 1);
        assert(flags(bitmap, last + 1).drop_last() =~= flags(bitmap, last));
        assert(flags(bitmap, last + 1).last() == bit(bitmap, last));
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> count == -1))]
pub(crate) fn needs_patch(count: i64) -> bool { count == -1 }

/// A malformed count takes priority over an earlier request to fill an unknown count.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> count < -1,
    out == Some(true) <==> count >= -1 && (unknown || count == -1),
    out == Some(false) <==> count >= 0 && !unknown,
))]
pub fn observe(unknown: bool, count: i64) -> Option<bool> {
    if count < -1 { None } else { Some(unknown || needs_patch(count)) }
}

/// The null count is the second eight-byte field of an Arrow field node.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> base <= node && node - base + 8 <= usize::MAX,
    out matches Some(at) ==> at + base == node + 8,
))]
pub fn patch_offset(node: usize, base: usize) -> Option<usize> {
    let relative = node.checked_sub(base)?;
    relative.checked_add(8)
}

/// A field node's null count occupies eight bytes, even at the last slot of the metadata.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum PatchError { Overflow, Outside }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Ok <==> offset + 8 <= size,
    out matches Ok(end) ==> end == offset + 8,
    out == Err::<usize, PatchError>(PatchError::Overflow) <==> offset + 8 > usize::MAX,
    out == Err::<usize, PatchError>(PatchError::Outside) <==> size < offset + 8 <= usize::MAX,
))]
pub fn patch_end(offset: usize, size: usize) -> Result<usize, PatchError> {
    match offset.checked_add(8) {
        None => Err(PatchError::Overflow),
        Some(end) => if end <= size { Ok(end) } else { Err(PatchError::Outside) },
    }
}

/// Check each node, variadic count or validity buffer before asking FlatBuffers for its entry.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (index < entries)))]
// lean-link: arrow_validity = RTDB.Read.ValueColumns.entryPresent
pub fn in_inventory(index: usize, entries: usize) -> bool { index < entries }

/// The schema walk must consume the entire node, buffer and variadic count inventories.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> used == stated))]
pub fn exhausted(used: (usize, usize, usize), stated: (usize, usize, usize)) -> bool {
    used.0 == stated.0 && used.1 == stated.1 && used.2 == stated.2
}

/// A zero-length validity buffer denotes an omitted bitmap, including for a compressed batch.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (expected == 0)))]
// lean-link: arrow_validity = RTDB.Read.ValueColumns.noSelection
pub fn omitted(expected: usize) -> bool { expected == 0 }

/// An LZ4 reader must be able to observe the first excess byte.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> expected < u64::MAX,
    out matches Some(limit) ==> limit == expected + 1,
))]
pub fn probe_limit(expected: u64) -> Option<u64> { expected.checked_add(1) }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (expected == decoded)))]
// lean-link: arrow_validity = RTDB.Read.ValueColumns.sameExtent
pub fn decoded_exact(expected: usize, decoded: usize) -> bool { decoded == expected }

/// How many of the first `rows` bits are clear. `None` where the bitmap holds fewer.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> rows <= 8 * bitmap@.len(),
    out matches Some(nulls) ==> nulls == cleared(flags(bitmap@, rows as int)) && nulls <= rows,
))]
pub fn null_rows(bitmap: &[u8], rows: usize) -> Option<usize> {
    let whole = rows / 8;
    let rest = rows % 8;
    if bitmap.len() < whole || (rest != 0 && bitmap.len() == whole) { return None; }
    let mut nulls = 0;
    let mut at = 0;
    #[cfg(verus_keep_ghost)]
    proof! {
        reveal(cleared);
        assert(flags(bitmap@, 0) =~= Seq::empty());
    }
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
    use super::*;

    #[test]
    fn only_the_unknown_sentinel_requests_a_patch() {
        assert!(needs_patch(-1));
        for count in [i64::MIN, -2, 0, 1, i64::MAX] {
            assert!(!needs_patch(count));
        }
    }

    #[test]
    fn a_late_invalid_count_overrides_an_unknown_count() {
        assert_eq!([0, 3].into_iter().try_fold(false, observe), Some(false));
        assert_eq!([-1, 3].into_iter().try_fold(false, observe), Some(true));
        assert_eq!([-1, 3, -2].into_iter().try_fold(false, observe), None);
        assert_eq!([-2, -1].into_iter().try_fold(false, observe), None);
    }

    #[test]
    fn a_count_is_patched_only_at_its_relative_slot() {
        assert_eq!(patch_end(8, 16), Ok(16));
        assert_eq!(patch_end(8, 15), Err(PatchError::Outside));
        assert_eq!(patch_end(usize::MAX - 7, usize::MAX), Err(PatchError::Overflow));
        assert!(in_inventory(usize::MAX - 1, usize::MAX));
        assert!(!in_inventory(usize::MAX, usize::MAX));
        assert!(!in_inventory(0, 0));
        assert_eq!(patch_offset(usize::MAX, usize::MAX), Some(8));
        assert_eq!(patch_offset(1, 2), None);
        assert_eq!(patch_offset(usize::MAX, 8), Some(usize::MAX));
        assert_eq!(patch_offset(usize::MAX, 7), None);
        assert!(exhausted((2, 4, 1), (2, 4, 1)));
        assert!(!exhausted((2, 4, 1), (2, 4, 2)));
        assert!(!exhausted((2, 5, 1), (2, 4, 1)));
        assert!(!exhausted((1, 4, 1), (2, 4, 1)));
    }

    #[test]
    fn probing_excess_cannot_make_a_long_bitmap_fit() {
        assert!(omitted(0));
        assert!(!omitted(1));
        assert_eq!(probe_limit(u64::MAX), None);
        assert_eq!(probe_limit(3), Some(4));
        assert!(!decoded_exact(3, 2));
        assert!(decoded_exact(3, 3));
        assert!(!decoded_exact(3, 4));
    }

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
