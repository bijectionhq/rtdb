//! What a slice of a column becomes where it is written as a column of its own.
//!
//! Its offsets count from its own first value, and the bits of a bitmap behind its last row are clear. So the bytes of a
//! slice do not depend on the column that it was cut from. `verification/verus/arrow_slice_rules` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_scalar::packed_bits::last_byte_mask;
#[cfg(verus_keep_ghost)]
use {rtdb_storage_encoding::sequence::rank, vstd::prelude::*};

#[cfg(verus_keep_ghost)]
verus! {

/// Whether bit `at` of the last byte of a bitmap belongs to one of `rows` rows.
pub open spec fn in_front(rows: usize, at: u8) -> bool { rows % 8 == 0 || at < rows % 8 }

/// An offset, counted from `first` and behind `before` other values.
pub open spec fn moved(offset: int, first: int, before: int) -> int { before + offset - first }

/// The first `rows` rows lie in their legs in their order, without a gap, from the places `starts` on.
pub open spec fn placed_in_order(tags: Seq<i8>, places: Seq<i32>, starts: Seq<usize>, rows: int) -> bool {
    forall|row: int| 0 <= row < rows ==> {
        &&& 0 <= #[trigger] tags[row]
        &&& rank(tags, tags[row], row) < rank(tags, tags[row], rows)
        &&& places[row] == starts[tags[row] as int] + rank(tags, tags[row], row)
    }
}

/// Behind the first `rows` rows each leg ends as many places behind its start as rows name it.
pub open spec fn ended(tags: Seq<i8>, starts: Seq<usize>, ends: Seq<usize>, rows: int) -> bool {
    forall|leg: i8| 0 <= leg ==> {
        &&& #[trigger] ends[leg as int] == starts[leg as int] + rank(tags, leg, rows)
        &&& rank(tags, leg, rows) == 0 ==> ends[leg as int] == 0
    }
}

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

/// What the two tables of [`leg_spans`] take.
#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::external)]
pub const LEG_TABLES: usize = 2 * 128 * std::mem::size_of::<usize>();

/// Where the rows of each leg of a dense union begin and end in that leg, by the tag. Both are 0 for a leg that no row
/// names. `None` where the rows of a leg do not lie in their order without a gap, and for a negative tag or place.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some((starts, ends)) ==> places@.len() == tags@.len() && starts@.len() == 128 && ends@.len() == 128
        && placed_in_order(tags@, places@, starts@, tags@.len() as int) && ended(tags@, starts@, ends@, tags@.len() as int),
))]
pub fn leg_spans(tags: &[i8], places: &[i32]) -> Option<(Vec<usize>, Vec<usize>)> {
    if places.len() != tags.len() { return None; }
    let mut starts: Vec<usize> = vec![0; 128];
    let mut ends: Vec<usize> = vec![0; 128];
    let mut row = 0;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|leg: i8| #[trigger] rank(tags@, leg, 0) == 0 by { reveal(rank); }
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            row <= tags@.len(), places@.len() == tags@.len(), starts@.len() == 128, ends@.len() == 128,
            placed_in_order(tags@, places@, starts@, row as int), ended(tags@, starts@, ends@, row as int),
        decreases tags@.len() - row,
    ))]
    while row < tags.len() {
        let tag = tags[row];
        if tag < 0 || places[row] < 0 { return None; }
        let (leg, place) = (tag as usize, places[row] as usize);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(ends@[tag as int] == starts@[tag as int] + rank(tags@, tag, row as int));
            assert forall|other: i8| #[trigger] rank(tags@, other, row + 1)
                == rank(tags@, other, row as int) + if other == tag { 1nat } else { 0nat } by { reveal(rank); }
            // A leg that has no row yet is that of none of the rows in front.
            assert forall|r: int| 0 <= r < row && #[trigger] tags@[r] == tag implies rank(tags@, tag, row as int) > 0 by {}
        }
        if ends[leg] == 0 { starts[leg] = place; } else if ends[leg] != place { return None; }
        ends[leg] = place + 1;
        row += 1;
    }
    Some((starts, ends))
}

/// The last byte of a bitmap of `rows` bits with nothing behind them. `None` where `last` is that byte already.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    rows % 8 != 0 ==> (out is None <==> last == last & (0xffu8 >> ((8 - rows % 8) as u8))),
    out matches Some(clean) ==> clean != last
        && forall|at: u8| at < 8 ==> (#[trigger] (clean >> at) & 1u8 == 1u8 <==> in_front(rows, at) && (last >> at) & 1u8 == 1u8),
    out is None ==>
        forall|at: u8| at < 8 ==> (#[trigger] (last >> at) & 1u8 == 1u8 <==> in_front(rows, at) && (last >> at) & 1u8 == 1u8),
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

/// Inclusive byte positions for a slice that Arrow writes byte-aligned with a partial last byte.
/// Unaligned slices are repacked by Arrow and complete bytes have no padding.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> offset % 8 == 0 && rows % 8 != 0,
    out matches Some((first, last)) ==> first == offset / 8 && last == offset / 8 + rows / 8 && first <= last,
))]
pub fn partial_bitmap_span(offset: usize, rows: usize) -> Option<(usize, usize)> {
    if offset % 8 != 0 || rows % 8 == 0 { return None; }
    let first = offset / 8;
    Some((first, first + rows / 8))
}

/// Whether exact IPC spans can use the bitmap without clearing padding.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> offset % 8 != 0 || rows % 8 == 0 || {
        let last = offset / 8 + rows / 8;
        last < buffer@.len() && buffer@[last] == buffer@[last] & (0xffu8 >> ((8 - rows % 8) as u8))
    },
))]
pub fn span_bitmap_matches(buffer: &[u8], offset: usize, rows: usize) -> bool {
    let last = match partial_bitmap_span(offset, rows) { Some((_, last)) => last, None => return true };
    if last >= buffer.len() { return false; }
    cleaned_last_byte(buffer[last], rows).is_none()
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn only_a_borrowed_partial_byte_needs_clean_padding() {
        assert_eq!(partial_bitmap_span(8, 9), Some((1, 2)));
        assert_eq!(partial_bitmap_span(1, 9), None);
        assert_eq!(partial_bitmap_span(8, 8), None);
        assert!(span_bitmap_matches(&[255, 255, 1], 8, 9));
        assert!(!span_bitmap_matches(&[255, 255, 3], 8, 9));
        assert!(!span_bitmap_matches(&[255, 255], 8, 9));
        assert!(span_bitmap_matches(&[255, 255], 1, 9));
    }

    #[test]
    fn offsets_count_from_the_slice() {
        assert_eq!((moved_offset(7, 5, 0), moved_offset(7, 5, 10), moved_offset(5, 5, 0)), (Some(2), Some(12), Some(0)));
        assert_eq!((moved_offset(4, 5, 0), moved_offset(1, 0, usize::MAX)), (None, None));
    }

    #[test]
    fn the_legs_of_a_slice_lie_without_a_gap() {
        let (starts, ends) = leg_spans(&[4, 7, 4, 127, 4], &[2, 0, 3, 9, 4]).unwrap();
        assert_eq!((starts[4], ends[4], starts[7], ends[7], starts[127], ends[127]), (2, 5, 0, 1, 9, 10));
        assert_eq!((starts[5], ends[5], starts.len(), ends.len()), (0, 0, 128, 128));
        assert_eq!((leg_spans(&[4, 4], &[0, 2]), leg_spans(&[4, 4], &[1, 0])), (None, None));
        assert_eq!((leg_spans(&[-1], &[0]), leg_spans(&[0], &[-1]), leg_spans(&[0], &[])), (None, None, None));
    }

    #[test]
    fn only_bits_behind_the_rows_are_cleared() {
        assert_eq!((cleaned_last_byte(0xff, 3), cleaned_last_byte(0b101, 3), cleaned_last_byte(0xff, 8)), (Some(0b111), None, None));
        assert_eq!((cleaned_last_byte(0b1000, 11), cleaned_last_byte(0b0100, 11)), (Some(0), None));
    }
}
