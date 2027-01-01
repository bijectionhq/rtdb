//! What one funded event slab admits: the bits of a null map, the room a packed column needs, and the bounds on its payload.
//!
//! `rust/crates/format` verifies this file in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The most payload bytes that one packed column copies into the slab. A larger column has its own buffers.
pub(super) const PAYLOAD_LIMIT: usize = 4096;

/// The fixed-width part of a packed column, with one cell more than it names: the leading zero of offsets, or as much padding
/// as aligns the first value.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Slots {
    None,
    /// Cells of four bytes.
    Words(usize),
    /// Cells of eight bytes.
    Longs(usize),
}

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn bitmap(rows: int) -> int { (rows + 7) / 8 }

pub(super) open spec fn slots_len(slots: Slots) -> int {
    match slots {
        Slots::None => 0,
        Slots::Words(cells) => 4 * (cells + 1),
        Slots::Longs(cells) => 8 * (cells + 1),
    }
}

pub(super) open spec fn nulls_len(null_rows: Option<usize>) -> int {
    match null_rows {
        Some(rows) => bitmap(rows as int),
        None => 0,
    }
}
}

/// The bytes of a map with one bit for each row.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == bitmap(rows as int)))]
pub(super) fn bitmap_bytes(rows: usize) -> usize {
    let whole = rows / 8;
    if rows % 8 == 0 { whole } else { whole + 1 }
}

/// How many rows the next byte of a map holds.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires row < rows,
    ensures
        0 < out <= 8,
        row + out <= rows,
        out == 8 || row + out == rows,
))]
pub(super) fn byte_rows(row: usize, rows: usize) -> usize {
    let left = rows - row;
    if left < 8 { left } else { 8 }
}

/// Sets the bit of one row, lowest first, and leaves the others.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires offset < 8,
    ensures out == if set { byte | (1u8 << offset) } else { byte },
))]
pub(super) fn with_bit(byte: u8, offset: u32, set: bool) -> u8 {
    if set { byte | (1u8 << offset) } else { byte }
}

/// A sum that stays at or below `limit`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(sum) ==> sum == held + more,
    out is Some <==> held + more <= limit,
))]
pub(super) fn grown(held: usize, more: usize, limit: usize) -> Option<usize> {
    if held <= limit && more <= limit - held { Some(held + more) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(bytes) ==> bytes == slots_len(slots),
    out is None ==> slots_len(slots) > usize::MAX,
))]
fn slot_bytes(slots: Slots) -> Option<usize> {
    match slots {
        Slots::None => Some(0),
        Slots::Words(cells) => if cells < usize::MAX / 4 { Some(4 * (cells + 1)) } else { None },
        Slots::Longs(cells) => if cells < usize::MAX / 8 { Some(8 * (cells + 1)) } else { None },
    }
}

/// Whether a column fits what is left of the budget of a slab that holds `held` bytes. `null_rows` is none for a column
/// without a null, which stores no map.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> held + slots_len(slots) + payload + nulls_len(null_rows) <= budget,
))]
pub(super) fn admits(held: usize, slots: Slots, payload: usize, null_rows: Option<usize>, budget: usize) -> bool {
    let Some(fixed) = slot_bytes(slots) else { return false; };
    let nulls = match null_rows {
        Some(rows) => bitmap_bytes(rows),
        None => 0,
    };
    let Some(with_slots) = grown(held, fixed, budget) else { return false; };
    let Some(with_payload) = grown(with_slots, payload, budget) else { return false; };
    nulls <= budget - with_payload
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> legs == 3 && put && !redacted,
))]
pub(super) fn plain_put_union(legs: usize, put: bool, redacted: bool) -> bool {
    legs == 3 && put && !redacted
}

/// Reserve fixed-width cells and the additional bytes for variable data or alignment.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if rows * width + extra <= usize::MAX { rows * width + extra } else { usize::MAX as int },
))]
pub(super) fn capacity(rows: usize, width: usize, extra: usize) -> usize {
    rows.saturating_mul(width).saturating_add(extra)
}

/// Each offset vector includes a leading zero and an eight-byte alignment allowance.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if 4 * rows + 12 + data <= usize::MAX { 4 * rows + 12 + data } else { usize::MAX as int },
))]
pub(super) fn with_offsets(rows: usize, data: usize) -> usize {
    capacity(rows, 4, data.saturating_add(12))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn plain_put_excludes_redactions_and_extra_legs() {
        assert!(plain_put_union(3, true, false));
        assert!(!plain_put_union(3, false, false));
        assert!(!plain_put_union(3, true, true));
        assert!(!plain_put_union(4, true, false));
    }

    #[test]
    fn slab_estimates_include_both_list_offset_vectors_and_saturate() {
        assert_eq!(with_offsets(2, with_offsets(3, 5)), 49);
        assert_eq!(capacity(2, 8, 12), 28);
        assert_eq!(capacity(usize::MAX, 2, 0), usize::MAX);
        assert_eq!(with_offsets(1, usize::MAX), usize::MAX);
        assert!(admits(1, Slots::Longs(9), 0, Some(9), 83));
        assert!(!admits(1, Slots::Longs(9), 0, Some(9), 82));
    }

    #[test]
    fn a_column_is_admitted_up_to_the_last_byte_of_the_budget() {
        assert!(admits(10, Slots::Words(3), 5, Some(9), 33));
        assert!(!admits(10, Slots::Words(3), 5, Some(9), 32));
        assert!(admits(0, Slots::Longs(2), 0, None, 24));
        assert!(!admits(0, Slots::Longs(2), 0, None, 23));
        assert!(!admits(0, Slots::Words(usize::MAX), 0, None, usize::MAX));
        assert!(!admits(1, Slots::None, usize::MAX, None, usize::MAX));
    }

    #[test]
    fn a_map_has_one_bit_for_each_row_and_no_empty_byte() {
        assert_eq!([0, 1, 8, 9].map(bitmap_bytes), [0, 1, 1, 2]);
        assert_eq!(bitmap_bytes(usize::MAX), usize::MAX / 8 + 1);
        assert_eq!((byte_rows(0, 9), byte_rows(8, 9)), (8, 1));
        assert_eq!(with_bit(with_bit(0, 0, true), 7, true), 0x81);
        assert_eq!(with_bit(0x81, 3, false), 0x81);
        assert_eq!(grown(4095, 1, PAYLOAD_LIMIT), Some(4096));
        assert_eq!(grown(4095, 2, PAYLOAD_LIMIT), None);
    }
}
