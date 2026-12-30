//! Packed group positions, fixed cell hashes and admission of flat Arrow key readers.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Zero is reserved for an empty slot, so the final row number is one below u32::MAX.
#[inline]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> number < u32::MAX,
        out matches Some(word) ==> (word > 0 && word - 1 == number),
))]
pub(super) fn place_word(number: usize) -> Option<u32> {
    if number < u32::MAX as usize { Some((number as u32) + 1) } else { None }
}

/// The reserved zero decodes to the one number that cannot occupy a slot.
/// Place supplies only nonzero words.
#[inline]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        word > 0 ==> out + 1 == word,
        word == 0 ==> out == u32::MAX,
))]
pub(super) fn place_number(word: u32) -> usize {
    word.wrapping_sub(1) as usize
}

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn fixed_word(truth: Option<bool>) -> u64 {
    match truth {
        None => 0x9e37_79b9_7f4a_7c15u64,
        Some(false) => 0x1319_8a2e_0370_7344u64,
        Some(true) => 0x243f_6a88_85a3_08d3u64,
    }
}
}

/// Null and the two Boolean cells have distinct contributions to a composite key.
#[inline]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == fixed_word(truth)))]
pub(super) fn fixed_hash(truth: Option<bool>) -> u64 {
    match truth {
        None => 0x9e37_79b9_7f4a_7c15,
        Some(false) => 0x1319_8a2e_0370_7344,
        Some(true) => 0x243f_6a88_85a3_08d3,
    }
}

/// Without a validity mask every physical value is present.
#[inline]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> valid == Some(false)))]
pub(super) fn is_missing(valid: Option<bool>) -> bool {
    matches!(valid, Some(false))
}

/// A direct reader needs exactly one cell per row and cannot discard extension metadata.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> rows == expected && same_type && metadata == 0,
))]
pub(super) fn is_flat(rows: usize, expected: usize, same_type: bool, metadata: usize) -> bool {
    rows == expected && same_type && metadata == 0
}

/// A declared bottom type cannot supply a value, even from a populated Arrow array.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> nothing != Some(true)))]
pub(super) fn holds_cells(nothing: Option<bool>) -> bool {
    !matches!(nothing, Some(true))
}

/// A supplied logical type must agree with the physical key kind.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> agrees != Some(false)))]
pub(super) fn kind_stands(agrees: Option<bool>) -> bool {
    !matches!(agrees, Some(false))
}

/// A mask with no missing cells can be discarded.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> missing > 0))]
pub(super) fn reads_nulls(missing: usize) -> bool {
    missing != 0
}

/// A masked physical slot has no readable key. A missing mask means every slot is valid.
#[inline]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires valid != Some(false) ==> call_requires(read, ()),
    ensures
        valid == Some(false) ==> out == null,
        valid != Some(false) ==> call_ensures(read, (), out),
))]
pub(super) fn read_cell_step<T, F: FnOnce() -> T>(valid: Option<bool>, null: T, read: F) -> T {
    if is_missing(valid) { null } else { read() }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn masked_keys_do_not_read_the_physical_value() {
    assert_eq!(read_cell_step(Some(false), 0, || panic!()), 0);
    assert_eq!(read_cell_step(Some(true), 0, || 3), 3);
    assert_eq!(read_cell_step(None, 0, || 4), 4);
}
