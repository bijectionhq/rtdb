//! Pure verified decision and capacity-arithmetic steps for `builders.rs`.
//!
//! Covers checked buffer length growth, bitmap byte-boundary and growth rules,
//! null-buffer omission, fixed-size binary width/capacity/nulls arithmetic,
//! map key/value length parity, run-end length advancement, and dictionary
//! interner byte accounting.
//!
//! `verification/verus/w8_ffc_steps` mounts this file and `rust/crates/columnar` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Computes `current + count` without overflowing `usize`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (current as int + count as int <= usize::MAX as int)
            ==> out == Some((current + count) as usize),
        (current as int + count as int > usize::MAX as int)
            ==> out is None,
))]
pub fn buffer_new_len(current: usize, count: usize) -> Option<usize> {
    if count <= usize::MAX - current {
        Some(current + count)
    } else {
        None
    }
}

/// Whether appending a bit at `bit_index` starts a new byte in a bit-packed bitmap.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (bit_index % 8usize == 0usize),
))]
pub fn bitmap_needs_byte(bit_index: usize) -> bool {
    bit_index % 8 == 0
}

/// Number of clear (false) bits added by appending `count` copies of `value`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        value ==> out == 0usize,
        !value ==> out == count,
))]
pub fn bitmap_clear_count(count: usize, value: bool) -> usize {
    if value {
        0
    } else {
        count
    }
}

/// Whether a bitmap byte backing must grow to hold `required_bytes`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (required_bytes > current_bytes),
))]
pub fn bitmap_growth_needed(current_bytes: usize, required_bytes: usize) -> bool {
    required_bytes > current_bytes
}

/// The bits that a bitmap must hold once it leaves its all-valid form: those asked for, and never fewer than it has filled.
/// `None` where the bitmap is written out already.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> lazy,
        out matches Some(reach) ==> reach >= filled && reach >= bits && (reach == filled || reach == bits),
))]
pub fn lazy_reach(lazy: bool, filled: usize, bits: usize) -> Option<usize> {
    if !lazy {
        None
    } else if bits > filled {
        Some(bits)
    } else {
        Some(filled)
    }
}

/// Whether a validity bitmap can be omitted as `None` because every slot is valid.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (false_count == 0usize),
))]
pub fn bitmap_null_buffer_omitted(false_count: usize) -> bool {
    false_count == 0
}

/// Validates a non-negative `FixedSizeBinary` byte width and widens it to `usize`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        byte_width < 0i32 <==> out is None,
        byte_width >= 0i32 ==> out == Some(byte_width as usize),
))]
pub fn fixed_binary_width_valid(byte_width: i32) -> Option<usize> {
    if byte_width < 0 {
        None
    } else {
        Some(byte_width as usize)
    }
}

/// Computes `capacity * width` in bytes for `FixedSizeBinary` preallocation without overflow.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(v) ==> v as int == capacity as int * width as int,
        out is None ==> capacity as int * width as int > usize::MAX as int,
))]
pub fn fixed_binary_byte_capacity(capacity: usize, width: usize) -> Option<usize> {
    match capacity.checked_mul(width) {
        Some(v) => Some(v),
        None => None,
    }
}

/// Whether an input slice has the exact declared width of a `FixedSizeBinary` column.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (value_len == width),
))]
pub fn fixed_binary_value_fits(value_len: usize, width: usize) -> bool {
    value_len == width
}

/// Computes the new byte length after appending `count` null slots of byte width `width`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(end) ==> end as int == current_len as int + count as int * width as int,
        out is None ==> current_len as int + count as int * width as int > usize::MAX as int,
))]
pub fn fixed_binary_nulls_end(current_len: usize, count: usize, width: usize) -> Option<usize> {
    let add = match count.checked_mul(width) {
        Some(v) => v,
        None => return None,
    };
    buffer_new_len(current_len, add)
}

/// Whether a map builder's keys and values children have equal length before closing an entry.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (keys_len == values_len),
))]
pub fn map_lengths_equal(keys_len: usize, values_len: usize) -> bool {
    keys_len == values_len
}

/// Advances a run-end builder's logical length by a strictly positive `run_length`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is Some) <==> (run_length > 0usize && logical_len as int + run_length as int <= usize::MAX as int),
        out matches Some(next) ==> (next as int == logical_len as int + run_length as int && next > logical_len),
))]
pub fn run_next_len(logical_len: usize, run_length: usize) -> Option<usize> {
    if run_length == 0 {
        return None;
    }
    buffer_new_len(logical_len, run_length)
}

/// Saturating accumulation of charged dictionary interner bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (held as int + added as int <= usize::MAX as int)
            ==> out as int == held as int + added as int,
        (held as int + added as int > usize::MAX as int)
            ==> out == usize::MAX,
))]
pub fn dict_interner_accumulate(held: usize, added: usize) -> usize {
    if added <= usize::MAX - held {
        held + added
    } else {
        usize::MAX
    }
}

/// Whether a dictionary builder still holds charged interner bytes to release.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (held > 0usize),
))]
pub fn dict_release_needed(held: usize) -> bool {
    held > 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (lazy && !value),
))]
pub(crate) fn materialize_bit(lazy: bool, value: bool) -> bool {
    lazy && !value
}

#[test]
fn only_first_clear_materializes_all_true_bits() {
    assert!(materialize_bit(true, false));
    assert!(!materialize_bit(true, true));
    assert!(!materialize_bit(false, false));
    assert!(!materialize_bit(false, true));
}
