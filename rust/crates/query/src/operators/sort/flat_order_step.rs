//! Binding a flat key and forming its order-preserving word.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn bit_word(value: bool) -> u64 { if value { 1 } else { 0 } }

pub open spec fn comparison(left: u64, right: u64) -> i8 {
    if left < right { -1i8 } else if left > right { 1i8 } else { 0i8 }
}

pub open spec fn padded(bytes: Seq<u8>, at: int) -> u8 {
    if 0 <= at < bytes.len() { bytes[at] } else { 0 }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!variable_bytes && !fixed_bytes),
))]
// lean-link: bound_cutoff = RTDB.Query.RankCutoff.wordDecides
pub(super) fn word_decides(variable_bytes: bool, fixed_bytes: bool) -> bool {
    !variable_bytes && !fixed_bytes
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (agreement is None || agreement == Some(true)),
))]
pub(super) fn kind_fits(agreement: Option<bool>) -> bool {
    match agreement {
        None => true,
        Some(same) => same,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (validity != Some(false)),
))]
pub(super) fn present(validity: Option<bool>) -> bool {
    match validity {
        Some(valid) => valid,
        None => true,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == bit_word(value),
))]
pub(super) fn boolean_word(value: bool) -> u64 {
    if value { 1 } else { 0 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == value as int,
))]
pub(super) fn widen(value: i32) -> i64 {
    value as i64
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == comparison(left, right),
))]
pub(super) fn compare_words(left: u64, right: u64) -> i8 {
    if left == right { 0 } else if left < right { -1 } else { 1 }
}

#[allow(clippy::indexing_slicing, reason = "The index is below the slice length.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == padded(bytes@, at as int),
))]
pub(super) fn prefix_byte(bytes: &[u8], at: usize) -> u8 {
    if at < bytes.len() { bytes[at] } else { 0 }
}

#[allow(clippy::indexing_slicing, reason = "Each slot of the eight-byte word is filled once.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures forall|i: int| 0 <= i < 8 ==> #[trigger] out@[i] == padded(bytes@, i),
))]
pub(super) fn prefix(bytes: &[u8]) -> [u8; 8] {
    if bytes.len() >= 8 {
        let full = [bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7]];
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|i: int| 0 <= i < 8 implies #[trigger] full@[i] == padded(bytes@, i) by {
                assert(i == 0 || i == 1 || i == 2 || i == 3 || i == 4 || i == 5 || i == 6 || i == 7);
            }
        }
        return full;
    }
    let mut word = [0u8; 8];
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= 8,
            forall|i: int| 0 <= i < at ==> #[trigger] word@[i] == padded(bytes@, i),
        decreases 8 - at,
    ))]
    while at < 8 {
        word[at] = prefix_byte(bytes, at);
        at += 1;
    }
    word
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (rows >= 2048 && width > 0 && width <= 8),
))]
pub(super) fn use_radix(rows: usize, width: usize) -> bool {
    rows >= 2048 && width > 0 && width <= 8
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (varying | (first ^ word)),
))]
pub(super) fn variation(varying: u64, first: u64, word: u64) -> u64 {
    varying | (first ^ word)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires shift < 64,
    ensures out as u64 == ((word >> shift) & 255u64),
))]
pub(super) fn digit(word: u64, shift: u64) -> u8 {
    let shifted = word >> shift;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert((shifted & 255u64) <= 255u64) by (bit_vector);
    }
    (shifted & 255u64) as u8
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires shift < 64,
    ensures out <==> (((varying >> shift) & 255u64) != 0 || (has_null && shift == 56)),
))]
pub(super) fn needs_pass(varying: u64, shift: u64, has_null: bool) -> bool {
    digit(varying, shift) != 0 || (shift == 56 && has_null)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires shift < 64,
    ensures
        out <= 256,
        word is None ==> out == (if nulls_first { 0usize } else { 256usize }),
        word matches Some(value) ==> out as int == (
            if descending { 255 - (((value >> shift) & 255u64) as int) }
            else { ((value >> shift) & 255u64) as int }
        ) + (if nulls_first { 1int } else { 0int }),
))]
pub(super) fn radix_bucket(word: Option<u64>, shift: u64, descending: bool, nulls_first: bool) -> usize {
    match word {
        None => if nulls_first { 0 } else { 256 },
        Some(value) => {
            let byte = digit(value, shift) as usize;
            let rank = if descending { 255 - byte } else { byte };
            if nulls_first { rank + 1 } else { rank }
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> rows <= 16,
))]
pub(super) fn compare_ties(rows: usize) -> bool {
    rows <= 16
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> rows <= 8,
))]
pub(super) fn compare_suffixes(rows: usize) -> bool {
    rows <= 8
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <= left.len() && out <= right.len(),
        forall|i: int| 0 <= i < out ==> #[trigger] left@[i] == right@[i],
        out < left.len() && out < right.len() ==> left@[out as int] != right@[out as int],
))]
pub(super) fn common_bytes(left: &[u8], right: &[u8]) -> usize {
    let mut matched = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            matched <= left.len() && matched <= right.len(),
            forall|i: int| 0 <= i < matched ==> #[trigger] left@[i] == right@[i],
        decreases left.len() - matched,
    ))]
    while matched < left.len() && matched < right.len() {
        if prefix_byte(left, matched) != prefix_byte(right, matched) { return matched; }
        matched += 1;
    }
    matched
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (slot == null || slot == end),
))]
pub(super) fn terminal_bucket(slot: usize, null: usize, end: usize) -> bool {
    slot == null || slot == end
}

pub(super) enum BucketWork { Done, Recurse, Tail }

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Done <==> (terminal || size <= 1),
        out is Recurse <==> (!terminal && 1 < size <= rows / 2),
        out is Tail <==> (!terminal && size > 1 && size > rows / 2),
))]
pub(super) fn bucket_work(size: usize, rows: usize, terminal: bool) -> BucketWork {
    if terminal || size <= 1 { BucketWork::Done }
    else if size > rows / 2 { BucketWork::Tail }
    else { BucketWork::Recurse }
}

/// None is SQL NULL. Some(None) is the end of a present value, distinct from a zero byte.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <= 257,
        next is None ==> out == (if nulls_first { 0usize } else { 257usize }),
        next == Some(None) ==> out as int == (if descending { 256int } else { 0int }) + (if nulls_first { 1int } else { 0int }),
        next matches Some(Some(byte)) ==> out as int == (if descending { 255 - byte as int } else { byte as int + 1 })
            + (if nulls_first { 1int } else { 0int }),
))]
#[inline]
pub(super) fn byte_bucket(next: Option<Option<u8>>, descending: bool, nulls_first: bool) -> usize {
    let Some(present) = next else { return if nulls_first { 0 } else { 257 } };
    let symbol = match present { Some(byte) => byte as usize + 1, None => 0 };
    let directed = if descending { 256 - symbol } else { symbol };
    directed + if nulls_first { 1 } else { 0 }
}

/// Permit one block's worth of extra visits to buckets that shrink by less than an eighth.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        largest <= rows - rows / 8 ==> out == Some(remaining),
        largest > rows - rows / 8 ==> (out is Some <==> remaining >= largest),
        out matches Some(left) ==> (largest > rows - rows / 8 ==> left as int + largest == remaining),
))]
pub(super) fn remaining_skew(remaining: usize, rows: usize, largest: usize) -> Option<usize> {
    if largest > rows - rows / 8 { remaining.checked_sub(largest) } else { Some(remaining) }
}

#[cfg(test)]
mod radix_tests {
    use super::*;

    #[test]
    fn byte_order_boundaries_and_tail_selection() {
        assert!(compare_ties(16));
        assert!(!compare_ties(17));
        assert!(compare_suffixes(8));
        assert!(!compare_suffixes(9));
        assert!(terminal_bucket(257, 257, 0));
        assert!(terminal_bucket(0, 257, 0));
        assert!(!terminal_bucket(1, 257, 0));
        assert!(matches!(bucket_work(50, 50, true), BucketWork::Done));
        assert!(matches!(bucket_work(1, 50, false), BucketWork::Done));
        assert!(matches!(bucket_work(25, 50, false), BucketWork::Recurse));
        assert!(matches!(bucket_work(26, 50, false), BucketWork::Tail));
    }

    #[test]
    fn common_bytes_stops_at_first_difference_or_either_end() {
        assert_eq!(common_bytes(b"abc", b"axc"), 1);
        assert_eq!(common_bytes(b"ab", b"abc"), 2);
        assert_eq!(common_bytes(b"abc", b"ab"), 2);
        assert_eq!(common_bytes(b"", b""), 0);
    }

    #[test]
    fn radix_requires_large_blocks_with_bounded_key_width() {
        assert!(use_radix(2048, 1));
        assert!(use_radix(2048, 8));
        assert!(!use_radix(2047, 2));
        assert!(!use_radix(2048, 0));
        assert!(!use_radix(2048, 9));
    }

    #[test]
    fn only_differing_digits_and_final_null_separation_need_passes() {
        let mask = variation(1, 0x100, 0x200);
        assert!(needs_pass(mask, 0, false));
        assert!(needs_pass(mask, 8, false));
        assert!(!needs_pass(mask, 16, true));
        assert!(!needs_pass(mask, 56, false));
        assert!(needs_pass(0, 56, true));
    }

    #[test]
    fn direction_reverses_only_present_buckets() {
        for descending in [false, true] {
            assert_eq!(radix_bucket(None, 8, descending, true), 0);
            assert_eq!(radix_bucket(None, 8, descending, false), 256);
        }
        assert_eq!(radix_bucket(Some(0xff00), 8, false, true), 256);
        assert_eq!(radix_bucket(Some(0xff00), 8, true, true), 1);
        assert_eq!(radix_bucket(Some(0xff00), 8, true, false), 0);
    }
}

/// Mixed tuples sort the leading key separately before resolving ties.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (width > 1 && has_bytes),
))]
pub(super) fn use_byte_order(width: usize, has_bytes: bool) -> bool {
    has_bytes && width > 1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> nulls == Some(0usize),
))]
pub(super) fn dense_column(nulls: Option<usize>) -> bool {
    matches!(nulls, Some(0))
}

#[test]
fn byte_keys_split_tuples_and_never_fit_dense_words() {
    assert!(!use_byte_order(1, true));
    assert!(!use_byte_order(2, false));
    assert!(use_byte_order(2, true));
    assert!(!dense_column(None));
    assert!(!dense_column(Some(1)));
    assert!(dense_column(Some(0)));
}
