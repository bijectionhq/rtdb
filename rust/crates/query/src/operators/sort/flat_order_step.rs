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
