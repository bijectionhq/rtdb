//! Memory retained by a decoded page and the ordered words of a row digest.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn retained(decoded: usize, reserved: usize) -> usize {
    if decoded < reserved { decoded } else { reserved }
}

pub open spec fn packed(first: u64, second: u64) -> u128 {
    ((first as u128) << 64u128) | (second as u128)
}

pub open spec fn times(system: i64, lower: i64, upper: i64) -> (u64, u128) {
    (system as u64, packed(lower as u64, upper as u64))
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == retained(decoded, reserved),
))]
pub(crate) fn page_bytes(decoded: usize, reserved: usize) -> usize {
    if decoded <= reserved { decoded } else { reserved }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (row < count),
))]
pub(crate) fn has_row(row: usize, count: usize) -> bool {
    row < count
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires row < usize::MAX,
    ensures out == row + 1,
))]
pub(crate) fn next_row(row: usize) -> usize {
    row + 1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == time as u64,
))]
pub(crate) fn time_word(time: i64) -> u64 {
    time as u64
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == packed(first, second),
))]
pub(crate) fn pair(first: u64, second: u64) -> u128 {
    ((first as u128) << 64) | (second as u128)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == packed(lower as u64, upper as u64),
))]
pub(crate) fn valid_window(lower: i64, upper: i64) -> u128 {
    pair(time_word(lower), time_word(upper))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == times(system, lower, upper),
))]
pub(crate) fn time_fields(system: i64, lower: i64, upper: i64) -> (u64, u128) {
    (time_word(system), valid_window(lower, upper))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (out.0, out.1) == times(system, lower, upper),
        out.2 == packed(version, ordinal),
))]
pub(crate) fn coordinates(system: i64, lower: i64, upper: i64, version: u64, ordinal: u64) -> (u64, u128, u128) {
    let (stamp, window) = time_fields(system, lower, upper);
    (stamp, window, pair(version, ordinal))
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn digest_words_preserve_the_original_big_endian_fields() {
    let (system, window, order) = coordinates(-1, i64::MIN, 17, u64::MAX, 42);
    assert_eq!(system.to_be_bytes(), (-1i64).to_be_bytes());
    assert_eq!(window.to_be_bytes().as_slice(), [i64::MIN.to_be_bytes(), 17i64.to_be_bytes()].concat());
    assert_eq!(order.to_be_bytes().as_slice(), [u64::MAX.to_be_bytes(), 42u64.to_be_bytes()].concat());
    assert!(!has_row(next_row(0), 1));
    assert_eq!(page_bytes(15, 10), 10);
}
