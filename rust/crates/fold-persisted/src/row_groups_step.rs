//! Page selection, memory retention, ordered digest words and readback checks.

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
    ensures out == match patched { Some(page) => page, None => original },
))]
pub(crate) fn page_to_write<'a, T>(original: &'a T, patched: Option<&'a T>) -> &'a T {
    match patched { Some(page) => page, None => original }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (read == written),
))]
pub(crate) fn same_page_count(read: usize, written: usize) -> bool {
    read == written
}

/// A mismatched digest already refuses the page. Only a matching page needs a settlement check.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires same_rows ==> call_requires(settled, ()),
    ensures
        !same_rows ==> out == Ok::<bool, E>(false),
        same_rows ==> call_ensures(settled, (), out),
))]
pub(crate) fn accepted_page<E, F: FnOnce() -> Result<bool, E>>(same_rows: bool, settled: F) -> Result<bool, E> {
    if same_rows { settled() } else { Ok(false) }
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
fn readback_requires_the_written_count_and_settled_rows() {
    assert_eq!(page_to_write(&1, None), &1);
    assert_eq!(page_to_write(&1, Some(&2)), &2);
    assert!(same_page_count(0, 0));
    assert!(!same_page_count(1, 2));
    assert!(!same_page_count(2, 1));
    assert_eq!(accepted_page::<(), _>(false, || panic!("mismatched rows")), Ok(false));
    assert_eq!(accepted_page(true, || Err(7)), Err(7));
    assert_eq!(accepted_page(true, || Ok::<_, ()>(false)), Ok(false));
    assert_eq!(accepted_page(true, || Ok::<_, ()>(true)), Ok(true));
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
