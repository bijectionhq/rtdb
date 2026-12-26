//! Selecting an image and checking the positions of its witnessed manifest.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A missing row differs from the refusal recorded against a present one.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Image<T, U, E> {
    Missing,
    Refused(E),
    Live(T, U),
}

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: certified_cut
pub(super) open spec fn selected(search: Result<usize, usize>) -> Option<usize> {
    match search { Ok(index) => Some(index), Err(_insertion) => None }
}

pub(super) open spec fn paired<T, U>(cut: Option<T>, end: Option<U>) -> Option<(T, U)> {
    match (cut, end) {
        (Some(c), Some(e)) => Some((c, e)),
        _ => None,
    }
}

pub(super) open spec fn next(before: u64) -> Option<u64> {
    if before < u64::MAX { Some((before + 1) as u64) } else { None }
}

// lean-link: certified_cut
pub(super) open spec fn adjacent(before: u64, position: u64) -> bool {
    position == before + 1
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == selected(search)))]
// lean-link: certified_cut = RTDB.System.RegionReturn.manifestSlot
pub(super) fn found(search: Result<usize, usize>) -> Option<usize> {
    match search { Ok(index) => Some(index), Err(_) => None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == paired(cut, end)))]
pub(super) fn pair<T, U>(cut: Option<T>, end: Option<U>) -> Option<(T, U)> {
    match (cut, end) {
        (Some(row), Some(verdict)) => Some((row, verdict)),
        _ => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == match entry {
    None => Image::Missing,
    Some((cut, Ok(end))) => Image::Live(cut, end),
    Some((_, Err(error))) => Image::Refused(error),
}))]
pub(super) fn image<T, U, E>(entry: Option<(T, Result<U, E>)>) -> Image<T, U, E> {
    match entry {
        None => Image::Missing,
        Some((cut, Ok(end))) => Image::Live(cut, end),
        Some((_, Err(reason))) => Image::Refused(reason),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (*end) is Ok))]
pub(super) fn restorable<T, E>(end: &Result<T, E>) -> bool {
    matches!(end, Ok(_))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == paired(Some(cut), census)))]
pub(super) fn with_census<T, U>(cut: T, census: Option<U>) -> Option<(T, U)> {
    match census { Some(at) => Some((cut, at)), None => None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == next(before)))]
pub(super) fn manifest_position(before: u64) -> Option<u64> {
    before.checked_add(1)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == !adjacent(before, position)))]
// lean-link: certified_cut = RTDB.System.RegionReturn.suffixGap
pub(super) fn suffix_gap(before: u64, position: u64) -> bool {
    match manifest_position(before) {
        Some(next) => position != next,
        None => true,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn an_insertion_point_has_no_image_and_a_present_refusal_is_preserved() {
    assert_eq!(found(Err(2)), None);
    assert_eq!(found(Ok(2)), Some(2));
    assert_eq!(pair(None::<u8>, Some(5)), None);
    assert!(matches!(image(pair(Some(42), None::<Result<u8, u8>>)), Image::Missing));
    assert!(matches!(image(Some((42, Err::<u8, _>(3)))), Image::Refused(3)));
    assert!(matches!(image(Some((42, Ok::<_, u8>(5)))), Image::Live(42, 5)));
    assert!(!restorable(&Err::<u8, _>(3)));
    assert_eq!(with_census(42, None::<i64>), None);
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn the_last_position_is_reachable_but_cannot_be_followed() {
    assert_eq!(manifest_position(u64::MAX), None);
    assert!(!suffix_gap(u64::MAX - 1, u64::MAX));
    assert!(suffix_gap(u64::MAX, 0));
    assert!(suffix_gap(2, 4));
}
