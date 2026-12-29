//! Directory edits depend on occurrence counts, while publication depends on page membership.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(super) enum DigestSource<'a, T> { Empty, Single(&'a T), Multipart(&'a T, &'a [T]) }

#[allow(clippy::indexing_slicing, reason = "The single-page branch has exactly one element.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Empty <==> pages@.len() == 0,
        out is Single <==> pages@.len() == 1,
        out matches DigestSource::Single(page) ==> *page == pages@[0],
        out is Multipart <==> pages@.len() > 1,
        out matches DigestSource::Multipart(first, rest) ==>
            *first == pages@[0] && rest@ == pages@.subrange(1, pages@.len() as int),
))]
pub(super) fn digest_source<T>(pages: &[T]) -> DigestSource<'_, T> {
    if pages.is_empty() { return DigestSource::Empty; }
    if pages.len() == 1 { DigestSource::Single(&pages[0]) } else { DigestSource::Multipart(&pages[0], pages.split_at(1).1) }
}

pub(super) enum Revision {
    Unchanged,
    Retire,
    Store(usize),
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn installable(count: usize, occupied: bool) -> bool {
    count > 0 && !occupied
}

pub(super) open spec fn membership(before: bool, after: bool) -> Option<bool> {
    if before == after { None } else { Some(after) }
}

pub(super) open spec fn action(held: usize, count: usize) -> Revision {
    if held == count { Revision::Unchanged }
    else if count == 0 { Revision::Retire }
    else { Revision::Store(count) }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == installable(count, occupied)))]
pub(super) fn may_install(count: usize, occupied: bool) -> bool {
    count != 0 && !occupied
}

/// A change of owner alone neither publishes nor removes the page.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires before || after,
    ensures out == membership(before, after),
))]
pub(super) fn page_change(before: bool, after: bool) -> Option<bool> {
    if !before { Some(true) } else if !after { Some(false) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (length == wanted && count == occurrences),
))]
pub(super) fn entry_matches(length: u64, count: usize, wanted: u64, occurrences: usize) -> bool {
    length == wanted && count == occurrences
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == action(held, count)))]
pub(super) fn revision(held: usize, count: usize) -> Revision {
    if count == held { return Revision::Unchanged; }
    if count == 0 { Revision::Retire } else { Revision::Store(count) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> stored == Some(wanted),
))]
pub(super) fn has_length(stored: Option<u64>, wanted: u64) -> bool {
    match stored { Some(length) => length == wanted, None => false }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match prior {
        None => out == Some(0usize),
        Some((old, count)) => if old == length { out == Some(count) } else { out is None },
    },
))]
pub(super) fn prior_count(prior: Option<(u64, usize)>, length: u64) -> Option<usize> {
    match prior {
        None => Some(0),
        Some((old, count)) => if old == length { Some(count) } else { None },
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> wanted > length,
))]
pub(super) fn prefix_fits(wanted: usize, length: u64) -> bool {
    wanted as u64 <= length
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires actual == expected ==> call_requires(digest_matches, ()),
    ensures if actual == expected { call_ensures(digest_matches, (), out) } else { !out },
))]
pub(super) fn authenticated<F: FnOnce() -> bool>(actual: u64, expected: u64, digest_matches: F) -> bool {
    actual == expected && digest_matches()
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Some <==> received == expected && received <= remaining,
        out matches Some(left) ==> left + received == remaining,
))]
pub(super) fn page_remainder(remaining: u64, expected: u64, received: u64) -> Option<u64> {
    if received != expected || received > remaining { None } else { Some(remaining - received) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> bytes == width,
))]
pub(super) fn full_first_page(bytes: usize, width: usize) -> bool {
    bytes == width
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <= length, out <= boundary, out == length || out == boundary,
))]
pub(super) fn page_end(length: usize, boundary: usize) -> usize {
    if length < boundary { length } else { boundary }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> pages == 0,
))]
pub(super) fn needs_source(pages: usize) -> bool {
    pages > 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Some <==> size <= usize::MAX,
        out matches Some(n) ==> n == size,
))]
pub(super) fn resident_size(size: u64) -> Option<usize> {
    if size <= usize::MAX as u64 { Some(size as usize) } else { None }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn directory_size_includes_the_native_limit() {
    assert_eq!(resident_size(usize::MAX as u64), Some(usize::MAX));
    assert_eq!(resident_size(u64::MAX), usize::try_from(u64::MAX).ok());
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    #[test]
    fn only_a_single_page_supplies_the_value_digest() {
        use super::{DigestSource, digest_source};
        assert!(matches!(digest_source::<u8>(&[]), DigestSource::Empty));
        assert!(matches!(digest_source(&[7]), DigestSource::Single(&7)));
        assert!(matches!(digest_source(&[7, 8, 9]), DigestSource::Multipart(&7, &[8, 9])));
    }

    #[test]
    fn only_the_last_page_can_be_short() {
        assert!(!super::full_first_page(3, 4));
        assert!(super::full_first_page(4, 4));
        assert_eq!(super::page_end(6, 4), 4);
        assert_eq!(super::page_end(6, 8), 6);
        assert!(!super::needs_source(0));
        assert!(super::needs_source(1));
    }
}
