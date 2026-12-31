//! How the bytes of a series value lie on its pages, and how much of each page a prefix takes.
//!
//! `verification/verus/w40_c02_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The bytes of a full page. Only the last page of a value is shorter.
#[cfg_attr(verus_keep_ghost, verus::internal(open))]
pub(super) const PAGE: u64 = 262_144;

#[cfg(verus_keep_ghost)]
verus! {

/// `pages` pages hold `length` bytes, and no page is left empty.
pub(super) open spec fn paged(length: int, pages: int) -> bool {
    0 <= pages && length <= pages * 262_144 && (pages > 0 ==> (pages - 1) * 262_144 < length)
}

/// The bytes of the next page where `left` are left.
pub(super) open spec fn part(left: int) -> int { if left < 262_144 { left } else { 262_144 } }

}

/// Whether `pages` is the number of pages of a value of `length` bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> paged(length as int, pages as int)))]
pub(super) fn is_paged(length: u64, pages: u64) -> bool {
    let whole = length / 262_144;
    if length % 262_144 == 0 { pages == whole } else { pages > 0 && pages - 1 == whole }
}

/// How many of the `left` bytes the next page holds.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == part(left as int), out <= left))]
pub(super) fn part_of(left: u64) -> u64 {
    if left < 262_144 { left } else { 262_144 }
}

/// The memory that a load needs beside the value. A value of one page is handed on as it was read.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        length <= PAGE ==> out == 0,
        length > PAGE ==> out == PAGE,
))]
pub(super) fn scratch(length: u64) -> u64 {
    if length > PAGE { PAGE } else { 0 }
}

/// How many bytes of a page of `page` bytes a prefix of `wanted` takes that has `held` already.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires held <= wanted,
    ensures
        out <= page,
        held + out <= wanted,
        out == page || held + out == wanted,
))]
pub(super) fn taken(page: usize, wanted: usize, held: usize) -> usize {
    let rest = wanted - held;
    if page < rest { page } else { rest }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires held <= wanted,
    ensures out@ == page@.subrange(0, out@.len() as int),
        held + out@.len() <= wanted,
        out@.len() == page@.len() || held + out@.len() == wanted,
))]
pub(super) fn page_prefix(page: &[u8], wanted: usize, held: usize) -> &[u8] {
    page.split_at(taken(page.len(), wanted, held)).0
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn the_prefix_stops_copying_at_the_requested_byte() {
    let page = &[1, 2, 3];
    assert_eq!(page_prefix(page, 5, 1), page);
    assert_eq!(page_prefix(page, 5, 3), &[1, 2]);
    assert!(page_prefix(page, 5, 5).is_empty());
}

/// Replace the occurrences contributed by the records in one dirty set.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> (removed <= held && held - removed + added <= usize::MAX),
        out matches Some(count) ==> count as int == held - removed + added,
))]
pub(super) fn occurrences(held: usize, removed: usize, added: usize) -> Option<usize> {
    if removed > held { return None; }
    let rest = held - removed;
    if added > usize::MAX - rest { None } else { Some(rest + added) }
}
