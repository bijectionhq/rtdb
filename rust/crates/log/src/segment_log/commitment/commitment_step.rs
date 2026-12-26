//! Stored and opened record tags, accepted pages and birth traversal.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(super) enum Representation {
    Opened,
    Stored,
}

pub(super) enum BirthRead {
    Fork,
    Retained,
    Earlier,
}

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn agrees(bytes: Seq<u8>, tag: Seq<u8>, n: int) -> bool {
    forall|i: int| 0 <= i < n ==> (#[trigger] bytes[i]) == tag[i]
}

pub open spec fn fits(size: int, width: int, n: int) -> bool {
    0 <= n <= width && n <= size
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires width > 0,
    ensures out + 1 == width,
))]
pub(super) fn family_width(width: usize) -> usize {
    width - 1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (fits(size as int, width as int, n as int)),
))]
pub(super) fn prefix_fits(size: usize, width: usize, n: usize) -> bool {
    n <= size && n <= width
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires fits(bytes@.len() as int, tag@.len() as int, n as int),
    ensures out <==> (agrees(bytes@, tag@, n as int)),
))]
pub(super) fn prefix_matches(bytes: &[u8], tag: &[u8], n: usize) -> bool {
    let mut i = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= n,
            n <= bytes@.len(),
            n <= tag@.len(),
            forall|j: int| 0 <= j < i ==> (#[trigger] bytes@[j]) == tag@[j],
        decreases n - i,
    ))]
    while i < n {
        if bytes[i] != tag[i] { return false; }
        i += 1;
    }
    true
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (fits(bytes@.len() as int, tag@.len() as int, n as int) && agrees(bytes@, tag@, n as int)),
))]
pub(super) fn has_tag(bytes: &[u8], tag: &[u8], n: usize) -> bool {
    prefix_fits(bytes.len(), tag.len(), n) && prefix_matches(bytes, tag, n)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires record@.len() > 0,
    ensures out <==> (bytes@.len() >= record@.len() - 1 && agrees(bytes@, record@, record@.len() - 1)),
))]
pub(super) fn record_family(bytes: &[u8], record: &[u8]) -> bool {
    has_tag(bytes, record, family_width(record.len()))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (out is Opened) <==> (bytes@.len() >= opened@.len() && agrees(bytes@, opened@, opened@.len() as int)),
))]
pub(super) fn representation(bytes: &[u8], opened: &[u8]) -> Representation {
    if has_tag(bytes, opened, opened.len()) { Representation::Opened } else { Representation::Stored }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (page == segment),
))]
pub(super) fn page_segment(page: u128, segment: u128) -> bool {
    page == segment
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if same { row } else { None },
))]
pub(super) fn accepted_index(same: bool, row: Option<usize>) -> Option<usize> {
    if same { row } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match fenced { Some(last) => last, None => inherited },
))]
pub(super) fn predecessor_end(fenced: Option<u64>, inherited: u64) -> u64 {
    match fenced {
        Some(last) => last,
        None => inherited,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (out is Fork) <==> fork,
        (out is Retained) <==> (!fork && empty),
        (out is Earlier) <==> (!fork && !empty),
))]
pub(super) fn birth_read(fork: bool, empty: bool) -> BirthRead {
    if fork { BirthRead::Fork } else if empty { BirthRead::Retained } else { BirthRead::Earlier }
}
