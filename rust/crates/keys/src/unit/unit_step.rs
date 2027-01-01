//! The lengths and ranges of a stored unit: its locator stands before the frame, and every offset counts it.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn stored(frame: u64, locator: u64) -> int { frame + locator }

pub(crate) open spec fn within(start: u64, end: u64, length: u64) -> bool { start <= end && end <= length }
}

/// Whether the keyring has a leaf for each page.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (pages <= leaves)))]
pub(crate) fn pages_fit(pages: u64, leaves: u64) -> bool {
    !(pages > leaves)
}

/// The stored length of a unit, unless it overflows.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> stored(frame, locator) <= u64::MAX,
    out matches Some(length) ==> length == stored(frame, locator),
))]
pub(crate) fn stored_end(frame: u64, locator: u64) -> Option<u64> {
    if frame <= u64::MAX - locator { Some(frame + locator) } else { None }
}

/// Whether a range runs forward and ends within the plaintext.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> within(start, end, length)))]
pub(crate) fn range_within(start: u64, end: u64, length: u64) -> bool {
    start <= end && end <= length
}

/// A range of the frame, counted from the beginning of the unit.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires start <= end, stored(end, locator) <= u64::MAX,
    ensures
        out.0 == stored(start, locator),
        out.1 == stored(end, locator),
        out.1 - out.0 == end - start,
))]
pub(crate) fn unit_range(start: u64, end: u64, locator: u64) -> (u64, u64) {
    (start + locator, end + locator)
}

/// Whether one request that begins at `from` still takes the chunk that ends at `end`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (from <= end && end - from <= target)))]
pub(crate) fn chunk_joins(from: u64, end: u64, target: u64) -> bool {
    from <= end && end - from <= target
}

/// The end of the chunk at `chunk`, if the unit has that one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> chunk < count,
    out matches Some(next) ==> next == chunk + 1 && next <= count,
))]
pub(crate) fn chunk_after(chunk: usize, count: usize) -> Option<usize> {
    if chunk < count { Some(chunk + 1) } else { None }
}

/// Whether a layout covers the plaintext to its last byte.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (layout == plaintext)))]
pub(crate) fn layout_tiles(layout: u64, plaintext: u64) -> bool {
    layout == plaintext
}

/// The first byte that a cursor still has to give. One past the address space gives none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    position <= length ==> out == position,
    position > length ==> out == length,
))]
pub(crate) fn cursor_start(position: u64, length: usize) -> usize {
    if position < length as u64 { position as usize } else { length }
}

/// Where the first chunk of a unit begins, unless its header overflows.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> locator + header <= usize::MAX,
    out matches Some(start) ==> start == locator + header,
))]
pub(crate) fn body_start(locator: usize, header: usize) -> Option<usize> {
    if header <= usize::MAX - locator { Some(locator + header) } else { None }
}

/// The bytes to reserve for a sealed unit, as far as they can be counted.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    plaintext + locator + spare <= usize::MAX ==> out == plaintext + locator + spare,
    plaintext + locator + spare > usize::MAX ==> out == plaintext,
))]
pub(crate) fn seal_capacity(plaintext: usize, locator: usize, spare: usize) -> usize {
    if locator <= usize::MAX - plaintext && spare <= usize::MAX - plaintext - locator {
        plaintext + locator + spare
    } else {
        plaintext
    }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_verify)]
pub(crate) enum PageSource<T> { Cached(T), Fill, Derive }

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Derive <==> page != 0,
        out is Fill <==> page == 0 && cached is None,
        out is Cached <==> page == 0 && cached is Some,
        out matches PageSource::Cached(key) ==> cached == Some(key),
))]
pub(crate) fn page_source<T>(page: u32, cached: Option<T>) -> PageSource<T> {
    match (page, cached) {
        (0, Some(key)) => PageSource::Cached(key),
        (0, None) => PageSource::Fill,
        (_, _) => PageSource::Derive,
    }
}
