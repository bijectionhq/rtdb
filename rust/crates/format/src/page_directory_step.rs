//! Page lookup, frame reads and checked directory size accounting.

#![forbid(unsafe_code)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
    pub open spec fn covers(maps: usize, pages: usize) -> bool { maps == pages }

    pub open spec fn in_directory(page: usize, pages: usize) -> bool { page < pages }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == covers(entries, pages),
))]
pub(crate) fn entries_cover_pages(entries: usize, pages: usize) -> bool {
    entries == pages
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == in_directory(page, pages),
))]
pub(crate) fn published_page(page: usize, pages: usize) -> bool {
    page < pages
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (dictionaries == 0),
))]
pub(crate) fn independent_frames(dictionaries: usize) -> bool {
    dictionaries == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (page < next),
))]
pub(crate) fn ordered_pair(page: usize, next: usize) -> bool {
    page < next
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (last == page),
))]
pub(crate) fn reuse_decision(last: usize, page: usize) -> bool {
    last == page
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == if page as int + 2 <= usize::MAX as int { page as int + 2 } else { usize::MAX as int },
))]
pub(crate) fn prefetch_page(page: usize) -> usize {
    page.saturating_add(2)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == if remaining < capacity { remaining as int } else { capacity as int },
))]
pub(crate) fn frame_chunk(remaining: u64, capacity: usize) -> usize {
    if remaining < capacity as u64 { remaining as usize } else { capacity }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if length as int * 8 <= usize::MAX as int { Some((length as int * 8) as usize) } else { None },
))]
pub(crate) fn serialization_bytes(length: usize) -> Option<usize> {
    length.checked_mul(8)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if length as int * 16 + 65536 <= usize::MAX as int { Some((length as int * 16 + 65536) as usize) } else { None },
))]
pub(crate) fn allocation_bytes(length: usize) -> Option<usize> {
    match length.checked_mul(16) {
        Some(bytes) => bytes.checked_add(65_536),
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if total as int + payload as int + 32 <= usize::MAX as int { Some((total as int + payload as int + 32) as usize) } else { None },
))]
pub(crate) fn salted_section(total: usize, payload: usize) -> Option<usize> {
    match payload.checked_add(32) {
        Some(bytes) => bytes.checked_add(total),
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if total as int + (if has_maps { 1int } else { 0int }) <= usize::MAX as int { Some((total as int + (if has_maps { 1int } else { 0int })) as usize) } else { None },
))]
pub(crate) fn section_flags(total: usize, has_maps: bool) -> Option<usize> {
    if has_maps { total.checked_add(1) } else { Some(total) }
}
