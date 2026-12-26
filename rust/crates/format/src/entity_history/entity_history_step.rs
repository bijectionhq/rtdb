//! History frame admission, bounded writes and range partitioning.

#![forbid(unsafe_code)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
    pub open spec fn complete_header(nulls: usize) -> bool { nulls == 0 }

    pub open spec fn valid_range(nulls: usize, fenced: bool) -> bool {
        complete_header(nulls) && fenced
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == complete_header(nulls),
))]
pub(crate) fn header_present(nulls: usize) -> bool {
    nulls == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == valid_range(nulls, fenced),
))]
pub(crate) fn fenced_rows(nulls: usize, fenced: bool) -> bool {
    nulls == 0 && fenced
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (blocks == 1),
))]
pub(crate) fn single_batch(blocks: usize) -> bool {
    blocks == 1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (length >= 4 && (!continuation || length >= 8)),
))]
pub(crate) fn prefix_complete(length: usize, continuation: bool) -> bool {
    length >= 4 && (!continuation || length >= 8)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires used <= limit,
    ensures out <==> (used as int + requested as int <= limit as int),
))]
pub(crate) fn range_fits(used: usize, requested: usize, limit: usize) -> bool {
    requested <= limit - used
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires used as int + written as int <= usize::MAX as int,
    ensures out as int == used as int + written as int,
))]
pub(crate) fn written_length(used: usize, written: usize) -> usize {
    used + written
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires first <= rows,
    ensures out as int == if (first as int + width as int) < (rows as int) { first as int + width as int } else { rows as int },
))]
pub(crate) fn range_end(first: usize, width: usize, rows: usize) -> usize {
    if width < rows - first { first + width } else { rows }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if bytes as int + 4096 <= usize::MAX as int { Some((bytes + 4096) as usize) } else { None },
))]
pub(crate) fn encode_reservation(bytes: usize) -> Option<usize> {
    bytes.checked_add(4096)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (bytes == declared as usize),
))]
pub(crate) fn authenticated_length(bytes: usize, declared: u32) -> bool {
    bytes == declared as usize
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires header <= length, width > 0,
    ensures out == (((length as int - header as int) / width as int) as u32),
))]
pub(crate) fn entry_count(length: usize, header: usize, width: usize) -> u32 {
    ((length - header) / width) as u32
}
