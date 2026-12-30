//! S3-FIFO admission, read validation, publication and half-open extent bounds.
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> start > end || len == 0 || start as int + len as int > end as int,
        out matches Some(next) ==> next as int == start as int + len as int && next <= end,
))]
pub(crate) fn placement(start: u64, end: u64, len: u64) -> Option<u64> {
    if start > end || len == 0 || len > end - start { return None; }
    Some(start + len)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == capacity / 10, out <= capacity,
))]
pub(crate) fn small_budget(capacity: u64) -> u64 {
    capacity / 10
}

/// A single large page may occupy an otherwise empty queue.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (count >= limit || (used > 0 && used as int + len as int > budget as int)),
))]
pub(crate) fn pressure(used: u64, len: u64, budget: u64, count: usize, limit: usize) -> bool {
    count >= limit || (used > 0 && (used > budget || len > budget - used))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <= 3, out as int == if freq < 3 { freq as int + 1 } else { 3 },
))]
pub(crate) fn hit(freq: u8) -> u8 {
    if freq < 3 { freq + 1 } else { 3 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (freq >= 1),
))]
pub(crate) fn promote(freq: u8) -> bool {
    freq != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> freq == 0,
        out matches Some(next) ==> next as int + 1 == freq as int,
))]
pub(crate) fn second_chance(freq: u8) -> Option<u8> {
    if freq == 0 { None } else { Some(freq - 1) }
}

const MAX_FILL_BYTES: usize = 4 << 20;
const MAX_SLICE_SOURCE: usize = 256 << 10;

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (0 < len && len <= MAX_FILL_BYTES && len as int <= capacity as int
        && match range {
            None => true,
            Some((start, end)) => start as int + len as int == end as int,
        }),
))]
pub(crate) fn accepts_fill(len: usize, capacity: u64, range: Option<(u64, u64)>) -> bool {
    if len == 0 || len > MAX_FILL_BYTES || len as u64 > capacity { return false; }
    match range {
        None => true,
        Some((start, end)) => start <= end && end - start == len as u64,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (queued == current && !duplicate),
))]
pub(crate) fn needs_write(queued: u64, current: u64, duplicate: bool) -> bool {
    queued == current && !duplicate
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!failed && queued == current),
))]
pub(crate) fn publish(failed: bool, queued: u64, current: u64) -> bool {
    !failed && queued == current
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (end as int <= len as int && len <= MAX_SLICE_SOURCE),
))]
pub(crate) fn can_slice(end: u64, len: usize) -> bool {
    end <= len as u64 && len <= MAX_SLICE_SOURCE
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (actual == expected && digest_matches == Some(true)),
))]
pub(crate) fn valid_read(actual: usize, expected: usize, digest_matches: Option<bool>) -> bool {
    actual == expected && matches!(digest_matches, Some(true))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if whole { requested } else { None }),
))]
pub(crate) fn slice_range(whole: bool, requested: Option<(u64, u64)>) -> Option<(u64, u64)> {
    if whole { requested } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> start as int + len as int > usize::MAX as int,
        out matches Some(end) ==> end as int == start as int + len as int,
))]
pub(crate) fn extent_end(start: usize, len: usize) -> Option<usize> {
    start.checked_add(len)
}
