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

/// The free index supplies the predecessor and the end, if any, at the exact right boundary.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> start == end,
        out matches Some(span) ==> {
            &&& span.0 == match left {
                Some((lo, hi)) => if hi == start { lo } else { start },
                None => start,
            }
            &&& span.1 == match right {
                Some(hi) => hi,
                None => end,
            }
        },
))]
pub(crate) fn released_span(
    start: u64, end: u64, left: Option<(u64, u64)>, right: Option<u64>,
) -> Option<(u64, u64)> {
    if start == end { return None; }
    let mut lo = start;
    if let Some((before, after)) = left {
        if after == start { lo = before; }
    }
    Some((lo, right.unwrap_or(end)))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 == capacity / 10, out.0 as int + out.1 as int == capacity as int,
))]
pub(crate) fn queue_budgets(capacity: u64) -> (u64, u64) {
    let small = capacity / 10;
    (small, capacity - small)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (entries > main_limit),
))]
pub(crate) fn trim_ghost(entries: usize, main_limit: usize) -> bool {
    entries > main_limit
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

pub(crate) const MAX_FILL_BYTES: usize = 4 << 20;
pub(crate) const MAX_SLICE_SOURCE: usize = 256 << 10;

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!bypass && 0 < len && len <= MAX_FILL_BYTES && len as int <= capacity as int
        && match range {
            None => true,
            Some((start, end)) => start as int + len as int == end as int,
        }),
))]
pub(crate) fn accepts_fill(bypass: bool, len: usize, capacity: u64, range: Option<(u64, u64)>) -> bool {
    if bypass { return false; }
    if len == 0 || len > MAX_FILL_BYTES || len as u64 > capacity { return false; }
    match range {
        None => true,
        Some((start, end)) => start <= end && end - start == len as u64,
    }
}

/// The same destination governs both space reservation and publication after the write.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Destination {
    Small,
    Main,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> queued != current || duplicate,
        (out == Some(Destination::Small)) <==> queued == current && !duplicate && !ghost_hit,
        (out == Some(Destination::Main)) <==> queued == current && !duplicate && ghost_hit,
))]
pub(crate) fn fill_target(queued: u64, current: u64, duplicate: bool, ghost_hit: bool) -> Option<Destination> {
    if queued != current || duplicate { return None; }
    if ghost_hit { Some(Destination::Main) } else { Some(Destination::Small) }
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

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (scope_matches && key_matches),
))]
pub(crate) fn same_object(scope_matches: bool, key_matches: bool) -> bool {
    scope_matches && key_matches
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> actual == expected,
))]
pub(crate) fn hash_candidate(actual: usize, expected: usize) -> bool {
    actual == expected
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is None <==> queued != current || same_digest == Some(true),
        (out == Some(Destination::Small)) <==> queued == current && same_digest != Some(true) && !ghost_hit,
        (out == Some(Destination::Main)) <==> queued == current && same_digest != Some(true) && ghost_hit,
))]
pub(crate) fn fill_queue(queued: u64, current: u64, same_digest: Option<bool>, ghost_hit: bool) -> Option<Destination> {
    let duplicate = match same_digest { Some(equal) => equal, None => false };
    fill_target(queued, current, duplicate, ghost_hit)
}
