//! S3-FIFO decisions and half-open free extent bounds.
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
