//! Placement of a contiguous ciphertext extent in the FIFO ring.
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> len == 0 || len > capacity,
        out matches Some(start) ==> start as int + len as int <= capacity as int,
        out matches Some(start) ==> start == 0 || start == cursor,
))]
pub(crate) fn placement(cursor: u64, len: u64, capacity: u64) -> Option<u64> {
    if len == 0 || len > capacity { return None; }
    Some(if cursor > capacity - len { 0 } else { cursor })
}

/// Starting at zero also retires the unused tail of the preceding lap.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ((offset <= start && start < end) || (offset == 0 && start >= cursor)),
))]
pub(crate) fn evict(start: u64, offset: u64, end: u64, cursor: u64) -> bool {
    (offset <= start && start < end) || (offset == 0 && start >= cursor)
}
