#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Computes the exclusive end index `[first, first + n)` of a non-empty Merkle range proof within `size`, or `None`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(end) ==> n > 0 && end as int == first as int + n as int && end <= size,
    out is None ==> n == 0 || first as int + n as int > size as int,
))]
pub fn range_proof_end(first: u64, n: u64, size: u64) -> Option<u64> {
    if n == 0 {
        return None;
    }
    match first.checked_add(n) {
        Some(end) if end <= size => Some(end),
        _ => None,
    }
}

/// Whether a decoded Merkle `TreeRoot` respects `max_leaves` and uses the canonical empty root when empty.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (size <= max_leaves && (size != 0 || root_is_empty)),
))]
pub fn tree_root_valid(size: u64, max_leaves: u64, root_is_empty: bool) -> bool {
    size <= max_leaves && (size != 0 || root_is_empty)
}

/// The exclusive end index `first + n` of a range proof over `n` leaves, or `None` on overflow.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(end) ==> end as int == first as int + n as int,
    out is None ==> first as int + n as int > u64::MAX as int,
))]
pub fn merkle_run_end(first: u64, n: usize) -> Option<u64> {
    first.checked_add(n as u64)
}
