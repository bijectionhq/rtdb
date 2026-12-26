//! Space and accounting decisions for canonical union leaves.

use super::contributions::{Contributions, components_fit};

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// One new leaf and its enclosing collection must both fit.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (retained + 2 <= limit),
))]
pub(super) fn leaf_fits(retained: usize, limit: usize) -> bool {
    components_fit(retained, 1, limit)
}

/// Compute the count to install before touching any retained entry.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        retained is None ==> out == Some(added),
        retained matches Some(before) ==> {
            &&& before.count() >= 1
            &&& (out is Some) == (before.count() + added.count() <= u64::MAX)
            &&& out matches Some(total) ==> total.count() == before.count() + added.count()
        },
))]
pub(super) fn apply_count(retained: Option<Contributions>, added: Contributions) -> Option<Contributions> {
    match retained {
        Some(before) => before.combined(added),
        None => Some(added),
    }
}

/// The canonical key may already be charged when normalizing one input.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if key + value + 96 > usize::MAX { usize::MAX as int } else { key + value + 96 },
))]
pub(super) fn retained_charge(key: usize, value: usize) -> usize {
    key.saturating_add(value).saturating_add(96)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if leaves == 0 { 1usize } else { leaves }, out > 0,
))]
pub(super) fn search_size(leaves: usize) -> usize {
    if leaves == 0 { 1 } else { leaves }
}

/// Charge the key length at every search level, including the two endpoints.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == {
        let levels = if log + 2 > usize::MAX { usize::MAX as int } else { log + 2 };
        if bytes * levels > usize::MAX { usize::MAX as int } else { bytes * levels }
    },
))]
pub(super) fn search_levels(bytes: usize, log: usize) -> usize {
    bytes.saturating_mul(log.saturating_add(2))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is Some) == !ground,
        out matches Some(heights) ==> heights@.len() == 0,
))]
pub(super) fn needs_heights<T>(ground: bool) -> Option<Vec<T>> {
    if ground { None } else { Some(Vec::new()) }
}
