#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn budget_matches(supplied: usize, configured: usize) -> bool {
    supplied == configured
}

pub(super) open spec fn worker_count(parallelism: usize) -> int {
    parallelism as int - 1
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if budget_matches(supplied, configured) { Some(configured) } else { None }),
))]
pub(super) fn execution_budget(supplied: usize, configured: usize) -> Option<usize> {
    if supplied != configured { return None; }
    Some(configured)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires parallelism > 0,
    ensures out as int == worker_count(parallelism),
))]
pub(super) fn additional_workers(parallelism: usize) -> usize {
    parallelism - 1
}

/// Worker zero runs on the caller. Only its siblings consume the host's additional slots.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <= requested,
        out <= available,
        out == requested || out == available,
))]
pub(super) fn batch_siblings(requested: usize, available: usize) -> usize {
    if requested < available { requested } else { available }
}
