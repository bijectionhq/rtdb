//! Admission and even division of a connection budget among ingress workers.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn admissible(total: usize, count: usize, limit: usize) -> bool {
    0 < count <= total <= limit
}

pub open spec fn allotted(base: usize, remainder: usize, index: usize) -> int {
    if index < remainder && base < usize::MAX { base as int + 1 } else { base as int }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (0 < count <= total),
))]
pub(crate) fn covers_workers(total: usize, count: usize) -> bool {
    count > 0 && total >= count
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> total <= limit,
))]
pub(crate) fn within_limit(total: usize, limit: usize) -> bool {
    total <= limit
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> admissible(total, count, limit),
))]
pub(crate) fn admit_budget(total: usize, count: usize, limit: usize) -> bool {
    covers_workers(total, count) && within_limit(total, limit)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires count > 0,
    ensures out == total / count,
))]
pub(crate) fn base_share(total: usize, count: usize) -> usize {
    total / count
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires count > 0,
    ensures out == total % count, out < count,
))]
pub(crate) fn extras(total: usize, count: usize) -> usize {
    total % count
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> index < remainder,
))]
pub(crate) fn earns_extra(index: usize, remainder: usize) -> bool {
    index < remainder
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == allotted(base, remainder, index),
))]
pub(crate) fn worker_share(base: usize, remainder: usize, index: usize) -> usize {
    if earns_extra(index, remainder) && base < usize::MAX { base + 1 } else { base }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if admissible(total, count, limit) {
        Some(allotted((total / count) as usize, (total % count) as usize, index) as usize)
    } else { None },
))]
pub(crate) fn quota(total: usize, count: usize, index: usize, limit: usize) -> Option<usize> {
    if !admit_budget(total, count, limit) {
        return None;
    }
    Some(worker_share(base_share(total, count), extras(total, count), index))
}
