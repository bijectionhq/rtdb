//! Projection coverage, count seeding and the two debt key families.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn seed<T>(base: Option<T>, covered: bool) -> Option<Option<T>> {
    if covered { None } else { Some(base) }
}

pub open spec fn edits_needed(changes: usize, upgrade: bool) -> bool {
    changes > 0 || upgrade
}

pub open spec fn tag(due: bool) -> u8 {
    if due { 1 } else { 0 }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (entries > 0),
))]
pub(crate) fn marker_present(entries: usize) -> bool {
    entries != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!covered && enrollments > 0),
))]
pub(crate) fn needs_backfill(covered: bool, enrollments: usize) -> bool {
    !covered && enrollments != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == !edits_needed(changes, upgrade),
))]
pub(crate) fn skip_edits(changes: usize, upgrade: bool) -> bool {
    changes == 0 && !upgrade
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires covered ==> base is Some,
    ensures out == seed(base, covered),
))]
pub(crate) fn seed_counts<T>(base: Option<T>, covered: bool) -> Option<Option<T>> {
    if covered { None } else { Some(base) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (base && covered),
))]
pub(crate) fn read_saved(base: bool, covered: bool) -> bool {
    base && covered
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == !empty,
))]
pub(crate) fn store_count(empty: bool) -> bool {
    !empty
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == tag(due),
))]
pub(crate) fn family_tag(due: bool) -> u8 {
    if due { 1 } else { 0 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == 0,
))]
pub(crate) fn counts_suffix() -> u8 {
    family_tag(false)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == 1,
))]
pub(crate) fn due_suffix() -> u8 {
    family_tag(true)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if rows == 0 { None } else { Some(0usize) },
))]
pub(crate) fn count_index(rows: usize) -> Option<usize> {
    if rows == 0 { None } else { Some(0) }
}
