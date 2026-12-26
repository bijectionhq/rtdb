//! A local pass refreshes its root between retirement, compaction and section publication.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Work<T> {
    Retire(T),
    Compact(T),
    Sections(T),
    Done,
}

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn deferred(unchanged: bool, applied: bool) -> bool {
    unchanged && applied
}

pub(super) open spec fn remaining<T>(root: Option<T>, unchanged: bool, applied: bool) -> Work<T> {
    match root {
        None => Work::Done,
        Some(next) => if deferred(unchanged, applied) { Work::Done } else { Work::Sections(next) },
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == Work::Retire(root),
))]
pub(super) fn retire<T>(root: T) -> Work<T> {
    Work::Retire(root)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == Work::Compact(root),
))]
pub(super) fn compact<T>(root: T) -> Work<T> {
    Work::Compact(root)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == Work::Sections(root),
))]
pub(super) fn sections<T>(root: T) -> Work<T> {
    Work::Sections(root)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match root { Some(r) => Work::Retire(r), None => Work::Done },
))]
pub(super) fn start<T>(root: Option<T>) -> Work<T> {
    match root {
        Some(r) => retire(r),
        None => Work::Done,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match root { Some(r) => Work::Compact(r), None => Work::Done },
))]
pub(super) fn retired<T>(root: Option<T>) -> Work<T> {
    match root {
        Some(r) => compact(r),
        None => Work::Done,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == deferred(unchanged, applied),
))]
pub(super) fn defer_sections(unchanged: bool, applied: bool) -> bool {
    applied && unchanged
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == remaining(Some(next), unchanged, applied),
))]
pub(super) fn section_plan<T>(next: T, unchanged: bool, applied: bool) -> Work<T> {
    if defer_sections(unchanged, applied) { Work::Done } else { sections(next) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == remaining(root, unchanged, applied),
))]
pub(super) fn compacted<T>(root: Option<T>, unchanged: bool, applied: bool) -> Work<T> {
    match root {
        Some(next) => section_plan(next, unchanged, applied),
        None => Work::Done,
    }
}
