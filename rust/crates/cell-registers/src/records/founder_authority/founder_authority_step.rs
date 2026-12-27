//! Founder trust indexing, birth identity, and inheritance under contested writes.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Inheritance<T> {
    Commission,
    Settle,
    Open(T),
}

#[cfg(verus_keep_ghost)]
verus! {
    pub(crate) open spec fn slot(revision: u64, count: usize) -> Option<usize> {
        if 0 < revision <= count { Some((revision - 1) as usize) } else { None }
    }

    pub(crate) open spec fn current_slot(count: usize) -> Option<usize> {
        if count == 0 { None } else { Some((count - 1) as usize) }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires revision > 0,
    ensures out == slot(revision, count),
))]
pub(crate) fn trust_index(revision: u64, count: usize) -> Option<usize> {
    if revision > count as u64 { None } else { Some((revision - 1) as usize) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == current_slot(count),
))]
pub(crate) fn current_index(count: usize) -> Option<usize> {
    if count == 0 { None } else { Some(count - 1) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (left@ =~= right@),
))]
pub(crate) fn same_anchor(left: &[u8], right: &[u8]) -> bool {
    if left.len() != right.len() { return false; }
    let mut i = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= left.len(),
            left.len() == right.len(),
            forall|j: int| 0 <= j < i ==> #[trigger] left@[j] == right@[j],
        decreases left.len() - i,
    ))]
    while i < left.len() {
        if left[i] != right[i] { return false; }
        i += 1;
    }
    true
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (cell && database),
))]
pub(crate) fn same_founder(cell: bool, database: bool) -> bool {
    cell && database
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (founder && pool),
))]
pub(crate) fn same_birth(founder: bool, pool: bool) -> bool {
    founder && pool
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match recorded { Some(at) => at, None => i64::MIN }),
))]
pub(crate) fn effective_watermark(recorded: Option<i64>) -> i64 {
    match recorded { Some(at) => at, None => i64::MIN }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match record {
        None => Inheritance::Commission,
        Some((entry, true)) => Inheritance::Open(entry),
        Some((_, false)) => Inheritance::Settle,
    }),
))]
pub(crate) fn inheritance<T>(record: Option<(T, bool)>) -> Inheritance<T> {
    match record {
        None => Inheritance::Commission,
        Some((entry, true)) => Inheritance::Open(entry),
        Some((_, false)) => Inheritance::Settle,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if applied { Some(value) } else { None },
))]
pub(crate) fn installed<T>(applied: bool, value: T) -> Option<T> {
    if applied { Some(value) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match observed { Some((record, true)) => Some(record), Some((_, false)) | None => None }),
))]
pub(crate) fn seed_to_remove<T>(observed: Option<(T, bool)>) -> Option<T> {
    match observed {
        Some((record, true)) => Some(record),
        Some((_, false)) | None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match (certified, held) {
        (Some(bound), Some(current)) => if bound > current { Some(bound) } else { None },
        (Some(bound), None) => Some(bound),
        (None, _) => None,
    }),
))]
pub(crate) fn inherited_raise(certified: Option<u64>, held: Option<u64>) -> Option<u64> {
    match (certified, held) {
        (Some(bound), Some(current)) if bound <= current => None,
        (bound, _) => bound,
    }
}
