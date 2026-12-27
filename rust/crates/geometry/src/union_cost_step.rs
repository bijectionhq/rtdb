//! Transient allocations and the retained entry decision for a canonical union.

use super::{contributions::Contributions, union_step};

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum ComponentChange {
    Insert(Contributions),
    Increment(Contributions),
    Overflow,
}

/// Reserve the entire temporary vector, including keys already present in the union.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if entries * width > usize::MAX { usize::MAX as int } else { entries * width },
))]
pub(super) fn array_bytes(entries: usize, width: usize) -> usize {
    entries.saturating_mul(width)
}

/// Re-admission reserves sixteen times the retained size of the assembled geometry.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if retained * 16 > usize::MAX { usize::MAX as int } else { retained * 16 },
))]
pub(super) fn admission_bytes(retained: usize) -> usize {
    array_bytes(retained, 16)
}

/// Only an insertion needs room for a new key and its value.
/// A duplicate carries the checked total, so a failed addition cannot reserve another component.
/// Saturation still exceeds every component limit once the collection itself is counted.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match retained {
        None => {
            &&& out == ComponentChange::Insert(added)
            &&& *final(growth) == if *old(growth) == usize::MAX { usize::MAX as int } else { *old(growth) + 1 }
        },
        Some(before) => {
            &&& before.count() >= 1
            &&& *final(growth) == *old(growth)
            &&& !(out is Insert)
            &&& (out is Overflow) == (before.count() + added.count() > u64::MAX)
            &&& out matches ComponentChange::Increment(total) ==> total.count() == before.count() + added.count()
        },
    },
))]
pub(super) fn stage_component(
    retained: Option<Contributions>,
    added: Contributions,
    growth: &mut usize,
) -> ComponentChange {
    match union_step::apply_count(retained, added) {
        None => ComponentChange::Overflow,
        Some(total) => match retained {
            None => {
                *growth = (*growth).saturating_add(1);
                ComponentChange::Insert(total)
            },
            Some(_) => ComponentChange::Increment(total),
        },
    }
}
