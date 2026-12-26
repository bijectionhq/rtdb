//! What a statistics history admits: its window, the counts of its samples and the clocks of its partitions.
//!
//! `verification/verus/w29_c01_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn later(first: Option<i64>, second: Option<i64>) -> bool {
    first is Some && second is Some && first->0 > second->0
}

pub open spec fn within(at: u64, since: u64, through: u64) -> bool { since <= at <= through }

pub open spec fn stays(count: int) -> bool { count != 0 }

pub open spec fn possible_frequency(frequency: int, documents: int) -> bool { 1 <= frequency <= documents }

pub open spec fn same_zero(published: int, live: int) -> bool { live >= 0 && (published == 0 <==> live == 0) }

}

/// Whether the first of two known clocks reads later. An unknown clock is never ahead.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> later(first, second)))]
pub(super) fn runs_ahead(first: Option<i64>, second: Option<i64>) -> bool {
    match (first, second) {
        (Some(first), Some(second)) => first > second,
        _ => false,
    }
}

/// Whether the earliest deadline of a partition is another one than before.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> before != after))]
pub(super) fn minimum_moves(before: Option<i64>, after: Option<i64>) -> bool {
    match (before, after) {
        (Some(before), Some(after)) => before != after,
        (None, None) => false,
        _ => true,
    }
}

/// A histogram holds no counter at zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> stays(count as int)))]
pub(super) fn counter_stays(count: i128) -> bool {
    count != 0
}

/// A history says nothing of a cut before its first one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> at < since))]
pub(super) fn precedes_history(at: u64, since: u64) -> bool {
    at < since
}

/// Whether a read would admit more partitions than its budget holds.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> partitions > limit))]
pub(super) fn exceeds_budget(partitions: usize, limit: usize) -> bool {
    partitions > limit
}

/// Whether a sample lies outside the cuts that its place covers.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !within(at, since, through)))]
pub(super) fn outside_window(at: u64, since: u64, through: u64) -> bool {
    at < since || at > through
}

/// A published count is not negative and no later than its history.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> at <= through && value >= 0))]
pub(super) fn count_sample_holds(at: u64, through: u64, value: i128) -> bool {
    at <= through && value >= 0
}

/// A published frequency is no later than its history, and at least the threshold. A term that became rare has none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> at <= through && (value matches Some(frequency) ==> frequency >= threshold),
))]
pub(super) fn frequency_sample_holds(at: u64, through: u64, value: Option<i128>, threshold: i128) -> bool {
    match value {
        Some(frequency) => at <= through && frequency >= threshold,
        None => at <= through,
    }
}

/// A count is published as zero exactly while it is zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> same_zero(published as int, live as int)))]
pub(super) fn zero_boundary_holds(published: i128, live: i128) -> bool {
    live >= 0 && (published == 0) == (live == 0)
}

/// A term that is held stands in a document, and in no more of them than there are.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> possible_frequency(frequency as int, documents as int)))]
pub(super) fn frequency_in_corpus(frequency: i128, documents: i128) -> bool {
    frequency >= 1 && frequency <= documents
}
