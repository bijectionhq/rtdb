//! Places, sequences and bounds of one retained release history.
//!
//! `verification/verus/w32_c09_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Where a cursor stands against the retained releases.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Place {
    /// Below the baseline, whose releases are gone.
    Below,
    /// At the baseline itself.
    Baseline,
    /// At the retained release with this index.
    Release(usize),
    /// Above every release.
    Above,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn placed(baseline: u64, retained: usize, after: u64) -> Place {
    if after < baseline {
        Place::Below
    } else if after == baseline {
        Place::Baseline
    } else if after - baseline <= retained {
        Place::Release((after - baseline - 1) as usize)
    } else {
        Place::Above
    }
}

/// How many retained releases a cursor at this place has seen.
pub(super) open spec fn passed(place: Place) -> int {
    match place {
        Place::Release(at) => at + 1,
        _ => 0,
    }
}

pub(super) open spec fn spans(baseline: u64, retained: usize, limit: usize) -> bool {
    retained <= limit && baseline + retained <= u64::MAX
}

}

/// Whether a population names one scope for its head, its predecessor and itself.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> prior_same && next_same,
))]
pub(super) fn keeps_scope(prior_same: bool, next_same: bool) -> bool {
    prior_same && next_same
}

/// Whether a release comes after the head. One at the head itself would give two answers for one sequence.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> head < next,
))]
pub(super) fn advances(head: u64, next: u64) -> bool {
    head < next
}

/// Whether an image can hold so many releases above its baseline.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> spans(baseline, retained, limit),
))]
pub(super) fn is_lawful_span(baseline: u64, retained: usize, limit: usize) -> bool {
    retained <= limit && retained as u64 <= u64::MAX - baseline
}

/// The sequence of the newest release. A history of a lawful span never reaches the end of the numbers here.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if baseline + retained <= u64::MAX { baseline + retained } else { u64::MAX as int },
))]
pub(super) fn head_sequence(baseline: u64, retained: usize) -> u64 {
    let retained = retained as u64;
    if retained <= u64::MAX - baseline { baseline + retained } else { u64::MAX }
}

/// The sequence after `sequence`, or `None` once the numbers are used up.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> sequence == u64::MAX,
        out matches Some(next) ==> next == sequence + 1,
))]
pub(super) fn next_sequence(sequence: u64) -> Option<u64> {
    if sequence < u64::MAX { Some(sequence + 1) } else { None }
}

/// Whether the oldest release has to go before another one comes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> retained == limit,
))]
pub(super) fn is_full(retained: usize, limit: usize) -> bool {
    retained == limit
}

/// Where a cursor at `after` stands.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == placed(baseline, retained, after),
        out matches Place::Release(at) ==> at < retained,
))]
pub(super) fn place(baseline: u64, retained: usize, after: u64) -> Place {
    if after < baseline {
        return Place::Below;
    }
    let distance = after - baseline;
    if distance == 0 {
        Place::Baseline
    } else if distance <= retained as u64 {
        Place::Release((distance - 1) as usize)
    } else {
        Place::Above
    }
}

/// How many retained releases a reader leaves out that has seen the one at `at`, or none of them.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        at is None ==> out == 0,
        at matches Some(i) ==> out == if i < usize::MAX { i + 1 } else { usize::MAX as int },
))]
pub(super) fn seen_releases(at: Option<usize>) -> usize {
    match at {
        None => 0,
        Some(i) => if i < usize::MAX { i + 1 } else { usize::MAX },
    }
}

/// Whether a reader that has seen so many releases has seen all of them.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> seen == retained,
))]
pub(super) fn is_current(seen: usize, retained: usize) -> bool {
    seen == retained
}
