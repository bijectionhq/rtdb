//! What a version of a part costs, how a part reads its rows, and which rows an erase settles the bounds of.
//!
//! `verification/verus/w33_c06_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// What one version costs, with the entry of its end where its row has one.
pub open spec fn version_cost(ends: bool, version: u64, end: u64) -> int {
    if ends { version + end } else { version as int }
}

/// A timeline is charged for its slices only where a bound counts them, standing or being seeded.
pub open spec fn charged_by_slice(valid_time: bool, bounded: bool, seeded: bool) -> bool {
    valid_time && (bounded || seeded)
}

}

/// The bytes that each version of a row takes from its part. A cost past the largest number fills any part.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if version_cost(ends, version, end) <= u64::MAX { version_cost(ends, version, end) } else { u64::MAX as int },
))]
pub(crate) fn version_charge(ends: bool, version: u64, end: u64) -> u64 {
    if !ends {
        version
    } else if end <= u64::MAX - version {
        version + end
    } else {
        u64::MAX
    }
}

/// Whether a part reads its rows one by one: its budget is no more than the least that a part can have.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> budget <= least))]
pub(crate) fn reads_singly(budget: u64, least: u64) -> bool {
    budget <= least
}

/// Whether the erase settles each visible slice of a row, and not only the row that stands at the cut.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> charged_by_slice(valid_time, bounded, seeded)))]
pub(crate) fn counts_slices(valid_time: bool, bounded: bool, seeded: bool) -> bool {
    valid_time && (bounded || seeded)
}

/// The rows whose bounds an erase settles: every slice where slices are counted, and otherwise the row that ends.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        slices matches Some(slices) ==> out@ == slices@,
        slices is None ==> (ended matches Some(ended) ==> out@ == Seq::<T>::empty().push(ended)),
        slices is None && ended is None ==> out@.len() == 0,
))]
pub(crate) fn settled_rows<T>(slices: Option<Vec<T>>, ended: Option<T>) -> Vec<T> {
    match slices {
        Some(slices) => slices,
        None => {
            let mut rows: Vec<T> = Vec::new();
            if let Some(ended) = ended { rows.push(ended); }
            rows
        }
    }
}
