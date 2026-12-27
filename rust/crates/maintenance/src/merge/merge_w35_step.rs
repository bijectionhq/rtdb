//! What a merge says of the rows that it reads, and of those that it writes.
//!
//! `verification/verus/w35_c03_steps` mounts this file, and its crate verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// An indexed output takes no row without its cell. Any other one takes it, and only the first of a file is told.
pub(super) open spec fn met(indexed: bool, told: bool) -> MetCell {
    if indexed { MetCell::Refused } else if told { MetCell::Known } else { MetCell::First }
}

/// Only an output with the column tells a recency: its own where rows are dealt by date, and otherwise that of the input.
pub(super) open spec fn recency(column: bool, dated: bool) -> ToldRecency {
    if !column { ToldRecency::Nothing } else if dated { ToldRecency::Own } else { ToldRecency::Kept }
}

pub(super) open spec fn longer(one: usize, other: usize) -> bool { one > other }

}

/// What the merge does about a cell that no reader decodes.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum MetCell {
    /// The file is refused by the row.
    Refused,
    /// The first one of its file, which is told, and the merge goes on.
    First,
    /// The file was told before.
    Known,
}

/// The recency that an output records of a row.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum ToldRecency {
    Nothing,
    /// How long this merge found the row to be current.
    Own,
    /// What its input recorded.
    Kept,
}

/// Whether rows lie outside the bounds of their leaf, so that a read can have passed over them.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> rows >= 1))]
pub(super) fn tells_outside_bounds(rows: usize) -> bool {
    rows > 0
}

/// Whether the rows of a task are chosen by the path of the job, which is longer than that of the task.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> longer(job, task)))]
pub(super) fn job_path_leads(job: usize, task: usize) -> bool {
    job > task
}

/// An indexed output derives its entries from the cells, so it takes no row without one. Any other output copies the cell.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == met(indexed, told)))]
pub(super) fn met_cell(indexed: bool, told: bool) -> MetCell {
    if indexed {
        MetCell::Refused
    } else if told {
        MetCell::Known
    } else {
        MetCell::First
    }
}

/// `column`: the output records a recency. `dated`: the merge deals its rows by date.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == recency(column, dated)))]
pub(super) fn told_recency(column: bool, dated: bool) -> ToldRecency {
    if !column {
        ToldRecency::Nothing
    } else if dated {
        ToldRecency::Own
    } else {
        ToldRecency::Kept
    }
}
