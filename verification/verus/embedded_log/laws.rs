//! What the embedded log may conclude from the answers of its steps.

use crate::log_step::{admitted, batch, fills, settled_by};
use vstd::prelude::*;

verus! {

/// A batch that took a decision still fits one append, and has room for no less than its overhead.
proof fn an_admitted_batch_fits_one_append(
    follows: bool, records: usize, waiting: usize, body: usize, overhead: usize, max_records: usize, max_bytes: usize,
)
    requires admitted(true, follows, records, waiting, body, overhead, max_records, max_bytes),
    ensures
        records + 1 <= max_records,
        waiting <= batch(waiting, overhead, body) <= max_bytes,
{
}

/// The place and the number of its frames say where an append ends, so a claim names one range.
proof fn an_append_ends_at_one_place(at: u64, count: u64, through: u64, other: u64)
    requires fills(count, at, through), fills(count, at, other),
    ensures through == other, at <= through,
{
}

/// An append is excluded only by a later generation, and only while its last place is empty.
proof fn only_a_successor_excludes_an_append(own: bool, covered: u64, at: u64, latest: u64, through: u64)
    requires settled_by(own, covered, at, latest, through) is Excluded,
    ensures !own, covered < at, latest < through,
{
}

/// The frames of an append are compared only where the log still has all of them.
proof fn a_comparison_reads_held_frames(own: bool, covered: u64, at: u64, latest: u64, through: u64)
    requires settled_by(own, covered, at, latest, through) is Compared,
    ensures covered < at, through <= latest,
{
}

}
