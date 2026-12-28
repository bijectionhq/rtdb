//! No read of the archive passes over a run with a row that it wants.

use super::archive_step::{Spans, archived};
use super::cold_tier_step;
use vstd::prelude::*;

verus! {

/// ARCHIVE-SPANS-1: a row that began at `begun` and ended at `ended`, in a run whose date and whose recorded bounds hold for it,
/// lies within the entry of the run, whatever the file records.
fn an_entry_covers_every_row_of_its_run(
    level: i64, ceiling: i64, now: i64, warm: i64, known: Option<(i64, i64)>, Ghost(begun): Ghost<int>, Ghost(ended): Ghost<int>,
) -> (out: Option<Spans>)
    requires
        0 <= begun <= ended <= ceiling,
        known matches Some((lower, upper)) ==> lower <= begun <= upper,
    ensures
        out matches Some(spans) ==> spans.begun.0 <= begun <= spans.begun.1 && spans.first_end <= ended,
{
    archived(level, Some(ceiling), now, warm, known)
}

/// ARCHIVE-SPANS-2: a run stays if one of its rows ended within the warm window.
fn a_run_of_the_warm_window_stays(
    level: i64, ceiling: i64, now: i64, warm: i64, known: Option<(i64, i64)>, Ghost(ended): Ghost<int>,
) -> (out: Option<Spans>)
    requires now - warm <= ended <= ceiling,
    ensures out is None,
{
    archived(level, Some(ceiling), now, warm, known)
}

proof fn only_aged_dated_runs_above_level_zero_promote(level: u32, dated: bool, aged: bool)
    ensures cold_tier_step::promote(cold_tier_step::historical(level, dated), level, aged)
        == (level > 0 && dated && aged),
{
}

proof fn an_index_overrides_archive_sizing(accelerated: bool)
    requires accelerated,
    ensures !cold_tier_step::archive(accelerated, true),
{
}

}
