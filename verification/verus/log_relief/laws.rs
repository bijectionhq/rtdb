// What the relief decision never asks for (`rtdb_writer` `LogLoad::relief`, Lean `RTDB.Writer.LogRelief`).
use crate::relief_step::{LoadFacts, Relief, exhausted, next_step, pressed, quiet_probe_goes, relief, relieved};
use vstd::prelude::*;

verus! {

/// Under pressure a segment rolls only once its rows have a root: a roll that leaves rows only in the log frees nothing.
proof fn a_pressed_roll_leaves_no_row_only_in_the_log(load: LoadFacts)
    requires pressed(load), next_step(load) == Some(Relief::Roll),
    ensures !load.live || load.flushed,
{
}

/// At the share threshold, publishing a pending cut still leaves the newer live rows to cut.
/// Projecting past publication must not let a roll overtake those rows.
fn the_share_boundary_preserves_both_cuts(load: LoadFacts, segment: u64, quota: u64)
    requires
        load.cut, load.live, !load.flushed, load.work, load.noted,
        segment > 0, segment >= quota / 16,
{
    let share = crate::relief_step::has_share(segment, Some(quota));
    let observed = LoadFacts { share, ..load };
    let now = crate::relief_step::projected_relief(observed, false);
    let after = crate::relief_step::projected_relief(observed, true);
    assert(now == Some(Relief::Publish));
    assert(after == Some(Relief::Cut));
}

/// Counting the active bytes and comparing the published head must never skip a live cut.
fn an_uncovered_full_segment_waits_for_its_root(
    load: LoadFacts, retained: u64, below: u64, limit: u64, head: u64, published: Option<u64>,
)
    requires
        load.live, load.work, load.noted, below + limit <= retained,
        published matches Some(at) ==> at < head,
{
    let bytes = crate::relief_step::segment_bytes(retained, below);
    let full = crate::relief_step::reaches_roll(bytes, Some(limit));
    let flushed = crate::relief_step::pressure_flushed(Some(head), published);
    let step = crate::relief_step::projected_relief(LoadFacts { full, flushed, ..load }, true);
    assert(step == Some(Relief::Cut));
}

/// A cached count cannot hide the roll threshold by counting bytes before a drop or after a roll.
fn watched_after_cache_hit(
    saved_floor: u64, saved_base: u64, bytes: u64, floor: u64, base: u64,
    retained: u64, limit: u64, noted: bool,
)
    requires limit > 0,
{
    if let Some(below) = crate::relief_step::cached_below(saved_floor, saved_base, bytes, floor, base) {
        assert(saved_floor == floor && saved_base == base);
        let segment = crate::relief_step::segment_bytes(retained, below);
        let watched = crate::relief_step::watches_segment(noted, segment, Some(limit));
        assert(watched == (noted || bytes + limit <= retained));
    }
}

/// A pending cut is never superseded.
proof fn a_pending_cut_is_published_first(load: LoadFacts)
    requires load.cut,
    ensures next_step(load) is None || next_step(load) == Some(Relief::Publish),
{
}

/// Only an unchanged action at the same place can defer a roll to a future deadline.
fn a_roll_respects_progress(
    same_step: bool, previous: (u64, u64, Option<u64>), current: (u64, u64, Option<u64>),
    deadline: u64, now: u64,
) {
    let held = crate::relief_step::retry_run(deadline, same_step, previous, current);
    let due = match held { Some(at) => at, None => now };
    let ready = crate::relief_step::roll_ready(Relief::Roll, due <= now);
    assert(ready == (!same_step || previous != current || deadline <= now));
    let measure = crate::relief_step::roll_ready(Relief::Measure, due <= now);
    assert(!measure);
}

/// Once nothing is left to release, the decision asks at most for a probe, so noted pressure can be forgotten.
pub fn an_exhausted_log_asks_only_for_space(load: LoadFacts) {
    if exhausted(load) {
        let step = relief(load);
        assert(step is None || step == Some(Relief::Probe));
    }
}

/// Pressure is forgotten only once bytes went or no step could free any, and never while the keepers are full.
pub fn pressure_stands_while_a_step_could_free_bytes(noted: u64, retained: u64, load: LoadFacts)
    requires retained >= noted,
{
    let over = relieved(noted, retained, load);
    let step = relief(load);
    if over { assert(step is None && !load.crowded); }
}

/// The question of a quiet writer never goes ahead of a step that frees space.
pub fn a_question_delays_no_relief(load: LoadFacts, due: bool) {
    let step = relief(load);
    let asks = quiet_probe_goes(step, due);
    if asks { assert(step is None); }
}

}
