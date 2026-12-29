// What the relief decision never asks for (`rtdb_writer` `LogLoad::relief`, Lean `RTDB.Writer.LogRelief`).
use crate::relief_step::{LoadFacts, Relief, exhausted, next_step, relief, relieved};
use vstd::prelude::*;

verus! {

/// A live cut is requested only over actual work, with no pending publication.
proof fn a_live_cut_needs_work(load: LoadFacts)
    requires next_step(load) == Some(Relief::Cut),
    ensures load.work && load.live && !load.cut && (load.full || (load.noted && load.share)),
{
}

/// At the share threshold, publication precedes a new cut when there is no trim to do.
fn the_share_boundary_preserves_both_cuts(load: LoadFacts, uncovered: u64, quota: u64)
    requires
        load.cut, load.live, !load.trims, load.work, load.noted,
        uncovered > 0, uncovered >= quota / 16,
{
    let share = crate::relief_step::has_share(uncovered, Some(quota));
    let observed = LoadFacts { share, ..load };
    let now = relief(observed);
    let after = relief(LoadFacts { cut: false, ..observed });
    assert(now == Some(Relief::Publish));
    assert(after == Some(Relief::Cut));
}

/// Once publication and trimming are done, uncovered work at the threshold calls for a cut or a root.
fn uncovered_work_calls_for_a_root(load: LoadFacts, retained: u64, covered: u64, quota: u64)
    requires load.work, !load.cut, !load.trims, covered <= retained,
{
    let limit = crate::relief_step::due_bytes(quota);
    let bytes = crate::relief_step::uncovered_bytes(retained, covered);
    let full = crate::relief_step::reaches_due(bytes, Some(limit));
    let step = relief(LoadFacts { full, ..load });
    assert(full == (covered + limit <= retained));
    assert(full ==> step == (if load.live { Some(Relief::Cut) } else { Some(Relief::Root) }));
}

/// A cached count cannot hide the root threshold by counting bytes before a trim or after publication.
fn watched_after_cache_hit(
    saved_floor: u64, saved_end: u64, bytes: u64, floor: u64, end: u64,
    retained: u64, limit: u64, noted: bool,
)
    requires limit > 0,
{
    if let Some(below) = crate::relief_step::cached_below(saved_floor, saved_end, bytes, floor, end) {
        assert(saved_floor == floor && saved_end == end);
        let uncovered = crate::relief_step::uncovered_bytes(retained, below);
        let watched = crate::relief_step::watches_uncovered(noted, uncovered, Some(limit));
        assert(watched == (noted || bytes + limit <= retained));
    }
}

/// A pending cut is never superseded.
proof fn a_pending_cut_is_published_first(load: LoadFacts)
    requires load.cut,
    ensures next_step(load) is None || next_step(load) == Some(Relief::Publish),
{
}

/// An action can wait on an old deadline only while its step, floor and published root are unchanged.
fn a_retry_respects_progress(
    same_step: bool, previous: (u64, Option<u64>), current: (u64, Option<u64>),
    deadline: u64, now: u64,
) {
    let held = crate::relief_step::retry_run(deadline, same_step, previous, current);
    let due = match held { Some(at) => at, None => now };
    assert((due <= now) == (!same_step || previous != current || deadline <= now));
}

pub fn an_exhausted_log_has_no_step(load: LoadFacts) {
    if exhausted(load) {
        let step = relief(load);
        assert(step is None);
    }
}

/// Pressure is forgotten only once bytes went or no step could free any.
pub fn pressure_stands_while_a_step_could_free_bytes(noted: u64, retained: u64, load: LoadFacts)
    requires retained >= noted,
{
    let over = relieved(noted, retained, load);
    let step = relief(load);
    if over { assert(step is None); }
}

/// An available trim takes priority over an early root under pressure.
pub fn pressure_releases_covered_bytes_first(load: LoadFacts)
    requires load.trims, !load.cut, load.noted,
{
    let step = relief(load);
    assert(step == Some(Relief::Trim));
}

}
