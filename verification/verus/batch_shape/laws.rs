//! Composition at the cursor boundary, using the same selectors as the page adapters.

use crate::batch_shape::{estimate_distinct, spill_distinct, unnest_run, UnnestRun};
use crate::batches_step::{child_span, set_progress, set_selection, stream_distinct, SetState};
use vstd::prelude::*;

verus! {

/// Empty ranges can still pad a parent at the child limit. A populated range cannot.
fn packed_child(owner: u64, start: usize, end: usize, outer: bool, count: usize) {
    let child = child_span(owner, start, end);
    let run = unnest_run(child, outer, count);
    if end <= start {
        assert(run == if outer { Some(UnnestRun::Pad) } else { Some(UnnestRun::Skip) });
    } else if count == usize::MAX {
        assert(run is None);
    } else {
        assert(run == Some(UnnestRun::Append(
            (count + 1) as usize, (owner, start, (end - start) as usize),
        )));
    }
}

/// A selection refusal survives unless a spill was already forced or the refusal is for memory.
fn streaming_refusal(
    seen: usize, rows: usize, cost: usize, limit: usize, memory: bool, error: u64,
) {
    if let Some(estimate) = estimate_distinct(seen, rows) {
        let forced = estimate && spill_distinct(seen, cost, limit);
        let select = || -> (answer: Result<u64, (bool, u64)>)
            ensures answer == Err::<u64, (bool, u64)>((memory, error))
        { Err((memory, error)) };
        let result = stream_distinct(forced, select);
        assert forall|cause: u64|
            #[trigger] call_ensures(select, (), Err::<u64, (bool, u64)>((true, cause))) implies memory by {}
        assert(rows > 0);
        assert((result is Err) <==> (!memory && ((seen == 0 && rows < 128)
            || limit == usize::MAX || cost + seen * 192 <= limit)));
        assert(result matches Err(refusal) ==> refusal == error);
        assert(result matches Ok(page) ==> page is None);
    } else {
        assert(rows == 0);
    }
}

/// The returned page identifies the probe that made it and retains the very same run.
fn selected_run(all: bool, run: u64, remaining: Option<u64>) {
    let every = |id: u64, consume: bool| -> (page: (u64, bool, bool))
        ensures page == (id, true, consume)
    { (id, true, consume) };
    let first = |id: u64, consume: bool| -> (page: (u64, bool, bool))
        ensures page == (id, false, consume)
    { (id, false, consume) };
    let page = set_selection(all, run, every, first);
    let (active, output) = set_progress::<(), _, _, _>(run, remaining, Some(page));
    assert(output == Some((run, all, all)));
    assert(active == SetState::Run { run, remaining });
}

}
