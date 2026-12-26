//! What bounds that fit give an erase.

use crate::{bound_step::{admits_regime, collection_key, collects}, timestamp::Timestamp};
use vstd::prelude::*;

verus! {

/// BOUND-FIT-1: the removal job collects an erase no sooner than the last work that misses it has ended, and its rewrite still
/// lands by the legal deadline.
fn an_erase_is_collected_after_the_last_work_that_misses_it(
    inflight: u128, rewrite: u128, window: u128, legal: u128, throughput: u64, Ghost(erased): Ghost<int>,
)
{
    if admits_regime(inflight, rewrite, window, legal, throughput) {
        proof! {
            let erase_by = erased + legal;
            let collected = erase_by - rewrite - window;
            assert(erased + inflight <= collected);
            assert(collected < collected + window && collected + window + rewrite <= erase_by);
        }
    }
}

/// BOUND-FIT-2: a finite end covers exactly the deadlines reachable by adding the two budgets.
/// The comparison remains exact even when the collection key had to saturate.
fn a_collection_covers_exactly_the_reachable_deadlines(erase_by: Timestamp, rewrite: u128, window: u128, end: Timestamp) {
    let key = collection_key(erase_by, rewrite, window);
    let selected = collects(key, Some(end));
    assert(selected == (erase_by.0 <= end.0 + rewrite + window));
}

/// BOUND-FIT-3: widening the window end cannot drop an erase, including when the end no longer fits.
fn a_later_window_keeps_a_due_erase(key: Timestamp, earlier: Timestamp, later: Option<Timestamp>)
    requires later matches Some(end) ==> earlier.0 <= end.0,
{
    if collects(key, Some(earlier)) {
        let kept = collects(key, later);
        assert(kept);
    }
}

}
