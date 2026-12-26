//! What bounds that fit give an erase.

use crate::{bound_step::{admits_regime, bounded_micros, collection_key, collects}, timestamp::Timestamp};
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

/// BOUND-FIT-4: a collection already late at the start is selected even if the window end overflows.
fn a_late_erase_is_in_every_later_window(
    erase_by: Timestamp, rewrite: u128, window: u128, start: Timestamp, end: Option<Timestamp>,
)
    requires
        erase_by.0 <= start.0 + rewrite + window,
        end matches Some(last) ==> start.0 <= last.0,
{
    let key = collection_key(erase_by, rewrite, window);
    let due = collects(key, end);
    assert(due);
}

/// BOUND-FIT-5: saturation may collapse two planning budgets, but cannot reverse their order.
fn a_longer_bound_is_counted_for_no_less(short: u128, long: u128)
    requires short <= long,
{
    let first = bounded_micros(short);
    let second = bounded_micros(long);
    assert(first <= second);
}

/// BOUND-FIT-6: an upper witness before the computed cutoff leaves the full margin.
/// A margin outside the timestamp range leaves no admissible witness.
fn delivery_has_strictly_more_than_the_margin(deadline: Timestamp, margin: u128, upper: Timestamp) {
    let cutoff = deadline.before_or_never(bounded_micros(margin));
    assert((cutoff matches Some(at) && upper.0 < at.0) <==> upper.0 as int + (margin as int) < deadline.0);
}

}
