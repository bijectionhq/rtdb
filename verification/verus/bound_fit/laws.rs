//! What bounds that fit give an erase.

use crate::bound_step::admits_regime;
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

}
