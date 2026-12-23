// What a probe of a serialized Bloom filter relies on: no value of a run is denied.

use crate::run_step::{covered, first, last, Runs};
use vstd::prelude::*;

verus! {

/// RUN-CONTAINER-1: where the runs are admitted, a probe finds every value of every run.
fn no_value_of_a_run_is_denied(runs: &[[u8; 4]], cardinality: usize, low: u16, at: Ghost<int>) -> (found: Option<bool>)
    requires 0 <= at@ < runs@.len(), first(runs@[at@]) <= low <= last(runs@[at@]),
    ensures found is None || found == Some(true),
{
    match Runs::admit(runs, cardinality) {
        Some(admitted) => {
            assert(covered(admitted.all(), low as int));
            Some(admitted.holds(low))
        }
        None => None,
    }
}

}
