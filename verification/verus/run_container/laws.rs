// What a probe of a serialized Bloom filter relies on: no value of a run or of a list is denied.

use crate::low_values::{listed, low, Lows};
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

/// RUN-CONTAINER-2: where the list is admitted, a probe finds every value of it.
fn no_value_of_a_list_is_denied(values: &[[u8; 2]], wanted: u16, at: Ghost<int>) -> (found: Option<bool>)
    requires 0 <= at@ < values@.len(), low(values@[at@]) == wanted,
    ensures found is None || found == Some(true),
{
    match Lows::admit(values) {
        Some(admitted) => {
            assert(listed(admitted.all(), wanted as int));
            Some(admitted.holds(wanted))
        }
        None => None,
    }
}

}
