//! What consecutive ledger positions can contribute to the pass's stopping condition.

use crate::erasure_w51_step::made_progress_spec;
use vstd::prelude::*;

verus! {

proof fn waiting_then_covered(wait_reached: bool, covered_complete: bool)
    ensures !made_progress_spec(made_progress_spec(false, false, wait_reached), covered_complete, false),
{
}

proof fn completed_work_survives_the_next_position(
    earlier: bool, complete: bool, reached: bool, next_complete: bool, next_reached: bool,
)
    requires complete, reached,
    ensures made_progress_spec(made_progress_spec(earlier, complete, reached), next_complete, next_reached),
{
}

}
