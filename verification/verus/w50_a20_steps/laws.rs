//! Consequences of the decisions used by the client and host.

use crate::runtime_w50_step::{budget_matches, worker_count};
use vstd::prelude::*;

verus! {

proof fn gone_needs_scope_without_notice(stale: bool, parked: bool, forwarded: bool, held: bool)
    requires !notice(stale, parked, forwarded),
    ensures (notice(stale, parked, forwarded) || transient(Writer::Gone(held))) <==> held,
{
}

proof fn forwarding_parking_preserves_retry(stale: bool, parked: bool, writer: Writer)
    ensures (notice(stale, parked, false) || transient(writer))
        <==> (notice(stale, false, parked) || transient(writer)),
{
}

proof fn only_one_execution_budget(configured: usize, first: usize, second: usize)
    requires budget_matches(first, configured), budget_matches(second, configured),
    ensures first == second,
{
}

proof fn caller_occupies_one_worker(parallelism: usize)
    requires parallelism > 0,
    ensures 0 <= worker_count(parallelism), worker_count(parallelism) + 1 == parallelism as int,
{
}

}
