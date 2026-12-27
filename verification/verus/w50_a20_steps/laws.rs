//! Consequences of the decisions used by the client and host.

use crate::answers_w40_step::{Writer, retry_writer};
use crate::runtime_w50_step::{budget_matches, worker_count};
use vstd::prelude::*;

verus! {

fn gone_needs_scope_without_notice(held: bool, scoped_retirement: bool) -> (retry: bool)
    ensures retry <==> held || scoped_retirement,
{
    retry_writer(Writer::Gone { held }, scoped_retirement, false, false, false)
}

fn forwarding_parking_preserves_retry(
    stale: bool, parked: bool, scoped_retirement: bool, direct: Writer, relayed: Writer,
) -> (out: (bool, bool))
    requires direct == relayed,
    ensures out.0 == out.1,
{
    let original = retry_writer(direct, scoped_retirement, stale, parked, false);
    let forwarded = retry_writer(relayed, scoped_retirement, stale, false, parked);
    (original, forwarded)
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
