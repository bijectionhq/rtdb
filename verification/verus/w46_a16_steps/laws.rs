//! Analytical roles survive projection and authority checks compose across batches.

use crate::analytical_w46_step::{SINGLE_SLICE, plan};
use crate::interests_w46_step::verdict;
use vstd::prelude::*;

verus! {

proof fn local_and_reader_differ_only_in_role<T>(empty: T)
    ensures
        !plan(Some((SINGLE_SLICE, empty)), empty).stateless,
        plan(None, empty).stateless,
        plan(Some((SINGLE_SLICE, empty)), empty).parallel_slices == plan(None, empty).parallel_slices,
        plan(Some((SINGLE_SLICE, empty)), empty).endpoints == plan(None, empty).endpoints,
{
}

proof fn coordinator_round_trip<T>(count: u32, targets: T, empty: T)
    ensures ({
        let first = plan(Some((count, targets)), empty);
        let second = plan(Some((first.parallel_slices, first.endpoints)), empty);
        !second.stateless && second.parallel_slices == count && second.endpoints == targets
    }),
{
}

proof fn checking_disjoint_batches(a: int, b: int, failed_a: int, failed_b: int)
    requires 0 <= failed_a <= a, 0 <= failed_b <= b,
    ensures
        (verdict(a + b, failed_a + failed_b) is None)
            <==> (verdict(a, failed_a) is None || verdict(b, failed_b) is None),
        failed_a + failed_b == 0 ==> (verdict(a + b, 0) == Some(true)
            <==> (verdict(a, 0) == Some(true) || verdict(b, 0) == Some(true))),
{
}

}
