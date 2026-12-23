// What a caller of the live verdict may rely on (`rtdb_tx::transact::LiveWitness`).
use crate::live_verdict::{judged, Observed, Verdict};
use vstd::prelude::*;

verus! {

/// An invalidation names a commit of the judged prefix.
pub fn an_invalidation_names_no_later_cut(seen: Observed, now: i64, through: u64) -> (out: Verdict)
    requires seen.change matches Some(at) ==> at <= through,
    ensures out matches Verdict::Invalidated(at) ==> at <= through,
{
    judged(seen, now, through)
}

/// A stable witness saw no change, and the time to judge it again lies ahead.
pub fn a_stable_witness_saw_no_change(seen: Observed, now: i64, through: u64) -> (out: Verdict)
    requires seen.due matches Some(at) ==> now < at,
    ensures out matches Verdict::Stable(until) ==> {
        &&& seen.conflict is None && seen.change is None && !seen.lapsed
        &&& until matches Some(at) ==> now < at
    },
{
    judged(seen, now, through)
}

}
