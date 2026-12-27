// What a caller of the live verdict may rely on (`rtdb_tx_contract::premises::LiveWitness`).
use crate::live_verdict::{cause, judged, Observed, Verdict};
use vstd::prelude::*;

verus! {

/// An invalidation names a commit of the judged prefix.
pub(crate) fn an_invalidation_names_no_later_cut(seen: Observed, now: i64, through: u64) -> (out: Verdict)
    requires seen.change matches Some(at) ==> at <= through,
    ensures out matches Verdict::Invalidated(at) ==> at <= through,
{
    judged(seen, now, through)
}

/// A feed that ends at `limit` has read the cause of a conflict when any change that caused it lies at or below `limit`,
/// however far past `limit` the judged cut lies.
pub(crate) fn a_page_through_the_cause_delivers_the_conflict(changes: &[Option<u64>], which: usize, change: Option<u64>, limit: u64, now: i64, through: u64) -> (out: Verdict)
    requires which < changes.len(), changes@[which as int] matches Some(at) && at <= limit,
    ensures out matches Verdict::Invalidated(at) && at <= limit,
{
    let first = cause(changes, through);
    let seen = Observed { conflict: Some(first), change, lapsed: false, expiry: None, due: None };
    judged(seen, now, through)
}

/// A change before the conflict is not hidden by it: a feed that ends at the change delivers the invalidation.
pub(crate) fn an_earlier_change_is_named_before_a_conflict(conflict: u64, change: u64, now: i64, through: u64) -> (out: Verdict)
    requires change < conflict, change <= through,
    ensures out == Verdict::Invalidated(change),
{
    judged(Observed { conflict: Some(conflict), change: Some(change), lapsed: false, expiry: None, due: None }, now, through)
}

/// A stable witness saw no change, and the time to judge it again lies ahead.
pub(crate) fn a_stable_witness_saw_no_change(seen: Observed, now: i64, through: u64) -> (out: Verdict)
    requires seen.due matches Some(at) ==> now < at,
    ensures out matches Verdict::Stable(until) ==> {
        &&& seen.conflict is None && seen.change is None && !seen.lapsed
        &&& until matches Some(at) ==> now < at
    },
{
    judged(seen, now, through)
}

}
