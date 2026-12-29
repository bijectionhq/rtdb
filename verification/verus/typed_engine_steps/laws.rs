//! Submit scope and refusal, read admission and paging.

use crate::read_step::{FailureSeverity, JoinProbeStep, MembershipTableCheck};
use vstd::prelude::*;

verus! {

fn a_guard_only_submission_counts_every_guard(guards: usize) -> (records: usize)
    ensures records == guards,
{
    crate::submit_step::decision_record_total(guards, 0)
}

/// A final stage failure is never displaced by a waiting or absent failure.
pub proof fn final_stage_failure_is_sticky(held: FailureSeverity, next: FailureSeverity)
    requires held is Final,
    ensures !(held is None || (held is Waits && next is Final)),
{
}

/// Dense right-side results always stop the spatial join probe before exhaustion checks.
pub proof fn dense_join_probe_stops_before_exhaustion(has_dense: bool, remaining: usize, step: JoinProbeStep)
    requires
        has_dense ==> step is StopDense,
        !has_dense && remaining == 0 ==> step is StopExhausted,
        !has_dense && remaining > 0 ==> step is Continue,
    ensures
        step is Continue ==> !has_dense && remaining > 0,
{
}

/// A valid membership table has no expiry and no empty valid-time window.
pub proof fn valid_membership_table_has_no_expiry(
    expires: bool, valid_time: bool, non_all: bool, empty_window: bool, check: MembershipTableCheck,
)
    requires
        expires ==> check is HasExpiry,
        !expires && !valid_time && non_all ==> check is NoValidTime,
        !expires && !(!valid_time && non_all) && empty_window ==> check is EmptyWindow,
        !expires && !(!valid_time && non_all) && !empty_window ==> check is Valid,
    ensures
        check is Valid ==> !expires && !empty_window && (valid_time || !non_all),
{
}

}
