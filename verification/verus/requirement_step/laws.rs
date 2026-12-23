// What a caller may rely on once its requirement is met.
use crate::requirement_step::{judge, Asked, Callee, Verdict};
use vstd::prelude::*;

verus! {

/// A feature that the release or the listener does not have is never met, whatever the service.
pub fn an_absent_feature_is_never_met(callee: Callee, known: bool, offered: bool)
    requires !known || !offered,
{
    let out = judge(callee, Asked::Feature { known, offered });
    assert(out is Unmet);
}

/// A build outside the named set never answers, and only a Data call is held to a set at all.
pub fn only_a_named_build_answers_a_data_call(callee: Callee, accepted: bool) {
    let out = judge(callee, Asked::Revision { accepted });
    assert(out is Met ==> accepted && callee is Data);
}

}
