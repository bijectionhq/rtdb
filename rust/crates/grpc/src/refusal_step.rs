//! Which cause a gRPC caller may learn from a failed login or an expired call.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

use rtdb_value::{ending::{Stop, WriteState}, error::AnomalyCategory};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum LoginFailure {
    Redact,
    Unsupported,
    Preserve,
    Rejected,
}

/// Only a judged credential refusal goes through the rejected-grant encoder.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Redact <==> category is Fault),
    (out is Unsupported <==> category is Unsupported),
    (out is Preserve <==> (category is Busy || category is Unavailable || category is Interrupted)),
    (out is Rejected <==> (category is Incorrect || category is NotFound || category is Forbidden || category is Conflict)),
))]
pub(crate) fn login_failure(category: AnomalyCategory) -> LoginFailure {
    match category {
        AnomalyCategory::Fault => LoginFailure::Redact,
        AnomalyCategory::Unsupported => LoginFailure::Unsupported,
        AnomalyCategory::Busy | AnomalyCategory::Unavailable | AnomalyCategory::Interrupted => LoginFailure::Preserve,
        AnomalyCategory::Incorrect | AnomalyCategory::NotFound | AnomalyCategory::Forbidden | AnomalyCategory::Conflict =>
            LoginFailure::Rejected,
    }
}

/// Once the Flight handler has the request, an upload or action may already have committed.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is MaybeHeld <==> may_write),
    (out is Reads <==> !may_write),
))]
pub(crate) fn flight_write(may_write: bool) -> WriteState {
    if may_write { WriteState::MaybeHeld } else { WriteState::Reads }
}

/// A node shutdown is distinct from exhausting the node's statement allowance.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> stop == Some(Stop::StatementTime),
))]
pub(crate) fn by_statement_time(stop: Option<Stop>) -> bool {
    matches!(stop, Some(Stop::StatementTime))
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn only_a_statement_limit_counts_as_node_time() {
        assert!(by_statement_time(Some(Stop::StatementTime)));
        for stop in [None, Some(Stop::CallDeadline), Some(Stop::Cancel), Some(Stop::NodeStop)] {
            assert!(!by_statement_time(stop));
        }
    }
}
