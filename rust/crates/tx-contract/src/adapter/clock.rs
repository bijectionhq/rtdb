//! The clock failures that a typed submit can report.

use crate::system_time::TimeRefusal;
use rtdb_value::timestamp::Timestamp;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(super) enum ClockRefusal {
    NotAfterPredecessor { predecessor: Timestamp },
    LeadsTooFar,
    ClockExhausted,
}

#[cfg(verus_keep_ghost)]
verus! {

/// Use the same refusal tags and signed payload as the assignment projection.
// lean-link: system_time = RTDB.Core.History.Time.submitRefusal
pub open spec fn submit_failure(refusal: TimeRefusal) -> (int, int) {
    match refusal {
        TimeRefusal::NotAfterPredecessor { predecessor } => (1, predecessor as int),
        TimeRefusal::LeadsTooFar => (2, 0),
        TimeRefusal::Exhausted => (3, 0),
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    submit_failure(refusal) == match out {
        ClockRefusal::NotAfterPredecessor { predecessor } => (1int, predecessor.0 as int),
        ClockRefusal::LeadsTooFar => (2int, 0int),
        ClockRefusal::ClockExhausted => (3int, 0int),
    },
    match refusal {
        TimeRefusal::NotAfterPredecessor { predecessor } =>
            out == ClockRefusal::NotAfterPredecessor { predecessor: Timestamp(predecessor) },
        TimeRefusal::LeadsTooFar => out is LeadsTooFar,
        TimeRefusal::Exhausted => out is ClockExhausted,
    },
))]
pub(super) fn submit_refusal(refusal: TimeRefusal) -> ClockRefusal {
    match refusal {
        TimeRefusal::NotAfterPredecessor { predecessor } => ClockRefusal::NotAfterPredecessor {
            predecessor: Timestamp(predecessor),
        },
        TimeRefusal::LeadsTooFar => ClockRefusal::LeadsTooFar,
        TimeRefusal::Exhausted => ClockRefusal::ClockExhausted,
    }
}
