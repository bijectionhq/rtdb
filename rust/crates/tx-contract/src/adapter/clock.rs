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

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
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
