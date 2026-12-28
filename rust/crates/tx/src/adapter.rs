//! Durable adapter frame encoding.

use rtdb_submit::submit::{Refusal, SUBMIT_ENVELOPE};
use rtdb_value::timestamp::Timestamp;

use crate::system_time::TimeRefusal;

mod fingerprint;
mod frame;
pub use fingerprint::submit_fingerprint;
#[cfg(test)]
pub(crate) use fingerprint::fingerprint;
#[cfg(test)]
pub(crate) use fingerprint::submission_fingerprint;
#[cfg(test)]
pub(crate) use fingerprint::commitments;
pub(crate) use fingerprint::{ordered_fingerprint, recorded_fingerprint};
pub use frame::SubmitFrame;

const _: () = assert!(
    (SUBMIT_ENVELOPE.max_guards + SUBMIT_ENVELOPE.max_mutations) as usize
        == rtdb_log::MAX_APPEND_RECORDS
);

impl From<TimeRefusal> for Refusal {
    fn from(refusal: TimeRefusal) -> Self {
        match refusal {
            TimeRefusal::NotAfterPredecessor { predecessor } => Self::NotAfterPredecessor {
                predecessor: Timestamp(predecessor),
            },
            TimeRefusal::LeadsTooFar => Self::LeadsTooFar,
            TimeRefusal::Exhausted => Self::ClockExhausted,
        }
    }
}

#[cfg(test)]
mod tests;
