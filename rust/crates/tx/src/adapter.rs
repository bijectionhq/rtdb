//! Durable adapter frame encoding.

use rtdb_submit::submit::SUBMIT_ENVELOPE;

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

#[cfg(test)]
mod tests;
