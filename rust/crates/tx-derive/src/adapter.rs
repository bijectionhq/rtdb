//! Durable adapter frame encoding.

use rtdb_submit::submit::SUBMIT_ENVELOPE;

mod fingerprint;
mod frame;
pub use fingerprint::{
    commitments, fingerprint, ordered_fingerprint, ordered_fingerprint_and_commitments, recorded_fingerprint,
    submission_fingerprint, submit_fingerprint,
};
pub use frame::SubmitFrame;

const _: () = assert!(
    (SUBMIT_ENVELOPE.max_guards + SUBMIT_ENVELOPE.max_mutations) as usize
        == rtdb_log::MAX_APPEND_RECORDS
);
