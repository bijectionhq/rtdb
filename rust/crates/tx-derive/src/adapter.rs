//! Durable adapter frame encoding.

use rtdb_submit::submit::SUBMIT_ENVELOPE;

mod fingerprint;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod frame;
pub use fingerprint::{
    commitments, commitments_and_arm, fingerprint, fingerprint_from_commitments, ordered_fingerprint,
    ordered_fingerprint_and_commitments, ordered_fingerprint_and_commitments_with_arm, recorded_fingerprint,
    submission_fingerprint, submit_fingerprint,
};
pub use frame::SubmitFrame;

const _: () = assert!(
    (SUBMIT_ENVELOPE.max_guards + SUBMIT_ENVELOPE.max_mutations) as usize
        == rtdb_log::MAX_APPEND_RECORDS
);
