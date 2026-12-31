//! Durable adapter frame encoding.

pub use rtdb_tx_derive::adapter::{SubmitFrame, submit_fingerprint};
pub(crate) use rtdb_tx_derive::adapter::{
    ordered_fingerprint, ordered_fingerprint_and_commitments, ordered_fingerprint_and_commitments_with_arm,
    recorded_fingerprint,
};
#[cfg(test)]
pub(crate) use rtdb_tx_derive::adapter::{fingerprint, submission_fingerprint};

pub(crate) fn from_batch(batch: rtdb_query::judge::PreparedBatch) -> SubmitFrame {
    SubmitFrame::ordered(
        batch.predecessor(), batch.position(), batch.time(), batch.observed(), *batch.principal(),
        batch.retry_key().clone(), *batch.fingerprint(), batch.reclaimed_bounds().to_vec(), batch.into_outcome(),
    )
}

#[cfg(test)]
mod tests;
