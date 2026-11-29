//! Proof conversion for timed originals on consensus streams.
//!
//! P0 shim: removed by P9, whose timed Store takes `HistoryInclusion` proofs
//! from the writer-driven journal (`ConsensusJournalBatch` is their only
//! caller).

use legacy_journal::JournalError;
use rtdb_types::Timestamp;

pub(super) fn request(original: rtdb_db::TimedOriginal) -> rtdb_stream_journal::TimedOriginal {
    rtdb_stream_journal::TimedOriginal {
        stream: original.stream,
        epoch: original.epoch,
        at: original.at,
        payload_sha256: original.payload_sha256,
        exclusive_cutoff_micros: original.cutoff.before().0,
        receiver_certificate_sha256: original.cutoff.certificate_sha256(),
    }
}

pub(super) fn proof(
    original: rtdb_db::TimedOriginal,
    proof: rtdb_stream_journal::TimedOriginalProof,
) -> legacy_journal::Result<rtdb_db::TimedOriginalProof> {
    if proof.original != request(original) {
        return Err(JournalError::Unavailable);
    }
    Ok(rtdb_db::TimedOriginalProof {
        original,
        quorum_sync_at: Timestamp(proof.original_quorum_sync_upper_micros),
        evidence_sha256: proof.verified_evidence_sha256,
    })
}
