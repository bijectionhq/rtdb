//! Canonical adapter submission fingerprints and receipt keys.

#[path = "fingerprint_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod fingerprint_step;
use fingerprint_step as step;

use prost::Message;
use rtdb_typed_model::submit::{Commitments, Refusal, Submit};
use {rtdb_storage_encoding::hash::Digest, rtdb_value::error::Result as Checked};
use sha2::{Digest as _, Sha256};

use rtdb_tx_contract::proto;
pub(crate) use crate::family::request::recorded::{arm_commitment, commitments};
use crate::family::{request::RecordedSubmission, typed};
use crate::model::AdapterSubmission;
use rtdb_typed_model::submit::DatabaseIncarnation;

/// SHA-256 of the submission's `rtdb.tx.SubmitCommitments` message, which has one encoding, under its domain tag.
pub(crate) fn fingerprint(submit: &Submit) -> Result<Digest, Refusal> {
    Ok(committed(submit, &commitments(submit)))
}

/// Reads only what a record keeps whole of `submit`: its database, retry key, and window.
fn committed(submit: &Submit, parts: &Commitments) -> Digest {
    let (database_id, retry_key) = step::identity_fields(&submit.database_id, submit.retry_key.as_bytes());
    let (premises, primary) = step::part_fields(parts.premises, parts.primary);
    let message = proto::SubmitCommitments {
        database_id,
        retry_key,
        within: submit.within.map(typed::history_window),
        premises,
        primary,
    };
    Sha256::new_with_prefix(b"rtdb.data.v2/submit\0").chain_update(message.encode_to_vec()).finalize().into()
}

pub(crate) fn submission_fingerprint(
    submit: &Submit, publication_manifest: Option<Digest>, publication_intent: Option<Digest>,
) -> Result<Digest, Refusal> {
    Ok(bind_publication(fingerprint(submit)?, publication_manifest, publication_intent))
}

fn bind_publication(submit: Digest, manifest: Option<Digest>, intent: Option<Digest>) -> Digest {
    match manifest {
        Some(manifest) => Sha256::new_with_prefix(b"rtdb.data.v1/publish/fingerprint\0")
            .chain_update(manifest).chain_update(submit).chain_update(intent.as_slice().as_flattened())
            .finalize().into(),
        None => submit,
    }
}

/// [`ordered_fingerprint`] of the submission a record was made of, from what the record keeps of it.
pub(crate) fn recorded_fingerprint(submission: &RecordedSubmission) -> Checked<Digest> {
    let submit = &submission.submit;
    let base = committed(submit, &submission.commitments()?);
    let base = bind_publication(base, submission.publication_manifest, submission.publication_intent);
    Ok(bind_submit_premises(base, submission.expected_incarnation))
}

pub(crate) fn ordered_fingerprint(
    submission: &AdapterSubmission, submit: &Submit,
) -> Result<Digest, Refusal> {
    let base = submission_fingerprint(submit, submission.publication_manifest, submission.publication_intent)?;
    Ok(bind_submit_premises(base, submission.expected_incarnation))
}

/// Computes the retained request fingerprint of an ordinary Submit for read-only recovery.
pub fn submit_fingerprint(
    submit: &Submit, expected_incarnation: Option<DatabaseIncarnation>,
) -> Result<Digest, Refusal> {
    Ok(bind_submit_premises(fingerprint(submit)?, expected_incarnation))
}

fn bind_submit_premises(
    base: Digest, expected_incarnation: Option<DatabaseIncarnation>,
) -> Digest {
    match expected_incarnation {
        Some(incarnation) => Sha256::new_with_prefix(b"rtdb.data.v1/incarnation\0")
            .chain_update(base).chain_update(incarnation.bytes()).finalize().into(),
        None => base,
    }
}
