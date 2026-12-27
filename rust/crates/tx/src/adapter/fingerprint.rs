//! Canonical adapter submission fingerprints and receipt keys.

#[path = "fingerprint_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod fingerprint_step;
use fingerprint_step as step;

use prost::Message;
use rtdb_typed::submit::{Branch, Commitments, Part, PartBlinding, Refusal, Submit};
use {rtdb_value::{error::Result as Checked, hash::Digest}, rtdb_domain::retry_identity::RetryIdentity};
use sha2::{Digest as _, Sha256};

use rtdb_tx_contract::proto;
use crate::family::{request::RecordedSubmission, typed};
use crate::model::{AdapterSubmission, bind_client_admission_fingerprint, bind_custody_edep_fingerprint};
use rtdb_tx_contract::premises::FencePremises;

/// The commitment to each part of `submit`. The primary arm has the bounded adds of the condition that selects it, and the
/// premises have the condition without them.
pub(crate) fn commitments(submit: &Submit) -> Commitments {
    let blinding = |part| submit.blinding.map(|blinding| blinding.of_part(part));
    let arm = |branch: Branch, arm: &proto::RequestArm| arm_commitment(branch, &submit.retry_key, blinding(branch.into()).as_ref(), arm);
    Commitments {
        premises: typed::request_premises(submit)
            .map(|premises| commitment(Part::Premises, &submit.retry_key, blinding(Part::Premises).as_ref(), &premises)),
        primary: arm(Branch::Primary, &typed::primary_arm(submit)),
        alternative: typed::alternative_arm(submit).map(|alternative| arm(Branch::Alternative, &alternative)),
    }
}

/// The commitment to one arm, from a request or from the record that keeps the arm.
pub(crate) fn arm_commitment(branch: Branch, key: &RetryIdentity, blinding: Option<&PartBlinding>, arm: &proto::RequestArm) -> Digest {
    commitment(branch.into(), key, blinding, arm)
}

fn commitment(part: Part, key: &RetryIdentity, blinding: Option<&PartBlinding>, content: &impl Message) -> Digest {
    part.commit(b"rtdb.data.v2/submit/", key, blinding).chain_update(content.encode_to_vec()).finalize().into()
}

/// SHA-256 of the submission's `rtdb.tx.SubmitCommitments` message, which has one encoding, under its domain tag.
pub(crate) fn fingerprint(submit: &Submit) -> Result<Digest, Refusal> {
    Ok(committed(submit, &commitments(submit)))
}

/// Reads only what a record keeps whole of `submit`: its database, retry key, window and fence lineage.
fn committed(submit: &Submit, parts: &Commitments) -> Digest {
    let (database_id, retry_key) = step::identity_fields(&submit.database_id, submit.retry_key.as_bytes());
    let (premises, primary, alternative) = step::part_fields(parts.premises, parts.primary, parts.alternative);
    let message = proto::SubmitCommitments {
        database_id,
        retry_key,
        within: submit.within.map(typed::history_window),
        fence_lineage: submit.fence_lineage.as_ref().map(|name| name.as_str().to_owned()),
        premises,
        primary,
        alternative,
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
pub(crate) fn recorded_fingerprint(submission: &RecordedSubmission, custody_edep: Option<u64>, tag: Option<Digest>) -> Checked<Digest> {
    let submit = &submission.submit;
    let base = committed(submit, &submission.commitments()?);
    let base = bind_publication(base, submission.publication_manifest, submission.publication_intent);
    Ok(bind_submit_premises(base, &submission.fences, custody_edep, tag))
}

pub(crate) fn bind_fence_fingerprint(base: Digest, fences: &FencePremises) -> Digest {
    match step::fence_input(base, crate::family::fences::premises(fences)) {
        step::FenceInput::Unchanged(digest) => digest,
        step::FenceInput::Bind(digest, premises) => Sha256::new_with_prefix(b"rtdb.data.v1/tenure-fences\0")
            .chain_update(digest).chain_update(premises.encode_to_vec()).finalize().into(),
    }
}

pub(crate) fn ordered_fingerprint(
    submission: &AdapterSubmission, submit: &Submit, tag: Option<Digest>,
) -> Result<Digest, Refusal> {
    let base = submission_fingerprint(submit, submission.publication_manifest, submission.publication_intent)?;
    Ok(bind_submit_premises(base, &submission.fences, submission.custody_edep, tag))
}

/// Computes the retained request fingerprint of an ordinary Submit for read-only recovery.
pub fn submit_fingerprint(
    submit: &Submit, fences: &FencePremises, custody_edep: Option<u64>, tag: Option<Digest>,
) -> Result<Digest, Refusal> {
    Ok(bind_submit_premises(fingerprint(submit)?, fences, custody_edep, tag))
}

fn bind_submit_premises(
    base: Digest, fences: &FencePremises, custody_edep: Option<u64>, tag: Option<Digest>,
) -> Digest {
    let base = bind_custody_edep_fingerprint(bind_fence_fingerprint(base, fences), custody_edep);
    bind_client_admission_fingerprint(base, tag)
}
