//! Canonical adapter submission fingerprints and receipt keys.

use prost::Message;
use rtdb_typed::submit::{Refusal, Submit};
use rtdb_value::{error::Result as Checked, hash::Digest, retry_identity::RetryIdentity};
use sha2::{Digest as _, Sha256};

use crate::family::{proto, request::RecordedSubmission, typed};
use crate::model::{
    AdapterSubmission, FencePremises, bind_client_admission_fingerprint,
    bind_custody_edep_fingerprint,
};

/// The digest of each part of a submission that a record may withhold. The fingerprint covers a part only through its
/// commitment, so a follower recomputes it from a record that keeps one arm and no guard.
///
/// A commitment binds the part and the retry key. It is not blinded: whoever holds one can test a guess of the whole part.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Commitments {
    /// The guards and the condition, its bounded adds excepted. `None` where the submission has neither.
    pub(crate) premises: Option<Digest>,
    /// The operations, with the bounded adds of the condition that selects them.
    pub(crate) primary: Digest,
    /// The alternative's operations. `None` where the submission has no alternative.
    pub(crate) alternative: Option<Digest>,
}

impl Commitments {
    fn of(submit: &Submit) -> Self {
        Self {
            premises: Self::premises(submit),
            primary: Self::primary(&submit.retry_key, &typed::primary_arm(submit)),
            alternative: typed::alternative_arm(submit).map(|arm| Self::alternative(&submit.retry_key, &arm)),
        }
    }

    pub(crate) fn premises(submit: &Submit) -> Option<Digest> {
        typed::request_premises(submit).map(|premises| commitment(b"rtdb.data.v2/submit/premises\0", &submit.retry_key, &premises))
    }

    pub(crate) fn primary(key: &RetryIdentity, arm: &proto::RequestArm) -> Digest {
        commitment(b"rtdb.data.v2/submit/primary\0", key, arm)
    }

    pub(crate) fn alternative(key: &RetryIdentity, arm: &proto::RequestArm) -> Digest {
        commitment(b"rtdb.data.v2/submit/alternative\0", key, arm)
    }
}

/// The key binds a part to its request, so one part submitted under two keys has two commitments.
fn commitment(domain: &[u8], key: &RetryIdentity, part: &impl Message) -> Digest {
    let key = key.as_bytes();
    Sha256::new_with_prefix(domain)
        .chain_update((key.len() as u64).to_be_bytes()).chain_update(key).chain_update(part.encode_to_vec())
        .finalize().into()
}

/// SHA-256 of the submission's `rtdb.tx.SubmitCommitments` message, which has one encoding, under its domain tag.
pub(crate) fn fingerprint(submit: &Submit) -> Result<Digest, Refusal> {
    Ok(committed(submit, &Commitments::of(submit)))
}

/// Reads only what a record keeps whole of `submit`: its database, retry key, window and fence lineage.
fn committed(submit: &Submit, parts: &Commitments) -> Digest {
    let message = proto::SubmitCommitments {
        database_id: Some(submit.database_id.to_vec()),
        retry_key: Some(submit.retry_key.as_bytes().to_vec()),
        within: submit.within.map(typed::history_window),
        fence_lineage: submit.fence_lineage.as_ref().map(|name| name.as_str().to_owned()),
        premises: parts.premises.map(|digest| digest.to_vec()),
        primary: Some(parts.primary.to_vec()),
        alternative: parts.alternative.map(|digest| digest.to_vec()),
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
    let Some(fences) = crate::family::fences::premises(fences) else { return base; };
    Sha256::new_with_prefix(b"rtdb.data.v1/tenure-fences\0")
        .chain_update(base).chain_update(fences.encode_to_vec()).finalize().into()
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
