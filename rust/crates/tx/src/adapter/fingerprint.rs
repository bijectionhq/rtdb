//! Canonical adapter submission fingerprints and receipt keys.

use prost::Message as _;
use rtdb_typed::submit::{Refusal, Submit};
use rtdb_value::{hash::Digest, retry_identity::RetryIdentity};
use sha2::{Digest as _, Sha256};

use crate::model::{
    AdapterSubmission, FencePremises, bind_client_admission_fingerprint,
    bind_custody_edep_fingerprint,
};

/// SHA-256 of the submission's `rtdb.tx.Submit` message, which has one encoding, under its domain tag, followed by
/// its length-prefixed fence lineage name when it names one. A submit without a fence write keeps its digest.
pub(crate) fn fingerprint(submit: &Submit) -> Result<Digest, Refusal> {
    let mut digest = Sha256::new();
    digest.update(b"rtdb.data.v1/submit\0");
    let payload = crate::family::typed::submit(submit).encode_to_vec();
    digest.update(payload);
    if let Some(lineage) = &submit.fence_lineage {
        digest.update(b"\0rtdb.data.v1/fence-lineage\0");
        digest.update([lineage.as_str().len() as u8]);
        digest.update(lineage.as_str().as_bytes());
    }
    Ok(digest.finalize().into())
}

pub(crate) fn submission_fingerprint(
    submit: &Submit, publication_manifest: Option<Digest>, publication_intent: Option<Digest>,
) -> Result<Digest, Refusal> {
    let submit = fingerprint(submit)?;
    Ok(match publication_manifest {
        Some(manifest) => Sha256::new_with_prefix(b"rtdb.data.v1/publish/fingerprint\0")
            .chain_update(manifest).chain_update(submit).chain_update(publication_intent.as_slice().as_flattened())
            .finalize().into(),
        None => submit,
    })
}

pub(crate) fn bind_fence_fingerprint(base: Digest, fences: &FencePremises) -> Digest {
    let Some(fences) = crate::family::fences::premises(fences) else { return base; };
    Sha256::new_with_prefix(b"rtdb.data.v1/tenure-fences\0")
        .chain_update(base).chain_update(fences.encode_to_vec()).finalize().into()
}

pub(crate) fn ordered_fingerprint(
    submission: &AdapterSubmission, submit: &Submit, tag: Option<Digest>,
) -> Result<Digest, Refusal> {
    if std::ptr::eq(submit, &submission.submit) {
        let base = match submission.cached_base_fingerprint.get().copied() {
            Some(cached) => cached,
            None => {
                let computed = submission_fingerprint(submit, submission.publication_manifest, submission.publication_intent)?;
                let _ = submission.cached_base_fingerprint.set(computed);
                computed
            }
        };
        return Ok(bind_submit_premises(base, &submission.fences, submission.custody_edep, tag));
    }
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

pub(crate) fn submission_key(principal: &Digest, key: &RetryIdentity, publication_manifest: Option<Digest>) -> RetryIdentity {
    match publication_manifest {
        Some(_) => crate::publication::receipt_key(principal, key),
        None => rtdb_typed::submit::receipt_key(principal, key),
    }
}
