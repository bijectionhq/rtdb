//! Durable adapter frame encoding.

use rtdb_value::hash::Digest;
use rtdb_typed::submit::{Refusal, SUBMIT_ENVELOPE, Submit};
use rtdb_value::timestamp::Timestamp;
use sha2::{Digest as _, Sha256};

use crate::system_time::TimeRefusal;

mod frame;
pub use frame::SubmitFrame;

const _: () = assert!(
    (SUBMIT_ENVELOPE.max_guards + SUBMIT_ENVELOPE.max_mutations) as usize
        == logkeeper_contract::MAX_APPEND_RECORDS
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

/// SHA-256 of the submission's `rtdb.tx.Submit` message, which has one encoding, under its domain tag.
pub(crate) fn fingerprint(submit: &Submit) -> Result<Digest, Refusal> {
    use prost::Message as _;
    let mut digest = Sha256::new();
    digest.update(b"rtdb.data.v1/submit\0");
    let payload = crate::family::typed::submit(submit).encode_to_vec();
    let payload = crate::typed::sliced::qualify(submit.all_ops(), payload);
    let fallback = submit.alternative.as_ref().map_or(&[][..], |arm| arm.on_false.as_slice());
    digest.update(crate::typed::tenancy::seat_bytes(&submit.ops, fallback, payload));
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

pub(crate) fn bind_fence_fingerprint(base: Digest, fences: &crate::transact::FencePremises) -> Digest {
    use prost::Message as _;
    let Some(fences) = crate::family::fences::premises(fences) else { return base; };
    Sha256::new_with_prefix(b"rtdb.data.v1/tenure-fences\0")
        .chain_update(base).chain_update(fences.encode_to_vec()).finalize().into()
}

pub(crate) fn ordered_fingerprint(submission: &crate::transact::AdapterSubmission, submit: &Submit) -> Result<Digest, Refusal> {
    let base = submission_fingerprint(submit, submission.publication_manifest, submission.publication_intent)?;
    let base = bind_fence_fingerprint(base, &submission.fences);
    let base = bind_edep_fingerprint(base, submission.edep_stamp);
    Ok(bind_cover_fingerprint(base, submission.edep_cover.as_ref()))
}

/// Bind the optional client's stamp without changing the fingerprint of an unstamped request.
pub fn bind_edep_fingerprint(base: Digest, stamp: Option<u64>) -> Digest {
    let Some(stamp) = stamp else { return base; };
    Sha256::new_with_prefix(b"rtdb.data.v1/edep\0")
        .chain_update(base).chain_update(stamp.to_be_bytes()).finalize().into()
}

pub fn bind_cover_fingerprint(base: Digest, cover: Option<&rtdb_history::edep::EdepCoverStamp>) -> Digest {
    let Some(cover) = cover else { return base; };
    Sha256::new_with_prefix(b"rtdb.data.v1/edep-cover\0")
        .chain_update(base).chain_update(cover.commitment()).finalize().into()
}

pub(crate) fn submission_key(principal: &Digest, key: &[u8], publication_manifest: Option<Digest>) -> Vec<u8> {
    match publication_manifest {
        Some(_) => crate::publication::receipt_key(principal, key),
        None => rtdb_typed::submit::receipt_key(principal, key),
    }
}

/// Adapt a keeper-witnessed sample to the shared passive judge.
pub fn judge_witnessed(
    view: &impl rtdb_typed::submit::Predecessor,
    visibility: &rtdb_value::labels::DecisionVisibility,
    principal: Digest,
    submit: &Submit,
    witnessed: &rtdb_log::Witnessed,
) -> Result<rtdb_typed::judge::Resolution, Refusal> {
    use crate::time::{self, SystemTime};

    let observed = witnessed.upper();
    rtdb_typed::judge::SubmitJudge::judge_at(view, visibility, principal, submit, observed, fingerprint, |previous| {
        let previous = previous
            .map(|micros| SystemTime::from_persisted(Timestamp(micros)))
            .transpose()
            .map_err(|_| Refusal::ClockExhausted)?;
        time::assign(previous, witnessed)
            .map(SystemTime::into_persisted)
            .map_err(|_| Refusal::ClockExhausted)
    })
}

#[cfg(test)]
mod tests;
