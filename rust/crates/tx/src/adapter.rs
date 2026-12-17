//! Durable adapter frame encoding.

use rtdb_value::hash::Digest;
use rtdb_typed::submit::{Refusal, SUBMIT_ENVELOPE, Submit};
use rtdb_value::timestamp::Timestamp;
use sha2::{Digest as _, Sha256};

use crate::system_time::TimeRefusal;

mod frame;
pub use frame::SubmitFrame;

/// A serving scope that fresh adapter work must still hold.
#[derive(Clone)]
pub struct SubmitScope {
    pub epoch: u64,
    pub pool: Option<String>,
}

/// The structural epoch values a typed submit's or read's expectation speaks (spec/writer.allium `StructuralEpochs`).
pub use rtdb_fold_persisted::history::{
    DomainAdvance, DomainExpectation, EpochChange, EpochExpectation, EpochMismatch, EpochRefusal, ObservedEpochs, StructuralEpochView,
    StructuralEpochs, StructuralMask,
};
pub use rtdb_value::domain::{DomainBucket, DomainName};

/// What a fresh decision of a typed submit requires of the head it is decided over. A retained receipt answers an
/// exact retry before any premise is checked, so a retry recovers its receipt after a premise lapsed.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct FreshPremises<'a> {
    /// The live speculative generation the decision must be made in.
    pub generation: Option<rtdb_value::coord::SpeculativeGeneration>,
    /// The structural epochs the head the decision is made over must carry (spec/writer.allium `StructuralEpochs`).
    pub epochs: Option<&'a EpochExpectation>,
}

impl FreshPremises<'_> {
    /// No premise: every fresh decision is admitted.
    pub const NONE: Self = Self { generation: None, epochs: None };
}

/// Fresh admission, basis and progress of one typed adapter submit.
#[derive(Default)]
pub struct AdapterSubmitOptions {
    pub serving_scope: Option<SubmitScope>,
    pub require_dedicated_turn: bool,
    pub span: bool,
    pub basis_generation: Option<rtdb_value::coord::SpeculativeGeneration>,
    pub generation_lease: Option<rtdb_typed::generation_floor::GenerationLease>,
    /// The authenticated stable actor that owns the submission's named fence lineage; never a request field.
    pub fence_actor: Option<rtdb_typed::fence::FenceActor>,
    pub decided: Option<tokio::sync::oneshot::Sender<rtdb_typed::submit::Decided>>,
    /// The structural epochs a fresh decision requires; an exact retry replays its retained receipt first.
    pub epochs: Option<EpochExpectation>,
}

impl AdapterSubmitOptions {
    /// The premises a fresh decision of this submit requires.
    pub fn premises(&self) -> FreshPremises<'_> { FreshPremises { generation: self.basis_generation, epochs: self.epochs.as_ref() } }
}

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

/// SHA-256 of the submission's `rtdb.tx.Submit` message, which has one encoding, under its domain tag, followed by
/// its length-prefixed fence lineage name when it names one. A submit without a fence write keeps its digest.
pub(crate) fn fingerprint(submit: &Submit) -> Result<Digest, Refusal> {
    use prost::Message as _;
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

pub(crate) fn bind_fence_fingerprint(base: Digest, fences: &crate::transact::FencePremises) -> Digest {
    use prost::Message as _;
    let Some(fences) = crate::family::fences::premises(fences) else { return base; };
    Sha256::new_with_prefix(b"rtdb.data.v1/tenure-fences\0")
        .chain_update(base).chain_update(fences.encode_to_vec()).finalize().into()
}

pub(crate) fn ordered_fingerprint(
    submission: &crate::transact::AdapterSubmission, submit: &Submit, tag: Option<Digest>,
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
    submit: &Submit, fences: &crate::transact::FencePremises, custody_edep: Option<u64>, tag: Option<Digest>,
) -> Result<Digest, Refusal> {
    Ok(bind_submit_premises(fingerprint(submit)?, fences, custody_edep, tag))
}

fn bind_submit_premises(
    base: Digest, fences: &crate::transact::FencePremises, custody_edep: Option<u64>, tag: Option<Digest>,
) -> Digest {
    let base = bind_custody_edep_fingerprint(bind_fence_fingerprint(base, fences), custody_edep);
    bind_client_admission_fingerprint(base, tag)
}

pub fn bind_client_admission_fingerprint(base: Digest, tag: Option<Digest>) -> Digest {
    let Some(tag) = tag else { return base; };
    Sha256::new_with_prefix(b"rtdb.client-admission/fingerprint/v1\0")
        .chain_update(base).chain_update(tag).finalize().into()
}

/// Bind the client cover without changing the fingerprint of an unstamped order.
pub fn bind_custody_edep_fingerprint(base: Digest, cover: Option<u64>) -> Digest {
    let Some(cover) = cover else { return base; };
    Sha256::new_with_prefix(b"rtdb.data.v1/custody-edep\0")
        .chain_update(base).chain_update(cover.to_be_bytes()).finalize().into()
}

pub(crate) fn submission_key(principal: &Digest, key: &[u8], publication_manifest: Option<Digest>) -> Vec<u8> {
    match publication_manifest {
        Some(_) => crate::publication::receipt_key(principal, key),
        None => rtdb_typed::submit::receipt_key(principal, key),
    }
}

#[cfg(test)]
mod tests;
