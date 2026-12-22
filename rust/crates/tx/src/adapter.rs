//! Durable adapter frame encoding.

use rtdb_typed::submit::{Refusal, SUBMIT_ENVELOPE};
use rtdb_value::timestamp::Timestamp;

use crate::system_time::TimeRefusal;

mod fingerprint;
mod frame;
pub use crate::model::{bind_client_admission_fingerprint, bind_custody_edep_fingerprint};
pub use fingerprint::submit_fingerprint;
#[cfg(test)]
pub(crate) use fingerprint::fingerprint;
#[cfg(test)]
pub(crate) use fingerprint::{bind_fence_fingerprint, submission_fingerprint};
pub(crate) use fingerprint::ordered_fingerprint;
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
    /// The caller bound the writer epoch. Speculative generation alone does not grant this authority.
    pub is_writer_bound: bool,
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
    /// The digest of the wire request (`rtdb_adapter_api::evidence::request`). With one, the recorded decision signs a
    /// commitment that a reply can open. An in-process caller has no wire request and gets no such evidence.
    pub request: Option<rtdb_value::hash::Digest>,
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

#[cfg(test)]
mod tests;
