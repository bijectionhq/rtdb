//! The admission, basis and progress of one typed adapter submit.

use rtdb_domain::table_versions::VersionExpectation;
use rtdb_submit::submit::Refusal;

use self::clock::ClockRefusal;
use crate::premises::FreshPremises;
use crate::system_time::TimeRefusal;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod clock;

impl From<TimeRefusal> for Refusal {
    fn from(refusal: TimeRefusal) -> Self {
        match clock::submit_refusal(refusal) {
            ClockRefusal::NotAfterPredecessor { predecessor } => Self::NotAfterPredecessor { predecessor },
            ClockRefusal::LeadsTooFar => Self::LeadsTooFar,
            ClockRefusal::ClockExhausted => Self::ClockExhausted,
        }
    }
}

#[test]
fn submit_preserves_clock_failures_and_signed_predecessors() {
    use rtdb_value::timestamp::Timestamp;

    assert_eq!(
        Refusal::from(TimeRefusal::NotAfterPredecessor { predecessor: -17 }),
        Refusal::NotAfterPredecessor { predecessor: Timestamp(-17) },
    );
    assert_eq!(Refusal::from(TimeRefusal::LeadsTooFar), Refusal::LeadsTooFar);
    assert_eq!(Refusal::from(TimeRefusal::Exhausted), Refusal::ClockExhausted);
}

/// A serving scope that fresh adapter work must still hold.
#[derive(Clone)]
pub struct SubmitScope {
    pub epoch: u64,
    pub pool: Option<String>,
}

/// Whether the writer has decided an append of one exchange's write. Every copy of the request shares it.
/// The writer sets it when it builds the write's append candidate, before any keeper can see the write, and never
/// clears it. Once the writer has answered the exchange, an unset mark proves that the exchange appended nothing
/// (RTDB.Transaction.AppendedNothing). An exchange abandoned without an answer proves nothing: its work may still be ordered.
#[derive(Clone, Debug, Default)]
pub struct AppendMark(std::sync::Arc<std::sync::atomic::AtomicBool>);

impl AppendMark {
    pub fn decide(&self) { self.0.store(true, std::sync::atomic::Ordering::SeqCst); }

    pub fn is_decided(&self) -> bool { self.0.load(std::sync::atomic::Ordering::SeqCst) }
}

/// Hears the speculative place of a decision that readers can already see, before its receipt is durable. It is dropped
/// uncalled when the submit ends without such a decision.
pub type DecidedHook = Box<dyn FnOnce(rtdb_submit::submit::Decided) + Send + Sync>;

/// Fresh admission, basis and progress of one typed adapter submit.
#[derive(Default)]
pub struct AdapterSubmitOptions {
    pub commit_requirement: rtdb_frame_evidence::commit_proof::CommitRequirement,
    /// The caller bound the writer epoch. Speculative generation alone does not grant this authority.
    pub is_writer_bound: bool,
    pub serving_scope: Option<SubmitScope>,
    pub require_dedicated_turn: bool,
    pub span: bool,
    pub basis_generation: Option<rtdb_storage_encoding::coord::SpeculativeGeneration>,
    /// The authenticated stable actor that owns the counters this submission adds to.
    pub counter_actor: Option<rtdb_bounds::owner_counter::CounterActor>,
    pub decided: Option<DecidedHook>,
    /// The versions a fresh decision requires; an exact retry replays its retained receipt first.
    pub versions: Option<VersionExpectation>,
    /// The digest of the wire request (`rtdb_adapter_api::evidence::request`). With one, the recorded decision signs a
    /// commitment that a reply can open. An in-process caller has no wire request and gets no such evidence.
    pub request: Option<rtdb_storage_encoding::hash::Digest>,
    /// Set once the writer decides an append of this submit.
    pub append: AppendMark,
}

impl AdapterSubmitOptions {
    /// The premises a fresh decision of this submit requires.
    pub fn premises(&self) -> FreshPremises<'_> { FreshPremises { generation: self.basis_generation, versions: self.versions.as_ref() } }
}
