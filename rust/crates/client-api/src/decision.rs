//! What became of a submission.
use rtdb_value::error::public;
use rtdb_typed_model::{
    fence::FenceState,
    submit::{
        AddResult, Evidence, Head, HistoryWindow, Refusal, Submit,
        WindowSide,
    },
};
use rtdb_storage_encoding::hash::Digest;
use rtdb_value::{
    error::{Anomaly, BusyKind, ConflictKind, FaultKind, IncorrectKind, Kind, NotFoundKind, UnavailableKind},
    timestamp::Timestamp,
};

mod decision_step;
mod decision_w41_step;
#[allow(unexpected_cfgs)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod decision_w50_step;
use decision_step::{Recovered, Told};
use decision_w41_step::receipt_after;

use crate::{CommitReceipt, ErrorClass};

/// A rejected transaction. The judge's evidence stays private to settlement and schema management.
#[derive(Clone, Eq, PartialEq)]
pub struct Rejection(pub(crate) Refusal);

impl std::fmt::Debug for Rejection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { std::fmt::Debug::fmt(&self.class(), f) }
}

impl From<Refusal> for Rejection {
    fn from(reason: Refusal) -> Self { Self(reason) }
}

impl Rejection {
    pub fn key_occupied(&self) -> bool { matches!(self.0, Refusal::KeyConflict) }

    pub fn class(&self) -> ErrorClass {
        use decision_w50_step::Failure;
        let failure = match &self.0 {
            Refusal::ReservationDeferred { .. } => Failure::Reservation,
            Refusal::StoredContradiction { .. } | Refusal::HistoryRegressed { .. } => Failure::InconsistentHistory,
            Refusal::EvidenceUnavailable | Refusal::BoundUnread { .. } | Refusal::UniqueUnread(_) => Failure::MissingEvidence,
            Refusal::KeyExpired => Failure::ExpiredKey,
            Refusal::RetryUnverifiable { .. } => Failure::UnverifiableRetry,
            Refusal::AssertFailed { .. } | Refusal::InvalidReadWitness { .. } | Refusal::Duplicate { .. }
            | Refusal::CounterBound { .. } | Refusal::CapacityExceeded(_) | Refusal::Unauthorized
            | Refusal::ProtectedRowUnreadable | Refusal::ConstraintAboveWriter | Refusal::UnknownTable { .. }
            | Refusal::InvalidKey | Refusal::InvalidMutation { .. } | Refusal::CounterType { .. }
            | Refusal::ZeroVector { .. } | Refusal::IncompatibleDefinition { .. } | Refusal::InvalidPredicate { .. }
            | Refusal::ErasedAggregateField | Refusal::Unsupported { .. } | Refusal::BasisRetired { .. }
            | Refusal::Erased { .. } => return request_class(&self.0),
            Refusal::OutsideWindow(_) | Refusal::GlobalChanged | Refusal::GlobalChangedAt { .. } | Refusal::NotAfterPredecessor { .. }
            | Refusal::LeadsTooFar | Refusal::ClockExhausted | Refusal::BasisAfterPredecessor { .. }
            | Refusal::Expired { .. } | Refusal::IndexBuilding { .. } | Refusal::KeyConflict
            | Refusal::Fence(_) | Refusal::IncarnationChanged => return ErrorClass::Conflict,
        };
        decision_w50_step::report(failure, ErrorClass::UnknownOutcome, ErrorClass::Overloaded, ErrorClass::Unavailable)
    }
}

fn request_class(reason: &Refusal) -> ErrorClass {
    use ErrorClass as Class;
    match reason {
        Refusal::AssertFailed { .. } | Refusal::InvalidReadWitness { .. } => Class::GuardFailed,
        Refusal::Duplicate { .. } => Class::UniqueViolation,
        Refusal::CounterBound { .. } | Refusal::CapacityExceeded(_) => Class::CounterBound,
        Refusal::Unauthorized | Refusal::ProtectedRowUnreadable | Refusal::ConstraintAboveWriter => Class::Unauthorized,
        Refusal::UnknownTable { .. } => Class::NotFound,
        Refusal::BasisRetired { .. } => Class::RetainedFloorViolated,
        Refusal::Erased { .. } => Class::Erased,
        _ => Class::InvalidRequest,
    }
}

/// A durable batch.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Applied {
    pub head: Head,
    pub batch_digest: Digest,
    pub adds: Vec<AddResult>,
    pub erasures: Vec<[u8; 16]>,
    pub fences: Vec<FenceState>,
    /// The batch erases and stands, but answers that were captured before it may still be on their way after the deadline.
    pub late: bool,
    /// What the client has verified of the record of the batch. `None` if it verifies nothing, and where the batch only found
    /// its fences standing, which records nothing.
    pub receipt: Option<CommitReceipt>,
}

/// What the database says of a request.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Decision {
    Applied(Applied),
    /// The batch writes nothing. The key stays free, so the same request is decided afresh.
    Validated { head: Head },
    /// Nothing was applied. A `recorded` refusal is durable and answers every later send. Another one speaks of this send only,
    /// so an earlier send whose answer was lost can still be applied. Only a recorded one can have a `receipt`.
    Refused { refusal: Rejection, recorded: bool, receipt: Option<CommitReceipt> },
}

/// Why a submission has no decision.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum SubmitError {
    /// Nothing was applied by any send of this call. The anomaly says whether the same request can succeed later.
    NotApplied(Anomaly),
    /// The request may have been applied, or may still be. Send it again under the same key, or settle it.
    Unknown(Anomaly),
    /// The key is decided or past its horizon, and the database no longer says how. Nothing more can be learned from the key.
    Forgotten(Anomaly),
}

/// The end of a request whose answer was lost.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Settlement {
    /// The request was decided before the key was closed.
    Decided(Decision),
    /// The request was not applied and never will be.
    Excluded,
    /// The key is decided or past its horizon, and the database no longer says how.
    Forgotten(Anomaly),
}

impl std::fmt::Display for SubmitError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let (told, anomaly) = match self {
            Self::NotApplied(anomaly) => ("not applied", anomaly),
            Self::Unknown(anomaly) => ("outcome unknown", anomaly),
            Self::Forgotten(anomaly) => ("outcome no longer kept", anomaly),
        };
        write!(formatter, "{told}: {anomaly}")
    }
}

impl std::error::Error for SubmitError {}

impl SubmitError {
    pub fn class(&self) -> ErrorClass {
        match self {
            Self::Unknown(_) | Self::Forgotten(_) => ErrorClass::UnknownOutcome,
            Self::NotApplied(error) => error.class(),
        }
    }

    pub fn anomaly(&self) -> &Anomaly {
        match self { Self::NotApplied(anomaly) | Self::Unknown(anomaly) | Self::Forgotten(anomaly) => anomaly }
    }
}

impl Decision {
    /// Reads the outcome of the typed judge. Every database reads it here, so they agree on which refusals are decisions.
    pub fn of(outcome: Result<Evidence, Refusal>) -> Result<Self, SubmitError> {
        Ok(match outcome {
            Ok(Evidence::Applied {
                head, batch_digest, adds, erasures, fences,
            }) => Self::Applied(Applied {
                head, batch_digest, adds, erasures, fences, late: false,
                receipt: None,
            }),
            Ok(Evidence::Validated { head, .. }) => Self::Validated { head },
            Ok(Evidence::Refused(refusal)) => Self::Refused { refusal: refusal.into(), recorded: true, receipt: None },
            Ok(Evidence::Unrecorded(refusal)) | Err(refusal) => match undecided(&refusal) {
                Some(error) => return Err(error),
                None => Self::Refused { refusal: refusal.into(), recorded: false, receipt: None },
            },
        })
    }

    /// For an implementation of [`crate::Database`] that has verified the record of this decision. A decision without a record
    /// stays as it is.
    pub fn verified_by(mut self, verified: CommitReceipt) -> Self {
        // What settles the key, whoever else holds it, is what was recorded.
        let recorded = decision_step::settles(self.told(), false);
        match &mut self {
            Self::Applied(Applied { receipt, .. }) | Self::Refused { receipt, .. } => {
                *receipt = receipt_after(recorded, receipt.take(), verified);
            }
            Self::Validated { .. } => {}
        }
        self
    }

    pub fn receipt(&self) -> Option<&CommitReceipt> {
        match self {
            Self::Applied(Applied { receipt, .. }) | Self::Refused { receipt, .. } => receipt.as_ref(),
            Self::Validated { .. } => None,
        }
    }

    /// Whether the decision holds for every send of the request, an earlier one whose answer was lost included.
    pub fn settles_the_key(&self) -> bool {
        // A key conflict says that another request holds the key for good.
        decision_step::settles(self.told(), matches!(self.cause(), Some(Refusal::KeyConflict)))
    }

    fn told(&self) -> Told {
        match self {
            Self::Applied(_) => Told::Applied,
            Self::Validated { .. } => Told::Validated,
            Self::Refused { recorded: true, .. } => Told::Recorded,
            Self::Refused { recorded: false, .. } => Told::Unrecorded,
        }
    }

    fn cause(&self) -> Option<&Refusal> {
        match self {
            Self::Refused { refusal, .. } => Some(&refusal.0),
            Self::Applied(_) | Self::Validated { .. } => None,
        }
    }
}

fn told(kind: Kind, message: &str) -> Anomaly { Anomaly::from_code(kind.code(), message) }

fn not_applied(kind: Kind, message: &str) -> Option<SubmitError> { Some(SubmitError::NotApplied(told(kind, message))) }

/// The error in the place of a refusal that judges nothing: the judge lacked what it needed, or the key has no answer any more.
fn undecided(refusal: &Refusal) -> Option<SubmitError> {
    match refusal {
        Refusal::KeyExpired => Some(SubmitError::Forgotten(told(Kind::NotFound(NotFoundKind::KeyExpired), "The retry key has expired"))),
        Refusal::RetryUnverifiable { position } => Some(SubmitError::Forgotten(told(
            Kind::Conflict(ConflictKind::RetryUnverifiable { position: position.0 }), "The request cannot be compared with the decided one",
        ))),
        Refusal::InvalidKey => not_applied(Kind::Incorrect(IncorrectKind::Invalid), "The retry key is invalid"),
        Refusal::StoredContradiction { .. } => not_applied(Kind::Fault(FaultKind::Internal), "The stored rows of a table contradict each other"),
        Refusal::HistoryRegressed { .. } => Some(SubmitError::NotApplied(Anomaly::from_code(public::REGRESSED.code(), "The history of the database went back"))),
        cause => passing(cause),
    }
}

/// The error in the place of a refusal that the same request may not meet again.
fn passing(cause: &Refusal) -> Option<SubmitError> {
    match cause {
        Refusal::ReservationDeferred { .. } => {
            not_applied(Kind::Busy(BusyKind::Busy), "Another decision came between")
        }
        Refusal::EvidenceUnavailable | Refusal::BoundUnread { .. }
        | Refusal::UniqueUnread(_) =>
            not_applied(Kind::Unavailable(UnavailableKind::Unavailable), "The evidence of the decision could not be read"),
        // `undecided` has answered these.
        Refusal::KeyExpired | Refusal::RetryUnverifiable { .. } | Refusal::InvalidKey | Refusal::StoredContradiction { .. }
        | Refusal::HistoryRegressed { .. }
        // Every other one judges the request. Each is named, so that a new one is placed where it is added.
        | Refusal::OutsideWindow(_) | Refusal::GlobalChanged | Refusal::GlobalChangedAt { .. } | Refusal::NotAfterPredecessor { .. }
        | Refusal::LeadsTooFar | Refusal::ClockExhausted | Refusal::BasisRetired { .. } | Refusal::BasisAfterPredecessor { .. }
        | Refusal::AssertFailed { .. } | Refusal::CounterBound { .. } | Refusal::CounterType { .. } | Refusal::ZeroVector { .. }
        | Refusal::Expired { .. } | Refusal::UnknownTable { .. }
        | Refusal::IndexBuilding { .. } | Refusal::InvalidMutation { .. }
        | Refusal::IncompatibleDefinition { .. } | Refusal::KeyConflict | Refusal::Erased { .. }
        | Refusal::ProtectedRowUnreadable | Refusal::InvalidReadWitness { .. } | Refusal::ErasedAggregateField
        | Refusal::InvalidPredicate { .. } | Refusal::CapacityExceeded(_) | Refusal::Unauthorized
        | Refusal::Unsupported { .. } | Refusal::Duplicate { .. } | Refusal::ConstraintAboveWriter
        | Refusal::Fence(_) | Refusal::IncarnationChanged => None,
    }
}

/// The request that closes the key of `request`. It keeps the key, the operations and what the key is compared by.
pub fn closing_request(request: &Submit) -> Submit {
    Submit {
        guards: Vec::new(), within: Some(HistoryWindow::Before(Timestamp(0))), ..request.clone()
    }
}

fn closed_for_good(decision: &Decision) -> bool {
    decision_step::closes(decision.told(), matches!(decision.cause(), Some(Refusal::OutsideWindow(WindowSide::Late))))
}

/// What the answer to the closing request settles, where it does not say that the original was first.
pub(crate) fn closed(answer: Result<Decision, SubmitError>) -> Result<Settlement, Anomaly> {
    match answer {
        Ok(decision) if closed_for_good(&decision) => Ok(Settlement::Excluded),
        Ok(_) => Err(still_open()),
        Err(error) => unanswered(error),
    }
}

/// What the answer to the original settles, once another request is known to hold its key.
pub(crate) fn recovered(answer: Result<Decision, SubmitError>) -> Result<Settlement, Anomaly> {
    let decision = match answer {
        Ok(decision) => decision,
        Err(error) => return unanswered(error),
    };
    // Only an earlier settlement can have closed the key.
    let closed = matches!(decision.cause(), Some(Refusal::KeyConflict));
    match decision_step::recovery(closed, decision.settles_the_key()) {
        Recovered::Excluded => Ok(Settlement::Excluded),
        Recovered::Decided => Ok(Settlement::Decided(decision)),
        Recovered::Open => Err(still_open()),
    }
}

/// What a request settles that brought no decision.
fn unanswered(error: SubmitError) -> Result<Settlement, Anomaly> {
    match error {
        SubmitError::Forgotten(anomaly) => Ok(Settlement::Forgotten(anomaly)),
        SubmitError::NotApplied(anomaly) | SubmitError::Unknown(anomaly) => Err(anomaly.with_prior_use_unknown()),
    }
}

fn still_open() -> Anomaly {
    Anomaly::from_code(public::OUTCOME_UNKNOWN.code(), "The answer does not settle the retry key")
        .with_prior_use_unknown()
}
