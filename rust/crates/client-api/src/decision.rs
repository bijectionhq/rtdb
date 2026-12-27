//! What became of a submission.
use rtdb_typed::{
    fence::FenceState,
    submit::{
        AddResult, BoundGroup, Branch, Evidence, Head, HistoryWindow, Refusal, RowDeadlineCancelled, RowDeadlineEdited, Submit,
        WindowSide,
    },
};
use rtdb_value::{
    error::{Anomaly, BusyKind, ConflictKind, FaultKind, IncorrectKind, Kind, NotFoundKind, UnavailableKind},
    hash::Digest,
    timestamp::Timestamp,
};

/// A durable batch.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Applied {
    pub head: Head,
    pub branch: Branch,
    pub batch_digest: Digest,
    pub adds: Vec<AddResult>,
    pub condition_adds: Vec<AddResult>,
    pub row_deadlines: Vec<RowDeadlineEdited>,
    pub cancelled: Vec<RowDeadlineCancelled>,
    pub erasures: Vec<[u8; 16]>,
    pub fit_denials: Vec<BoundGroup>,
    pub fences: Vec<FenceState>,
    /// The batch erases and stands, but answers that were captured before it may still be on their way after the deadline.
    pub late: bool,
}

/// What the database says of a request.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Decision {
    Applied(Applied),
    /// The selected arm writes nothing. The key stays free, so the same request is decided afresh.
    Validated { head: Head, branch: Branch },
    /// Nothing was applied. A `recorded` refusal is durable and answers every later send. Another one speaks of this send only,
    /// so an earlier send whose answer was lost can still be applied.
    Refused { refusal: Refusal, recorded: bool },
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
    pub fn anomaly(&self) -> &Anomaly {
        match self { Self::NotApplied(anomaly) | Self::Unknown(anomaly) | Self::Forgotten(anomaly) => anomaly }
    }
}

impl Decision {
    /// Reads the outcome of the typed judge. Every database reads it here, so they agree on which refusals are decisions.
    pub fn of(outcome: Result<Evidence, Refusal>) -> Result<Self, SubmitError> {
        Ok(match outcome {
            Ok(Evidence::Applied {
                head, branch, batch_digest, adds, condition_adds, row_deadlines, cancelled, erasures, fit_denials, fences,
            }) => Self::Applied(Applied {
                head, branch, batch_digest, adds, condition_adds, row_deadlines, cancelled, erasures, fit_denials, fences, late: false,
            }),
            Ok(Evidence::Validated { head, branch, .. }) => Self::Validated { head, branch },
            Ok(Evidence::Refused(refusal)) => Self::Refused { refusal, recorded: true },
            Ok(Evidence::Unrecorded(refusal)) | Err(refusal) => match undecided(&refusal) {
                Some(error) => return Err(error),
                None => Self::Refused { refusal, recorded: false },
            },
        })
    }

    /// Whether the decision holds for every send of the request, an earlier one whose answer was lost included.
    pub fn settles_the_key(&self) -> bool {
        match self {
            Self::Applied(_) | Self::Refused { recorded: true, .. } => true,
            // Another request holds the key for good.
            Self::Refused { refusal, .. } => matches!(refusal.site_and_cause().1, Refusal::KeyConflict),
            Self::Validated { .. } => false,
        }
    }
}

/// The error in the place of a refusal that judges nothing: the judge lacked what it needed, or the key has no answer any more.
fn undecided(refusal: &Refusal) -> Option<SubmitError> {
    let told = |kind: Kind, message: &str| Anomaly::from_code(kind.code(), message);
    let not_applied = |kind, message| Some(SubmitError::NotApplied(told(kind, message)));
    match refusal.site_and_cause().1 {
        Refusal::KeyExpired => Some(SubmitError::Forgotten(told(Kind::NotFound(NotFoundKind::KeyExpired), "The retry key has expired"))),
        Refusal::RetryUnverifiable { position } => Some(SubmitError::Forgotten(told(
            Kind::Conflict(ConflictKind::RetryUnverifiable { position: position.0 }), "The request cannot be compared with the decided one",
        ))),
        Refusal::InvalidKey => not_applied(Kind::Incorrect(IncorrectKind::Invalid), "The retry key is invalid"),
        Refusal::StoredContradiction { .. } => not_applied(Kind::Fault(FaultKind::Internal), "The stored rows of a table contradict each other"),
        Refusal::HistoryRegressed { .. } => not_applied(Kind::Fault(FaultKind::Regressed), "The history of the database went back"),
        Refusal::BindingProbeRetired => not_applied(Kind::Conflict(ConflictKind::EraseRetired), "An erase entry has retired"),
        Refusal::BindingParked | Refusal::ReservationDeferred { .. } | Refusal::ScopedEvidenceMoved => {
            not_applied(Kind::Busy(BusyKind::Busy), "Another decision came between")
        }
        Refusal::EvidenceUnavailable | Refusal::BindingUnread { .. } | Refusal::DescendantBindingUnread { .. } | Refusal::BoundUnread { .. }
        | Refusal::HoldDestinationsUnread(_) | Refusal::UniqueUnread(_) | Refusal::ScopedHoldersUnread(_)
        | Refusal::ArmObservationsUnread(_) =>
            not_applied(Kind::Unavailable(UnavailableKind::Unavailable), "The evidence of the decision could not be read"),
        // Every other one judges the request. Each is named, so that a new one is placed where it is added.
        Refusal::OutsideWindow(_) | Refusal::GlobalChanged | Refusal::GlobalChangedAt { .. } | Refusal::NotAfterPredecessor { .. }
        | Refusal::LeadsTooFar | Refusal::ClockExhausted | Refusal::BasisRetired { .. } | Refusal::BasisAfterPredecessor { .. }
        | Refusal::AssertFailed { .. } | Refusal::CounterBound { .. } | Refusal::CounterType { .. } | Refusal::ZeroVector { .. }
        | Refusal::RowDeadline { .. } | Refusal::Expired { .. } | Refusal::RowAbsent { .. } | Refusal::UnknownTable { .. }
        | Refusal::IndexBuilding { .. } | Refusal::StageHeld { .. } | Refusal::InvalidMutation { .. }
        | Refusal::IncompatibleDefinition { .. } | Refusal::KeyConflict | Refusal::Erased { .. } | Refusal::BindingClosed { .. }
        | Refusal::BindingConflict { .. } | Refusal::BindingProposalExpired { .. } | Refusal::GenerationBelowFloor { .. }
        | Refusal::ProtectedRowUnreadable | Refusal::InvalidReadWitness { .. } | Refusal::ErasedAggregateField
        | Refusal::InvalidPredicate { .. } | Refusal::At { .. } | Refusal::CapacityExceeded(_) | Refusal::Unauthorized
        | Refusal::Unsupported { .. } | Refusal::Duplicate { .. } | Refusal::ConstraintAboveWriter | Refusal::Reaction(_)
        | Refusal::Fence(_) | Refusal::IncarnationChanged | Refusal::UnitIdTooShort | Refusal::HoldUnfound { .. } => None,
    }
}

/// The request that closes the key of `request`. It keeps the key, the operations and what the key is compared by.
pub fn closing_request(request: &Submit) -> Submit {
    Submit {
        guards: Vec::new(), alternative: None, within: Some(HistoryWindow::Before(Timestamp(0))), ..request.clone()
    }
}

fn closed_for_good(decision: &Decision) -> bool {
    matches!(decision, Decision::Refused { refusal, recorded: true }
        if matches!(refusal.site_and_cause().1, Refusal::OutsideWindow(WindowSide::Late)))
}

/// What the answer to the closing request settles, where it does not say that the original was first.
pub(crate) fn closed(answer: Result<Decision, SubmitError>) -> Result<Settlement, Anomaly> {
    match answer {
        Ok(decision) if closed_for_good(&decision) => Ok(Settlement::Excluded),
        Ok(_) => Err(still_open()),
        Err(SubmitError::Forgotten(anomaly)) => Ok(Settlement::Forgotten(anomaly)),
        Err(SubmitError::NotApplied(anomaly) | SubmitError::Unknown(anomaly)) => Err(anomaly.with_prior_use_unknown()),
    }
}

/// What the answer to the original settles, once another request is known to hold its key.
pub(crate) fn recovered(answer: Result<Decision, SubmitError>) -> Result<Settlement, Anomaly> {
    match answer {
        // The key was closed by an earlier settlement.
        Ok(Decision::Refused { refusal: Refusal::KeyConflict, .. }) => Ok(Settlement::Excluded),
        Ok(decision) if decision.settles_the_key() => Ok(Settlement::Decided(decision)),
        Ok(_) => Err(still_open()),
        Err(SubmitError::Forgotten(anomaly)) => Ok(Settlement::Forgotten(anomaly)),
        Err(SubmitError::NotApplied(anomaly) | SubmitError::Unknown(anomaly)) => Err(anomaly.with_prior_use_unknown()),
    }
}

fn still_open() -> Anomaly {
    Anomaly::from_code(Kind::Unavailable(UnavailableKind::OutcomeUnknown).code(), "The answer does not settle the retry key")
        .with_prior_use_unknown()
}
