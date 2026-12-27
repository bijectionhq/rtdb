//! Durable facts of a derived copy. Locators route work. Only an exact
//! observed successor can settle a publication, including after a restart.
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod custody_step;
use custody_step::{self as step, Stage};
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod custody_w37_step;
use custody_w37_step::{self as cleanup, Debt};

pub type RegistrationId = [u8; 32];

/// Stable identity of the database whose observation authorizes a visit.
/// A keeper for a destination or its signing key cannot supply this value.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct SourceIdentity {
    pub database: [u8; 16],
    pub writer: [u8; 32],
    pub incarnation: [u8; 16],
}

/// Observations can be made after a reservation has been persisted.
/// An unobserved reservation confers no source acknowledgment.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum Coverage {
    Unobserved,
    Observed { position: u64, closure_revision: [u8; 32] },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd, Serialize, Deserialize)]
pub struct Locator(pub [u8; 32]);

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ExternalBirth(pub [u8; 32]);

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Phase {
    Bound,
    Staging { operation: [u8; 32], successor: [u8; 32], was_empty: bool },
    Abandoned { operation: [u8; 32], successor: [u8; 32], was_empty: bool },
    Prepared { operation: [u8; 32], successor: [u8; 32], was_empty: bool, staged: bool },
    Published,
    Retired { receipt: [u8; 32] },
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Obligation {
    /// Exclusively owned, previously absent objects. Never include a shared object.
    pub staged: Vec<[u8; 32]>,
    /// Failure and cursor of the live head survive staging and cleanup.
    pub rejection: Option<Rejection>,
    pub cleanup_rejection: Option<Rejection>,
    pub live_turn: bool,
    pub locator: Locator,
    pub route: Vec<u8>,
    pub generation: u64,
    pub head: [u8; 32],
    pub phase: Phase,
    pub reconciled_at: Option<u64>,
    /// Host-defined cursor. It is never evidence of completion.
    pub progress: Vec<u8>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum Rejection {
    Unavailable, WrongBirth, UnexpectedHead, InvalidProgress, RetirementFailed,
    AuthorityUnavailable, ProviderUnavailable, CleanupRequired, PublicationUnknown,
    HistoryCollected, BudgetExhausted, AcknowledgementRequired, ChangedSelection, GrantRevoked, DestructionPending, ClosurePending,
}

impl Rejection {
    /// Stable host diagnostic, independent of provider messages.
    pub fn code(self) -> &'static str {
        match self {
            Self::Unavailable => "Unavailable",
            Self::WrongBirth => "WrongBirth",
            Self::UnexpectedHead => "UnexpectedHead",
            Self::InvalidProgress => "InvalidProgress",
            Self::RetirementFailed => "RetirementFailed",
            Self::AuthorityUnavailable => "AuthorityUnavailable",
            Self::ProviderUnavailable => "ProviderUnavailable",
            Self::CleanupRequired => "CleanupRequired",
            Self::PublicationUnknown => "PublicationUnknown",
            Self::HistoryCollected => "HistoryCollected",
            Self::BudgetExhausted => "BudgetExhausted",
            Self::AcknowledgementRequired => "AcknowledgementRequired",
            Self::ChangedSelection => "ChangedSelection",
            Self::GrantRevoked => "GrantRevoked",
            Self::DestructionPending => "DestructionPending",
            Self::ClosurePending => "ClosurePending",
        }
    }
}

impl std::fmt::Display for Rejection {
    fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(out, "derivation visit refused ({self:?})")
    }
}
impl std::error::Error for Rejection {}

impl Obligation {
    /// An observed predecessor cannot discharge possible physical copies.
    pub fn requires_cleanup(&self, generation: u64) -> bool {
        cleanup::owes_cleanup(self.debt(), generation == self.generation)
    }

    pub fn outstanding(&self) -> Option<Rejection> {
        cleanup::first_failure(self.rejection, self.cleanup_rejection)
    }

    pub fn pending(&self) -> bool {
        step::is_pending(self.stage(), self.reconciled_at.is_some())
    }

    fn debt(&self) -> Debt {
        match self.phase {
            Phase::Staging { .. } | Phase::Abandoned { .. } => Debt::Unsettled,
            Phase::Prepared { staged, .. } => Debt::Prepared { staged },
            Phase::Bound | Phase::Published | Phase::Retired { .. } => Debt::Clear,
        }
    }

    fn stage(&self) -> Stage {
        match self.phase {
            Phase::Bound => Stage::Bound,
            Phase::Staging { was_empty, .. } | Phase::Abandoned { was_empty, .. } |
            Phase::Prepared { was_empty, .. } => Stage::Prepared { was_empty },
            Phase::Published => Stage::Published,
            Phase::Retired { .. } => Stage::Retired,
        }
    }

    /// Whether `head` is the prepared successor. `None` where nothing is prepared.
    fn names_successor(&self, head: [u8; 32]) -> Option<bool> {
        match self.phase {
            Phase::Prepared { successor, .. } => Some(successor == head),
            Phase::Bound | Phase::Staging { .. } | Phase::Abandoned { .. } | Phase::Published | Phase::Retired { .. } => None,
        }
    }

    /// The observed birth is the lookup key. Never infer continuity from
    /// the size of a revision number or the presence of a path.
    pub fn accepts(&self, generation: u64, head: [u8; 32], populated: bool) -> bool {
        let current = step::is_current(self.generation == generation, self.head == head);
        let follows = step::follows(self.generation, generation);
        step::accepted(
            current, step::may_stand(self.stage(), populated),
            step::succeeds(populated, follows, self.names_successor(head)),
        )
    }
}

#[derive(Clone, Serialize, Deserialize)]
pub struct Inventory {
    pub source: SourceIdentity,
    pub coverage: Coverage,
    /// Advances across cleanup, release and cancellation, including identical retries.
    pub attempts: u64,
    pub entries: BTreeMap<RegistrationId, Obligation>,
    pub after: Option<RegistrationId>,
}
