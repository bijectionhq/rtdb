//! Every copy that was derived from one database, and what each still owes to an erasure.
use std::fmt;

use rtdb_derivation::{
    custody::{Coverage, ExternalBirth, Locator, Rejection, SourceIdentity},
    lifecycle::{Cleanup, Destination, State, Visit},
};
use rtdb_history::archive::SourceTip;
use rtdb_value::coord::{DatabaseId, Version};

use super::{ArchiveError, Digest};

mod custody_step;

/// The database that copies are derived from: its id, its writer and the birth of its keeper.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SourceBirth(SourceIdentity);

impl SourceBirth {
    pub(super) fn of(tip: &SourceTip) -> Option<Self> {
        Some(Self(SourceIdentity { database: tip.database, writer: tip.writer, incarnation: tip.incarnation? }))
    }

    pub fn database(&self) -> DatabaseId { DatabaseId(self.0.database) }
}

/// The identity that a copy was created with. A path or a name does not replace it.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CopyBirth(pub Digest);

/// A copy as its provider reported it: which one, at which revision and with which content.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CopyRevision(Destination);

impl CopyRevision {
    /// The caller authenticates all three. Revision 0 is a copy without content.
    pub fn new(birth: CopyBirth, revision: u64, head: Digest) -> Self {
        Self(Destination::external(ExternalBirth(birth.0), revision, head))
    }

    /// Names the copy in an [`ArchiveCustody`].
    pub fn id(&self) -> Digest { self.0.id() }
}

/// Why an inventory did not take a step.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CustodyRefusal(Rejection);

impl CustodyRefusal {
    /// For the diagnostics of a host. No message of a provider is in it.
    pub fn code(&self) -> &'static str { self.0.code() }

    /// A copy was left between two states. [`ArchiveCustody::cleanup`] says what to remove.
    pub fn owes_cleanup(&self) -> bool {
        custody_step::owes_cleanup(self.0 == Rejection::CleanupRequired, self.0 == Rejection::PublicationUnknown)
    }

    /// The source could not be observed, so the visit says nothing about the copy.
    pub fn unavailable() -> Self { Self(Rejection::AuthorityUnavailable) }

    /// The provider of the copy gave no answer.
    pub fn provider_unavailable() -> Self { Self(Rejection::ProviderUnavailable) }

    /// The copy could not be removed.
    pub fn retirement_failed() -> Self { Self(Rejection::RetirementFailed) }
}

impl From<ArchiveError> for CustodyRefusal {
    fn from(error: ArchiveError) -> Self {
        Self(match error {
            ArchiveError::AuthorityUnavailable => Rejection::AuthorityUnavailable, ArchiveError::GrantRevoked => Rejection::GrantRevoked,
            ArchiveError::SourceChanged => Rejection::ChangedSelection,
            ArchiveError::Unavailable => Rejection::ProviderUnavailable,
            ArchiveError::ClosurePending => Rejection::ClosurePending, ArchiveError::PublicationUnknown => Rejection::PublicationUnknown,
            ArchiveError::OutsideArchive => Rejection::HistoryCollected,
            ArchiveError::TooLarge => Rejection::BudgetExhausted,
            ArchiveError::InvalidHistory | ArchiveError::Corrupt | ArchiveError::Pinned => Rejection::UnexpectedHead,
        })
    }
}

impl fmt::Display for CustodyRefusal {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result { fmt::Display::fmt(&self.0, out) }
}

impl std::error::Error for CustodyRefusal {}

/// What a visit to a copy found or did.
pub enum VisitOutcome {
    /// The copy depends on nothing that is erased.
    Live,
    /// There is more to do. `progress` comes back with the next [`DueVisit`].
    Pending { progress: Vec<u8> },
    Failed { progress: Vec<u8>, refusal: CustodyRefusal },
    /// The copy is gone for good, and `receipt` is the evidence of its provider.
    Retired { receipt: Digest },
    /// The objects of this operation will not be published.
    Abandoned { operation: Digest },
    /// The objects of this operation are removed.
    Cleaned { operation: Digest },
}

/// The copy whose turn it is.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DueVisit {
    pub id: Digest,
    /// Where the host finds the copy, as it was enrolled.
    pub route: Vec<u8>,
    pub progress: Vec<u8>,
    /// Objects that only this copy has, and that a failed publication can have left behind.
    pub staged: Vec<Digest>,
}

/// What a broken publication left behind.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CleanupOrder {
    pub operation: Digest,
    pub successor: Digest,
    /// The abandonment is recorded. Until then the objects of the operation stay.
    pub abandoned: bool,
}

/// The inventory of the copies of one source.
///
/// Change a clone, store [`Self::image`] conditionally, and act on the answer only once it is durable. After a write whose
/// outcome is unknown, read the stored image again.
#[derive(Clone)]
pub struct ArchiveCustody(State);

impl ArchiveCustody {
    pub fn new(source: SourceBirth) -> Self { Self(State::new(source.0, Coverage::Unobserved)) }

    /// `None` for an empty image, which is an inventory that was never stored.
    pub fn open(image: &[u8]) -> Result<Option<Self>, ArchiveError> {
        Ok(State::decode(image).map_err(|_| ArchiveError::Corrupt)?.map(Self))
    }

    pub fn image(&self) -> Result<Vec<u8>, ArchiveError> { self.0.encode().map_err(|_| ArchiveError::TooLarge) }

    pub fn belongs_to(&self, source: SourceBirth) -> bool { self.0.matches(source.0) }

    pub fn is_empty(&self) -> bool { self.0.entries().is_empty() }

    /// The source was observed at `at`, with this revision of its erasures. Every copy is due again if either is new.
    pub fn observe(&mut self, at: Version, closure_revision: Digest) { self.0.cover(coverage(at, closure_revision)) }

    /// Lists a copy before it gets any content. `false` if it is listed so already. `locator` is one place, for one copy.
    pub fn enroll(
        &mut self, copy: CopyRevision, locator: Digest, route: Vec<u8>, moved_from: Option<Digest>,
    ) -> Result<bool, CustodyRefusal> {
        self.0.bind(copy.0, Locator(locator), route, moved_from.map(Locator)).map_err(CustodyRefusal)
    }

    /// Takes a copy off the list that never got any content.
    pub fn cancel(&mut self, copy: CopyRevision) -> Result<(), CustodyRefusal> { self.0.cancel_unused(copy.0).map_err(CustodyRefusal) }

    /// Records the objects that the next publication will write, and names the operation. Store this before the first of them.
    pub fn stage(&mut self, prior: CopyRevision, successor: Digest, objects: Vec<Digest>) -> Result<Digest, CustodyRefusal> {
        self.0.stage(prior.0, successor, objects).map_err(CustodyRefusal)
    }

    /// Every staged object is durable. Store this before the publication itself.
    pub fn prepare(&mut self, prior: CopyRevision, successor: Digest, operation: Digest) -> Result<(), CustodyRefusal> {
        self.0.prepare_staged(prior.0, successor, operation).map_err(CustodyRefusal)
    }

    /// The provider shows the successor of the operation.
    pub fn published(&mut self, now: CopyRevision, operation: Digest) -> Result<(), CustodyRefusal> {
        self.0.resolve_staged(now.0, operation).map_err(CustodyRefusal)
    }

    /// The operation will never be published. Only then may its objects be removed.
    pub fn abandon(&mut self, prior: CopyRevision, operation: Digest) -> Result<(), CustodyRefusal> {
        self.0.abandon(prior.0, operation).map_err(CustodyRefusal)
    }

    /// The objects of an abandoned operation are gone.
    pub fn cleaned(&mut self, prior: CopyRevision, operation: Digest) -> Result<(), CustodyRefusal> {
        self.0.cleaned(prior.0, operation).map_err(CustodyRefusal)
    }

    /// What a broken publication left behind at a copy, where `selected` is the content that its provider shows.
    pub fn cleanup(&self, birth: CopyBirth, selected: Option<Digest>) -> Result<Option<CleanupOrder>, CustodyRefusal> {
        let birth = ExternalBirth(birth.0);
        let id = Destination::external(birth, 0, [0; 32]).id();
        let entry = self.0.entries().get(&id).ok_or(CustodyRefusal(Rejection::WrongBirth))?;
        let owed = Cleanup::of(birth, id, entry, selected).map_err(CustodyRefusal)?;
        Ok(owed.map(|owed| CleanupOrder { operation: owed.operation, successor: owed.successor, abandoned: owed.abandoned }))
    }

    /// Takes a retired copy off the list, against the receipt that it was retired with.
    pub fn release(&mut self, id: Digest, receipt: Digest) -> Result<(), CustodyRefusal> {
        self.0.release(id, receipt).map_err(CustodyRefusal)
    }

    /// The copy to visit next while the source is at `at`. Each gets its turn, also after another one failed.
    pub fn due(&self, at: Version, closure_revision: Digest) -> Option<DueVisit> {
        self.0.next_pending(coverage(at, closure_revision)).map(|(id, entry)| {
            DueVisit { id, route: entry.route, progress: entry.progress, staged: entry.staged }
        })
    }

    /// Records what a visit found. `true` if the copy is still due.
    pub fn visited(
        &mut self, copy: CopyRevision, outcome: VisitOutcome, at: Version,
    ) -> Result<bool, CustodyRefusal> {
        self.0.record(copy.id(), Ok(visit(copy.0, outcome)), at.0).map_err(CustodyRefusal)
    }

    /// Records that the visit to `id` did not reach the copy.
    pub fn missed(&mut self, id: Digest, refusal: CustodyRefusal, at: Version) -> CustodyRefusal {
        match self.0.record(id, Err(refusal.0), at.0) {
            Err(told) => CustodyRefusal(told),
            Ok(_) => refusal,
        }
    }

    /// How many copies are due while the source is at `at`, and the first failure among them.
    pub fn outstanding(&self, at: Version, closure_revision: Digest) -> (usize, Option<CustodyRefusal>) {
        let (count, failure) = self.0.status(coverage(at, closure_revision));
        (count, failure.map(CustodyRefusal))
    }
}

fn coverage(at: Version, closure_revision: Digest) -> Coverage { Coverage::Observed { position: at.0, closure_revision } }

fn visit(copy: Destination, outcome: VisitOutcome) -> Visit {
    match outcome {
        VisitOutcome::Live => copy.live(),
        VisitOutcome::Pending { progress } => copy.pending(progress),
        VisitOutcome::Failed { progress, refusal } => copy.deferred(progress, refusal.0),
        VisitOutcome::Retired { receipt } => copy.retired(receipt),
        VisitOutcome::Abandoned { operation } => copy.abandoned(operation),
        VisitOutcome::Cleaned { operation } => copy.cleaned(operation),
    }
}
