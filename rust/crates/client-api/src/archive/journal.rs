//! The private image of one derived copy, which advances only under a fresh observation of its source.
use std::{cell::RefCell, fmt, future::Future, io, pin::pin, task::{Context, Poll, Waker}};

use rtdb_derivation::{
    checkpoint::{self, JournalPermit, JournalSource, PublicationJournal, Registration, Retirement},
    lifecycle::Destination,
};
use rtdb_effects::journal::{CommitError, Expectation, Position};
use rtdb_history::archive::Refusal;
use rtdb_typed::replication::observation::{Captured, PublicationSource, Request};
use rtdb_value::coord::Version;

use super::{ArchiveError, ArchiveHandle, Digest, ReplicationCursor};

mod journal_step;
use journal_step::{Held, RefusedBy, Upkeep};

/// Where a copy keeps its one image. `rtdb-embedded` has one over a directory.
pub trait ArchiveJournal: Send {
    /// The birth of the storage, which no path and no image replaces.
    fn incarnation(&self) -> [u8; 16];

    /// The image, which is empty at first. An error says that the journal lost its storage or has an unknown write.
    fn image(&self) -> io::Result<&[u8]>;

    /// Rises by one with each replacement.
    fn generation(&self) -> u64;

    /// Refuses an image of `bytes` that could not be stored, before anything is written.
    fn check(&self, bytes: usize) -> Result<(), JournalError>;

    /// Replaces the image. The new one is durable and the old one is gone when this returns.
    fn replace(&mut self, image: &[u8]) -> Result<CheckpointReceipt, JournalError>;
}

/// What a journal stored, or tried to.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CheckpointReceipt {
    pub installation: [u8; 16],
    pub incarnation: [u8; 16],
    /// Where the image stands in the journal of its storage.
    pub position: u64,
    pub digest: Digest,
}

impl CheckpointReceipt {
    fn expectation(self) -> Expectation {
        let Self { installation, incarnation, position, digest } = self;
        Expectation { installation, incarnation, position: Position::Checkpoint(position), digest }
    }

    fn of(expectation: Expectation) -> Self {
        let Expectation { installation, incarnation, position, digest } = expectation;
        let (Position::Checkpoint(position) | Position::Decision(position)) = position;
        Self { installation, incarnation, position, digest }
    }
}

#[derive(Debug)]
pub enum JournalError {
    /// The image is what it was.
    Refused(io::Error),
    /// The image is the old one or the new one. Open the journal again before anything else.
    Unknown(CheckpointReceipt, io::Error),
    /// The source did not allow it. The image is what it was.
    Source(ArchiveError),
}

impl JournalError {
    fn commit(self) -> CommitError {
        match self {
            Self::Refused(error) => CommitError::Refused(error),
            Self::Unknown(receipt, error) => CommitError::Unknown(receipt.expectation(), error),
            Self::Source(error) => CommitError::Refused(io::Error::other(error)),
        }
    }
}

impl From<CommitError> for JournalError {
    fn from(error: CommitError) -> Self {
        match error {
            CommitError::Unknown(expectation, error) => Self::Unknown(CheckpointReceipt::of(expectation), error),
            CommitError::Refused(error) => {
                let refusal = error.get_ref().and_then(|inner| inner.downcast_ref::<Refusal>()).copied();
                match journal_step::refused_by(refusal) {
                    RefusedBy::Journal => Self::Refused(error),
                    RefusedBy::Source(refusal) => Self::Source(refusal.into()),
                }
            }
        }
    }
}

impl From<ArchiveError> for JournalError {
    fn from(error: ArchiveError) -> Self { Self::Source(error) }
}

impl fmt::Display for JournalError {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Refused(error) => write!(out, "the journal refused the image: {error}"),
            Self::Unknown(_, error) => write!(out, "nobody knows whether the journal has the image: {error}"),
            Self::Source(error) => fmt::Display::fmt(error, out),
        }
    }
}

impl std::error::Error for JournalError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(match self {
            Self::Refused(error) | Self::Unknown(_, error) => error,
            Self::Source(error) => error,
        })
    }
}

/// The end of a copy. It says nothing about copies of the copy.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RetiredCopy {
    /// The commitment of the cursor that the copy had.
    pub predecessor: Digest,
    pub at: Version,
    pub generation: u64,
}

impl From<Retirement> for RetiredCopy {
    fn from(retired: Retirement) -> Self {
        Self { predecessor: retired.predecessor, at: Version(retired.observed_at), generation: retired.generation }
    }
}

pub enum JournalState {
    Empty,
    /// The cursor and the image that were published together.
    Active { cursor: ReplicationCursor, image: Vec<u8> },
    Retired(RetiredCopy),
}

impl JournalState {
    fn held(self) -> Held<ReplicationCursor, RetiredCopy> {
        match self {
            Self::Empty => Held::Nothing,
            Self::Active { cursor, .. } => Held::Copy(cursor),
            Self::Retired(retired) => Held::End(retired),
        }
    }
}

/// What became of an image that was to be published.
#[derive(Debug)]
pub enum Publication {
    Stored(CheckpointReceipt),
    /// These units of the image are erased. Nothing was stored.
    Erased(std::collections::BTreeSet<Digest>),
}

/// What a journal has. Advance or reconcile the copy before its image is shown to anyone.
pub fn inspect_journal(journal: &mut dyn ArchiveJournal) -> io::Result<JournalState> {
    Ok(match checkpoint::inspect(&Attached(journal))? {
        Registration::Empty => JournalState::Empty,
        Registration::Active { tip, image } => {
            JournalState::Active { cursor: ReplicationCursor(tip), image: image.to_vec() }
        }
        Registration::Retired(retired) => JournalState::Retired(retired.into()),
    })
}

impl ArchiveHandle {
    /// Publishes `image` at `next` over the image at `predecessor`, unless a unit of it is erased by now.
    ///
    /// The source is observed again for this and holds still until the image is durable.
    pub async fn publish(
        &self, journal: &mut dyn ArchiveJournal, predecessor: Option<&ReplicationCursor>, next: &ReplicationCursor, image: &[u8],
    ) -> Result<Publication, JournalError> {
        let tip = &next.0;
        self.ask(Request::Reconcile { prior: tip.clone() }, |reply| {
            let source = Observed::of(reply.captured);
            let mut journal = Attached(journal);
            let mut loan = checkpoint::guard_journal(&source, &mut journal)?;
            let published = at_once(loan.with_observed(tip, |_, erased, mut window| {
                if !journal_step::may_store(erased.len()) { return Ok(Publication::Erased(erased)); }
                checkpoint::checkpoint(&mut window, predecessor.map(|cursor| &cursor.0), tip, image)
                    .map(|held| Publication::Stored(CheckpointReceipt::of(held)))
            }))??;
            Ok(published.map_err(JournalError::from))
        }).await?
    }

    /// Ends the copy at `cursor`. Its image is gone when this returns, and the same call again gives the same answer.
    pub async fn retire(
        &self, journal: &mut dyn ArchiveJournal, cursor: &ReplicationCursor,
    ) -> Result<RetiredCopy, JournalError> {
        self.ask(Request::Reconcile { prior: cursor.0.clone() }, |reply| {
            let source = Observed::of(reply.captured);
            let retired = at_once(checkpoint::retire_observed(&source, &mut Attached(journal), &cursor.0))?;
            Ok(retired.map(RetiredCopy::from).map_err(JournalError::from))
        }).await?
    }

    /// Ends the copy if one of its units is erased. Call it for every copy that nobody advances, on the host's schedule.
    pub async fn reconcile(&self, journal: &mut dyn ArchiveJournal) -> Result<Option<RetiredCopy>, JournalError> {
        let held = inspect_journal(journal).map_err(JournalError::Refused)?.held();
        let cursor = match journal_step::upkeep(held) {
            Upkeep::Answered(retired) => return Ok(retired),
            Upkeep::AskSource(cursor) => cursor,
        };
        self.ask(Request::Reconcile { prior: cursor.0 }, |reply| {
            let source = Observed::of(reply.captured);
            let retired = at_once(checkpoint::reconcile_observed(&source, &mut Attached(journal)))?;
            Ok(retired.map(|retired| retired.map(RetiredCopy::from)).map_err(JournalError::from))
        }).await?
    }
}

struct Attached<'a>(&'a mut dyn ArchiveJournal);

impl PublicationJournal for Attached<'_> {
    fn incarnation(&self) -> [u8; 16] { self.0.incarnation() }
    fn root(&self) -> io::Result<&[u8]> { self.0.image() }
    fn generation(&self) -> u64 { self.0.generation() }
    fn check_checkpoint(&self, bytes: usize) -> Result<(), CommitError> { self.0.check(bytes).map_err(JournalError::commit) }
    fn checkpoint(&mut self, image: &[u8]) -> Result<Expectation, CommitError> {
        self.0.replace(image).map(CheckpointReceipt::expectation).map_err(JournalError::commit)
    }
}

/// One observation while its source holds it. It answers one request, and [`Captured::check`] ties it to that one.
///
/// The source keeps its hold for the whole delivery, so no step of a publication needs a further permit.
struct Observed(RefCell<Option<Captured>>);

impl Observed {
    fn of(captured: Captured) -> Self { Self(RefCell::new(Some(captured))) }
}

impl PublicationSource for Observed {
    async fn with_capture<T>(&self, _: Request, publish: impl FnOnce(Captured) -> T) -> Result<T, Refusal> {
        let captured = self.0.borrow_mut().take().ok_or(Refusal::SourceChanged)?;
        Ok(publish(captured))
    }
}

impl JournalSource for Observed {
    fn authorize(&self, _: Destination) -> Result<(), Refusal> { Ok(()) }
    fn prepared(&self, _: &JournalPermit<'_>, _: Option<Digest>, _: Digest) -> Result<(), Refusal> { Ok(()) }
    fn selected(&self, _: &JournalPermit<'_>, _: Destination) -> Result<(), Refusal> { Ok(()) }
    fn excluded(&self, _: &JournalPermit<'_>, _: Digest) -> Result<(), Refusal> { Ok(()) }
    fn release<T, E>(&self, _: &JournalPermit<'_>, send: impl FnOnce() -> Result<T, E>) -> Result<Result<T, E>, Refusal> {
        Ok(send())
    }
}

/// Runs a future over an [`Observed`], which never waits.
fn at_once<T>(work: impl Future<Output = T>) -> Result<T, Refusal> {
    match pin!(work).poll(&mut Context::from_waker(Waker::noop())) {
        Poll::Ready(done) => Ok(done),
        Poll::Pending => Err(Refusal::ProviderUnavailable),
    }
}

#[test]
fn an_observation_that_waits_is_refused_on_the_first_poll() {
    assert!(matches!(at_once(std::future::ready(7)), Ok(7)));
    assert!(matches!(at_once(std::future::pending::<()>()), Err(Refusal::ProviderUnavailable)));
}
