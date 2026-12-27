//! Portable, single-image checkpoint protocol. A journal owns one
//! generation and cannot acknowledge a write until it is durable.
use std::io;

use bincode::Options;
use rtdb_effects::journal::{CommitError, Expectation};
use rtdb_history::archive::{Refusal, SourceTip};
use rtdb_typed::replication::observation::PublicationSource;
use crate::{archive::{codec, MAX_BYTES}, closure, lifecycle::Destination};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod checkpoint_step;
use checkpoint_step::{self as step, Held, Retire};

/// A checkpoint journal has no suffix. Reject a stopped or uncommitted
/// opening. Preflight never publishes. An unknown write stops this opening
/// until the caller reopens the authoritative destination.
pub trait PublicationJournal {
    /// Persistent birth authenticated by the keeper, independent of image and path.
    fn incarnation(&self) -> [u8; 16];
    fn root(&self) -> io::Result<&[u8]>;
    fn generation(&self) -> u64;
    fn check_checkpoint(&self, bytes: usize) -> Result<(), CommitError>;
    fn checkpoint(&mut self, image: &[u8]) -> Result<Expectation, CommitError>;
}

/// Authority for a capture that can select a checkpoint and release an
/// answer. An ordinary observation alone cannot authorize either effect.
/// Keep the capture open across all four callbacks. An ambiguous write
/// leaves the proposal outstanding for independent settlement.
pub trait JournalSource: PublicationSource {
    /// Compare the authenticated journal against the grant even on replay,
    /// before decoding any of its private state.
    fn authorize(&self, destination: Destination) -> Result<(), Refusal>;
    fn prepared(&self, prior: Option<[u8; 32]>, next: [u8; 32]) -> Result<(), Refusal>;
    fn selected(&self, next: Destination) -> Result<(), Refusal>;
    fn excluded(&self, next: [u8; 32]) -> Result<(), Refusal>;
    fn release<T, E>(&self, send: impl FnOnce() -> Result<T, E>) -> Result<Result<T, E>, Refusal>;
}

/// Admission is mandatory for every publisher. The exclusive loan keeps the
/// selected destination fixed across intermediate asynchronous reads.
pub fn guard_journal<'a, S: JournalSource + ?Sized>(
    source: &'a S, journal: &'a mut dyn PublicationJournal,
) -> Result<impl PublicationJournal + 'a, Refusal> {
    let prior = Destination::attachment(journal).map_err(|_| Refusal::AuthorityUnavailable)?;
    source.authorize(prior)?;
    Ok(GuardedJournal { source, journal, prior })
}

struct GuardedJournal<'a, S: ?Sized> {
    source: &'a S,
    journal: &'a mut dyn PublicationJournal,
    prior: Destination,
}

impl<S: JournalSource + ?Sized> PublicationJournal for GuardedJournal<'_, S> {
    fn incarnation(&self) -> [u8; 16] { self.journal.incarnation() }
    fn root(&self) -> std::io::Result<&[u8]> { self.journal.root() }
    fn generation(&self) -> u64 { self.journal.generation() }
    fn check_checkpoint(&self, bytes: usize) -> Result<(), CommitError> { self.journal.check_checkpoint(bytes) }

    fn checkpoint(&mut self, image: &[u8]) -> Result<Expectation, CommitError> {
        use sha2::{Digest as _, Sha256};
        let prior = Destination::attachment(self.journal).map_err(CommitError::Refused)?;
        if prior != self.prior || image.is_empty() { return Err(refused()); }
        let generation = prior.generation().checked_add(1).ok_or_else(refused)?;
        let next = Sha256::digest(image).into();
        self.source.authorize(prior).and_then(|()| self.source.prepared(prior.predecessor(), next))
            .map_err(refusal)?;
        match self.journal.checkpoint(image) {
            Ok(held) => {
                let observed = Destination::attachment(self.journal)
                    .map_err(|error| CommitError::Unknown(held, error))?;
                if held.incarnation != self.journal.incarnation()
                    || !matches!(held.position, rtdb_effects::journal::Position::Checkpoint(_))
                    || observed.id() != prior.id() || observed.generation() != generation
                    || observed.predecessor() != Some(next)
                {
                    return Err(CommitError::Unknown(held, invalid()));
                }
                self.source.selected(observed)
                    .map_err(|why| CommitError::Unknown(held, io::Error::other(why)))?;
                self.prior = observed;
                Ok(held)
            }
            Err(error @ CommitError::Refused(_)) => {
                self.source.excluded(next).map_err(|why| CommitError::Refused(std::io::Error::other(why)))?;
                Err(error)
            }
            Err(unknown @ CommitError::Unknown(..)) => Err(unknown),
        }
    }
}

fn refused() -> CommitError { CommitError::Refused(invalid()) }

const ACTIVE: &[u8; 8] = b"RTDBDRV1";
const RETIRED: &[u8; 8] = b"RTDBEND1";

/// A durable tombstone, not an attestation about external copies or keys.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Retirement {
    pub predecessor: [u8; 32],
    pub observed_at: u64,
    pub generation: u64,
}

pub enum Registration<'a> {
    Empty,
    Active { tip: SourceTip, image: &'a [u8] },
    Retired(Retirement),
}

fn invalid() -> io::Error { io::Error::new(io::ErrorKind::InvalidData, "invalid derivation checkpoint") }

/// Inspection is for trusted recovery only. Before releasing an image,
/// validate its scope and resume the selected source under its guard.
pub fn inspect(journal: &dyn PublicationJournal) -> io::Result<Registration<'_>> {
    let bytes = journal.root()?;
    if bytes.is_empty() { return Ok(Registration::Empty); }
    if let Some(tail) = bytes.strip_prefix(RETIRED) {
        let (predecessor, at) = tail.split_first_chunk::<32>().ok_or_else(invalid)?;
        return Ok(Registration::Retired(Retirement {
            predecessor: *predecessor, observed_at: u64::from_be_bytes(at.try_into().map_err(|_| invalid())?),
            generation: journal.generation(),
        }));
    }
    let (length, rest) = bytes.strip_prefix(ACTIVE).and_then(|b| b.split_first_chunk::<8>()).ok_or_else(invalid)?;
    let size = usize::try_from(u64::from_be_bytes(*length)).map_err(|_| invalid())?;
    let (encoded, image) = rest.split_at_checked(size).ok_or_else(invalid)?;
    let tip = codec().deserialize(encoded).map_err(|_| invalid())?;
    Ok(Registration::Active { tip, image })
}

/// Call within the source's publication guard. A blind overwrite of a
/// different population is refused, including after a lost response.
pub fn checkpoint(
    owner: &(impl JournalSource + ?Sized), journal: &mut dyn PublicationJournal,
    predecessor: Option<&SourceTip>, tip: &SourceTip, image: &[u8],
) -> Result<Expectation, CommitError> {
    let mut admitted = guard_journal(owner, journal).map_err(refusal)?;
    checkpoint_held(&mut admitted, predecessor, tip, image)
}

pub(crate) fn checkpoint_held(
    journal: &mut dyn PublicationJournal, predecessor: Option<&SourceTip>, tip: &SourceTip, image: &[u8],
) -> Result<Expectation, CommitError> {
    let held = inspect(journal).map_err(CommitError::Refused)?;
    if !step::takes_image(extension(&held, predecessor, tip), predecessor.is_some()) { return Err(refused()); }
    let mut bytes = checkpoint_image(tip, image)?;
    let result = journal.checkpoint(&bytes);
    bytes.fill(0);
    result
}

/// Whether `tip` goes on from the active one that `predecessor` names. `None` where nothing is active.
fn extension(held: &Registration<'_>, predecessor: Option<&SourceTip>, tip: &SourceTip) -> Option<bool> {
    let Registration::Active { tip: held, .. } = held else { return None };
    let same_source = tip.writer == held.writer && tip.database == held.database && tip.incarnation == held.incarnation
        && tip.relations == held.relations;
    let covers = held.dependencies.is_subset(&tip.dependencies);
    Some(predecessor == Some(held) && step::extends(same_source, covers, held.position, tip.position))
}

/// The registration of `tip` and its private image, as one checkpoint.
fn checkpoint_image(tip: &SourceTip, image: &[u8]) -> Result<Vec<u8>, CommitError> {
    let registration = codec().serialize(tip).map_err(|_| refused())?;
    let len = step::checkpoint_bytes(registration.len(), image.len(), MAX_BYTES)
        .ok_or_else(|| CommitError::Refused(io::ErrorKind::FileTooLarge.into()))?;
    let mut bytes = Vec::with_capacity(len);
    bytes.extend_from_slice(ACTIVE);
    bytes.extend_from_slice(&(registration.len() as u64).to_be_bytes());
    bytes.extend_from_slice(&registration);
    bytes.extend_from_slice(image);
    Ok(bytes)
}

/// An explicit retirement requires the exact private predecessor. No
/// pre-retirement bytes survive in the selected image on success.
pub(crate) fn retire(
    journal: &mut dyn PublicationJournal, expected: &SourceTip, at: u64,
) -> Result<Retirement, CommitError> {
    let held = inspect(journal).map_err(CommitError::Refused)?;
    match (step::retire_step(custody(&held, expected), at), held) {
        (Retire::Standing, Registration::Retired(evidence)) => return Ok(evidence),
        (Retire::Write, _) => {}
        _ => return Err(refused()),
    }
    let bytes = [RETIRED.as_slice(), &expected.digest, &at.to_be_bytes()].concat();
    journal.checkpoint(&bytes)?;
    Ok(Retirement { predecessor: expected.digest, observed_at: at, generation: journal.generation() })
}

/// `held` as the caller that expects `expected` sees it.
fn custody(held: &Registration<'_>, expected: &SourceTip) -> Held {
    match held {
        Registration::Empty => Held::Vacant,
        Registration::Active { tip, .. } => Held::Active { expected: tip == expected, position: tip.position },
        Registration::Retired(evidence) => Held::Retired { expected: evidence.predecessor == expected.digest },
    }
}

fn refusal(why: Refusal) -> CommitError {
    CommitError::Refused(io::Error::other(why))
}

/// Retire an exact predecessor under the synchronous member loan.
pub fn retire_local(
    owner: &(impl closure::Source + JournalSource + ?Sized), journal: &mut dyn PublicationJournal, expected: &SourceTip,
) -> Result<Retirement, CommitError> {
    let mut admitted = guard_journal(owner, journal).map_err(refusal)?;
    owner.with_closures(expected, |at, _| retire(&mut admitted, expected, at)).map_err(refusal)?
}

/// Retire the same predecessor with a fresh authenticated observation.
pub async fn retire_observed(
    owner: &(impl JournalSource + ?Sized), journal: &mut dyn PublicationJournal, expected: &SourceTip,
) -> Result<Retirement, CommitError> {
    let mut admitted = guard_journal(owner, journal).map_err(refusal)?;
    closure::observed(owner, expected, |at, _| retire(&mut admitted, expected, at)).await.map_err(refusal)?
}

/// Call on the owner's schedule, including for views with no readers.
/// An unavailable or substituted source cannot certify retirement.
pub fn reconcile(
    owner: &(impl closure::Source + JournalSource + ?Sized), journal: &mut dyn PublicationJournal,
) -> Result<Option<Retirement>, CommitError> {
    let mut admitted = guard_journal(owner, journal).map_err(refusal)?;
    let journal = &mut admitted;
    let tip = match inspect(journal).map_err(CommitError::Refused)? {
        Registration::Empty => return Ok(None),
        Registration::Retired(evidence) => return Ok(Some(evidence)),
        Registration::Active { tip, .. } => tip,
    };
    owner.with_closures(&tip, |at, closed| {
        if closed.is_empty() { Ok(None) } else { retire(journal, &tip, at).map(Some) }
    }).map_err(refusal)?
}


/// Reconcile a dormant checkpoint under a fresh asynchronous observation.
pub async fn reconcile_observed(
    owner: &(impl JournalSource + ?Sized), journal: &mut dyn PublicationJournal,
) -> Result<Option<Retirement>, CommitError> {
    let mut admitted = guard_journal(owner, journal).map_err(refusal)?;
    let journal = &mut admitted;
    let tip = match inspect(journal).map_err(CommitError::Refused)? {
        Registration::Empty => return Ok(None),
        Registration::Retired(evidence) => return Ok(Some(evidence)),
        Registration::Active { tip, .. } => tip,
    };
    closure::observed(owner, &tip, |at, closed| {
        if closed.is_empty() { Ok(None) } else { retire(journal, &tip, at).map(Some) }
    }).await.map_err(refusal)?
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_effects::journal::Position;
    use rtdb_history::archive::Relation;
    use sha2::{Digest as _, Sha256};

    #[derive(Default)]
    struct Image {
        bytes: Vec<u8>,
        generation: u64,
        birth: [u8; 16],
    }

    impl PublicationJournal for Image {
        fn incarnation(&self) -> [u8; 16] { self.birth }
        fn root(&self) -> io::Result<&[u8]> { Ok(&self.bytes) }
        fn generation(&self) -> u64 { self.generation }
        fn check_checkpoint(&self, len: usize) -> Result<(), CommitError> {
            if len > MAX_BYTES { return Err(refused()); }
            Ok(())
        }
        fn checkpoint(&mut self, bytes: &[u8]) -> Result<Expectation, CommitError> {
            self.check_checkpoint(bytes.len())?;
            self.generation += 1;
            self.bytes = bytes.to_vec();
            Ok(Expectation {
                installation: [1; 16], incarnation: [2; 16],
                position: Position::Checkpoint(0), digest: Sha256::digest(bytes).into(),
            })
        }
    }

    #[test]
    fn lost_authority_before_and_after_selection_have_different_evidence() {
        use rtdb_typed::replication::observation::{Captured, Request};

        struct Window { admitted: bool, expected: Destination }

        impl PublicationSource for Window {
            async fn with_capture<T>(
                &self, _: Request, _: impl FnOnce(Captured) -> T,
            ) -> Result<T, Refusal> { Err(Refusal::AuthorityUnavailable) }
        }

        impl JournalSource for Window {
            fn authorize(&self, prior: Destination) -> Result<(), Refusal> {
                (prior == self.expected).then_some(()).ok_or(Refusal::GrantRevoked)
            }
            fn prepared(&self, prior: Option<[u8; 32]>, next: [u8; 32]) -> Result<(), Refusal> {
                assert_eq!(prior, None);
                assert_eq!(next, <[u8; 32]>::from(Sha256::digest(b"image")));
                self.admitted.then_some(()).ok_or(Refusal::GrantRevoked)
            }
            fn selected(&self, _: Destination) -> Result<(), Refusal> { Err(Refusal::GrantRevoked) }
            fn excluded(&self, _: [u8; 32]) -> Result<(), Refusal> { Err(Refusal::InvalidHistory) }
            fn release<T, E>(&self, _: impl FnOnce() -> Result<T, E>) -> Result<Result<T, E>, Refusal> {
                Err(Refusal::GrantRevoked)
            }
        }

        let mut journal = Image { birth: [2; 16], ..Image::default() };
        let expected = Destination::attachment(&journal).unwrap();
        let before = Window { admitted: false, expected };
        let mut other_birth = Image { birth: [3; 16], ..Image::default() };
        let mut stale = Image { birth: [2; 16], generation: 1, ..Image::default() };
        for other in [&mut other_birth, &mut stale] {
            assert_eq!(other.root().unwrap(), journal.root().unwrap());
            assert!(matches!(guard_journal(&before, other), Err(Refusal::GrantRevoked)));
        }
        assert!(matches!(guard_journal(&before, &mut journal).unwrap().checkpoint(b"image"), Err(CommitError::Refused(_))));
        assert_eq!(journal.generation(), 0);
        let after = Window { admitted: true, expected };
        let result = guard_journal(&after, &mut journal).unwrap().checkpoint(b"image");
        assert!(matches!(result, Err(CommitError::Unknown(held, _)) if held.digest == <[u8; 32]>::from(Sha256::digest(b"image"))));
        assert_eq!(journal.generation(), 1);
        assert!(matches!(guard_journal(&after, &mut journal), Err(Refusal::GrantRevoked)));

        // The keeper receipt belongs to [2; 16], even when the image offered
        // by the provider claims an unrelated birth. Never mark it selected.
        let different = Window { admitted: true, expected: Destination::attachment(&other_birth).unwrap() };
        let result = guard_journal(&different, &mut other_birth).unwrap().checkpoint(b"image");
        assert!(matches!(result, Err(CommitError::Unknown(held, error))
            if held.incarnation == [2; 16] && error.kind() == io::ErrorKind::InvalidData));
    }

    #[test]
    fn exact_checkpoint_and_terminal_evidence_need_no_database_engine() -> Result<(), CommitError> {
        let mut journal = Image::default();
        let first = SourceTip {
            database: [3; 16], writer: [4; 32], incarnation: Some([5; 16]),
            position: 3, timestamp_us: 4, ancestry: [6; 32], digest: [7; 32],
            dependencies: [[8; 32]].into(),
            relations: vec![Relation { table: "app.orders".into(), place: vec![9] }],
        };
        checkpoint_held(&mut journal, None, &first, b"private")?;
        let mut next = SourceTip { position: 4, timestamp_us: 5, ancestry: [9; 32], digest: [10; 32], ..first.clone() };
        assert!(checkpoint_held(&mut journal, None, &next, b"replacement").is_err());
        next.dependencies.clear();
        assert!(checkpoint_held(&mut journal, Some(&first), &next, b"forgotten").is_err());
        assert_eq!(journal.generation(), 1);
        next.dependencies = first.dependencies.clone();
        checkpoint_held(&mut journal, Some(&first), &next, b"updated")?;
        assert!(retire(&mut journal, &first, 5).is_err());
        let evidence = retire(&mut journal, &next, 5)?;
        assert_eq!(retire(&mut journal, &next, 6)?, evidence);
        assert!(matches!(inspect(&journal), Ok(Registration::Retired(proof)) if proof == evidence));
        assert_eq!(journal.generation(), 3);
        Ok(())
    }
}
