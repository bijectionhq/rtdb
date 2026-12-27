//! Portable, single-image checkpoint protocol. A journal owns one
//! generation and cannot acknowledge a write until it is durable.
use std::io;

use bincode::Options;
use rtdb_effects::journal::{CommitError, Expectation};
use rtdb_history::archive::{Refusal, SourceTip};
use rtdb_typed::replication::observation::PublicationSource;
use crate::{archive::{codec, MAX_BYTES}, closure};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod checkpoint_step;
use checkpoint_step::{self as step, Held, Retire};

/// A checkpoint journal has no suffix. Reject a stopped or uncommitted
/// opening. Preflight never publishes. An unknown write stops this opening
/// until the caller reopens the authoritative destination.
pub trait PublicationJournal {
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
    fn prepared(&self, prior: Option<[u8; 32]>, next: [u8; 32]) -> Result<(), Refusal>;
    fn selected(&self, next: [u8; 32]) -> Result<(), Refusal>;
    fn excluded(&self, next: [u8; 32]) -> Result<(), Refusal>;
    fn release<T, E>(&self, send: impl FnOnce() -> Result<T, E>) -> Result<Result<T, E>, Refusal>;

    fn guard_journal<'a>(&'a self, journal: &'a mut dyn PublicationJournal)
        -> impl PublicationJournal + 'a where Self: Sized {
        GuardedJournal { source: self, journal }
    }
}

struct GuardedJournal<'a, S> {
    source: &'a S,
    journal: &'a mut dyn PublicationJournal,
}

impl<S: JournalSource> PublicationJournal for GuardedJournal<'_, S> {
    fn root(&self) -> std::io::Result<&[u8]> { self.journal.root() }
    fn generation(&self) -> u64 { self.journal.generation() }
    fn check_checkpoint(&self, bytes: usize) -> Result<(), CommitError> { self.journal.check_checkpoint(bytes) }

    fn checkpoint(&mut self, image: &[u8]) -> Result<Expectation, CommitError> {
        use sha2::{Digest as _, Sha256};
        let root = self.journal.root().map_err(CommitError::Refused)?;
        let prior = (!root.is_empty()).then(|| Sha256::digest(root).into());
        let next = Sha256::digest(image).into();
        self.source.prepared(prior, next).map_err(|why| CommitError::Refused(std::io::Error::other(why)))?;
        match self.journal.checkpoint(image) {
            Ok(held) => {
                self.source.selected(next)
                    .map_err(|why| CommitError::Unknown(held, std::io::Error::other(why)))?;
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
pub fn retire(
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

/// Call on the owner's schedule, including for views with no readers.
/// An unavailable or substituted source cannot certify retirement.
pub fn reconcile(
    owner: &(impl closure::Source + ?Sized), journal: &mut dyn PublicationJournal,
) -> Result<Option<Retirement>, CommitError> {
    let tip = match inspect(journal).map_err(CommitError::Refused)? {
        Registration::Empty => return Ok(None),
        Registration::Retired(evidence) => return Ok(Some(evidence)),
        Registration::Active { tip, .. } => tip,
    };
    owner.with_closures(&tip, |at, closed| {
        if closed.is_empty() { Ok(None) } else { retire(journal, &tip, at).map(Some) }
    }).map_err(|reason| CommitError::Refused(io::Error::other(reason)))?
}


/// Reconcile a dormant checkpoint under a fresh asynchronous observation.
pub async fn reconcile_observed(
    owner: &(impl PublicationSource + ?Sized), journal: &mut dyn PublicationJournal,
) -> Result<Option<Retirement>, CommitError> {
    let tip = match inspect(journal).map_err(CommitError::Refused)? {
        Registration::Empty => return Ok(None),
        Registration::Retired(evidence) => return Ok(Some(evidence)),
        Registration::Active { tip, .. } => tip,
    };
    closure::observed(owner, &tip, |at, closed| {
        if closed.is_empty() { Ok(None) } else { retire(journal, &tip, at).map(Some) }
    }).await.map_err(|reason| CommitError::Refused(io::Error::other(reason)))?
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
    }

    impl PublicationJournal for Image {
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

        struct Window { admitted: bool }

        impl PublicationSource for Window {
            async fn with_capture<T>(
                &self, _: Request, _: impl FnOnce(Captured) -> T,
            ) -> Result<T, Refusal> { Err(Refusal::AuthorityUnavailable) }
        }

        impl JournalSource for Window {
            fn prepared(&self, prior: Option<[u8; 32]>, next: [u8; 32]) -> Result<(), Refusal> {
                assert_eq!(prior, None);
                assert_eq!(next, <[u8; 32]>::from(Sha256::digest(b"image")));
                self.admitted.then_some(()).ok_or(Refusal::GrantRevoked)
            }
            fn selected(&self, _: [u8; 32]) -> Result<(), Refusal> { Err(Refusal::GrantRevoked) }
            fn excluded(&self, _: [u8; 32]) -> Result<(), Refusal> { Err(Refusal::InvalidHistory) }
            fn release<T, E>(&self, _: impl FnOnce() -> Result<T, E>) -> Result<Result<T, E>, Refusal> {
                Err(Refusal::GrantRevoked)
            }
        }

        let mut journal = Image::default();
        let before = Window { admitted: false };
        assert!(matches!(before.guard_journal(&mut journal).checkpoint(b"image"), Err(CommitError::Refused(_))));
        assert_eq!(journal.generation(), 0);
        let after = Window { admitted: true };
        let result = after.guard_journal(&mut journal).checkpoint(b"image");
        assert!(matches!(result, Err(CommitError::Unknown(held, _)) if held.digest == <[u8; 32]>::from(Sha256::digest(b"image"))));
        assert_eq!(journal.generation(), 1);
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
        checkpoint(&mut journal, None, &first, b"private")?;
        let mut next = SourceTip { position: 4, timestamp_us: 5, ancestry: [9; 32], digest: [10; 32], ..first.clone() };
        assert!(checkpoint(&mut journal, None, &next, b"replacement").is_err());
        next.dependencies.clear();
        assert!(checkpoint(&mut journal, Some(&first), &next, b"forgotten").is_err());
        assert_eq!(journal.generation(), 1);
        next.dependencies = first.dependencies.clone();
        checkpoint(&mut journal, Some(&first), &next, b"updated")?;
        assert!(retire(&mut journal, &first, 5).is_err());
        let evidence = retire(&mut journal, &next, 5)?;
        assert_eq!(retire(&mut journal, &next, 6)?, evidence);
        assert!(matches!(inspect(&journal), Ok(Registration::Retired(proof)) if proof == evidence));
        assert_eq!(journal.generation(), 3);
        Ok(())
    }
}
