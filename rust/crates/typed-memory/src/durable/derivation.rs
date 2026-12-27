//! An attached derivation binds its exact source dependencies and its
//! private application image in one checkpoint. A host may visit dormant
//! registrations without decoding any application's state.
use std::io;

use bincode::Options;
use super::{
    CommitError, Expectation, archive::{codec, MAX_BYTES}, decisions::AttachmentJournal,
    transitions::{Source, SourceTip, with_closures},
};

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
pub fn inspect(journal: &AttachmentJournal) -> io::Result<Registration<'_>> {
    if journal.records() != 0 { return Err(invalid()); }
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
    journal: &mut AttachmentJournal, predecessor: Option<&SourceTip>, tip: &SourceTip, image: &[u8],
) -> Result<Expectation, CommitError> {
    let accepted = match (inspect(journal).map_err(CommitError::Refused)?, predecessor) {
        (Registration::Empty | Registration::Retired(_), None) => true,
        (Registration::Active { tip: held, .. }, Some(expected)) => &held == expected
            && tip.writer == held.writer && tip.database == held.database && tip.incarnation == held.incarnation
            && held.dependencies.is_subset(&tip.dependencies)
            && tip.relations == held.relations && tip.position > held.position,
        _ => false,
    };
    if !accepted { return Err(CommitError::Refused(invalid())); }
    let registration = codec().serialize(tip).map_err(|_| CommitError::Refused(invalid()))?;
    let len = 16usize.checked_add(registration.len()).and_then(|n| n.checked_add(image.len()))
        .filter(|n| *n <= MAX_BYTES).ok_or_else(|| CommitError::Refused(io::ErrorKind::FileTooLarge.into()))?;
    let mut bytes = Vec::with_capacity(len);
    bytes.extend_from_slice(ACTIVE);
    bytes.extend_from_slice(&(registration.len() as u64).to_be_bytes());
    bytes.extend_from_slice(&registration);
    bytes.extend_from_slice(image);
    let result = journal.checkpoint(&bytes);
    bytes.fill(0);
    result
}

/// An explicit retirement requires the exact private predecessor. No
/// pre-retirement bytes survive in the selected image on success.
pub fn retire(
    journal: &mut AttachmentJournal, expected: &SourceTip, at: u64,
) -> Result<Retirement, CommitError> {
    match inspect(journal).map_err(CommitError::Refused)? {
        Registration::Retired(evidence) if evidence.predecessor == expected.digest => return Ok(evidence),
        Registration::Active { tip, .. } if tip == *expected && at >= tip.position => {}
        _ => return Err(CommitError::Refused(invalid())),
    }
    let bytes = [RETIRED.as_slice(), &expected.digest, &at.to_be_bytes()].concat();
    journal.checkpoint(&bytes)?;
    Ok(Retirement { predecessor: expected.digest, observed_at: at, generation: journal.generation() })
}

/// Call on the owner's schedule, including for views with no readers.
/// An unavailable or substituted source cannot certify retirement.
pub fn reconcile(
    owner: &dyn Source, journal: &mut AttachmentJournal,
) -> Result<Option<Retirement>, CommitError> {
    let tip = match inspect(journal).map_err(CommitError::Refused)? {
        Registration::Empty => return Ok(None),
        Registration::Retired(evidence) => return Ok(Some(evidence)),
        Registration::Active { tip, .. } => tip,
    };
    with_closures(owner, &tip, |at, closed| {
        if closed.is_empty() { Ok(None) } else { retire(journal, &tip, at).map(Some) }
    }).map_err(|reason| CommitError::Refused(io::Error::other(reason)))?
}
