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

/// A durable set of obligations for one source. Routes are opaque to RTDB.
/// Register before the first publication. A crash can leave an outstanding
/// obligation, never an unregistered copy. Neither opening nor enumerating
/// a registry asserts that any copy was retired.
pub struct Registry {
    journal: AttachmentJournal,
}

pub type RegistrationId = [u8; 32];

type Identity = ([u8; 16], [u8; 32], [u8; 16]);
type Routes = std::collections::BTreeMap<RegistrationId, (Vec<u8>, Option<u64>)>;
type Index = (Identity, Routes, [u8; 32]);

#[derive(Clone)]
pub struct Obligation {
    pub route: Vec<u8>,
    /// None means publication or reconciliation may be incomplete.
    /// A successful visit describes this cut only, never a future erase.
    pub reconciled_at: Option<u64>,
}

const INDEX: &[u8; 8] = b"RTDBIDX1";
const INDEX_LIMIT: u64 = 8 << 20;

impl Registry {
    pub fn from_journal(journal: AttachmentJournal) -> io::Result<Self> {
        if journal.records() != 0 { return Err(invalid()); }
        let registry = Self { journal };
        let _ = registry.index()?;
        Ok(registry)
    }

    fn index(&self) -> io::Result<Option<Index>> {
        let root = self.journal.root()?;
        if root.is_empty() { return Ok(None); }
        let body = root.strip_prefix(INDEX).ok_or_else(invalid)?;
        codec().with_limit(INDEX_LIMIT).deserialize(body).map(Some).map_err(|_| invalid())
    }

    fn admitted(&self, source: &dyn Source) -> io::Result<(Index, u64, Option<super::AnswerGuard>)> {
        let db = source.snapshot()?;
        let (cut, guard) = source.guard_cut()?;
        let database = cut.basis.database_id();
        let writer = db.local_writer().public;
        let incarnation = source.incarnation().ok_or_else(invalid)?;
        if cut != db.cut() { return Err(invalid()); }
        let identity = (database, writer, incarnation);
        // A linked erase can change this member's ledger without changing
        // its position. An earlier visit must not settle that new obligation.
        use sha2::{Digest as _, Sha256};
        let mut stamp = Sha256::new_with_prefix(b"rtdb/derivation/coverage/v1");
        stamp.update(cut.basis.position().to_be_bytes());
        for unit in db.transition_closures() { stamp.update(unit); }
        let stamp = stamp.finalize().into();
        let mut index = self.index()?.unwrap_or_else(|| (identity, Routes::new(), stamp));
        if index.0 != identity { return Err(invalid()); }
        if index.2 != stamp {
            for (_, checked) in index.1.values_mut() { *checked = None; }
            index.2 = stamp;
        }
        Ok((index, cut.basis.position(), guard))
    }

    fn save(&mut self, index: &Index) -> Result<(), CommitError> {
        let mut bytes = INDEX.to_vec();
        codec().with_limit(INDEX_LIMIT).serialize_into(&mut bytes, index)
            .map_err(|_| CommitError::Refused(invalid()))?;
        self.journal.checkpoint(&bytes)?;
        Ok(())
    }

    pub fn register(
        &mut self, source: &dyn Source, id: RegistrationId, route: Vec<u8>,
    ) -> Result<(), CommitError> {
        let (mut index, _, _guard) = self.admitted(source).map_err(CommitError::Refused)?;
        if route.is_empty() || route.len() > 16384 { return Err(CommitError::Refused(invalid())); }
        if let Some(known) = index.1.get(&id) {
            if known.0 != route { return Err(CommitError::Refused(invalid())); }
            if known.1.is_none() { return Ok(()); }
        } else if index.1.len() >= 4096 {
            return Err(CommitError::Refused(invalid()));
        }
        index.1.insert(id, (route, None));
        self.save(&index)
    }

    pub fn obligations(
        &self, source: &dyn Source,
    ) -> io::Result<std::collections::BTreeMap<RegistrationId, Obligation>> {
        let (index, _, _guard) = self.admitted(source)?;
        Ok(index.1.into_iter().map(|(id, (route, reconciled_at))| {
            (id, Obligation { route, reconciled_at })
        }).collect())
    }

    /// The host owns the meaning of each route and what constitutes a
    /// successful custody action. Visit every route even after a failure.
    /// After an uncertain publication, replay the idempotent visits.
    pub fn reconcile_all<E>(
        &mut self, source: &dyn Source, mut visit: impl FnMut(RegistrationId, &[u8]) -> Result<(), E>,
    ) -> Result<(u64, std::collections::BTreeMap<RegistrationId, E>), CommitError> {
        self.reconcile_matching(source, |id, route| Some(visit(id, route)))
    }

    /// A separately provisioned custodian may be responsible for some
    /// entries. Skipping one neither clears its debt nor revokes its receipt.
    pub fn reconcile_matching<E>(
        &mut self, source: &dyn Source,
        mut visit: impl FnMut(RegistrationId, &[u8]) -> Option<Result<(), E>>,
    ) -> Result<(u64, std::collections::BTreeMap<RegistrationId, E>), CommitError> {
        let (mut index, at, _guard) = self.admitted(source).map_err(CommitError::Refused)?;
        let mut pending = std::collections::BTreeMap::new();
        let mut changed = false;
        for (&id, entry) in &mut index.1 {
            let Some(result) = visit(id, &entry.0) else { continue };
            let old = entry.1;
            entry.1 = match result {
                Ok(()) => Some(at),
                Err(error) => { pending.insert(id, error); None }
            };
            changed |= old != entry.1;
        }
        if changed { self.save(&index)?; }
        Ok((at, pending))
    }
}

impl Registry {
    /// A host with custody of only one route can settle only that route.
    pub fn reconcile_one(
        &mut self, source: &dyn Source, id: RegistrationId, visit: impl FnOnce(&[u8]) -> io::Result<()>,
    ) -> Result<(), CommitError> {
        let (mut index, at, _guard) = self.admitted(source).map_err(CommitError::Refused)?;
        let entry = index.1.get_mut(&id).ok_or_else(|| CommitError::Refused(invalid()))?;
        let result = visit(&entry.0);
        entry.1 = result.is_ok().then_some(at);
        self.save(&index)?;
        result.map_err(CommitError::Refused)
    }
}
