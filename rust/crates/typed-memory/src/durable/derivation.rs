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

pub use rtdb_typed::replication::custody::{Obligation, Phase, RegistrationId};
use rtdb_typed::replication::custody::Inventory;
use sha2::{Digest as _, Sha256};

/// A fact about an opened destination. Journal births come from the keeper.
/// For external objects the trusted host authenticates the permanent object id.
#[derive(Clone, Copy, Debug)]
pub struct Destination {
    id: RegistrationId,
    generation: u64,
    populated: bool,
    head: [u8; 32],
}

impl Destination {
    pub fn attachment(journal: &AttachmentJournal) -> io::Result<Self> {
        if journal.records() != 0 { return Err(invalid()); }
        Ok(Self {
            id: Sha256::new_with_prefix(b"rtdb/attachment/v1").chain_update(journal.incarnation()).finalize().into(),
            generation: journal.generation(), head: Sha256::digest(journal.root()?).into(),
            populated: !journal.root()?.is_empty(),
        })
    }

    pub fn external(birth: [u8; 32], revision: u64, head: [u8; 32]) -> Self {
        Self {
            id: Sha256::new_with_prefix(b"rtdb/external/v1").chain_update(birth).finalize().into(),
            generation: revision, head, populated: revision != 0,
        }
    }

    pub fn id(self) -> RegistrationId { self.id }

    pub fn admits(self, id: RegistrationId, entry: &Obligation) -> bool {
        self.id == id && self.generation >= entry.generation
            && (self.generation > entry.generation || self.head == entry.head)
            && (self.populated || matches!(entry.phase, Phase::Bound))
    }

    pub fn live(self) -> Visit { Visit { destination: self, terminal: None } }

    /// The custodian has verified a terminal checkpoint or signed handoff.
    pub fn retired(self, evidence: [u8; 32]) -> Visit {
        Visit { destination: self, terminal: Some(evidence) }
    }
}

pub struct Visit {
    destination: Destination,
    terminal: Option<[u8; 32]>,
}

pub struct Registry {
    journal: AttachmentJournal,
}

const INDEX: &[u8; 8] = b"RTDBIDX2";
const INDEX_LIMIT: u64 = 8 << 20;
const MAX_ROUTES: usize = 4096;

#[derive(Default, Debug)]
pub struct Progress {
    pub at: u64,
    pub visited: usize,
    pub pending: usize,
    pub failed: Vec<RegistrationId>,
}

fn refused() -> CommitError { CommitError::Refused(invalid()) }

impl Registry {
    pub fn from_journal(journal: AttachmentJournal) -> io::Result<Self> {
        if journal.records() != 0 { return Err(invalid()); }
        let registry = Self { journal };
        let _ = registry.index()?;
        Ok(registry)
    }

    pub fn incarnation(&self) -> [u8; 16] { self.journal.incarnation() }

    pub fn is_empty(&self) -> io::Result<bool> { Ok(self.journal.root()?.is_empty()) }

    fn index(&self) -> io::Result<Option<Inventory>> {
        let root = self.journal.root()?;
        if root.is_empty() { return Ok(None); }
        let body = root.strip_prefix(INDEX).ok_or_else(invalid)?;
        let index: Inventory = codec().with_limit(INDEX_LIMIT).deserialize(body).map_err(|_| invalid())?;
        let mut locators = std::collections::BTreeSet::new();
        if index.entries.len() > MAX_ROUTES || index.entries.values().any(|e|
            e.route.is_empty() || e.route.len() > 16384 || !locators.insert(e.locator)
        ) { return Err(invalid()); }
        Ok(Some(index))
    }

    fn admitted(&self, source: &dyn Source) -> io::Result<(Inventory, u64, Option<super::AnswerGuard>)> {
        let db = source.snapshot()?;
        let (cut, guard) = source.guard_cut()?;
        if cut != db.cut() { return Err(invalid()); }
        let database = cut.basis.database_id();
        let writer = db.local_writer().public;
        let incarnation = source.incarnation().ok_or_else(invalid)?;
        let at = cut.basis.position();
        // A linked erase can change this member's ledger without a local write.
        let mut stamp = Sha256::new_with_prefix(b"rtdb/derivation/coverage/v1");
        stamp.update(at.to_be_bytes());
        for unit in db.transition_closures() { stamp.update(unit); }
        let coverage = stamp.finalize().into();
        let mut index = self.index()?.unwrap_or_else(|| Inventory {
            database, writer, incarnation, coverage, entries: Default::default(), after: None, yield_to_host: false,
        });
        if index.database != database || index.writer != writer || index.incarnation != incarnation {
            return Err(invalid());
        }
        if index.coverage != coverage {
            for entry in index.entries.values_mut() {
                if !matches!(entry.phase, Phase::Retired { .. }) { entry.reconciled_at = None; }
            }
            index.coverage = coverage;
        }
        Ok((index, at, guard))
    }

    fn save(&mut self, index: &Inventory) -> Result<(), CommitError> {
        let mut bytes = INDEX.to_vec();
        codec().with_limit(INDEX_LIMIT).serialize_into(&mut bytes, index).map_err(|_| refused())?;
        if bytes.len() > INDEX_LIMIT as usize { return Err(refused()); }
        self.journal.checkpoint(&bytes)?;
        Ok(())
    }

    /// An empty attachment or a reserved external identity binds before the
    /// first write. Each new publication clears an earlier acknowledgement.
    /// A move requires the original birth and the old locator as a fence.
    pub fn bind(
        &mut self, source: &dyn Source, target: Destination, locator: [u8; 32],
        route: Vec<u8>, moved_from: Option<[u8; 32]>,
    ) -> Result<(), CommitError> {
        let (mut index, _, _guard) = self.admitted(source).map_err(CommitError::Refused)?;
        if route.is_empty() || route.len() > 16384 || index.entries.iter().any(|(id, entry)|
            *id != target.id && entry.locator == locator
        ) { return Err(refused()); }
        match index.entries.get(&target.id) {
            Some(old) if target.admits(target.id, old) && !matches!(old.phase, Phase::Retired { .. })
                && match moved_from {
                    Some(previous) => previous == old.locator && previous != locator,
                    None => old.locator == locator && old.route == route,
                } => {}
            None if index.entries.len() < MAX_ROUTES && moved_from.is_none() && !target.populated => {}
            _ => return Err(refused()),
        }
        index.entries.insert(target.id, Obligation {
            locator, route, generation: target.generation, head: target.head, reconciled_at: None,
            phase: if target.populated { Phase::Published } else { Phase::Bound },
        });
        self.save(&index)
    }

    /// Fence a published head before delivering its result. A publication
    /// does not by itself discharge the source closure obligation.
    pub fn published(&mut self, source: &dyn Source, target: Destination) -> Result<(), CommitError> {
        let (mut index, _, _guard) = self.admitted(source).map_err(CommitError::Refused)?;
        let entry = index.entries.get_mut(&target.id).ok_or_else(refused)?;
        if !target.populated || !target.admits(target.id, entry) || matches!(entry.phase, Phase::Retired { .. }) {
            return Err(refused());
        }
        entry.phase = Phase::Published;
        entry.generation = target.generation;
        entry.head = target.head;
        entry.reconciled_at = None;
        self.save(&index)
    }

    pub fn obligations(
        &self, source: &dyn Source,
    ) -> io::Result<std::collections::BTreeMap<RegistrationId, Obligation>> {
        Ok(self.admitted(source)?.0.entries)
    }

    /// Release is an explicit host action, separate from a successful sweep.
    pub fn release(
        &mut self, source: &dyn Source, id: RegistrationId, receipt: [u8; 32],
    ) -> Result<(), CommitError> {
        let (mut index, _, _guard) = self.admitted(source).map_err(CommitError::Refused)?;
        if !matches!(index.entries.get(&id).map(|e| e.phase), Some(Phase::Retired { receipt: held }) if held == receipt) {
            return Err(refused());
        }
        index.entries.remove(&id);
        self.save(&index)
    }

    /// Rotate after failures as well as successes. A host turn after a
    /// custody visit survives process restart. Explicit sweeps ignore the turn.
    pub fn reconcile(
        &mut self, source: &dyn Source, limit: usize, scheduled: bool,
        mut visit: impl FnMut(RegistrationId, &Obligation) -> Option<Visit>,
    ) -> Result<Progress, CommitError> {
        let (mut index, at, _guard) = self.admitted(source).map_err(CommitError::Refused)?;
        let mut result = Progress { at, ..Default::default() };
        let pending = |index: &Inventory| index.entries.values().filter(|e| e.pending()).count();
        let mut queue: Vec<_> = index.entries.iter().filter_map(|(&id, e)| {
            (e.pending() || (!scheduled && !matches!(e.phase, Phase::Retired { .. }))).then_some(id)
        }).collect();
        if limit == 0 || queue.is_empty() || (scheduled && index.yield_to_host) {
            if limit != 0 && scheduled && index.yield_to_host {
                index.yield_to_host = false;
                self.save(&index)?;
            }
            result.pending = pending(&index);
            return Ok(result);
        }
        if let Some(after) = index.after {
            let start = queue.partition_point(|id| *id <= after);
            queue.rotate_left(start);
        }
        for id in queue.into_iter().take(limit) {
            let entry = index.entries.get_mut(&id).ok_or_else(refused)?;
            let evidence = visit(id, entry).filter(|v| v.destination.admits(id, entry) && v.destination.populated);
            if let Some(Visit { destination, terminal }) = evidence {
                entry.generation = destination.generation;
                entry.head = destination.head;
                entry.phase = match terminal {
                    None => Phase::Published,
                    Some(receipt) => Phase::Retired { receipt },
                };
                entry.reconciled_at = Some(at);
            } else {
                entry.reconciled_at = None;
                result.failed.push(id);
            }
            index.after = Some(id);
            result.visited += 1;
        }
        index.yield_to_host = scheduled;
        result.pending = pending(&index);
        self.save(&index)?;
        Ok(result)
    }
}
