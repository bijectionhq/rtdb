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
    journal: &mut dyn PublicationJournal, predecessor: Option<&SourceTip>, tip: &SourceTip, image: &[u8],
) -> Result<Expectation, CommitError> {
    let accepted = match (inspect(journal.journal()).map_err(CommitError::Refused)?, predecessor) {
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
    journal: &mut dyn PublicationJournal, expected: &SourceTip, at: u64,
) -> Result<Retirement, CommitError> {
    match inspect(journal.journal()).map_err(CommitError::Refused)? {
        Registration::Retired(evidence) if evidence.predecessor == expected.digest => return Ok(evidence),
        Registration::Active { tip, .. } if tip == *expected && at >= tip.position => {}
        _ => return Err(CommitError::Refused(invalid())),
    }
    let bytes = [RETIRED.as_slice(), &expected.digest, &at.to_be_bytes()].concat();
    journal.checkpoint(&bytes)?;
    Ok(Retirement { predecessor: expected.digest, observed_at: at, generation: journal.journal().generation() })
}

/// Call on the owner's schedule, including for views with no readers.
/// An unavailable or substituted source cannot certify retirement.
pub fn reconcile(
    owner: &dyn Source, journal: &mut dyn PublicationJournal,
) -> Result<Option<Retirement>, CommitError> {
    let tip = match inspect(journal.journal()).map_err(CommitError::Refused)? {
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
        self.id == id && entry.accepts(self.generation, self.head, self.populated)
    }

    pub fn live(self) -> Visit { Visit { destination: self, result: Outcome::Live } }

    pub fn pending(self, progress: Vec<u8>) -> Visit {
        Visit { destination: self, result: Outcome::Deferred(progress) }
    }

    /// The custodian authenticated a terminal checkpoint or signed handoff.
    pub fn retired(self, evidence: [u8; 32]) -> Visit {
        Visit { destination: self, result: Outcome::Retired(evidence) }
    }
}

enum Outcome {
    Live,
    Deferred(Vec<u8>),
    Retired([u8; 32]),
    Derivation(AttachmentJournal),
}

pub struct Visit {
    destination: Destination,
    result: Outcome,
}

impl Visit {
    /// Let the registry fence an automatic retirement before writing it.
    pub fn derivation(journal: AttachmentJournal) -> io::Result<Self> {
        Ok(Self { destination: Destination::attachment(&journal)?, result: Outcome::Derivation(journal) })
    }
}

/// A tracked checkpoint cannot be issued without first reserving the
/// exact bytes. Standalone journals have no installation inventory.
pub trait PublicationJournal {
    fn journal(&self) -> &AttachmentJournal;
    fn checkpoint(&mut self, image: &[u8]) -> Result<Expectation, CommitError>;
}

impl PublicationJournal for AttachmentJournal {
    fn journal(&self) -> &AttachmentJournal { self }
    fn checkpoint(&mut self, image: &[u8]) -> Result<Expectation, CommitError> {
        AttachmentJournal::checkpoint(self, image)
    }
}

/// The inventory was admitted before entering the source release callback.
/// Only the destination and inventory are touched while publishing. The
/// caller must hold the matching source authority through conditional send.
pub struct Publisher<'a> {
    registry: &'a mut Registry,
}

pub struct Tracked<'a> {
    publisher: Publisher<'a>,
    journal: &'a mut AttachmentJournal,
}

impl PublicationJournal for Tracked<'_> {
    fn journal(&self) -> &AttachmentJournal { self.journal }
    fn checkpoint(&mut self, image: &[u8]) -> Result<Expectation, CommitError> {
        if image.is_empty() { return Err(refused()); }
        self.journal.check_append(0, image.len())?;
        let prior = Destination::attachment(self.journal).map_err(CommitError::Refused)?;
        self.publisher.prepare(prior, Sha256::digest(image).into())?;
        let expectation = self.journal.checkpoint(image)?;
        let observed = Destination::attachment(self.journal)
            .map_err(|error| CommitError::Unknown(expectation, error))?;
        self.publisher.resolve(observed)
            .map_err(|error| CommitError::Unknown(expectation, io::Error::other(error)))?;
        Ok(expectation)
    }
}

pub struct Registry {
    journal: AttachmentJournal,
}

const INDEX: &[u8; 8] = b"RTDBIDX3";
const INDEX_LIMIT: u64 = 8 << 20;
const MAX_ROUTES: usize = 4096;

#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Serialize)]
pub enum Rejection { Unavailable, WrongBirth, UnexpectedHead, InvalidProgress, RetirementFailed }

#[derive(Default, Debug)]
pub struct Progress {
    pub at: u64,
    pub visited: usize,
    pub pending: usize,
    pub failed: Vec<RegistrationId>,
    pub rejections: std::collections::BTreeMap<RegistrationId, Rejection>,
    pub deferred: usize,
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

    pub fn is_empty(&self) -> io::Result<bool> { Ok(self.index()?.is_none_or(|i| i.entries.is_empty())) }

    fn index(&self) -> io::Result<Option<Inventory>> {
        let root = self.journal.root()?;
        if root.is_empty() { return Ok(None); }
        let body = root.strip_prefix(INDEX).ok_or_else(invalid)?;
        let index: Inventory = codec().with_limit(INDEX_LIMIT).deserialize(body).map_err(|_| invalid())?;
        let mut locators = std::collections::BTreeSet::new();
        if index.entries.len() > MAX_ROUTES || index.entries.values().any(|e|
            e.progress.len() > 1024 || e.route.is_empty() || e.route.len() > 16384 || !locators.insert(e.locator)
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
            database, writer, incarnation, coverage, entries: Default::default(), after: None,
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

    /// Reserve, inspect or explicitly relocate the same birth. A matching
    /// open does not write or clear an earlier acknowledgement.
    pub fn bind(
        &mut self, source: &dyn Source, target: Destination, locator: [u8; 32],
        route: Vec<u8>, moved_from: Option<[u8; 32]>,
    ) -> Result<(), CommitError> {
        let (mut index, _, _guard) = self.admitted(source).map_err(CommitError::Refused)?;
        if route.is_empty() || route.len() > 16384 || index.entries.iter().any(|(id, entry)|
            *id != target.id && entry.locator == locator
        ) { return Err(refused()); }
        let count = index.entries.len();
        match index.entries.get_mut(&target.id) {
            Some(old) if target.admits(target.id, old) => {
                if let Some(previous) = moved_from {
                    if previous != old.locator || previous == locator ||
                        matches!(old.phase, Phase::Retired { .. } | Phase::Prepared { .. }) { return Err(refused()); }
                    old.route = route;
                    old.locator = locator;
                    old.reconciled_at = None;
                } else if old.locator != locator || old.route != route {
                    return Err(refused());
                } else if matches!(old.phase, Phase::Prepared { .. }) {
                    settle(old, target);
                    return self.save(&index);
                } else if matches!(old.phase, Phase::Retired { .. }) {
                    return Err(refused());
                } else { return Ok(()); }
            }
            None if count < MAX_ROUTES && moved_from.is_none() && !target.populated => {
                index.entries.insert(target.id, Obligation {
                    locator, route, generation: target.generation, head: target.head,
                    reconciled_at: None, phase: Phase::Bound, progress: Vec::new(),
                });
            }
            _ => return Err(refused()),
        }
        // Reserve room for every admitted route to transition to Prepared,
        // record a full cursor and a receipt, and advance the queue.
        let used = codec().serialized_size(&index).map_err(|_| refused())?;
        let slack: u64 = index.entries.values().map(|e|
            128 + (1024 - e.progress.len()) as u64
        ).sum();
        if used.saturating_add(slack + 64) > INDEX_LIMIT { return Err(refused()); }
        self.save(&index)
    }

    pub fn publisher<'a>(&'a mut self, source: &'a dyn Source) -> Result<Publisher<'a>, CommitError> {
        self.admitted(source).map_err(CommitError::Refused)?;
        Ok(Publisher { registry: self })
    }

    pub fn track<'a>(&'a mut self, source: &'a dyn Source, journal: &'a mut AttachmentJournal)
        -> Result<Tracked<'a>, CommitError> {
        let mut publisher = self.publisher(source)?;
        publisher.resolve(Destination::attachment(journal).map_err(CommitError::Refused)?)?;
        Ok(Tracked { publisher, journal })
    }

    /// The custodian must authenticate the original empty destination under
    /// exclusive custody. A missing object or path is never a cancellation.
    pub fn cancel_unused(&mut self, source: &dyn Source, target: Destination) -> Result<(), CommitError> {
        let (mut index, _, _guard) = self.admitted(source).map_err(CommitError::Refused)?;
        let entry = index.entries.get(&target.id).ok_or_else(refused)?;
        if entry.phase != Phase::Bound || target.populated || !target.admits(target.id, entry) { return Err(refused()); }
        index.entries.remove(&target.id);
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

    pub fn next_pending(&self, source: &dyn Source) -> io::Result<Option<(RegistrationId, Obligation)>> {
        let (index, _, _guard) = self.admitted(source)?;
        Ok(queue(&index, true).first().and_then(|id| index.entries.get(id).map(|entry| (*id, entry.clone()))))
    }

    /// The caller sets both budget and eligibility. Rotation and progress
    /// survive reopen, including after a rejected destination.
    pub fn reconcile(
        &mut self, source: &dyn Source, limit: usize, pending_only: bool,
        visit: impl FnMut(RegistrationId, &Obligation) -> Option<Visit>,
    ) -> Result<Progress, CommitError> {
        let db = source.snapshot().map_err(CommitError::Refused)?;
        let (cut, _guard) = source.guard_cut().map_err(CommitError::Refused)?;
        if cut != db.cut() { return Err(refused()); }
        let incarnation = source.incarnation().ok_or_else(refused)?;
        super::transitions::with_installation(&db, incarnation, |member|
            self.reconcile_held(member, limit, pending_only, visit))
    }

    fn reconcile_held(
        &mut self, source: &dyn Source, limit: usize, pending_only: bool,
        mut visit: impl FnMut(RegistrationId, &Obligation) -> Option<Visit>,
    ) -> Result<Progress, CommitError> {
        let (mut index, at, _guard) = self.admitted(source).map_err(CommitError::Refused)?;
        let mut result = Progress { at, ..Default::default() };
        for id in queue(&index, pending_only).into_iter().take(limit) {
            let entry = index.entries.get(&id).ok_or_else(refused)?;
            let evidence = visit(id, entry);
            let accepted = match evidence {
                None => Err(Rejection::Unavailable),
                Some(v) if v.destination.id != id => Err(Rejection::WrongBirth),
                Some(v) if !v.destination.admits(id, entry) => Err(Rejection::UnexpectedHead),
                Some(Visit { result: Outcome::Derivation(mut journal), .. }) => {
                    // Preserve earlier visits before a nested checkpoint. An
                    // uncertain write leaves its preparation in the inventory.
                    if result.visited != 0 { self.save(&index)?; }
                    let action = self.track(source, &mut journal).and_then(|mut tracked| reconcile(source, &mut tracked));
                    index = self.admitted(source).map_err(CommitError::Refused)?.0;
                    match action {
                        Ok(retired) => {
                            let target = Destination::attachment(&journal).map_err(CommitError::Refused)?;
                            Ok(if retired.is_some() {
                                let receipt = Sha256::new_with_prefix(b"rtdb/derivation/terminal/v1")
                                    .chain_update(id).chain_update(target.generation.to_be_bytes())
                                    .chain_update(target.head).finalize().into();
                                target.retired(receipt)
                            } else { target.live() })
                        }
                        Err(_) => Err(Rejection::RetirementFailed),
                    }
                }
                Some(v) => Ok(v),
            };
            let entry = index.entries.get_mut(&id).ok_or_else(refused)?;
            let outcome = accepted.and_then(|v| {
                let target = v.destination;
                if !target.admits(id, entry) { return Err(Rejection::UnexpectedHead); }
                match v.result {
                    Outcome::Deferred(progress) if target.populated && !progress.is_empty() && progress.len() <= 1024 => {
                        settle(entry, target);
                        entry.progress = progress;
                        result.deferred += 1;
                    }
                    Outcome::Live => {
                        settle(entry, target);
                        if target.populated { entry.reconciled_at = Some(at); }
                    }
                    Outcome::Retired(receipt) if target.populated => {
                        settle(entry, target);
                        entry.phase = Phase::Retired { receipt };
                        entry.reconciled_at = Some(at);
                    }
                    _ => return Err(Rejection::InvalidProgress),
                }
                Ok(())
            });
            if let Err(reason) = outcome {
                entry.reconciled_at = None;
                result.failed.push(id);
                result.rejections.insert(id, reason);
            }
            index.after = Some(id);
            result.visited += 1;
        }
        result.pending = index.entries.values().filter(|e| e.pending()).count();
        if result.visited > 0 { self.save(&index)?; }
        Ok(result)
    }
}

impl Publisher<'_> {
    /// Bind one conditional write to the source, birth, predecessor and
    /// successor. Retrying the identical preparation is idempotent.
    pub fn prepare(
        &mut self, prior: Destination, successor: [u8; 32],
    ) -> Result<[u8; 32], CommitError> {
        let mut index = self.registry.index().map_err(CommitError::Refused)?.ok_or_else(refused)?;
        let entry = index.entries.get_mut(&prior.id).ok_or_else(refused)?;
        if !prior.admits(prior.id, entry) || entry.generation != prior.generation ||
            prior.generation == u64::MAX || matches!(entry.phase, Phase::Retired { .. }) {
            return Err(refused());
        }
        let operation = Sha256::new_with_prefix(b"rtdb/derivation/publication/v1")
            .chain_update(index.database).chain_update(index.incarnation).chain_update(prior.id)
            .chain_update(prior.generation.to_be_bytes()).chain_update(prior.head)
            .chain_update(successor).finalize().into();
        let phase = Phase::Prepared { operation, successor, was_empty: !prior.populated };
        if matches!(entry.phase, Phase::Prepared { .. }) {
            return if entry.phase == phase { Ok(operation) } else { Err(refused()) };
        }
        entry.phase = phase;
        entry.reconciled_at = None;
        entry.progress.clear();
        self.registry.save(&index)?;
        Ok(operation)
    }

    /// The trusted holder excludes further sends of this attempt and opens
    /// the authoritative destination. Absence of a file is never an answer.
    pub fn resolve(&mut self, target: Destination) -> Result<(), CommitError> {
        let mut index = self.registry.index().map_err(CommitError::Refused)?.ok_or_else(refused)?;
        let entry = index.entries.get_mut(&target.id).ok_or_else(refused)?;
        if !target.admits(target.id, entry) || matches!(entry.phase, Phase::Retired { .. }) { return Err(refused()); }
        if !matches!(entry.phase, Phase::Prepared { .. }) { return Ok(()); }
        settle(entry, target);
        self.registry.save(&index)
    }
}

fn queue(index: &Inventory, pending_only: bool) -> Vec<RegistrationId> {
    let mut ids: Vec<_> = index.entries.iter().filter_map(|(&id, e)| {
        (e.pending() || (!pending_only && matches!(e.phase, Phase::Published))).then_some(id)
    }).collect();
    if let Some(after) = index.after {
        let start = ids.partition_point(|id| *id <= after);
        ids.rotate_left(start);
    }
    ids
}

fn settle(entry: &mut Obligation, target: Destination) {
    entry.generation = target.generation;
    entry.head = target.head;
    entry.phase = if target.populated { Phase::Published } else { Phase::Bound };
    entry.progress.clear();
    entry.reconciled_at = None;
}

#[cfg(all(test, feature = "test-support"))]
#[test]
fn lost_checkpoint_reply_resolves_from_the_reopened_destination() -> io::Result<()> {
    use rtdb_embedded::Directory;
    use super::{LocalDatabase, Position};
    let root = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
    std::fs::create_dir(&root)?;
    let inventory = || Directory::new(root.join("inventory"));
    let destination = || Directory::new(root.join("output"));
    let db = LocalDatabase::create(Directory::new(root.join("owner")), [1; 16], [2; 32])?;
    let mut registry = Registry::from_journal(AttachmentJournal::create(inventory(), [3; 16], [4; 32], &[])?)?;
    let mut journal = AttachmentJournal::create(destination(), [5; 16], [6; 32], &[])?;
    let before = Destination::attachment(&journal)?;
    registry.bind(&db, before, [7; 32], vec![8], None).unwrap();
    journal.lose_reply_at(Position::Checkpoint(journal.through()));
    let result = registry.track(&db, &mut journal).unwrap().checkpoint(b"selected");
    assert!(matches!(result, Err(CommitError::Unknown(..))));
    drop((registry, journal));
    let mut registry = Registry::from_journal(AttachmentJournal::open(inventory(), [3; 16], [4; 32])?)?;
    assert!(matches!(registry.obligations(&db)?[&before.id()].phase, Phase::Prepared { .. }));
    assert!(registry.cancel_unused(&db, before).is_err());
    let mut journal = AttachmentJournal::open(destination(), [5; 16], [6; 32])?;
    assert_eq!(registry.track(&db, &mut journal).unwrap().journal().root()?, b"selected");
    let entry = &registry.obligations(&db)?[&before.id()];
    assert_eq!(entry.phase, Phase::Published);
    assert_eq!(entry.generation, before.generation + 1);
    assert!(entry.pending());
    drop((journal, registry, db));
    std::fs::remove_dir_all(root)
}
