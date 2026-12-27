//! An attached derivation binds its exact source dependencies and its
//! private application image in one checkpoint. A host may visit dormant
//! registrations without decoding any application's state.
use std::io;

use bincode::Options;
use rtdb_derivation::checkpoint::{PublicationJournal, reconcile};
use super::{CommitError, Expectation, decisions::AttachmentJournal, transitions::Source};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod derivation_w34_step;

use derivation_w34_step::{self as step, Answer, Arrival, Rebind, Resolve, Stage};

fn invalid() -> io::Error { io::Error::new(io::ErrorKind::InvalidData, "invalid derivation registry") }

fn codec() -> impl Options {
    bincode::DefaultOptions::new().with_fixint_encoding().reject_trailing_bytes()
}

pub use rtdb_typed::replication::custody::{Obligation, Phase, RegistrationId, Rejection};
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

    /// The caller stopped all sends and observed this exact predecessor.
    pub fn abandoned(self, operation: [u8; 32]) -> Visit {
        Visit { destination: self, result: Outcome::Abandoned(operation) }
    }

    /// The custodian removed and durably confirmed the absence of all staged objects.
    pub fn cleaned(self, operation: [u8; 32]) -> Visit {
        Visit { destination: self, result: Outcome::Cleaned(operation) }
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
    Abandoned([u8; 32]),
    Cleaned([u8; 32]),
    Live,
    Deferred(Vec<u8>),
    Retired([u8; 32]),
    Derivation(AttachmentJournal),
}

impl Outcome {
    fn answer(&self) -> Answer {
        match self {
            Self::Live => Answer::Live,
            Self::Deferred(progress) => Answer::Deferred { length: progress.len() },
            Self::Retired(_) => Answer::Retired,
            Self::Derivation(_) | Self::Abandoned(_) | Self::Cleaned(_) => Answer::Nested,
        }
    }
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

impl PublicationJournal for AttachmentJournal {
    fn root(&self) -> io::Result<&[u8]> {
        if self.records() != 0 { return Err(invalid()); }
        AttachmentJournal::root(self)
    }
    fn generation(&self) -> u64 { AttachmentJournal::generation(self) }
    fn check_checkpoint(&self, bytes: usize) -> Result<(), CommitError> {
        if self.records() != 0 { return Err(refused()); }
        self.check_append(0, bytes)
    }
    fn checkpoint(&mut self, image: &[u8]) -> Result<Expectation, CommitError> {
        self.check_checkpoint(image.len())?;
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
    fn root(&self) -> io::Result<&[u8]> { PublicationJournal::root(self.journal) }
    fn generation(&self) -> u64 { self.journal.generation() }
    fn check_checkpoint(&self, bytes: usize) -> Result<(), CommitError> {
        if bytes == 0 { return Err(refused()); }
        self.journal.check_checkpoint(bytes)
    }
    fn checkpoint(&mut self, image: &[u8]) -> Result<Expectation, CommitError> {
        self.check_checkpoint(image.len())?;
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
    // Decoded once at opening and replaced only after a held checkpoint.
    // Always consult the keeper lease before lending this image.
    selected: Option<Inventory>,
}

const INDEX: &[u8; 8] = b"RTDBIDX4";
const INDEX_LIMIT: u64 = 8 << 20;
const MAX_ROUTES: usize = 4096;

#[derive(Default, Debug)]
pub struct Progress {
    pub at: u64,
    pub visited: usize,
    pub pending: usize,
    pub failed: Vec<RegistrationId>,
    pub rejections: std::collections::BTreeMap<RegistrationId, Rejection>,
    pub deferred: usize,
    pub outstanding: Option<Rejection>,
}

fn refused() -> CommitError { CommitError::Refused(invalid()) }

impl Registry {
    pub fn from_journal(journal: AttachmentJournal) -> io::Result<Self> {
        if journal.records() != 0 { return Err(invalid()); }
        let selected = Self::decode(journal.root()?)?;
        Ok(Self { journal, selected })
    }

    pub fn incarnation(&self) -> [u8; 16] { self.journal.incarnation() }

    pub fn is_empty(&self) -> io::Result<bool> { Ok(self.held()?.is_none_or(|i| i.entries.is_empty())) }

    fn held(&self) -> io::Result<Option<&Inventory>> {
        self.journal.root()?;
        Ok(self.selected.as_ref())
    }

    fn index(&self) -> io::Result<Option<Inventory>> { Ok(self.held()?.cloned()) }

    fn decode(root: &[u8]) -> io::Result<Option<Inventory>> {
        if root.is_empty() { return Ok(None); }
        let body = root.strip_prefix(INDEX).ok_or_else(invalid)?;
        let index: Inventory = codec().with_limit(INDEX_LIMIT).deserialize(body).map_err(|_| invalid())?;
        let mut locators = std::collections::BTreeSet::new();
        if index.entries.len() > MAX_ROUTES || index.entries.values().any(|e|
            e.staged.len() > 2 || (!e.staged.is_empty() && !matches!(e.phase,
                Phase::Staging { .. } | Phase::Prepared { .. } | Phase::Abandoned { .. })) ||
            e.progress.len() > 1024 || !step::route_fits(e.route.len()) || !locators.insert(e.locator)
        ) { return Err(invalid()); }
        Ok(Some(index))
    }

    fn frame(&self, source: &dyn Source) -> io::Result<(Inventory, u64, Option<super::AnswerGuard>)> {
        let (snapshot, writer, revision) = source.custody_stamp()?;
        let (cut, guard) = source.guard_cut()?;
        if cut != snapshot { return Err(invalid()); }
        let database = cut.basis.database_id();
        let incarnation = source.incarnation().ok_or_else(invalid)?;
        let at = cut.basis.position();
        let coverage = coverage(at, revision);
        if self.held()?.is_some_and(|held|
            held.database != database || held.writer != writer || held.incarnation != incarnation
        ) { return Err(invalid()); }
        Ok((Inventory { database, writer, incarnation, coverage, entries: Default::default(), after: None }, at, guard))
    }

    fn admitted(&self, source: &dyn Source) -> io::Result<(Inventory, u64, Option<super::AnswerGuard>)> {
        let (now, at, guard) = self.frame(source)?;
        let index = match self.index()? {
            Some(held) => covered(held, now)?,
            None => now,
        };
        Ok((index, at, guard))
    }

    fn save(&mut self, index: &Inventory) -> Result<(), CommitError> {
        let mut bytes = INDEX.to_vec();
        codec().with_limit(INDEX_LIMIT).serialize_into(&mut bytes, index).map_err(|_| refused())?;
        if bytes.len() > INDEX_LIMIT as usize { return Err(refused()); }
        self.journal.checkpoint(&bytes)?;
        self.selected = Some(index.clone());
        Ok(())
    }

    /// Reserve, inspect or explicitly relocate the same birth. A matching
    /// open does not write or clear an earlier acknowledgement.
    pub fn bind(
        &mut self, source: &dyn Source, target: Destination, locator: [u8; 32],
        route: Vec<u8>, moved_from: Option<[u8; 32]>,
    ) -> Result<(), CommitError> {
        let (mut index, _, _guard) = self.admitted(source).map_err(CommitError::Refused)?;
        if !step::route_fits(route.len()) || is_taken(&index, target.id, locator) { return Err(refused()); }
        let place = Place { locator, route, moved_from };
        let change = match index.entries.get_mut(&target.id) {
            Some(held) => rebound(held, target, place)?,
            None => enrolled(&mut index, target, place)?,
        };
        match change {
            Rebind::Refuse => return Err(refused()),
            Rebind::Keep => return Ok(()),
            Rebind::Settle => {}
            Rebind::Relocate => reserved(&index)?,
        }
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

    /// Re-evaluate the coverage stamp without decoding or copying the
    /// inventory. Only the one selected destination leaves the registry.
    pub fn next_pending(&self, source: &dyn Source) -> io::Result<Option<(RegistrationId, Obligation)>> {
        use std::ops::Bound::{Excluded, Unbounded};
        let (now, _, _guard) = self.frame(source)?;
        let Some(held) = self.held()? else { return Ok(None) };
        let changed = held.coverage != now.coverage;
        let low = held.after.map_or(Unbounded, Excluded);
        let mut order = held.entries.range((low, Unbounded))
            .chain(held.entries.iter().take_while(|(id, _)| held.after.is_some_and(|last| **id <= last)));
        Ok(order.find(|(_, e)| owes(e, changed)).map(|(&id, e)| {
            let mut selected = e.clone();
            if changed { selected.reconciled_at = None; }
            (id, selected)
        }))
    }

    pub fn status(&self, source: &dyn Source) -> io::Result<Progress> {
        let (now, at, _guard) = self.frame(source)?;
        let mut result = Progress { at, ..Default::default() };
        if let Some(held) = self.held()? {
            for entry in held.entries.values().filter(|e| owes(e, now.coverage != held.coverage)) {
                result.pending += 1;
                result.outstanding = result.outstanding.or(entry.rejection);
            }
        }
        Ok(result)
    }

    /// The caller sets both budget and eligibility. Rotation and progress
    /// survive reopen, including after a rejected destination.
    pub fn reconcile(
        &mut self, source: &dyn Source, limit: usize, pending_only: bool,
        visit: impl FnMut(RegistrationId, &Obligation) -> Result<Visit, Rejection>,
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
        mut visit: impl FnMut(RegistrationId, &Obligation) -> Result<Visit, Rejection>,
    ) -> Result<Progress, CommitError> {
        let (mut index, at, _guard) = self.admitted(source).map_err(CommitError::Refused)?;
        let mut result = Progress { at, ..Default::default() };
        for id in queue(&index, pending_only).into_iter().take(limit) {
            let entry = index.entries.get(&id).ok_or_else(refused)?;
            let accepted = match arrived(id, entry, visit(id, entry)) {
                Ok(Visit { result: Outcome::Derivation(journal), .. }) => {
                    // Preserve earlier visits before a nested checkpoint. An
                    // uncertain write leaves its preparation in the inventory.
                    if result.visited != 0 { self.save(&index)?; }
                    self.retire_nested(source, id, journal, &mut index)?
                }
                told => told,
            };
            let entry = index.entries.get_mut(&id).ok_or_else(refused)?;
            match accepted.and_then(|visit| recorded(id, entry, visit, at)) {
                Ok(deferred) => {
                    entry.rejection = None;
                    result.deferred += usize::from(deferred);
                }
                Err(reason) => {
                    entry.reconciled_at = None;
                    entry.rejection = Some(reason);
                    result.failed.push(id);
                    result.rejections.insert(id, reason);
                }
            }
            index.after = Some(id);
            result.visited += 1;
        }
        result.pending = index.entries.values().filter(|e| e.pending()).count();
        result.outstanding = index.entries.values().filter(|e| e.pending()).find_map(|e| e.rejection);
        if result.visited > 0 { self.save(&index)?; }
        Ok(result)
    }

    /// Reconciles a derivation in its own journal and reads the inventory again, which its publication changed.
    fn retire_nested(
        &mut self, source: &dyn Source, id: RegistrationId, mut journal: AttachmentJournal, index: &mut Inventory,
    ) -> Result<Result<Visit, Rejection>, CommitError> {
        let action = self.track(source, &mut journal).and_then(|mut tracked| reconcile(source, &mut tracked));
        // Preserve the keeper expectation when even the inventory cannot
        // be read back. Otherwise persist uncertainty for this route.
        *index = match self.admitted(source) {
            Ok((current, ..)) => current,
            Err(error) => return Err(match action {
                Err(unknown @ CommitError::Unknown(..)) => unknown,
                _ => CommitError::Refused(error),
            }),
        };
        let retired = match action {
            Ok(retired) => retired,
            Err(CommitError::Unknown(..)) => return Ok(Err(Rejection::PublicationUnknown)),
            Err(_) => return Ok(Err(Rejection::RetirementFailed)),
        };
        let target = Destination::attachment(&journal).map_err(CommitError::Refused)?;
        Ok(Ok(if retired.is_some() { target.retired(terminal_receipt(id, target)) } else { target.live() }))
    }
}

impl Publisher<'_> {
    /// Reserve exactly the absent objects under the provider writer lock,
    /// before the first put. A base or segment and its signed head are the
    /// largest transaction supported. Repeated stage does not renew authority.
    pub fn stage(
        &mut self, prior: Destination, successor: [u8; 32], objects: Vec<[u8; 32]>,
    ) -> Result<[u8; 32], CommitError> {
        if objects.len() > 2 || (objects.len() == 2 && objects[0] == objects[1]) { return Err(refused()); }
        self.begin(prior, successor, Some(objects))
    }

    /// Enter Prepared only after every staged object is durable. A journal
    /// replacement performs a single atomic write and stages no objects.
    pub fn prepare(
        &mut self, prior: Destination, successor: [u8; 32],
    ) -> Result<[u8; 32], CommitError> {
        self.begin(prior, successor, None)
    }

    fn begin(
        &mut self, prior: Destination, successor: [u8; 32], objects: Option<Vec<[u8; 32]>>,
    ) -> Result<[u8; 32], CommitError> {
        let mut index = self.registry.index().map_err(CommitError::Refused)?.ok_or_else(refused)?;
        let entry = index.entries.get_mut(&prior.id).ok_or_else(refused)?;
        let retired = matches!(entry.phase, Phase::Retired { .. });
        if !step::may_prepare(prior.admits(prior.id, entry), entry.generation, prior.generation, retired) { return Err(refused()); }
        let was_empty = !prior.populated;
        let operation = match entry.phase {
            Phase::Staging { operation, successor: held, .. } if held == successor => {
                if let Some(expected) = objects {
                    return if expected == entry.staged { Ok(operation) } else { Err(refused()) };
                }
                operation
            }
            Phase::Prepared { operation, successor: held, .. } if held == successor && objects.is_none() => return Ok(operation),
            Phase::Bound | Phase::Published => {
                // A new attempt after cleanup differs even for byte-identical data.
                let mut digest = Sha256::new_with_prefix(b"rtdb/derivation/publication/v2")
                    .chain_update(index.database).chain_update(index.incarnation).chain_update(prior.id)
                    .chain_update(self.registry.journal.generation().to_be_bytes())
                    .chain_update(prior.generation.to_be_bytes()).chain_update(prior.head)
                    .chain_update(successor);
                if let Some(ids) = objects {
                    for id in &ids { digest.update(id); }
                    entry.staged = ids;
                    let operation = digest.finalize().into();
                    entry.phase = Phase::Staging { operation, successor, was_empty };
                    entry.reconciled_at = None;
                    entry.rejection = None;
                    entry.progress.clear();
                    self.registry.save(&index)?;
                    return Ok(operation);
                }
                digest.finalize().into()
            }
            _ => return Err(refused()),
        };
        // Even an all-reused batch can have a temporary head file.
        let staged = matches!(entry.phase, Phase::Staging { .. });
        entry.phase = Phase::Prepared { operation, successor, was_empty, staged };
        entry.reconciled_at = None;
        entry.rejection = None;
        entry.progress.clear();
        self.registry.save(&index)?;
        Ok(operation)
    }

    pub fn abandon(&mut self, prior: Destination, operation: [u8; 32]) -> Result<(), CommitError> {
        self.cleanup(prior.abandoned(operation))
    }

    pub fn cleaned(&mut self, prior: Destination, operation: [u8; 32]) -> Result<(), CommitError> {
        self.cleanup(prior.cleaned(operation))
    }

    fn cleanup(&mut self, visit: Visit) -> Result<(), CommitError> {
        let mut index = self.registry.index().map_err(CommitError::Refused)?.ok_or_else(refused)?;
        let id = visit.destination.id;
        let entry = index.entries.get_mut(&id).ok_or_else(refused)?;
        recorded(id, entry, visit, 0).map_err(|_| refused())?;
        self.registry.save(&index)
    }

    /// The trusted holder excludes further sends of this attempt and opens
    /// the authoritative destination. Absence of a file is never an answer.
    pub fn resolve(&mut self, target: Destination) -> Result<(), CommitError> {
        let mut index = self.registry.index().map_err(CommitError::Refused)?.ok_or_else(refused)?;
        let entry = index.entries.get_mut(&target.id).ok_or_else(refused)?;
        if entry.requires_cleanup(target.generation) { return Err(refused()); }
        match step::resolve_step(target.admits(target.id, entry), stage(&entry.phase)) {
            Resolve::Refuse => return Err(refused()),
            Resolve::Keep => return Ok(()),
            Resolve::Settle => settle(entry, target),
        }
        self.registry.save(&index)
    }
}

/// What a source has erased by `at`. A linked erase can change this member's ledger without a local write.
fn coverage(at: u64, revision: [u8; 32]) -> [u8; 32] {
    let mut stamp = Sha256::new_with_prefix(b"rtdb/derivation/coverage/v1");
    stamp.update(at.to_be_bytes());
    stamp.update(revision);
    stamp.finalize().into()
}

/// The `held` inventory under the coverage of `now`, which must name the same installation.
fn covered(mut held: Inventory, now: Inventory) -> io::Result<Inventory> {
    if held.database != now.database || held.writer != now.writer || held.incarnation != now.incarnation { return Err(invalid()); }
    if held.coverage != now.coverage {
        for entry in held.entries.values_mut() {
            entry.reconciled_at = step::kept_visit(matches!(entry.phase, Phase::Retired { .. }), entry.reconciled_at);
        }
        held.coverage = now.coverage;
    }
    Ok(held)
}

/// Where a registration puts its destination, and the place that it leaves.
struct Place {
    locator: [u8; 32],
    route: Vec<u8>,
    moved_from: Option<[u8; 32]>,
}

/// Whether another destination has `locator`.
fn is_taken(index: &Inventory, target: RegistrationId, locator: [u8; 32]) -> bool {
    index.entries.iter().any(|(id, entry)| *id != target && entry.locator == locator)
}

fn stage(phase: &Phase) -> Stage {
    match phase {
        Phase::Bound => Stage::Bound,
        Phase::Prepared { .. } | Phase::Staging { .. } | Phase::Abandoned { .. } => Stage::Prepared,
        Phase::Published => Stage::Published,
        Phase::Retired { .. } => Stage::Retired,
    }
}

/// Registers the destination of `held` again at `place`, and says what that changed.
fn rebound(held: &mut Obligation, target: Destination, place: Place) -> Result<Rebind, CommitError> {
    if held.requires_cleanup(target.generation) || !target.admits(target.id, held) { return Err(refused()); }
    let moved = place.moved_from.map(|previous| previous == held.locator && previous != place.locator);
    let same_place = held.locator == place.locator && held.route == place.route;
    let change = step::rebind(stage(&held.phase), moved, same_place);
    match change {
        Rebind::Relocate => {
            held.route = place.route;
            held.locator = place.locator;
            held.reconciled_at = None;
        }
        Rebind::Settle => settle(held, target),
        Rebind::Keep | Rebind::Refuse => {}
    }
    Ok(change)
}

/// Registers a new and empty destination, which then has a place like one that moved there.
fn enrolled(index: &mut Inventory, target: Destination, place: Place) -> Result<Rebind, CommitError> {
    if !step::may_enroll(index.entries.len(), MAX_ROUTES, place.moved_from.is_some(), target.populated) { return Err(refused()); }
    index.entries.insert(target.id, Obligation {
        locator: place.locator, route: place.route, generation: target.generation, head: target.head,
        reconciled_at: None, phase: Phase::Bound, progress: Vec::new(), staged: Vec::new(), rejection: None,
    });
    Ok(Rebind::Relocate)
}

/// Reserve room for every admitted route to transition to Prepared,
/// record a full cursor and a receipt, and advance the queue.
fn reserved(index: &Inventory) -> Result<(), CommitError> {
    let used = codec().serialized_size(index).map_err(|_| refused())?;
    let reserve: u64 = index.entries.values().map(|entry| step::entry_reserve(entry.progress.len())).sum();
    if step::leaves_room(used, reserve, INDEX_LIMIT) { Ok(()) } else { Err(refused()) }
}

/// The visit of `id`, if its destination may answer for `entry`.
fn arrived(id: RegistrationId, entry: &Obligation, visit: Result<Visit, Rejection>) -> Result<Visit, Rejection> {
    let visit = visit?;
    match step::arrival(visit.destination.id == id, visit.destination.admits(id, entry)) {
        Arrival::Admitted => Ok(visit),
        Arrival::WrongBirth => Err(Rejection::WrongBirth),
        Arrival::UnexpectedHead => Err(Rejection::UnexpectedHead),
    }
}

/// Records the answer of a visit at `at`, and says whether it was a deferral. A refused answer leaves `entry` as it is.
fn recorded(id: RegistrationId, entry: &mut Obligation, visit: Visit, at: u64) -> Result<bool, Rejection> {
    let Visit { destination: target, result } = visit;
    if !target.admits(id, entry) { return Err(Rejection::UnexpectedHead); }
    match &result {
        Outcome::Abandoned(expected) => {
            match entry.phase {
                Phase::Staging { operation, successor, was_empty } |
                Phase::Prepared { operation, successor, was_empty, staged: true } |
                Phase::Abandoned { operation, successor, was_empty }
                    if operation == *expected && target.generation == entry.generation => {
                        entry.phase = Phase::Abandoned { operation, successor, was_empty };
                        entry.rejection = None;
                        return Ok(true);
                    }
                _ => return Err(Rejection::UnexpectedHead),
            }
        }
        Outcome::Cleaned(expected) => {
            if !matches!(entry.phase, Phase::Abandoned { operation, .. } if operation == *expected) {
                return Err(Rejection::CleanupRequired);
            }
            settle(entry, target);
            return Ok(target.populated);
        }
        _ if entry.requires_cleanup(target.generation) => return Err(Rejection::CleanupRequired),
        _ => {}
    }
    if !step::counts(result.answer(), target.populated) { return Err(Rejection::InvalidProgress); }
    settle(entry, target);
    entry.reconciled_at = target.populated.then_some(at);
    match result {
        Outcome::Deferred(progress) => {
            entry.progress = progress;
            entry.reconciled_at = None;
            return Ok(true);
        }
        Outcome::Retired(receipt) => entry.phase = Phase::Retired { receipt },
        Outcome::Live | Outcome::Derivation(_) | Outcome::Abandoned(_) | Outcome::Cleaned(_) => {}
    }
    Ok(false)
}

/// The receipt of a derivation whose own journal retired it.
fn terminal_receipt(id: RegistrationId, target: Destination) -> [u8; 32] {
    Sha256::new_with_prefix(b"rtdb/derivation/terminal/v1")
        .chain_update(id).chain_update(target.generation.to_be_bytes())
        .chain_update(target.head).finalize().into()
}

fn owes(entry: &Obligation, changed: bool) -> bool {
    entry.pending() || (changed && matches!(entry.phase, Phase::Published))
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
    entry.staged.clear();
    entry.rejection = None;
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
    assert_eq!(registry.track(&db, &mut journal).unwrap().root()?, b"selected");
    let entry = &registry.obligations(&db)?[&before.id()];
    assert_eq!(entry.phase, Phase::Published);
    assert_eq!(entry.generation, before.generation + 1);
    assert!(entry.pending());
    drop((journal, registry, db));
    std::fs::remove_dir_all(root)
}

#[cfg(test)]
#[test]
fn staged_objects_stay_owed_until_exact_cleanup_or_selection() -> io::Result<()> {
    use rtdb_embedded::Directory;
    use super::LocalDatabase;
    let root = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
    std::fs::create_dir(&root)?;
    let dir = || Directory::new(root.join("registry"));
    let db = LocalDatabase::create(Directory::new(root.join("owner")), [1; 16], [2; 32])?;
    let mut registry = Registry::from_journal(AttachmentJournal::create(dir(), [3; 16], [4; 32], &[])?)?;
    let prior = Destination::external([5; 32], 0, [0; 32]);
    let selected = Destination::external([5; 32], 1, [6; 32]);
    registry.bind(&db, prior, [7; 32], vec![8], None).unwrap();
    let op = registry.publisher(&db).unwrap().stage(prior, [6; 32], vec![[9; 32], [6; 32]]).unwrap();
    assert!(registry.publisher(&db).unwrap().resolve(selected).is_err());
    assert!(registry.cancel_unused(&db, prior).is_err());
    drop(registry);
    let mut registry = Registry::from_journal(AttachmentJournal::open(dir(), [3; 16], [4; 32])?)?;
    let failed = registry.reconcile(&db, 1, true, |_, _| Ok(prior.live())).unwrap();
    assert_eq!(failed.outstanding, Some(Rejection::CleanupRequired));
    assert_eq!(registry.status(&db)?.pending, 1);
    let debt = registry.reconcile(&db, 1, true, |_, _| Ok(prior.abandoned(op))).unwrap();
    assert_eq!(debt.pending, 1);
    drop(registry);
    let mut registry = Registry::from_journal(AttachmentJournal::open(dir(), [3; 16], [4; 32])?)?;
    let (_, abandoned) = registry.next_pending(&db)?.unwrap();
    assert_eq!(abandoned.staged, vec![[9; 32], [6; 32]]);
    assert!(registry.publisher(&db).unwrap().cleaned(prior, [0; 32]).is_err());
    registry.publisher(&db).unwrap().cleaned(prior, op).unwrap();
    assert_eq!(registry.status(&db)?.pending, 0);
    let mut publisher = registry.publisher(&db).unwrap();
    let retry = publisher.stage(prior, [6; 32], vec![]).unwrap();
    assert_ne!(retry, op);
    assert_eq!(publisher.prepare(prior, [6; 32]).unwrap(), retry);
    assert!(publisher.abandon(prior, op).is_err());
    assert!(publisher.resolve(prior).is_err());
    publisher.resolve(selected).unwrap();
    assert!(publisher.cleaned(prior, retry).is_err());
    assert_eq!(registry.status(&db)?.pending, 1);
    drop((registry, db));
    std::fs::remove_dir_all(root)
}
