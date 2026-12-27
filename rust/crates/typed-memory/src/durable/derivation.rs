//! An attached derivation binds its exact source dependencies and its
//! private application image in one checkpoint. A host may visit dormant
//! registrations without decoding any application's state.
use std::io;

use rtdb_derivation::{
    checkpoint::{JournalPermit, JournalSource, PublicationJournal, reconcile},
    lifecycle::{self, Opened, State},
};
pub use rtdb_derivation::lifecycle::Destination;
pub use rtdb_derivation::custody::{Obligation, Phase, RegistrationId, Rejection};
use rtdb_derivation::custody::{Coverage, Locator, SourceIdentity};
use sha2::{Digest as _, Sha256};

use rtdb_journal::{CommitError, Expectation};
use super::{decisions::AttachmentJournal, transitions::Source};
use derivation_w40_step as step;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod derivation_w40_step;

pub type Visit = lifecycle::Visit<AttachmentJournal>;

fn invalid() -> io::Error { io::Error::new(io::ErrorKind::InvalidData, "invalid derivation registry") }

fn rejected(reason: Rejection) -> CommitError { CommitError::Refused(io::Error::other(reason)) }

// RTDB issues a permit only while the matching destination is exclusively
// borrowed and transitions holds this writer's current answer guard.
// Local providers need no additional network or custody round trip.
macro_rules! local_publication {
    ($owner:ty) => {
        impl JournalSource for $owner {
            fn authorize(&self, _: Destination) -> Result<(), Refusal> { Ok(()) }
            fn prepared(&self, _: &JournalPermit<'_>, _: Option<[u8; 32]>, _: [u8; 32]) -> Result<(), Refusal> { Ok(()) }
            fn selected(&self, _: &JournalPermit<'_>, _: Destination) -> Result<(), Refusal> { Ok(()) }
            fn excluded(&self, _: &JournalPermit<'_>, _: [u8; 32]) -> Result<(), Refusal> { Ok(()) }
            fn release<T, E>(&self, _: &JournalPermit<'_>, send: impl FnOnce() -> Result<T, E>) -> Result<Result<T, E>, Refusal> {
                Ok(send())
            }
        }
    };
}

use rtdb_derivation::archive::Refusal;
local_publication!(dyn Source + '_);
local_publication!(super::LocalDatabase);

impl PublicationJournal for AttachmentJournal {
    fn incarnation(&self) -> [u8; 16] { AttachmentJournal::incarnation(self) }
    fn root(&self) -> io::Result<&[u8]> {
        if !step::holds_image(self.records()) { return Err(invalid()); }
        AttachmentJournal::root(self)
    }
    fn generation(&self) -> u64 { AttachmentJournal::generation(self) }
    fn check_checkpoint(&self, bytes: usize) -> Result<(), CommitError> {
        if !step::holds_image(self.records()) { return Err(refused()); }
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
    fn incarnation(&self) -> [u8; 16] { self.journal.incarnation() }
    fn root(&self) -> io::Result<&[u8]> { PublicationJournal::root(self.journal) }
    fn generation(&self) -> u64 { self.journal.generation() }
    fn check_checkpoint(&self, bytes: usize) -> Result<(), CommitError> {
        if !step::is_image(bytes) { return Err(refused()); }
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
    selected: Option<State>,
}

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

impl Progress {
    /// Records one visit in the inventory and counts it.
    fn note(&mut self, index: &mut State, id: RegistrationId, accepted: Result<lifecycle::Visit, Rejection>) {
        match index.record(id, accepted, self.at) {
            Ok(deferred) => {
                self.deferred += usize::from(deferred);
                if let Some(reason) = index.entries()[&id].outstanding() {
                    self.rejections.insert(id, reason);
                }
            }
            Err(reason) => {
                self.failed.push(id);
                self.rejections.insert(id, reason);
            }
        }
        self.visited += 1;
    }
}

fn refused() -> CommitError { CommitError::Refused(invalid()) }

impl Registry {
    pub fn from_journal(journal: AttachmentJournal) -> io::Result<Self> {
        if !step::holds_image(journal.records()) { return Err(invalid()); }
        let selected = State::decode(journal.root()?)?;
        Ok(Self { journal, selected })
    }

    pub fn incarnation(&self) -> [u8; 16] { self.journal.incarnation() }

    pub fn is_empty(&self) -> io::Result<bool> { Ok(self.held()?.is_none_or(|i| i.entries().is_empty())) }

    fn held(&self) -> io::Result<Option<&State>> {
        self.journal.root()?;
        Ok(self.selected.as_ref())
    }

    fn index(&self) -> io::Result<Option<State>> { Ok(self.held()?.cloned()) }

    fn frame(&self, source: &dyn Source) -> io::Result<(State, u64, Option<rtdb_journal::AnswerGuard>)> {
        let (snapshot, writer, revision) = source.custody_stamp()?;
        let (cut, guard) = source.guard_cut()?;
        if cut != snapshot { return Err(invalid()); }
        let database = cut.basis.database_id();
        let incarnation = source.incarnation().ok_or_else(invalid)?;
        let at = cut.basis.position();
        let coverage = Coverage::Observed { position: at, closure_revision: revision };
        let identity = SourceIdentity { database, writer, incarnation };
        if !step::serves_source(self.held()?.map(|held| held.matches(identity))) { return Err(invalid()); }
        Ok((State::new(identity, coverage), at, guard))
    }

    fn admitted(&self, source: &dyn Source) -> io::Result<(State, u64, Option<rtdb_journal::AnswerGuard>)> {
        let (now, at, guard) = self.frame(source)?;
        let mut index = match self.index()? {
            Some(held) => held,
            None => return Ok((now, at, guard)),
        };
        index.cover(now.coverage());
        Ok((index, at, guard))
    }

    fn save(&mut self, index: &State) -> Result<(), CommitError> {
        let bytes = index.encode().map_err(CommitError::Refused)?;
        self.journal.checkpoint(&bytes)?;
        self.selected = Some(index.clone());
        Ok(())
    }

    /// Reserve, inspect or explicitly relocate the same birth. A matching
    /// open does not write or clear an earlier acknowledgement.
    pub fn bind(
        &mut self, source: &dyn Source, target: Destination, locator: Locator,
        route: Vec<u8>, moved_from: Option<Locator>,
    ) -> Result<(), CommitError> {
        let (mut index, _, _guard) = self.admitted(source).map_err(CommitError::Refused)?;
        if !index.bind(target, locator, route, moved_from).map_err(rejected)? { return Ok(()); }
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
        index.cancel_unused(target).map_err(rejected)?;
        self.save(&index)
    }

    pub fn obligations(
        &self, source: &dyn Source,
    ) -> io::Result<std::collections::BTreeMap<RegistrationId, Obligation>> {
        Ok(self.admitted(source)?.0.into_entries())
    }

    /// Release is an explicit host action, separate from a successful sweep.
    pub fn release(
        &mut self, source: &dyn Source, id: RegistrationId, receipt: [u8; 32],
    ) -> Result<(), CommitError> {
        let (mut index, _, _guard) = self.admitted(source).map_err(CommitError::Refused)?;
        index.release(id, receipt).map_err(rejected)?;
        self.save(&index)
    }

    /// Re-evaluate the coverage stamp without decoding or copying the
    /// inventory. Only the one selected destination leaves the registry.
    pub fn next_pending(&self, source: &dyn Source) -> io::Result<Option<(RegistrationId, Obligation)>> {
        let (now, _, _guard) = self.frame(source)?;
        Ok(self.held()?.and_then(|held| held.next_pending(now.coverage())))
    }

    pub fn status(&self, source: &dyn Source) -> io::Result<Progress> {
        let (now, at, _guard) = self.frame(source)?;
        let (pending, outstanding) = step::counted(self.held()?.map(|held| held.status(now.coverage())));
        Ok(Progress { at, pending, outstanding, ..Default::default() })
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
        for id in index.queue(pending_only).into_iter().take(limit) {
            let entry = index.entries().get(&id).ok_or_else(refused)?;
            let accepted = match visit(id, entry).and_then(|v| v.open(id, entry)) {
                Ok(Opened::Journal(journal)) => {
                    // Preserve earlier visits before a nested checkpoint. An
                    // uncertain write leaves its preparation in the inventory.
                    if step::keeps_visits(result.visited) { self.save(&index)?; }
                    self.retire_nested(source, journal, &mut index)?
                }
                Ok(Opened::Answer(answer)) => Ok(answer),
                Err(reason) => Err(reason),
            };
            result.note(&mut index, id, accepted);
        }
        (result.pending, result.outstanding) = index.status(index.coverage());
        if step::keeps_visits(result.visited) { self.save(&index)?; }
        Ok(result)
    }

    /// Reconciles a derivation in its own journal and reads the inventory again, which its publication changed.
    fn retire_nested(
        &mut self, source: &dyn Source, mut journal: AttachmentJournal, index: &mut State,
    ) -> Result<Result<lifecycle::Visit, Rejection>, CommitError> {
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
        Ok(Ok(if retired.is_some() { target.retired(target.terminal_receipt()) } else { target.live() }))
    }
}

impl Publisher<'_> {
    fn change<T>(&mut self, apply: impl FnOnce(&mut State) -> Result<T, Rejection>) -> Result<T, CommitError> {
        let mut index = self.registry.index().map_err(CommitError::Refused)?.ok_or_else(refused)?;
        let answer = apply(&mut index).map_err(rejected)?;
        self.registry.save(&index)?;
        Ok(answer)
    }

    pub fn stage(
        &mut self, prior: Destination, successor: [u8; 32], objects: Vec<[u8; 32]>,
    ) -> Result<[u8; 32], CommitError> {
        self.change(|state| state.stage(prior, successor, objects))
    }

    pub fn prepare_staged(
        &mut self, prior: Destination, successor: [u8; 32], operation: [u8; 32],
    ) -> Result<(), CommitError> {
        self.change(|state| state.prepare_staged(prior, successor, operation))
    }

    pub fn prepare(&mut self, prior: Destination, successor: [u8; 32]) -> Result<[u8; 32], CommitError> {
        self.change(|state| state.prepare(prior, successor))
    }

    pub fn abandon(&mut self, prior: Destination, operation: [u8; 32]) -> Result<(), CommitError> {
        self.change(|state| state.abandon(prior, operation))
    }

    pub fn cleaned(&mut self, prior: Destination, operation: [u8; 32]) -> Result<(), CommitError> {
        self.change(|state| state.cleaned(prior, operation))
    }

    pub fn resolve_staged(&mut self, target: Destination, operation: [u8; 32]) -> Result<(), CommitError> {
        self.change(|state| state.resolve_staged(target, operation))
    }

    pub fn resolve(&mut self, target: Destination) -> Result<(), CommitError> {
        let mut index = self.registry.index().map_err(CommitError::Refused)?.ok_or_else(refused)?;
        if index.resolve(target).map_err(rejected)? { self.registry.save(&index)?; }
        Ok(())
    }
}

#[cfg(all(test, feature = "test-support"))]
#[test]
fn lost_checkpoint_reply_resolves_from_the_reopened_destination() -> io::Result<()> {
    use rtdb_local_log::Directory;
    use rtdb_journal::Position;
    use super::LocalDatabase;
    let root = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
    std::fs::create_dir(&root)?;
    let inventory = || Directory::new(root.join("inventory"));
    let destination = || Directory::new(root.join("output"));
    let db = LocalDatabase::create(Directory::new(root.join("owner")), [1; 16], [2; 32])?;
    let mut registry = Registry::from_journal(AttachmentJournal::create(inventory(), [3; 16], [4; 32], &[])?)?;
    let mut journal = AttachmentJournal::create(destination(), [5; 16], [6; 32], &[])?;
    let before = Destination::attachment(&journal)?;
    registry.bind(&db, before, rtdb_derivation::custody::Locator([7; 32]), vec![8], None).unwrap();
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
    assert_eq!(entry.generation, before.generation() + 1);
    assert!(entry.pending());
    drop((journal, registry, db));
    std::fs::remove_dir_all(root)
}

#[cfg(test)]
#[test]
fn staged_objects_stay_owed_until_exact_cleanup_or_selection() -> io::Result<()> {
    use rtdb_local_log::Directory;
    use super::LocalDatabase;
    let root = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
    std::fs::create_dir(&root)?;
    let dir = || Directory::new(root.join("registry"));
    let db = LocalDatabase::create(Directory::new(root.join("owner")), [1; 16], [2; 32])?;
    let mut registry = Registry::from_journal(AttachmentJournal::create(dir(), [3; 16], [4; 32], &[])?)?;
    let prior = Destination::external(rtdb_derivation::custody::ExternalBirth([5; 32]), 0, [0; 32]);
    let selected = Destination::external(rtdb_derivation::custody::ExternalBirth([5; 32]), 1, [6; 32]);
    registry.bind(&db, prior, rtdb_derivation::custody::Locator([7; 32]), vec![8], None).unwrap();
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
    assert!(publisher.prepare(prior, [6; 32]).is_err());
    publisher.prepare_staged(prior, [6; 32], retry).unwrap();
    assert!(publisher.abandon(prior, op).is_err());
    assert!(publisher.resolve(prior).is_err());
    assert!(publisher.resolve(selected).is_err());
    publisher.resolve_staged(selected, retry).unwrap();
    assert!(publisher.cleaned(prior, retry).is_err());
    assert_eq!(registry.status(&db)?.pending, 1);
    drop((registry, db));
    std::fs::remove_dir_all(root)
}
