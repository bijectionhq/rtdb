//! Exact owner-side export under a local keeper generation.
use std::{collections::BTreeSet, io};
use rtdb_value::{coord::TimedCut, labels::ReaderScope};
use rtdb_typed::{filter::Keyset, query::{Answer, Query}, replication::{Frontier, observation::{self, Capture}}};
pub use rtdb_typed::replication::observation::{
    Advancement, Baseline, Captured, Edit, Observation, PublicationSource, Record, Request, Turn,
    continues, decode, decode_record, relation, unit_id,
};
pub use rtdb_history::archive::{Relation, SourceTip};
pub use rtdb_typed::model::{Row as TypedRow, TableDef, TableName};

use super::{AnswerGuard, LocalDatabase, archive::{MAX_BYTES, Refusal}};
use crate::memory::MemoryDatabase;

/// A live, trusted owner. The holder must exclude writer movement through
/// release, either by borrow plus guard, or an enclosing family observation.
pub trait Source: private::Sealed + Sync {
    fn snapshot(&self) -> io::Result<MemoryDatabase>;
    fn guard_cut(&self) -> io::Result<(TimedCut, Option<AnswerGuard>)>;
    fn incarnation(&self) -> Option<[u8; 16]>;
    fn current_cut(&self) -> io::Result<TimedCut> { Ok(self.guard_cut()?.0) }
}

mod private { pub trait Sealed {} }

impl private::Sealed for LocalDatabase {}
impl Source for LocalDatabase {
    fn snapshot(&self) -> io::Result<MemoryDatabase> { LocalDatabase::snapshot(self) }
    fn guard_cut(&self) -> io::Result<(TimedCut, Option<AnswerGuard>)> { LocalDatabase::guard_cut(self) }
    fn incarnation(&self) -> Option<[u8; 16]> { self.keeper_incarnation() }
}

struct Member<'a>(&'a MemoryDatabase, Option<[u8; 16]>);
impl private::Sealed for Member<'_> {}
impl Source for Member<'_> {
    fn snapshot(&self) -> io::Result<MemoryDatabase> { Ok(self.0.fork_snapshot()) }
    fn guard_cut(&self) -> io::Result<(TimedCut, Option<AnswerGuard>)> { Ok((self.0.cut(), None)) }
    fn incarnation(&self) -> Option<[u8; 16]> { self.1 }
}

/// Call inside the family's guarded observation. The source cannot escape
/// the borrow. A detached snapshot confers only its own historical authority.
pub fn with_member<T>(db: &MemoryDatabase, read: impl FnOnce(&dyn Source) -> T) -> T {
    read(&Member(db, None))
}

/// Only a live installation or an admitted family roster can lend its birth.
/// The enclosing observation keeps the publication guard until read returns.
pub(super) fn with_installation<T>(
    db: &MemoryDatabase, incarnation: [u8; 16], read: impl FnOnce(&dyn Source) -> T,
) -> T {
    read(&Member(db, Some(incarnation)))
}

pub type Continuation<'a> = rtdb_typed::replication::Continuation<Export<'a, ()>, Export<'a, Vec<Turn>>>;

/// The keeper generation and in-memory owner borrow cover publication.
pub struct Export<'a, T> {
    _owner: &'a dyn Source,
    tip: SourceTip,
    records: T,
    _held: Option<AnswerGuard>,
}

impl<T> Export<'_, T> {
    pub fn publish<U>(self, release: impl FnOnce(SourceTip, T) -> U) -> U {
        let output = release(self.tip, self.records);
        drop(self._held);
        output
    }
}

fn frontier(owner: &dyn Source, db: &MemoryDatabase) -> rtdb_typed::replication::Frontier {
    let head = db.cut().basis;
    rtdb_typed::replication::Frontier {
        database: head.database_id(), writer: db.local_writer().public, incarnation: owner.incarnation(),
        head: head.position(), floor: db.retained_floor().0,
    }
}

fn hold(owner: &dyn Source, db: &MemoryDatabase) -> Result<Option<AnswerGuard>, Refusal> {
    let (cut, guard) = owner.guard_cut().map_err(|_| Refusal::InvalidHistory)?;
    if cut != db.cut() { return Err(Refusal::InvalidHistory); }
    Ok(guard)
}

/// For the installation's custody owner only. A durable source must
/// match the original keeper store, including across writer replacement.
/// Do not export the database-wide set to a scoped subscriber.
pub fn with_closures<T>(
    owner: &dyn Source, prior: &SourceTip, publish: impl FnOnce(u64, BTreeSet<[u8; 32]>) -> T,
) -> Result<T, Refusal> {
    let db = owner.snapshot().map_err(|_| Refusal::InvalidHistory)?;
    let observed = frontier(owner, &db);
    let _guard = hold(owner, &db)?;
    let closed = observed.reconcile(prior, |position| db.transition_ancestry(position), || db.transition_closures())?;
    Ok(publish(observed.head, closed))
}

pub async fn baseline(owner: &dyn Source, relations: Vec<Relation>) -> Result<Export<'_, Baseline>, Refusal> {
    baseline_tracking(owner, relations, BTreeSet::new()).await
}

struct LocalCapture<'a> {
    db: &'a MemoryDatabase,
    frontier: Frontier,
}

impl Capture for LocalCapture<'_> {
    fn frontier(&self) -> Frontier { self.frontier }
    fn closed(&self, dependencies: &BTreeSet<[u8; 32]>) -> Result<BTreeSet<[u8; 32]>, Refusal> {
        Ok(self.db.transition_closures().intersection(dependencies).copied().collect())
    }
    async fn ancestry(&self, position: u64) -> Result<Option<[u8; 32]>, Refusal> {
        Ok(self.db.transition_ancestry(position))
    }
    async fn stamp(&self, position: u64) -> Result<TimedCut, Refusal> {
        self.db.retained_stamp(position).ok_or(Refusal::OutsideArchive)
    }
    async fn describe(&self, table: &TableName, position: u64) -> Result<TableDef, Refusal> {
        self.db.place_relation_at(table, position).cloned().map_err(|_| Refusal::InvalidHistory)
    }
    fn changed_addresses(&self, table: &TableName, place: &[u8], position: u64) -> Option<BTreeSet<Vec<u8>>> {
        self.db.changed_addresses(table, place, position)
    }
    async fn read(&self, position: u64, request: Query, scope: &ReaderScope)
        -> Result<(Vec<TypedRow>, Option<Keyset>), Refusal> {
        let at = self.stamp(position).await?;
        let db = self.db;
        let read = db.read(&[request], Some(position), scope, 64 << 20, at.system_time, None)
            .await.map_err(|_| Refusal::InvalidHistory)?;
        if db.admit_read(&read).map_err(|_| Refusal::InvalidHistory)?.cut() != at { return Err(Refusal::InvalidHistory); }
        let answer = read.result.answers.into_iter().next().ok_or(Refusal::InvalidHistory)?;
        let Answer::Rows { rows: page, resume } = answer.answer else { return Err(Refusal::InvalidHistory) };
        Ok((page.into_iter().map(|(row, _)| row).collect(), resume))
    }
}

/// An owner can consume the same request as the hosted writer while keeping
/// its publication guard until the callback has taken custody.
async fn capture<T>(
    owner: &dyn Source, request: Request, publish: impl FnOnce(Captured) -> T,
) -> Result<T, Refusal> {
    let db = owner.snapshot().map_err(|_| Refusal::InvalidHistory)?;
    let guard = hold(owner, &db)?;
    let capture = LocalCapture { db: &db, frontier: frontier(owner, &db) };
    let observation = request.execute(&capture, MAX_BYTES, 4096).await?;
    let result = publish(Captured { head: db.cut(), observation });
    drop(guard);
    Ok(result)
}

impl PublicationSource for dyn Source + '_ {
    async fn with_capture<T>(
        &self, request: Request, publish: impl FnOnce(Captured) -> T,
    ) -> Result<T, Refusal> {
        capture(self, request, publish).await
    }
}

impl PublicationSource for LocalDatabase {
    async fn with_capture<T>(
        &self, request: Request, publish: impl FnOnce(Captured) -> T,
    ) -> Result<T, Refusal> {
        capture(self, request, publish).await
    }
}

#[cfg(feature = "test-support")]
pub async fn reference_observation(
    db: &MemoryDatabase, request: observation::Request,
) -> Result<observation::Observation, Refusal> {
    capture(&Member(db, None), request, |sample| sample.observation).await
}

pub async fn baseline_tracking(
    owner: &dyn Source, relations: Vec<Relation>, dependencies: BTreeSet<[u8; 32]>,
) -> Result<Export<'_, Baseline>, Refusal> {
    let db = owner.snapshot().map_err(|_| Refusal::InvalidHistory)?;
    let capture = LocalCapture { db: &db, frontier: frontier(owner, &db) };
    let (tip, records) = observation::baseline_tracking(&capture, relations, dependencies, MAX_BYTES).await?;
    Ok(Export { _owner: owner, tip, records, _held: hold(owner, &db)? })
}

/// Only a missing or invalidated predecessor permits an automatic reset.
/// Malformed history, authorization loss and read failures remain errors.
pub async fn resume<'a>(owner: &'a dyn Source, prior: &SourceTip, through: u64) -> Result<Continuation<'a>, Refusal> {
    let db = owner.snapshot().map_err(|_| Refusal::InvalidHistory)?;
    let _guard = hold(owner, &db)?;
    use rtdb_typed::replication::Continuation as Plan;
    let capture = LocalCapture { db: &db, frontier: frontier(owner, &db) };
    Ok(match observation::resume(&capture, prior, through, MAX_BYTES, 4096).await? {
        Plan::Current(tip) => Continuation::Current(Export { _owner: owner, tip, records: (), _held: _guard }),
        Plan::Changes((tip, records)) => Continuation::Changes(Export { _owner: owner, tip, records, _held: _guard }),
        Plan::Invalidated { closed } => Continuation::Invalidated { closed },
        Plan::Collected { floor } => Continuation::Collected { floor },
        Plan::Replaced => Continuation::Replaced,
        Plan::BudgetExceeded { through } => Continuation::BudgetExceeded { through },
    })
}

/// An archive that requires an exact contiguous suffix cannot substitute a baseline.
pub async fn suffix<'a>(owner: &'a dyn Source, prior: &SourceTip, through: u64) -> Result<Export<'a, Vec<Turn>>, Refusal> {
    match resume(owner, prior, through).await? {
        Continuation::Changes(export) => Ok(export),
        Continuation::Collected { .. } => Err(Refusal::OutsideArchive),
        Continuation::BudgetExceeded { .. } => Err(Refusal::TooLarge),
        Continuation::Invalidated { .. } | Continuation::Current(_) | Continuation::Replaced => Err(Refusal::InvalidHistory),
    }
}
