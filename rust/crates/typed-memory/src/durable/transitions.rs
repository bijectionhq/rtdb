//! Exact owner-side export under a local keeper generation.
use std::{collections::BTreeSet, io};
use {rtdb_value::coord::TimedCut, rtdb_domain::scope::ScopeFilter};
use rtdb_typed_model::{filter::Keyset, query::{Answer, Query}, replication::{observation::{self, Capture}, Frontier}};
pub use rtdb_typed_model::replication::observation::{
    continues, decode, decode_record, relation, unit_id, Advancement, Baseline, Captured, Edit, Observation,
    PublicationSource, Record, Request, Turn,
};
pub use rtdb_history::archive::{Relation, SourceTip};
pub use rtdb_typed_model::model::{Row as TypedRow, TableDef, TableName};

use rtdb_derivation::archive::{MAX_BYTES, Refusal};
use rtdb_journal::AnswerGuard;
use super::LocalDatabase;
use crate::memory::MemoryDatabase;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod transitions_w34_step;

use transitions_w34_step::{self as step, Fault, Planned};

/// The fault of a step as the archive's own refusal.
fn refusal(fault: Fault) -> Refusal {
    match fault {
        Fault::InvalidHistory => Refusal::InvalidHistory,
        Fault::OutsideArchive => Refusal::OutsideArchive,
        Fault::TooLarge => Refusal::TooLarge,
    }
}

/// A live, trusted owner. The holder must exclude writer movement through
/// release, either by borrow plus guard, or an enclosing family observation.
pub trait Source: private::Sealed + Sync {
    fn snapshot(&self) -> io::Result<MemoryDatabase>;
    fn guard_cut(&self) -> io::Result<(TimedCut, Option<AnswerGuard>)>;
    fn incarnation(&self) -> Option<[u8; 16]>;
    /// Read only the identity and the closure revision. A member can lend
    /// these directly without forking an entire snapshot for each poll.
    fn custody_stamp(&self) -> io::Result<(TimedCut, [u8; 32], [u8; 32])> {
        let db = self.snapshot()?;
        Ok((db.cut(), db.local_writer().public, db.closure_index().revision()))
    }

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
    fn custody_stamp(&self) -> io::Result<(TimedCut, [u8; 32], [u8; 32])> {
        Ok((self.0.cut(), self.0.local_writer().public, self.0.closure_index().revision()))
    }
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

pub type Continuation<'a> = rtdb_typed_model::replication::Continuation<Export<'a, ()>, Export<'a, Vec<Turn>>>;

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

fn frontier(owner: &dyn Source, db: &MemoryDatabase) -> rtdb_typed_model::replication::Frontier {
    let head = db.cut().basis;
    rtdb_typed_model::replication::Frontier {
        database: head.database_id(), writer: db.local_writer().public, incarnation: owner.incarnation(),
        head: head.position(), floor: db.retained_floor().0,
    }
}

fn hold(owner: &dyn Source, db: &MemoryDatabase) -> Result<Option<AnswerGuard>, Refusal> {
    let (cut, guard) = step::owned(owner.guard_cut()).map_err(refusal)?;
    step::guarded(cut == db.cut(), guard).map_err(refusal)
}

/// For the installation's custody owner only. A durable source must
/// match the original keeper store, including across writer replacement.
/// Do not export the database-wide set to a scoped subscriber.
pub fn with_closures<T>(
    owner: &dyn Source, prior: &SourceTip, publish: impl FnOnce(u64, BTreeSet<[u8; 32]>) -> T,
) -> Result<T, Refusal> {
    with_index(owner, prior, |at, index| publish(at, index.affected(&prior.dependencies)))
}

fn with_index<T>(
    owner: &dyn Source, prior: &SourceTip,
    publish: impl FnOnce(u64, rtdb_derivation::closure::Index) -> T,
) -> Result<T, Refusal> {
    let db = step::owned(owner.snapshot()).map_err(refusal)?;
    let observed = frontier(owner, &db);
    let _guard = hold(owner, &db)?;
    observed.admit_custody(prior, |position| db.transition_ancestry(position))?;
    Ok(publish(observed.head, db.closure_index()))
}

fn standing<T>(owner: &dyn Source, publish: impl FnOnce(TimedCut) -> T) -> Result<T, Refusal> {
    let (head, _guard) = step::owned(owner.guard_cut()).map_err(refusal)?;
    Ok(publish(head))
}

impl rtdb_derivation::closure::Source for dyn Source + '_ {
    fn with_standing<T>(&self, publish: impl FnOnce() -> T) -> Result<T, Refusal> {
        standing(self, |_| publish())
    }

    fn with_closure_index<T>(
        &self, prior: &SourceTip, publish: impl FnOnce(u64, rtdb_derivation::closure::Index) -> T,
    ) -> Result<T, Refusal> {
        with_index(self, prior, publish)
    }

    fn with_closures<T>(
        &self, prior: &SourceTip, publish: impl FnOnce(u64, BTreeSet<[u8; 32]>) -> T,
    ) -> Result<T, Refusal> {
        with_closures(self, prior, publish)
    }
}

impl rtdb_derivation::closure::Source for LocalDatabase {
    fn with_standing<T>(&self, publish: impl FnOnce() -> T) -> Result<T, Refusal> {
        standing(self, |_| publish())
    }

    fn with_closure_index<T>(
        &self, prior: &SourceTip, publish: impl FnOnce(u64, rtdb_derivation::closure::Index) -> T,
    ) -> Result<T, Refusal> {
        with_index(self, prior, publish)
    }

    fn with_closures<T>(
        &self, prior: &SourceTip, publish: impl FnOnce(u64, BTreeSet<[u8; 32]>) -> T,
    ) -> Result<T, Refusal> {
        with_closures(self, prior, publish)
    }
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
    fn closure_revision(&self) -> [u8; 32] { self.db.closure_index().revision() }
    fn closed(&self, dependencies: &BTreeSet<[u8; 32]>) -> Result<BTreeSet<[u8; 32]>, Refusal> {
        Ok(self.db.closure_index().affected(dependencies))
    }
    async fn ancestry(&self, position: u64) -> Result<Option<[u8; 32]>, Refusal> {
        Ok(self.db.transition_ancestry(position))
    }
    async fn stamp(&self, position: u64) -> Result<TimedCut, Refusal> {
        step::stamped(self.db.retained_stamp(position)).map_err(refusal)
    }
    async fn describe(&self, table: &TableName, position: u64) -> Result<TableDef, Refusal> {
        step::owned(self.db.place_relation_at(table, position).cloned()).map_err(refusal)
    }
    fn changed_addresses(&self, table: &TableName, place: &[u8], position: u64) -> Option<BTreeSet<Vec<u8>>> {
        self.db.changed_addresses(table, place, position)
    }
    async fn read(&self, position: u64, request: Query, scope: &ScopeFilter)
        -> Result<(Vec<TypedRow>, Option<Keyset>), Refusal> {
        let at = self.stamp(position).await?;
        let db = self.db;
        let read = step::owned(db.read(&[request], Some(position), scope, 64 << 20, at.system_time, None).await).map_err(refusal)?;
        let at_cut = step::owned(db.admit_read(&read)).map_err(refusal)?.cut() == at;
        let page = read.result.answers.into_iter().next().and_then(|answer| match answer.answer {
            Answer::Rows { rows, resume } => Some((rows, resume)),
            _ => None,
        });
        let (rows, resume) = step::answered(at_cut, page).map_err(refusal)?;
        Ok((rows.into_iter().map(|(row, _)| row).collect(), resume))
    }
}

/// An owner can consume the same request as the hosted writer while keeping
/// its publication guard until the callback has taken custody.
async fn capture<T>(
    owner: &dyn Source, request: Request, publish: impl FnOnce(Captured) -> T,
) -> Result<T, Refusal> {
    if matches!(request, Request::Standing) {
        return standing(owner, |head| publish(Captured { head, observation: Observation::Standing }));
    }
    let db = step::owned(owner.snapshot()).map_err(refusal)?;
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
    let db = step::owned(owner.snapshot()).map_err(refusal)?;
    let capture = LocalCapture { db: &db, frontier: frontier(owner, &db) };
    let (tip, records) = observation::baseline_tracking(&capture, relations, dependencies, MAX_BYTES).await?;
    Ok(Export { _owner: owner, tip, records, _held: hold(owner, &db)? })
}

/// Only a missing or invalidated predecessor permits an automatic reset.
/// Malformed history, authorization loss and read failures remain errors.
pub async fn resume<'a>(owner: &'a dyn Source, prior: &SourceTip, through: u64) -> Result<Continuation<'a>, Refusal> {
    let db = step::owned(owner.snapshot()).map_err(refusal)?;
    let _guard = hold(owner, &db)?;
    use rtdb_typed_model::replication::Continuation as Plan;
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
    let planned = match resume(owner, prior, through).await? {
        Continuation::Changes(export) => Planned::Changes(export),
        Continuation::Collected { .. } => Planned::Collected,
        Continuation::BudgetExceeded { .. } => Planned::OverBudget,
        Continuation::Invalidated { .. } | Continuation::Current(_) | Continuation::Replaced => Planned::NoSuffix,
    };
    step::exact_suffix(planned).map_err(refusal)
}
