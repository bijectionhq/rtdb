use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};

use parking_lot::Mutex;
use {crate::{Age, Cuts, Dropped, Edges, IoPermit, LocalId, Position, Proposal, ReadOutcome, RootError, RootId, RootTable, Target}, rtdb_budget::kernel::DatabaseId};
use {rtdb_value::{error::Anomaly, coord::Version}, rtdb_budget::kernel::Cut, rtdb_columnar::object_keys::legacy_database_id};
use uuid::Uuid;

use rtdb_store::error::{Error, Result};
use rtdb_unit_store::{IoRegion, ObjectStore, allocation::ObjectAllocator, io_region::RootReadAuthority, ledger::CasOutcome};

use super::{
    allocate::AllocationWriter,
    ReclamationLedger,
    authenticated::{SessionWrite, refused as refusal},
    trace::{LocalChange, observe_local},
};

/// The process-local slots protected by one session's committed ledger coverage.
pub struct SessionRoots {
    names: Arc<ObjectAllocator>,
    ledger: Arc<ReclamationLedger>,
    table: Mutex<RootTable>,
    pending: tokio::sync::Mutex<Option<PendingCoverage>>,
}

struct PendingCoverage {
    proposal: Proposal,
    unconfirmed_revision: Option<u64>,
}

/// The result of trying to publish and adopt session coverage.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CoverageUpdate {
    Adopted,
    Conflict,
}

/// A single-use process registration that survives an uncertain initial CAS.
/// An uncertain reply can leave durable coverage for the session lifecycle owner to resolve.
pub struct SessionRegistration {
    ledger: Arc<ReclamationLedger>,
    names: Arc<ObjectAllocator>,
    first: Position,
    initial_root: Option<RootId>,
}

impl SessionRegistration {
    pub fn new(ledger: Arc<ReclamationLedger>, first: Position) -> Self {
        Self {
            ledger,
            names: Arc::new(ObjectAllocator::fresh()),
            first,
            initial_root: Some(RootId(Uuid::new_v4().as_u128())),
        }
    }

    /// Reads back the initial suffix before issuing the sole process table for this session.
    /// A retry uses the original session and root identifiers.
    /// A new registration uses edge suppliers captured at the supplied applied head.
    pub async fn register(
        &mut self,
        applied_head: Position,
        edges: &(dyn Edges + Sync),
    ) -> rtdb_value::error::Result<Arc<SessionRoots>> {
        let root = self.initial_root.ok_or_else(|| {
            Anomaly::fault(
                "rtdb.storage/reclaim-session-registered",
                "The process registration has already issued its root table",
            )
        })?;
        let session = legacy_database_id(self.names.database_id());
        let target = Target {
            cuts: Some(Cuts::suffix(self.first)),
            ..Target::default()
        };
        let mut snapshot = self.ledger.read().await?;
        if !snapshot.has_session_root(session, root, &target) {
            if snapshot.state().head() != applied_head {
                return Err(Anomaly::new(
                    rtdb_value::error::AnomalyCategory::Conflict,
                    "rtdb.storage/reclaim-session-head",
                    "The session requires an edge snapshot at the ledger head",
                ));
            }
            match snapshot
                .register_session(session, root, target, edges)
                .await?
            {
                CasOutcome::Committed { .. } => snapshot = self.ledger.read().await?,
                CasOutcome::Conflict => {
                    return Err(Anomaly::new(
                        rtdb_value::error::AnomalyCategory::Conflict,
                        "rtdb.storage/reclaim-session-conflict",
                        "The ledger changed while registering the process session",
                    ));
                }
            }
        }
        let table = RootTable::new(session, self.first, snapshot.state()).map_err(refused)?;
        self.initial_root = None;
        Ok(Arc::new(SessionRoots {
            names: Arc::clone(&self.names),
            ledger: self.ledger.clone(),
            table: Mutex::new(table),
            pending: tokio::sync::Mutex::new(None),
        }))
    }
}

impl SessionRoots {
    /// Identifies this process in the ledger for the session owner.
    pub fn session(&self) -> DatabaseId {
        legacy_database_id(self.names.database_id())
    }

    /// Shares the registered producer and sequence across this session's allocation writers.
    /// The caller supplies the object store for the same database storage and keeps session coverage through publication or abandonment.
    /// The session owner drains admitted writes before ending its producer.
    pub fn allocations(&self, objects: Arc<dyn ObjectStore>) -> AllocationWriter {
        AllocationWriter::for_registered_names(
            Arc::clone(&self.ledger),
            objects,
            Arc::clone(&self.names),
        )
    }

    /// Admits a view at an acknowledged cut or asks the session owner for an exact root.
    pub fn admit(
        self: &Arc<Self>,
        cut: Position,
        at: Age,
    ) -> std::result::Result<Arc<ReadRoot>, RootError> {
        let mut table = self.table.lock();
        let local = table.admit(cut, at)?;
        observe_local(self.ledger.database(), local, LocalChange::Admit { cut });
        Ok(Arc::new(ReadRoot {
            session: self.clone(),
            local,
            cut,
            closed: AtomicBool::new(false),
        }))
    }

    /// Publishes a proposal from this table and adopts its fresh ledger read-back.
    /// A retry resolves pending coverage before taking any new head or exact-cut request.
    /// During a pending proposal, admissions use the intersection of old and proposed coverage.
    /// The caller supplies the edge snapshot at `head` for a new ledger write.
    pub async fn refresh(
        &self,
        head: Position,
        now: Age,
        escalation_age: Age,
        exact: Option<Position>,
        edges: &(dyn Edges + Sync),
    ) -> rtdb_value::error::Result<CoverageUpdate> {
        let mut pending = self.pending.lock().await;
        if pending.is_none() {
            let mut table = self.table.lock();
            let proposal = match exact {
                Some(cut) => table.propose_exact(head, now, escalation_age, cut),
                None => table.propose(head, now, escalation_age),
            }
            .map_err(refused)?;
            *pending = Some(PendingCoverage {
                proposal,
                unconfirmed_revision: None,
            });
        }
        let attempt = pending
            .as_mut()
            .expect("there is a pending coverage proposal");
        let targets = attempt.proposal.targets().collect::<Vec<_>>();
        let mut snapshot = self.ledger.read().await?;
        if !snapshot.has_session_coverage(self.session(), &targets) {
            if snapshot.state().head() != head {
                return Ok(CoverageUpdate::Conflict);
            }
            let earlier = attempt.unconfirmed_revision;
            attempt.unconfirmed_revision = Some(earlier.map_or(snapshot.revision(), |revision| {
                revision.max(snapshot.revision())
            }));
            let result = snapshot
                .replace_session(self.session(), edges, &targets)
                .await?;
            attempt.unconfirmed_revision = earlier;
            match result {
                SessionWrite::Written(CasOutcome::Conflict) => return Ok(CoverageUpdate::Conflict),
                SessionWrite::Written(CasOutcome::Committed { .. }) => {
                    snapshot = self.ledger.read().await?
                }
                SessionWrite::Refused(error) => {
                    snapshot = self.ledger.read().await?;
                    if !snapshot.has_session_coverage(self.session(), &targets) {
                        if earlier.is_some_and(|old| snapshot.revision() <= old) {
                            // Fence an earlier cancelled or ambiguous CAS before reopening old-only admissions.
                            if snapshot.fence_session_attempt(self.session()).await?
                                == CasOutcome::Conflict
                            {
                                return Ok(CoverageUpdate::Conflict);
                            }
                            snapshot = self.ledger.read().await?;
                        }
                        self.table
                            .lock()
                            .discard_pending(&attempt.proposal, snapshot.state())
                            .map_err(refused)?;
                        *pending = None;
                        return Err(refusal(error));
                    }
                }
            }
        }
        self.table
            .lock()
            .adopt(&attempt.proposal, snapshot.state())
            .map_err(refused)?;
        *pending = None;
        Ok(CoverageUpdate::Adopted)
    }

    /// The process owner renews this session while it holds a local view or draining permit.
    pub async fn renew(&self) -> rtdb_value::error::Result<Option<CasOutcome>> {
        if !self.holds_local() {
            return Ok(None);
        }
        let snapshot = self.ledger.read().await?;
        snapshot.renew_session(self.session()).await.map(Some)
    }

    /// Reports whether a local view or draining operation still needs session coverage.
    pub fn holds_local(&self) -> bool {
        self.table.lock().holds_local()
    }
}

fn refused(error: RootError) -> Anomaly {
    Anomaly::new(
        rtdb_value::error::AnomalyCategory::Conflict,
        "rtdb.storage/reclaim-session-refused",
        format!("The read root table refused the coverage change: {error:?}"),
    )
}

/// A process-local reference whose cut is protected until admitted work drains.
pub struct ReadRoot {
    session: Arc<SessionRoots>,
    local: LocalId,
    cut: Position,
    closed: AtomicBool,
}

impl ReadRoot {
    /// Classifies a missing provider object at this cut using the latest authenticated ledger revision.
    /// The caller invokes this after the protected provider operation reports absence.
    pub async fn classify_missing(&self) -> rtdb_value::error::Result<ReadOutcome> {
        let snapshot = IoRegion::without_read_authority(self.session.ledger.read()).await?;
        Ok(crate::classify_session(
            snapshot.state(),
            self.session.session(),
            self.cut,
        ))
    }

    /// Stops admitting reads and releases this slot when provider work drains.
    pub fn close(&self) {
        let mut table = self.session.table.lock();
        if self.closed.swap(true, Ordering::Relaxed) {
            return;
        }
        let result = table.drop_local(self.local);
        let database = self.session.ledger.database();
        observe_local(database, self.local, LocalChange::Close);
        if result == Dropped::Dropped {
            observe_local(database, self.local, LocalChange::Drop);
        }
    }

    /// Pins this slot for work on the supplied catalog cut.
    /// The caller obtains the cut from the authenticated catalog and retains the permit through the work.
    pub fn begin_io_for(&self, expected: Cut) -> Result<Arc<RootIo>> {
        let held = Cut {
            database_id: self.session.ledger.database(),
            through: Version(self.cut),
        };
        if held != expected {
            return Err(Error::Closed(
                "The held view does not cover this catalog cut".into(),
            ));
        }
        self.begin_io()
    }

    fn begin_io(&self) -> Result<Arc<RootIo>> {
        let mut table = self.session.table.lock();
        let permit = table.begin_io(self.local).map_err(|error| {
            Error::Closed(format!("The held view cannot admit more I/O: {error:?}"))
        })?;
        observe_local(
            self.session.ledger.database(),
            self.local,
            LocalChange::Begin,
        );
        Ok(Arc::new(RootIo {
            session: self.session.clone(),
            permit: Some(permit),
        }))
    }
}

impl RootReadAuthority for ReadRoot {
    fn begin_io(&self) -> Result<Arc<dyn Send + Sync>> {
        Ok(self.begin_io()?)
    }
}

impl Drop for ReadRoot {
    fn drop(&mut self) {
        self.close();
    }
}

/// An admitted operation that keeps its local root protected until the last permit drops.
pub struct RootIo {
    session: Arc<SessionRoots>,
    permit: Option<IoPermit>,
}

impl Drop for RootIo {
    fn drop(&mut self) {
        let permit = self.permit.take().expect("I/O permit is finished once");
        let mut table = self.session.table.lock();
        let local = permit.local_id();
        let database = self.session.ledger.database();
        let dropped = table
            .finish_io(permit)
            .expect("The I/O slot stays live until its permit finishes");
        observe_local(database, local, LocalChange::Drain);
        if let Some(local) = dropped {
            table.drop_local(local);
            observe_local(database, local, LocalChange::Drop);
        }
    }
}
