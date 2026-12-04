use rtdb_fold::OwnedRelationFold;
mod owned_paths;
pub use owned_paths::{HeldSpatialNearest, HeldSpatialProbe, HeldSpatialRange, OwnedPathReader};
mod owned_rows;
pub use owned_rows::{OwnedRowReader, OwnedValidHistory};
mod historical_owned_read;
mod hosted_control;
pub use hosted_control::{AssertionFenceStatus, CurrentAssertionFamilyRead, OriginalAssertionFamilyReader, RetiredOriginalFamilyRead, RetiredOriginalFamilySource, RootCatalogRead};
mod hosted_observation;
#[cfg(test)]
mod quarantine_tests;
mod transaction_evidence;
mod funded_mutation_clock;
pub use funded_mutation_clock::{FundedMutationClock, MAX_FUNDED_MUTATION_CLOCK_TOKEN_BYTES};
mod durable_range;
pub use durable_range::{DurableRange, MAX_DURABLE_RANGE_BYTES};
pub use hosted_observation::{AppliedOwnedPoint, AppliedReadConfirmation, AppliedReadFloor};
mod owned_changes;
mod owned_usage;
pub use owned_usage::OwnedStorageUsage;
mod owned_identities;
mod owned_unique;
pub use owned_identities::{OwnedIdentityArrowPage, OwnedIdentityPage, OwnedIdentityPageOutput};
pub use owned_changes::{ChangeEdgeOrder, OwnedChangeEdge, archived_changes_at_cut, archived_path_touch_at_cut, archived_versions_at_cut, ExpiryCandidate, ExpiryCandidatePage, OwnedChangeCommit, OwnedMergedChanges, OwnedPublicationLookup, OwnedRelationChanges, OwnedWorldVersionRead, OWNED_MERGED_CHANGE_RELATIONS};
pub use owned_changes::{TypedExpiryCandidate, TypedExpiryCandidatePage};

use rtdb_types::StructFields;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Weak};
use std::time::Duration;

use async_trait::async_trait;
use rtdb_columnar::{EntityIdRef, MemoryBudget, read_value};
use rtdb_format::basis::decode_tx_basis;
use rtdb_plan::CatalogUsers;
use rtdb_observe::CatalogMetrics;
use rtdb_query::{CatalogSnapshot, DatabaseSnapshot, PreparedQuery, QueryContext, QueryCursor};
use rtdb_tx::{ScheduledOperation, SubmitOptions, SubmittedTx, TransactionAuthorization, TransactionResult, TxOp};
use rtdb_types::{Anomaly, AnomalyCategory, AnomalyKind, EntityId, Interval, LogicalType, Result, TimeBasis, Timestamp, TransactionKey, TxBasis, TxId, Value, rtdb_v1::At};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot};
use tokio_util::sync::CancellationToken;

use crate::{AwaitAuthority, Clock, Database, DatabaseAccess, DatabaseCatalog, NodeOptions, QueryBasis, Session, SessionIdentity, SessionService, SystemClock,
    catalog::CatalogCommand, database::DatabaseFactory, placed_receipts::{invalid_token, is_placed_token}, statement::prepare_query};


#[derive(Clone)]
pub struct NodeServices {
    pub transaction_authorization: Arc<dyn TransactionAuthorization>,
    pub clock: Arc<dyn Clock>,
    pub decision_clock: Option<Arc<dyn rtdb_tx::DecisionClock>>,
    pub catalog_users: Arc<dyn CatalogUsers>,
    pub catalog_metrics: Arc<dyn CatalogMetrics>,
    pub execution_observer: Option<Arc<dyn rtdb_observe::ExecutionObserver>>,
    pub tracer: Option<Arc<dyn rtdb_observe::Tracer>>,
    pub world_constraints: Option<Arc<dyn rtdb_tx::WorldConstraintArchive>>,
    /// Splits a placed database's large scans into fragments other nodes read; absent, every scan reads its tries here.
    pub scan_fragmenter: Option<Arc<dyn rtdb_query::ScanFragmenter>>,
    /// The kinds of derived artefact the node's databases build; resolved writes record their events' origins when one reads
    /// entity history.
    pub artefact_kinds: Vec<Arc<dyn rtdb_index::artefact::ArtefactKind>>,
    /// Consulted by every scan before it opens, unless `NodeOptions::scan_acceleration` is off.
    pub scan_accelerators: Vec<Arc<dyn rtdb_query::ScanAccelerator>>,
}

pub(crate) struct HostedSourceReceipt {
    pub(crate) history: String,
    pub(crate) applied: Option<TransactionKey>,
}
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum SearchFileFormat {
    #[default]
    Paged,
    Tree,
    Packed,
    Logical,
}

/// The derived artefacts a node builds by default: search in `format`, spatial, vector and ordered indexes, and entity
/// history when any of them reads it.
pub fn default_artefact_kinds(format: SearchFileFormat) -> Vec<Arc<dyn rtdb_index::artefact::ArtefactKind>> {
    let mut kinds: Vec<Arc<dyn rtdb_index::artefact::ArtefactKind>> = default_search(format).artefact_kinds.into_iter().chain([
        Arc::new(rtdb_spatial::SpatialArtefacts) as Arc<dyn rtdb_index::artefact::ArtefactKind>,
        Arc::new(rtdb_vector::VectorArtefacts) as Arc<dyn rtdb_index::artefact::ArtefactKind>,
        Arc::new(rtdb_ordered_index::OrderedIndexArtefacts) as Arc<dyn rtdb_index::artefact::ArtefactKind>,
    ]).collect();
    if kinds.iter().any(|kind| kind.enables_event_history()) {
        kinds.push(Arc::new(rtdb_maintenance::EntityHistoryArtefacts));
    }
    kinds
}

fn default_search(_format: SearchFileFormat) -> SearchServices {
    #[cfg(feature = "search")] {
        let bytes = 256 << 20;
        let runtime = match _format {
            SearchFileFormat::Paged => rtdb_search::SearchRuntime::new(bytes),
            SearchFileFormat::Tree => rtdb_search::SearchRuntime::with_tree_files(bytes),
            SearchFileFormat::Packed => rtdb_search::SearchRuntime::with_search_packs(bytes),
            SearchFileFormat::Logical => rtdb_search::SearchRuntime::with_logical_search(bytes),
        };
        SearchServices { artefact_kinds: vec![runtime.artefacts()], scan_accelerators: vec![runtime.accelerator()] }
    }
    #[cfg(not(feature = "search"))] { SearchServices { artefact_kinds: Vec::new(), scan_accelerators: Vec::new() } }
}
struct SearchServices { artefact_kinds: Vec<Arc<dyn rtdb_index::artefact::ArtefactKind>>, scan_accelerators: Vec<Arc<dyn rtdb_query::ScanAccelerator>> }
impl NodeServices {
    pub fn local(authorization: Arc<dyn TransactionAuthorization>, users: Arc<dyn CatalogUsers>, metrics: Arc<dyn CatalogMetrics>) -> Self {
        Self::local_with_search_format(authorization, users, metrics, SearchFileFormat::default())
    }

    pub fn local_with_search_format(authorization: Arc<dyn TransactionAuthorization>,
        users: Arc<dyn CatalogUsers>, metrics: Arc<dyn CatalogMetrics>, format: SearchFileFormat) -> Self {
        let search = default_search(format);
        Self { transaction_authorization: authorization, clock: Arc::new(SystemClock), catalog_users: users, catalog_metrics: metrics, execution_observer: None, tracer: None,
            decision_clock: None, world_constraints: None, scan_fragmenter: None,
            artefact_kinds: search.artefact_kinds.into_iter().chain([
                Arc::new(rtdb_spatial::SpatialArtefacts) as Arc<dyn rtdb_index::artefact::ArtefactKind>,
                Arc::new(rtdb_vector::VectorArtefacts) as Arc<dyn rtdb_index::artefact::ArtefactKind>,
            ]).collect(),
            scan_accelerators: search.scan_accelerators.into_iter()
                .chain([Arc::new(rtdb_vector::VectorAccelerator::default()) as Arc<dyn rtdb_query::ScanAccelerator>]).collect() }
    }
}

#[derive(Clone, Copy)]
enum CatalogReadCut<'a> {
    Current,
    CurrentWriter,
    Single,
    Reserved(TransactionKey),
    HostedApplied {
        minimum: TransactionKey,
        history: uuid::Uuid,
        memory: &'a Arc<MemoryBudget>,
    },
}

enum OwnedReadBasis<'a> {
    ClockReservation,
    Fresh { deployment: uuid::Uuid, required: Option<&'a AppliedReadFloor> },
    Applied { floor: &'a AppliedReadFloor },
}

fn covers_transaction(selected: TransactionKey, floor: TransactionKey) -> bool {
    selected == floor
        || (selected.tx_id > floor.tx_id && selected.system_time >= floor.system_time)
}



/// The node's run, which ends once, when the node shuts down or closes.
/// `closed` answers the per-request check without taking the cancellation token's lock, which every session would share.
struct NodeRun {
    token: CancellationToken,
    /// Children of `token` that query contexts take their owner cancellation from, spread over threads so that opening and
    /// dropping contexts does not serialize on `token` itself.
    owners: Box<[CancellationToken]>,
    closed: std::sync::atomic::AtomicBool,
}

const QUERY_OWNER_SHARDS: usize = 16;
static NEXT_QUERY_OWNER: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

impl NodeRun {
    fn new() -> Self {
        let token = CancellationToken::new();
        let owners = (0..QUERY_OWNER_SHARDS).map(|_| token.child_token()).collect();
        Self { token, owners, closed: Default::default() }
    }

    /// Cancelled exactly when `token` is.
    fn query_owner(&self) -> &CancellationToken {
        thread_local! { static SHARD: usize = NEXT_QUERY_OWNER.fetch_add(1, std::sync::atomic::Ordering::Relaxed); }
        &self.owners[SHARD.with(|shard| *shard) % self.owners.len()]
    }

    fn end(&self) {
        self.closed.store(true, std::sync::atomic::Ordering::Release);
        self.token.cancel();
    }

    fn ended(&self) -> bool { self.closed.load(std::sync::atomic::Ordering::Acquire) }
}

#[derive(Clone)]
pub struct Node {
    catalog: Arc<DatabaseCatalog>,
    factory: Arc<DatabaseFactory>,
    commands: mpsc::Sender<CatalogCommand>,
    run: Arc<NodeRun>,
    pub(crate) runtime: Arc<crate::runtime::RuntimeProviders>,
    scan_fragmenter: Option<Arc<dyn rtdb_query::ScanFragmenter>>,
    placement_slots: Arc<Semaphore>,
    shared_plans: Arc<rtdb_query::SharedPlans>,
}

pub struct NodeDriver {
    node: Node,
    commands: mpsc::Receiver<CatalogCommand>,
}

pub struct PlacedOpenPermit(OwnedSemaphorePermit);

const MAXIMUM_PLACED_OPENS: usize = 8;
/// How long an owned read stays valid, and so how long the witness it issues vouches for its catalog. A constant of the
/// owned-read exchange, not a tuning knob: a writer that needs longer opens a new read. A witness must not outlive the
/// garbage window that retains its catalog's files, nor the default-erasure grant that keeps a prior generation
/// readable; both derive from that window, and the read clamps its lifetime to it.
const OWNED_READ_LIFETIME: Duration = Duration::from_secs(60);

impl Node {
    /// The provider observes current catalog generations and keeps no node or database alive between samples.
    pub fn metrics_provider(&self) -> Result<Arc<dyn CatalogMetrics>> {
        Ok(Arc::new(crate::metrics::NodeMetrics::new(
            Arc::downgrade(&self.catalog), Arc::downgrade(&self.factory), Arc::downgrade(&self.shared_plans), Arc::clone(self.memory()),
        )?))
    }
    pub fn execution_observer(&self) -> Option<Arc<dyn rtdb_observe::ExecutionObserver>> { self.factory.execution_observer.clone() }
    pub fn tracer(&self) -> Option<Arc<dyn rtdb_observe::Tracer>> { self.factory.tracer.clone() }
    /// Opens persisted catalogs and returns their unstarted owner.
    /// Run the driver once, then request shutdown and await it before releasing the node's resources.
    pub async fn open(options: NodeOptions, services: NodeServices) -> Result<(Self, NodeDriver)> {
        let memory = MemoryBudget::new(options.execution_memory_bytes);
        Self::open_with_memory(options, services, memory).await
    }
    /// Authentication, source factories and the node may share this execution allocation ceiling.
    /// The budget limit must equal `options.execution_memory_bytes`.
    pub async fn open_with_memory(mut options: NodeOptions, mut services: NodeServices, memory: Arc<MemoryBudget>) -> Result<(Self, NodeDriver)> {
        if memory.limit_bytes() != options.execution_memory_bytes { return Err(Anomaly::incorrect("rtdb.node/invalid-memory-budget", "Node options and supplied execution budget have different limits")); }
        if options.command_capacity == 0 || options.execution_memory_bytes == 0 {
            return Err(Anomaly::incorrect("rtdb.node/invalid-options", "Node capacities must be positive"));
        }
        options.default_timezone = rtdb_expr::normalize_timezone(&options.default_timezone)?;
        rtdb_expr::host_defaults();
        let catalog = DatabaseCatalog::new();
        let scan_fragmenter = services.scan_fragmenter.clone();
        services.scan_accelerators.insert(0, Arc::new(rtdb_ordered_index::OrderedIndexAccelerator));
        let write_event_origins = services.artefact_kinds.iter().any(|kind| kind.enables_event_history());
        let factory = Arc::new(DatabaseFactory { query_memory: memory.scope(), memory,
            authorization: services.transaction_authorization, execution_observer: services.execution_observer, tracer: services.tracer,
            world_constraints: services.world_constraints, clock: services.clock, decision_clock: services.decision_clock, write_event_origins,
            accelerators: Arc::from(if options.scan_acceleration { services.scan_accelerators } else { Vec::new() }), options });
        let (commands, receiver) = mpsc::channel(factory.options.command_capacity);
        let placement_slots = Arc::new(Semaphore::new(MAXIMUM_PLACED_OPENS));
        let shared_plans = Arc::new(rtdb_query::SharedPlans::new(&factory.memory));
        let run = Arc::new(NodeRun::new());
        let runtime = Arc::new(crate::runtime::RuntimeProviders { users: services.catalog_users, metrics: services.catalog_metrics,
            catalog: Arc::clone(&catalog), factory: Arc::clone(&factory), owner: run.token.clone() });
        let node = Self { catalog, factory, commands, run, runtime, scan_fragmenter, placement_slots, shared_plans };
        Ok((node.clone(), NodeDriver { node, commands: receiver }))
    }
    pub fn catalog(&self) -> &Arc<DatabaseCatalog> { &self.catalog }
    pub fn memory(&self) -> &Arc<MemoryBudget> { &self.factory.memory }
    /// The budget a query or a result stream reserves from, as the node's query options shape it.
    pub fn query_memory(&self) -> Arc<MemoryBudget> { Arc::clone(&self.factory.query_memory) }
    /// The budget a query reserves from when its session reserves from `memory`.
    fn query_memory_for(&self, memory: &Arc<MemoryBudget>) -> Arc<MemoryBudget> {
        if Arc::ptr_eq(memory, &self.factory.memory) { self.query_memory() } else { Arc::clone(memory) }
    }
    pub fn hold_active_call(&self, _database: &Database) -> Option<Box<dyn Send + Sync>> {
        None
    }
    pub async fn receiver_time(&self) -> Result<Timestamp> {
        match &self.factory.decision_clock {
            Some(clock) => Ok(clock.observe().await?.instant),
            None => Ok(self.now()),
        }
    }

    pub fn funded_offer_clock(&self) -> Option<Arc<dyn rtdb_tx::DecisionClock>> {
        self.factory.decision_clock.as_ref().filter(|clock| clock.supports_funded_offers()).cloned()
    }

    pub fn now(&self) -> Timestamp { self.factory.clock.now() }
    /// Captures the query clock without narrowing to the durable timestamp unit.
    pub fn query_instant(&self) -> rtdb_java_date::Instant { self.factory.clock.query_instant() }
    pub fn shutdown(&self) { self.run.end(); }
    pub fn cancellation(&self) -> &CancellationToken { &self.run.token }
    fn ensure_open(&self) -> Result<()> { if self.run.ended() { Err(closed()) } else { Ok(()) } }

    async fn admit(&self, database: &str, access: DatabaseAccess, identity: &dyn SessionIdentity, cancellation: &CancellationToken) -> Result<()> {
        self.admit_attached(database, access, identity, cancellation).await.map(|_| ())
    }

    /// Admits as `admit` does, returning the database attached under that name when admission looked it up.
    async fn admit_attached(&self, database: &str, access: DatabaseAccess, identity: &dyn SessionIdentity, cancellation: &CancellationToken) -> Result<Option<Arc<Database>>> {
        self.ensure_open()?;
        // Revalidation is usually ready at once; only a pending one waits under the node's and the caller's cancellation.
        let mut revalidation = std::pin::pin!(identity.revalidate(self.now()));
        match futures::poll!(revalidation.as_mut()) {
            std::task::Poll::Ready(outcome) => outcome?,
            std::task::Poll::Pending => self.run.token.run_until_cancelled(cancellation.run_until_cancelled(revalidation)).await.flatten().ok_or_else(cancelled)??,
        }
        if cancellation.is_cancelled() { return Err(cancelled()); }
        self.ensure_open()?;
        let mut local = self.catalog.database(database).ok();
        // A placed node may stop holding a session's database at any moment; the command is refused before anything runs, so the gateway may resend it to the new writer.
        if local.is_none() {
            if self.catalog.reopen_settled(database, tokio::time::Instant::now() + REOPEN_WAIT).await {
                local = self.catalog.database(database).ok();
            }
            if local.is_none() { return Err(lost_placement(database)); }
        }
        identity.authorize_database(database, access)?;
        Ok(local)
    }

    pub fn session(&self, database: impl Into<String>, identity: Arc<dyn SessionIdentity>) -> Result<NativeSession> {
        let database = database.into();
        self.ensure_open()?;
        identity.authorize_database(&database, DatabaseAccess::Read)?;
        let local = self.catalog.database(&database)?;
        let placement = SessionPlacement::new(&local);
        let memory = Arc::clone(self.memory());
        let service = Arc::new(NativeSessionService { node: self.clone(), identity, database: database.clone(), placement, memory });
        let state = Session::new(service.clone(), database, &self.factory.options.default_timezone, &self.run.token)?;
        Ok(NativeSession { state, service })
    }
    async fn confirm_hosted_source_owner(
        &self, database: &str, identity: &dyn SessionIdentity, placement: Option<&Weak<Database>>, cancellation: &CancellationToken,
    ) -> Result<String> {
        self.admit(database, DatabaseAccess::Read, identity, cancellation).await?;
        self.attached_database(database, placement)?;
        Err(hosted_source_unavailable())
    }

    async fn await_durable_source(
        &self, database: &str, identity: &dyn SessionIdentity, hosted: bool, placement: Option<&Weak<Database>>, cancellation: &CancellationToken,
    ) -> Result<Option<HostedSourceReceipt>> {
        self.admit(database, DatabaseAccess::Read, identity, cancellation).await?;
        self.attached_database(database, placement)?;
        if hosted { return Err(hosted_source_unavailable()); }
        Ok(None)
    }

    /// As `attached_database`, reusing the database admission found under that name with no suspension since.
    fn admitted_database(&self, admitted: Option<Arc<Database>>, database: &str, placement: Option<&Weak<Database>>) -> Result<Arc<Database>> {
        let Some(current) = admitted else { return self.attached_database(database, placement) };
        if placement.is_some_and(|expected| !std::ptr::eq(expected.as_ptr(), Arc::as_ptr(&current))) {
            return Err(lost_placement(database));
        }
        Ok(current)
    }

    fn attached_database(&self, database: &str, placement: Option<&Weak<Database>>) -> Result<Arc<Database>> {
        let current = self.catalog.database(database).map_err(|_| lost_placement(database))?;
        if placement.is_some_and(|expected| !std::ptr::eq(expected.as_ptr(), Arc::as_ptr(&current))) {
            return Err(lost_placement(database));
        }
        Ok(current)
    }

    /// Re-admit access to the databases of an already held catalog.
    pub async fn admit_retained_catalog(
        &self, catalog: &CatalogSnapshot, identity: &dyn SessionIdentity, cancellation: &CancellationToken,
    ) -> Result<()> {
        for name in catalog.database_names() {
            self.admit(name, DatabaseAccess::Read, identity, cancellation).await?;
            let current = self.catalog.database(name)?;
            if !catalog.belongs_to_storage(name, &current.storage)? {
                return Err(lost_placement(name));
            }
        }
        if let Some(lease) = catalog.read_lease() {
            lease.check()?;
        }
        Ok(())
    }

    pub async fn query_context(&self, database: &str, basis: &QueryBasis, identity: &dyn SessionIdentity, cancellation: &CancellationToken) -> Result<Arc<QueryContext>> {
        self.query_context_in_placement(database, basis, identity, None, CatalogReadCut::Current, cancellation).await
    }

    /// Captures one database with the node's clock and time zone, from its writer's confirmed head when `linearizable`.
    /// An attachment change during the read invalidates the capture.
    pub async fn wire_query_context(
        &self, database: &str, identity: &dyn SessionIdentity, linearizable: bool,
        cancellation: &CancellationToken,
    ) -> Result<Arc<QueryContext>> {
        let current_time = self.query_instant();
        let local = self.catalog.database(database)?;
        let placement = Arc::downgrade(&local);
        let capture = if linearizable {
            self.admit(database, DatabaseAccess::Read, identity, cancellation).await?;
            Some(crate::QueryCapture::DbLog(Arc::new(open_log_sql(&local, At::Linearizable, current_time.as_micros()?, cancellation).await?)))
        } else { None };
        let basis = QueryBasis {
            snapshot: TimeBasis::default(), capture, resume_token: None,
            has_await_floor: false, snapshot_time: None, current_time,
            timezone: self.factory.options.default_timezone.clone(),
        };
        self.query_context_in_placement(database, &basis, identity, Some(&placement), CatalogReadCut::Single, cancellation).await
    }

    /// After admission, waits up to `timeout` for the database's writer-confirmed head to reach or exceed `time`.
    /// The caller captures its read context separately.
    pub async fn wire_await_time(&self, database: &str, identity: &dyn SessionIdentity, time: Timestamp, timeout: Duration, cancellation: &CancellationToken) -> Result<()> {
        self.admit(database, DatabaseAccess::Read, identity, cancellation).await?;
        let database = self.catalog.database(database)?;
        await_applied_time(database.serving_driver(), time, self.now(), tokio::time::Instant::now() + timeout, cancellation).await
    }

    /// Reads `database` at `basis` through the Multi head its driver serves: the capture `basis` carries, or one this read
    /// opens at the cut `cut` asks for.
    async fn query_context_in_placement(&self, database: &str, basis: &QueryBasis, identity: &dyn SessionIdentity, placement: Option<&Weak<Database>>, cut: CatalogReadCut<'_>, cancellation: &CancellationToken) -> Result<Arc<QueryContext>> {
        let admitted = self.admit_attached(database, DatabaseAccess::Read, identity, cancellation).await?;
        let held = self.admitted_database(admitted, database, placement)?;
        if let CatalogReadCut::HostedApplied { .. } = cut { return Err(hosted_source_unavailable()); }
        let capture = match &basis.capture {
            Some(crate::QueryCapture::DbLog(capture)) => {
                if !std::ptr::eq(capture.attachment.as_ptr(), Arc::as_ptr(&held)) { return Err(lost_placement(database)); }
                Arc::clone(capture)
            }
            Some(crate::QueryCapture::Transaction(capture)) => {
                if !std::ptr::eq(capture.attachment.as_ptr(), Arc::as_ptr(&held)) { return Err(lost_placement(database)); }
                let context = self.placed_context(database, &held, capture.read.clone(), basis, cut, cancellation)?;
                // The cap is the transaction's own system time, so that its writes are read with the snapshot below them.
                let guard = Arc::new(crate::multi_serving::MultiSqlDelivery {
                    catalog: Arc::clone(&self.catalog), name: database.to_owned(), attachment: capture.attachment.clone(),
                    token: Arc::clone(held.placement_token()), groups: capture.groups.clone(), inflight: Some(capture.inflight.clone()),
                });
                return Ok(context.with_wire_snapshot_store(capture.read.clone(), None, capture.current_time, basis.current_time)?
                    .with_delivery_guard(guard));
            }
            None => {
                let time = basis.snapshot_time.unwrap_or(basis.current_time.as_micros()?);
                let at = if matches!(cut, CatalogReadCut::CurrentWriter) { At::Linearizable } else { At::AsOf(time) };
                Arc::new(open_log_sql(&held, at, time, cancellation).await?)
            }
        };
        let read = &capture.read;
        let unloaded = crate::serving::cut::read(&read.head, read.cut, &crate::serving::cut::Reads::Tables(Vec::new())).await?;
        let context = self.placed_context(database, &held, unloaded.clone(), basis, cut, cancellation)?;
        let guard = Arc::new(crate::multi_serving::MultiSqlDelivery {
            catalog: Arc::clone(&self.catalog), name: database.to_owned(), attachment: capture.attachment.clone(),
            token: Arc::clone(held.placement_token()), groups: read.custody_groups.clone(),
            inflight: Some(rtdb_index::erase_inflight::InflightBasis::at(&read.head)),
        });
        let mut context = context.with_wire_snapshot_store(unloaded, None, read.cut.system_time, basis.current_time)?
            .with_delivery_guard(guard);
        if let Some(scan) = &read.custody_scan {
            context = scan.install(database, context)?;
        }
        let residency = crate::session::CaptureResidency::new(Arc::clone(&capture), database, &context.catalog)?;
        let catalog = &mut Arc::make_mut(&mut context).catalog;
        *catalog = catalog.clone().with_statement_residency(Arc::new(residency));
        Ok(context)
    }

    /// A query context over `read` of `held`, checked against the basis's requested time and the cut's reserved head.
    fn placed_context(&self, database: &str, held: &Arc<Database>, read: rtdb_index::read::Read, basis: &QueryBasis, cut: CatalogReadCut<'_>,
        cancellation: &CancellationToken,
    ) -> Result<Arc<QueryContext>> {
        let applied = read.snapshot().tx_basis();
        if let CatalogReadCut::Reserved(reserved) = cut && applied != Some(reserved) {
            return Err(Anomaly::new(AnomalyCategory::Conflict, "rtdb.owned/capture-raced", "The exact reserved transaction is no longer the applied catalog head"));
        }
        let requested = basis.snapshot.databases.get(database).and_then(|partitions| partitions.first()).copied().flatten();
        if let Some(requested) = requested.filter(|requested| !rtdb_query::head_covers(applied, *requested)) {
            return Err(rtdb_query::unindexed_tx(requested, applied));
        }
        let snapshots = BTreeMap::from([(database.to_owned(), DatabaseSnapshot::new(vec![read], Arc::clone(&held.storage)))]);
        let mut catalog = CatalogSnapshot::new(database, snapshots, false)?
            .with_ordered_indexes(Arc::new(rtdb_ordered_index::Inventory));
        if !matches!(cut, CatalogReadCut::Single) {
            catalog = catalog.with_runtime(Arc::new(crate::runtime::NodeCatalogRuntime::new(Arc::clone(&self.runtime), cancellation.clone())));
        }
        catalog = catalog.with_fragmenter(self.scan_fragmenter.clone(), Some(held.fragment_origin().clone()));
        let context = QueryContext::with_owner(catalog, Arc::clone(&self.factory.query_memory), basis.current_time, basis.timezone.clone(), self.factory.options.query.clone(), cancellation, self.run.query_owner())?
            .with_shared_plans(Arc::clone(&self.shared_plans));
        Ok(context.with_accelerators(Arc::clone(&self.factory.accelerators))
            .with_read_options(&basis.snapshot, basis.snapshot_time, basis.current_time)?
            .with_query_cpu(held.query_cpu_tracker()))
    }

    /// Waits for this node's copy to reach the delegated fragment's transaction basis.
    /// The evaluator checks the exact snapshot it captures after the wait.
    pub async fn scan_fragment(&self, fragment: &rtdb_query::ScanFragment, catch_up: Duration, cancellation: &CancellationToken) -> Result<Vec<u8>> {
        Ok(self.scan_fragment_retained(fragment, catch_up, cancellation).await?.into_bytes())
    }

    /// Serves the fragment with a reservation for the response's retained bytes.
    pub async fn scan_fragment_retained(&self, fragment: &rtdb_query::ScanFragment, catch_up: Duration,
        cancellation: &CancellationToken) -> Result<rtdb_query::FragmentBytes> {
        self.ensure_open()?;
        let database = self.catalog.database(fragment.database())?;
        if fragment.origin.as_ref() != Some(database.fragment_origin()) {
            return Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb.node/fragment-origin", "The node's attachment under this name is another database"));
        }
        let basis = rtdb_types::rtdb_v1::Basis::new(database.database_id(), u64::try_from(fragment.basis.tx_id.0)
            .map_err(|_| Anomaly::incorrect("rtdb.node/fragment-basis", "A fragment's basis has no log position"))?);
        let missed = || Anomaly::new(AnomalyCategory::Unavailable, "rtdb.node/fragment-basis", format!("{} did not reach the fragment's basis in time", database.name()));
        // A replay reads the basis as an exact cut, so a flush or a newer capture since the fragment was planned does
        // not refuse it.
        let head = tokio::time::timeout(catch_up, database.serving_driver().query_head(At::Exactly(basis), self.now(), cancellation));
        let head = cancellation.run_until_cancelled(head).await.ok_or_else(cancelled)?.map_err(|_| missed())??;
        let read = crate::serving::cut::read(&head.head, head.cut, &crate::serving::cut::Reads::Tables(Vec::new())).await?
            .with_system_time_cap(Some(fragment.basis.system_time))?;
        let snapshots = BTreeMap::from([(database.name().to_owned(), DatabaseSnapshot::new(vec![read], Arc::clone(&database.storage)))]);
        let catalog = CatalogSnapshot::new(database.name(), snapshots, false)?;
        let context = QueryContext::with_owner(catalog, Arc::clone(&self.factory.memory), self.query_instant(), fragment.timezone.clone(), self.factory.options.query.clone(), cancellation, self.run.query_owner())?;
        rtdb_query::evaluate_fragment_retained(context, fragment).await
    }

    /// Has `database`'s writer decide `operations`, resolved at one linearizable read of it, or as `open` resolved them
    /// ([`crate::sql_write`]).
    #[allow(clippy::too_many_arguments)]
    async fn submit(&self, database: &str, operations: Vec<ScheduledOperation>, mut options: SubmitOptions, open: Option<crate::OpenWrite>, identity: &dyn SessionIdentity, placement: Option<&Weak<Database>>, cancellation: &CancellationToken) -> Result<SubmittedTx> {
        self.admit(database, DatabaseAccess::Write, identity, cancellation).await?;
        if !self.factory.options.owned_relations
            && operations.iter().any(|operation| operation.operation().is_owned())
        {
            return Err(owned_relations_disabled());
        }
        let database = self.writable_database(database, placement)?;
        options.user = identity.user().map(str::to_owned);
        options.default_tz = rtdb_expr::normalize_timezone(&options.default_tz)?;
        let result = crate::sql_write::submit(&database, operations, options, open, || self.now(), cancellation).await?;
        Ok(SubmittedTx { tx_id: result.tx_key().tx_id, placed_receipt: None, settled: Some(result) })
    }

    /// Opens a read-write transaction on `database` at a tracked read of it ([`crate::OpenWrite`]).
    async fn open_write(&self, database: &str, mut options: SubmitOptions, identity: &dyn SessionIdentity, placement: Option<&Weak<Database>>, cancellation: &CancellationToken) -> Result<crate::OpenWrite> {
        self.admit(database, DatabaseAccess::Read, identity, cancellation).await?;
        self.admit(database, DatabaseAccess::Write, identity, cancellation).await?;
        let database = self.writable_database(database, placement)?;
        options.user = identity.user().map(str::to_owned);
        options.default_tz = rtdb_expr::normalize_timezone(&options.default_tz)?;
        crate::OpenWrite::open(&database, options, self.now(), cancellation).await
    }

    fn writable_database(&self, database: &str, placement: Option<&Weak<Database>>) -> Result<Arc<Database>> {
        let database = self.attached_database(database, placement)?;
        database.require_writable()?;
        Ok(database)
    }

    /// Attaches the exact serving database selected by a placed node's host.
    pub async fn attach_multi(
        &self, name: String, driver: Arc<crate::MultiServing>, placement: crate::ApplicationPlacement,
        permit: PlacedOpenPermit,
    ) -> Result<Arc<Database>> {
        self.ensure_open()?;
        if !Arc::ptr_eq(&self.placement_slots, permit.0.semaphore()) {
            return Err(Anomaly::incorrect("rtdb/multi-attachment", "An attachment requires a reservation from this node"));
        }
        let budget = driver.placement_budget().map(|(memory, cpu)| (Arc::clone(memory), Arc::clone(cpu)));
        let token = self.catalog.placement_for(&name, crate::PlacementAt {
            database: placement.installation, version: placement.directory_epoch, segment: placement.segment,
        });
        let serving = crate::database::PlacedServingAttachment { driver, placement, token, budget };
        if let Ok(database) = self.catalog.database(&name) {
            return same_serving_attachment(database, &serving);
        }
        let (completion, result) = oneshot::channel();
        self.commands.send(CatalogCommand::AttachLocal { name, serving, slot: permit.0, completion }).await.map_err(|_| closed())?;
        result.await.map_err(|_| closed())?
    }

    /// Reserves one placed open before starting replay. Returns `None` while every slot is in use.
    pub fn try_reserve_placed_open(&self) -> Result<Option<PlacedOpenPermit>> {
        self.ensure_open()?;
        match Arc::clone(&self.placement_slots).try_acquire_owned() {
            Ok(slot) => Ok(Some(PlacedOpenPermit(slot))),
            Err(tokio::sync::TryAcquireError::NoPermits) => Ok(None),
            Err(tokio::sync::TryAcquireError::Closed) => Err(closed()),
        }
    }

    /// Starts a reopen of the placed database `name`: until the guard drops, the attachment that replaces its current one
    /// continues the current one's placement, and a command that finds no attachment, or whose attachment the reopen
    /// is tearing down, waits up to [`REOPEN_WAIT`] for the replacement rather than being told the node no longer
    /// holds the database.
    pub fn reopen(&self, name: &str) -> Reopen {
        let reopening = self.catalog.begin_reopen(name).then(|| name.to_owned());
        Reopen { catalog: Arc::clone(&self.catalog), name: reopening }
    }

    /// Waits up to [`REOPEN_WAIT`] for a reopen of `name` ([`Node::reopen`]) to attach the replacement: a connection
    /// that arrives while the reopen has no attachment at the name opens on the replacement.
    pub async fn reopen_settled(&self, name: &str) {
        self.catalog.reopen_settled(name, tokio::time::Instant::now() + REOPEN_WAIT).await;
    }

    /// Stops serving a database this node holds: its attachment leaves the catalog and is cancelled.
    pub async fn detach_local(&self, name: String) -> Result<()> {
        self.ensure_open()?;
        let (completion, result) = oneshot::channel();
        self.commands.send(CatalogCommand::DetachLocal { name, completion }).await.map_err(|_| closed())?;
        result.await.map_err(|_| closed())?
    }
}

fn same_serving_attachment(
    database: Arc<Database>, requested: &crate::database::PlacedServingAttachment,
) -> Result<Arc<Database>> {
    if database.application_placement() != requested.placement
        || !std::ptr::addr_eq(database.serving_driver(), requested.driver.as_ref())
    {
        return Err(Anomaly::new(AnomalyCategory::Unavailable, rtdb_types::NOT_HELD, "Another database is attached at this name"));
    }
    Ok(database)
}

impl NodeDriver {
    /// Closes an unstarted node and detaches anything attached to it.
    /// Use after listener setup fails; `run` consumes this same owner.
    pub async fn close_without_run(mut self) -> Result<()> {
        self.node.shutdown();
        self.close();
        Ok(())
    }

    /// Applies attach and detach commands, one at a time, until the node shuts down.
    pub async fn run(mut self) -> Result<()> {
        loop {
            tokio::select! {
                biased;
                _ = self.node.run.token.cancelled() => break,
                command = self.commands.recv() => match command {
                    Some(command) => self.command(command),
                    None => break,
                },
            }
        }
        self.node.shutdown();
        self.close();
        Ok(())
    }

    fn close(&mut self) {
        self.commands.close();
        while let Ok(command) = self.commands.try_recv() {
            match command {
                CatalogCommand::AttachLocal { completion, .. } => { let _ = completion.send(Err(closed())); }
                CatalogCommand::DetachLocal { completion, .. } => { let _ = completion.send(Err(closed())); }
            }
        }
        self.node.catalog.cancel_all();
        self.node.catalog.clear();
    }

    fn command(&mut self, command: CatalogCommand) {
        match command {
            CatalogCommand::AttachLocal { name, serving, slot, completion } => {
                let result = match self.node.catalog.database(&name) {
                    Ok(database) => same_serving_attachment(database, &serving),
                    Err(_) => self.node.factory.open(name, serving, &self.node.run.token).and_then(|database| {
                        self.node.catalog.insert_open(Arc::clone(&database))?;
                        Ok(database)
                    }),
                };
                drop(slot);
                let _ = completion.send(result);
            }
            CatalogCommand::DetachLocal { name, completion } => {
                let _ = completion.send(self.node.catalog.detach(&name));
            }
        }
    }
}

/// Relation-local evidence from a successfully covered held page.
#[derive(Clone)]
pub struct OwnedRangeWitness {
    relation: rtdb_types::OwnedRelation,
    basis: TransactionKey,
    scope: rtdb_format::PlacedAttemptScope,
    frontier: i64,
    until: Timestamp,
    region: Option<Arc<rtdb_fold::OwnedRangeEvidence>>,
    /// What the committing reader revealed, supplied with the witness at commit.
    revealed: Option<rtdb_types::OwnedRevealed>,
}

impl OwnedRangeWitness {
    pub fn operation(self) -> TxOp {
        TxOp::OwnedCheckRange {
            relation: self.relation, basis: self.basis, scope: self.scope, frontier: self.frontier, until: self.until, region: self.region,
            revealed: self.revealed,
        }
    }

    /// Validate this range by the reader's revealed projection once its frontier moves.
    pub fn revealing(mut self, revealed: Option<rtdb_types::OwnedRevealed>) -> Self {
        self.revealed = revealed;
        self
    }

    pub fn retained_bytes(&self) -> usize {
        self.region.as_ref().map_or(0, |region| region.retained_bytes())
            + self.revealed.as_ref().map_or(0, rtdb_types::OwnedRevealed::retained_bytes)
    }

    pub fn same_range(&self, other: &Self) -> bool { self.region == other.region && self.until == other.until }

    pub fn matches_scope(&self, scope: Option<rtdb_format::PlacedAttemptScope>) -> bool {
        Some(self.scope) == scope
    }
}

pub struct OwnedChangePage {
    pub groups: Vec<rtdb_fold::OwnedChangeGroup>,
    pub covered_through: Timestamp,
    pub retained_bytes: usize,
    _reservations: Vec<Arc<rtdb_columnar::MemoryReservation>>,
}

pub struct OwnedVersion {
    pub revision: u64,
    pub system_time: Timestamp,
    pub timeline: QueryCursor,
}

#[derive(Clone, Copy)]
pub enum OwnedVersionOrder {
    Ascending,
    Descending,
}

pub struct OwnedVersionRequest {
    pub system: rtdb_types::Interval,
    pub after: u64,
    pub scan_limit: usize,
    pub result_limit: usize,
    pub order: OwnedVersionOrder,
}

pub struct OwnedVersionPage {
    pub floor: Timestamp,
    pub next_revision: u64,
    pub done: bool,
    pub scanned: usize,
    pub witness: Option<OwnedRangeWitness>,
    pub versions: Vec<OwnedVersion>,
    _reservation: Arc<rtdb_columnar::MemoryReservation>,
}

/// A database-scoped capture held by the same authenticated native session.
pub struct OwnedReadSession {
    context: Arc<QueryContext>,
    node: Node,
    identity: Arc<dyn SessionIdentity>,
    database: String,
    owner: String,
    present: TransactionKey,
    receiver_observation: Option<rtdb_tx::DecisionObservation>,
    witness_scope: Option<rtdb_format::PlacedAttemptScope>,
    applied_scope: Option<rtdb_format::PlacedAttemptScope>,
    witness_until: Timestamp,
    fork_until: Timestamp,
    cancellation: CancellationToken,
    session_cancellation: CancellationToken,
    historical: Option<historical_owned_read::Scope>,
    scoped_root: Option<BTreeSet<rtdb_types::OwnedRelation>>,
    attachment: std::sync::Weak<Database>,
    _reservation: Arc<rtdb_columnar::MemoryReservation>,
}

pub struct OwnedReplayWorld {
    pub world: rtdb_fold::OwnedWorld,
    pub source_cut: Timestamp,
    pub destination_parent: TransactionKey,
    _reservation: Arc<rtdb_columnar::MemoryReservation>,
}

impl OwnedReadSession {
    pub fn paths(&self) -> OwnedPathReader<'_> {
        OwnedPathReader { held: self }
    }

    pub fn rows(&self) -> OwnedRowReader<'_> {
        OwnedRowReader { held: self }
    }
}

impl OwnedReadSession {
    fn now(&self) -> Timestamp { self.node.now() }

    pub fn present(&self) -> TransactionKey { self.present }

    pub fn is_applied(&self) -> bool { self.applied_scope.is_some() }

    pub fn evidence_until(&self) -> Timestamp { self.witness_until }

    /// Derive a read-only Root capability from the exact original placed hold.
    pub async fn scope_root_read(
        &self, relations: Vec<rtdb_types::OwnedRelation>,
    ) -> Result<Self> {
        self.admit_read().await?;
        self.require_unscoped_root()?;
        if self.witness_scope.is_none() || !(1..=32).contains(&relations.len())
            || relations.iter().any(|relation| !relation.is_root_data())
        {
            return Err(scoped_root_denied());
        }
        self.check_live_change_relations(&relations)?;
        let count = relations.len();
        let reservation = self.context.memory.reserve(count * 512 + 2048)?;
        let relations = relations.into_iter().collect::<BTreeSet<_>>();
        if relations.len() != count { return Err(scoped_root_denied()); }
        let cancellation = self.cancellation.child_token();
        let context = self.context.with_owned_system_cut(self.present.system_time, &cancellation)?;
        Ok(Self {
            context, node: self.node.clone(), identity: Arc::clone(&self.identity),
            database: self.database.clone(), owner: self.owner.clone(), present: self.present,
            receiver_observation: self.receiver_observation,
            witness_scope: self.witness_scope, applied_scope: None, witness_until: self.witness_until, fork_until: self.fork_until,
            cancellation, session_cancellation: self.session_cancellation.clone(),
            historical: None, scoped_root: Some(relations), attachment: self.attachment.clone(),
            _reservation: reservation,
        })
    }

    pub fn require_unscoped_root(&self) -> Result<()> {
        if self.scoped_root.is_some() { return Err(scoped_root_denied()); }
        Ok(())
    }

    pub fn check_witness_relation(&self, relation: &rtdb_types::OwnedRelation, evidence: &OwnedRangeWitness) -> Result<()> {
        self.check()?;
        if &evidence.relation != relation || evidence.basis != self.present
            || !evidence.matches_scope(self.witness_scope)
        {
            return Err(scoped_root_denied());
        }
        self.relation_release_guard_for([relation], true)?()
    }

    /// A completed point can bind the exact identity region at its original held cut.
    pub async fn entity_region_witness(
        &self, relation: &rtdb_types::OwnedRelation, id: &rtdb_types::EntityId,
        valid: Interval,
    ) -> Result<Option<OwnedRangeWitness>> {
        self.require_scoped_relation(relation)?;
        let Some(mut evidence) = self.relation_witness(relation)? else { return Ok(None); };
        let anchor = self.covered_range_anchor(relation, evidence.frontier).await?;
        evidence.region = Some(Arc::new(rtdb_fold::OwnedRangeEvidence::Entity {
            anchor, region: rtdb_fold::OwnedEntityRegion { id: id.clone(), valid },
        }));
        Ok(Some(evidence))
    }

    pub fn is_scoped_root(&self) -> bool {
        self.scoped_root.is_some()
    }

    pub fn scoped_lifetime_point_witness(
        &self, relation: &rtdb_types::OwnedRelation, expiry: Option<Timestamp>,
    ) -> Result<Option<OwnedRangeWitness>> {
        if !self.is_scoped_root() { return Ok(None); }
        self.relation_witness_for(relation, true, expiry)
    }

    pub async fn fork_cut(&self, scope: rtdb_format::PlacedAttemptScope) -> Result<OwnedForkCut> {
        self.require_unscoped_root()?;
        self.admit_access().await?;
        let attached_scope = self.attachment.upgrade()
            .and_then(|database| database.await_authority.codec().map(|codec| codec.scope()));
        if self.is_applied() || attached_scope != Some(scope) || self.node.now() >= self.fork_until {
            return Err(rtdb_fold::OwnedWorld::unavailable());
        }
        if let Some(historical) = &self.historical {
            self.check_relations(&historical.relations)?;
        }
        Ok(OwnedForkCut {
            root_point: None,
            public_root: false,
            exact_retained: false,
            live: self.historical.is_none().then_some(self.present),
            held: self.historical_publication().unwrap_or(self.present),
            issued_on: self.present,
            publication: None,
            retained_world: None,
            renewal: false,
            until: self.fork_until,
            scope,
        })
    }

    pub async fn root_point_at(&self, valid_at: Timestamp, public: bool) -> Result<Option<rtdb_types::OwnedPointVersion>> {
        self.require_unscoped_root()?;
        self.admit_access().await?;
        let relation = rtdb_types::OwnedRelation::new(if public {
            rtdb_types::OWNED_PUBLIC_ROOT_VERSIONS_RELATION
        } else {
            rtdb_types::OWNED_ROOT_PUBLICATION_RELATION
        })?;
        rtdb_query::read_owned_point_version(Arc::clone(&self.context), &self.owner, &relation,
            &rtdb_types::EntityId::String("head".into()), Interval::at(valid_at)?).await
    }

    /// Retain the application publication seen by this original live hold.
    /// The placed archive resolves its full transaction key.
    pub async fn fork_publication_cut(&self, scope: rtdb_format::PlacedAttemptScope) -> Result<OwnedForkCut> {
        let mut cut = self.fork_cut(scope).await?;
        let head = cut.live.take().ok_or_else(rtdb_fold::OwnedWorld::unavailable)?;
        let publication = rtdb_query::read_owned_root_publication(Arc::clone(&self.context), &self.owner)
            .await?.filter(|publication| publication.tx_id <= head.tx_id && publication.system_time <= head.system_time)
            .ok_or_else(rtdb_fold::OwnedWorld::unavailable)?;
        self.check()?;
        cut.publication = Some(publication);
        Ok(cut)
    }

    /// Admit a pin at the current public version of the caller's original hold.
    pub async fn fork_public_version_cut(
        &self, scope: rtdb_format::PlacedAttemptScope, publication: TransactionKey,
    ) -> Result<OwnedForkCut> {
        let unavailable = rtdb_fold::OwnedWorld::unavailable;
        let mut cut = self.fork_cut(scope).await?;
        let head = cut.live.take().ok_or_else(unavailable)?;
        let relation = rtdb_types::OwnedRelation::new(rtdb_types::OWNED_PUBLIC_ROOT_VERSIONS_RELATION)?;
        if !publication.at_or_before(head)
            || self.lookup_publication(&relation, OwnedPublicationLookup::Latest).await?
                .is_none_or(|(_, selected)| selected != publication)
        {
            return Err(unavailable());
        }
        self.check()?;
        cut.publication = Some(publication);
        cut.public_root = true;
        Ok(cut)
    }

    /// Certify an exact original publication for a new Held or retained world.
    /// The publication is named by its position: a tied publication shares
    /// its time, so it is read at its own position cut (T7).
    pub async fn fork_root_publication_at(
        &self, scope: rtdb_format::PlacedAttemptScope, requested: TransactionKey, mode: WorldClockRequest,
    ) -> Result<OwnedForkCut> {
        let mut cut = self.fork_publication_cut(scope).await?;
        if !requested.at_or_before(cut.positioned_basis()) {
            return Err(rtdb_fold::OwnedWorld::unavailable());
        }
        let context = self.context.with_owned_transaction_cut(requested, &self.context.cancellation)?;
        let publication = rtdb_query::read_owned_root_publication(context, &self.owner).await?
            .filter(|publication| *publication == requested)
            .ok_or_else(rtdb_fold::OwnedWorld::unavailable)?;
        self.check()?;
        cut.publication = Some(publication);
        cut.exact_retained = matches!(mode, WorldClockRequest::Retained);
        Ok(cut)
    }

    /// Certifies the original Held publication for an independently retained fork.
    pub async fn fork_overlay_cut(
        &self, scope: rtdb_format::PlacedAttemptScope, world: &rtdb_fold::OwnedWorld, publication: TransactionKey,
        archived: Option<&rtdb_query::ArchivedHeldClock>,
    ) -> Result<OwnedForkCut> {
        let unavailable = rtdb_fold::OwnedWorld::unavailable;
        let mut cut = self.fork_cut(scope).await?;
        if cut.live.is_none() {
            return Err(unavailable());
        }
        if !(1..=32).contains(&world.schemas.relations().count()) { return Err(unavailable()); }
        let clock = match (world.ancestor_covering(publication), archived) {
            (Some(ancestor), Some(archived)) if world.mode != rtdb_fold::WorldClockMode::Proposal
                && ancestor.basis.tx_id < self.present.tx_id && archived.publication() == publication =>
                archived.reading(ancestor, publication.system_time)?,
            (None, None) if matches!(world.mode, rtdb_fold::WorldClockMode::Held { .. }) => {
                let relations = world.schemas.relations().map(|(name, _)| rtdb_types::OwnedRelation::new(name))
                    .collect::<Result<Vec<_>>>()?;
                self.certify_world_clock_at(world, &relations, publication).await?
            },
            _ => return Err(unavailable()),
        };
        self.check_overlay_standing(world).await?;
        cut.live = None;
        cut.retained_world = Some(RetainedWorldCut::Overlay(world.id, world.pin, publication, clock));
        cut.until = cut.until.min(world.until);
        Ok(cut)
    }

    pub async fn fork_inherited_root_cut(
        &self,
        scope: rtdb_format::PlacedAttemptScope,
        world: &rtdb_fold::OwnedWorld,
    ) -> Result<OwnedForkCut> {
        let unavailable = rtdb_fold::OwnedWorld::unavailable;
        let mut cut = self.fork_cut(scope).await?;
        if cut.live.is_none_or(|live| world.basis.system_time > live.system_time || world.basis.tx_id >= live.tx_id)
            || !world.ancestors.is_empty() || world.dropped
            || world.mode == rtdb_fold::WorldClockMode::Proposal
            || world.parent_publication.is_none()
            || !(1..=32).contains(&world.schemas.relations().count())
        {
            return Err(unavailable());
        }
        self.check_overlay_standing(world).await?;
        cut.live = Some(world.basis);
        cut.retained_world = Some(RetainedWorldCut::Parent(world.id, world.pin));
        cut.until = cut.until.min(world.until);
        Ok(cut)
    }

    pub async fn check_overlay_standing(&self, world: &rtdb_fold::OwnedWorld) -> Result<()> {
        let unavailable = rtdb_fold::OwnedWorld::unavailable;
        for (name, _) in world.schemas.relations() {
            let relation = rtdb_types::OwnedRelation::new(name)?;
            if self.world_parent_witness(world.id, &relation).await?.purge_frontier() != 0 {
                return Err(unavailable());
            }
        }
        Ok(())
    }

    pub async fn fork_renewal_cut(
        &self, scope: rtdb_format::PlacedAttemptScope, predecessor: TransactionKey,
    ) -> Result<OwnedForkCut> {
        let mut cut = self.fork_cut(scope).await?;
        if cut.live.is_none_or(|live| predecessor.system_time > live.system_time || predecessor.tx_id >= live.tx_id) {
            return Err(rtdb_fold::OwnedWorld::unavailable());
        }
        cut.live = Some(predecessor);
        cut.renewal = true;
        Ok(cut)
    }

    pub fn system_time(&self) -> Timestamp {
        self.historical.as_ref().map_or(self.present.system_time, |scope| scope.publication.system_time)
    }

    /// The original publication selected by a historical Root hold.
    pub fn historical_publication(&self) -> Option<TransactionKey> {
        self.historical.as_ref().map(|scope| scope.publication)
    }

    pub fn query_time(&self) -> Result<Timestamp> { self.context.current_time.as_micros() }

    pub fn receiver_observation(&self) -> Result<rtdb_tx::DecisionObservation> {
        self.check()?;
        self.receiver_observation.ok_or_else(hosted_source_unavailable)
    }

    /// Recover clock evidence only from an attempt assertion on this original Root cut.
    pub async fn owned_attempt_observation(&self, key: TransactionKey) -> Result<Option<rtdb_tx::OrderedClockEvidence>> {
        self.require_unscoped_root()?;
        self.admit_access().await?;
        if self.historical.is_some() || self.applied_scope.is_some() || key.tx_id > self.present.tx_id {
            return Err(rtdb_fold::OwnedWorld::unavailable());
        }
        if self.node.factory.decision_clock.is_none() { return Ok(None); }
        ordered_commit_observation(Arc::clone(&self.context), key).await
    }

    /// Admit a placed restore only while the original writer and replay
    /// hold still own the destination and no release has sealed it.
    pub async fn replay_parent_hold(&self, binding: [u8; 32], before_replay: bool) -> Result<Vec<u8>> {
        let archive = self.active_replay_archive(binding).await?;
        if self.replay_parent_control("replayed").await?.is_some()
            || (before_replay && self.replay_parent_control("native-frontier.v1").await?.is_some())
        {
            return Err(rtdb_fold::OwnedWorld::unavailable());
        }
        self.check()?;
        Ok(archive)
    }

    /// The completed inventory follows all destination parent pins and
    /// readmissions. Only that seal releases the original replay window.
    pub async fn sealed_replay_parents(&self, binding: [u8; 32]) -> Result<()> {
        let archive = self.active_replay_archive(binding).await?;
        let unavailable = rtdb_fold::OwnedWorld::unavailable;
        let (seal, at) = self.replay_parent_control("replayed").await?.ok_or_else(unavailable)?;
        let (inventory, inventory_at) = self.replay_parent_control("factstore-inventory.v1").await?
            .ok_or_else(unavailable)?;
        let (frontier, frontier_at) = self.replay_parent_control("native-frontier.v1").await?
            .ok_or_else(unavailable)?;
        if seal != binding || inventory_at != at || frontier_at != at || frontier.as_slice() != b"sealed" {
            return Err(unavailable());
        }
        rtdb_tx::replayed_archive_cut(&inventory, binding, &archive)?;
        self.check()
    }

    async fn active_replay_archive(&self, binding: [u8; 32]) -> Result<Vec<u8>> {
        self.require_unscoped_root()?;
        self.admit_access().await?;
        let unavailable = rtdb_fold::OwnedWorld::unavailable;
        if self.historical.is_some() || self.witness_scope.is_none() || binding == [0; 32] {
            return Err(unavailable());
        }
        let (hold, _) = self.replay_parent_control("restore").await?.ok_or_else(unavailable)?;
        let (archive, _) = self.replay_parent_control("archive").await?.ok_or_else(unavailable)?;
        if hold != binding || archive.len() != 40 || self.replay_parent_control("released").await?.is_some() {
            return Err(unavailable());
        }
        self.check()?;
        Ok(archive)
    }

    /// The held receipt names the exact destination archive cut.
    pub async fn replayed_parent_cut(
        &self, binding: [u8; 32], original: TransactionKey, scope: rtdb_format::PlacedAttemptScope,
    ) -> Result<(OwnedForkCut, Timestamp)> {
        let archive = self.replay_parent_hold(binding, false).await?;
        let id = format!("native-transaction/{}", original.tx_id.0);
        let (body, destination) = self.replay_parent_control(&id).await?
            .ok_or_else(rtdb_fold::OwnedWorld::unavailable)?;
        let logical = rtdb_tx::replayed_parent_logical_time(&body, binding, &archive, original)?;
        if destination.system_time <= original.system_time || destination.tx_id >= self.present.tx_id
            || !destination.at_or_before(self.present)
        {
            return Err(rtdb_fold::OwnedWorld::unavailable());
        }
        let mut cut = self.fork_cut(scope).await?;
        cut.live = None;
        cut.publication = Some(destination);
        Ok((cut, logical))
    }

    /// Read a provisional world and its co-ordered parent proof under the
    /// same held restore binding.
    pub async fn replayed_world(
        &self, binding: [u8; 32], id: rtdb_types::Iid,
    ) -> Result<OwnedReplayWorld> {
        let archive = self.replay_parent_hold(binding, false).await?;
        let unavailable = rtdb_fold::OwnedWorld::unavailable;
        let (frontier, _) = self.replay_parent_control("native-frontier.v1").await?
            .ok_or_else(unavailable)?;
        let source_cut = rtdb_tx::replayed_archive_cut(&frontier, binding, &archive)?;
        let (world, reservation) = self.world_registration(id).await?
            .filter(|(world, _)| world.id == id && !world.dropped && source_cut < world.until)
            .ok_or_else(unavailable)?;
        let proof = rtdb_tx::replayed_world_parent_locator(&world);
        let (body, _) = self.replay_parent_control(&proof).await?.ok_or_else(unavailable)?;
        let destination_parent = rtdb_tx::replayed_world_parent(&body, binding, &world)?;
        self.check()?;
        Ok(OwnedReplayWorld { world, source_cut, destination_parent, _reservation: reservation })
    }

    async fn replay_parent_control(&self, id: &str) -> Result<Option<(Vec<u8>, TransactionKey)>> {
        use arrow_array::{Array, BinaryArray};
        use rtdb_types::{EntityId, TableRef};

        let point = rtdb_query::read_hosted_control_point(
            Arc::clone(&self.context), TableRef::new("public", "bj_rtdb_restore_hold"),
            &EntityId::String(id.to_owned()), true,
        ).await?;
        self.check()?;
        point.row.map(|(row, system_time)| {
            let position = point.receipt_tx_id.ok_or_else(rtdb_fold::OwnedWorld::unavailable)?;
            let bytes = row.batch().column_by_name("binding")
                .and_then(|array| array.as_any().downcast_ref::<BinaryArray>())
                .filter(|bytes| bytes.is_valid(0) && bytes.value(0).len() <= 4096)
                .ok_or_else(rtdb_fold::OwnedWorld::unavailable)?;
            Ok((bytes.value(0).to_vec(), TransactionKey { tx_id: rtdb_types::TxId(position), system_time }))
        }).transpose()
    }

    pub async fn world_registration(&self, world: rtdb_types::Iid) -> Result<Option<(rtdb_fold::OwnedWorld, Arc<rtdb_columnar::MemoryReservation>)>> {
        Ok(self.world_registration_with_revision(world).await?
            .map(|(record, _, charge)| (record, charge)))
    }

    pub async fn world_registration_with_revision(
        &self, world: rtdb_types::Iid,
    ) -> Result<Option<(rtdb_fold::OwnedWorld, Timestamp, Arc<rtdb_columnar::MemoryReservation>)>> {
        self.require_unscoped_root()?;
        self.admit_read().await?;
        let record = rtdb_query::read_owned_world_with_revision(Arc::clone(&self.context), &self.owner, world).await?;
        self.check()?;
        Ok(record)
    }

    /// Tests whether the ordered decision installed this exact world and pin.
    pub async fn registered_world_at(
        &self, world: &rtdb_fold::OwnedWorld, at: TransactionKey,
    ) -> Result<bool> {
        self.require_unscoped_root()?;
        if !at.at_or_before(self.present) { return Err(rtdb_fold::OwnedWorld::unavailable()); }
        self.admit_read().await?;
        let record = rtdb_query::read_owned_world_at(
            Arc::clone(&self.context), &self.owner, world.id, at.system_time,
        ).await?;
        self.check()?;
        let Some((record, revision, _)) = record else { return Ok(false); };
        if revision < at.system_time { return Ok(false); }
        if revision != at.system_time || &record != world {
            return Err(rtdb_fold::OwnedWorld::unavailable());
        }
        Ok(true)
    }

    /// Reads the exact local shadow, retaining its revision even when that shadow is a tombstone.
    /// Certifies the exact physical revision of a protected writable-world clock publication.
    pub async fn certify_world_accepted_cut<'a>(
        &'a self, world: &'a rtdb_fold::OwnedWorld, relation: &'a rtdb_types::OwnedRelation,
        system: Timestamp,
    ) -> Result<OwnedWorldAcceptedCut<'a>> {
        self.certify_world_accepted_scope(world, std::slice::from_ref(relation), system).await?;
        Ok(OwnedWorldAcceptedCut { held: self, world: world.id, relation, system })
    }

    /// Certify the same protected publication against every explicitly selected relation.
    pub async fn certify_world_accepted_scope(
        &self, world: &rtdb_fold::OwnedWorld, relations: &[rtdb_types::OwnedRelation], system: Timestamp,
    ) -> Result<Timestamp> {
        Ok(self.certify_world_clock_publication(world, relations, system).await?.1)
    }

    pub async fn certify_world_clock_publication(
        &self, world: &rtdb_fold::OwnedWorld, relations: &[rtdb_types::OwnedRelation], system: Timestamp,
    ) -> Result<(TransactionKey, Timestamp)> {
        let unavailable = rtdb_fold::OwnedWorld::unavailable;
        if system <= world.inherited_system() { return Err(unavailable()); }
        let context = self.admit_world_accepted_scope(world, relations, system).await?;
        let at = context.with_owned_system_cut(system, &context.cancellation)?;
        let (reading, publication) = rtdb_query::read_owned_world_clock_publication(at, &self.owner, world.id)
            .await?.filter(|(_, publication)| publication.system_time == system).ok_or_else(unavailable)?;
        if self.read_certified_world_clock(&context, world, relations, publication).await? != reading {
            return Err(unavailable());
        }
        Ok((publication, reading))
    }

    pub async fn certify_world_clock_at(
        &self, world: &rtdb_fold::OwnedWorld, relations: &[rtdb_types::OwnedRelation],
        publication: TransactionKey,
    ) -> Result<Timestamp> {
        let unavailable = rtdb_fold::OwnedWorld::unavailable;
        if world.inherited_position().tx_id >= publication.tx_id
            || !world.inherited_position().at_or_before(publication)
        {
            return Err(unavailable());
        }
        let context = self.admit_world_accepted_scope(world, relations, publication.system_time).await?;
        self.read_certified_world_clock(&context, world, relations, publication).await
    }

    async fn read_certified_world_clock(
        &self, context: &Arc<QueryContext>, world: &rtdb_fold::OwnedWorld,
        relations: &[rtdb_types::OwnedRelation], publication: TransactionKey,
    ) -> Result<Timestamp> {
        let unavailable = rtdb_fold::OwnedWorld::unavailable;
        let at = context.with_owned_transaction_cut(publication, &context.cancellation)?;
        let (registration, _schema) = rtdb_query::read_owned_world(Arc::clone(&at), &self.owner, world.id)
            .await?.ok_or_else(unavailable)?;
        let (reading, _) = rtdb_query::read_owned_world_clock_publication(at, &self.owner, world.id)
            .await?.filter(|(reading, event)| *event == publication && world.admits_clock_publication(*reading, publication.system_time))
            .ok_or_else(unavailable)?;
        if &registration != world { return Err(unavailable()); }
        self.check_relations(relations)?;
        Ok(reading)
    }

    /// Seek the protected clock history by logical reading over original positions.
    pub async fn select_world_accepted_scope(
        &self, world: &rtdb_fold::OwnedWorld, relations: &[rtdb_types::OwnedRelation], requested: Timestamp,
    ) -> Result<Option<(TransactionKey, Timestamp)>> {
        let context = self.admit_world_accepted_scope(world, relations, self.present.system_time).await?;
        let selected = rtdb_query::select_owned_world_clock(
            &context, &self.owner, world.id, world.inherited_position(), world.initial_clock(), requested,
        ).await?;
        if let Some((publication, reading)) = selected {
            self.admit_world_accepted_scope(world, relations, publication.system_time).await?;
            if self.read_certified_world_clock(&context, world, relations, publication).await? != reading {
                return Err(rtdb_fold::OwnedWorld::unavailable());
            }
        } else {
            self.admit_world_accepted_scope(world, relations, world.inherited_system()).await?;
        }
        Ok(selected)
    }

    async fn admit_world_accepted_scope(
        &self, world: &rtdb_fold::OwnedWorld, relations: &[rtdb_types::OwnedRelation], system: Timestamp,
    ) -> Result<Arc<QueryContext>> {
        let unavailable = rtdb_fold::OwnedWorld::unavailable;
        self.require_unscoped_root()?;
        self.admit_read().await?;
        if !(1..=32).contains(&relations.len()) || !world.mode.is_writable() || world.dropped
            || relations.iter().any(|relation| !relation.is_root_data() || world.schemas.relation(relation)
                .is_none_or(|schema| schema.lifetime_micros().is_some()
                    || (schema.has_opaque_columns() && !relation.admits_world_ciphertext_points(schema))))
            || system < world.inherited_system() || system > self.present.system_time
        {
            return Err(unavailable());
        }
        let (current, _schema) = self.world_registration(world.id).await?.ok_or_else(unavailable)?;
        if &current != world { return Err(unavailable()); }
        self.world_merged_changes(world.id, relations, system, system, 1).await?;
        self.guard_context(Arc::clone(&self.context), relations)
    }

    pub async fn world_application_publication(
        &self, world: rtdb_types::Iid,
    ) -> Result<Option<(Timestamp, TransactionKey)>> {
        self.require_unscoped_root()?;
        self.admit_read().await?;
        let publication = rtdb_query::read_owned_world_clock_publication(
            Arc::clone(&self.context), &self.owner, world,
        ).await?;
        self.check()?;
        Ok(publication)
    }

    pub async fn read_world_shadow(
        &self, world: rtdb_types::Iid, relation: &rtdb_types::OwnedRelation, id: &rtdb_types::EntityId,
        valid_at: Timestamp, observed: bool,
    ) -> Result<OwnedWorldShadowRead> {
        self.read_world_shadow_at(world, relation, id, valid_at, self.present.system_time, observed).await
    }

    async fn read_world_shadow_at(
        &self, world: rtdb_types::Iid, relation: &rtdb_types::OwnedRelation, id: &rtdb_types::EntityId,
        valid_at: Timestamp, system: Timestamp, observed: bool,
    ) -> Result<OwnedWorldShadowRead> {
        self.require_unscoped_root()?;
        self.admit_read().await?;
        let context = self.relation_context(relation)?;
        let context = if system == self.present.system_time { context }
            else { context.with_owned_system_cut(system, &context.cancellation)? };
        self.read_world_shadow_in_context(context, world, relation, id, valid_at, system, observed).await
    }

    async fn read_world_shadow_in_context(
        &self, context: Arc<QueryContext>, world: rtdb_types::Iid, relation: &rtdb_types::OwnedRelation,
        id: &rtdb_types::EntityId, valid_at: Timestamp, system: Timestamp, observed: bool,
    ) -> Result<OwnedWorldShadowRead> {
        let valid = rtdb_types::Interval::at(valid_at)?;
        let root = relation;
        let relation = root.in_world(world)?;
        let mut row = None;
        let mut local_revision = None;
        let mut local_version = None;
        if let Some(mut cursor) = rtdb_query::open_owned_assertion_point(
            Arc::clone(&context), &self.owner, &relation, id, Some(valid), false,
        ).await? {
            while let Some(batch) = cursor.next_batch().await? {
                if batch.batch().num_rows() == 0 { continue; }
                if row.is_some() || batch.batch().num_rows() != 1 {
                    return Err(rtdb_fold::OwnedWorld::unavailable());
                }
                let revision = rtdb_query::owned_row_revision(batch.batch(), 0, id, &self.context.memory)?;
                if revision > system { return Err(rtdb_fold::OwnedWorld::unavailable()); }
                local_revision = Some(revision);
                if observed {
                    let position = rtdb_query::owned_row_event_position(batch.batch(), 0)?;
                    local_version = Some(rtdb_types::OwnedPointVersion { history: revision, position });
                }
                row = Some(batch);
            }
        }
        if let Some(revision) = local_revision {
            self.check_point_purge_floor(root, id, revision).await?;
        }
        context.check_cancelled()?;
        let witness = if let Some(scope) = self.witness_scope.filter(|_| observed) {
            let (registered, _charge) = self.world_registration(world).await?
                .filter(|(record, _)| !record.dropped && record.until > self.present.system_time)
                .ok_or_else(rtdb_fold::OwnedWorld::unavailable)?;
            let database = self.context.catalog.database(&self.database)?;
            let [snapshot] = database.partitions() else { return Err(rtdb_fold::OwnedWorld::unavailable()); };
            let purge_frontier = snapshot.relation_event_frontier(&root.purge_table(&self.owner))?;
            Some(OwnedWorldWitness {
                world, pin: registered.pin, relation, purge_frontier, scope,
                observation: OwnedWorldObservation::Point { id: id.clone(), valid_at, revision: local_version },
                until: self.witness_until.min(registered.until),
            })
        } else {
            None
        };
        Ok(OwnedWorldShadowRead { row, witness })
    }

    pub async fn open_world_shadow_boundaries(
        &self, world: rtdb_types::Iid, relation: &rtdb_types::OwnedRelation, id: &rtdb_types::EntityId,
        valid: rtdb_types::Interval,
    ) -> Result<Option<QueryCursor>> {
        let (admitted, _charge) = self.world_registration(world).await?
            .filter(|(world, _)| !world.dropped && world.until > self.present.system_time)
            .ok_or_else(rtdb_fold::OwnedWorld::unavailable)?;
        rtdb_query::open_owned_valid_boundaries(
            self.relation_context(relation)?, &self.owner, &relation.in_world(admitted.id)?,
            id, valid, self.present.system_time,
        ).await
    }

    pub fn close(&self) { self.cancellation.cancel(); }
    pub fn check(&self) -> Result<()> { self.context.check_cancelled() }

    /// A release fence for the selected logical relations at this hold.
    pub fn relation_release_guard<'a>(
        &self, relations: impl IntoIterator<Item = &'a rtdb_types::OwnedRelation>,
    ) -> Result<Arc<dyn Fn() -> Result<()> + Send + Sync>> {
        self.relation_release_guard_for(relations, false)
    }

    fn relation_release_guard_for<'a>(
        &self, relations: impl IntoIterator<Item = &'a rtdb_types::OwnedRelation>, present_point: bool,
    ) -> Result<Arc<dyn Fn() -> Result<()> + Send + Sync>> {
        let database = self.retained_root_context().catalog.database(&self.database)?;
        let [snapshot] = database.partitions() else {
            return Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb.owned/read-purged", "The held cut has no single purge frontier"));
        };
        let obsolete = rtdb_types::OwnedRelation::obsolete_purge_table(&self.owner);
        if snapshot.contains_table(&obsolete) {
            return Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb.owned/purge-history-reset", "Owner-wide purge history requires a reset before native held reads"));
        }
        let frontiers = relations.into_iter().map(|relation| {
            self.require_live_root_scope(relation)?;
            let root = relation.root_relation();
            let logical = root.as_ref().unwrap_or(relation);
            let lifetime = logical.lifetime_table(&self.owner);
            let governed = snapshot.contains_table(&lifetime);
            if governed && (!present_point || root.is_some() || self.historical.is_some()) {
                return Err(lifetime_read_unavailable());
            }
            let table = logical.purge_table(&self.owner);
            let expected = snapshot.relation_event_frontier(&table)?;
            let lifetime_frontier = governed.then(|| snapshot.relation_event_frontier(&lifetime)).transpose()?;
            Ok((table, expected, lifetime, lifetime_frontier))
        }).collect::<Result<Vec<_>>>()?;
        let charge = self.context.memory.reserve(frontiers.len() * 512)?;
        let node = self.node.clone();
        let database = self.database.clone();
        let placement = self.attachment.clone();
        let context = Arc::clone(&self.context);
        Ok(Arc::new(move || {
            let _charge = &charge;
            context.check_cancelled()?;
            node.attached_database(&database, Some(&placement))?;
            // The held relations' fences live in the writer's head, which this synchronous check cannot read.
            Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb.owned/read-purged",
                format!("The {} held relations cannot be re-checked on a placed attachment", frontiers.len())))
        }))
    }

    pub fn check_relation(&self, relation: &rtdb_types::OwnedRelation) -> Result<()> {
        self.check_relations([relation])
    }

    pub fn check_relations<'a>(&self, relations: impl IntoIterator<Item = &'a rtdb_types::OwnedRelation>) -> Result<()> {
        let guard = self.relation_release_guard(relations)?;
        guard()
    }

    fn guard_context<'a>(
        &self, context: Arc<QueryContext>, relations: impl IntoIterator<Item = &'a rtdb_types::OwnedRelation>,
    ) -> Result<Arc<QueryContext>> {
        let guard = self.relation_release_guard(relations)?;
        let context = context.with_owned_read_guard(guard);
        context.check_cancelled()?;
        Ok(context)
    }

    fn relation_context(&self, relation: &rtdb_types::OwnedRelation) -> Result<Arc<QueryContext>> {
        self.guard_context(Arc::clone(&self.context), [relation])
    }

    pub fn check_live_point_relation(&self, relation: &rtdb_types::OwnedRelation) -> Result<()> {
        self.relation_release_guard_for([relation], true)?()
    }

    /// Prevents returning bytes from an older archive or historical cut after an ordered erase.
    pub async fn check_point_purge_floor(
        &self, relation: &rtdb_types::OwnedRelation, id: &rtdb_types::EntityId, system: Timestamp,
    ) -> Result<()> {
        self.point_purge_guard(relation, id.into(), system, false).await.map(|_| ())
    }

    /// A retained point applies the live relation fence before reopening its older data.
    pub async fn parent_point_release_guard(
        &self, relation: &rtdb_types::OwnedRelation, id: &rtdb_types::EntityId, system: Timestamp,
    ) -> Result<Arc<dyn Fn() -> Result<()> + Send + Sync>> {
        self.point_purge_guard(relation, id.into(), system, true).await
    }

    async fn point_purge_guard(
        &self, relation: &rtdb_types::OwnedRelation, id: EntityIdRef<'_>, system: Timestamp,
        present_point: bool,
    ) -> Result<Arc<dyn Fn() -> Result<()> + Send + Sync>> {
        self.admit_access().await?;
        let guard = self.relation_release_guard_for([relation], present_point)?;
        let context = Arc::clone(self.retained_root_context()).with_owned_read_guard(Arc::clone(&guard));
        if rtdb_query::owned_purge_floor_for(Arc::clone(&context), &self.owner, relation, id)
            .await?.is_some_and(|floor| system < floor)
        {
            return Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb.owned/read-purged", "The requested cut precedes its ordered erase"));
        }
        context.check_cancelled()?;
        Ok(guard)
    }

    /// Observe the retained parent and, for a held world, the complete local overlay relation.
    pub async fn world_relation_witnesses<'a>(
        &self, world: rtdb_types::Iid, relations: impl IntoIterator<Item = &'a rtdb_types::OwnedRelation>,
    ) -> Result<Vec<OwnedWorldWitness>> {
        self.world_relation_checks(world, relations, true).await
    }

    /// Observe only the parent pin and the relation's purge frontier.
    pub async fn world_parent_witness(
        &self, world: rtdb_types::Iid, relation: &rtdb_types::OwnedRelation,
    ) -> Result<OwnedWorldWitness> {
        self.world_relation_checks(world, [relation], false).await?
            .pop().ok_or_else(rtdb_fold::OwnedWorld::unavailable)
    }

    async fn world_relation_checks<'a>(
        &self, world: rtdb_types::Iid, relations: impl IntoIterator<Item = &'a rtdb_types::OwnedRelation>,
        include_overlay: bool,
    ) -> Result<Vec<OwnedWorldWitness>> {
        let unavailable = rtdb_fold::OwnedWorld::unavailable;
        let (registered, _charge) = self.world_registration(world).await?
            .filter(|(record, _)| !record.dropped && record.until > self.present.system_time)
            .ok_or_else(unavailable)?;
        let scope = self.witness_scope.ok_or_else(unavailable)?;
        let database = self.context.catalog.database(&self.database)?;
        let [snapshot] = database.partitions() else { return Err(unavailable()); };
        if snapshot.contains_table(&rtdb_types::OwnedRelation::obsolete_purge_table(&self.owner)) {
            return Err(unavailable());
        }
        let mut selected = Vec::new();
        for relation in relations {
            self.check_relation(relation)?;
            if selected.len() == 32 { return Err(unavailable()); }
            let local = relation.in_world(world)?;
            let local_frontier = (include_overlay && registered.mode.is_writable())
                .then(|| snapshot.relation_event_frontier(&local.table(&self.owner))).transpose()?;
            selected.push(OwnedWorldWitness {
                world, pin: registered.pin, relation: local, scope,
                observation: OwnedWorldObservation::Relation { local_frontier },
                purge_frontier: snapshot.relation_event_frontier(&relation.purge_table(&self.owner))?,
                until: self.witness_until.min(registered.until),
            });
        }
        Ok(selected)
    }

    fn relation_witness(&self, relation: &rtdb_types::OwnedRelation) -> Result<Option<OwnedRangeWitness>> {
        self.relation_witness_for(relation, false, None)
    }

    fn relation_witness_for(
        &self, relation: &rtdb_types::OwnedRelation, lifetime: bool, expiry: Option<Timestamp>,
    ) -> Result<Option<OwnedRangeWitness>> {
        let guard = self.relation_release_guard_for([relation], lifetime)?;
        guard()?;
        let Some(scope) = self.witness_scope else { return Ok(None); };
        let database = self.context.catalog.database(&self.database)?;
        let [snapshot] = database.partitions() else {
            return Err(Anomaly::incorrect("rtdb.owned/range-witness", "An owned range witness requires one held partition"));
        };
        let frontier = snapshot.relation_event_frontier(&relation.table(&self.owner))?;
        if snapshot.tx_basis() != Some(self.present) {
            return Err(Anomaly::incorrect("rtdb.owned/range-witness", "The exact owned range basis is unavailable"));
        }
        guard()?;
        Ok(Some(OwnedRangeWitness {
            relation: relation.clone(), basis: self.present, scope, frontier,
            until: expiry.map_or(self.witness_until, |expiry| expiry.min(self.witness_until)), region: None,
            revealed: None,
        }))
    }

    async fn admit_read(&self) -> Result<()> {
        if self.historical.is_some() { return Err(historical_owned_read::unavailable()); }
        self.admit_access().await
    }

    async fn admit_root_system(&self, relation: &rtdb_types::OwnedRelation, system: Timestamp) -> Result<bool> {
        self.admit_access().await?;
        let at_head = self.historical.is_none() && system == self.present.system_time;
        self.require_scoped_relation(relation)?;
        if let Some(scope) = &self.historical {
            if system != scope.publication.system_time {
                return Err(historical_owned_read::unavailable());
            }
        } else if !at_head {
            self.certify_historical_cut(relation, system).await?;
        }
        Ok(at_head)
    }

    fn retained_root_context(&self) -> &Arc<QueryContext> {
        self.historical.as_ref().map_or(&self.context, |scope| &scope.root_context)
    }

    fn require_live_root_scope(&self, relation: &rtdb_types::OwnedRelation) -> Result<()> {
        if self.scoped_root.as_ref().is_some_and(|scope| !scope.contains(relation)) {
            return Err(scoped_root_denied());
        }
        Ok(())
    }

    fn require_scoped_relation(&self, relation: &rtdb_types::OwnedRelation) -> Result<()> {
        self.require_live_root_scope(relation)?;
        if self.historical.as_ref().is_some_and(|scope| !scope.relations.contains(relation)) {
            return Err(historical_owned_read::unavailable());
        }
        Ok(())
    }

    async fn admit_access(&self) -> Result<()> {
        self.check()?;
        self.node.admit(&self.database, DatabaseAccess::Read, self.identity.as_ref(), &self.cancellation).await?;
        if self.identity.user() != Some(self.owner.as_str()) {
            return Err(Anomaly::new(AnomalyCategory::Forbidden, "rtdb.owned/read-owner", "The captured read belongs to another authenticated principal"));
        }
        self.check()
    }
}

fn scoped_root_denied() -> Anomaly {
    Anomaly::new(AnomalyCategory::Forbidden, "rtdb.owned/read-scope",
        "The held Root read does not admit the requested relation or operation")
}

fn lifetime_read_unavailable() -> Anomaly {
    Anomaly::new(AnomalyCategory::Unavailable, "rtdb.owned/lifetime-uncovered",
        "The owned lifetime requires a point at the original store-issued present")
}

impl Drop for OwnedReadSession {
    fn drop(&mut self) { self.close(); }
}

/// A certified earlier coordinate tied to the original hold and relation.
pub struct OwnedWorldAcceptedCut<'a> {
    held: &'a OwnedReadSession,
    world: rtdb_types::Iid,
    relation: &'a rtdb_types::OwnedRelation,
    system: Timestamp,
}

impl OwnedWorldAcceptedCut<'_> {
    pub fn system_time(&self) -> Timestamp { self.system }

    pub async fn boundaries(
        &self, id: &rtdb_types::EntityId, valid: rtdb_types::Interval,
    ) -> Result<Option<QueryCursor>> {
        rtdb_query::open_owned_valid_boundaries(
            self.held.relation_context(self.relation)?, &self.held.owner,
            &self.relation.in_world(self.world)?, id, valid, self.system,
        ).await
    }

    pub async fn overlay_range(
        &self, path: &rtdb_types::OwnedRelation, request: rtdb_ordered_index::OwnedRangeRequest<'_>, valid: Timestamp,
    ) -> Result<rtdb_ordered_index::OwnedRangePage> {
        let context = self.held.relation_context(self.relation)?;
        let context = context.with_owned_system_cut(self.system, &context.cancellation)?;
        let overlay = self.relation.in_world(self.world)?;
        let result = rtdb_ordered_index::owned_range(
            context, &self.held.owner, &overlay, path,
            rtdb_ordered_index::RowBounds::Compound(request), Some(valid),
        ).await?;
        self.held.check_relation(self.relation)?;
        Ok(result)
    }

    pub async fn overlay_identities(
        &self, valid: Timestamp, after: &rtdb_types::OwnedIdentityScan<'_>, fetch: usize,
    ) -> Result<rtdb_query::OwnedIdentityCandidates> {
        self.held.rows().world_identity_candidates_at(self.world, self.relation, self.system, valid, after, fetch).await
    }

    pub async fn overlay_identity_page_output(
        &self, valid: Timestamp, after: &rtdb_types::OwnedIdentityScan<'_>, limit: usize,
    ) -> Result<OwnedIdentityPageOutput> {
        self.held.rows().world_identity_page_output_at(self.world, self.relation, self.system, valid, after, limit).await
    }

    pub async fn shadow(
        &self, id: &rtdb_types::EntityId, valid: Timestamp,
    ) -> Result<OwnedWorldShadowRead> {
        self.held.read_world_shadow_at(self.world, self.relation, id, valid, self.system, false).await
    }
}

pub struct OwnedWorldShadowRead {
    pub row: Option<rtdb_columnar::OwnedBatch>,
    pub witness: Option<OwnedWorldWitness>,
}

#[derive(Clone)]
pub struct OwnedWorldWitness {
    world: rtdb_types::Iid,
    pin: rtdb_types::Iid,
    relation: rtdb_types::OwnedRelation,
    observation: OwnedWorldObservation,
    scope: rtdb_format::PlacedAttemptScope,
    until: Timestamp,
    purge_frontier: i64,
}

#[derive(Clone)]
enum OwnedWorldObservation {
    Point { id: rtdb_types::EntityId, valid_at: Timestamp, revision: Option<rtdb_types::OwnedPointVersion> },
    Relation { local_frontier: Option<i64> },
}

impl OwnedWorldWitness {
    pub fn purge_frontier(&self) -> i64 { self.purge_frontier }

    pub fn matches_scope(&self, scope: rtdb_format::PlacedAttemptScope) -> bool { self.scope == scope }

    pub fn is_absent_point(
        &self, relation: &rtdb_types::OwnedRelation, id: &rtdb_types::EntityId, at: Option<Timestamp>,
    ) -> bool {
        self.relation.root_relation().as_ref() == Some(relation)
            && matches!(&self.observation,
                OwnedWorldObservation::Point { id: observed, valid_at, revision: None }
                    if observed == id && at.is_none_or(|at| at == *valid_at))
    }

    pub fn allocation_bound(&self) -> usize {
        use rtdb_types::EntityId;
        let point = match &self.observation {
            OwnedWorldObservation::Point { id, .. } => Some(id),
            OwnedWorldObservation::Relation { .. } => None,
        };
        let bytes = match point {
            Some(EntityId::String(id)) => id.len(),
            Some(EntityId::Keyword(id)) => id.as_str().len(),
            Some(EntityId::Binary(id)) => id.len(),
            _ => 0,
        };
        bytes.saturating_add(self.relation.name().len()).saturating_add(1024)
    }
}

#[cfg(test)]
#[test]
fn world_witness_matches_only_its_original_history_and_writer_epoch() {
    use rtdb_types::{Iid, OwnedRelation};
    use rtdb_format::PlacedAttemptScope;

    let world = Iid([1; 16]);
    let scope = PlacedAttemptScope::new("history-a", 1).unwrap();
    let witness = OwnedWorldWitness {
        world,
        pin: Iid([2; 16]),
        relation: OwnedRelation::new("facts").unwrap().in_world(world).unwrap(),
        observation: OwnedWorldObservation::Relation { local_frontier: Some(0) },
        scope,
        until: Timestamp(42),
        purge_frontier: 0,
    };
    assert!(witness.matches_scope(scope));
    assert!(!witness.matches_scope(PlacedAttemptScope::new("history-a", 2).unwrap()));
    assert!(!witness.matches_scope(PlacedAttemptScope::new("history-b", 1).unwrap()));
}

#[cfg(test)]
#[test]
fn world_create_absence_matches_the_observed_valid_instant() {
    use rtdb_types::{EntityId, Iid, OwnedRelation};
    use rtdb_format::PlacedAttemptScope;

    let world = Iid([1; 16]);
    let relation = OwnedRelation::new("facts").unwrap();
    let id = EntityId::String("one".into());
    let witness = OwnedWorldWitness {
        world,
        pin: Iid([2; 16]),
        relation: relation.in_world(world).unwrap(),
        observation: OwnedWorldObservation::Point { id: id.clone(), valid_at: Timestamp(12), revision: None },
        scope: PlacedAttemptScope::new("history", 1).unwrap(),
        until: Timestamp(42),
        purge_frontier: 0,
    };
    assert!(witness.is_absent_point(&relation, &id, Some(Timestamp(12))));
    assert!(!witness.is_absent_point(&relation, &id, Some(Timestamp(11))));
}

pub struct OwnedForkCut {
    root_point: Option<rtdb_types::OwnedPointVersion>,
    public_root: bool,
    exact_retained: bool,
    live: Option<TransactionKey>,
    /// The hold's own position: the publication a historical hold selected,
    /// else its present. A cut no other basis replaces is at it (T7).
    held: TransactionKey,
    issued_on: TransactionKey,
    publication: Option<TransactionKey>,
    retained_world: Option<RetainedWorldCut>,
    renewal: bool,
    until: Timestamp,
    scope: rtdb_format::PlacedAttemptScope,
}

#[derive(Clone, Copy)]
enum RetainedWorldCut {
    Parent(rtdb_types::Iid, rtdb_types::Iid),
    Overlay(rtdb_types::Iid, rtdb_types::Iid, TransactionKey, Timestamp),
}

impl OwnedForkCut {
    /// The basis's system time, a coordinate of [`Self::positioned_basis`].
    pub fn basis(&self) -> Timestamp { self.positioned_basis().system_time }
    pub fn original_root_point(&mut self, point: Option<rtdb_types::OwnedPointVersion>) {
        self.root_point = point;
    }
    pub fn live(&self) -> Option<TransactionKey> { self.live }
    pub fn is_publication(&self) -> bool { self.publication.is_some() }
    /// The transaction the cut is at, named by its position: a retained
    /// overlay's publication, else the selected publication, else the live
    /// basis, else the hold's own position (a historical hold's selected
    /// publication). Ties share a system time, so a cut never names its basis
    /// by time alone (T7).
    pub fn positioned_basis(&self) -> TransactionKey {
        match self.retained_world {
            Some(RetainedWorldCut::Overlay(_, _, publication, _)) => publication,
            _ => self.publication.or(self.live).unwrap_or(self.held),
        }
    }
    pub fn overlay(&self) -> Option<(rtdb_types::Iid, rtdb_types::Iid, Timestamp)> {
        match self.retained_world {
            Some(RetainedWorldCut::Overlay(world, pin, _, clock)) => Some((world, pin, clock)),
            Some(RetainedWorldCut::Parent(..)) | None => None,
        }
    }
    pub fn retained_parent(&self) -> Option<(rtdb_types::Iid, rtdb_types::Iid)> {
        match self.retained_world {
            Some(RetainedWorldCut::Parent(world, pin)) => Some((world, pin)),
            Some(RetainedWorldCut::Overlay(..)) | None => None,
        }
    }
    pub fn is_renewal(&self) -> bool { self.renewal }
    pub fn matches_basis(&self, basis: TransactionKey) -> bool {
        self.positioned_basis() == basis
            && basis.tx_id <= self.issued_on.tx_id && basis.system_time <= self.issued_on.system_time
    }
    pub fn admits_overlay(&self, media: TransactionKey, selected: TransactionKey) -> bool {
        let Some(RetainedWorldCut::Overlay(_, _, publication, _)) = self.retained_world else { return false; };
        publication == selected && selected.at_or_before(media) && media.at_or_before(self.issued_on)
    }

    pub fn until(&self) -> Timestamp { self.until }
    pub fn scope(&self) -> rtdb_format::PlacedAttemptScope { self.scope }
}

#[derive(Clone, Copy)]
pub enum WorldClockRequest {
    Retained,
    Held { start: Option<Timestamp> },
    Proposal,
}

/// Local admission never submitted. Ordered results have a known disposition.
pub enum OwnedWorldRegistrationOutcome {
    Refused(Anomaly),
    Ordered(TransactionResult),
}

pub struct OwnedWorldFork {
    pub world: rtdb_types::Iid,
    pub pin: rtdb_types::Iid,
    pub previous: Option<rtdb_types::Iid>,
    pub sibling: Option<rtdb_types::Iid>,
    pub cut: OwnedForkCut,
    pub requested: WorldClockRequest,
    pub deadline: Timestamp,
    pub attempt: String,
    pub fingerprint: [u8; 32],
    pub controls: Vec<rtdb_tx::HostedControlWrite>,
    pub root: Option<OwnedRootSection>,
}

impl OwnedWorldFork {
    pub fn shortens_proposal(&self) -> bool {
        matches!(self.requested, WorldClockRequest::Proposal) && self.cut.is_renewal()
            && self.previous.is_some()
            && self.root.as_ref().and_then(|root| root.publication.as_ref())
                .is_some_and(|publication| publication.has_single_fact(|op| matches!(op, TxOp::OwnedDelete { .. })))
    }
}


#[derive(Default)]
pub struct OwnedRootSection {
    pub clock_slot: Option<rtdb_tx::OwnedClockSlot>,
    pub proposal_overlay: bool,
    pub proposal_land: bool,
    pub refusal: Vec<rtdb_tx::HostedControlWrite>,
    pub proposal_close: bool,
    pub checks: Vec<TxOp>,
    pub publication: Option<OwnedRootPublication>,
}

#[derive(Default)]
pub struct OwnedWorldObservations {
    pub checks: Vec<OwnedWorldWitness>,
    pub clocks: Vec<(rtdb_fold::WorldClockLimit, Timestamp)>,
}

pub struct OwnedRootPublication {
    pub attempt: String,
    pub writes: Vec<TxOp>,
}

impl OwnedRootPublication {
    fn has_single_fact(&self, admit: impl FnOnce(&TxOp) -> bool) -> bool {
        let mut facts = self.writes.iter().filter(|op| !rtdb_tx::is_root_partition_frontier(op) && !rtdb_tx::is_public_root_version_marker(op));
        facts.next().is_some_and(admit) && facts.next().is_none()
    }
}

pub struct OwnedWorldSection {
    pub world: rtdb_types::Iid,
    pub parent_pin: rtdb_types::Iid,
    pub parent_basis: TransactionKey,
    pub checks: Vec<OwnedWorldWitness>,
    pub attempt: String,
    pub expected_clock: Option<Timestamp>,
    pub effect: OwnedWorldEffect,
}

pub enum OwnedWorldEffect {
    SettleProposal,
    Overlay(Vec<OwnedWorldWrite>),
    TimedOverlay { at: Timestamp, writes: Vec<OwnedWorldWrite> },
    Clock(Timestamp),
    Drop,
}

pub struct OwnedWorldWrite {
    pub relation: rtdb_types::OwnedRelation,
    pub id: rtdb_types::EntityId,
    pub shadow: rtdb_fold::WorldShadow,
    pub create_only: bool,
    pub valid: Option<rtdb_types::Interval>,
    pub ordered_keys: Option<Vec<u8>>,
}

pub struct NativeSession {
    pub(crate) state: Session,
    pub(crate) service: Arc<NativeSessionService>,
}
impl NativeSession {

    /// Waits up to [`REOPEN_WAIT`] for a reopen of the session's database ([`Node::reopen`]) to attach the replacement, so
    /// that a command arriving while the reopen has no attachment runs on the replacement.
    pub async fn reopen_settled(&self) {
        self.service.node.reopen_settled(self.state.database()).await;
    }

    pub fn state(&self) -> &Session { &self.state }
    pub fn state_mut(&mut self) -> &mut Session { &mut self.state }
    /// Identifies the placed replica history of this authenticated attachment.
    pub fn placed_history(&self) -> Result<Option<rtdb_format::PlacedAttemptScope>> {
        Ok(self.service.database()?.await_authority.codec().map(|codec| codec.scope()))
    }

    /// Apply a hosted nomination against the original held identity. The
    /// resolver decides eligibility and orders the relation replay floor.
    pub async fn sweep_owned_expired(
        &mut self, held: &OwnedReadSession, relation: rtdb_types::OwnedRelation,
        id: rtdb_types::EntityId, nomination: &str, deadline: Timestamp,
    ) -> Result<TransactionResult> {
        let scope = self.placed_history()?.ok_or_else(lifetime_read_unavailable)?;
        if self.state.user() != Some(held.owner.as_str())
            || !held.attachment.ptr_eq(&Arc::downgrade(&self.service.database()?))
        {
            return Err(lifetime_read_unavailable());
        }
        let (created, expiry) = held.rows().resolve_expiry_nomination(&relation, &id, nomination, scope, deadline).await?;
        self.state.execute_tx(vec![
            TxOp::owned_deadline(deadline),
            TxOp::OwnedSweepExpired { relation, id, created, expiry, scope },
        ], Default::default()).await
    }

    pub async fn register_owned_world_checked(
        &mut self, record: &rtdb_fold::OwnedWorld, fork: OwnedWorldFork,
    ) -> Result<OwnedWorldRegistrationOutcome> {
        let (ops, _charge) = match self.checked_world_registration(record, fork) {
            Ok(prepared) => prepared,
            Err(error) => return Ok(OwnedWorldRegistrationOutcome::Refused(error)),
        };
        self.state.execute_tx(ops, Default::default()).await.map(OwnedWorldRegistrationOutcome::Ordered)
    }

    fn checked_world_registration(
        &self, record: &rtdb_fold::OwnedWorld, fork: OwnedWorldFork,
    ) -> Result<(Vec<TxOp>, Arc<rtdb_columnar::MemoryReservation>)> {
        let until = fork.deadline.min(fork.cut.until).min(record.until);
        let inherited = record.inherited_clock();
        let requested = match fork.requested {
            WorldClockRequest::Retained => rtdb_fold::WorldClockMode::Retained,
            WorldClockRequest::Held { start } => rtdb_fold::WorldClockMode::Held { start: start.unwrap_or(inherited) },
            WorldClockRequest::Proposal => rtdb_fold::WorldClockMode::Proposal,
        };
        use rtdb_tx::OwnedForkRoot;
        let proposal_publication = requested == rtdb_fold::WorldClockMode::Proposal
            && fork.cut.is_publication() && fork.root.is_some();
        let held_publication = matches!(fork.requested, WorldClockRequest::Held { start: None })
            && fork.cut.is_publication() && fork.root.is_some() && fork.previous.is_none();
        let proposal_hold = requested == rtdb_fold::WorldClockMode::Proposal
            && fork.cut.is_renewal() && fork.previous.is_some();
        let root = match &fork.root {
            Some(_) if fork.shortens_proposal() => OwnedForkRoot::ProposalShorten,
            Some(section) if proposal_hold && section.publication.is_some() => OwnedForkRoot::ProposalHold,
            Some(section) if section.publication.is_some() && fork.sibling.is_some() && fork.cut.is_renewal() =>
                OwnedForkRoot::WritesSibling,
            Some(section) if section.publication.is_some() && fork.previous.is_some() && fork.cut.is_renewal() =>
                OwnedForkRoot::WritesRenewal,
            Some(section) if section.publication.is_some() && fork.previous.is_some() => OwnedForkRoot::WritesAdvance,
            Some(section) if proposal_publication && section.publication.is_some() => OwnedForkRoot::ProposalWrites,
            Some(section) if section.publication.is_some() => OwnedForkRoot::Writes,
            Some(_) if proposal_publication => OwnedForkRoot::ProposalControls,
            Some(_) => OwnedForkRoot::Controls,
            None => OwnedForkRoot::None,
        };
        let requires_live_tip = record.initial_clock() > inherited
            || (requested == rtdb_fold::WorldClockMode::Proposal && !proposal_publication && !proposal_hold);
        let requires_tip = requires_live_tip || proposal_publication
            || (root != OwnedForkRoot::None && !fork.cut.is_renewal() && !held_publication
                && !fork.cut.exact_retained && record.parent_publication == Some(record.basis.system_time));
        let effects = fork.controls.len()
            .saturating_add(fork.root.as_ref().map_or(0, |section| section.checks.len()
                .saturating_add(if section.refusal.is_empty() { 0 } else { section.refusal.len() + 3 })))
            .saturating_add(fork.root.as_ref().and_then(|section| section.publication.as_ref()).map_or(0, |root| root.writes.len() + 1))
            .saturating_add(3 + usize::from(requires_tip));
        let overlay_source = fork.cut.overlay();
        let parent_source = fork.cut.retained_parent();
        let retaining_child = root == OwnedForkRoot::None && fork.previous.is_none()
            && fork.sibling.is_none();
        let can_seed_root = matches!(fork.requested, WorldClockRequest::Retained | WorldClockRequest::Held { start: None });
        let matches_archive = match (record.ancestor(), overlay_source) {
            (None, None) => fork.cut.matches_basis(record.basis)
                && parent_source.is_none_or(|(source, _)| retaining_child && can_seed_root && record.id != source),
            (Some(ancestor), Some((source, _, clock))) => record.id != source && ancestor.logical == clock
                && retaining_child && can_seed_root
                && fork.cut.admits_overlay(ancestor.basis, ancestor.publication),
            _ => false,
        };
        if record.id != fork.world || record.pin != fork.pin || !matches_archive
            || ((fork.previous.is_none() || fork.sibling.is_some()) != (record.pin == record.id)) || fork.controls.is_empty()
            || fork.previous.is_some_and(|pin| pin == record.pin || (record.mode.is_writable() && !proposal_hold))
            || record.mode != requested
            || (held_publication && !record.is_held_root_fork())
            || (requires_live_tip && fork.cut.live.is_none())
            || (fork.cut.is_publication() && (root == OwnedForkRoot::None
                || record.parent_publication != Some(fork.cut.basis())))
            || (fork.cut.exact_retained && (requested != rtdb_fold::WorldClockMode::Retained
                || root != OwnedForkRoot::Controls || fork.previous.is_some()
                || fork.root.as_ref().is_some_and(|section| !section.checks.is_empty() || !section.refusal.is_empty())))
            || effects > 4096 || !fork.controls.iter().any(rtdb_tx::HostedControlWrite::is_check)
            || (root == OwnedForkRoot::None && fork.controls.iter().any(|control| !control.is_check()))
            || ((held_publication || matches!(root, OwnedForkRoot::Controls | OwnedForkRoot::ProposalControls | OwnedForkRoot::ProposalWrites))
                && fork.controls.iter().all(rtdb_tx::HostedControlWrite::is_check))
            || (root == OwnedForkRoot::WritesAdvance && !fork.cut.is_publication())
            || (fork.cut.is_renewal() && !matches!(root, OwnedForkRoot::WritesRenewal | OwnedForkRoot::WritesSibling | OwnedForkRoot::ProposalHold | OwnedForkRoot::ProposalShorten))
            || fork.sibling.is_some_and(|sibling| sibling == record.id || fork.previous.is_none()
                || root != OwnedForkRoot::WritesSibling)
            || (root != OwnedForkRoot::None && ((fork.previous.is_some() && !matches!(root, OwnedForkRoot::WritesAdvance | OwnedForkRoot::WritesRenewal | OwnedForkRoot::WritesSibling | OwnedForkRoot::ProposalHold | OwnedForkRoot::ProposalShorten))
                || (requested != rtdb_fold::WorldClockMode::Retained && !proposal_publication && !proposal_hold && !held_publication)
                || (fork.cut.live.is_none() && !fork.cut.is_publication())))
            || fork.root.iter().flat_map(|section| &section.checks).any(|check| match check {
                TxOp::OwnedCheck { relation, .. } | TxOp::OwnedCheckRange { relation, .. }
                | TxOp::OwnedCheckCapacity { relation, .. } =>
                    !relation.is_root_data(),
                _ => true,
            })
            || fork.root.as_ref().and_then(|section| section.publication.as_ref()).is_some_and(|root| {
                root.attempt != fork.attempt || root.writes.is_empty() || root.writes.iter().any(|write| match write {
                    _ if rtdb_tx::is_root_partition_frontier(write) || rtdb_tx::is_public_root_version_marker(write) => false,
                    TxOp::OwnedInsertDocs { relation, .. } | TxOp::OwnedReplaceDocs { relation, .. }
                    | TxOp::OwnedArrowDocs { relation, .. } | TxOp::OwnedRelativePeriod { relation, .. } | TxOp::OwnedDelete { relation, .. } => !relation.is_root_data(),
                    _ => true,
                })
            })
            || self.placed_history()? != Some(fork.cut.scope)
        {
            return Err(rtdb_fold::OwnedWorld::unavailable());
        }
        let charge = self.service.node.memory().reserve(effects * (std::mem::size_of::<TxOp>() + 512))?;
        let mut ops = Vec::with_capacity(effects);
        ops.push(TxOp::owned_deadline(until));
        let refusal = if let Some(section) = fork.root {
            ops.extend(section.checks);
            ops.extend(section.publication.into_iter().flat_map(|root| root.writes));
            section.refusal
        } else {
            Vec::new()
        };
        ops.extend(fork.controls.into_iter().map(TxOp::HostedControl));
        if requires_tip {
            if fork.cut.root_point.map(|version| version.history) != record.parent_publication
                || (fork.cut.is_publication() && fork.cut.root_point.is_none_or(|version|
                    version.position.transaction != record.basis.tx_id))
            {
                return Err(rtdb_fold::OwnedWorld::unavailable());
            }
            ops.push(TxOp::OwnedCheck {
                relation: rtdb_types::OwnedRelation::new(if fork.cut.public_root {
                    rtdb_types::OWNED_PUBLIC_ROOT_VERSIONS_RELATION
                } else {
                    rtdb_types::OWNED_ROOT_PUBLICATION_RELATION
                })?,
                id: rtdb_types::EntityId::String("head".into()),
                valid_at: record.basis.system_time,
                expected: fork.cut.root_point,
                revealed: None,
            });
        }
        let marker = (!refusal.is_empty())
            .then(|| self.decision_attempt_marker(&fork.attempt, fork.fingerprint)).transpose()?;
        ops.push(TxOp::OwnedForkWorld { record: record.record(), previous: fork.previous, sibling: fork.sibling,
            overlay_source: parent_source.or_else(|| overlay_source.map(|(world, pin, _)| (world, pin))),
            attempt: fork.attempt, fingerprint: fork.fingerprint, root });
        if let Some(marker) = marker {
            ops.push(TxOp::HostedConstraintRefusal);
            ops.push(marker);
            ops.push(self.decision_receipt_head()?);
            ops.extend(refusal.into_iter().map(TxOp::HostedControl));
        }
        Ok((ops, charge))
    }

    fn decision_attempt_marker(&self, attempt: &str, fingerprint: [u8; 32]) -> Result<TxOp> {
        let relation = rtdb_types::OwnedRelation::new(rtdb_types::OWNED_ATTEMPT_RELATION)?;
        let documents = rtdb_tx::Documents::new(
            vec![rtdb_tx::attempt_marker_document(attempt, fingerprint)], self.service.node.memory(),
        )?;
        Ok(TxOp::OwnedInsertDocs {
            relation, documents, valid_from: Some(Timestamp::MIN), valid_to: Some(Timestamp::MAX),
        })
    }

    fn decision_receipt_head(&self) -> Result<TxOp> {
        let relation = rtdb_types::OwnedRelation::new(rtdb_types::OWNED_ROOT_PUBLICATION_RELATION)?;
        let documents = rtdb_tx::Documents::new(vec![rtdb_types::StructFields::from([
            ("_id".into(), rtdb_types::Value::Utf8("sync_receipt_head".to_owned())),
        ])], self.service.node.memory())?;
        Ok(TxOp::OwnedReplaceDocs {
            relation, documents, valid_from: Some(Timestamp::MIN), valid_to: Some(Timestamp::MAX),
        })
    }

    pub async fn commit_owned_world_batch(
        &mut self, sections: Vec<(Timestamp, OwnedWorldSection)>,
        root: OwnedRootSection, observed: OwnedWorldObservations, fingerprint: [u8; 32],
        controls: Vec<rtdb_tx::HostedControlWrite>, deadline: Timestamp,
    ) -> Result<TransactionResult> {
        let unavailable = rtdb_fold::OwnedWorld::unavailable;
        let terminal = sections.first().filter(|(_, section)| sections.len() == 1
            && matches!(&section.effect, OwnedWorldEffect::Drop)
            && section.checks.is_empty() && section.expected_clock.is_none());
        let delete_root = !root.proposal_close && terminal.is_some_and(|(_, section)| root.publication.as_ref().is_some_and(|root| {
            root.attempt == section.attempt && root.has_single_fact(|op| matches!(op,
                TxOp::OwnedDelete { relation, valid_from: None, valid_to: None, .. } if relation.is_root_data()
            ))
        })) && rtdb_tx::retained_delete_controls(&controls);
        let retained_release = delete_root || (terminal.is_some()
            && root.checks.is_empty() && root.publication.is_none()
            && rtdb_tx::retained_release_controls(&controls));
        let family_fence = controls.iter().any(rtdb_tx::HostedControlWrite::is_assertion_family_marker);
        let proposal_overlay = root.proposal_overlay;
        let proposal_close = root.proposal_close;
        let proposal_land = root.proposal_land || proposal_close;
        if (root.proposal_land && root.refusal.len() != 2)
            || (!root.refusal.is_empty() && !(proposal_land || proposal_overlay || delete_root))
        {
            return Err(unavailable());
        }
        let refusal = if !root.refusal.is_empty() {
            let attempt = &sections.first().ok_or_else(unavailable)?.1.attempt;
            Some(self.decision_attempt_marker(attempt, fingerprint)?)
        } else {
            None
        };
        if proposal_land && (sections.len() != 1 || proposal_overlay
            || !matches!(&sections[0].1.effect, OwnedWorldEffect::Drop)
            || (root.proposal_land && proposal_close)
            || if proposal_close {
                !sections[0].1.checks.is_empty()
                    || root.publication.as_ref().is_none_or(|root| root.attempt != sections[0].1.attempt
                        || !root.has_single_fact(|op| matches!(op,
                            TxOp::OwnedDelete { relation, valid_from: None, valid_to: None, .. } if relation.is_root_data()
                        )))
                    || !rtdb_tx::proposal_close_controls(&controls)
            } else {
                sections[0].1.expected_clock.is_none()
                    || root.publication.as_ref().is_none_or(|root| {
                        if root.attempt != sections[0].1.attempt { return true; }
                        let mut facts = root.writes.iter().filter(|op| {
                            !rtdb_tx::is_proposal_landing_frontier(op) && !rtdb_tx::is_root_partition_frontier(op) && !rtdb_tx::is_public_root_version_marker(op)
                        });
                        let mut rows = 0usize;
                        facts.any(|op| {
                            let Some(count) = rtdb_tx::proposal_landing_write_rows(op) else { return true; };
                            rows = rows.saturating_add(count);
                            rows > rtdb_tx::MAX_PROPOSAL_LAND_ROWS
                        }) || rows == 0
                    })
                    || !rtdb_tx::proposal_land_controls(&controls)
            })
        {
            return Err(unavailable());
        }
        if proposal_overlay && (sections.len() != 1
            || root.publication.as_ref().is_some_and(|root| {
                !family_fence || !root.writes.iter().all(rtdb_tx::proposal_family_root_write)
                    || !root.writes.iter().any(|op| matches!(op, TxOp::OwnedErase { .. }))
            })
            || match &sections[0].1.effect {
                OwnedWorldEffect::Overlay(_) => !rtdb_tx::proposal_overlay_controls(&controls, true),
                OwnedWorldEffect::SettleProposal => !rtdb_tx::proposal_overlay_controls(&controls, false),
                _ => true,
            })
        {
            return Err(unavailable());
        }
        if !(1..=8).contains(&sections.len()) || controls.is_empty()
            || (!retained_release && !proposal_overlay && !proposal_land && controls.iter().any(|control| !control.is_check() && !control.is_assertion_family_marker()))
            || root.checks.iter().any(|check| match check {
                TxOp::OwnedCheck { relation, .. } | TxOp::OwnedCheckRange { relation, .. } =>
                    relation.world().is_some() || relation.is_world_catalog(),
                TxOp::OwnedCheckCapacity { relation, .. } => relation.is_world_catalog()
                    || relation.world().is_some_and(|world| !proposal_overlay
                        || sections.first().is_none_or(|(_, section)| section.world != world)),
                _ => true,
            })
        {
            return Err(unavailable());
        }
        let scope = self.placed_history()?.ok_or_else(unavailable)?;
        let now = self.service.node.now();
        let mut until = deadline;
        let mut worlds = std::collections::BTreeSet::new();
        let mut attempts = std::collections::BTreeSet::new();
        let mut effects = controls.len().saturating_add(root.checks.len()).saturating_add(2 + usize::from(root.clock_slot.is_some()));
        if let Some(root) = &root.publication {
            if root.writes.is_empty() || root.writes.iter().any(|write| match write {
                _ if rtdb_tx::is_root_partition_frontier(write) || rtdb_tx::is_public_root_version_marker(write) || proposal_land && rtdb_tx::is_proposal_landing_frontier(write) => false,
                TxOp::OwnedErase { relation, .. } if family_fence => !relation.is_root_data(),
                TxOp::OwnedInsertDocs { relation, .. } | TxOp::OwnedReplaceDocs { relation, .. }
                | TxOp::OwnedArrowDocs { relation, .. } | TxOp::OwnedRelativePeriod { relation, .. } | TxOp::OwnedDelete { relation, .. } => !relation.is_root_data(),
                _ => true,
            }) {
                return Err(unavailable());
            }
            if !delete_root && !proposal_land {
                attempts.insert(&root.attempt);
            }
            effects = effects.saturating_add(root.writes.len()).saturating_add(if delete_root || proposal_land { 1 } else { 3 });
        }
        for (retained_until, section) in &sections {
            let terminal_proposal = matches!(&section.effect, OwnedWorldEffect::SettleProposal);
            if terminal_proposal && !proposal_overlay {
                return Err(unavailable());
            }
            let writes = match &section.effect {
                OwnedWorldEffect::Overlay(writes) | OwnedWorldEffect::TimedOverlay { writes, .. } => {
                    if writes.is_empty() { return Err(unavailable()); }
                    writes.len()
                },
                OwnedWorldEffect::Clock(_) | OwnedWorldEffect::Drop | OwnedWorldEffect::SettleProposal => 0,
            };
            let standing = !proposal_overlay && matches!(&section.effect,
                OwnedWorldEffect::Overlay(_) | OwnedWorldEffect::TimedOverlay { .. }
                    | OwnedWorldEffect::Clock(_) | OwnedWorldEffect::Drop);
            if !worlds.insert(section.world)
                || (section.checks.is_empty() && !standing && !retained_release && !terminal_proposal && !proposal_close)
                || section.checks.len() > 128
                || !attempts.insert(&section.attempt)
            {
                return Err(unavailable());
            }
            effects = effects.saturating_add(writes)
                .saturating_add(section.checks.len().saturating_mul(2)).saturating_add(2);
            until = until.min(*retained_until);
            for check in &section.checks {
                if check.world != section.world || check.pin != section.parent_pin
                    || check.relation.world() != Some(section.world) || check.scope != scope || now >= check.until
                {
                    return Err(unavailable());
                }
                until = until.min(check.until);
            }
        }
        let observed_worlds = observed.checks.iter().map(|check| check.world)
            .chain(observed.clocks.iter().map(|(clock, _)| clock.world))
            .collect::<std::collections::BTreeSet<_>>();
        if !observed_worlds.is_empty()
            && (!observed_worlds.is_disjoint(&worlds) || worlds.len() + observed_worlds.len() > 8
                || retained_release || proposal_land || proposal_overlay)
        {
            return Err(unavailable());
        }
        effects = effects.saturating_add(observed.checks.len().saturating_mul(2))
            .saturating_add(observed.clocks.len());
        if refusal.is_some() {
            effects = effects.saturating_add(root.refusal.len() + 3);
        }
        if effects > 4096 || now >= until { return Err(unavailable()); }
        let _operations = self.service.node.memory().reserve(effects * (std::mem::size_of::<TxOp>() + 512))?;
        let mut ops = Vec::with_capacity(effects);
        ops.push(TxOp::owned_deadline(until));
        ops.push(TxOp::OwnedCheckWorldScope { scope, clock: None });
        ops.extend(root.clock_slot.map(|slot| TxOp::OwnedClockSlot { slot }));
        ops.extend(controls.into_iter().map(TxOp::HostedControl));
        ops.extend(root.checks);
        if !observed_worlds.is_empty() {
            self.append_hosted_world_read_checks(&mut ops, observed)?;
        }
        if let Some(root) = root.publication {
            ops.extend(root.writes);
            if !delete_root && !proposal_land {
                ops.push(TxOp::OwnedPublishRoot { attempt: root.attempt, fingerprint });
            }
        }
        for (_, section) in sections {
            Self::append_world_checks(&mut ops, section.checks);
            let (advance_to, drop_world, settlement_pin) = match section.effect {
                OwnedWorldEffect::Overlay(writes) => {
                    self.append_world_writes(&mut ops, section.world, writes)?;
                    (None, false, None)
                }
                OwnedWorldEffect::TimedOverlay { at, writes } => {
                    self.append_world_writes(&mut ops, section.world, writes)?;
                    (Some(at), false, None)
                }
                OwnedWorldEffect::Clock(to) => (Some(to), false, None),
                OwnedWorldEffect::Drop => (None, true, None),
                OwnedWorldEffect::SettleProposal => (None, false, Some(section.parent_pin)),
            };
            ops.push(TxOp::OwnedPublishWorld { world: section.world, parent_pin: section.parent_pin, attempt: section.attempt,
                fingerprint, expected: section.expected_clock, advance_to, drop_world,
                settlement_pin,
                land_root: proposal_land.then_some(section.parent_pin),
                delete_root: delete_root.then_some(section.parent_pin) });
        }
        if let Some(marker) = refusal {
            ops.push(TxOp::HostedConstraintRefusal);
            ops.push(marker);
            if !root.proposal_land {
                ops.push(self.decision_receipt_head()?);
            }
            ops.extend(root.refusal.into_iter().map(TxOp::HostedControl));
        }
        self.state.execute_tx(ops, Default::default()).await
    }

    pub fn append_hosted_world_read_checks(
        &self, ops: &mut Vec<TxOp>, observed: OwnedWorldObservations,
    ) -> Result<()> {
        let unavailable = rtdb_fold::OwnedWorld::unavailable;
        let scope = self.placed_history()?.ok_or_else(unavailable)?;
        let scoped = ops.iter().any(|op| matches!(op,
            TxOp::OwnedCheckWorldScope { scope: selected, clock: None } if *selected == scope
        ));
        let Some(TxOp::OwnedDeadline { until, .. }) = ops.first_mut() else {
            return Err(unavailable());
        };
        let OwnedWorldObservations { checks, clocks } = observed;
        let now = self.service.node.now();
        let mut worlds = std::collections::BTreeSet::new();
        for check in &checks {
            if check.scope != scope || check.relation.world() != Some(check.world) {
                return Err(unavailable());
            }
            worlds.insert(check.world);
            *until = (*until).min(check.until);
        }
        let mut bounds = std::collections::BTreeMap::<_, rtdb_fold::WorldClockLimit>::new();
        for (clock, expires) in clocks {
            worlds.insert(clock.world);
            *until = (*until).min(expires);
            let bound = bounds.entry(clock.world).or_insert(clock);
            if bound.pin != clock.pin {
                return Err(unavailable());
            }
            bound.before = bound.before.min(clock.before);
        }
        if !(1..=8).contains(&worlds.len()) || checks.len() > 8 * 128 || now >= *until {
            return Err(unavailable());
        }
        if !scoped {
            ops.push(TxOp::OwnedCheckWorldScope { scope, clock: None });
        }
        ops.extend(bounds.into_values().map(|clock| TxOp::OwnedCheckWorldScope {
            scope, clock: Some(clock),
        }));
        Self::append_world_checks(ops, checks);
        Ok(())
    }

    fn append_world_checks(ops: &mut Vec<TxOp>, checks: Vec<OwnedWorldWitness>) {
        for check in checks {
            let local_frontier = match &check.observation {
                OwnedWorldObservation::Point { .. } => None,
                OwnedWorldObservation::Relation { local_frontier } => *local_frontier,
            };
            ops.push(TxOp::OwnedCheckWorldPurge {
                relation: check.relation.clone(), pin: check.pin, frontier: check.purge_frontier, local_frontier,
            });
            if let OwnedWorldObservation::Point { id, valid_at, revision } = check.observation {
                ops.push(TxOp::OwnedCheck {
                    relation: check.relation, id, valid_at, expected: revision,
                    revealed: None,
                });
            }
        }
    }

    fn append_world_writes(
        &self, ops: &mut Vec<TxOp>, world: rtdb_types::Iid, writes: Vec<OwnedWorldWrite>,
    ) -> Result<()> {
        for OwnedWorldWrite { relation, id, shadow, valid, create_only, ordered_keys } in writes {
            if create_only && (valid.is_some_and(|valid| valid != rtdb_types::Interval::ALL
                || !relation.is_world_custody_control())
                || !matches!(&shadow, rtdb_fold::WorldShadow::Present(_)))
            {
                return Err(rtdb_fold::OwnedWorld::unavailable());
            }
            let relation = relation.in_world(world)?;
            let _encode = self.service.node.memory().reserve(shadow.allocation_bound()?)?;
            let mut row = shadow.record(&id)?;
            if let Some(slots) = ordered_keys {
                if rtdb_fold::WorldShadow::is_tombstone(&row) {
                    return Err(rtdb_fold::OwnedWorld::unavailable());
                }
                row.insert("_ordered_micros".into(), rtdb_types::Value::Binary(slots));
            }
            let documents = rtdb_tx::Documents::new(vec![row], self.service.node.memory())?;
            let valid_from = valid.map(|valid| valid.lower());
            let valid_to = valid.map(|valid| valid.upper());
            ops.push(if create_only {
                TxOp::OwnedInsertDocs { relation, documents, valid_from, valid_to }
            } else {
                TxOp::OwnedReplaceDocs { relation, documents, valid_from, valid_to }
            });
        }
        Ok(())
    }
    /// Reserves a fresh system time by awaiting an ordered, fact-free source transaction.
    /// The key is durable in this database's history. Later transactions in that history have strictly greater system times.
    pub async fn reserve_ordered_present(&mut self) -> Result<TransactionKey> {
        self.state.reserve_ordered_present().await
    }
    /// Retains the exact applied catalog at one store-reserved transaction for repeated reads.
    pub async fn open_owned_read(&mut self) -> Result<OwnedReadSession> {
        rtdb_types::boxed_with(self, |this| this.retain_owned_read(OwnedReadBasis::ClockReservation)).await
    }

    pub async fn open_fresh_owned_read(&mut self, deployment: uuid::Uuid, required: Option<&AppliedReadFloor>) -> Result<OwnedReadSession> {
        rtdb_types::boxed_with(self, |this| this.retain_owned_read(OwnedReadBasis::Fresh { deployment, required })).await
    }

    /// Retains the already-applied catalog from the current recovered hosted writer.
    pub async fn open_applied_owned_read(&mut self, floor: &AppliedReadFloor) -> Result<OwnedReadSession> {
        self.retain_owned_read(OwnedReadBasis::Applied { floor }).await
    }
    async fn retain_owned_read(
        &mut self, read_basis: OwnedReadBasis<'_>,
    ) -> Result<OwnedReadSession> {
        if !self.service.node.factory.options.owned_relations { return Err(owned_relations_disabled()); }
        let applied = match &read_basis {
            OwnedReadBasis::Applied { floor } => Some(*floor),
            _ => None,
        };
        let node = self.service.node.clone();
        let identity = Arc::clone(&self.service.identity);
        let database = self.state.database().to_owned();
        let owner = self.state.user().filter(|owner| !owner.is_empty()).map(str::to_owned)
            .ok_or_else(|| Anomaly::new(AnomalyCategory::Forbidden, "rtdb.owned/no-owner", "Owned relations require an authenticated principal"))?;
        let charge = self.service.memory.reserve(database.capacity().checked_add(owner.capacity()).and_then(|bytes| bytes.checked_add(2048))
            .ok_or_else(|| Anomaly::incorrect("rtdb.owned/read-size", "Retained read allocation overflow").with_kind(rtdb_types::AnomalyKind::ProgramLimitExceeded))?)?;
        let attached = node.attached_database(&database, Some(&self.service.placement()))?;
        let attached_scope = match &attached.await_authority {
            AwaitAuthority::Live { codec, .. } => Some(codec.scope()),
            _ => None,
        };
        let applied_scope = applied.map(|_| attached_scope.ok_or_else(hosted_source_unavailable)).transpose()?;
        let session_cancellation = self.state.cancellation().clone();
        let cancellation = session_cancellation.child_token();
        let attachment = Arc::downgrade(&attached);
        let applied_memory;
        let mut floor_to_check = None;
        let (reserved, cut) = match read_basis {
            OwnedReadBasis::Applied { floor } => {
                floor_to_check = Some(floor);
                applied_memory = node.query_memory_for(&self.service.memory);
                (None, floor.cut(None, &applied_memory)?)
            }
            OwnedReadBasis::Fresh { .. } => return Err(hosted_source_unavailable()),
            OwnedReadBasis::ClockReservation => {
                let present = self.reserve_ordered_present().await?;
                (Some(present.system_time), CatalogReadCut::Reserved(present))
            }
        };
        let receiver_observation = match &node.factory.decision_clock {
            Some(clock) => Some(clock.observe().await?),
            None => None,
        };
        let observed = receiver_observation.map_or_else(|| node.now(), |sample| sample.instant);
        let attached = attachment;
        let selected = reserved;
        let basis = QueryBasis {
            snapshot: TimeBasis { databases: BTreeMap::from([(database.clone(), vec![selected.map(Into::into)])]) },
            capture: None,
            resume_token: None,
            has_await_floor: false,
            snapshot_time: selected,
            current_time: observed.into(),
            timezone: self.state.session_timezone().to_owned(),
        };
        let context = node.query_context_in_placement(
            &database, &basis, identity.as_ref(), Some(&attached), cut, &cancellation,
        ).await?;
        let present = context.catalog.database(&database)?.partitions().first().and_then(|partition| partition.tx_basis())
            .ok_or_else(hosted_source_unavailable)?;
        if let Some(floor) = floor_to_check {
            floor.require_transactions(&context, present, None).await?;
        }
        let lease = context.catalog.read_lease();
        let clock = Arc::clone(&node.factory.clock);
        let now = clock.monotonic_micros();
        let deadline = now.saturating_add(i64::try_from(OWNED_READ_LIFETIME.as_micros()).unwrap_or(i64::MAX));
        let lease_remaining = lease.as_ref().map(|lease| lease.local_cutoff().map_or(0, |cutoff| {
            i64::try_from(cutoff.saturating_duration_since(tokio::time::Instant::now()).as_micros()).unwrap_or(i64::MAX)
        }));
        let witness_scope = attached_scope.filter(|_| applied_scope.is_none() && lease_remaining.is_none_or(|remaining| remaining > 0));
        let lease_deadline = lease_remaining.map_or(deadline, |remaining| now.saturating_add(remaining).min(deadline));
        let witness_until = if witness_scope.is_some() {
            Timestamp(observed.0.saturating_add(lease_deadline.saturating_sub(now)))
        } else {
            present.system_time
        };
        let placement = attached.clone();
        let guarded_node = node.clone();
        let guarded_database = database.clone();
        let context = context.with_owned_read_guard(Arc::new(move || {
            if clock.monotonic_micros() >= deadline {
                return Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb.owned/read-expired", "The retained owned read expired"));
            }
            guarded_node.attached_database(&guarded_database, Some(&attached))?;
            if let Some(lease) = &lease { lease.check()?; }
            Ok(())
        }));
        context.check_cancelled()?;
        Ok(OwnedReadSession {
            context, node, identity, database, owner, present, receiver_observation, witness_scope, applied_scope, witness_until, fork_until: witness_until,
            cancellation, session_cancellation, historical: None, scoped_root: None, attachment: placement, _reservation: charge,
        })
    }
    /// Reads an acceptance observation by the exact installed transaction key.
    pub async fn owned_commit_observation(&self, key: TransactionKey) -> Result<Option<rtdb_tx::OrderedClockEvidence>> {
        let node = &self.service.node;
        if node.factory.decision_clock.is_none() { return Ok(None); }
        let basis = QueryBasis { snapshot: TimeBasis::default(), capture: None, resume_token: None,
            has_await_floor: false, snapshot_time: None, current_time: node.query_instant(), timezone: self.state.session_timezone().to_owned() };
        let context = node.query_context_in_placement(self.state.database(), &basis, self.service.identity.as_ref(),
            Some(&self.service.placement()), CatalogReadCut::Current, self.state.cancellation()).await?;
        ordered_commit_observation(context, key).await
    }

    pub async fn query_context(&mut self) -> Result<Arc<QueryContext>> {
        let basis = self.state.read_basis().await?;
        Ok(self.instrument_query_context(self.service.query_context(self.state.database(), &basis, self.state.cancellation()).await?))
    }

    pub async fn owned_relation_layout(&mut self, relation: &rtdb_types::OwnedRelation) -> Result<Option<(rtdb_fold::OwnedSchema, Arc<rtdb_columnar::MemoryReservation>)>> {
        if !self.service.node.factory.options.owned_relations { return Err(owned_relations_disabled()); }
        let owner = self.state.user().filter(|owner| !owner.is_empty()).map(str::to_owned)
            .ok_or_else(|| Anomaly::new(AnomalyCategory::Forbidden, "rtdb.owned/no-owner", "Owned relations require an authenticated principal"))?;
        let context = self.query_context().await?;
        rtdb_query::read_owned_relation_schema(context, &owner, relation).await
    }
    pub async fn query_sql(&mut self, sql: &str, arguments: Vec<Value>) -> Result<QueryCursor> {
        let context = self.query_context().await?;
        let options = rtdb_sql::PrepareOptions { parameter_types: arguments.iter().enumerate().map(|(index, value)| (index, rtdb_columnar::execution_type(&value.logical_type()))).collect(), default_timezone: context.timezone.clone(), generate_series_end_exclusive: context.options.generate_series_end_exclusive, ..Default::default() };
        let (prepared, context) = crate::statement::prepare_query_at_snapshot(sql, context, &options, &arguments).await?;
        prepared.execute_column_rows(context, arguments, None).await
    }
    pub async fn query_xtql(&mut self, source: &str, arguments: Vec<Value>) -> Result<QueryCursor> {
        let context = self.query_context().await?;
        let options = rtdb_xtql::CompileOptions { parameter_types: arguments.iter().map(|value| rtdb_columnar::execution_type(&value.logical_type())).collect(), default_timezone: context.timezone.clone(), ..Default::default() };
        let prepared = rtdb_xtql::compile_in(source, &context.catalog, &options, &context.memory)?;
        PreparedQuery::from_prepared(prepared, &context.memory)?.execute_column_rows(context, arguments, None).await
    }

    /// Opens a logical relation against the same transaction read basis as SQL and XTQL.
    /// The operation token belongs to this session's cancellation tree.
    pub async fn query_ra(&mut self, source: &str, arguments: StructFields<Value>, cancellation: &CancellationToken) -> Result<QueryCursor> {
        let database = self.state.database().to_owned();
        let context = self.query_context_for(&database, cancellation).await?;
        let overflow = || Anomaly::incorrect("rtdb.query/parameter-size", "Logical relation parameter metadata exceeds addressable memory").with_kind(rtdb_types::AnomalyKind::ProgramLimitExceeded);
        let per_name = std::mem::size_of::<(String, (usize, LogicalType))>() * 16 + 256;
        let metadata_bytes = arguments.iter().try_fold(4096usize, |total, (name, value)| {
            let names = name.len().checked_mul(4).ok_or_else(overflow)?;
            let types = value.retained_bytes()?.checked_mul(16).ok_or_else(overflow)?;
            total.checked_add(per_name).and_then(|bytes| bytes.checked_add(names))
                .and_then(|bytes| bytes.checked_add(types)).ok_or_else(overflow)
        })?;
        let metadata = context.memory.reserve(metadata_bytes)?;
        let named_parameters = arguments.iter().enumerate().map(|(index, (name, value))| {
            (name.clone(), (index, rtdb_columnar::execution_type(&value.logical_type())))
        }).collect();
        let options = rtdb_xtql::CompileOptions { named_parameters, default_timezone: context.timezone.clone(), ..Default::default() };
        let prepared = rtdb_xtql::compile_ra_in(source, &context.catalog, &options, &context.memory)?;
        let query = PreparedQuery::from_prepared(prepared, &context.memory)?;
        drop(options);
        drop(metadata);
        let container_bytes = arguments.len().checked_mul(std::mem::size_of::<Value>())
            .and_then(|bytes| bytes.checked_add(256)).ok_or_else(overflow)?;
        let _container = context.memory.reserve(container_bytes)?;
        query.execute_pages(context, arguments.into_values().collect()).await
    }

    pub async fn query_ra_arrow(&mut self, source: &str, names: &[String], arguments: &rtdb_tx::SqlArguments, cancellation: &CancellationToken) -> Result<QueryCursor> {
        let batch = arguments.single_arrow_page().filter(|batch| batch.batch().num_rows() == 1)
            .ok_or_else(|| Anomaly::incorrect("rtdb.query/parameter-row", "Logical relation arguments require one Arrow row"))?;
        let database = self.state.database().to_owned();
        let context = self.query_context_for(&database, cancellation).await?;
        let overflow = || Anomaly::incorrect("rtdb.query/parameter-size", "Logical relation parameter metadata exceeds addressable memory").with_kind(rtdb_types::AnomalyKind::ProgramLimitExceeded);
        let per_name = std::mem::size_of::<(String, (usize, LogicalType))>() * 16 + 256;
        let metadata_bytes = names.iter().zip(arguments.types()).try_fold(4096usize, |total, (name, ty)| {
            let names = name.len().checked_mul(4).ok_or_else(overflow)?;
            let types = ty.retained_bytes()?.checked_mul(16).ok_or_else(overflow)?;
            total.checked_add(per_name).and_then(|bytes| bytes.checked_add(names))
                .and_then(|bytes| bytes.checked_add(types)).ok_or_else(overflow)
        })?;
        let _metadata = context.memory.reserve(metadata_bytes)?;
        let named_parameters = names.iter().cloned().zip(arguments.execution_types()).enumerate()
            .map(|(index, (name, ty))| (name, (index, ty))).collect::<BTreeMap<_, _>>();
        if named_parameters.len() != names.len() || names.len() != batch.batch().num_columns() {
            return Err(Anomaly::incorrect("rtdb.query/parameter-row", "Logical relation arguments require unique column names"));
        }
        let options = rtdb_xtql::CompileOptions { named_parameters, default_timezone: context.timezone.clone(), ..Default::default() };
        let prepared = rtdb_xtql::compile_ra_in(source, &context.catalog, &options, &context.memory)?;
        let query = PreparedQuery::from_prepared(prepared, &context.memory)?;
        drop(options);
        drop(_metadata);
        query.execute_arrow_pages(context, batch.clone(), arguments.types()).await
    }
}

pub(crate) struct NativeSessionService {
    pub(crate) node: Node,
    pub(crate) identity: Arc<dyn SessionIdentity>,
    pub(crate) database: String,
    placement: SessionPlacement,
    memory: Arc<MemoryBudget>,
}

/// The attachment a session on a placed node was opened on, and the placement it continues.
struct SessionPlacement {
    attachment: parking_lot::Mutex<Weak<Database>>,
    token: Arc<crate::PlacementToken>,
}

impl SessionPlacement {
    fn new(attachment: &Arc<Database>) -> Self {
        Self { attachment: parking_lot::Mutex::new(Arc::downgrade(attachment)), token: Arc::clone(attachment.placement_token()) }
    }

    /// The attachment the session reads: `current`, the one now attached at its name, once a reopen replaced the
    /// session's in the same placement. Any other is a move, a park or a drop, which the session's commands refuse.
    fn attachment(&self, current: Option<Arc<Database>>) -> Weak<Database> {
        let mut attachment = self.attachment.lock();
        if let Some(current) = current
            && current.placement_token().continues(&self.token)
        {
            *attachment = Arc::downgrade(&current);
        }
        attachment.clone()
    }
}

async fn ordered_commit_observation(
    context: Arc<QueryContext>, key: TransactionKey,
) -> Result<Option<rtdb_tx::OrderedClockEvidence>> {
    let unavailable = || Anomaly::new(AnomalyCategory::Unavailable, "rtdb.owned/no-acceptance-observation",
        "The original ordered receipt has no verified receiver clock observation");
    let args = vec![Value::I64(key.tx_id.0)];
    let options = rtdb_sql::PrepareOptions {
        parameter_types: args.iter().enumerate().map(|(index, value)| (index, value.logical_type())).collect(),
        default_timezone: context.timezone.clone(),
        ..Default::default()
    };
    let mut cursor = prepare_query(
        "SELECT _id, system_time, decision_clock FROM xt.txs FOR ALL VALID_TIME WHERE _id = ? AND committed",
        &context, &options,
    )?.execute(context, args).await?;
    let batch = cursor.next_batch().await?.filter(|batch| batch.batch().num_rows() == 1).ok_or_else(unavailable)?;
    if cursor.next_batch().await?.is_some() { return Err(unavailable()); }
    let batch = batch.batch();
    if !hosted_observation::matches_transaction_result(batch, false, key)? {
        return Err(unavailable());
    }
    let Value::Binary(bytes) = read_value(batch.schema_ref().field(2), batch.column(2).as_ref(), 0)? else {
        return Err(unavailable());
    };
    rtdb_tx::OrderedClockEvidence::decode(&bytes, key.tx_id).map(Some)
}

impl NativeSessionService {
    fn placement(&self) -> Weak<Database> {
        self.placement.attachment(self.node.catalog.database(&self.database).ok())
    }

    fn database(&self) -> Result<Arc<Database>> {
        self.node.attached_database(&self.database, Some(&self.placement()))
    }

    pub(crate) async fn query_context(&self, database: &str, basis: &QueryBasis, cancellation: &CancellationToken) -> Result<Arc<QueryContext>> {
        self.query_context_at_cut(database, basis, CatalogReadCut::Current, cancellation).await
    }

    pub(crate) async fn inspection_context(&self, database: &str, basis: &QueryBasis, cancellation: &CancellationToken) -> Result<Arc<QueryContext>> {
        let cut = if basis.capture.is_none() && basis.resume_token.is_none() {
            CatalogReadCut::CurrentWriter
        } else {
            CatalogReadCut::Current
        };
        self.query_context_at_cut(database, basis, cut, cancellation).await
    }

    async fn query_context_at_cut(&self, database: &str, basis: &QueryBasis, cut: CatalogReadCut<'_>,
        cancellation: &CancellationToken,
    ) -> Result<Arc<QueryContext>> {
        self.while_placed(database, || self.query_context_on_attachment(database, basis, cut, cancellation)).await
    }

    /// A read refused as no longer held while the node still holds the session's placement is read again, within
    /// [`REOPEN_WAIT`]: a reopen replacing the attachment ([`Node::reopen`]), or a writer recovering or about to roll,
    /// which answers `NoWriter` until it does, leaves the database here.
    async fn while_placed<T, F: Future<Output = Result<T>>>(&self, database: &str, mut read: impl FnMut() -> F) -> Result<T> {
        let deadline = tokio::time::Instant::now() + REOPEN_WAIT;
        loop {
            match read().await {
                Err(error) if error.code == rtdb_types::NOT_HELD && self.still_placed(database, deadline).await => {}
                read => return read,
            }
        }
    }

    /// Whether `database` is still held here in the session's placement, before `deadline`: once a reopen settles, or,
    /// after a pause, while its attachment continues that placement.
    async fn still_placed(&self, database: &str, deadline: tokio::time::Instant) -> bool {
        if self.node.catalog.reopen_settled(database, deadline).await { return true; }
        let token = &self.placement.token;
        let placed = self.node.catalog.database(database).is_ok_and(|current| current.placement_token().continues(token));
        placed && tokio::time::timeout_at(deadline, tokio::time::sleep(REOPEN_PAUSE)).await.is_ok()
    }

    async fn query_context_on_attachment(&self, database: &str, basis: &QueryBasis, cut: CatalogReadCut<'_>,
        cancellation: &CancellationToken,
    ) -> Result<Arc<QueryContext>> {
        self.node.query_context_in_placement(database, basis, self.identity.as_ref(), Some(&self.placement()), cut, cancellation).await
    }

    pub(crate) async fn await_durable_source(&self, database: &str, hosted: bool, cancellation: &CancellationToken) -> Result<Option<HostedSourceReceipt>> {
        self.node.await_durable_source(database, self.identity.as_ref(), hosted, Some(&self.placement()), cancellation).await
    }

    pub(crate) async fn confirm_hosted_source_owner(&self, database: &str, cancellation: &CancellationToken) -> Result<String> {
        self.node.confirm_hosted_source_owner(database, self.identity.as_ref(), Some(&self.placement()), cancellation).await
    }

    pub(crate) fn visible_databases(&self) -> Result<BTreeMap<String, Arc<Database>>> {
        Ok(BTreeMap::from([(self.database.clone(), self.database()?)]))
    }

    async fn fresh_snapshot_basis_once(&self, default_sql_clock: Option<rtdb_java_date::Instant>, cancellation: &CancellationToken)
        -> Result<(TimeBasis, Option<crate::QueryCapture>)>
    {
        self.node.ensure_open()?;
        let database = self.database()?;
        let Some(clock) = default_sql_clock else { return Ok((self.snapshot_basis()?, None)) };
        let admitted = self.node.admit_attached(&self.database, DatabaseAccess::Read, self.identity.as_ref(), cancellation).await?;
        let attachment = self.node.admitted_database(admitted, &self.database, Some(&Arc::downgrade(&database)))?;
        let capture = open_log_sql(&attachment, At::Linearizable, clock.as_micros()?, cancellation).await?;
        self.node.attached_database(&self.database, Some(&capture.attachment))?;
        Ok((TimeBasis::default(), Some(crate::QueryCapture::DbLog(Arc::new(capture)))))
    }
}

async fn open_log_sql(
    attachment: &Arc<Database>, at: At, now: Timestamp, cancellation: &CancellationToken,
) -> Result<crate::LogQueryCapture> {
    let read = attachment.serving_driver().query_head(at, now, cancellation).await.map_err(|error| {
        if at == At::Linearizable && error.is(rtdb_types::AnomalyKind::NoWriter) {
            lost_placement(attachment.name())
        } else {
            error
        }
    })?;
    Ok(crate::LogQueryCapture { attachment: Arc::downgrade(attachment), read })
}

/// Waits until `driver`'s writer-confirmed head reaches `time`, or `deadline`.
async fn await_applied_time(
    driver: &dyn crate::serving::ServingDriver, time: Timestamp, now: Timestamp, deadline: tokio::time::Instant, cancellation: &CancellationToken,
) -> Result<()> {
    let workload = driver.workload().ok_or_else(|| Anomaly::unsupported("rtdb/applied-watch", "The attachment applies no log to watch"))?;
    let wait = async {
        let mut applied = workload.watch_applied().await;
        loop {
            applied.mark_seen();
            if driver.query_head(At::Latest, now, cancellation).await?.cut.system_time >= time { return Ok(()); }
            if tokio::time::Instant::now() >= deadline { return Err(timeout_error()); }
            applied.changed(deadline).await?;
        }
    };
    cancellation.run_until_cancelled(wait).await.ok_or_else(cancelled)?
}

#[async_trait]
impl SessionService for NativeSessionService {
    fn memory(&self) -> &Arc<MemoryBudget> { &self.memory }
    fn execution_observer(&self) -> Option<Arc<dyn rtdb_observe::ExecutionObserver>> { self.node.factory.execution_observer.clone() }
    fn user(&self) -> Option<&str> { self.identity.user() }
    fn check_open(&self) -> Result<()> {
        self.node.ensure_open()?;
        // A reopen of the session's own placement leaves it open: its reads wait for the replacement.
        match self.database() {
            Err(_) if self.node.catalog.reopens(&self.database, &self.placement.token) => Ok(()),
            attached => attached.map(drop),
        }
    }
    async fn revalidate(&self) -> Result<()> { self.check_open()?; self.identity.revalidate(self.node.now()).await }
    fn now(&self) -> Timestamp { self.node.now() }
    fn query_instant(&self) -> rtdb_java_date::Instant { self.node.query_instant() }
    /// An uncapped basis: a fresh read of a writer-decided database captures its writer's head.
    fn snapshot_basis(&self) -> Result<TimeBasis> {
        self.node.ensure_open()?;
        self.database()?;
        Ok(TimeBasis { databases: BTreeMap::from([(self.database.clone(), vec![None])]) })
    }
    async fn fresh_query_instant(&self) -> Result<rtdb_java_date::Instant> {
        match &self.node.factory.decision_clock {
            Some(_) => Ok(self.node.receiver_time().await?.into()),
            None => Ok(self.node.query_instant()),
        }
    }

    async fn fresh_snapshot_basis(&self, default_sql_clock: Option<rtdb_java_date::Instant>, cancellation: &CancellationToken)
        -> Result<(TimeBasis, Option<crate::QueryCapture>)>
    {
        self.while_placed(&self.database, || self.fresh_snapshot_basis_once(default_sql_clock, cancellation)).await
    }

    /// A fresh read of a writer-decided database confirms its writer's head, which holds every write it acknowledged.
    async fn await_basis(&self, _basis: Option<TxBasis>, _timeout: Duration, _cancellation: &CancellationToken) -> Result<()> {
        self.database().map(drop)
    }
    async fn await_client_token(&self, token: Option<&str>, timeout: Duration, cancellation: &CancellationToken) -> Result<Option<String>> {
        let Some(token) = token else { return Ok(None); };
        if is_placed_token(token) { return Err(invalid_token()); }
        self.await_basis(Some(decode_tx_basis(token)?), timeout, cancellation).await?;
        Ok(None)
    }
    async fn check_submission_basis(&self, database: &str, token: Option<&str>, _cancellation: &CancellationToken) -> Result<()> {
        if token.is_some() { self.node.attached_database(database, Some(&self.placement()))?; }
        Ok(())
    }
    async fn submit(&self, database: &str, operations: Vec<TxOp>, options: SubmitOptions, cancellation: &CancellationToken) -> Result<SubmittedTx> {
        self.submit_scheduled_async(database, operations.into_iter().map(ScheduledOperation::from).collect(), options, cancellation).await
    }

    async fn submit_scheduled(&self, database: &str, operations: Vec<ScheduledOperation>, options: SubmitOptions, permit: Option<crate::ReplaySubmissionPermit>, cancellation: &CancellationToken) -> Result<SubmittedTx> {
        if permit.is_some() { return Err(Anomaly::unsupported("rtdb.node/private-replay-unsupported", "This session service cannot submit a private replay")); }
        self.node.submit(database, operations, options, None, self.identity.as_ref(), Some(&self.placement()), cancellation).await
    }
    async fn submit_scheduled_async(&self, database: &str, operations: Vec<ScheduledOperation>, options: SubmitOptions, cancellation: &CancellationToken) -> Result<SubmittedTx> {
        self.node.submit(database, operations, options, None, self.identity.as_ref(), Some(&self.placement()), cancellation).await
    }
    async fn open_transaction(&self, database: &str, options: SubmitOptions, cancellation: &CancellationToken) -> Result<Option<crate::OpenWrite>> {
        self.node.open_write(database, options, self.identity.as_ref(), Some(&self.placement()), cancellation).await.map(Some)
    }
    async fn commit_transaction(&self, database: &str, open: crate::OpenWrite, operations: Vec<ScheduledOperation>, options: SubmitOptions, cancellation: &CancellationToken) -> Result<SubmittedTx> {
        self.node.submit(database, operations, options, Some(open), self.identity.as_ref(), Some(&self.placement()), cancellation).await
    }
    async fn await_transaction(&self, _database: &str, _tx_id: TxId, _cancellation: &CancellationToken) -> Result<TransactionResult> {
        Err(Anomaly::unsupported("rtdb.node/await-transaction", "A database's writer settles each submission; there is no transaction to await by id"))
    }
    async fn await_submission(&self, _database: &str, submitted: &SubmittedTx, _cancellation: &CancellationToken) -> Result<(TransactionResult, Option<String>)> {
        let result = submitted.settled.clone()
            .ok_or_else(|| Anomaly::fault("rtdb.node/submission", "A database's writer returned no outcome"))?;
        Ok((result, None))
    }
}








fn idempotency_key(metadata: &Value) -> Option<&str> {
    let Value::Struct(fields) = metadata else { return None };
    let Value::Utf8(key) = fields.get("idempotency_key")? else { return None };
    Some(key)
}

/// The legacy SQL parameter for keying each transaction by its position within a command.
pub const IDEMPOTENCY_KEY_PARAMETER: &str = "rtdb_idempotency_key";

pub(crate) fn with_idempotency_key(metadata: Option<rtdb_tx::UserMetadata>, key: &str, memory: &Arc<MemoryBudget>) -> Result<rtdb_tx::UserMetadata> {
    let mut fields = match metadata.as_ref().map(|metadata| metadata.value()) {
        Some(value) if idempotency_key(value).is_some()
            || matches!(value, Value::Struct(fields) if fields.contains_key(rtdb_tx::BOUNDED_RETRY_METADATA_KEY)) => return Ok(metadata.expect("present")),
        Some(Value::Struct(fields)) => fields.clone(),
        _ => rtdb_types::StructFields::new(),
    };
    fields.insert("idempotency_key".into(), Value::Utf8(key.to_owned()));
    rtdb_tx::UserMetadata::new(Value::Struct(fields), memory)
}



/// How long a command waits for a reopen of its database ([`Node::reopen`]) to attach the replacement.
pub const REOPEN_WAIT: Duration = Duration::from_secs(10);

/// How long a read refused while its placement is still held here pauses before it is read again.
const REOPEN_PAUSE: Duration = Duration::from_millis(20);

/// A reopen of a placed database ([`Node::reopen`]), ended when dropped.
pub struct Reopen {
    catalog: Arc<DatabaseCatalog>,
    name: Option<String>,
}

impl Drop for Reopen {
    fn drop(&mut self) {
        if let Some(name) = &self.name { self.catalog.end_reopen(name); }
    }
}

pub const REPLICA_BEHIND: &str = "rtdb.node/replica-behind";

fn lost_placement(database: &str) -> Anomaly {
    Anomaly::new(AnomalyCategory::Unavailable, rtdb_types::NOT_HELD, format!("This node no longer holds {database}")).with_context("db-name", database.into())
}

fn owned_relations_disabled() -> Anomaly {
    Anomaly::unsupported("rtdb.owned/disabled", "Native owned relations are disabled on this node")
}

fn closed() -> Anomaly { Anomaly::new(AnomalyCategory::Interrupted, "xtdb/node-closed", "Node is closed") }
fn cancelled() -> Anomaly { Anomaly::new(AnomalyCategory::Interrupted, "xtdb/operation-cancelled", "Operation was cancelled") }
fn hosted_source_unavailable() -> Anomaly {
    Anomaly::new(AnomalyCategory::Unavailable, "rtdb.node/hosted-source-unavailable", "The host cannot confirm this database's durable history")
}
fn timeout_error() -> Anomaly { Anomaly::new(AnomalyCategory::Unavailable, "xtdb/await-tx-timeout", "Timed out awaiting indexed progress") }

#[cfg(test)]
mod query_owner_tests {
    use super::*;

    #[test]
    fn query_owners_are_cancelled_exactly_when_the_node_run_ends() {
        let run = NodeRun::new();
        let child = run.query_owner().child_token();
        std::thread::scope(|scope| {
            for _ in 0..2 * QUERY_OWNER_SHARDS {
                scope.spawn(|| assert!(run.owners.iter().any(|owner| std::ptr::eq(owner, run.query_owner()))));
            }
        });
        assert!(!child.is_cancelled());
        assert!(run.owners.iter().all(|owner| !owner.is_cancelled()));
        run.end();
        assert!(run.ended());
        assert!(child.is_cancelled());
        assert!(run.owners.iter().all(CancellationToken::is_cancelled));
        assert!(run.query_owner().child_token().is_cancelled());
    }
}
