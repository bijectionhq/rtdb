#[cfg(test)]
mod quarantine_tests;
mod transaction_evidence;
mod funded_mutation_clock;
pub use funded_mutation_clock::{FundedMutationClock, MAX_FUNDED_MUTATION_CLOCK_TOKEN_BYTES};
mod durable_range;
pub use durable_range::{DurableRange, MAX_DURABLE_RANGE_BYTES};


use rtdb_index::PartitionValue;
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
use rtdb_sql::PreparedDml;
use rtdb_tx::ScheduledOperation;
use rtdb_tx::{SubmitOptions, SubmittedTx, TransactionAuthorization, TransactionResult, TxOp};
use rtdb_types::{Anomaly, AnomalyCategory, AnomalyKind, EntityId, Interval, LogicalType, Result, TimeBasis, Timestamp, TransactionKey, TxBasis, TxId, Value, rtdb_v1::At};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot};
use tokio_util::sync::CancellationToken;

use rtdb_session::{CaptureResidency, LogQueryCapture, QueryBasis, QueryCapture, Session, SessionService, is_placed_token};

use rtdb_session::placed_receipts::invalid_token;

use crate::{Clock, Database, DatabaseAccess, DatabaseCatalog, NodeOptions, OpenWrite, PlacedQueryCapture, SessionIdentity,
    catalog::CatalogCommand, database::DatabaseFactory, serving::QueryHead};
use rtdb_session::prepare_query;


#[derive(Clone)]
pub struct NodeServices {
    pub runtime_clock: &'static dyn rtdb_types::HostClock,
    pub transaction_authorization: Arc<dyn TransactionAuthorization>,
    pub clock: Arc<dyn Clock>,
    pub decision_clock: Option<Arc<dyn rtdb_tx::DecisionClock>>,
    pub catalog_users: Arc<dyn CatalogUsers>,
    pub catalog_metrics: Arc<dyn CatalogMetrics>,
    pub execution_observer: Option<Arc<dyn rtdb_observe::ExecutionObserver>>,
    pub tracer: Option<Arc<dyn rtdb_observe::Tracer>>,
    /// Splits a placed database's large scans into fragments other nodes read; absent, every scan reads its tries here.
    pub scan_fragmenter: Option<Arc<dyn rtdb_query_scan::ScanFragmenter>>,
    /// The kinds of derived artefact the node's databases build; resolved writes record their events' origins when one reads
    /// entity history.
    pub artefact_kinds: Vec<Arc<dyn rtdb_index_artefact::ArtefactKind<PartitionValue>>>,
    /// Consulted by every scan before it opens, unless `NodeOptions::scan_acceleration` is off.
    pub scan_accelerators: Vec<Arc<dyn rtdb_query::ScanAccelerator>>,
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
pub fn default_artefact_kinds(format: SearchFileFormat) -> Vec<Arc<dyn rtdb_index_artefact::ArtefactKind<PartitionValue>>> {
    let mut kinds: Vec<Arc<dyn rtdb_index_artefact::ArtefactKind<PartitionValue>>> = default_search(format).artefact_kinds.into_iter().chain([
        Arc::new(rtdb_spatial::SpatialArtefacts::new(&rtdb_index_io::LocalArtefactStager)) as Arc<dyn rtdb_index_artefact::ArtefactKind<PartitionValue>>,
        Arc::new(rtdb_vector::VectorArtefacts::new(&rtdb_index_io::LocalArtefactStager)) as Arc<dyn rtdb_index_artefact::ArtefactKind<PartitionValue>>,
        Arc::new(rtdb_ordered_index::OrderedIndexArtefacts) as Arc<dyn rtdb_index_artefact::ArtefactKind<PartitionValue>>,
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
            SearchFileFormat::Paged => rtdb_search::SearchRuntime::new(bytes, &rtdb_index_io::LocalArtefactStager),
            SearchFileFormat::Tree => rtdb_search::SearchRuntime::with_tree_files(bytes, &rtdb_index_io::LocalArtefactStager),
            SearchFileFormat::Packed => rtdb_search::SearchRuntime::with_search_packs(bytes, &rtdb_index_io::LocalArtefactStager),
            SearchFileFormat::Logical => rtdb_search::SearchRuntime::with_logical_search(bytes, &rtdb_index_io::LocalArtefactStager),
        };
        SearchServices { artefact_kinds: vec![runtime.artefacts()], scan_accelerators: vec![runtime.accelerator()] }
    }
    #[cfg(not(feature = "search"))] { SearchServices { artefact_kinds: Vec::new(), scan_accelerators: Vec::new() } }
}
struct SearchServices { artefact_kinds: Vec<Arc<dyn rtdb_index_artefact::ArtefactKind<PartitionValue>>>, scan_accelerators: Vec<Arc<dyn rtdb_query::ScanAccelerator>> }
impl NodeServices {
    pub fn local(authorization: Arc<dyn TransactionAuthorization>, users: Arc<dyn CatalogUsers>, metrics: Arc<dyn CatalogMetrics>, runtime_clock: &'static dyn rtdb_types::HostClock) -> Self {
        Self::local_with_search_format(authorization, users, metrics, SearchFileFormat::default(), runtime_clock)
    }

    pub fn local_with_search_format(authorization: Arc<dyn TransactionAuthorization>,
        users: Arc<dyn CatalogUsers>, metrics: Arc<dyn CatalogMetrics>, format: SearchFileFormat, runtime_clock: &'static dyn rtdb_types::HostClock) -> Self {
        let search = default_search(format);
        Self { transaction_authorization: authorization, clock: Arc::new(runtime_clock), runtime_clock, catalog_users: users, catalog_metrics: metrics, execution_observer: None, tracer: None,
            decision_clock: None, scan_fragmenter: None,
            artefact_kinds: search.artefact_kinds.into_iter().chain([
                Arc::new(rtdb_spatial::SpatialArtefacts::new(&rtdb_index_io::LocalArtefactStager)) as Arc<dyn rtdb_index_artefact::ArtefactKind<PartitionValue>>,
                Arc::new(rtdb_vector::VectorArtefacts::new(&rtdb_index_io::LocalArtefactStager)) as Arc<dyn rtdb_index_artefact::ArtefactKind<PartitionValue>>,
            ]).collect(),
            scan_accelerators: search.scan_accelerators.into_iter()
                .chain([Arc::new(rtdb_vector::VectorAccelerator::default()) as Arc<dyn rtdb_query::ScanAccelerator>]).collect() }
    }
}

#[derive(Clone, Copy)]
enum CatalogReadCut {
    Current,
    CurrentWriter,
    Single,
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
    runtime_clock: &'static dyn rtdb_types::HostClock,
    catalog: Arc<DatabaseCatalog>,
    factory: Arc<DatabaseFactory>,
    commands: mpsc::Sender<CatalogCommand>,
    run: Arc<NodeRun>,
    pub(crate) runtime: Arc<crate::runtime::RuntimeProviders>,
    scan_fragmenter: Option<Arc<dyn rtdb_query_scan::ScanFragmenter>>,
    placement_slots: Arc<Semaphore>,
    shared_plans: Arc<rtdb_query::SharedPlans>,
}

pub struct NodeDriver {
    node: Node,
    commands: mpsc::Receiver<CatalogCommand>,
}

pub struct PlacedOpenPermit(OwnedSemaphorePermit);

const MAXIMUM_PLACED_OPENS: usize = 8;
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
        crate::date_platform::install(services.runtime_clock);
        rtdb_session::install_expression_effects();
        crate::arrow_flow::install(services.runtime_clock);
        let catalog = DatabaseCatalog::new();
        let scan_fragmenter = services.scan_fragmenter.take()
            .map(|peer| Arc::new(crate::scan_dispatch::ScanDispatch(peer)) as Arc<dyn rtdb_query_scan::ScanFragmenter>);
        services.scan_accelerators.insert(0, Arc::new(rtdb_ordered_index::OrderedIndexAccelerator));
        let write_event_origins = services.artefact_kinds.iter().any(|kind| kind.enables_event_history());
        let factory = Arc::new(DatabaseFactory { query_memory: memory.scope(), memory,
            authorization: services.transaction_authorization, execution_observer: services.execution_observer, tracer: services.tracer,
            clock: services.clock, decision_clock: services.decision_clock, write_event_origins,
            accelerators: Arc::from(if options.scan_acceleration { services.scan_accelerators } else { Vec::new() }), options });
        let (commands, receiver) = mpsc::channel(factory.options.command_capacity);
        let placement_slots = Arc::new(Semaphore::new(MAXIMUM_PLACED_OPENS));
        let shared_plans = Arc::new(rtdb_query::SharedPlans::new(&factory.memory));
        let run = Arc::new(NodeRun::new());
        let runtime = Arc::new(crate::runtime::RuntimeProviders { users: services.catalog_users, metrics: services.catalog_metrics,
            catalog: Arc::clone(&catalog), factory: Arc::clone(&factory), owner: run.token.clone() });
        let node = Self { runtime_clock: services.runtime_clock, catalog, factory, commands, run, runtime, scan_fragmenter, placement_slots, shared_plans };
        Ok((node.clone(), NodeDriver { node, commands: receiver }))
    }
    pub fn catalog(&self) -> &Arc<DatabaseCatalog> { &self.catalog }
    pub fn memory(&self) -> &Arc<MemoryBudget> { &self.factory.memory }
    /// The budget a query or a result stream reserves from, as the node's query options shape it.
    pub fn query_memory(&self) -> Arc<MemoryBudget> { Arc::clone(&self.factory.query_memory) }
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
    pub fn clock(&self) -> &Arc<dyn Clock> { &self.factory.clock }
    pub fn runtime_clock(&self) -> &'static dyn rtdb_types::HostClock { self.runtime_clock }
    pub fn runtime_now(&self) -> tokio::time::Instant { self.runtime_clock.runtime_now().into() }
    /// Captures the query clock without narrowing to the durable timestamp unit.
    pub fn query_instant(&self) -> rtdb_types::Instant { self.factory.clock.query_instant() }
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
            if self.catalog.reopen_settled(database, self.runtime_now() + REOPEN_WAIT).await {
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
    async fn await_durable_source(
        &self, database: &str, identity: &dyn SessionIdentity, placement: Option<&Weak<Database>>, cancellation: &CancellationToken,
    ) -> Result<()> {
        self.admit(database, DatabaseAccess::Read, identity, cancellation).await?;
        self.attached_database(database, placement)?;
        Ok(())
    }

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

    pub async fn query_context(&self, database: &str, basis: &QueryBasis<PlacedQueryCapture>, identity: &dyn SessionIdentity, cancellation: &CancellationToken) -> Result<Arc<QueryContext>> {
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
            Some(PlacedQueryCapture(QueryCapture::DbLog(Arc::new(open_log_sql(&local, At::Linearizable, current_time.as_micros()?, cancellation).await?))))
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
        await_applied_time(database.serving_driver(), time, self.now(), self.runtime_now() + timeout, self.runtime_clock, cancellation).await
    }

    /// Reads `database` at `basis` through the Multi head its driver serves: the capture `basis` carries, or one this read
    /// opens at the cut `cut` asks for.
    async fn query_context_in_placement(&self, database: &str, basis: &QueryBasis<PlacedQueryCapture>, identity: &dyn SessionIdentity, placement: Option<&Weak<Database>>, cut: CatalogReadCut, cancellation: &CancellationToken) -> Result<Arc<QueryContext>> {
        let admitted = self.admit_attached(database, DatabaseAccess::Read, identity, cancellation).await?;
        let held = self.admitted_database(admitted, database, placement)?;
        let capture = match basis.capture.as_ref().map(|capture| &capture.0) {
            Some(QueryCapture::DbLog(capture)) => {
                if !std::ptr::eq(capture.attachment.as_ptr(), Arc::as_ptr(&held)) { return Err(lost_placement(database)); }
                Arc::clone(capture)
            }
            Some(QueryCapture::Transaction(capture)) => {
                if !std::ptr::eq(capture.attachment.as_ptr(), Arc::as_ptr(&held)) { return Err(lost_placement(database)); }
                let context = self.placed_context(database, &held, capture.read.clone(), basis, cut, cancellation)?;
                // The cap is the transaction's own system time, so that its writes are read with the snapshot below them.
                let guard = Arc::new(crate::multi_serving::MultiSqlDelivery {
                    clock: self.runtime_clock,
                    catalog: Arc::clone(&self.catalog), name: database.to_owned(), attachment: capture.attachment.clone(),
                    token: Arc::clone(held.placement_token()), groups: capture.groups.clone(), inflight: Some(capture.inflight.clone()),
                });
                return Ok(context.with_wire_snapshot_store(capture.read.clone(), None, capture.current_time, basis.current_time)?
                    .with_delivery_guard(guard).with_claim_reads(Some(Arc::clone(&capture.claim_reads))));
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
            clock: self.runtime_clock,
            catalog: Arc::clone(&self.catalog), name: database.to_owned(), attachment: capture.attachment.clone(),
            token: Arc::clone(held.placement_token()), groups: read.custody_groups.clone(),
            inflight: Some(rtdb_index_meta::erase_inflight::InflightBasis::of(&read.head)),
        });
        let mut context = context.with_wire_snapshot_store(unloaded, None, read.cut.system_time, basis.current_time)?
            .with_delivery_guard(guard);
        if let Some(scan) = &read.custody_scan {
            context = scan.install(database, context)?;
        }
        let residency = CaptureResidency::new(Arc::clone(&capture), database, context.catalog.database_names());
        let catalog = &mut Arc::make_mut(&mut context).catalog;
        *catalog = catalog.clone().with_statement_residency(Arc::new(residency));
        Ok(context)
    }

    /// A query context over `read` of `held`, checked against the basis's requested time and the cut's reserved head.
    fn placed_context(&self, database: &str, held: &Arc<Database>, read: rtdb_index::read::Read, basis: &QueryBasis<PlacedQueryCapture>, cut: CatalogReadCut,
        cancellation: &CancellationToken,
    ) -> Result<Arc<QueryContext>> {
        let applied = read.snapshot().tx_basis();
        let requested = basis.snapshot.databases.get(database).and_then(|partitions| partitions.first()).copied().flatten();
        if let Some(requested) = requested.filter(|requested| !rtdb_query::head_covers(applied, *requested)) {
            return Err(rtdb_query::unindexed_tx(requested, applied));
        }
        let snapshots = BTreeMap::from([(database.to_owned(), DatabaseSnapshot::new(vec![read], Arc::clone(&held.storage), rtdb_index_reader::open_source))]);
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
    pub async fn scan_fragment(&self, fragment: &rtdb_query_scan::ScanFragment, catch_up: Duration, cancellation: &CancellationToken) -> Result<Vec<u8>> {
        Ok(self.scan_fragment_retained(fragment, catch_up, cancellation).await?.into_bytes())
    }

    /// Serves the fragment with a reservation for the response's retained bytes.
    pub async fn scan_fragment_retained(&self, fragment: &rtdb_query_scan::ScanFragment, catch_up: Duration,
        cancellation: &CancellationToken) -> Result<rtdb_query_scan::FragmentBytes> {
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
        let snapshots = BTreeMap::from([(database.name().to_owned(), DatabaseSnapshot::new(vec![read], Arc::clone(&database.storage), rtdb_index_reader::open_source))]);
        let catalog = CatalogSnapshot::new(database.name(), snapshots, false)?;
        let context = QueryContext::with_owner(catalog, Arc::clone(&self.factory.memory), self.query_instant(), fragment.timezone.clone(), self.factory.options.query.clone(), cancellation, self.run.query_owner())?;
        rtdb_query::evaluate_fragment_retained(context, fragment).await
    }

    /// Has `database`'s writer decide `operations`, resolved at one linearizable read of it, or as `open` resolved them
    /// ([`crate::sql_write`]).
    #[allow(clippy::too_many_arguments)]
    async fn submit(&self, database: &str, operations: Vec<ScheduledOperation<PreparedDml>>, mut options: SubmitOptions, open: Option<crate::OpenWrite>, identity: &dyn SessionIdentity, placement: Option<&Weak<Database>>, cancellation: &CancellationToken) -> Result<SubmittedTx> {
        self.admit(database, DatabaseAccess::Write, identity, cancellation).await?;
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
        self.catalog.reopen_settled(name, self.runtime_now() + REOPEN_WAIT).await;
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

pub struct NativeSession {
    pub(crate) state: Session<PlacedQueryCapture, OpenWrite>,
    pub(crate) service: Arc<NativeSessionService>,
}
impl NativeSession {

    /// Waits up to [`REOPEN_WAIT`] for a reopen of the session's database ([`Node::reopen`]) to attach the replacement, so
    /// that a command arriving while the reopen has no attachment runs on the replacement.
    pub async fn reopen_settled(&self) {
        self.service.node.reopen_settled(self.state.database()).await;
    }

    pub fn state(&self) -> &Session<PlacedQueryCapture, OpenWrite> { &self.state }
    pub fn state_mut(&mut self) -> &mut Session<PlacedQueryCapture, OpenWrite> { &mut self.state }
    /// Identifies the placed replica history of this authenticated attachment.
    pub fn placed_history(&self) -> Result<Option<rtdb_format::PlacedAttemptScope>> {
        Ok(self.service.database()?.await_authority.codec().map(|codec| codec.scope()))
    }

    /// Apply a hosted nomination against the original held identity. The
    /// resolver decides eligibility and orders the relation replay floor.
    /// Reserves a fresh system time by awaiting an ordered, fact-free source transaction.
    /// The key is durable in this database's history. Later transactions in that history have strictly greater system times.
    pub async fn reserve_ordered_present(&mut self) -> Result<TransactionKey> {
        self.state.reserve_ordered_present().await
    }
    /// Reads an acceptance observation by the exact installed transaction key.
    pub async fn funded_commit_observation(&self, key: TransactionKey) -> Result<Option<rtdb_tx::OrderedClockEvidence>> {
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

    pub async fn query_sql(&mut self, sql: &str, arguments: Vec<Value>) -> Result<QueryCursor> {
        let context = self.query_context().await?;
        let options = rtdb_sql::PrepareOptions { parameter_types: arguments.iter().enumerate().map(|(index, value)| (index, rtdb_columnar::execution_type(&value.logical_type()))).collect(), default_timezone: context.timezone.clone(), generate_series_end_exclusive: context.options.generate_series_end_exclusive, ..Default::default() };
        let (prepared, context) = rtdb_session::prepare_query_at_snapshot(sql, context, &options, &arguments).await?;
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
    if !transaction_evidence::matches_transaction_result(batch, false, key)? {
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

    pub(crate) async fn query_context(&self, database: &str, basis: &QueryBasis<PlacedQueryCapture>, cancellation: &CancellationToken) -> Result<Arc<QueryContext>> {
        self.query_context_at_cut(database, basis, CatalogReadCut::Current, cancellation).await
    }

    pub(crate) async fn inspection_context(&self, database: &str, basis: &QueryBasis<PlacedQueryCapture>, cancellation: &CancellationToken) -> Result<Arc<QueryContext>> {
        let cut = if basis.capture.is_none() && basis.resume_token.is_none() {
            CatalogReadCut::CurrentWriter
        } else {
            CatalogReadCut::Current
        };
        self.query_context_at_cut(database, basis, cut, cancellation).await
    }

    async fn query_context_at_cut(&self, database: &str, basis: &QueryBasis<PlacedQueryCapture>, cut: CatalogReadCut,
        cancellation: &CancellationToken,
    ) -> Result<Arc<QueryContext>> {
        self.while_placed(database, || self.query_context_on_attachment(database, basis, cut, cancellation)).await
    }

    /// A read refused as no longer held while the node still holds the session's placement is read again, within
    /// [`REOPEN_WAIT`]: a reopen replacing the attachment ([`Node::reopen`]), or a writer recovering or about to roll,
    /// which answers `NoWriter` until it does, leaves the database here.
    async fn while_placed<T, F: Future<Output = Result<T>>>(&self, database: &str, mut read: impl FnMut() -> F) -> Result<T> {
        let deadline = self.node.runtime_now() + REOPEN_WAIT;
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

    async fn query_context_on_attachment(&self, database: &str, basis: &QueryBasis<PlacedQueryCapture>, cut: CatalogReadCut,
        cancellation: &CancellationToken,
    ) -> Result<Arc<QueryContext>> {
        self.node.query_context_in_placement(database, basis, self.identity.as_ref(), Some(&self.placement()), cut, cancellation).await
    }

    pub(crate) async fn await_durable_source(&self, database: &str, cancellation: &CancellationToken) -> Result<()> {
        self.node.await_durable_source(database, self.identity.as_ref(), Some(&self.placement()), cancellation).await
    }

    pub(crate) fn visible_databases(&self) -> Result<BTreeMap<String, Arc<Database>>> {
        Ok(BTreeMap::from([(self.database.clone(), self.database()?)]))
    }

    async fn fresh_snapshot_basis_once(&self, default_sql_clock: Option<rtdb_types::Instant>, cancellation: &CancellationToken)
        -> Result<(TimeBasis, Option<PlacedQueryCapture>)>
    {
        self.node.ensure_open()?;
        let database = self.database()?;
        let Some(clock) = default_sql_clock else { return Ok((self.snapshot_basis()?, None)) };
        let admitted = self.node.admit_attached(&self.database, DatabaseAccess::Read, self.identity.as_ref(), cancellation).await?;
        let attachment = self.node.admitted_database(admitted, &self.database, Some(&Arc::downgrade(&database)))?;
        let capture = open_log_sql(&attachment, At::Linearizable, clock.as_micros()?, cancellation).await?;
        self.node.attached_database(&self.database, Some(&capture.attachment))?;
        Ok((TimeBasis::default(), Some(PlacedQueryCapture(QueryCapture::DbLog(Arc::new(capture))))))
    }
}

async fn open_log_sql(
    attachment: &Arc<Database>, at: At, now: Timestamp, cancellation: &CancellationToken,
) -> Result<LogQueryCapture<Database, QueryHead>> {
    let read = attachment.serving_driver().query_head(at, now, cancellation).await.map_err(|error| {
        if at == At::Linearizable && error.is(rtdb_types::AnomalyKind::NoWriter) {
            lost_placement(attachment.name())
        } else {
            error
        }
    })?;
    Ok(LogQueryCapture { attachment: Arc::downgrade(attachment), read })
}

/// Waits until `driver`'s writer-confirmed head reaches `time`, or `deadline`.
async fn await_applied_time(
    driver: &dyn crate::serving::ServingDriver, time: Timestamp, now: Timestamp, deadline: tokio::time::Instant,
    clock: &dyn rtdb_types::HostClock, cancellation: &CancellationToken,
) -> Result<()> {
    let workload = driver.workload().ok_or_else(|| Anomaly::unsupported("rtdb/applied-watch", "The attachment applies no log to watch"))?;
    let wait = async {
        let mut applied = workload.watch_applied().await;
        loop {
            applied.mark_seen();
            if driver.query_head(At::Latest, now, cancellation).await?.cut.system_time >= time { return Ok(()); }
            if tokio::time::Instant::from_std(clock.runtime_now()) >= deadline { return Err(timeout_error()); }
            applied.changed(deadline).await?;
        }
    };
    cancellation.run_until_cancelled(wait).await.ok_or_else(cancelled)?
}

#[async_trait]
impl SessionService<PlacedQueryCapture, OpenWrite> for NativeSessionService {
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
    fn query_instant(&self) -> rtdb_types::Instant { self.node.query_instant() }
    /// An uncapped basis: a fresh read of a writer-decided database captures its writer's head.
    fn snapshot_basis(&self) -> Result<TimeBasis> {
        self.node.ensure_open()?;
        self.database()?;
        Ok(TimeBasis { databases: BTreeMap::from([(self.database.clone(), vec![None])]) })
    }
    async fn fresh_query_instant(&self) -> Result<rtdb_types::Instant> {
        match &self.node.factory.decision_clock {
            Some(_) => Ok(self.node.receiver_time().await?.into()),
            None => Ok(self.node.query_instant()),
        }
    }

    async fn fresh_snapshot_basis(&self, default_sql_clock: Option<rtdb_types::Instant>, cancellation: &CancellationToken)
        -> Result<(TimeBasis, Option<PlacedQueryCapture>)>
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

    async fn submit_scheduled(&self, database: &str, operations: Vec<ScheduledOperation<PreparedDml>>, options: SubmitOptions, permit: Option<rtdb_session::ReplaySubmissionPermit>, cancellation: &CancellationToken) -> Result<SubmittedTx> {
        if permit.is_some() { return Err(Anomaly::unsupported("rtdb.node/private-replay-unsupported", "This session service cannot submit a private replay")); }
        self.node.submit(database, operations, options, None, self.identity.as_ref(), Some(&self.placement()), cancellation).await
    }
    async fn submit_scheduled_async(&self, database: &str, operations: Vec<ScheduledOperation<PreparedDml>>, options: SubmitOptions, cancellation: &CancellationToken) -> Result<SubmittedTx> {
        self.node.submit(database, operations, options, None, self.identity.as_ref(), Some(&self.placement()), cancellation).await
    }
    async fn open_transaction(&self, database: &str, options: SubmitOptions, cancellation: &CancellationToken) -> Result<Option<crate::OpenWrite>> {
        self.node.open_write(database, options, self.identity.as_ref(), Some(&self.placement()), cancellation).await.map(Some)
    }
    async fn commit_transaction(&self, database: &str, open: crate::OpenWrite, operations: Vec<ScheduledOperation<PreparedDml>>, options: SubmitOptions, cancellation: &CancellationToken) -> Result<SubmittedTx> {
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


fn closed() -> Anomaly { Anomaly::new(AnomalyCategory::Interrupted, "xtdb/node-closed", "Node is closed") }
fn cancelled() -> Anomaly { Anomaly::new(AnomalyCategory::Interrupted, "xtdb/operation-cancelled", "Operation was cancelled") }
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
