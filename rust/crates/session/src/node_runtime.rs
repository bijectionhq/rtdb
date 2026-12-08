use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use rtdb_cell::{LocalCatalog, LocalCatalogDriver, LocalPlacement, PlacedOpenPermit, PlacementAt, Reopen};
use rtdb_cell::agent::admission::placed_opens_for;
use rtdb_budget::memory::MemoryBudget;
use rtdb_auth::AuthUsers;
use rtdb_observe::CatalogMetrics;
use rtdb_query::{CatalogSnapshot, DatabaseSnapshot, Observation, QueryContext, QueryHost, ReadSettings};
use rtdb_tx::transaction_api::TransactionAuthorization;
use rtdb_fold_persisted::read::AdmittedRead;
use rtdb_cell::database_handle::read_selector::ReadSelector;
use rtdb_value::{error::{Anomaly, AnomalyCategory, Result}, timestamp::Timestamp};
use tokio_util::sync::CancellationToken;

use crate::{
    connection::{NativeSession, NativeSessionService, PlacedSessionHost, QueryBasis, REOPEN_WAIT}, QueryCapture,
};

mod config;
mod database;
mod metrics;
pub mod registry;
mod runtime;
pub use runtime::build_auth_batches;

pub use config::NodeOptions;
pub use database::{Database, WriteResolverContext};
use database::{DatabaseFactory, PlacedServingAttachment};
use rtdb_auth::Principal;
use rtdb_effects::WallClock;


#[derive(Clone)]
pub struct NodeServices {
    pub cpu: Option<Arc<dyn rtdb_effects::CpuMeter>>,
    pub entropy: Option<Arc<dyn rtdb_effects::Entropy>>,
    pub monotonic: Arc<dyn rtdb_effects::Monotonic>,
    pub transaction_authorization: Arc<dyn TransactionAuthorization>,
    pub clock: Arc<dyn WallClock>,
    pub catalog_users: Arc<dyn AuthUsers>,
    pub catalog_metrics: Arc<dyn CatalogMetrics>,
    pub execution_observer: Option<Arc<dyn rtdb_observe::ExecutionObserver>>,
    pub tracer: Option<Arc<dyn rtdb_observe::Tracer>>,
    /// Splits a placed database's large scans into fragments other nodes read; absent, every scan reads its tries here.
    pub scan_fragmenter: Option<Arc<dyn rtdb_query_scan::ScanFragmenter>>,
    /// Consulted by every scan before it opens, unless `NodeOptions::scan_acceleration` is off.
    pub indexes: Vec<Arc<dyn rtdb_query::IndexAccess>>,
    /// Immutable side-index plug-in registry assembled at host startup.
    pub side_indexes: Arc<rtdb_query::SideIndexes>,
}

/// Process-supplied initialization and ordered index capabilities for this runtime.
pub struct RuntimeAssembly {
    pub write_resolver: fn(WriteResolverContext) -> Arc<dyn rtdb_tx::resolution::Resolver>,
    pub ordered_index: fn() -> Arc<dyn rtdb_query::IndexAccess>,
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
    factory: Arc<DatabaseFactory>,
    placement: Arc<LocalPlacement<Database, PlacedServingAttachment>>,
    run: Arc<NodeRun>,
    pub(crate) runtime: Arc<runtime::RuntimeProviders>,
    scan_fragmenter: Option<Arc<dyn rtdb_query_scan::ScanFragmenter>>,
    shared_plans: Arc<crate::SharedPlans>,
}

pub struct NodeDriver {
    node: Node,
    catalog: LocalCatalogDriver<Database, PlacedServingAttachment>,
}

impl Node {
    /// The provider observes current catalog generations and keeps no node or database alive between samples.
    pub fn metrics_provider(&self) -> Result<Arc<dyn CatalogMetrics>> {
        Ok(Arc::new(metrics::NodeMetrics::new(
            Arc::downgrade(self.catalog()), Arc::downgrade(&self.factory), Arc::downgrade(&self.shared_plans), Arc::clone(self.memory()),
        )?))
    }
    pub fn execution_observer(&self) -> Option<Arc<dyn rtdb_observe::ExecutionObserver>> { self.factory.execution_observer.clone() }
    pub fn tracer(&self) -> Option<Arc<dyn rtdb_observe::Tracer>> { self.factory.tracer.clone() }
    /// Opens the runtime on the supplied budget and returns its unstarted catalog driver.
    pub async fn open_with_memory(
        mut options: NodeOptions, mut services: NodeServices, memory: Arc<MemoryBudget>, assembly: RuntimeAssembly,
    ) -> Result<(Self, NodeDriver)> {
        if memory.limit_bytes() != options.execution_memory_bytes { return Err(Anomaly::incorrect("rtdb.node/invalid-memory-budget", "Node options and supplied execution budget have different limits")); }
        if options.command_capacity == 0 || options.execution_memory_bytes == 0 {
            return Err(Anomaly::incorrect("rtdb.node/invalid-options", "Node capacities must be positive"));
        }
        options.default_timezone = rtdb_lang::normalize_timezone(&options.default_timezone)?;
        let catalog = Arc::new(LocalCatalog::new());
        let scan_fragmenter = services.scan_fragmenter.take()
            .map(|peer| Arc::new(crate::ScanDispatch(peer)) as Arc<dyn rtdb_query_scan::ScanFragmenter>);
        services.indexes.insert(0, (assembly.ordered_index)());
        let factory = Arc::new(DatabaseFactory { write_resolver: assembly.write_resolver, query_memory: memory.scope(), memory,
            authorization: services.transaction_authorization, execution_observer: services.execution_observer, tracer: services.tracer,
            clock: services.clock, cpu: services.cpu, entropy: services.entropy, monotonic: services.monotonic,
            indexes: Arc::from(if options.scan_acceleration { services.indexes } else { Vec::new() }),
            side_indexes: services.side_indexes,
            options });
        let (placement, catalog_driver) = LocalPlacement::channel(
            Arc::clone(&catalog), factory.options.command_capacity, placed_opens_for(factory.memory.limit_bytes() as u64), closed,
        );
        let shared_plans = Arc::new(crate::SharedPlans::new(&factory.memory));
        let run = Arc::new(NodeRun::new());
        let runtime = Arc::new(runtime::RuntimeProviders { system_database: "xtdb".into(), users: services.catalog_users, metrics: services.catalog_metrics,
            catalog: Arc::clone(&catalog), factory: Arc::clone(&factory), owner: run.token.clone() });
        let node = Self { factory, placement: Arc::new(placement), run, runtime, scan_fragmenter, shared_plans };
        Ok((node.clone(), NodeDriver { node, catalog: catalog_driver }))
    }
    pub fn catalog(&self) -> &Arc<LocalCatalog<Database>> { self.placement.catalog() }
    pub fn memory(&self) -> &Arc<MemoryBudget> { &self.factory.memory }
    /// The budget a query or a result stream reserves from, as the node's query options shape it.
    pub fn query_memory(&self) -> Arc<MemoryBudget> { Arc::clone(&self.factory.query_memory) }
    pub fn hold_active_call(&self, _database: &Database) -> Option<Box<dyn Send + Sync>> {
        None
    }

    pub fn now(&self) -> Timestamp { Timestamp(self.factory.clock.now().as_micros()) }
    pub fn clock(&self) -> &Arc<dyn WallClock> { &self.factory.clock }
    pub fn monotonic(&self) -> Arc<dyn rtdb_effects::Monotonic> { Arc::clone(&self.factory.monotonic) }
    pub fn runtime_now(&self) -> tokio::time::Instant { self.factory.monotonic.now().into_tokio() }
    /// Captures the query clock without narrowing to the durable timestamp unit.
    pub fn query_instant(&self) -> rtdb_value::instant_text::Instant { self.factory.clock.now().to_query_instant() }
    pub fn shutdown(&self) { self.run.end(); }
    pub fn cancellation(&self) -> &CancellationToken { &self.run.token }
    fn ensure_open(&self) -> Result<()> { if self.run.ended() { Err(closed()) } else { Ok(()) } }

    pub fn session(&self, database: impl Into<String>, principal: Arc<Principal>) -> Result<NativeSession<NativeSessionService<Self>>> {
        NativeSessionService::open(self.clone(), database.into(), principal)
    }
    pub async fn admit_retained_statement(
        &self, read: &crate::StatementRead, principal: &Principal, cancellation: &CancellationToken,
    ) -> Result<()> {
        PlacedSessionHost::admit_retained_catalog(self, &read.0.catalog, principal, cancellation).await
    }

    pub async fn query_context(
        &self, database: &str, basis: &QueryBasis<QueryCapture<Database>>,
        principal: &Principal, cancellation: &CancellationToken,
    ) -> Result<Arc<QueryContext>> {
        PlacedSessionHost::query_context(self, database, basis, principal, cancellation).await
    }

    pub fn shared_plans(&self) -> &Arc<crate::SharedPlans> { &self.shared_plans }

    pub async fn wire_query_context(
        &self, database: &str, principal: &Principal, linearizable: bool,
        cancellation: &CancellationToken,
    ) -> Result<crate::StatementRead> {
        PlacedSessionHost::wire_query_context(self, database, principal, linearizable, cancellation).await.map(crate::StatementRead::new)
    }

    pub async fn wire_query_context_at_read(
        &self, database: &str, principal: &Principal, read: AdmittedRead,
        current_time: rtdb_value::instant_text::Instant, reader_scope: rtdb_query_scan::ReaderScope,
        cancellation: &CancellationToken,
    ) -> Result<crate::StatementRead> {
        PlacedSessionHost::wire_query_context_at_read(self, database, principal, read, current_time, reader_scope, cancellation)
            .await
            .map(crate::StatementRead::new)
    }

    pub async fn wire_await_time(
        &self, database: &str, principal: &Principal, time: Timestamp, timeout: Duration,
        cancellation: &CancellationToken,
    ) -> Result<()> {
        PlacedSessionHost::wire_await_time(self, database, principal, time, timeout, cancellation).await
    }

    /// The ports this node's statements execute with: its effects, wall clock, indexes and side indexes.
    /// How a statement on `held` is observed: through the node's configured observer and tracer, against the
    /// database's CPU budget, named by its session's `application_name` when a session issued it.
    pub(crate) fn observation(&self, held: &Database, application_name: Option<&str>) -> Observation {
        Observation {
            observer: self.factory.execution_observer.clone(),
            tracer: self.factory.tracer.clone(),
            parent: None,
            application_name: application_name.map(Arc::from),
            cpu: held.query_cpu_tracker(),
        }
    }

    /// How a wire read the node serves over a cell-admitted read is observed: through the node's configured observer
    /// and tracer, against `cpu` when the read is metered.
    pub fn wire_observation(&self, cpu: Option<&crate::ReadCpuAllowance>) -> Observation {
        Observation {
            observer: self.factory.execution_observer.clone(),
            tracer: self.factory.tracer.clone(),
            parent: None,
            application_name: None,
            cpu: cpu.map(|allowance| Arc::clone(&allowance.0)),
        }
    }

    fn query_host(&self) -> QueryHost {
        QueryHost {
            entropy: self.factory.entropy.clone(),
            monotonic: Some(Arc::clone(&self.factory.monotonic)),
            wall: Some(Arc::clone(&self.factory.clock)),
            indexes: Arc::clone(&self.factory.indexes),
            side_indexes: Arc::clone(&self.factory.side_indexes),
        }
    }

    /// Waits for this node's copy to reach the delegated fragment's transaction basis.
    /// The evaluator checks the exact snapshot it captures after the wait.
    pub async fn scan_fragment(&self, fragment: &rtdb_query_scan::ScanFragment, catch_up: Duration, cancellation: &CancellationToken) -> Result<Vec<u8>> {
        Ok(self.scan_fragment_retained(fragment, catch_up, cancellation).await?.into_bytes())
    }

    /// Serves the fragment with a reservation for the response's retained bytes.
    pub async fn scan_fragment_retained(&self, fragment: &rtdb_query_scan::ScanFragment, catch_up: Duration,
        cancellation: &CancellationToken) -> Result<rtdb_format::FragmentBytes> {
        self.ensure_open()?;
        let database = self.catalog().database(fragment.database())?;
        if fragment.origin.as_ref() != Some(database.fragment_origin()) {
            return Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb.node/fragment-origin", "The node's attachment under this name is another database"));
        }
        let basis = rtdb_value::coord::Cut::new(database.database_id(), u64::try_from(fragment.basis.tx_id.0)
            .map_err(|_| Anomaly::incorrect("rtdb.node/fragment-basis", "A fragment's basis has no log position"))?);
        let missed = || Anomaly::new(AnomalyCategory::Unavailable, "rtdb.node/fragment-basis", format!("{} did not reach the fragment's basis in time", database.name()));
        // A replay reads the basis as an exact cut, so a flush or a newer capture since the fragment was planned does
        // not refuse it.
        let query = database.serving().query();
        let admitted = tokio::time::timeout(catch_up, query.admit(ReadSelector::exact(basis), self.now(), cancellation));
        let admitted = cancellation.run_until_cancelled(admitted).await.ok_or_else(cancelled)?.map_err(|_| missed())??;
        // A fragment reads one partition, the catalog part's at its cut, with the files the fragment names.
        let read = AdmittedRead::Cut(admitted.catalog().clone()).unloaded(Arc::clone(database.storage.engine_files()))?
            .with_system_time_cap(Some(fragment.basis.system_time))?;
        let snapshots = BTreeMap::from([(database.name().to_owned(), DatabaseSnapshot::from_capture(read, rtdb_query::open_source))]);
        let catalog = CatalogSnapshot::new(database.name(), snapshots)?;
        let host = QueryHost { indexes: Arc::from(Vec::new()), side_indexes: Arc::new(rtdb_query::SideIndexes::empty()), ..self.query_host() };
        // A fragment is part of a statement its origin node observes.
        let context = QueryContext::hosted(catalog, host, Observation::unobserved(), ReadSettings::at(self.query_instant(), fragment.timezone.clone()), Arc::clone(&self.factory.memory), self.factory.options.query.clone(), cancellation, self.run.query_owner())?;
        rtdb_query::evaluate_fragment_retained(context, fragment).await
    }

    /// Attaches the exact serving database selected by a placed node's host.
    pub async fn attach_multi(
        &self, name: String, driver: Arc<crate::serving::Attachment>, placement: PlacementAt,
        permit: PlacedOpenPermit,
    ) -> Result<Arc<Database>> {
        self.ensure_open()?;
        self.placement.attach(name, permit, |name| {
            let token = self.catalog().placement_for(name, placement);
            PlacedServingAttachment { driver, token }
        }, same_serving_attachment).await
    }

    /// Reserves one placed open before starting replay. Returns `None` while every slot is in use.
    pub fn try_reserve_placed_open(&self) -> Result<Option<PlacedOpenPermit>> {
        self.ensure_open()?;
        self.placement.try_reserve_open()
    }

    /// Starts a reopen of the placed database `name`: until the guard drops, the attachment that replaces its current one
    /// continues the current one's placement, and a command that finds no attachment, or whose attachment the reopen
    /// is tearing down, waits up to [`REOPEN_WAIT`] for the replacement rather than being told the node no longer
    /// holds the database.
    pub fn reopen(&self, name: &str) -> Reopen<Database> { self.catalog().reopen(name) }

    /// Waits up to [`REOPEN_WAIT`] for a reopen of `name` ([`Node::reopen`]) to attach the replacement: a connection
    /// that arrives while the reopen has no attachment at the name opens on the replacement.
    pub async fn reopen_settled(&self, name: &str) {
        self.catalog().reopen_settled(name, self.runtime_now() + REOPEN_WAIT).await;
    }

    /// Stops serving a database this node holds: its attachment leaves the catalog and is cancelled.
    pub async fn detach_local(&self, name: String) -> Result<()> {
        self.ensure_open()?;
        self.placement.detach(name).await
    }
}

fn same_serving_attachment(
    database: Arc<Database>, requested: &database::PlacedServingAttachment,
) -> Result<Arc<Database>> {
    if database.application_placement() != requested.token.at()
        || !std::ptr::eq(database.serving(), requested.driver.as_ref())
    {
        return Err(Anomaly::new(AnomalyCategory::Unavailable, rtdb_value::error::NOT_HELD, "Another database is attached at this name"));
    }
    Ok(database)
}

impl NodeDriver {
    /// Closes an unstarted node and detaches anything attached to it.
    /// Use after listener setup fails; `run` consumes this same owner.
    pub async fn close_without_run(mut self) -> Result<()> {
        self.node.shutdown();
        self.catalog.close(closed);
        Ok(())
    }

    /// Applies attach and detach commands until the node shuts down.
    pub async fn run(mut self) -> Result<()> {
        let node = &self.node;
        self.catalog.run(
            &node.run.token,
            |name, serving| node.factory.open(name, serving, &node.run.token),
            same_serving_attachment,
        ).await;
        self.node.shutdown();
        self.catalog.close(closed);
        Ok(())
    }
}

#[async_trait]
impl crate::connection::NativeSessionHost for Node {
    type Attachment = Database;
    type Capture = QueryCapture<Database>;
    type Backend = NativeSessionService<Self>;

    fn attachment(&self, database: &str) -> Result<Arc<Database>> { self.catalog().database(database) }
    fn database_id(&self, database: &str) -> Result<[u8; 16]> { self.catalog().database(database).map(|db| db.database_id()) }

    fn open_session(&self, database: &str, principal: Arc<Principal>) -> Result<NativeSession<NativeSessionService<Self>>> {
        self.session(database, principal)
    }

    async fn reopen_settled(&self, database: &str) { Node::reopen_settled(self, database).await; }

    fn memory(&self) -> &Arc<MemoryBudget> { Node::memory(self) }
    fn query_memory(&self) -> Arc<MemoryBudget> { Node::query_memory(self) }
    fn cancellation(&self) -> &CancellationToken { Node::cancellation(self) }
    fn monotonic(&self) -> Arc<dyn rtdb_effects::Monotonic> { Node::monotonic(self) }
    fn wall_now(&self) -> Timestamp { Node::now(self) }
    fn execution_observer(&self) -> Option<Arc<dyn rtdb_observe::ExecutionObserver>> { Node::execution_observer(self) }
}

#[async_trait]
impl PlacedSessionHost for Node {
    fn shared_plans(&self) -> Option<&Arc<crate::SharedPlans>> { Some(Node::shared_plans(self)) }

    type Attachment = Database;

    fn catalog(&self) -> &Arc<LocalCatalog<Database>> { Node::catalog(self) }
    fn ensure_open(&self) -> Result<()> { Node::ensure_open(self) }
    fn memory(&self) -> &Arc<MemoryBudget> { Node::memory(self) }
    fn default_timezone(&self) -> &str { &self.factory.options.default_timezone }
    fn cancellation(&self) -> &CancellationToken { Node::cancellation(self) }
    fn now(&self) -> Timestamp { Node::now(self) }
    fn query_instant(&self) -> rtdb_value::instant_text::Instant { Node::query_instant(self) }
    fn execution_observer(&self) -> Option<Arc<dyn rtdb_observe::ExecutionObserver>> { Node::execution_observer(self) }
    fn tracer(&self) -> Option<Arc<dyn rtdb_observe::Tracer>> { Node::tracer(self) }
    fn entropy(&self) -> Option<Arc<dyn rtdb_effects::Entropy>> { self.factory.entropy.clone() }
    fn monotonic(&self) -> Arc<dyn rtdb_effects::Monotonic> { Arc::clone(&self.factory.monotonic) }
    async fn reopen_settled(&self, database: &str) { Node::reopen_settled(self, database).await }
    fn attachment_storage(attachment: &Database) -> &rtdb_cell::database_handle::read_files::DatabaseFiles {
        attachment.storage()
    }

    fn build_query_context(&self, database: &str, held: &Arc<Database>, snapshot: DatabaseSnapshot, settings: ReadSettings, include_virtual_providers: bool,
        application_name: Option<&str>, cancellation: &CancellationToken,
    ) -> Result<Arc<QueryContext>> {
        let snapshots = BTreeMap::from([(database.to_owned(), snapshot)]);
        let mut catalog = CatalogSnapshot::new(database, snapshots)?;
        if include_virtual_providers {
            catalog = catalog.with_virtual_providers(rtdb_query::VirtualProviders {
                auth: Some(Arc::new(runtime::NodeAuthVirtualRelation::new(
                    Arc::clone(&self.runtime),
                    cancellation.clone(),
                ))),
                log_inspection: None,
                metrics: Some(Arc::clone(&self.runtime.metrics)),
            });
        }
        catalog = catalog.with_fragmenter(self.scan_fragmenter.clone(), Some(held.fragment_origin().clone()));
        QueryContext::hosted(catalog, self.query_host(), self.observation(held, application_name), settings, Arc::clone(&self.factory.query_memory), self.factory.options.query.clone(), cancellation, self.run.query_owner())
    }
}

fn closed() -> Anomaly { Anomaly::new(AnomalyCategory::Interrupted, "xtdb/node-closed", "Node is closed") }
fn cancelled() -> Anomaly { Anomaly::new(AnomalyCategory::Interrupted, "xtdb/operation-cancelled", "Operation was cancelled") }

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

#[async_trait::async_trait]
impl rtdb_cell::agent::residency::LocalAttachments for Node {
    fn memory(&self) -> &MemoryBudget { Node::memory(self) }
    fn open_utilization(&self) -> f64 { self.placement.open_utilization() }
    fn reserve_open(&self) -> Result<Option<PlacedOpenPermit>> { self.try_reserve_placed_open() }
    fn attached(&self, name: &str) -> bool { self.catalog().database(name).is_ok() }
    fn reopen(&self, name: &str) -> Box<dyn Send> { Box::new(Node::reopen(self, name)) }

    async fn attach(
        &self, name: String, handle: Arc<rtdb_cell::database_handle::DatabaseHandle>, placement: PlacementAt, permit: PlacedOpenPermit,
        access: Option<rtdb_cell::records::TenantAccess>, pool: String, feed_key: Vec<u8>,
    ) -> Result<()> {
        let serving = crate::serving::Attachment::new(handle, Arc::clone(self.memory()))
            .with_tenant_access(access)
            .with_capability_scope(pool, feed_key);
        self.attach_multi(name, Arc::new(serving), placement, permit).await.map(drop)
    }

    async fn detach(&self, name: String) -> Result<()> { self.detach_local(name).await }
}
