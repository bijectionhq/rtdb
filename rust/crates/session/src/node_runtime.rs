use rtdb_value::error::public;
use std::collections::BTreeMap;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use rtdb_database::attached::{LocalCatalog, LocalCatalogDriver, AttachmentPort, AttachmentOpenPermit, Reopen};
use rtdb_history::attachment::placement::AttachmentGeneration;
use rtdb_database::attached::placed_opens_for;
use rtdb_budget::memory::MemoryBudget;
use rtdb_observe::CatalogMetrics;
use rtdb_query::{CatalogSnapshot, DatabaseSnapshot, DeliveryGuard, Observation, QueryAdmission, QueryContext, QueryHost, ReadSettings, Unguarded};
use rtdb_database::held_read::HeldRead;
use rtdb_adapter_feeds::read_files::DatabaseFiles;
use rtdb_history::attachment::read_selector::ReadSelector;
use {rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp}, rtdb_domain::scope::ScopeFilter};
use tokio_util::sync::CancellationToken;

use crate::{ReadCpuAllowance, StatementAdmission, connection::SessionPlacement, session::Session};

mod config;
mod database;
mod metrics;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod node_step;
pub mod registry;

pub use config::NodeOptions;
pub use database::{Database, WriteResolverContext};
use database::{DatabaseFactory, HostedServingAttachment};
use node_step::{Entry, FragmentPlace, Opening};
use rtdb_trust::principal::Principal;
use bijection_effects::WallClock;


#[derive(Clone)]
pub struct NodeServices {
    pub cpu: Option<Arc<dyn rtdb_effects::CpuMeter>>,
    pub entropy: Arc<dyn bijection_effects::Entropy>,
    pub monotonic: Arc<dyn bijection_effects::Monotonic>,
    pub clock: Arc<dyn WallClock>,
    pub catalog_metrics: Arc<dyn CatalogMetrics>,
    pub execution_observer: Option<Arc<dyn rtdb_observe::ExecutionObserver>>,
    pub tracer: Option<Arc<dyn rtdb_observe::Tracer>>,
    /// Splits a placed database's large scans into fragments other nodes read; absent, every scan reads its tries here.
    pub scan_fragmenter: Option<Arc<dyn rtdb_query_scan::ScanFragmenter>>,
    /// Immutable side-index plug-in registry assembled at host startup: its claims and read ports are consulted by every
    /// scan before it opens, unless `NodeOptions::scan_acceleration` is off.
    pub side_indexes: Arc<rtdb_query::SideIndexes>,
    /// The tables of other systems that this node's statements read beside the stored ones. The host may register and
    /// remove tables while the node runs.
    pub external_tables: Arc<rtdb_query::ExternalTables>,
}

/// Process-supplied initialization for this runtime.
pub struct RuntimeAssembly {
    pub write_resolver: fn(WriteResolverContext) -> Arc<dyn rtdb_database::resolution::Resolver>,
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
    #[allow(clippy::indexing_slicing, reason = "Verus proves that the place is below the length, and `new` makes `QUERY_OWNER_SHARDS` owners.")]
    fn query_owner(&self) -> &CancellationToken {
        thread_local! { static SHARD: usize = NEXT_QUERY_OWNER.fetch_add(1, std::sync::atomic::Ordering::Relaxed); }
        &self.owners[node_step::owner_place(SHARD.with(|shard| *shard), self.owners.len())]
    }

    fn end(&self) {
        self.closed.store(true, std::sync::atomic::Ordering::Release);
        self.token.cancel();
    }

    fn ended(&self) -> bool { self.closed.load(std::sync::atomic::Ordering::Acquire) }
}

#[derive(Clone)]
pub struct Node {
    workers: Arc<dyn rtdb_columnar::BatchWorkers>,
    factory: Arc<DatabaseFactory>,
    placement: Arc<AttachmentPort<Database, HostedServingAttachment>>,
    run: Arc<NodeRun>,
    catalog_metrics: Arc<dyn CatalogMetrics>,
    scan_fragmenter: Option<Arc<dyn rtdb_query_scan::ScanFragmenter>>,
    shared_plans: Arc<crate::SharedPlans>,
    session_keyring: Arc<crate::portable::SessionStateKeyring>,
    /// The cell's principal-scoped key bindings every name-only keyed request (Native Transact/TxStatus, SQL commit)
    /// resolves first; none outside a cell.
    key_births: Option<Arc<dyn crate::key_births::KeyBirths>>,
    serving_role: rtdb_database::serving::ServingRole,
    /// On-demand pool database opener for disaggregated `StatelessAnalytical` reader nodes.
    stateless_analytical: Option<Arc<dyn crate::analytical::StatelessAnalyticalPort>>,
    /// Lane-isolated scan concurrency budget shared across this node's query executions.
    scan_admission: Arc<rtdb_query::ScanAdmissionBudget>,
}

pub struct NodeDriver {
    node: Node,
    catalog: LocalCatalogDriver<Database, HostedServingAttachment>,
}

impl Node {
    pub fn with_workers(mut self, workers: Arc<dyn rtdb_columnar::BatchWorkers>) -> Self {
        self.workers = workers;
        self
    }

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
        require_capacity(&memory, &options)?;
        options.default_timezone = rtdb_lang::normalize_timezone(&options.default_timezone)?;
        let catalog = Arc::new(LocalCatalog::new());
        let scan_fragmenter = services.scan_fragmenter.take()
            .map(|peer| Arc::new(crate::ScanDispatch(peer)) as Arc<dyn rtdb_query_scan::ScanFragmenter>);
        let session_keyring = session_keyring_from(&services.entropy)?;
        let factory = Arc::new(DatabaseFactory { write_resolver: assembly.write_resolver, query_memory: memory.scope(), memory,
            execution_observer: services.execution_observer, tracer: services.tracer,
            clock: services.clock, cpu: services.cpu, entropy: services.entropy, monotonic: services.monotonic,
            side_indexes: if options.scan_acceleration { services.side_indexes } else { Arc::new(services.side_indexes.without_acceleration()) },
            external_tables: services.external_tables, interactive_conflicts: Arc::default(), options });
        let (placement, catalog_driver) = AttachmentPort::channel(
            Arc::clone(&catalog), factory.options.command_capacity, placed_opens_for(node_step::open_memory(factory.memory.limit_bytes())), closed,
        );
        let shared_plans = Arc::new(crate::SharedPlans::new(&factory.memory));
        let run = Arc::new(NodeRun::new());
        let catalog_metrics = services.catalog_metrics;
        let node = Self {
            workers: Arc::new(rtdb_columnar::Serial),
            factory,
            placement: Arc::new(placement),
            run,
            catalog_metrics,
            scan_fragmenter,
            shared_plans,
            session_keyring,
            key_births: None,
            serving_role: rtdb_database::serving::ServingRole::ReadWrite,
            stateless_analytical: None,
            scan_admission: Arc::new(rtdb_query::ScanAdmissionBudget::default()),
        };
        Ok((node.clone(), NodeDriver { node, catalog: catalog_driver }))
    }

    /// Configures the sealed serving role (`ReadWrite` or `StatelessAnalytical`) for this node.
    pub fn with_serving_role(mut self, role: rtdb_database::serving::ServingRole) -> Self {
        self.serving_role = role;
        self
    }

    /// Installs the on-demand stateless analytical database opener port for `StatelessAnalytical` nodes.
    pub fn with_stateless_analytical(
        mut self,
        port: Arc<dyn crate::analytical::StatelessAnalyticalPort>,
    ) -> Self {
        self.stateless_analytical = Some(port);
        self
    }

    /// On-demand stateless analytical database opener port, when configured on this node.
    pub fn stateless_analytical(&self) -> Option<&Arc<dyn crate::analytical::StatelessAnalyticalPort>> {
        self.stateless_analytical.as_ref()
    }

    pub fn serving_role(&self) -> rtdb_database::serving::ServingRole {
        self.serving_role
    }

    pub fn is_stateless_analytical(&self) -> bool {
        self.serving_role.is_stateless_analytical()
    }

    /// Refuses write operations when this node operates in stateless analytical reader mode.
    pub fn require_writable(&self) -> Result<()> {
        enter(false, self.is_stateless_analytical(), true)
    }
    pub(crate) fn with_session_keyring(mut self, keyring: Arc<crate::portable::SessionStateKeyring>) -> Self {
        self.session_keyring = keyring;
        self
    }

    pub(crate) fn session_keyring(&self) -> &crate::portable::SessionStateKeyring {
        &self.session_keyring
    }

    pub fn catalog(&self) -> &Arc<LocalCatalog<Database>> { self.placement.catalog() }

    /// The attachment lookup port for the node's serving protocols.
    pub fn serving_catalog(&self) -> Arc<dyn rtdb_database::serving::ServingCatalog> { self.catalog().clone() }

    pub fn memory(&self) -> &Arc<MemoryBudget> { &self.factory.memory }

    /// Binds each keyed request's key to the database birth of its first admission through the cell's `births`.
    pub fn with_key_births(mut self, births: Arc<dyn crate::key_births::KeyBirths>) -> Self {
        self.key_births = Some(births);
        self
    }

    /// The cell's key bindings; none on a node outside a cell.
    pub fn key_births(&self) -> Option<&Arc<dyn crate::key_births::KeyBirths>> {
        self.key_births.as_ref()
    }
    /// The budget a query or a result stream reserves from, as the node's query options shape it.
    pub fn query_memory(&self) -> Arc<MemoryBudget> { Arc::clone(&self.factory.query_memory) }
    pub fn hold_active_call(&self, _database: &Database) -> Option<Box<dyn Send + Sync>> {
        None
    }

    pub fn now(&self) -> Timestamp { Timestamp(self.factory.clock.now().as_micros()) }
    pub fn clock(&self) -> &Arc<dyn WallClock> { &self.factory.clock }
    pub fn monotonic(&self) -> Arc<dyn bijection_effects::Monotonic> { Arc::clone(&self.factory.monotonic) }
    pub fn runtime_now(&self) -> tokio::time::Instant { tokio::time::Instant::from_std(self.factory.monotonic.now().into_std()) }
    /// Captures the query clock without narrowing to the durable timestamp unit.
    pub fn query_instant(&self) -> rtdb_value::instant_text::Instant { rtdb_lang::context::query_instant(self.factory.clock.now()) }
    pub fn shutdown(&self) { self.run.end(); }
    pub fn cancellation(&self) -> &CancellationToken { &self.run.token }
    pub(crate) fn ensure_open(&self) -> Result<()> { enter(self.run.ended(), false, false) }
    pub fn default_timezone(&self) -> &str { &self.factory.options.default_timezone }
    /// The statement timeout from the node's configuration: a session opens with it, and it ends each Flight SQL and
    /// native statement. `None` is no limit.
    pub fn default_statement_timeout(&self) -> Option<std::time::Duration> {
        self.factory.options.statement_timeout.filter(|timeout| node_step::limits(timeout.as_secs(), timeout.subsec_nanos()))
    }
    /// Where this node draws identifiers and secrets from.
    pub fn entropy(&self) -> &Arc<dyn bijection_effects::Entropy> { &self.factory.entropy }

    /// Opens a session on `database` for `principal`, served by this node's placement of it.
    pub fn session(&self, database: impl Into<String>, principal: Arc<Principal>) -> Result<Session> {
        SessionPlacement::open(self.clone(), database.into(), principal)
    }
    /// Re-admits a retained statement's read for `principal`, into the release of one page of its answer.
    pub async fn admit_retained_statement(
        &self, read: &crate::StatementRead, principal: &Principal, cancellation: &CancellationToken,
    ) -> Result<()> {
        self.admit_retained_catalog(&read.0.catalog, principal, cancellation).await
    }

    pub fn shared_plans(&self) -> &Arc<crate::SharedPlans> { &self.shared_plans }

    /// The 16-byte id of the database attached under `database`.
    pub fn database_id(&self, database: &str) -> Result<[u8; 16]> { self.catalog().database(database).map(|db| db.database_id()) }

    /// A query context over `snapshot` reading under `settings`, with the node's configured runtime and query options,
    /// for `principal`, observed through the node's configured observation; a session's statement also carries its `application_name`.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn build_query_admission(&self, database: &str, held: &Arc<Database>, snapshot: DatabaseSnapshot, settings: ReadSettings<impl Into<rtdb_domain::scope::StatementScope>>, principal: &Principal, system_reader: Option<&Arc<Principal>>,
        application_name: Option<&str>, cancellation: &CancellationToken,
    ) -> Result<QueryAdmission> {
        let snapshots = BTreeMap::from([(database.to_owned(), snapshot)]);
        let mut catalog = CatalogSnapshot::new(database, snapshots)?.with_writes(self.may_write(held, principal))
            .with_externals(self.factory.external_tables.seen_by(database));
        if system_reader.is_some() {
            catalog = catalog.with_system_providers(rtdb_query::context::SystemProviders {
                metrics: Some(Arc::clone(&self.catalog_metrics)),
            });
        }
        catalog = catalog.with_fragmenter(self.scan_fragmenter.clone(), Some(held.fragment_origin().clone()));
        QueryAdmission::new(catalog, self.query_host(), self.observation(held, application_name), settings, Arc::clone(&self.factory.query_memory), self.factory.options.query.clone(), cancellation, self.run.query_owner())
    }

    /// Opens a statement over a cell-admitted read with its existing row authority, the wire
    /// request's budget and the node's execution services, for the account of `principal`, which the request was admitted as.
    #[allow(clippy::too_many_arguments)]
    pub async fn admit_cell_statement(
        &self, database: &str, storage: &DatabaseFiles, read: HeldRead, memory: Arc<MemoryBudget>,
        clock: Timestamp, principal: &Principal, reader_scope: ScopeFilter, cpu: Option<&ReadCpuAllowance>,
        cancellation: &CancellationToken,
    ) -> Result<StatementAdmission> {
        let snapshot = crate::admitted_snapshot(read, storage).await?;
        let catalog = CatalogSnapshot::new(database, [(database.to_owned(), snapshot)].into())?
            .with_externals(self.factory.external_tables.seen_by(database));
        let settings = ReadSettings::at(clock, "UTC", rtdb_query::Asker::in_public(principal.user_id()), reader_scope, DeliveryGuard::Unguarded(Unguarded::Transport));
        QueryAdmission::new(
            catalog, self.query_host(), self.wire_observation(cpu), settings, memory,
            Default::default(), cancellation, self.run.query_owner(),
        ).map(StatementAdmission::over)
    }

    /// Admits a cut-pinned read-only analytical statement over a [`rtdb_adapter_feeds::read_capture::StatelessAnalyticalReader`]
    /// with full statement settings (timezone, `SNAPSHOT_TIME`, `default_valid_time`, `scan_iid_range`), binding its
    /// isolated analytical `MemoryBudget`, isolated `DatabaseFiles`, and explicit `ScopeFilter`. `delivery` judges
    /// every batch before it leaves, and `principal` is the one that the read was opened for.
    #[allow(clippy::too_many_arguments)]
    pub async fn admit_analytical_statement(
        &self,
        database: &str,
        reader: &rtdb_adapter_feeds::read_capture::StatelessAnalyticalReader,
        read: HeldRead,
        delivery: Arc<crate::serving::ViewedQueryDelivery>,
        settings: crate::AnalyticalStatementSettings,
        principal: &Principal,
        cpu: Option<&ReadCpuAllowance>,
        cancellation: &CancellationToken,
    ) -> Result<StatementAdmission> {
        read.require_erasure(reader.erase_mask_digest())?;
        let mut read_settings = ReadSettings::at(
            settings.current_time,
            settings.timezone,
            rtdb_query::Asker::new(principal.user_id(), &settings.search_path),
            reader.reader_scope().clone(),
            DeliveryGuard::Judged(delivery),
        );
        read_settings.system_time_cap = settings.snapshot_time;
        read_settings.default_valid_time = settings.default_valid_time;
        read_settings.default_valid_time_range = settings.default_valid_time_range;
        read_settings.scan_iid_range = settings.scan_iid_range.map(|range| (range.start, range.end));
        let snapshot = crate::admitted_snapshot(read, reader.storage()).await?;
        let catalog = CatalogSnapshot::new(database, [(database.to_owned(), snapshot)].into())?
            .with_externals(self.factory.external_tables.seen_by(database));
        QueryAdmission::new(
            catalog,
            self.query_host(),
            self.wire_observation(cpu),
            read_settings,
            Arc::clone(reader.memory()),
            self.factory.options.query.clone(),
            cancellation,
            self.run.query_owner(),
        )
        .map(StatementAdmission::over)
    }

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

    /// The ports this node's statements execute with: its effects, wall clock and side indexes.
    fn query_host(&self) -> QueryHost {
        QueryHost {
            workers: Arc::clone(&self.workers),
            entropy: Some(Arc::clone(&self.factory.entropy)),
            monotonic: Some(Arc::clone(&self.factory.monotonic)),
            wall: Some(Arc::clone(&self.factory.clock)),
            side_indexes: Arc::clone(&self.factory.side_indexes),
            scan_admission: Some(Arc::clone(&self.scan_admission)),
        }
    }

    /// Waits for this node's copy to reach the delegated fragment's transaction basis.
    /// The evaluator checks the exact snapshot it captures after the wait. The answer stays charged until it is dropped.
    pub async fn scan_fragment(&self, fragment: &rtdb_query_scan::ScanFragment, catch_up: Duration,
        cancellation: &CancellationToken) -> Result<rtdb_ipc::fragment::FragmentBytes> {
        self.ensure_open()?;
        let database = self.catalog().database(fragment.database())?;
        let basis = fragment_basis(&database, fragment)?;
        // A replay reads an exact cut. The catch-up duration bounds waiting for apply progress,
        // including a zero wait when the node can already admit the cut.
        let placed = database.serving().placed();
        let at = ReadSelector::exact(basis);
        let admitted = placed.admit_statement_cut_within(catch_up, cancellation, || {
            placed.handle().admit_read(&database.storage, at)
        }).await.map_err(|error| {
            if error.has_detail(public::BASIS_AHEAD) {
                Anomaly::from_code(crate::errors::FRAGMENT_BASIS, format!("{} did not reach the fragment's basis in time", database.name()))
            } else {
                error
            }
        })?;
        let read = HeldRead::from(admitted).fragment_capture(fragment.table(), &database.storage).await?
            .with_system_time_cap(Some(fragment.basis.system_time))?;
        let snapshots = BTreeMap::from([(database.name().to_owned(), DatabaseSnapshot::from_capture(read, rtdb_query::open_source))]);
        let catalog = CatalogSnapshot::new(database.name(), snapshots)?;
        let mut host = self.query_host();
        host.side_indexes = Arc::new(host.side_indexes.without_acceleration());
        // A fragment is part of a statement its origin node observes.
        let context = QueryContext::hosted(catalog, host, Observation::unobserved(), ReadSettings::at(self.query_instant(), fragment.timezone.clone(), rtdb_query::Asker::nobody(), ScopeFilter::Unrestricted, DeliveryGuard::Unguarded(Unguarded::Fragment)), Arc::clone(&self.factory.memory), self.factory.options.query.clone(), cancellation, self.run.query_owner())?;
        rtdb_query::evaluate_fragment(context, fragment).await
    }

    /// Attaches the exact serving database selected by a placed node's host.
    pub async fn attach_hosted(
        &self, name: String, driver: Arc<crate::serving::Attachment>, placement: AttachmentGeneration,
        permit: AttachmentOpenPermit,
    ) -> Result<Arc<Database>> {
        self.ensure_open()?;
        let request = HostedServingAttachment { driver, token: Arc::new(placement) };
        self.placement.attach(name, permit, request, same_serving_attachment).await
    }

    /// Reserves one placed open before starting replay. Returns `None` while every slot is in use.
    pub fn try_reserve_attachment_open(&self) -> Result<Option<AttachmentOpenPermit>> {
        self.ensure_open()?;
        self.placement.try_reserve_open()
    }

    /// Starts a reopen of the placed database `name`.
    /// A bound and currently admitted session waits for the replacement for up to [`crate::connection::REOPEN_WAIT`].
    pub fn reopen(&self, name: &str) -> Reopen<Database> { self.catalog().reopen(name) }

    /// Stops serving a database this node holds: its attachment leaves the catalog and is cancelled.
    pub async fn detach_local(&self, name: String) -> Result<()> {
        self.ensure_open()?;
        self.placement.detach(name).await
    }
}

fn same_serving_attachment(
    database: Arc<Database>, requested: &database::HostedServingAttachment,
) -> Result<Arc<Database>> {
    let same_placement = *database.attachment_generation() == requested.token;
    let same_driver = std::ptr::eq(database.serving(), requested.driver.as_ref());
    if node_step::is_requested(same_placement, same_driver) {
        Ok(database)
    } else {
        Err(Anomaly::from_code(rtdb_history::attachment::errors::DATABASE_NOT_HELD, "Another database is attached at this name"))
    }
}

/// The options and the budget of a node agree, and both hold something.
fn require_capacity(memory: &MemoryBudget, options: &NodeOptions) -> Result<()> {
    match node_step::opening(memory.limit_bytes(), options.execution_memory_bytes, options.command_capacity) {
        Opening::Opens => Ok(()),
        Opening::OtherBudget => Err(Anomaly::from_code(crate::errors::INVALID_MEMORY_BUDGET, "Node options and supplied execution budget have different limits")),
        Opening::NoCapacity => Err(Anomaly::from_code(crate::errors::INVALID_OPTIONS, "Node capacities must be positive")),
    }
}

/// A keyring with one new secret.
fn session_keyring_from(entropy: &Arc<dyn bijection_effects::Entropy>) -> Result<Arc<crate::portable::SessionStateKeyring>> {
    let mut secret = [0; 32];
    entropy.fill_bytes(&mut secret).map_err(|_| rtdb_value::errors::entropy_failed())?;
    Ok(Arc::new(crate::portable::SessionStateKeyring::new(crate::portable::SessionStateKey::new(1, secret))))
}

fn enter(ended: bool, reader: bool, writes: bool) -> Result<()> {
    match node_step::entry(ended, reader, writes) {
        Entry::Enters => Ok(()),
        Entry::Closed => Err(closed()),
        Entry::ReadOnly => Err(Anomaly::from_code(
            crate::errors::READ_ONLY_TX,
            "Stateless analytical reader holds no writer tenure and refuses write statements",
        )),
    }
}

/// The cut of `database` that a fragment of another node's statement reads.
fn fragment_basis(database: &Database, fragment: &rtdb_query_scan::ScanFragment) -> Result<rtdb_storage_encoding::coord::Cut> {
    let same_origin = fragment.origin.as_ref() == Some(database.fragment_origin());
    match node_step::fragment_place(same_origin, fragment.basis.tx_id.0) {
        FragmentPlace::At(position) => Ok(rtdb_storage_encoding::coord::Cut::new(database.database_id(), position)),
        FragmentPlace::OtherOrigin => Err(Anomaly::from_code(crate::errors::FRAGMENT_ORIGIN, "The node's attachment under this name is another database")),
        FragmentPlace::NoPosition => Err(Anomaly::from_code(crate::errors::FRAGMENT_BASIS_POSITION, "A fragment's basis has no log position")),
    }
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
    pub fn run(mut self) -> impl Future<Output = Result<()>> + Send {
        async move {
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
}

fn closed() -> Anomaly { Anomaly::from_code(crate::errors::NODE_CLOSED, "Node is closed") }
fn cancelled() -> Anomaly { Anomaly::from_code(rtdb_database::errors::OPERATION_CANCELLED, "Operation was cancelled") }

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

    #[tokio::test]
    async fn stateless_analytical_node_refuses_writes_and_checks_erasure_digest() {
        struct EmptyMetrics;
        impl CatalogMetrics for EmptyMetrics {
            fn metrics(&self) -> Result<rtdb_observe::CatalogRows<rtdb_observe::CatalogMetric>> {
                Ok(rtdb_observe::CatalogRows::new(Vec::new(), Arc::new(())))
            }
        }

        let options = NodeOptions {
            execution_memory_bytes: 8 << 20,
            ..NodeOptions::default()
        };
        let memory = MemoryBudget::new(options.execution_memory_bytes);
        let services = NodeServices {
            cpu: None,
            entropy: rtdb_effects::system::entropy(),
            monotonic: rtdb_effects::system::monotonic(),
            clock: rtdb_effects::system::wall(),
            catalog_metrics: Arc::new(EmptyMetrics),
            execution_observer: None,
            tracer: None,
            scan_fragmenter: None,
            side_indexes: Arc::new(rtdb_query::SideIndexes::empty()),
            external_tables: Arc::new(rtdb_query::ExternalTables::empty()),
        };
        let assembly = RuntimeAssembly {
            write_resolver: |_| unreachable!("stateless analytical node never constructs a write resolver"),
        };
        let (node, driver) = Node::open_with_memory(options, services, memory, assembly).await.unwrap();
        assert!(!node.is_stateless_analytical());
        assert!(node.require_writable().is_ok());

        let analytical = node.with_serving_role(rtdb_database::serving::ServingRole::StatelessAnalytical);
        assert!(analytical.is_stateless_analytical());
        assert!(analytical.stateless_analytical().is_none());
        assert_eq!(analytical.require_writable().unwrap_err().code, crate::errors::READ_ONLY_TX);

        #[derive(Debug)]
        struct StubPort;
        #[async_trait::async_trait]
        impl crate::StatelessAnalyticalPort for StubPort {
            async fn admit_database(
                &self,
                _: &str,
                _: &Principal,
                _: &CancellationToken,
            ) -> Result<crate::StatelessDatabaseGrant> {
                Err(crate::catalog_not_admitted())
            }
            async fn open_read(
                &self,
                _: &str,
                _: &Principal,
                _: Option<rtdb_storage_encoding::coord::Cut>,
                _: Option<&std::collections::BTreeSet<Vec<u8>>>,
                _: &CancellationToken,
            ) -> Result<crate::OpenedStatelessRead> {
                Err(crate::catalog_not_admitted())
            }
        }
        let wired = analytical.with_stateless_analytical(Arc::new(StubPort));
        assert!(wired.stateless_analytical().is_some());

        driver.close_without_run().await.unwrap();
    }
}

#[async_trait::async_trait]
impl rtdb_database::attached::LocalAttachments for Node {
    fn memory(&self) -> &MemoryBudget { Node::memory(self) }
    fn open_utilization(&self) -> f64 { self.placement.open_utilization() }
    fn reserve_open(&self) -> Result<Option<AttachmentOpenPermit>> { self.try_reserve_attachment_open() }
    fn attached(&self, name: &str) -> bool { self.catalog().database(name).is_ok() }
    fn reopen(&self, name: &str) -> Box<dyn Send> { Box::new(Node::reopen(self, name)) }

    async fn attach(
        &self, name: String, handle: Arc<rtdb_database::DatabaseHandle>, placement: AttachmentGeneration, permit: AttachmentOpenPermit,
        access: rtdb_history::attachment::access::AttachmentAccess, pool: String, feed_key: Vec<u8>,
    ) -> Result<()> {
        let serving = crate::serving::Attachment::new(rtdb_database::serving::HostedDatabase::new(handle, Arc::clone(self.memory()))
            .with_attachment_access(access)
            .with_capability_scope(pool, feed_key));
        self.attach_hosted(name, Arc::new(serving), placement, permit).await.map(drop)
    }

    async fn detach(&self, name: String) -> Result<()> { self.detach_local(name).await }
}
