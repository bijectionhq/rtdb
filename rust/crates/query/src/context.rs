mod admission;
mod held_judgement;
mod snapshot;

pub use admission::{QueryAdmission, QueryBinding, QueryHost};
pub use held_judgement::HeldJudgement;
pub use snapshot::{CatalogSnapshot, DatabaseSnapshot};
pub(crate) use snapshot::authorization_catalog_unavailable;

use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_plan::TableBinding;
use rtdb_query_operators::{expression_execution::ExpressionContext, spill::{SpillFile, SpillReader, SpillRegion}};
use rtdb_delivery::delivery::{PlaintextDelivery, PlaintextView, RegionServed};
use rtdb_unit_store::cache::BufferPool;
use rtdb_value::{error::{Anomaly, Result}, id::TableRef, timestamp::Timestamp};
use tokio_util::sync::CancellationToken;

use crate::invalid;

#[cfg(test)]
use rtdb_fold_persisted::{read::partition_share::PartitionShare, snapshot::Snapshot};
#[cfg(test)]
use rtdb_query_operators::expression_execution::outer_bindings_size;

/// Non-capture system-relation providers wired at host assembly.
#[derive(Clone, Default)]
pub struct SystemProviders {
    pub metrics: Option<Arc<dyn rtdb_observe::CatalogMetrics>>,
}

#[derive(Clone, Debug)]
pub struct QueryOptions {
    pub batch_rows: usize,
    pub list_batch_rows: usize,
    /// Bytes a sort may hold, ordering scratch included, before it spills its block as a sorted run.
    pub sort_memory_bytes: usize,
    /// The largest limit a sort answers by keeping only its candidates; a larger one sorts blocks and spills them.
    pub top_k_rows: usize,
    /// Build-row threshold for join Bloom/IID filters; exceeding it disables the filters.
    pub join_build_rows: i64,
    /// Disk bytes one query's spill files may hold at once; zero refuses the first spilled byte.
    /// [`QueryOptions::UNLIMITED_SPILL`], the default, sets no limit, as XTDB sets none; a node may configure one.
    pub spill_limit_bytes: u64,
    pub materialized_spill_rows: usize,
    /// Bytes a materialized binding may buffer before it writes its pages to disk instead.
    pub materialized_memory_bytes: usize,
    pub bypass_temporal_pruning: bool,
    /// SQL GENERATE_SERIES excludes its endpoint when the process compatibility setting is enabled.
    pub generate_series_end_exclusive: bool,
}
impl QueryOptions {
    /// The spill limit that refuses no bytes: every node's default, embedded or server.
    pub const UNLIMITED_SPILL: u64 = u64::MAX;
}
impl Default for QueryOptions {
    fn default() -> Self {
        Self {
            batch_rows: 1024, list_batch_rows: 1024, sort_memory_bytes: 64 << 20, top_k_rows: 12_800,
            join_build_rows: 100_000, spill_limit_bytes: Self::UNLIMITED_SPILL, materialized_spill_rows: 100_000,
            materialized_memory_bytes: 64 << 20, bypass_temporal_pruning: false, generate_series_end_exclusive: false,
        }
    }
}

/// How a statement is observed, stated when its context is built (Pass J §3.1 `Execution`; coordinator ruling
/// 2026-12-08): the execution observer its cursors record durations and errors to, the tracer and span parent its spans
/// open under, the application name those spans carry, and the CPU budget its pulls are measured against. Every
/// statement a host builds, wire reads included, carries the host's configured observation;
/// [`Observation::unobserved`] stands only where none is configured.
#[derive(Clone)]
pub struct Observation {
    pub observer: Option<Arc<dyn rtdb_observe::ExecutionObserver>>,
    pub tracer: Option<Arc<dyn rtdb_observe::Tracer>>,
    pub parent: Option<rtdb_observe::SpanContext>,
    pub application_name: Option<Arc<str>>,
    pub cpu: Option<Arc<crate::QueryCpu>>,
}

impl Observation {
    /// No observer, tracer, application name or CPU budget: a tool's or test's bare engine.
    pub fn unobserved() -> Self {
        Self { observer: None, tracer: None, parent: None, application_name: None, cpu: None }
    }
}

/// What a statement reads under, resolved by the session before its context is built (Pass J §3.1 `Execution`, §3.2;
/// coordinator ruling 2026-12-08): the statement clock and whether it was pinned, the session time zone, whom it runs for and
/// where it looks its names up, the system-time
/// cap every captured partition is lowered to, the redeemed snapshot token, the reader scope auth admission placed,
/// and the guard a delivery of its answer is checked against.
#[derive(Clone)]
pub struct ReadSettings<V = rtdb_value::labels::ReaderScope> {
    pub clock: rtdb_value::instant_text::Instant,
    pub pinned: bool,
    pub timezone: String,
    /// What `current_user` and the functions of the search path answer.
    pub asker: rtdb_lang::Asker,
    pub system_time_cap: Option<Timestamp>,
    pub default_valid_time: Option<Timestamp>,
    pub default_valid_time_range: Option<rtdb_value::time::Interval>,
    pub scan_iid_range: Option<(rtdb_value::id::Iid, rtdb_value::id::Iid)>,
    pub snapshot_token: Option<Arc<str>>,
    pub reader_scope: V,
    pub delivery_guard: DeliveryGuard,
    pub traffic_lane: rtdb_budget::traffic_lane::TrafficLane,
    pub deadline: Option<logkeeper_contract::effects::Tick>,
}

impl<V> ReadSettings<V> {
    /// Reads at the observed instant under the caller's supplied scope, with no cap or token. `delivery_guard`
    /// judges each delivery of the answer.
    pub fn at(clock: impl Into<rtdb_value::instant_text::Instant>, timezone: impl Into<String>, asker: rtdb_lang::Asker, reader_scope: V, delivery_guard: DeliveryGuard) -> Self {
        Self {
            clock: clock.into(), pinned: false, timezone: timezone.into(), asker, system_time_cap: None,
            default_valid_time: None, default_valid_time_range: None, scan_iid_range: None, snapshot_token: None,
            reader_scope, delivery_guard,
            traffic_lane: rtdb_budget::traffic_lane::TrafficLane::Interactive,
            deadline: None,
        }
    }
}

/// What a statement's own `SETTING` clause changes, resolved by the session once the statement is bound against its
/// context's catalog: a statement clock (pinned or observed), a lower system-time cap, and whether a redeemed snapshot
/// token is cleared.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct StatementSettings {
    pub clock: Option<(rtdb_value::instant_text::Instant, bool)>,
    pub system_time_cap: Option<Timestamp>,
    pub clears_snapshot_token: bool,
}

/// Where a query's executions are observed and its spans are parented, and the application name the spans carry.
#[derive(Clone, Default)]
pub(crate) struct QueryTracing {
    pub observer: Option<Arc<dyn rtdb_observe::ExecutionObserver>>,
    pub tracer: Option<Arc<dyn rtdb_observe::Tracer>>,
    pub parent: Option<rtdb_observe::SpanContext>,
    pub application_name: Option<(Arc<str>, Arc<rtdb_budget::memory::MemoryReservation>)>,
}

impl QueryTracing {
    /// The tracer, if it records query spans.
    pub fn query_tracer(&self) -> Option<&Arc<dyn rtdb_observe::Tracer>> { self.tracer.as_ref().filter(|tracer| tracer.query_enabled()) }
}

pub(crate) fn operator_evidence_enabled(context: &QueryContext) -> bool {
    context.tracing.parent.is_some() && context.tracing.query_tracer().is_some()
}

#[derive(Clone)]
pub struct QueryContext {
    pub catalog: CatalogSnapshot,
    pub memory: Arc<MemoryBudget>,
    pub current_time: rtdb_value::instant_text::Instant,
    pub default_valid_time: Option<Timestamp>,
    pub default_valid_time_range: Option<rtdb_value::time::Interval>,
    pub scan_iid_range: Option<(rtdb_value::id::Iid, rtdb_value::id::Iid)>,
    pub timezone: String,
    pub session_env: Arc<rtdb_lang::SessionEnv>,
    pub statement_instant: rtdb_lang::StatementInstant,
    pub(crate) host: QueryHost,
    pub options: QueryOptions,
    pub cancellation: CancellationToken,
    pub(crate) owner_cancellation: CancellationToken,
    pub(crate) spill: Arc<SpillRegion>,
    pub(crate) tracing: QueryTracing,
    pub(crate) operator_root: Option<Arc<Self>>,
    pub(crate) text_bindings: Option<Arc<crate::text_scores::TextBindings>>,
    pub(crate) snapshot_token: Option<Arc<str>>,
    pub(crate) query_cpu: Option<Arc<crate::QueryCpu>>,
    /// Whether this is the context of one read, whose answer a client waits for ([`Self::as_one_read`]).
    one_read: bool,
    delivery: QueryDelivery,
    visibility: rtdb_value::labels::ReadVisibility,
    read_ctx: rtdb_unit_store::ReadContextSlot,
    traffic_lane: rtdb_budget::traffic_lane::TrafficLane,
    deadline: Option<logkeeper_contract::effects::Tick>,
}

fn session_env(timezone: &str, database: &str, asker: rtdb_lang::Asker) -> Result<Arc<rtdb_lang::SessionEnv>> {
    let zone = rtdb_value::zone::ZoneId::parse(timezone)?;
    let session_memory = MemoryBudget::new(32 << 20);
    rtdb_lang::SessionEnv::new(
        zone,
        rtdb_lang::DeclaredLocale::root(),
        asker,
        database,
        rtdb_lang::ServerIdentity::current(),
        &session_memory,
    )
}

fn statement_instant(current_time: rtdb_value::instant_text::Instant, pinned: bool) -> rtdb_lang::StatementInstant {
    if pinned {
        rtdb_lang::StatementInstant::pinned(current_time)
    } else {
        rtdb_lang::StatementInstant::observed_instant(current_time, None)
    }
}

/// Lowers the system-time cap of every captured database partition to `cap`; refuses below the history floor.
fn cap_system_time(catalog: &mut CatalogSnapshot, cap: Option<Timestamp>) -> Result<()> {
    for (_, database) in catalog.database_snapshots_mut() {
        database.cap_partitions(cap)?;
    }
    Ok(())
}

#[async_trait::async_trait]
pub trait QueryDeliveryGuard: Send + Sync {
    /// Judges the read against the erases that followed it, and returns the evidence that the cell's region still answers.
    async fn check(&self, cancellation: &CancellationToken) -> Result<RegionServed>;

    /// Whether the newest root still reads the file that the read lost.
    async fn still_reads(&self, lost: &LostFile) -> Result<bool>;
}

/// A stored file that a read could not finish reading.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LostFile {
    pub database: [u8; 16],
    pub table: TableRef,
    /// The key of the file, or of its page view.
    pub file: String,
}

/// What judges a statement's answer against the erases that followed its read, before each delivery.
#[derive(Clone)]
pub enum DeliveryGuard {
    Judged(Arc<dyn QueryDeliveryGuard>),
    /// The statement's own grants judge no erase, because its answer leaves another way.
    Unguarded(Unguarded),
}

/// Why a statement carries no delivery guard of its own.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Unguarded {
    /// The transport that opened the statement judges each page itself before it hands the page on.
    Transport,
    /// The rows return to the statement that sent the fragment, and that statement carries the guard.
    Fragment,
    /// The rows decide a commit or are evaluated in place, and reach no reader.
    Internal,
}

#[derive(Clone)]
struct QueryDelivery {
    plaintext: Arc<PlaintextView>,
    guard: DeliveryGuard,
    held: Arc<HeldJudgement>,
}

impl QueryDelivery {
    async fn grant(
        &self, cancellation: &CancellationToken, owner: &CancellationToken,
        lease: Option<&rtdb_unit_store::ReadLease>,
    ) -> Result<PlaintextDelivery> {
        check_cancellation(cancellation, owner)?;
        let mut grant = owner.run_until_cancelled(cancellation.run_until_cancelled(self.plaintext.grant()))
            .await.flatten().ok_or_else(cancelled)??;
        if let DeliveryGuard::Judged(guard) = &self.guard {
            let began = self.held.begins();
            let region = owner.run_until_cancelled(guard.check(cancellation)).await.ok_or_else(cancelled)??;
            self.held.served(began);
            grant = grant.judged(region);
        }
        if let Some(lease) = lease { lease.check()?; }
        check_cancellation(cancellation, owner)?;
        grant.check()?;
        Ok(grant)
    }

    /// Runs `work`, which holds rows of the read, while the guard keeps serving the read.
    async fn while_served<T>(
        &self, cancellation: &CancellationToken, work: impl std::future::Future<Output = Result<T>>,
    ) -> Result<T> {
        match &self.guard {
            DeliveryGuard::Judged(guard) => self.held.while_served(work, || async { guard.check(cancellation).await.map(drop) }).await,
            DeliveryGuard::Unguarded(_) => work.await,
        }
    }
}

/// Delivery state for a result whose source work finished before publication.
pub struct MaterializedDelivery {
    delivery: QueryDelivery,
    cancellation: CancellationToken,
    owner_cancellation: CancellationToken,
    cutoff: Option<Arc<rtdb_unit_store::ReadLease>>,
}

impl MaterializedDelivery {
    /// What judges the grants of this result.
    pub fn guard(&self) -> &DeliveryGuard { &self.delivery.guard }

    pub async fn grant(&self) -> Result<PlaintextDelivery> {
        if let Some(cutoff) = &self.cutoff { cutoff.check()?; }
        let grant = self.delivery.grant(&self.cancellation, &self.owner_cancellation, self.cutoff.as_deref()).await?;
        let grant = match &self.cutoff {
            Some(cutoff) => grant.with_read_cutoff(Arc::clone(cutoff)),
            None => grant,
        };
        grant.check()?;
        Ok(grant)
    }
}

impl QueryContext {
    /// An unobserved statement on a [`QueryHost::detached`] host, cancelled by `parent_cancellation` alone. Nothing judges
    /// its delivery, so only tests build one; a serving path names its guard to [`QueryContext::hosted`].
    #[cfg(any(test, feature = "test-support"))]
    pub fn new(
        catalog: CatalogSnapshot, memory: Arc<MemoryBudget>, current_time: impl Into<rtdb_value::instant_text::Instant>,
        timezone: impl Into<String>, reader_scope: impl Into<rtdb_value::labels::ReadVisibility>, options: QueryOptions,
        parent_cancellation: &CancellationToken,
    ) -> Result<Arc<Self>> {
        Self::observed(catalog, Observation::unobserved(), memory, current_time, timezone, reader_scope, options, parent_cancellation)
    }
    /// A statement on a [`QueryHost::detached`] host observed through `observation`, cancelled by `parent_cancellation`
    /// alone, for tests as [`QueryContext::new`] is.
    #[cfg(any(test, feature = "test-support"))]
    #[allow(clippy::too_many_arguments)]
    pub fn observed(
        catalog: CatalogSnapshot, observation: Observation, memory: Arc<MemoryBudget>,
        current_time: impl Into<rtdb_value::instant_text::Instant>, timezone: impl Into<String>,
        reader_scope: impl Into<rtdb_value::labels::ReadVisibility>, options: QueryOptions, parent_cancellation: &CancellationToken,
    ) -> Result<Arc<Self>> {
        Self::hosted(catalog, QueryHost::detached(), observation, ReadSettings::at(current_time, timezone, rtdb_lang::Asker::in_public(Some("xtdb")), reader_scope, DeliveryGuard::Unguarded(Unguarded::Internal)), memory, options, parent_cancellation, parent_cancellation)
    }
    /// A statement executing with `host`'s ports, observed through `observation`, reading under `settings`. Both
    /// cancellation sources end active pulls; cancelling a cursor leaves either parent unchanged. The query holds a child
    /// of each, so its per-row checks never contend on a token every query shares.
    #[allow(clippy::too_many_arguments)]
    pub fn hosted(catalog: CatalogSnapshot, host: QueryHost, observation: Observation, settings: ReadSettings<impl Into<rtdb_value::labels::ReadVisibility>>, memory: Arc<MemoryBudget>, options: QueryOptions, parent_cancellation: &CancellationToken, owner_cancellation: &CancellationToken) -> Result<Arc<Self>> {
        Self::start(QueryAdmission::new(catalog, host, observation, settings, memory, options, parent_cancellation, owner_cancellation)?)
    }

    fn start(admission: QueryAdmission) -> Result<Arc<Self>> {
        let QueryAdmission { mut catalog, host, observation, settings, memory, options, cancellation, owner_cancellation } = admission;
        let ReadSettings { clock: current_time, pinned, timezone, asker, default_valid_time, default_valid_time_range, scan_iid_range, snapshot_token, reader_scope: visibility, delivery_guard, traffic_lane, deadline, .. } = settings;
        let read_ctx = rtdb_unit_store::ReadContextSlot::new(
            rtdb_unit_store::ReadContext::foreground().with_lease(catalog.read_lease()),
        );
        catalog.bind_read_context(read_ctx.clone());
        let spill = Arc::new(SpillRegion::new(options.spill_limit_bytes)?);
        let session_env = session_env(&timezone, &catalog.default_database, asker)?;
        let statement_instant = statement_instant(current_time, pinned);
        let monotonic = host.monotonic.clone().unwrap_or_else(|| Arc::clone(catalog.monotonic()));
        let held = Arc::new(HeldJudgement::new(Arc::clone(&monotonic)));
        let plaintext = PlaintextView::new(Arc::clone(&memory), monotonic, host.wall.clone());
        let delivery = QueryDelivery { plaintext, guard: delivery_guard, held };
        let Observation { observer, tracer, parent, application_name, cpu } = observation;
        let mut tracing = QueryTracing { observer, tracer, parent, application_name: None };
        if tracing.query_tracer().is_some() {
            tracing.application_name = application_name.and_then(|name| {
                let reservation = memory.reserve(name.len().checked_add(64)?).ok()?;
                Some((name, reservation))
            });
        }
        Ok(Arc::new(Self { catalog, memory, current_time, default_valid_time, default_valid_time_range, scan_iid_range, timezone, session_env, statement_instant, host, options, cancellation, owner_cancellation, spill, tracing, operator_root: None, text_bindings: None, snapshot_token, query_cpu: cpu, one_read: false, delivery, visibility, read_ctx, traffic_lane, deadline }))
    }

    /// This statement's context under the settings its own `SETTING` clause resolved to (Pass J §3.2): the clock it
    /// states, every captured partition lowered to its cap, and a cleared snapshot token.
    pub fn settled(mut self: Arc<Self>, settings: StatementSettings) -> Result<Arc<Self>> {
        if settings == StatementSettings::default() { return Ok(self); }
        let StatementSettings { clock, system_time_cap, clears_snapshot_token } = settings;
        let context = Arc::make_mut(&mut self);
        if clears_snapshot_token { context.snapshot_token = None; }
        if let Some((current_time, pinned)) = clock {
            context.current_time = current_time;
            context.statement_instant = statement_instant(current_time, pinned);
        }
        cap_system_time(&mut context.catalog, system_time_cap)?;
        Ok(self)
    }

    /// This context for one read and nothing else: what the read holds adds up, and a refusal of memory that no retry repairs
    /// ends it for good. The query of a write keeps the refusal that may be repeated.
    pub fn as_one_read(mut self: Arc<Self>) -> Arc<Self> {
        let context = Arc::make_mut(&mut self);
        context.memory = context.memory.scope_of_read(usize::MAX);
        context.one_read = true;
        self
    }

    /// `error` as the end of this context's query ([`rtdb_budget::memory::end_of_read`]).
    pub fn ended_by(&self, error: Anomaly) -> Anomaly {
        if !self.one_read { return error; }
        let sees_every_row = matches!(self.visibility, rtdb_value::labels::ReadVisibility::Query(rtdb_value::labels::ReaderScope::Unrestricted));
        rtdb_budget::memory::end_of_read(error, sees_every_row)
    }

    pub fn side_indexes(&self) -> &Arc<crate::SideIndexes> { &self.host.side_indexes }

    pub fn traffic_lane(&self) -> rtdb_budget::traffic_lane::TrafficLane { self.traffic_lane }

    pub fn deadline(&self) -> Option<logkeeper_contract::effects::Tick> { self.deadline }

    pub fn scan_admission(&self) -> Option<&Arc<crate::scan_admission::ScanAdmissionBudget>> {
        self.host.scan_admission.as_ref()
    }

    pub(crate) fn monotonic_now(&self) -> logkeeper_contract::effects::Tick {
        self.effective_monotonic().now()
    }

    fn effective_monotonic(&self) -> Arc<dyn logkeeper_contract::effects::Monotonic> {
        self.host.monotonic.clone().unwrap_or_else(|| Arc::clone(self.catalog.monotonic()))
    }


    pub fn execution_observer(&self) -> Option<&Arc<dyn rtdb_observe::ExecutionObserver>> { self.tracing.observer.as_ref() }
    /// This context with its executions' spans opened under `parent`, keeping its tracer: a statement's own derivation
    /// as it opens its query span, without thread-local context.
    pub fn under_span(mut self: Arc<Self>, parent: Option<rtdb_observe::SpanContext>) -> Arc<Self> {
        Arc::make_mut(&mut self).tracing.parent = parent;
        self
    }
    /// This context traced by `tracer` under `parent`, for the crate's own tracing tests.
    #[cfg(test)]
    pub(crate) fn traced(mut self: Arc<Self>, tracer: Option<Arc<dyn rtdb_observe::Tracer>>, parent: Option<rtdb_observe::SpanContext>) -> Arc<Self> {
        let tracing = &mut Arc::make_mut(&mut self).tracing;
        tracing.tracer = tracer;
        tracing.parent = parent;
        self
    }

    pub fn binding(&self) -> QueryBinding<'_> {
        QueryBinding {
            catalog: &self.catalog, memory: &self.memory, timezone: &self.timezone,
            generate_series_end_exclusive: self.options.generate_series_end_exclusive,
            cancellation: &self.cancellation, owner_cancellation: &self.owner_cancellation,
            tracer: self.tracing.query_tracer(), parent: self.tracing.parent,
        }
    }


    pub fn visibility(&self) -> &rtdb_value::labels::ReadVisibility {
        &self.visibility
    }


    /// Holds the selected catalogs from before the first read through answer production.
    pub async fn reading<T>(self: &Arc<Self>, work: impl std::future::Future<Output = Result<T>>) -> Result<T> {
        // Keep the work future pointer-sized across source admission and cancellation.
        let work = Box::pin(work);
        let _source = self.enter_reading().await?;
        let answer = self.read_before_cutoff(work).await?;
        self.grant_delivery().await?;
        Ok(answer)
    }

    /// Runs all source work and consumes this capture before returning its egress state.
    pub async fn materialize<T>(self: Arc<Self>, work: impl std::future::Future<Output = Result<T>>) -> Result<(T, MaterializedDelivery)> {
        let work = Box::pin(work);
        let answer = {
            let _source = self.enter_reading().await?;
            self.read_before_cutoff(work).await?
        };
        let delivery = MaterializedDelivery {
            delivery: self.delivery.clone(),
            cancellation: self.cancellation.clone(),
            owner_cancellation: self.owner_cancellation.clone(),
            cutoff: self.catalog.read_lease(),
        };
        drop(self);
        Ok((answer, delivery))
    }

    async fn enter_reading(self: &Arc<Self>) -> Result<rtdb_unit_store::ReadContextGuard<'_>> {
        self.check_cancelled()?;
        let view = self.owner_cancellation.run_until_cancelled(
            self.cancellation.run_until_cancelled(self.catalog.held_view()),
        ).await.flatten().ok_or_else(cancelled)??;
        let lease = self.catalog.read_lease();
        let active_ctx = rtdb_unit_store::ReadContext::foreground()
            .with_held_view(view)
            .with_lease(lease)
            .with_retained_owner(self.clone());
        Ok(self.read_ctx.enter(active_ctx))
    }

    async fn read_before_cutoff<T>(&self, work: impl std::future::Future<Output = Result<T>>) -> Result<T> {
        let work = self.delivery.while_served(&self.cancellation, work);
        let work = self.owner_cancellation.run_until_cancelled(self.cancellation.run_until_cancelled(work));
        let completed = if let Some(lease) = self.catalog.read_lease() {
            lease.run_before_cutoff(self.effective_monotonic().as_ref(), work).await?
        } else {
            work.await
        }.flatten().ok_or_else(cancelled)?;
        self.check_cancelled()?;
        completed
    }

    /// This context with each admitted database opened over exactly the stored tables in `scans` (Pass J §3.1: bind,
    /// then open the bound plan's footprint); a database opened before the context was built keeps its partitions.
    pub(crate) async fn open_statement(mut self: Arc<Self>, scans: &[&TableBinding]) -> Result<Arc<Self>> {
        if self.text_bindings.is_some() {
            Arc::make_mut(&mut self).text_bindings = None;
        }
        let mut tables: BTreeMap<&str, Vec<TableRef>> = BTreeMap::new();
        for scan in scans {
            let name = &scan.name;
            if !scan.source().is_stored()
                || self.catalog.databases.get(&name.database).is_none_or(|database| database.is_opened()) {
                continue;
            }
            tables.entry(name.database.as_str()).or_default().push(name.table.clone());
        }
        if tables.is_empty() { return Ok(self); }
        let mut opened = Vec::with_capacity(tables.len());
        for (database, tables) in tables {
            self.check_cancelled()?;
            let Some(snapshot) = self.catalog.database(database)?.opened(&tables).await? else { continue };
            opened.push((database.to_owned(), snapshot));
        }
        let catalog = &mut Arc::make_mut(&mut self).catalog;
        for (database, snapshot) in opened {
            if let Some(held) = catalog.database_mut(&database) { *held = snapshot; }
        }
        catalog.read_view = Arc::default();
        Ok(self)
    }

    /// Dynamic read-context source bound to this query's active [`Self::reading`] scope (Pass G §3.2).
    pub fn read_context_source(&self) -> rtdb_unit_store::ReadContextSource {
        rtdb_unit_store::ReadContextSource::dynamic(self.read_ctx.clone())
    }

    /// What judges the grants of this statement.
    pub fn delivery_guard(&self) -> &DeliveryGuard { &self.delivery.guard }

    /// The file that `error` of this statement names as lost, where a table that the statement opened reads it.
    pub fn lost_file(&self, error: &rtdb_value::error::Anomaly) -> Option<LostFile> {
        let file = error.context.get(rtdb_fold_persisted::errors::LOST_FILE)?.as_str()?;
        self.catalog.database_snapshots().flat_map(|(_, database)| database.partitions()).find_map(|partition| {
            let tries = partition.snapshot().trie_catalog();
            let table = tries.tables().find(|table| tries.iter_tries(table).any(|trie| trie.reads(file)))?;
            Some(LostFile { database: partition.cut().basis.database_id(), table: table.clone(), file: file.to_owned() })
        })
    }

    pub async fn delivery_grant(self: &Arc<Self>) -> Result<PlaintextDelivery> {
        let view = self.catalog.held_view().await?;
        let lease = self.catalog.read_lease();
        let active_ctx = rtdb_unit_store::ReadContext::foreground()
            .with_held_view(view.clone())
            .with_lease(lease.clone());
        let _read_guard = self.read_ctx.enter(active_ctx);
        let grant = self.grant_delivery().await?;
        Ok(grant.holding(view, lease))
    }

    async fn grant_delivery(&self) -> Result<PlaintextDelivery> {
        self.delivery.grant(&self.cancellation, &self.owner_cancellation, self.catalog.read_lease().as_deref()).await
    }

    /// An idle transport must release buffered results and their ordered catalog hold by this cutoff.
    pub fn retention_deadline(&self) -> Option<logkeeper_contract::effects::Tick> {
        self.catalog.read_lease().and_then(|lease| lease.provider_cutoff())
    }

    /// When an idle transport must judge the read it holds again ([`Self::judge_held`]).
    pub fn judged_until(&self) -> Option<logkeeper_contract::effects::Tick> {
        matches!(self.delivery.guard, DeliveryGuard::Judged(_)).then(|| self.delivery.held.next())
    }

    /// Whether the read may still be held; an error says that its rows must go now.
    pub async fn judge_held(&self) -> Result<()> {
        match &self.delivery.guard {
            DeliveryGuard::Judged(guard) => self.delivery.held.judge(async { guard.check(&self.cancellation).await.map(drop) }).await,
            DeliveryGuard::Unguarded(_) => Ok(()),
        }
    }

    pub async fn retain_wire_scope(&self, until: logkeeper_contract::effects::Tick) -> Result<()> {
        if self.catalog.read_lease().is_some_and(|lease| {
            lease.local_cutoff(self.effective_monotonic().as_ref()).map_or(true, |cutoff| cutoff < until)
        }) {
            return Err(Anomaly::from_code(crate::errors::UNRETAINED, "The catalog lease cannot cover the exact read scope"));
        }
        self.catalog.held_view().await?;
        self.check_cancelled()
    }

    pub fn for_wire_scope_page(&self, cancellation: &CancellationToken) -> Arc<Self> {
        Arc::new(Self {
            cancellation: cancellation.child_token(),
            owner_cancellation: self.cancellation.child_token(),
            ..self.clone()
        })
    }

    pub fn entropy(&self) -> Option<&dyn logkeeper_contract::effects::Entropy> { self.host.entropy.as_deref() }
    pub fn monotonic(&self) -> Option<&dyn logkeeper_contract::effects::Monotonic> { self.host.monotonic.as_deref() }

    pub fn check_cancelled(&self) -> Result<()> {
        check_cancellation(&self.cancellation, &self.owner_cancellation)
    }
    /// Checks for cancellation at the first of every 1024 indices: reading a token takes its lock, which per row adds up.
    pub fn check_cancelled_at(&self, index: usize) -> Result<()> {
        if index % 1024 == 0 { self.check_cancelled() } else { Ok(()) }
    }
    pub(crate) async fn spill_reader(&self, file: &Arc<SpillFile>) -> Result<SpillReader> {
        file.reader(Arc::clone(&self.memory), [self.cancellation.clone(), self.owner_cancellation.clone()]).await
    }

    pub(crate) fn spill_access(&self) -> rtdb_query_operators::spill::SpillAccess {
        rtdb_query_operators::spill::SpillAccess::new(Arc::clone(&self.spill), [self.cancellation.clone(), self.owner_cancellation.clone()])
    }

    pub fn spill_bytes(&self) -> u64 { self.spill.retained_bytes() }
    pub fn spill_peak_bytes(&self) -> u64 { self.spill.peak_bytes() }
    pub fn snapshot_token(&self) -> Option<&str> { self.snapshot_token.as_deref() }
    pub(crate) fn execution_child(&self) -> Arc<Self> {
        self.execution_child_with_memory(self.memory.scope())
    }
    pub(crate) fn execution_child_with_memory(&self, memory: Arc<MemoryBudget>) -> Arc<Self> {
        Arc::new(Self { memory, cancellation: self.cancellation.child_token(), ..self.clone() })
    }

    pub(crate) fn operator_scope(self: &Arc<Self>) -> Arc<Self> {
        debug_assert!(self.operator_root.is_none());
        Arc::new(Self { memory: self.memory.scope(), operator_root: Some(Arc::clone(self)), ..(**self).clone() })
    }
}

impl rtdb_columnar::BatchWork for QueryContext {
    fn memory(&self) -> &Arc<MemoryBudget> { &self.memory }
    fn check_cancelled(&self) -> Result<()> { self.check_cancelled() }
}

impl rtdb_query_operators::keys::KeyWork for QueryContext {
    fn timezone(&self) -> &str { &self.timezone }
}

fn check_cancellation(cancellation: &CancellationToken, owner: &CancellationToken) -> Result<()> {
    if cancellation.is_cancelled() || owner.is_cancelled() { return Err(cancelled()); }
    Ok(())
}

pub(crate) fn cancelled() -> Anomaly { Anomaly::from_code(rtdb_query_operators::errors::QUERY_CANCELLED, "Query execution was cancelled") }

#[cfg(test)]
#[test]
fn outer_bindings_past_addressable_memory_are_a_program_limit() {
    let error = outer_bindings_size();
    assert_eq!(error.code.name, "rtdb.query/expression-size");
    assert!(error.is(&rtdb_value::error::Kind::Incorrect(rtdb_value::error::IncorrectKind::LimitExceeded(rtdb_value::error::LimitKind::Program))));
}

#[cfg(test)]
#[tokio::test]
async fn held_view_retains_the_catalog_permit_after_snapshot_release() -> Result<()> {
    use rtdb_fold_persisted::live::TransactionBuffer;
    use rtdb_catalog::TrieCatalog;
    use rtdb_fold_persisted::live::LiveIndex;
    use rtdb_catalog::TableCatalog;
    use rtdb_value::{time::Interval, ordered::StructFields, position::{TransactionKey, TxId}, value::Value};

    let memory = MemoryBudget::new(4 << 20);
    let base = Snapshot::new(
        Arc::new(TrieCatalog::default()),
        Arc::new(TableCatalog::default()),
        Arc::new(LiveIndex::new(None, Default::default())), rtdb_keys::memory::lineage_keys(),
    );
    let mut buffer = TransactionBuffer::new(
        base,
        TransactionKey { tx_id: TxId(1), system_time: Timestamp(1) },
        Arc::clone(&memory),
    )?;
    buffer.put(
        TableRef::new("public", "items"),
        StructFields::from([("_id".into(), Value::I64(1)), ("label".into(), Value::Utf8("held".into()))]),
        Interval::ALL,
    )?;
    let live = Arc::new(LiveIndex::new(None, Default::default()).apply(&buffer.stage()?)?);
    let catalog_permit = Arc::new(());
    let time = Arc::new(std::sync::atomic::AtomicI64::new(0));
    let lease = Arc::new(rtdb_unit_store::ReadLease::new(10, {
        let time = Arc::clone(&time);
        Arc::new(move || time.load(std::sync::atomic::Ordering::Relaxed))
    }));
    let snapshot = Snapshot::new(Arc::new(TrieCatalog::default()), Arc::new(TableCatalog::default()), live, rtdb_keys::memory::lineage_keys())
        .with_catalog_read(Arc::clone(&catalog_permit) as Arc<dyn std::any::Any + Send + Sync>);
    assert!(memory.used_bytes() > 0);

    let storage = Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic()));
    let mut catalog = CatalogSnapshot::new("xtdb", BTreeMap::from([("xtdb".into(), DatabaseSnapshot::from_read(
        rtdb_fold_persisted::read::over_bare_snapshot(snapshot),
        Arc::clone(&storage),
        crate::open_source,
    ))]))?;
    catalog.read_lease = Some(Arc::clone(&lease));
    assert!(Arc::ptr_eq(&lease, &catalog.read_lease().unwrap()));

    let held = catalog.held_view().await?;
    time.store(10, std::sync::atomic::Ordering::Relaxed);
    assert!(catalog.check_view_lease().is_err());
    drop(catalog);

    assert_eq!(memory.used_bytes(), 0);
    assert_eq!(Arc::strong_count(&catalog_permit), 2);
    assert_eq!(Arc::strong_count(&storage), 2);

    drop(held);
    assert_eq!(Arc::strong_count(&catalog_permit), 1);
    assert_eq!(Arc::strong_count(&storage), 1);
    Ok(())
}

#[cfg(test)]
#[tokio::test]
async fn materialized_grants_keep_the_cutoff_while_lazy_grants_keep_the_catalog() -> Result<()> {
    use std::sync::atomic::{AtomicI64, Ordering};
    use rtdb_catalog::{TableCatalog, TrieCatalog};
    use rtdb_fold_persisted::live::LiveIndex;

    let permit = Arc::new(());
    let source = Arc::downgrade(&permit);
    let snapshot = Snapshot::new(
        Arc::new(TrieCatalog::default()), Arc::new(TableCatalog::default()),
        Arc::new(LiveIndex::new(None, Default::default())), rtdb_keys::memory::lineage_keys(),
    ).with_catalog_read(permit);
    let storage = Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic()));
    let mut catalog = CatalogSnapshot::new("rtdb", BTreeMap::from([("rtdb".into(), DatabaseSnapshot::from_read(
        rtdb_fold_persisted::read::over_bare_snapshot(snapshot), storage, crate::open_source,
    ))]))?;
    let time = Arc::new(AtomicI64::new(0));
    let clock = Arc::clone(&time);
    let cutoff = 10_000_000;
    catalog.read_lease = Some(Arc::new(rtdb_unit_store::ReadLease::new(cutoff, Arc::new(move || clock.load(Ordering::Relaxed)))));
    let context = QueryContext::new(catalog, MemoryBudget::new(4 << 20), Timestamp(1), "UTC", rtdb_value::labels::ReaderScope::Unrestricted, QueryOptions::default(), &CancellationToken::new())?;

    let interrupted = context.execution_child();
    let cancel = interrupted.cancellation.clone();
    let partial = interrupted.materialize(async move {
        cancel.cancel();
        Ok(vec![1, 2])
    }).await;
    assert!(matches!(partial, Err(error) if error.code == cancelled().code));
    let lazy = context.delivery_grant().await?;
    let (_, delivery) = context.materialize(async { Ok(()) }).await?;
    assert!(source.upgrade().is_some());
    drop(lazy);
    assert!(source.upgrade().is_none());

    let materialized = delivery.grant().await?;
    assert!(materialized.is_bounded());
    time.store(cutoff, Ordering::Relaxed);
    assert!(materialized.check().is_err());
    assert!(delivery.grant().await.is_err());
    Ok(())
}

#[cfg(test)]
mod accelerator_tests {
    use rtdb_format::table_keys::TrieKey;
    use rtdb_catalog::{CatalogTrie, TrieCatalog};
    use rtdb_fold_persisted::PartitionState;
    use rtdb_value::coord::Version;

    use super::*;

    fn docs() -> TableRef { TableRef::new("public", "docs") }

    fn view(capped: &[bool]) -> Arc<TrieCatalog> {
        use rtdb_catalog::proto::publication;
        use rtdb_value::object::PhysicalObjectName;

        let producer: PhysicalObjectName = "~objects/00000000000040008000000000000001/00".parse().unwrap();
        let object = |sequence| Some(publication::PhysicalObject {
            name: Some(PhysicalObjectName { sequence, ..producer }.history_name().into()),
            length: Some(0),
            ..Default::default()
        });
        let tries = capped.iter().zip(1..).map(|(capped, through)| {
            let trie = CatalogTrie::published(&publication::File {
                data: object(through * 2), metadata: object(through * 2 + 1),
                trie_key: Some(TrieKey::l0(Version(through)).unwrap().to_string()), ..Default::default()
            }).unwrap();
            trie.with_fork_cap(capped.then_some(rtdb_catalog::ForkCap { at: through, position: 1, system_time: Timestamp(5), valid_time: None }))
        });
        Arc::new(TrieCatalog::default().with_live_tries(docs(), tries).unwrap())
    }

    #[tokio::test]
    async fn opening_a_held_catalog_moves_one_whole_read_and_keeps_its_basis() -> Result<()> {
        use rtdb_fold_persisted::read::{AdmittedCut, over_bare_snapshot};

        let state = PartitionState::empty(Default::default(), rtdb_keys::memory::lineage_keys())?;
        let read = over_bare_snapshot(state.value().snapshot());
        let cut = read.cut();
        let admitted = AdmittedCut::from_head(read.into_head(), cut, None)?;
        let basis = admitted.basis();
        let storage = Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic()));
        let catalog = DatabaseSnapshot::admitted(admitted, storage, crate::open_source)?;
        assert!(!catalog.is_opened());
        let opened = catalog.opened(&[docs()]).await?.unwrap();
        assert!(opened.is_opened());
        assert!(opened.opened(&[docs()]).await?.is_none());
        for snapshot in [&catalog, &opened] {
            assert_eq!(snapshot.basis(), Some(basis));
            assert_eq!(snapshot.partitions().len(), 1);
            assert_eq!(snapshot.partitions()[0].cut(), cut);
            assert_eq!(snapshot.partitions()[0].share(), &PartitionShare::Whole);
        }
        let narrowed = opened.narrowed_to(&opened.partitions()[0]).unwrap();
        assert_eq!(narrowed.basis(), Some(basis));
        assert!(narrowed.is_opened());
        Ok(())
    }

    #[test]
    fn scan_admission_refuses_even_an_excluded_late_share() -> Result<()> {
        use crate::scan_admission::ScanAdmission;
        use rtdb_fold_persisted::read::{Partition, over_bare_snapshot};
        use rtdb_plan::{QualifiedTable, Scan, ScanAccess, TemporalFilter};

        let state = PartitionState::empty(Default::default(), rtdb_keys::memory::lineage_keys())?;
        let read = over_bare_snapshot(state.value().snapshot());
        let storage = Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic()));
        let scan = Scan {
            table: TableBinding::new(QualifiedTable { database: "db".into(), table: docs() }, Some(1), BTreeMap::new().into()),
            columns: vec![], access: ScanAccess::default(), system_time: TemporalFilter::All,
            valid_time: TemporalFilter::All, clamp_valid_time: false, predicates: vec![], nullness: Default::default(), includes_expired: false,
        };
        let admit = |parts| {
            let database = DatabaseSnapshot::from_partitions(parts, Arc::clone(&storage), crate::open_source);
            let catalog = CatalogSnapshot::new("db", BTreeMap::from([("db".into(), database)]))?;
            ScanAdmission::require_table(&catalog, &scan)
        };
        let whole = Partition::whole(read.clone());
        let excluded = Partition::new(read, PartitionShare::Shard { placed: None, home: false });
        admit(vec![whole.clone()])?;
        assert_eq!(admit(vec![]).unwrap_err().code, crate::errors::NO_PARTITION);
        let invalid = state.value().snapshot().with_transaction_segments(
            rtdb_value::position::TransactionKey { tx_id: rtdb_value::position::TxId(1), system_time: Timestamp::MAX },
            &BTreeMap::new(),
        )?;
        assert_eq!(admit(vec![Partition::whole(over_bare_snapshot(invalid))]).unwrap_err().code,
            rtdb_fold_core::errors::INVALID_TEMPORAL_BASIS);
        for parts in [vec![whole.clone(), excluded.clone()], vec![excluded, whole]] {
            assert_eq!(admit(parts).unwrap_err().code, rtdb_fold_persisted::errors::PIN_MISSING);
        }
        Ok(())
    }

    #[tokio::test]
    async fn repeated_caps_survive_residency_narrowing_and_private_writes() -> Result<()> {
        use rtdb_fold_persisted::{live::TransactionBuffer, read::{AdmittedCut, DatabaseCapture, over_bare_snapshot, with_own_writes}};
        use rtdb_value::{ordered::StructFields, position::{TransactionKey, TxId}, time::Interval, value::Value};

        let state = PartitionState::empty(Default::default(), rtdb_keys::memory::lineage_keys())?;
        let storage = Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic()));
        let memory = MemoryBudget::new(1 << 22);
        let stage = |snapshot, id| -> Result<_> {
            let key = TransactionKey { tx_id: TxId(id), system_time: Timestamp(id * 100) };
            let mut tx = TransactionBuffer::new(snapshot, key, Arc::clone(&memory))?;
            tx.put(docs(), StructFields::from([("_id".into(), Value::I64(id))]), Interval::ALL)?;
            Ok(tx)
        };
        let first = stage(state.value().snapshot(), 1)?.stage()?;
        let head = over_bare_snapshot(state.value().snapshot().with_applied(&first)?).into_head();
        let at = rtdb_value::coord::TimedCut {
            basis: rtdb_value::coord::Cut::new([0; 16], 1), system_time: Timestamp(100),
        };
        let meta = head.meta.advance(at)?;
        let base = rtdb_fold_persisted::read::read(&head.with_meta(Arc::new(meta)), None, at)?;
        let private = with_own_writes(&base, &stage(base.snapshot().clone(), 2)?)?;
        let capture = DatabaseCapture::from_read(private, Arc::clone(&storage))?;
        let mut overlay = DatabaseSnapshot::from_capture(capture, crate::open_source);
        assert_eq!(overlay.system_limit(None), Some(Timestamp(200)));
        let cut = base.cut();
        let admitted = AdmittedCut::from_head(base.into_head(), cut, None)?;
        let mut catalog = DatabaseSnapshot::admitted(admitted, storage, crate::open_source)?;
        for db in [&mut catalog, &mut overlay] {
            for cap in [Some(Timestamp(80)), None, Some(Timestamp(90))] { db.cap_partitions(cap)?; }
        }
        let opened = catalog.opened(&[docs()]).await?.unwrap();
        for db in [&opened, &overlay] {
            let narrowed = db.narrowed_to(&db.partitions()[0]).unwrap();
            let part = &narrowed.partitions()[0];
            assert_eq!(part.cut(), cut);
            assert_eq!(part.snapshot().system_time_cap(), Some(Timestamp(80)));
            assert_eq!(narrowed.basis(), db.basis());
            assert_eq!(narrowed.system_limit(part.snapshot().system_time_cap()), Some(Timestamp(80)));
            part.read().require_floor(at.basis)?;
            assert!(part.read().require_floor(rtdb_value::coord::Cut::new([0; 16], 2)).is_err());
        }
        Ok(())
    }

    /// Home's state read as two shares beside shard 1's (SHARD-v1 §4): a listing reads each shard's state once.
    #[test]
    fn a_read_across_shards_lists_each_shard_s_state_once_and_one_shard_lists_every_partition() {
        let empty = PartitionState::empty(rtdb_format::trie::TrieConfig::default(), rtdb_keys::memory::lineage_keys()).unwrap().value().snapshot();
        let (home, shard) = (empty.clone().with_trie_catalog(view(&[false])), empty.with_trie_catalog(view(&[false, false])));
        let read = |snapshot: &Snapshot| rtdb_fold_persisted::read::over_bare_snapshot(snapshot.clone());
        use rtdb_fold_persisted::read::Partition;
        use rtdb_value::id::Iid;
        let share = |placed: bool, home: bool| PartitionShare::Shard { placed: placed.then(|| (Iid([0; 16]), Iid([0xff; 16]))), home };
        let storage = Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic()));
        let home_read = read(&home);
        let sharded = DatabaseSnapshot::from_partitions(
            vec![
                Partition::new(home_read.clone(), share(true, false)),
                Partition::new(home_read, share(false, true)),
                Partition::new(read(&shard), share(true, false)),
            ],
            Arc::clone(&storage),
            crate::open_source,
        );
        assert_eq!(sharded.partitions().len(), 3);
        assert_eq!(sharded.partitions()[0].read().cut(), read(&home).cut());
        assert_eq!(sharded.partitions()[0].share(), &share(true, false));
        assert_eq!(sharded.partitions()[1].share(), &share(false, true));
        let narrowed = sharded.narrowed_to(&sharded.partitions()[1]).unwrap();
        assert_eq!(narrowed.partitions()[0].read().cut(), sharded.partitions()[1].read().cut());
        assert_eq!(narrowed.partitions()[0].share(), &share(false, true));
        let placed = sharded.narrowed_to(&sharded.partitions()[0]).unwrap();
        assert_eq!(placed.partitions()[0].share(), &share(true, false));
        assert!(sharded.narrowed_to(&narrowed.partitions()[0]).is_none());
        let listed = sharded.listed_partitions();
        assert_eq!(listed.len(), 2, "home's two shares are one state");
        assert!(Arc::ptr_eq(listed[0].trie_catalog_ref(), home.trie_catalog_ref()));
        assert!(Arc::ptr_eq(listed[1].trie_catalog_ref(), shard.trie_catalog_ref()));
        let whole = DatabaseSnapshot::new(vec![read(&home), read(&home)], storage, crate::open_source);
        assert_eq!(whole.listed_partitions().len(), 2, "a database of one shard lists every partition, as before");
    }
}

#[cfg(test)]
#[tokio::test]
async fn spill_replay_honours_execution_and_owner_cancellation_and_releases_its_quota() -> Result<()> {
    use rtdb_unit_store::cache::BufferPool;
    use std::collections::BTreeMap;

    assert_eq!(crate::QueryOptions::default().spill_limit_bytes, crate::QueryOptions::UNLIMITED_SPILL);
    for cancel_owner in [false, true] {
        let catalog = CatalogSnapshot::new("xtdb", BTreeMap::from([("xtdb".into(), DatabaseSnapshot::without_partitions(Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic())), crate::open_source))]))?;
        let parent = CancellationToken::new();
        let owner = CancellationToken::new();
        let memory = MemoryBudget::new(1 << 20);
        let context = QueryContext::hosted(catalog, QueryHost::detached(), crate::Observation::unobserved(), crate::ReadSettings::at(rtdb_value::timestamp::Timestamp(0), "UTC", crate::Asker::nobody(), rtdb_value::labels::ReaderScope::Unrestricted, DeliveryGuard::Unguarded(Unguarded::Internal)), Arc::clone(&memory), QueryOptions::default(), &parent, &owner)?;
        let execution = context.execution_child();
        let mut writer = context.spill.create(&context.memory).await?;
        writer.write_frame(b"first".to_vec()).await?;
        writer.write_frame(vec![0]).await?;
        let file = writer.finish().await?;
        let stored_bytes = context.spill_bytes();
        assert!(stored_bytes > 22);
        let mut reader = execution.spill_reader(&file).await?;
        let manifest_bytes = memory.used_bytes();
        let (bytes, charge) = reader.read_frame(1).await?.unwrap();
        assert_eq!(bytes.as_slice(), b"first");

        if cancel_owner { owner.cancel(); } else { execution.cancellation.cancel(); }
        assert!(!context.cancellation.is_cancelled());
        assert_eq!(reader.read_frame(1).await.err().unwrap(), cancelled());
        assert_eq!(reader.read_columns(0).await.err().unwrap(), cancelled());
        assert!(manifest_bytes > 0);
        assert_eq!(memory.used_bytes(), manifest_bytes + charge.bytes());
        assert_eq!(context.spill_bytes(), stored_bytes);

        drop((reader, file));
        crate::test_support::assert_spill_released(|| context.spill_bytes()).await;
        drop((bytes, charge));
        assert_eq!(memory.used_bytes(), 0);
    }
    Ok(())
}

impl ExpressionContext for QueryContext {
    fn functions(&self) -> &rtdb_lang::FunctionCatalog { self.side_indexes().functions() }
    fn text_scores(&self) -> Option<&dyn rtdb_lang::context::TextScores> {
        self.text_bindings.as_deref().map(|bindings| bindings as &dyn rtdb_lang::context::TextScores)
    }
    fn session_env(&self) -> &rtdb_lang::SessionEnv { &self.session_env }
    fn statement_instant(&self) -> rtdb_lang::StatementInstant { self.statement_instant }
    fn current_time(&self) -> rtdb_value::instant_text::Instant { self.current_time }
    fn timezone(&self) -> &str { &self.timezone }
    fn entropy(&self) -> Option<&dyn logkeeper_contract::effects::Entropy> { self.host.entropy.as_deref() }
    fn monotonic(&self) -> Option<&dyn logkeeper_contract::effects::Monotonic> { self.host.monotonic.as_deref() }
    fn catalog(&self) -> Option<&dyn rtdb_lang::PgCatalogLookup> { Some(&self.catalog) }
    fn snapshot_token(&self) -> Option<&str> { self.snapshot_token() }
    fn cancellation(&self) -> &CancellationToken { &self.cancellation }
    fn owner_cancellation(&self) -> &CancellationToken { &self.owner_cancellation }
    fn observes_operators(&self) -> bool { operator_evidence_enabled(self) }
}

#[async_trait::async_trait]
impl rtdb_query_operators::batch_join::JoinWork for QueryContext {
    fn join_build_rows(&self) -> i64 { self.options.join_build_rows }
    async fn create_spill(&self) -> Result<rtdb_query_operators::spill::SpillWriter> { self.spill.create(&self.memory).await }
    async fn spill_reader(&self, file: &Arc<SpillFile>) -> Result<SpillReader> { self.spill_reader(file).await }
}

#[async_trait::async_trait]
impl rtdb_query_operators::materialized::MaterializedWork for QueryContext {
    fn materialized_spill_rows(&self) -> usize { self.options.materialized_spill_rows }
    fn materialized_memory_bytes(&self) -> usize { self.options.materialized_memory_bytes }
    async fn create_spill(&self) -> Result<rtdb_query_operators::spill::SpillWriter> { self.spill.create(&self.memory).await }
    async fn spill_reader(&self, file: &Arc<SpillFile>) -> Result<SpillReader> { self.spill_reader(file).await }
}

/// An in-memory database of committed writes with no persistent store behind it.
pub struct MemoryDatabase(rtdb_fold_persisted::PartitionState);

#[allow(clippy::unwrap_used, reason = "Only tests open this database.")]
impl Default for MemoryDatabase {
    fn default() -> Self {
        Self(rtdb_fold_persisted::PartitionState::empty(Default::default(), rtdb_keys::memory::lineage_keys()).unwrap())
    }
}

#[allow(clippy::unwrap_used, reason = "Only tests write to this database, and a write it refuses must fail them.")]
impl MemoryDatabase {
    /// Commits a put of `document` into `table` over `valid`, as the transaction `key`.
    pub fn put(
        &self,
        key: rtdb_value::position::TransactionKey,
        table: TableRef,
        document: rtdb_value::ordered::StructFields<rtdb_value::value::Value>,
        valid: rtdb_value::time::Interval,
        memory: &Arc<MemoryBudget>,
    ) {
        let mut buffer = rtdb_fold_persisted::live::TransactionBuffer::new(
            self.0.value().snapshot(),
            key,
            Arc::clone(memory),
        ).unwrap();
        buffer.put(table, document, valid).unwrap();
        self.0.apply(&buffer.stage().unwrap()).unwrap();
    }

    /// The engine's database over the committed writes so far, over a fresh in-memory buffer pool.
    pub fn snapshot(&self, monotonic: Arc<dyn logkeeper_contract::effects::Monotonic>) -> DatabaseSnapshot {
        DatabaseSnapshot::new(
            vec![rtdb_fold_persisted::read::over_bare_snapshot(self.0.value().snapshot())],
            Arc::new(BufferPool::in_memory(1 << 20, monotonic)),
            crate::open_source,
        )
    }
}
