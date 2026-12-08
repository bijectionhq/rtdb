use std::{collections::BTreeMap, future::Future, sync::{Arc, Weak}, time::Duration};

use async_trait::async_trait;
use rtdb_cell::{LocalAttachment, LocalCatalog, PlacementToken};
use rtdb_format::basis::decode_tx_basis;
use rtdb_cell::database_handle::read_files::DatabaseFiles;
use rtdb_query::{CatalogSnapshot, DatabaseSnapshot, QueryContext, ReadSettings};
use rtdb_query_scan::ReaderScope;
use rtdb_sql::PreparedDml;
use rtdb_tx::{scheduled_operation::ScheduledOperation, values::TxOp};
use rtdb_tx::transaction_api::submission::SubmitOptions;
use rtdb_tx::transaction_result::{SubmittedTx, TransactionResult};
use {
    rtdb_value::{error::{Anomaly, AnomalyCategory, Result}, position::{TimeBasis, TxBasis, TxId}, timestamp::Timestamp},
    rtdb_budget::memory::MemoryBudget,
    rtdb_cell::database_handle::held_read::HeldRead,
    rtdb_cell::database_handle::read_selector::ReadSelector,
};
use tokio_util::sync::CancellationToken;

use rtdb_auth::{Principal, Right};
use crate::{LogQueryCapture, connection::{NativeSession, NativeSessionBackend, OpenWrite, PlacedSession, PlacedWrite, PlacedWriteHost, QueryBasis, SessionService}, QueryCapture, serving::ServingAttachment};

/// The placement, clocks, and query and transaction ports used by a placed connection.
#[async_trait]
pub trait PlacedSessionHost: Clone + Send + Sync + 'static {
    fn shared_plans(&self) -> Option<&Arc<crate::SharedPlans>> { None }

    type Attachment: PlacedWriteHost;

    fn catalog(&self) -> &Arc<LocalCatalog<Self::Attachment>>;
    fn ensure_open(&self) -> Result<()>;
    fn memory(&self) -> &Arc<MemoryBudget>;
    fn default_timezone(&self) -> &str;
    fn cancellation(&self) -> &CancellationToken;
    fn now(&self) -> Timestamp;
    fn query_instant(&self) -> rtdb_value::instant_text::Instant;
    fn execution_observer(&self) -> Option<Arc<dyn rtdb_observe::ExecutionObserver>>;
    fn tracer(&self) -> Option<Arc<dyn rtdb_observe::Tracer>>;
    fn entropy(&self) -> Option<Arc<dyn rtdb_effects::Entropy>> { None }
    fn monotonic(&self) -> Arc<dyn rtdb_effects::Monotonic>;
    async fn reopen_settled(&self, database: &str);

    async fn admit(&self, database: &str, right: Right, principal: &Principal, cancellation: &CancellationToken) -> Result<()> {
        self.admit_attached(database, right, principal, cancellation).await.map(|_| ())
    }

    /// Admits as `admit` does, returning the database attached under that name when admission looked it up.
    async fn admit_attached(&self, database: &str, right: Right, principal: &Principal, cancellation: &CancellationToken) -> Result<Option<Arc<Self::Attachment>>> {
        self.ensure_open()?;
        // Revalidation is usually ready at once; only a pending one waits under the node's and the caller's cancellation.
        let mut revalidation = std::pin::pin!(principal.revalidate(self.now()));
        match futures::poll!(revalidation.as_mut()) {
            std::task::Poll::Ready(outcome) => outcome?,
            std::task::Poll::Pending => self.cancellation().run_until_cancelled(cancellation.run_until_cancelled(revalidation)).await.flatten().ok_or_else(cancelled)??,
        }
        if cancellation.is_cancelled() { return Err(cancelled()); }
        self.ensure_open()?;
        let mut local = self.catalog().database(database).ok();
        // A placed node may stop holding a session's database at any moment; the command is refused before anything runs, so the gateway may resend it to the new writer.
        if local.is_none() {
            if self.catalog().reopen_settled(database, self.monotonic().now().saturating_add(crate::connection::REOPEN_WAIT).into_tokio()).await {
                local = self.catalog().database(database).ok();
            }
            if local.is_none() { return Err(lost_placement(database)); }
        }
        principal.authorize_right(database, right)?;
        if let Some(local) = &local { local.serving().authorize_provisioned(principal.user_id())?; }
        Ok(local)
    }

    async fn await_durable_source(
        &self, database: &str, principal: &Principal, placement: Option<&Weak<Self::Attachment>>, cancellation: &CancellationToken,
    ) -> Result<()> {
        self.admit(database, Right::Read, principal, cancellation).await?;
        self.attached_database(database, placement)?;
        Ok(())
    }

    fn admitted_database(&self, admitted: Option<Arc<Self::Attachment>>, database: &str, placement: Option<&Weak<Self::Attachment>>) -> Result<Arc<Self::Attachment>> {
        let Some(current) = admitted else { return self.attached_database(database, placement) };
        if placement.is_some_and(|expected| !std::ptr::eq(expected.as_ptr(), Arc::as_ptr(&current))) {
            return Err(lost_placement(database));
        }
        Ok(current)
    }

    fn attached_database(&self, database: &str, placement: Option<&Weak<Self::Attachment>>) -> Result<Arc<Self::Attachment>> {
        let current = self.catalog().database(database).map_err(|_| lost_placement(database))?;
        if placement.is_some_and(|expected| !std::ptr::eq(expected.as_ptr(), Arc::as_ptr(&current))) {
            return Err(lost_placement(database));
        }
        Ok(current)
    }

    fn attachment_storage(attachment: &Self::Attachment) -> &DatabaseFiles;

    /// A query context over `snapshot` reading under `settings`, with the host's configured runtime and query options,
    /// observed through the host's configured observation; a session's statement also carries its `application_name`.
    #[allow(clippy::too_many_arguments)]
    fn build_query_context(
        &self, database: &str, held: &Arc<Self::Attachment>, snapshot: DatabaseSnapshot, settings: ReadSettings,
        include_virtual_providers: bool, application_name: Option<&str>, cancellation: &CancellationToken,
    ) -> Result<Arc<QueryContext>>;

    /// Re-admit access to the databases of an already held catalog.
    async fn admit_retained_catalog(
        &self, catalog: &CatalogSnapshot, principal: &Principal, cancellation: &CancellationToken,
    ) -> Result<()> {
        for name in catalog.database_names() {
            self.admit(name, Right::Read, principal, cancellation).await?;
            let current = self.catalog().database(name)?;
            if !catalog.belongs_to_storage(name, Self::attachment_storage(&current).engine_files())? {
                return Err(lost_placement(name));
            }
        }
        if let Some(lease) = catalog.read_lease() {
            lease.check()?;
        }
        Ok(())
    }

    async fn query_context(&self, database: &str, basis: &QueryBasis<QueryCapture<Self::Attachment>>, principal: &Principal, cancellation: &CancellationToken) -> Result<Arc<QueryContext>> {
        self.query_context_in_placement(database, basis, principal, None, false, true, None, cancellation).await
    }

    /// Captures one database with the node's clock and time zone, from its writer's confirmed head when `linearizable`.
    /// An attachment change during the read invalidates the capture.
    async fn wire_query_context(
        &self, database: &str, principal: &Principal, linearizable: bool,
        cancellation: &CancellationToken,
    ) -> Result<Arc<QueryContext>> {
        let current_time = self.query_instant();
        let local = self.catalog().database(database)?;
        let placement = Arc::downgrade(&local);
        let capture = if linearizable {
            self.admit(database, Right::Read, principal, cancellation).await?;
            Some(QueryCapture::Log(Arc::new(open_log_sql(&local, ReadSelector::linearizable(), current_time.as_micros()?, cancellation).await?)))
        } else { None };
        let basis = QueryBasis {
            snapshot: TimeBasis::default(), capture, resume_token: None,
            has_await_floor: false, snapshot_time: None, current_time,
            timezone: self.default_timezone().to_owned(),
        };
        self.query_context_in_placement(database, &basis, principal, Some(&placement), false, false, None, cancellation).await
    }

    /// Builds a wire query context directly over the cell's admitted `read`, whose statements each open the tables they
    /// scan, at its cut, with `current_time`, for a reader in `reader_scope`.
    async fn wire_query_context_at_read(
        &self, database: &str, principal: &Principal, read: HeldRead,
        current_time: rtdb_value::instant_text::Instant, reader_scope: ReaderScope, cancellation: &CancellationToken,
    ) -> Result<Arc<QueryContext>> {
        let admitted = self.admit_attached(database, Right::Read, principal, cancellation).await?;
        let held = self.admitted_database(admitted, database, None)?;
        let cut = read.cut().system_time;
        let snapshot = crate::admitted_snapshot(read, Self::attachment_storage(&held))?;
        let settings = ReadSettings {
            system_time_cap: Some(cut), reader_scope, ..ReadSettings::at(current_time, self.default_timezone())
        };
        self.build_query_context(database, &held, snapshot, settings, false, None, cancellation)
    }

    /// After admission, waits up to `timeout` for the database's writer-confirmed head to reach or exceed `time`.
    /// The caller captures its read context separately.
    async fn wire_await_time(&self, database: &str, principal: &Principal, time: Timestamp, timeout: Duration, cancellation: &CancellationToken) -> Result<()> {
        self.admit(database, Right::Read, principal, cancellation).await?;
        let database = self.catalog().database(database)?;
        let now = self.now();
        let monotonic = self.monotonic();
        let deadline = monotonic.now().saturating_add(timeout).into_tokio();
        let driver = database.serving();
        let feed = driver.feed();
        crate::await_applied_time(
            feed.watch_applied(), || async { Ok(driver.query().admit(ReadSelector::latest(), now, cancellation).await?.cut().system_time) },
            time, deadline, monotonic.as_ref(), cancellation, cancelled,
        ).await
    }

    /// Reads `database` at `basis` through the Multi head its driver serves: the capture `basis` carries, or one this read
    /// opens at the selector derived from `basis` and `linearizable`.
    #[allow(clippy::too_many_arguments)]
    async fn query_context_in_placement(&self, database: &str, basis: &QueryBasis<QueryCapture<Self::Attachment>>, principal: &Principal, placement: Option<&Weak<Self::Attachment>>, linearizable: bool, include_virtual_providers: bool, application_name: Option<&str>, cancellation: &CancellationToken) -> Result<Arc<QueryContext>> {
        let admitted = self.admit_attached(database, Right::Read, principal, cancellation).await?;
        let held = self.admitted_database(admitted, database, placement)?;
        let build = |snapshot: DatabaseSnapshot, guard| {
            basis.require_applied(database, snapshot.partitions().first().and_then(|partition| partition.tx_basis()))?;
            self.build_query_context(database, &held, snapshot, basis.read_settings(Some(guard)), include_virtual_providers, application_name, cancellation)
        };
        let delivery = |attachment, inflight| {
            Arc::new(crate::serving::HeldQueryDelivery::new(
                self.monotonic(), Arc::clone(self.catalog()), database.to_owned(), attachment,
                Arc::clone(held.placement_token()), Some(inflight),
            )) as Arc<dyn rtdb_query::QueryDeliveryGuard>
        };
        crate::open_captured_context(
            &held, Self::attachment_storage(&held), basis.capture.as_ref(),
            || async {
                let time = basis.snapshot_time.unwrap_or(basis.current_time.as_micros()?);
                let at = if linearizable { ReadSelector::linearizable() } else { ReadSelector::as_of(time) };
                open_log_sql(&held, at, time, cancellation).await
            },
            build, delivery, || lost_placement(database),
        ).await
    }

    /// Has `database`'s writer decide `operations`, resolved at one linearizable read of it, or as `open` resolved them
    /// ([`crate::connection::submit_placed_write`]).
    #[allow(clippy::too_many_arguments)]
    async fn submit(&self, database: &str, operations: Vec<ScheduledOperation<PreparedDml>>, mut options: SubmitOptions, open: Option<OpenWrite<PlacedWrite<Self::Attachment>>>, principal: &Principal, placement: Option<&Weak<Self::Attachment>>, cancellation: &CancellationToken) -> Result<SubmittedTx> {
        self.admit(database, Right::Write, principal, cancellation).await?;
        let database = self.writable_database(database, placement)?;
        options.user = principal.user_id().map(str::to_owned);
        options.default_tz = rtdb_lang::normalize_timezone(&options.default_tz)?;
        let result = crate::connection::submit_placed_write(&database, operations, options, open, || self.now(), cancellation).await?;
        Ok(SubmittedTx { tx_id: result.tx_key().tx_id, placed_receipt: None, settled: Some(result) })
    }

    /// Opens a read-write transaction on `database` at a tracked read of it ([`OpenWrite`]).
    async fn open_write(&self, database: &str, mut options: SubmitOptions, principal: &Principal, placement: Option<&Weak<Self::Attachment>>, cancellation: &CancellationToken) -> Result<OpenWrite<PlacedWrite<Self::Attachment>>> {
        self.admit(database, Right::Read, principal, cancellation).await?;
        self.admit(database, Right::Write, principal, cancellation).await?;
        let database = self.writable_database(database, placement)?;
        options.user = principal.user_id().map(str::to_owned);
        options.default_tz = rtdb_lang::normalize_timezone(&options.default_tz)?;
        crate::connection::open_placed_write(&database, options, self.now(), cancellation).await
    }

    fn writable_database(&self, database: &str, placement: Option<&Weak<Self::Attachment>>) -> Result<Arc<Self::Attachment>> {
        let database = self.attached_database(database, placement)?;
        database.require_writable()?;
        Ok(database)
    }
}

pub struct NativeSessionService<H: PlacedSessionHost> {
    node: H,
    identity: Arc<Principal>,
    database: String,
    placement: PlacedSession<H::Attachment, PlacementToken>,
    memory: Arc<MemoryBudget>,
}

impl<H: PlacedSessionHost> NativeSessionService<H> {
    pub fn open(node: H, database: String, identity: Arc<Principal>) -> Result<NativeSession<Self>> {
        node.ensure_open()?;
        identity.authorize_right(&database, Right::Read)?;
        let local = node.catalog().database(&database)?;
        local.serving().authorize_provisioned(identity.user_id())?;
        let placement = PlacedSession::new(&local, local.placement_token());
        let memory = Arc::clone(node.memory());
        let service = Arc::new(Self { node, identity, database: database.clone(), placement, memory });
        NativeSession::new(Arc::clone(&service), database, service.node.default_timezone(), service.node.cancellation())
    }

    fn placement(&self) -> Weak<H::Attachment> {
        self.placement.attachment(self.node.catalog().database(&self.database).ok(), |current, token| current.placement_token().continues(token))
    }

    fn database(&self) -> Result<Arc<H::Attachment>> {
        self.node.attached_database(&self.database, Some(&self.placement()))
    }

    async fn query_context_at_cut(&self, database: &str, basis: &QueryBasis<QueryCapture<H::Attachment>>, linearizable: bool,
        application_name: &str, cancellation: &CancellationToken,
    ) -> Result<Arc<QueryContext>> {
        self.while_placed(database, || self.query_context_on_attachment(database, basis, linearizable, application_name, cancellation)).await
    }

    async fn while_placed<T, F: Future<Output = Result<T>>>(&self, database: &str, read: impl FnMut() -> F) -> Result<T> {
        self.placement.while_placed(
            self.node.monotonic().now().into_tokio(), read,
            |deadline| self.node.catalog().reopen_settled(database, deadline),
            |token| self.node.catalog().database(database).is_ok_and(|current| current.placement_token().continues(token)),
        ).await
    }

    async fn query_context_on_attachment(&self, database: &str, basis: &QueryBasis<QueryCapture<H::Attachment>>, linearizable: bool,
        application_name: &str, cancellation: &CancellationToken,
    ) -> Result<Arc<QueryContext>> {
        self.node.query_context_in_placement(database, basis, self.identity.as_ref(), Some(&self.placement()), linearizable, true, Some(application_name), cancellation).await
    }

    async fn fresh_snapshot_basis_once(&self, default_sql_clock: Option<rtdb_value::instant_text::Instant>, cancellation: &CancellationToken)
        -> Result<(TimeBasis, Option<QueryCapture<H::Attachment>>)>
    {
        self.node.ensure_open()?;
        let database = self.database()?;
        let Some(clock) = default_sql_clock else { return Ok((self.snapshot_basis()?, None)) };
        let admitted = self.node.admit_attached(&self.database, Right::Read, self.identity.as_ref(), cancellation).await?;
        let attachment = self.node.admitted_database(admitted, &self.database, Some(&Arc::downgrade(&database)))?;
        let capture = open_log_sql(&attachment, ReadSelector::linearizable(), clock.as_micros()?, cancellation).await?;
        self.node.attached_database(&self.database, Some(&capture.attachment))?;
        Ok((TimeBasis::default(), Some(QueryCapture::Log(Arc::new(capture)))))
    }
}

#[async_trait]
impl<H: PlacedSessionHost> NativeSessionBackend for NativeSessionService<H> {
    type Capture = QueryCapture<H::Attachment>;
    type Write = OpenWrite<PlacedWrite<H::Attachment>>;
    type Attachment = H::Attachment;

    async fn reopen_settled(&self, database: &str) { self.node.reopen_settled(database).await; }

    fn shared_plans(&self) -> Option<&Arc<crate::SharedPlans>> { self.node.shared_plans() }

    async fn query_context(&self, database: &str, basis: &QueryBasis<QueryCapture<H::Attachment>>, application_name: &str, cancellation: &CancellationToken) -> Result<Arc<QueryContext>> {
        self.query_context_at_cut(database, basis, false, application_name, cancellation).await
    }

    async fn inspection_context(&self, database: &str, basis: &QueryBasis<QueryCapture<H::Attachment>>, application_name: &str, cancellation: &CancellationToken) -> Result<Arc<QueryContext>> {
        let linearizable = basis.capture.is_none() && basis.resume_token.is_none();
        self.query_context_at_cut(database, basis, linearizable, application_name, cancellation).await
    }

    async fn await_durable_source(&self, database: &str, cancellation: &CancellationToken) -> Result<()> {
        self.node.await_durable_source(database, self.identity.as_ref(), Some(&self.placement()), cancellation).await
    }

    fn visible_databases(&self) -> Result<BTreeMap<String, Arc<H::Attachment>>> {
        Ok(BTreeMap::from([(self.database.clone(), self.database()?)]))
    }

}

#[async_trait]
impl<H: PlacedSessionHost> SessionService<QueryCapture<H::Attachment>, OpenWrite<PlacedWrite<H::Attachment>>> for NativeSessionService<H> {
    fn memory(&self) -> &Arc<MemoryBudget> { &self.memory }
    fn execution_observer(&self) -> Option<Arc<dyn rtdb_observe::ExecutionObserver>> { self.node.execution_observer() }
    fn entropy(&self) -> Option<Arc<dyn rtdb_effects::Entropy>> { self.node.entropy() }
    fn monotonic(&self) -> Option<Arc<dyn rtdb_effects::Monotonic>> { Some(self.node.monotonic()) }
    fn user(&self) -> Option<&str> { self.identity.user_id() }
    fn check_open(&self) -> Result<()> {
        self.node.ensure_open()?;
        // A reopen of the session's own placement leaves it open: its reads wait for the replacement.
        match self.database() {
            Err(_) if self.node.catalog().reopens(&self.database, self.placement.token()) => Ok(()),
            attached => attached.map(drop),
        }
    }
    async fn revalidate(&self) -> Result<()> { self.check_open()?; self.identity.revalidate(self.node.now()).await }
    fn now(&self) -> Timestamp { self.node.now() }
    fn query_instant(&self) -> rtdb_value::instant_text::Instant { self.node.query_instant() }
    /// An uncapped basis: a fresh read of a writer-decided database captures its writer's head.
    fn snapshot_basis(&self) -> Result<TimeBasis> {
        self.node.ensure_open()?;
        self.database()?;
        Ok(TimeBasis { databases: BTreeMap::from([(self.database.clone(), vec![None])]) })
    }
    async fn fresh_query_instant(&self) -> Result<rtdb_value::instant_text::Instant> {
        Ok(self.node.query_instant())
    }

    async fn fresh_snapshot_basis(&self, default_sql_clock: Option<rtdb_value::instant_text::Instant>, cancellation: &CancellationToken)
        -> Result<(TimeBasis, Option<QueryCapture<H::Attachment>>)>
    {
        self.while_placed(&self.database, || self.fresh_snapshot_basis_once(default_sql_clock, cancellation)).await
    }

    /// A fresh read of a writer-decided database confirms its writer's head, which holds every write it acknowledged.
    async fn await_basis(&self, _basis: Option<TxBasis>, _timeout: Duration, _cancellation: &CancellationToken) -> Result<()> {
        self.database().map(drop)
    }
    async fn await_client_token(&self, token: Option<&str>, timeout: Duration, cancellation: &CancellationToken) -> Result<Option<String>> {
        let Some(token) = token else { return Ok(None); };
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

    async fn submit_scheduled(&self, database: &str, operations: Vec<ScheduledOperation<PreparedDml>>, options: SubmitOptions, cancellation: &CancellationToken) -> Result<SubmittedTx> {
        self.node.submit(database, operations, options, None, self.identity.as_ref(), Some(&self.placement()), cancellation).await
    }
    async fn submit_scheduled_async(&self, database: &str, operations: Vec<ScheduledOperation<PreparedDml>>, options: SubmitOptions, cancellation: &CancellationToken) -> Result<SubmittedTx> {
        self.node.submit(database, operations, options, None, self.identity.as_ref(), Some(&self.placement()), cancellation).await
    }
    async fn open_transaction(&self, database: &str, options: SubmitOptions, cancellation: &CancellationToken) -> Result<Option<OpenWrite<PlacedWrite<H::Attachment>>>> {
        self.node.open_write(database, options, self.identity.as_ref(), Some(&self.placement()), cancellation).await.map(Some)
    }
    async fn commit_transaction(&self, database: &str, open: OpenWrite<PlacedWrite<H::Attachment>>, operations: Vec<ScheduledOperation<PreparedDml>>, options: SubmitOptions, cancellation: &CancellationToken) -> Result<SubmittedTx> {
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

async fn open_log_sql<A: ServingAttachment>(
    attachment: &Arc<A>, at: ReadSelector, now: Timestamp, cancellation: &CancellationToken,
) -> Result<LogQueryCapture<A>> {
    let read = attachment.serving().query().admit(at, now, cancellation).await.map_err(|error| {
        if at.is_linearizable() && error.is(&rtdb_value::error::Kind::Route(rtdb_value::error::RouteRefusal::NoWriter)) {
            lost_placement(attachment.name())
        } else {
            error
        }
    })?;
    Ok(LogQueryCapture { attachment: Arc::downgrade(attachment), read })
}

fn lost_placement(database: &str) -> Anomaly {
    Anomaly::new(AnomalyCategory::Unavailable, rtdb_value::error::NOT_HELD, format!("This node no longer holds {database}")).with_context("db-name", database.into())
}

fn cancelled() -> Anomaly { Anomaly::new(AnomalyCategory::Interrupted, "rtdb.session/operation-cancelled", "Operation was cancelled") }
