use std::{collections::BTreeMap, future::Future, sync::{Arc, Weak}, time::Duration};

use rtdb_cell::database_handle::read_capture::DatabaseRead;
use async_trait::async_trait;
use rtdb_cell::{LocalAttachment, LocalCatalog, PlacementToken};
use rtdb_format::basis::decode_tx_basis;
use rtdb_cell::database_handle::read_files::DatabaseFiles;
use rtdb_query::{CatalogSnapshot, QueryContext};
use rtdb_sql::PreparedDml;
use rtdb_tx::{scheduled_operation::ScheduledOperation, values::TxOp};
use rtdb_tx::transaction_api::submission::SubmitOptions;
use rtdb_format::transaction_result::{SubmittedTx, TransactionResult};
use {
    rtdb_value::{error::{Anomaly, AnomalyCategory, Result}, position::{TimeBasis, TxBasis, TxId}, timestamp::Timestamp},
    rtdb_budget::memory::MemoryBudget,
    rtdb_log::selection::At,
};
use tokio_util::sync::CancellationToken;

use rtdb_auth::{DatabaseAccess, SessionIdentity};
use crate::{CatalogReadCut, LogQueryCapture, connection::{NativeSession, NativeSessionBackend, OpenWrite, PlacedSession, PlacedWrite, PlacedWriteHost, QueryBasis, SessionService, is_placed_token, placed_receipts::{AwaitAuthority, invalid_token}}, QueryCapture, QueryHead, serving::ServingAttachment};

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
    fn runtime_clock(&self) -> &'static dyn rtdb_budget::runtime::HostClock;
    fn now(&self) -> Timestamp;
    fn query_instant(&self) -> rtdb_value::instant_text::Instant;
    fn execution_observer(&self) -> Option<Arc<dyn rtdb_observe::ExecutionObserver>>;
    fn tracer(&self) -> Option<Arc<dyn rtdb_observe::Tracer>>;
    fn entropy(&self) -> Option<Arc<dyn rtdb_effects::Entropy>> { None }
    fn monotonic(&self) -> Option<Arc<dyn rtdb_effects::Monotonic>> { None }
    fn has_decision_clock(&self) -> bool;
    fn receipt_authority(attachment: &Self::Attachment) -> &AwaitAuthority;
    async fn reopen_settled(&self, database: &str);
    async fn receiver_time(&self) -> Result<Timestamp>;

    async fn admit(&self, database: &str, access: DatabaseAccess, identity: &dyn SessionIdentity, cancellation: &CancellationToken) -> Result<()> {
        self.admit_attached(database, access, identity, cancellation).await.map(|_| ())
    }

    /// Admits as `admit` does, returning the database attached under that name when admission looked it up.
    async fn admit_attached(&self, database: &str, access: DatabaseAccess, identity: &dyn SessionIdentity, cancellation: &CancellationToken) -> Result<Option<Arc<Self::Attachment>>> {
        self.ensure_open()?;
        // Revalidation is usually ready at once; only a pending one waits under the node's and the caller's cancellation.
        let mut revalidation = std::pin::pin!(identity.revalidate(self.now()));
        match futures::poll!(revalidation.as_mut()) {
            std::task::Poll::Ready(outcome) => outcome?,
            std::task::Poll::Pending => self.cancellation().run_until_cancelled(cancellation.run_until_cancelled(revalidation)).await.flatten().ok_or_else(cancelled)??,
        }
        if cancellation.is_cancelled() { return Err(cancelled()); }
        self.ensure_open()?;
        let mut local = self.catalog().database(database).ok();
        // A placed node may stop holding a session's database at any moment; the command is refused before anything runs, so the gateway may resend it to the new writer.
        if local.is_none() {
            if self.catalog().reopen_settled(database, tokio::time::Instant::from_std(self.runtime_clock().runtime_now()) + crate::connection::REOPEN_WAIT).await {
                local = self.catalog().database(database).ok();
            }
            if local.is_none() { return Err(lost_placement(database)); }
        }
        identity.authorize_database(database, access)?;
        if let Some(local) = &local { local.serving().authorize_provisioned(identity.user())?; }
        Ok(local)
    }

    async fn await_durable_source(
        &self, database: &str, identity: &dyn SessionIdentity, placement: Option<&Weak<Self::Attachment>>, cancellation: &CancellationToken,
    ) -> Result<()> {
        self.admit(database, DatabaseAccess::Read, identity, cancellation).await?;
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

    /// A query context over the admitted read, with the host's configured runtime and query options.
    fn build_query_context(
        &self, database: &str, held: &Arc<Self::Attachment>, read: DatabaseRead,
        basis: &QueryBasis<QueryCapture<Self::Attachment, QueryHead>>, cut: CatalogReadCut,
        cancellation: &CancellationToken,
    ) -> Result<Arc<QueryContext>>;

    /// Re-admit access to the databases of an already held catalog.
    async fn admit_retained_catalog(
        &self, catalog: &CatalogSnapshot, identity: &dyn SessionIdentity, cancellation: &CancellationToken,
    ) -> Result<()> {
        for name in catalog.database_names() {
            self.admit(name, DatabaseAccess::Read, identity, cancellation).await?;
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

    async fn query_context(&self, database: &str, basis: &QueryBasis<QueryCapture<Self::Attachment, QueryHead>>, identity: &dyn SessionIdentity, cancellation: &CancellationToken) -> Result<Arc<QueryContext>> {
        self.query_context_in_placement(database, basis, identity, None, CatalogReadCut::Current, cancellation).await
    }

    /// Captures one database with the node's clock and time zone, from its writer's confirmed head when `linearizable`.
    /// An attachment change during the read invalidates the capture.
    async fn wire_query_context(
        &self, database: &str, identity: &dyn SessionIdentity, linearizable: bool,
        cancellation: &CancellationToken,
    ) -> Result<Arc<QueryContext>> {
        let current_time = self.query_instant();
        let local = self.catalog().database(database)?;
        let placement = Arc::downgrade(&local);
        let capture = if linearizable {
            self.admit(database, DatabaseAccess::Read, identity, cancellation).await?;
            Some(QueryCapture::Log(Arc::new(open_log_sql(&local, At::Linearizable, current_time.as_micros()?, cancellation).await?)))
        } else { None };
        let basis = QueryBasis {
            snapshot: TimeBasis::default(), capture, resume_token: None,
            has_await_floor: false, snapshot_time: None, current_time,
            timezone: self.default_timezone().to_owned(),
        };
        self.query_context_in_placement(database, &basis, identity, Some(&placement), CatalogReadCut::Single, cancellation).await
    }

    /// After admission, waits up to `timeout` for the database's writer-confirmed head to reach or exceed `time`.
    /// The caller captures its read context separately.
    async fn wire_await_time(&self, database: &str, identity: &dyn SessionIdentity, time: Timestamp, timeout: Duration, cancellation: &CancellationToken) -> Result<()> {
        self.admit(database, DatabaseAccess::Read, identity, cancellation).await?;
        let database = self.catalog().database(database)?;
        let now = self.now();
        let deadline = tokio::time::Instant::from_std(self.runtime_clock().runtime_now()) + timeout;
        let driver = database.serving();
        let feed = driver.feed();
        crate::await_applied_time(
            feed.watch_applied(), || async { Ok(driver.query().head(At::Latest, now, cancellation).await?.cut.system_time) },
            time, deadline, self.runtime_clock(), cancellation, cancelled,
        ).await
    }

    /// Reads `database` at `basis` through the Multi head its driver serves: the capture `basis` carries, or one this read
    /// opens at the cut `cut` asks for.
    async fn query_context_in_placement(&self, database: &str, basis: &QueryBasis<QueryCapture<Self::Attachment, QueryHead>>, identity: &dyn SessionIdentity, placement: Option<&Weak<Self::Attachment>>, cut: CatalogReadCut, cancellation: &CancellationToken) -> Result<Arc<QueryContext>> {
        let admitted = self.admit_attached(database, DatabaseAccess::Read, identity, cancellation).await?;
        let held = self.admitted_database(admitted, database, placement)?;
        let build = |read: DatabaseRead| {
            basis.require_applied(database, read.tx_basis())?;
            self.build_query_context(database, &held, read, basis, cut, cancellation)
        };
        let delivery = |attachment, groups, inflight| {
            Arc::new(crate::serving::HeldQueryDelivery::new(
                self.runtime_clock(), Arc::clone(self.catalog()), database.to_owned(), attachment,
                Arc::clone(held.placement_token()), groups, Some(inflight),
            )) as Arc<dyn rtdb_query::QueryDeliveryGuard>
        };
        crate::open_captured_context(
            &held, database, basis.current_time, basis.capture.as_ref(),
            || async {
                let (at, time) = cut.fresh_read(basis)?;
                open_log_sql(&held, at, time, cancellation).await
            },
            build, delivery, || lost_placement(database),
        ).await
    }

    /// Has `database`'s writer decide `operations`, resolved at one linearizable read of it, or as `open` resolved them
    /// ([`crate::connection::submit_placed_write`]).
    #[allow(clippy::too_many_arguments)]
    async fn submit(&self, database: &str, operations: Vec<ScheduledOperation<PreparedDml>>, mut options: SubmitOptions, open: Option<OpenWrite<PlacedWrite<Self::Attachment>>>, identity: &dyn SessionIdentity, placement: Option<&Weak<Self::Attachment>>, cancellation: &CancellationToken) -> Result<SubmittedTx> {
        self.admit(database, DatabaseAccess::Write, identity, cancellation).await?;
        let database = self.writable_database(database, placement)?;
        options.user = identity.user().map(str::to_owned);
        options.default_tz = rtdb_expr::normalize_timezone(&options.default_tz)?;
        let result = crate::connection::submit_placed_write(&database, operations, options, open, || self.now(), cancellation).await?;
        Ok(SubmittedTx { tx_id: result.tx_key().tx_id, placed_receipt: None, settled: Some(result) })
    }

    /// Opens a read-write transaction on `database` at a tracked read of it ([`OpenWrite`]).
    async fn open_write(&self, database: &str, mut options: SubmitOptions, identity: &dyn SessionIdentity, placement: Option<&Weak<Self::Attachment>>, cancellation: &CancellationToken) -> Result<OpenWrite<PlacedWrite<Self::Attachment>>> {
        self.admit(database, DatabaseAccess::Read, identity, cancellation).await?;
        self.admit(database, DatabaseAccess::Write, identity, cancellation).await?;
        let database = self.writable_database(database, placement)?;
        options.user = identity.user().map(str::to_owned);
        options.default_tz = rtdb_expr::normalize_timezone(&options.default_tz)?;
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
    identity: Arc<dyn SessionIdentity>,
    database: String,
    placement: PlacedSession<H::Attachment, PlacementToken>,
    memory: Arc<MemoryBudget>,
}

impl<H: PlacedSessionHost> NativeSessionService<H> {
    pub fn open(node: H, database: String, identity: Arc<dyn SessionIdentity>) -> Result<NativeSession<Self>> {
        node.ensure_open()?;
        identity.authorize_database(&database, DatabaseAccess::Read)?;
        let local = node.catalog().database(&database)?;
        local.serving().authorize_provisioned(identity.user())?;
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

    async fn query_context_at_cut(&self, database: &str, basis: &QueryBasis<QueryCapture<H::Attachment, QueryHead>>, cut: CatalogReadCut,
        cancellation: &CancellationToken,
    ) -> Result<Arc<QueryContext>> {
        self.while_placed(database, || self.query_context_on_attachment(database, basis, cut, cancellation)).await
    }

    async fn while_placed<T, F: Future<Output = Result<T>>>(&self, database: &str, read: impl FnMut() -> F) -> Result<T> {
        self.placement.while_placed(
            self.node.runtime_clock().runtime_now().into(), read,
            |deadline| self.node.catalog().reopen_settled(database, deadline),
            |token| self.node.catalog().database(database).is_ok_and(|current| current.placement_token().continues(token)),
        ).await
    }

    async fn query_context_on_attachment(&self, database: &str, basis: &QueryBasis<QueryCapture<H::Attachment, QueryHead>>, cut: CatalogReadCut,
        cancellation: &CancellationToken,
    ) -> Result<Arc<QueryContext>> {
        self.node.query_context_in_placement(database, basis, self.identity.as_ref(), Some(&self.placement()), cut, cancellation).await
    }

    async fn fresh_snapshot_basis_once(&self, default_sql_clock: Option<rtdb_value::instant_text::Instant>, cancellation: &CancellationToken)
        -> Result<(TimeBasis, Option<QueryCapture<H::Attachment, QueryHead>>)>
    {
        self.node.ensure_open()?;
        let database = self.database()?;
        let Some(clock) = default_sql_clock else { return Ok((self.snapshot_basis()?, None)) };
        let admitted = self.node.admit_attached(&self.database, DatabaseAccess::Read, self.identity.as_ref(), cancellation).await?;
        let attachment = self.node.admitted_database(admitted, &self.database, Some(&Arc::downgrade(&database)))?;
        let capture = open_log_sql(&attachment, At::Linearizable, clock.as_micros()?, cancellation).await?;
        self.node.attached_database(&self.database, Some(&capture.attachment))?;
        Ok((TimeBasis::default(), Some(QueryCapture::Log(Arc::new(capture)))))
    }
}

#[async_trait]
impl<H: PlacedSessionHost> NativeSessionBackend for NativeSessionService<H> {
    type Capture = QueryCapture<H::Attachment, QueryHead>;
    type Write = OpenWrite<PlacedWrite<H::Attachment>>;
    type Attachment = H::Attachment;

    async fn reopen_settled(&self, database: &str) { self.node.reopen_settled(database).await; }

    fn with_receipt<R>(&self, action: impl FnOnce(&AwaitAuthority) -> Result<R>) -> Result<R> {
        let database = self.database()?;
        action(H::receipt_authority(&database))
    }

    fn shared_plans(&self) -> Option<&Arc<crate::SharedPlans>> { self.node.shared_plans() }
    fn tracer(&self) -> Option<Arc<dyn rtdb_observe::Tracer>> { self.node.tracer() }
    fn has_decision_clock(&self) -> bool { self.node.has_decision_clock() }

    async fn funded_observation_context(&self, database: &str, basis: &QueryBasis<QueryCapture<H::Attachment, QueryHead>>, cancellation: &CancellationToken) -> Result<Arc<QueryContext>> {
        self.node.query_context_in_placement(database, basis, self.identity.as_ref(),
            Some(&self.placement()), CatalogReadCut::Current, cancellation).await
    }

    async fn query_context(&self, database: &str, basis: &QueryBasis<QueryCapture<H::Attachment, QueryHead>>, cancellation: &CancellationToken) -> Result<Arc<QueryContext>> {
        self.query_context_at_cut(database, basis, CatalogReadCut::Current, cancellation).await
    }

    async fn inspection_context(&self, database: &str, basis: &QueryBasis<QueryCapture<H::Attachment, QueryHead>>, cancellation: &CancellationToken) -> Result<Arc<QueryContext>> {
        let cut = if basis.capture.is_none() && basis.resume_token.is_none() {
            CatalogReadCut::CurrentWriter
        } else {
            CatalogReadCut::Current
        };
        self.query_context_at_cut(database, basis, cut, cancellation).await
    }

    async fn await_durable_source(&self, database: &str, cancellation: &CancellationToken) -> Result<()> {
        self.node.await_durable_source(database, self.identity.as_ref(), Some(&self.placement()), cancellation).await
    }

    fn visible_databases(&self) -> Result<BTreeMap<String, Arc<H::Attachment>>> {
        Ok(BTreeMap::from([(self.database.clone(), self.database()?)]))
    }

}

#[async_trait]
impl<H: PlacedSessionHost> SessionService<QueryCapture<H::Attachment, QueryHead>, OpenWrite<PlacedWrite<H::Attachment>>> for NativeSessionService<H> {
    fn memory(&self) -> &Arc<MemoryBudget> { &self.memory }
    fn execution_observer(&self) -> Option<Arc<dyn rtdb_observe::ExecutionObserver>> { self.node.execution_observer() }
    fn entropy(&self) -> Option<Arc<dyn rtdb_effects::Entropy>> { self.node.entropy() }
    fn monotonic(&self) -> Option<Arc<dyn rtdb_effects::Monotonic>> { self.node.monotonic() }
    fn user(&self) -> Option<&str> { self.identity.user() }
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
        if self.node.has_decision_clock() {
            Ok(self.node.receiver_time().await?.into())
        } else {
            Ok(self.node.query_instant())
        }
    }

    async fn fresh_snapshot_basis(&self, default_sql_clock: Option<rtdb_value::instant_text::Instant>, cancellation: &CancellationToken)
        -> Result<(TimeBasis, Option<QueryCapture<H::Attachment, QueryHead>>)>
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

    async fn submit_scheduled(&self, database: &str, operations: Vec<ScheduledOperation<PreparedDml>>, options: SubmitOptions, permit: Option<crate::connection::ReplaySubmissionPermit>, cancellation: &CancellationToken) -> Result<SubmittedTx> {
        if permit.is_some() { return Err(Anomaly::unsupported("rtdb.node/private-replay-unsupported", "This session service cannot submit a private replay")); }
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
    attachment: &Arc<A>, at: At, now: Timestamp, cancellation: &CancellationToken,
) -> Result<LogQueryCapture<A, QueryHead>> {
    let read = attachment.serving().query().head(at, now, cancellation).await.map_err(|error| {
        if at == At::Linearizable && error.is(rtdb_value::error::AnomalyKind::NoWriter) {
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

fn cancelled() -> Anomaly { Anomaly::new(AnomalyCategory::Interrupted, "xtdb/operation-cancelled", "Operation was cancelled") }
