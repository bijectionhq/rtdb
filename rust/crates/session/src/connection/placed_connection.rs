use std::{collections::BTreeMap, future::Future, sync::{Arc, Weak}, time::Duration};

use rtdb_database::attached::PlacementToken;
use rtdb_format::basis::{decode_tx_basis, encode_tx_basis};
use rtdb_value::coord::{Cut as Basis, DatabaseId};
use crate::portable::ReadFloor;
use rtdb_query::{CatalogSnapshot, DatabaseSnapshot, QueryAdmission, QueryContext, ReadSettings};
use rtdb_tx::values::TxOp;
use rtdb_tx::transaction_api::submission::SubmitOptions;
use rtdb_tx::transaction_result::{SubmittedTx, TransactionResult};
use {
    rtdb_value::{error::{Anomaly, Result}, position::{TimeBasis, TxBasis}, timestamp::Timestamp},
    rtdb_budget::memory::MemoryBudget,
    rtdb_database::held_read::HeldRead,
    rtdb_database::read_selector::ReadSelector,
};
use tokio_util::sync::CancellationToken;

use rtdb_auth::{Principal, Right};
use crate::admission::authorize_principal;
use crate::{LogQueryCapture, connection::{OpenWrite, PlacedSession, SubmitClocks}, session::{QueryBasis, Session}, QueryCapture, serving::ServingAttachment};
use crate::txn::{ClientKey, SubmissionKey, Submitting};

/// What a commit submits under: its transaction's client key, if it declared one, and the statement timeout bounding
/// its resubmissions.
#[derive(Clone, Debug, Default)]
pub(crate) struct CommitKey {
    pub(crate) key: Option<ClientKey>,
    pub(crate) statement_timeout: Option<Duration>,
}
use crate::node_runtime::{Database, Node};

/// The node's placement, clocks, and query and transaction ports used by a placed session.
impl Node {
    async fn admit(&self, database: &str, right: Right, principal: &Principal, cancellation: &CancellationToken) -> Result<()> {
        self.admit_attached(database, right, principal, cancellation).await.map(|_| ())
    }

    /// Admits as `admit` does, returning the database attached under that name when admission looked it up.
    async fn admit_attached(&self, database: &str, right: Right, principal: &Principal, cancellation: &CancellationToken) -> Result<Option<Arc<Database>>> {
        self.ensure_open()?;
        // Revalidation is usually ready at once; only a pending one waits under the node's and the caller's cancellation.
        let mut revalidation = std::pin::pin!(principal.revalidate(self.now()));
        match futures::poll!(revalidation.as_mut()) {
            std::task::Poll::Ready(outcome) => outcome?,
            std::task::Poll::Pending => self.cancellation().run_until_cancelled(cancellation.run_until_cancelled(revalidation)).await.flatten().ok_or_else(cancelled)??,
        }
        if cancellation.is_cancelled() { return Err(cancelled()); }
        self.ensure_open()?;
        let local = match self.catalog().database(database) {
            Ok(local) => local,
            Err(_) => {
                if !self.catalog().reopen_settled(database, self.monotonic().now().saturating_add(crate::connection::REOPEN_WAIT).into_tokio()).await {
                    return Err(lost_placement(database));
                }
                self.catalog().database(database).map_err(|_| lost_placement(database))?
            }
        };
        authorize_principal(principal, &local, right, self.now())?;
        local.serving().placed().authorize_provisioned(principal.user_id())?;
        Ok(Some(local))
    }

    pub(crate) async fn await_durable_source(
        &self, database: &str, principal: &Principal, placement: Option<&Weak<Database>>, cancellation: &CancellationToken,
    ) -> Result<()> {
        self.admit(database, Right::Read, principal, cancellation).await?;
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

    pub(crate) fn attached_database(&self, database: &str, placement: Option<&Weak<Database>>) -> Result<Arc<Database>> {
        let current = self.catalog().database(database).map_err(|_| lost_placement(database))?;
        if placement.is_some_and(|expected| !std::ptr::eq(expected.as_ptr(), Arc::as_ptr(&current))) {
            return Err(lost_placement(database));
        }
        Ok(current)
    }

    /// Re-admit access to the databases of an already held catalog.
    pub(crate) async fn admit_retained_catalog(
        &self, catalog: &CatalogSnapshot, principal: &Principal, cancellation: &CancellationToken,
    ) -> Result<()> {
        for name in catalog.database_names() {
            self.admit(name, Right::Read, principal, cancellation).await?;
            let current = self.catalog().database(name)?;
            if !catalog.belongs_to_storage(name, current.storage().engine_files())? {
                return Err(lost_placement(name));
            }
        }
        if let Some(lease) = catalog.read_lease() {
            lease.check()?;
        }
        Ok(())
    }

    pub async fn query_context(&self, database: &str, basis: &QueryBasis<QueryCapture<Database>>, principal: &Principal, cancellation: &CancellationToken) -> Result<Arc<QueryContext>> {
        self.query_admission_in_placement(database, basis, principal, None, false, true, None, cancellation).await?.open(Default::default())
    }

    /// Captures one database with the node's clock and time zone, from its writer's confirmed head when `linearizable`.
    /// An attachment change during the read invalidates the capture.
    pub async fn wire_query_context(
        &self, database: &str, principal: &Principal, linearizable: bool,
        cancellation: &CancellationToken,
    ) -> Result<crate::StatementRead> {
        self.admit_wire_statement(database, principal, linearizable, cancellation).await?.open_read()
    }

    pub async fn admit_wire_statement(
        &self, database: &str, principal: &Principal, linearizable: bool,
        cancellation: &CancellationToken,
    ) -> Result<crate::StatementAdmission> {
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
        self.query_admission_in_placement(database, &basis, principal, Some(&placement), false, false, None, cancellation).await
            .map(crate::StatementAdmission::over)
    }

    /// Admits a wire query directly over the cell's captured `read`, whose statements each open the tables they
    /// scan, at its cut, with `current_time`, under the admitted principal's row authority.
    pub async fn wire_query_at_read(
        &self, database: &str, principal: &Principal, read: HeldRead,
        current_time: rtdb_value::instant_text::Instant, cancellation: &CancellationToken,
    ) -> Result<crate::StatementAdmission> {
        let admitted = self.admit_attached(database, Right::Read, principal, cancellation).await?;
        let held = self.admitted_database(admitted, database, None)?;
        let cut = read.cut().system_time;
        let snapshot = crate::admitted_snapshot(read, held.storage())?;
        let settings = ReadSettings {
            system_time_cap: Some(cut), reader_scope: principal.reader_scope(database),
            ..ReadSettings::at(current_time, self.default_timezone())
        };
        self.build_query_admission(database, &held, snapshot, settings, false, None, cancellation).map(crate::StatementAdmission::over)
    }

    /// After admission, waits up to `timeout` for the database's writer-confirmed head to reach or exceed `time`.
    /// The caller captures its read context separately.
    pub async fn wire_await_time(&self, database: &str, principal: &Principal, time: Timestamp, timeout: Duration, cancellation: &CancellationToken) -> Result<()> {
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
    async fn query_admission_in_placement(&self, database: &str, basis: &QueryBasis<QueryCapture<Database>>, principal: &Principal, placement: Option<&Weak<Database>>, linearizable: bool, include_virtual_providers: bool, application_name: Option<&str>, cancellation: &CancellationToken) -> Result<QueryAdmission> {
        let admitted = self.admit_attached(database, Right::Read, principal, cancellation).await?;
        let held = self.admitted_database(admitted, database, placement)?;
        let build = |snapshot: DatabaseSnapshot, guard| {
            basis.require_applied(database, snapshot.partitions().first().and_then(|partition| partition.snapshot().tx_basis()))?;
            let scope = principal.reader_scope(database);
            let settings = basis.read_settings(Some(guard));
            if basis.capture.as_ref().and_then(QueryCapture::claim_reads).is_some() {
                let settings = settings.for_decision(scope.for_decision());
                self.build_query_admission(database, &held, snapshot, settings, include_virtual_providers, application_name, cancellation)
            } else {
                let settings = ReadSettings { reader_scope: scope, ..settings };
                self.build_query_admission(database, &held, snapshot, settings, include_virtual_providers, application_name, cancellation)
            }
        };
        let delivery = |attachment, inflight| {
            Arc::new(crate::serving::HeldQueryDelivery::new(
                self.monotonic(), Arc::clone(self.catalog()), database.to_owned(), attachment,
                Arc::clone(held.placement_token()), Some(inflight),
            )) as Arc<dyn rtdb_query::QueryDeliveryGuard>
        };
        crate::open_captured_context(
            &held, held.storage(), basis.capture.as_ref(),
            || async {
                let time = basis.snapshot_time.unwrap_or(basis.current_time.as_micros()?);
                let at = if linearizable { ReadSelector::linearizable() } else { ReadSelector::as_of(time) };
                open_log_sql(&held, at, time, cancellation).await
            },
            build, delivery, || lost_placement(database),
        ).await
    }

    /// Has `database`'s writer decide `operations`, resolved at one linearizable read of it, or as `open` resolved them
    /// ([`crate::connection::submit_placed_write`]), under the transaction's client `key` or, without one, a key minted
    /// for this call, resubmitting within `min(statement_timeout, not_after)` (Pass N §3.1).
    #[allow(clippy::too_many_arguments)]
    async fn submit(&self, database: &str, operations: Vec<TxOp>, mut options: SubmitOptions, open: Option<OpenWrite>, commit: CommitKey, principal: &Principal, placement: Option<&Weak<Database>>, cancellation: &CancellationToken) -> Result<SubmittedTx> {
        self.admit(database, Right::Write, principal, cancellation).await?;
        let visibility = principal.reader_scope(database).for_decision();
        let database = self.writable_database(database, placement)?;
        options.user = principal.user_id().map(str::to_owned);
        options.default_tz = rtdb_lang::normalize_timezone(&options.default_tz)?;
        let now = self.now();
        let submitting = Submitting::new(SubmissionKey::for_commit(commit.key, now, commit.statement_timeout), now, commit.statement_timeout);
        let monotonic = self.monotonic();
        let clocks = SubmitClocks { wall: self.clock().as_ref(), monotonic: monotonic.as_ref() };
        let result = crate::connection::submit_placed_write(&database, operations, options, open, visibility, submitting, clocks, || self.now(), cancellation).await?;
        Ok(SubmittedTx { database: DatabaseId(database.database_id()), tx_id: result.tx_key().tx_id, settled: Some(result) })
    }

    /// Opens a read-write transaction on `database` at a tracked read of it ([`OpenWrite`]).
    async fn open_write(&self, database: &str, mut options: SubmitOptions, principal: &Principal, placement: Option<&Weak<Database>>, cancellation: &CancellationToken) -> Result<OpenWrite> {
        self.admit(database, Right::Read, principal, cancellation).await?;
        self.admit(database, Right::Write, principal, cancellation).await?;
        let visibility = principal.reader_scope(database).for_decision();
        let database = self.writable_database(database, placement)?;
        options.user = principal.user_id().map(str::to_owned);
        options.default_tz = rtdb_lang::normalize_timezone(&options.default_tz)?;
        crate::connection::open_placed_write(&database, options, visibility, self.now(), cancellation).await
    }

    fn writable_database(&self, database: &str, placement: Option<&Weak<Database>>) -> Result<Arc<Database>> {
        let database = self.attached_database(database, placement)?;
        database.require_writable()?;
        Ok(database)
    }
}

/// A session's placed database on its node: the principal it admits, the placement its reopens continue, and the reads,
/// writes and clocks its statements take.
pub struct SessionPlacement {
    node: Node,
    identity: Arc<Principal>,
    database: String,
    placement: PlacedSession<Database, PlacementToken>,
    memory: Arc<MemoryBudget>,
}

impl SessionPlacement {
    pub(crate) fn open(node: Node, database: String, identity: Arc<Principal>) -> Result<Session> {
        node.ensure_open()?;
        let local = node.catalog().database(&database)?;
        authorize_principal(&identity, &local, Right::Read, node.now())?;
        local.serving().placed().authorize_provisioned(identity.user_id())?;
        let placement = PlacedSession::new(&local, local.placement_token());
        let memory = Arc::clone(node.memory());
        let service = Arc::new(Self { node, identity, database: database.clone(), placement, memory });
        Session::new(Arc::clone(&service), database, service.node.default_timezone(), service.node.default_statement_timeout(), service.node.cancellation())
    }

    fn placement(&self) -> Weak<Database> {
        self.placement.attachment(self.node.catalog().database(&self.database).ok(), |current, token| current.placement_token().continues(token))
    }

    fn database(&self) -> Result<Arc<Database>> {
        self.node.attached_database(&self.database, Some(&self.placement()))
    }

    async fn query_admission_at_cut(&self, database: &str, basis: &QueryBasis<QueryCapture<Database>>, linearizable: bool,
        application_name: &str, cancellation: &CancellationToken,
    ) -> Result<QueryAdmission> {
        self.while_placed(database, || self.query_admission_on_attachment(database, basis, linearizable, application_name, cancellation)).await
    }

    async fn while_placed<T, F: Future<Output = Result<T>>>(&self, database: &str, read: impl FnMut() -> F) -> Result<T> {
        self.placement.while_placed(
            self.node.monotonic().now().into_tokio(), read,
            |deadline| self.node.catalog().reopen_settled(database, deadline),
            |token| self.node.catalog().database(database).is_ok_and(|current| current.placement_token().continues(token)),
        ).await
    }

    async fn query_admission_on_attachment(&self, database: &str, basis: &QueryBasis<QueryCapture<Database>>, linearizable: bool,
        application_name: &str, cancellation: &CancellationToken,
    ) -> Result<QueryAdmission> {
        self.node.query_admission_in_placement(database, basis, self.identity.as_ref(), Some(&self.placement()), linearizable, true, Some(application_name), cancellation).await
    }

    async fn fresh_snapshot_basis_once(&self, default_sql_clock: Option<rtdb_value::instant_text::Instant>, cancellation: &CancellationToken)
        -> Result<(TimeBasis, Option<QueryCapture<Database>>)>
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

/// The reads a session's statements take.
impl SessionPlacement {
    pub(crate) async fn reopen_settled(&self, database: &str) { self.node.reopen_settled(database).await; }

    pub(crate) fn shared_plans(&self) -> &Arc<crate::SharedPlans> { self.node.shared_plans() }

    pub(crate) async fn query_context(&self, database: &str, basis: &QueryBasis<QueryCapture<Database>>, application_name: &str, cancellation: &CancellationToken) -> Result<Arc<QueryContext>> {
        self.query_admission(database, basis, application_name, cancellation).await?.open(Default::default())
    }

    pub(crate) async fn query_admission(&self, database: &str, basis: &QueryBasis<QueryCapture<Database>>, application_name: &str, cancellation: &CancellationToken) -> Result<QueryAdmission> {
        self.query_admission_at_cut(database, basis, false, application_name, cancellation).await
    }

    pub(crate) async fn inspection_context(&self, database: &str, basis: &QueryBasis<QueryCapture<Database>>, application_name: &str, cancellation: &CancellationToken) -> Result<Arc<QueryContext>> {
        let linearizable = basis.capture.is_none() && basis.resume_token.is_none();
        self.query_admission_at_cut(database, basis, linearizable, application_name, cancellation).await?.open(Default::default())
    }

    pub(crate) async fn await_durable_source(&self, database: &str, cancellation: &CancellationToken) -> Result<()> {
        self.node.await_durable_source(database, self.identity.as_ref(), Some(&self.placement()), cancellation).await
    }

    pub(crate) fn visible_databases(&self) -> Result<BTreeMap<String, Arc<Database>>> {
        Ok(BTreeMap::from([(self.database.clone(), self.database()?)]))
    }

    /// The read floor an await token names, keyed by database identity (Pass N §3.4): each database the node holds,
    /// at the highest transaction the token awaits in it. A database the node does not hold is one no session placed
    /// here can read, so it carries no floor.
    pub(crate) fn decode_await_token(&self, token: &str) -> Result<ReadFloor> {
        let mut floor = ReadFloor::default();
        for (name, ids) in decode_tx_basis(token)?.databases {
            let (Some(id), Ok(database)) = (ids.iter().max(), self.node.catalog().database(&name)) else { continue };
            let version = u64::try_from(id.0).map_err(|_| Anomaly::from_code(crate::errors::INVALID_AWAIT_TOKEN, "An await token names a transaction before the log"))?;
            let database_id = database.database_id();
            floor.advance(database_id, Basis::new(database_id, version));
        }
        Ok(floor)
    }

    /// The await token a restored read floor names: each floor under the name its database is attached by here.
    pub(crate) fn encode_await_token(&self, floor: &ReadFloor) -> Result<Option<String>> {
        if floor.is_empty() { return Ok(None) }
        let attached = self.node.catalog().open_database_map();
        let mut basis = TxBasis::default();
        for (name, database) in attached.iter() {
            if let Some(cut) = floor.basis_for(&database.database_id()) {
                let id = i64::try_from(cut.position()).map_err(|_| Anomaly::from_code(crate::errors::INVALID_READ_FLOOR, "A read floor names a position past the log"))?;
                basis.databases.insert(name.clone(), vec![rtdb_value::position::TxId(id)]);
            }
        }
        Ok((!basis.databases.is_empty()).then(|| encode_tx_basis(&basis)))
    }

}

/// The clocks, admission and writes a session's settings and transaction take.
impl SessionPlacement {
    pub(crate) fn memory(&self) -> &Arc<MemoryBudget> { &self.memory }
    pub(crate) fn execution_observer(&self) -> Option<Arc<dyn rtdb_observe::ExecutionObserver>> { self.node.execution_observer() }
    pub(crate) fn entropy(&self) -> Option<Arc<dyn rtdb_effects::Entropy>> { self.node.entropy() }
    pub(crate) fn monotonic(&self) -> Arc<dyn rtdb_effects::Monotonic> { self.node.monotonic() }
    pub(crate) fn user(&self) -> Option<&str> { self.identity.user_id() }
    pub(crate) fn check_open(&self) -> Result<()> {
        self.node.ensure_open()?;
        // A reopen of the session's own placement leaves it open: its reads wait for the replacement.
        match self.database() {
            Err(_) if self.node.catalog().reopens(&self.database, self.placement.token()) => Ok(()),
            attached => attached.map(drop),
        }
    }
    pub(crate) async fn revalidate(&self) -> Result<()> { self.check_open()?; self.identity.revalidate(self.node.now()).await }
    pub(crate) fn query_instant(&self) -> rtdb_value::instant_text::Instant { self.node.query_instant() }
    /// An uncapped basis: a fresh read of a writer-decided database captures its writer's head.
    pub(crate) fn snapshot_basis(&self) -> Result<TimeBasis> {
        self.node.ensure_open()?;
        self.database()?;
        Ok(TimeBasis { databases: BTreeMap::from([(self.database.clone(), vec![None])]) })
    }
    pub(crate) async fn fresh_query_instant(&self) -> Result<rtdb_value::instant_text::Instant> {
        Ok(self.node.query_instant())
    }

    pub(crate) async fn fresh_snapshot_basis(&self, default_sql_clock: Option<rtdb_value::instant_text::Instant>, cancellation: &CancellationToken)
        -> Result<(TimeBasis, Option<QueryCapture<Database>>)>
    {
        self.while_placed(&self.database, || self.fresh_snapshot_basis_once(default_sql_clock, cancellation)).await
    }

    /// A fresh read of a writer-decided database confirms its writer's head, which holds every write it acknowledged.
    pub(crate) fn admit_await_floor(&self, floor: Option<&ReadFloor>) -> Result<()> {
        if floor.is_some() { self.database()?; }
        Ok(())
    }
    pub(crate) fn check_submission_basis(&self, database: &str, floor: Option<&ReadFloor>) -> Result<()> {
        if floor.is_some() { self.node.attached_database(database, Some(&self.placement()))?; }
        Ok(())
    }
    pub(crate) async fn submit_scheduled(&self, database: &str, operations: Vec<TxOp>, options: SubmitOptions, commit: CommitKey, cancellation: &CancellationToken) -> Result<SubmittedTx> {
        self.node.submit(database, operations, options, None, commit, self.identity.as_ref(), Some(&self.placement()), cancellation).await
    }
    pub(crate) async fn submit_scheduled_async(&self, database: &str, operations: Vec<TxOp>, options: SubmitOptions, commit: CommitKey, cancellation: &CancellationToken) -> Result<SubmittedTx> {
        self.node.submit(database, operations, options, None, commit, self.identity.as_ref(), Some(&self.placement()), cancellation).await
    }
    pub(crate) async fn open_transaction(&self, database: &str, options: SubmitOptions, cancellation: &CancellationToken) -> Result<OpenWrite> {
        self.node.open_write(database, options, self.identity.as_ref(), Some(&self.placement()), cancellation).await
    }
    pub(crate) async fn commit_transaction(&self, database: &str, open: OpenWrite, operations: Vec<TxOp>, options: SubmitOptions, commit: CommitKey, cancellation: &CancellationToken) -> Result<SubmittedTx> {
        self.node.submit(database, operations, options, Some(open), commit, self.identity.as_ref(), Some(&self.placement()), cancellation).await
    }
    pub(crate) async fn await_submission(&self, _database: &str, submitted: &SubmittedTx, _cancellation: &CancellationToken) -> Result<TransactionResult> {
        submitted.settled.clone()
            .ok_or_else(|| Anomaly::from_code(crate::errors::SUBMISSION, "A database's writer returned no outcome"))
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
    Anomaly::from_code(rtdb_database::errors::DATABASE_NOT_HELD, format!("This node no longer holds {database}")).with_context("db-name", database.into())
}

fn cancelled() -> Anomaly { Anomaly::from_code(rtdb_database::errors::OPERATION_CANCELLED, "Operation was cancelled") }
