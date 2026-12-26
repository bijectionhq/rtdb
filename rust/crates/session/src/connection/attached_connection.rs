use std::{collections::BTreeMap, future::Future, sync::{Arc, Weak}, time::Duration};

use base64::Engine as _;
use rtdb_database::attached::AttachmentGeneration;
use rtdb_format::basis::{decode_tx_basis, encode_tx_basis};
use rtdb_value::coord::{Cut as Basis, DatabaseId};
use crate::txn::unasked_step::unasked;
use crate::portable::{ReadFloor, floor_step::{FloorNamed, Named, floor_named}};
use crate::statement::SessionWrites;
use rtdb_query::{CatalogSnapshot, DatabaseSnapshot, QueryAdmission, QueryContext, ReadSettings};
use rtdb_sql::RowUse;
use rtdb_tx::values::{ArrowDocumentWrite, TxOp};
use rtdb_tx::transaction_api::submission::SubmitOptions;
use rtdb_tx::transaction_result::{SubmittedTx, TransactionResult};
use {
    rtdb_value::{error::{Anomaly, Result, WriteEnd}, position::{TimeBasis, TxBasis}, timestamp::Timestamp},
    rtdb_budget::memory::MemoryBudget,
    rtdb_database::held_read::HeldRead,
    rtdb_database::read_selector::ReadSelector,
};
use tokio_util::sync::CancellationToken;

use rtdb_auth::{AnswerRelease, Principal, Right, RightSet};
use crate::admission::{DatabaseAdmission, authorize_database_request, authorize_principal, catalog_not_admitted, open_session_rights, session_rights};
use crate::{LogQueryCapture, connection::{OpenWrite, AttachedSession, SubmitClocks, WriteReadMode}, session::{QueryBasis, Session}, QueryCapture};
use crate::txn::{ClientKey, SubmissionKey, Submitting};
use crate::key_births::{KeyOrigin, settle_origin};
use placement_step::{Absent, absent, takes};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod attached_connection_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod placement_step;

/// What a commit submits under: its transaction's client key, if it declared one, and the statement timeout bounding
/// its resubmissions.
#[derive(Clone, Debug, Default)]
pub(crate) struct CommitKey {
    pub(crate) key: Option<ClientKey>,
    pub(crate) statement_timeout: Option<Duration>,
}
use crate::node_runtime::{Database, Node};

enum QueryCaller<'a> {
    Session(&'a Arc<Principal>),
    Wire(&'a Principal),
}

/// The node's placement, clocks, and query and transaction ports used by a placed session.
impl Node {
    /// Admits every right in `needed` on a named attachment, as one Permit.
    /// Only a session already bound to the target can follow its reopen.
    async fn admit_attached(&self, database: &str, needed: impl Into<RightSet>, principal: &Principal, expected: Option<&Weak<Database>>, cancellation: &CancellationToken) -> Result<(Arc<Database>, DatabaseAdmission)> {
        let needed = needed.into();
        self.ensure_open()?;
        // Revalidation is usually ready at once; only a pending one waits under the node's and the caller's cancellation.
        let mut revalidation = std::pin::pin!(principal.revalidate(self.now()));
        match futures::poll!(revalidation.as_mut()) {
            std::task::Poll::Ready(outcome) => outcome?,
            std::task::Poll::Pending => self.cancellation().run_until_cancelled(cancellation.run_until_cancelled(revalidation)).await.flatten().ok_or_else(cancelled)??,
        }
        if cancellation.is_cancelled() { return Err(cancelled()); }
        self.ensure_open()?;
        authorize_database_request(principal, database, needed, self.now())?;
        let local = match self.catalog().database(database) {
            Ok(local) => local,
            Err(_) => {
                let placement = {
                    let previous = expected.and_then(Weak::upgrade);
                    let previous = match (absent(expected.is_some(), previous.as_ref().map(|previous| previous.name() == database)), previous) {
                        (Absent::NotAdmitted, _) => return Err(catalog_not_admitted()),
                        (Absent::Follows, Some(previous)) => previous,
                        (Absent::Follows | Absent::Lost, _) => return Err(lost_placement(database)),
                    };
                    self.authorize_attachment(&previous, needed, principal)?;
                    Arc::clone(previous.attachment_generation())
                };
                let deadline = tokio::time::Instant::from_std(self.monotonic().now().saturating_add(crate::connection::REOPEN_WAIT).into_std());
                if !self.catalog().reopen_settled(database, &placement, deadline).await {
                    return Err(lost_placement(database));
                }
                self.catalog().database(database).map_err(|_| lost_placement(database))?
            }
        };
        let authority = self.authorize_attachment(&local, needed, principal)?;
        if !takes(expected.map(|expected| std::ptr::eq(expected.as_ptr(), Arc::as_ptr(&local)))) {
            return Err(lost_placement(database));
        }
        Ok((local, authority))
    }

    fn authorize_attachment(&self, database: &Database, needed: impl Into<RightSet>, principal: &Principal) -> Result<DatabaseAdmission> {
        let authority = authorize_principal(principal, database, needed, self.now()).map_err(|_| catalog_not_admitted())?;
        database.serving().placed().authorize_provisioned(principal.tenant_member()).map_err(|_| catalog_not_admitted())?;
        Ok(authority)
    }

    /// Whether `principal` could open a write transaction on `database` here now. An erase needs more.
    pub(crate) fn may_write(&self, database: &Database, principal: &Principal) -> bool {
        let node_ok = self.require_writable().is_ok();
        let db_ok = node_ok && database.require_writable().is_ok();
        let auth_ok = db_ok && self.authorize_attachment(database, open_session_rights(), principal).is_ok();
        attached_connection_step::may_write_admitted(node_ok, db_ok, auth_ok)
    }

    pub(crate) fn attached_database(&self, database: &str, placement: Option<&Weak<Database>>) -> Result<Arc<Database>> {
        let current = self.catalog().database(database).map_err(|_| lost_placement(database))?;
        if !takes(placement.map(|expected| std::ptr::eq(expected.as_ptr(), Arc::as_ptr(&current)))) {
            return Err(lost_placement(database));
        }
        Ok(current)
    }

    /// Re-admits access to the databases of an already held catalog, into the release of one page that reads them.
    /// The page is released only once every database is admitted, so no wait for one leaves the release of another stale.
    pub(crate) async fn admit_retained_catalog(
        &self, catalog: &CatalogSnapshot, principal: &Principal, cancellation: &CancellationToken,
    ) -> Result<AnswerRelease> {
        let mut admitted = Vec::new();
        for name in catalog.database_names() {
            let (current, admission) = self.admit_attached(name, Right::Read, principal, None, cancellation).await?;
            if !catalog.belongs_to_storage(name, current.storage().engine_files())? {
                return Err(lost_placement(name));
            }
            admitted.push((current, admission));
        }
        let mut releases = admitted.into_iter().map(|(current, admission)| admission.release_page(principal, &current, self));
        let first = releases.next().ok_or_else(catalog_not_admitted)??;
        releases.try_fold(first, |release, next| Ok(release.and(next?)))
    }

    pub async fn query_context(&self, database: &str, basis: &QueryBasis<QueryCapture<Database>>, principal: &Arc<Principal>, cancellation: &CancellationToken) -> Result<Arc<QueryContext>> {
        self.query_admission_in_placement(database, basis, QueryCaller::Session(principal), None, None, None, cancellation).await?.open(Default::default())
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
        let (local, _) = self.admit_attached(database, Right::Read, principal, None, cancellation).await?;
        let placement = Arc::downgrade(&local);
        let capture = if linearizable {
            Some(QueryCapture::Log(Arc::new(open_log_sql(&local, ReadSelector::linearizable(), current_time.as_micros()?, cancellation).await?)))
        } else { None };
        let basis = QueryBasis {
            snapshot: TimeBasis::default(), capture, resume_token: None,
            await_floor: None, snapshot_time: None, current_time,
            timezone: self.default_timezone().to_owned(), search_path: vec!["public".into()],
        };
        self.query_admission_in_placement(database, &basis, QueryCaller::Wire(principal), Some(&placement), None, None, cancellation).await
            .map(crate::StatementAdmission::over)
    }

    /// Admits a wire query directly over the cell's captured `read`, whose statements each open the tables they
    /// scan, at its cut, with `current_time`, under the admitted principal's row authority.
    pub async fn wire_query_at_read(
        &self, database: &str, principal: &Principal, read: HeldRead,
        current_time: rtdb_value::instant_text::Instant, cancellation: &CancellationToken,
    ) -> Result<crate::StatementAdmission> {
        let (held, authority) = self.admit_attached(database, Right::Read, principal, None, cancellation).await?;
        if read.cut().basis.database_id() != held.database_id() { return Err(catalog_not_admitted()); }
        let snapshot = crate::admitted_snapshot(read, held.storage()).await?;
        let settings = ReadSettings::at(current_time, self.default_timezone(), rtdb_query::Asker::in_public(principal.user_id()), authority.reader_scope().clone(), rtdb_query::DeliveryGuard::Unguarded(rtdb_query::Unguarded::Transport));
        self.build_query_admission(database, &held, snapshot, settings, principal, None, None, cancellation).map(crate::StatementAdmission::over)
    }

    fn restore_resume_token(
        &self,
        basis: &QueryBasis<QueryCapture<Database>>,
        authority: &DatabaseAdmission,
        held: &Database,
        principal_binding: &str,
    ) -> Result<Option<crate::snapshot_token::SnapshotToken>> {
        let Some(token) = basis.resume_token.as_deref() else { return Ok(None); };
        rtdb_auth::require_unrestricted_read(authority.reader_scope())?;
        let keyring = self.session_keyring().ok_or_else(|| {
            Anomaly::from_code(crate::errors::INVALID_SNAPSHOT_TOKEN, "SQL snapshot tokens are unavailable on this node")
        })?;
        crate::snapshot_token::authenticated_snapshot(token, held.database_id(), principal_binding, keyring).map(Some)
    }

    #[allow(clippy::too_many_arguments)]
    fn issue_captured_token(
        database: &str,
        basis: &QueryBasis<QueryCapture<Database>>,
        held: &Database,
        read: &HeldRead,
        history: [u8; 32],
        principal_binding: &str,
        keyring: &crate::portable::SessionStateKeyring,
    ) -> Result<Arc<str>> {
        let capture = read.catalog_capture(held.storage())?.with_system_time_cap(basis.snapshot_time)?;
        let capture = rtdb_query::CommittedCapture::single(database, capture);
        Ok(Arc::from(crate::snapshot_token::issue(&capture, database, principal_binding, history, keyring, None)?))
    }

    #[allow(clippy::too_many_arguments)]
    fn finalize_captured_admission(
        &self,
        database: &str,
        basis: &QueryBasis<QueryCapture<Database>>,
        held: &Arc<Database>,
        authority: &DatabaseAdmission,
        principal: &Principal,
        system_reader: Option<&Arc<Principal>>,
        snapshot: DatabaseSnapshot,
        snapshot_token: Option<Arc<str>>,
        guard: Arc<dyn rtdb_query::QueryDeliveryGuard>,
        application_name: Option<&str>,
        cancellation: &CancellationToken,
    ) -> Result<QueryAdmission> {
        if basis.capture.as_ref().and_then(QueryCapture::claim_reads).is_some() {
            let settings = basis.read_settings(principal, principal.decision_visibility(database), guard);
            self.build_query_admission(database, held, snapshot, settings, principal, system_reader, application_name, cancellation)
                .map(QueryAdmission::for_decisions)
        } else {
            let settings = basis.read_settings(principal, authority.reader_scope().clone(), guard);
            let settings = ReadSettings { snapshot_token, ..settings };
            self.build_query_admission(database, held, snapshot, settings, principal, system_reader, application_name, cancellation)
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn build_captured_admission(
        &self,
        database: &str,
        basis: &QueryBasis<QueryCapture<Database>>,
        held: &Arc<Database>,
        authority: &DatabaseAdmission,
        principal: &Principal,
        system_reader: Option<&Arc<Principal>>,
        principal_binding: &str,
        restored: Option<crate::snapshot_token::SnapshotToken>,
        snapshot: DatabaseSnapshot,
        read: Option<&HeldRead>,
        guard: Arc<dyn rtdb_query::QueryDeliveryGuard>,
        application_name: Option<&str>,
        cancellation: &CancellationToken,
    ) -> Result<QueryAdmission> {
        let unrestricted = *authority.reader_scope() == rtdb_value::labels::ReaderScope::Unrestricted;
        let keyring = self.session_keyring();
        let [partition] = snapshot.partitions() else {
            return Err(Anomaly::from_code(rtdb_query::errors::NO_PARTITION, "A session capture requires one Home partition"));
        };
        basis.require_applied(database, partition.snapshot().tx_basis())?;
        let history = read.map(crate::snapshot_token::history_identity);
        let admitted = read.map(|read| read.cut().basis).zip(history);
        let token_matches = restored.as_ref().is_some_and(|token| token.names(admitted));
        if attached_connection_step::restored_token_rejected(restored.is_some(), token_matches) {
            return Err(Anomaly::from_code(crate::errors::INVALID_SNAPSHOT_TOKEN, "SQL snapshot token does not match the admitted database cut"));
        }
        if let Some(floor) = basis.await_floor {
            partition.read().require_floor(floor)?;
        }
        let snapshot_token = match (read.zip(history), keyring) {
            (Some((read, history)), Some(keyring))
                if attached_connection_step::caller_issues_snapshot_token(
                    system_reader.is_some(), unrestricted, true, true,
                ) =>
            {
                Some(Self::issue_captured_token(database, basis, held, read, history, principal_binding, keyring)?)
            }
            _ => None,
        };
        self.finalize_captured_admission(
            database, basis, held, authority, principal, system_reader, snapshot, snapshot_token, guard, application_name, cancellation,
        )
    }

    fn select_log_read_at(
        basis: &QueryBasis<QueryCapture<Database>>,
        restored: Option<crate::snapshot_token::SnapshotToken>,
        selector: Option<ReadSelector>,
        time: Timestamp,
    ) -> ReadSelector {
        match (
            attached_connection_step::selector_source_kind(restored.is_some(), selector.is_some()),
            restored,
            selector,
        ) {
            (attached_connection_step::SelectorSourceKind::RestoredToken, Some(token), _) => {
                token.to_selector(basis.await_floor, basis.snapshot_time)
            }
            (attached_connection_step::SelectorSourceKind::ExplicitSelector, _, Some(selector)) => {
                selector.with_floor(basis.await_floor)
            }
            _ => ReadSelector::as_of(time).with_floor(basis.await_floor),
        }
    }

    /// Reads `database` at `basis` through the Multi head its driver serves: the capture `basis` carries, or one this read
    /// opens at the selector derived from `basis` and `linearizable`.
    #[allow(clippy::too_many_arguments)]
    async fn query_admission_in_placement(&self, database: &str, basis: &QueryBasis<QueryCapture<Database>>, caller: QueryCaller<'_>, placement: Option<&Weak<Database>>, selector: Option<ReadSelector>, application_name: Option<&str>, cancellation: &CancellationToken) -> Result<QueryAdmission> {
        let (principal, system_reader) = match caller {
            QueryCaller::Session(principal) => (principal.as_ref(), Some(principal)),
            QueryCaller::Wire(principal) => (principal, None),
        };
        let (held, authority) = self.admit_attached(database, Right::Read, principal, placement, cancellation).await?;
        let principal_binding = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(principal.receipt_namespace().as_bytes());
        let restored = self.restore_resume_token(basis, &authority, &held, &principal_binding)?;
        let build = |snapshot: DatabaseSnapshot, read: Option<&HeldRead>, guard| {
            self.build_captured_admission(
                database, basis, &held, &authority, principal, system_reader, &principal_binding,
                restored, snapshot, read, guard, application_name, cancellation,
            )
        };
        let delivery = |inflight| {
            Arc::new(crate::serving::HeldQueryDelivery::new(
                self.monotonic(), Arc::clone(self.catalog()), &held, inflight,
            )) as Arc<dyn rtdb_query::QueryDeliveryGuard>
        };
        crate::open_captured_context(
            &held, held.storage(), basis.capture.as_ref(),
            || async {
                let time = basis.snapshot_time.unwrap_or(basis.current_time.as_micros()?);
                let at = Self::select_log_read_at(basis, restored, selector, time);
                open_log_sql(&held, at, time, cancellation).await
            },
            build, delivery, || lost_placement(database),
        ).await
    }

    /// Has `database`'s writer decide `operations`, resolved at one linearizable read of it, or as `open` resolved them
    /// ([`crate::connection::submit_placed_write`]), under the transaction's client `key` or, without one, a key minted
    /// for this call, resubmitting within `min(statement_timeout, the key's horizon)` (Pass N §3.1).
    #[allow(clippy::too_many_arguments)]
    async fn submit(&self, database: &str, operations: SessionWrites<Vec<TxOp>>, mut options: SubmitOptions, open: Option<OpenWrite>, commit: CommitKey, principal: &Principal, placement: Option<&Weak<Database>>, cancellation: &CancellationToken) -> std::result::Result<SubmittedTx, WriteEnd> {
        let monotonic = self.monotonic();
        let started = monotonic.now();
        let sampled = monotonic.now();
        let now = self.now();
        let key = SubmissionKey::for_commit(commit.key, now, commit.statement_timeout);
        self.require_writable().map_err(|error| key.unasked(error))?;
        let needed = session_rights(operations.row_use(|writes| self.row_use(writes)).map_err(|error| key.unasked(error))?);
        let operations = operations.into_inner();
        let namespace = principal.receipt_namespace().into_bytes();
        options.user = principal.user_id().map(str::to_owned);
        options.default_tz = rtdb_lang::normalize_timezone(&options.default_tz).map_err(|error| key.unasked(error))?;
        if let Some(original) = self.original_outcome(&key, (operations.as_slice(), &options), database, needed, principal, placement, cancellation).await? {
            return Ok(original);
        }
        // The bind can wait, so the write's one Permit is minted after it.
        let admission = self.admit_write(database, needed, principal, placement, cancellation).await.map_err(|error| key.unasked(error))?;
        let visibility = principal.decision_visibility(database);
        let admitted = crate::admission::write_provenance(principal, database, admission).map_err(|error| key.unasked(error))?;
        let database = self.writable_database(database, placement).map_err(|error| key.unasked(error))?;
        let submitting = Submitting::new(key, now, commit.statement_timeout, sampled);
        let ordered = monotonic.now();
        let clocks = SubmitClocks { wall: self.clock().as_ref(), monotonic: monotonic.as_ref() };
        let result = crate::connection::submit_placed_write(&database, operations, options, open, visibility, admitted, namespace, submitting, clocks, || self.now(), cancellation).await?;
        tracing::debug!(target: "rtdb::session::commit",
            admission_us = ordered.saturating_duration_since(started).as_micros() as u64,
            submit_us = monotonic.now().saturating_duration_since(ordered).as_micros() as u64);
        Ok(SubmittedTx { database: DatabaseId(database.database_id()), result })
    }

    /// Bind-then-admit for a client key: its original birth is fixed in Control before the writer can admit anything
    /// under it, so a commit retried after the attached name was rebound is answered from the original birth (its
    /// receipt, `RetryBirthRebound` on a complete miss, which is definite only where that birth has ended, or `RetryHistoryLost` on a miss after a declared loss) or left indeterminate, and never decided afresh at the new
    /// birth. A minted session key lives in one commit call on one attachment, which a rebind ends, so it is not bound.
    /// A node outside a cell has no bindings. Only a principal admitted to the whole write binds a key.
    /// While Control does not answer, `commit` is answered only from the named database's own receipt of it.
    #[allow(clippy::too_many_arguments)]
    async fn original_outcome(&self, key: &SubmissionKey, commit: (&[TxOp], &SubmitOptions), database: &str, needed: RightSet, principal: &Principal, placement: Option<&Weak<Database>>, cancellation: &CancellationToken) -> std::result::Result<Option<SubmittedTx>, WriteEnd> {
        let (SubmissionKey::Client(_), Some(births)) = (key, self.key_births()) else { return Ok(None) };
        self.admit_write(database, needed, principal, placement, cancellation).await.map_err(|error| key.unasked(error))?;
        let database = self.writable_database(database, placement).map_err(|error| key.unasked(error))?;
        let ledger_key = key.ledger_key();
        let origin = births.bind(principal, &ledger_key, database.database_id(), None).await.map_err(|error| key.unasked(error))?;
        let decided_at = match origin {
            KeyOrigin::Current | KeyOrigin::Unbound => return Ok(None),
            KeyOrigin::Rebound { original } => original,
            KeyOrigin::Unanswered => DatabaseId(database.database_id()),
        };
        let namespace = principal.receipt_namespace().into_bytes();
        let recorded = crate::connection::recorded_commit(&database, commit.0, commit.1, &ledger_key, namespace, cancellation);
        let Some(receipt) = settle_origin(origin, births.as_ref(), principal, &ledger_key, recorded).await? else { return Ok(None) };
        let result = crate::connection::receipt_result(receipt, self.memory())?;
        Ok(Some(SubmittedTx { database: decided_at, result }))
    }

    /// What was decided under `key`, which it leaves unbound. A refusal says whether the key is open, and one without doubt says
    /// that the database the key was first used at has ended without a receipt.
    async fn look_key_up(&self, key: ClientKey, database: &str, principal: &Principal, placement: Option<&Weak<Database>>, cancellation: &CancellationToken) -> std::result::Result<Option<TransactionResult>, WriteEnd> {
        let key = SubmissionKey::Client(key);
        self.admit_write(database, open_session_rights(), principal, placement, cancellation).await.map_err(|error| key.unasked(error))?;
        let database = self.writable_database(database, placement).map_err(|error| key.unasked(error))?;
        let (ledger_key, namespace) = (key.ledger_key(), principal.receipt_namespace().into_bytes());
        let writer = database.serving().write();
        let own = || writer.tx_status_at(&ledger_key, namespace, rtdb_value::id::Place::Home, cancellation);
        let elsewhere = match self.key_births() {
            Some(births) => {
                let origin = births.resolve(principal, &ledger_key, database.database_id(), None).await.map_err(|error| key.unasked(error))?;
                let recorded = async { crate::key_births::own_receipt(own().await?, database.database_id()) };
                settle_origin(origin, births.as_ref(), principal, &ledger_key, recorded).await?
            }
            None => None,
        };
        let receipt = match (attached_connection_step::lookup_receipt_source(elsewhere.is_some()), elsewhere) {
            (attached_connection_step::LookupReceiptSource::Elsewhere, Some(receipt)) => Some(receipt),
            _ => rtdb_tx::transact::optional_receipt(own().await).map_err(|error| key.unasked(error))?,
        };
        Ok(receipt.map(|receipt| crate::connection::receipt_result(receipt, self.memory())).transpose()?)
    }

    fn row_use(&self, operations: &[TxOp]) -> Result<RowUse> {
        operations.iter().try_fold(RowUse::default(), |used, operation| {
            let next = match operation {
                TxOp::EraseDocs { .. } => RowUse { erases: true, ..RowUse::default() },
                TxOp::Sql { sql, .. } => rtdb_sql::parse_syntax_in(sql, self.memory())?.row_use(),
                TxOp::PatchDocs { .. } | TxOp::WriteArrowDocs { write: ArrowDocumentWrite::Patch, .. } =>
                    RowUse { writes: true, reads: true, ..RowUse::default() },
                TxOp::InsertDocs { .. } | TxOp::PutDocs { .. } | TxOp::PutArrowDocs { .. } | TxOp::DeleteDocs { .. }
                | TxOp::WriteArrowDocs { write: ArrowDocumentWrite::Put | ArrowDocumentWrite::Insert, .. } =>
                    RowUse { writes: true, ..RowUse::default() },
            };
            Ok(used.and(next))
        })
    }

    /// The one Permit for every right of a session's write. An erase also needs authority over the whole database.
    async fn admit_write(&self, database: &str, needed: RightSet, principal: &Principal, placement: Option<&Weak<Database>>, cancellation: &CancellationToken) -> Result<DatabaseAdmission> {
        if needed.contains(Right::Erase) { principal.require_erasure(database)?; }
        let (_, admission) = self.admit_attached(database, needed, principal, placement, cancellation).await?;
        Ok(admission)
    }

    /// Opens a read-write transaction on `database` at a tracked read of it ([`OpenWrite`]).
    async fn open_write(&self, database: &str, mut options: SubmitOptions, mode: WriteReadMode, principal: &Principal, placement: Option<&Weak<Database>>, cancellation: &CancellationToken) -> Result<OpenWrite> {
        self.require_writable()?;
        self.admit_write(database, open_session_rights(), principal, placement, cancellation).await?;
        let visibility = principal.decision_visibility(database);
        let database = self.writable_database(database, placement)?;
        options.user = principal.user_id().map(str::to_owned);
        options.default_tz = rtdb_lang::normalize_timezone(&options.default_tz)?;
        crate::connection::open_placed_write(&database, options, visibility, self.now(), mode, self.monotonic(), cancellation).await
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
    placement: AttachedSession<Database, AttachmentGeneration>,
    memory: Arc<MemoryBudget>,
}

impl SessionPlacement {
    pub(crate) fn open(node: Node, database: String, identity: Arc<Principal>) -> Result<Session> {
        let service = Self::admitted(node, database.clone(), identity)?;
        Session::new(Arc::clone(&service), database, service.node.default_timezone(), service.node.default_statement_timeout(), service.node.cancellation())
    }

    fn admitted(node: Node, database: String, identity: Arc<Principal>) -> Result<Arc<Self>> {
        node.ensure_open()?;
        authorize_database_request(&identity, &database, Right::Read, node.now())?;
        let local = node.catalog().database(&database).map_err(|_| catalog_not_admitted())?;
        node.authorize_attachment(&local, Right::Read, &identity)?;
        let placement = AttachedSession::new(&local, local.attachment_generation());
        let memory = Arc::clone(node.memory());
        Ok(Arc::new(Self { node, identity, database, placement, memory }))
    }

    pub(crate) fn rebind(&self, database: &str) -> Result<Arc<Self>> {
        Self::admitted(self.node.clone(), database.to_owned(), Arc::clone(&self.identity))
    }

    fn placement(&self) -> Weak<Database> {
        self.placement.attachment(self.node.catalog().database(&self.database).ok(), |current, token| current.attachment_generation().continues(token))
    }

    fn database(&self) -> Result<Arc<Database>> {
        self.node.attached_database(&self.database, Some(&self.placement()))
    }

    pub(crate) fn database_id(&self) -> Result<[u8; 16]> {
        self.database().map(|database| database.database_id())
    }

    /// Refuses a write the principal's grant or capability cannot make on the session's database, as its submit would.
    pub(crate) fn authorize_write(&self) -> Result<()> {
        self.node.require_writable()?;
        self.database()?.require_writable()?;
        authorize_database_request(&self.identity, &self.database, Right::Write, self.node.now())?;
        self.node.authorize_attachment(&*self.database()?, Right::Write, &self.identity).map(|_| ())
    }

    pub(crate) fn require_writable(&self) -> Result<()> {
        self.node.require_writable()?;
        self.database()?.require_writable()
    }

    pub(crate) async fn query_admission_at_cut(&self, database: &str, basis: &QueryBasis<QueryCapture<Database>>, selector: Option<ReadSelector>,
        application_name: &str, cancellation: &CancellationToken,
    ) -> Result<QueryAdmission> {
        self.while_placed(database, || self.query_admission_on_attachment(database, basis, selector, application_name, cancellation)).await
    }

    async fn while_placed<T, F: Future<Output = Result<T>>>(&self, database: &str, read: impl FnMut() -> F) -> Result<T> {
        self.placement.while_placed(
            tokio::time::Instant::from_std(self.node.monotonic().now().into_std()), read,
            |deadline| self.wait_for_admitted_reopen(database, deadline),
            |token| self.node.catalog().database(database).is_ok_and(|current| {
                let continues = current.attachment_generation().continues(token);
                let authorized = continues && self.node.authorize_attachment(&current, Right::Read, &self.identity).is_ok();
                attached_connection_step::reopen_continues_admitted(continues, authorized)
            }),
        ).await
    }

    async fn wait_for_admitted_reopen(&self, database: &str, deadline: tokio::time::Instant) -> bool {
        // The token came from the exact attachment this principal was admitted to at session open.
        // Only a same-writer roll can continue it, so its immutable birth, pool, and tenant facts still apply.
        let token = self.placement.token();
        let catalog = self.node.catalog();
        if database != self.database || !catalog.reopens(database, token) { return false; }
        let wait = tokio::time::timeout_at(deadline, async {
            if self.identity.revalidate(self.node.now()).await.is_err()
                || authorize_database_request(&self.identity, database, Right::Read, self.node.now()).is_err()
            {
                return false;
            }
            catalog.reopen_settled(database, token, deadline).await
        });
        self.node.cancellation().run_until_cancelled(wait).await.is_some_and(|result| result.unwrap_or(false))
    }

    async fn query_admission_on_attachment(&self, database: &str, basis: &QueryBasis<QueryCapture<Database>>, selector: Option<ReadSelector>,
        application_name: &str, cancellation: &CancellationToken,
    ) -> Result<QueryAdmission> {
        self.node.query_admission_in_placement(database, basis, QueryCaller::Session(&self.identity), Some(&self.placement()), selector, Some(application_name), cancellation).await
    }

    async fn fresh_snapshot_basis_once(&self, default_sql_clock: Option<rtdb_value::instant_text::Instant>, cancellation: &CancellationToken)
        -> Result<(TimeBasis, Option<QueryCapture<Database>>)>
    {
        self.node.ensure_open()?;
        let database = self.database()?;
        let Some(clock) = default_sql_clock else { return Ok((self.snapshot_basis()?, None)) };
        let (attachment, _) = self.node.admit_attached(&self.database, Right::Read, self.identity.as_ref(), Some(&Arc::downgrade(&database)), cancellation).await?;
        let capture = open_log_sql(&attachment, ReadSelector::linearizable(), clock.as_micros()?, cancellation).await?;
        self.node.attached_database(&self.database, Some(&capture.attachment))?;
        Ok((TimeBasis::default(), Some(QueryCapture::Log(Arc::new(capture)))))
    }

    async fn fresh_prepare_basis_once(
        &self, default_sql_clock: Option<rtdb_value::instant_text::Instant>, await_floor: Option<Basis>, cancellation: &CancellationToken,
    ) -> Result<(TimeBasis, Option<QueryCapture<Database>>)> {
        self.node.ensure_open()?;
        let database = self.database()?;
        let Some(clock) = default_sql_clock else { return Ok((self.snapshot_basis()?, None)) };
        let (attachment, _) = self.node.admit_attached(&self.database, Right::Read, self.identity.as_ref(), Some(&Arc::downgrade(&database)), cancellation).await?;
        let at = ReadSelector::linearizable().with_floor(await_floor);
        let capture = open_log_sql(&attachment, at, clock.as_micros()?, cancellation).await?;
        self.node.attached_database(&self.database, Some(&capture.attachment))?;
        Ok((TimeBasis::default(), Some(QueryCapture::Log(Arc::new(capture)))))
    }
}

/// The reads a session's statements take.
impl SessionPlacement {
    pub(crate) async fn reopen_settled(&self, database: &str) {
        let deadline = tokio::time::Instant::from_std(self.node.monotonic().now().saturating_add(crate::connection::REOPEN_WAIT).into_std());
        self.wait_for_admitted_reopen(database, deadline).await;
    }

    pub(crate) fn shared_plans(&self) -> &Arc<crate::SharedPlans> { self.node.shared_plans() }

    pub(crate) async fn inspection_context(&self, database: &str, basis: &QueryBasis<QueryCapture<Database>>, application_name: &str, cancellation: &CancellationToken) -> Result<Arc<QueryContext>> {
        let linearizable = attached_connection_step::inspection_is_linearizable(basis.capture.is_some(), basis.resume_token.is_some());
        self.query_admission_at_cut(database, basis, linearizable.then(ReadSelector::linearizable), application_name, cancellation).await?.open(Default::default())
    }

    pub(crate) fn visible_databases(&self) -> Result<BTreeMap<String, Arc<Database>>> {
        Ok(BTreeMap::from([(self.database.clone(), self.database()?)]))
    }

    pub(crate) fn require_progress_authority(&self) -> Result<()> {
        rtdb_auth::require_unrestricted_read(&self.identity.reader_scope(&self.database))
    }

    fn classify_await_database(&self, name: &str) -> (Option<Arc<Database>>, Named) {
        let database = self.node.catalog().database(name).ok();
        let same_session = name == self.database;
        let read_auth = database.as_ref().is_some_and(|held| {
            !same_session && self.node.authorize_attachment(held, Right::Read, &self.identity).is_ok()
        });
        let named = match attached_connection_step::await_token_db_visibility(database.is_some(), same_session, read_auth) {
            attached_connection_step::AwaitDbVisibility::Absent => Named::Absent,
            attached_connection_step::AwaitDbVisibility::Readable => Named::Readable,
            attached_connection_step::AwaitDbVisibility::Hidden => Named::Hidden,
        };
        (database, named)
    }

    /// The read floor an await token names, keyed by database identity (Pass N §3.4): each database the node holds,
    /// at the highest transaction the token awaits in it. A database that the node does not hold carries no floor, and nor
    /// does one that the principal may not read: `SHOW AWAIT_TOKEN` would tell them that it is here.
    pub(crate) fn decode_await_token(&self, token: &str) -> Result<ReadFloor> {
        self.require_progress_authority()?;
        let mut floor = ReadFloor::default();
        for (name, ids) in decode_tx_basis(token)?.databases {
            let (database, named) = self.classify_await_database(&name);
            match (floor_named(named, ids.iter().max().map(|id| id.0)), database) {
                (FloorNamed::Skipped, _) | (_, None) => {}
                (FloorNamed::BeforeLog, _) => return Err(Anomaly::from_code(crate::errors::INVALID_AWAIT_TOKEN, "An await token names a transaction before the log")),
                (FloorNamed::At(version), Some(database)) => floor.advance(Basis::new(database.database_id(), version)),
            }
        }
        Ok(floor)
    }

    /// The await token a restored read floor names: each floor under the name its database is attached by here.
    pub(crate) fn encode_await_token(&self, floor: &ReadFloor) -> Result<Option<String>> {
        self.require_progress_authority()?;
        let empty = floor.is_empty();
        if empty { return Ok(None) }
        let attached = self.node.catalog().open_database_map();
        let mut basis = TxBasis::default();
        for (name, database) in attached.iter() {
            if let Some(cut) = floor.basis_for(&database.database_id()) {
                let id = cut.version().tx_id().ok_or_else(|| Anomaly::from_code(crate::errors::INVALID_READ_FLOOR, "A read floor names a position past the log"))?;
                basis.databases.insert(name.clone(), vec![id]);
            }
        }
        Ok(attached_connection_step::encoded_await_token_present(empty, basis.databases.len()).then(|| encode_tx_basis(&basis)))
    }

}

/// The clocks, admission and writes a session's settings and transaction take.
impl SessionPlacement {
    pub(crate) fn memory(&self) -> &Arc<MemoryBudget> { &self.memory }
    pub(crate) fn execution_observer(&self) -> Option<Arc<dyn rtdb_observe::ExecutionObserver>> { self.node.execution_observer() }
    pub(crate) fn entropy(&self) -> Option<Arc<dyn logkeeper_contract::effects::Entropy>> { self.node.entropy() }
    pub(crate) fn monotonic(&self) -> Arc<dyn logkeeper_contract::effects::Monotonic> { self.node.monotonic() }
    pub(crate) fn user(&self) -> Option<&str> { self.identity.user_id() }
    pub(crate) fn check_open(&self) -> Result<()> {
        self.node.ensure_open()?;
        // A reopen of the session's own placement leaves it open only while the slot is vacant for that reopen:
        // once any non-continuing attachment occupies `self.database`, the earlier tenure has ended.
        let attached = self.database();
        let catalog_absent = attached.is_err() && self.node.catalog().database(&self.database).is_err();
        let reopens = catalog_absent && self.node.catalog().reopens(&self.database, self.placement.token());
        if attached_connection_step::check_open_vacant_reopen(attached.is_ok(), catalog_absent, reopens) {
            Ok(())
        } else {
            attached.map(drop)
        }
    }
    pub(crate) async fn revalidate(&self) -> Result<()> { self.check_open()?; self.identity.revalidate(self.node.now()).await }

    /// The release of one answer page of the session's database, under the principal's current Read admission of its
    /// own placement, waiting across a same-tenure reopen as [`crate::serving::HeldQueryDelivery`] does.
    pub(crate) async fn answer_release(&self, cancellation: &CancellationToken) -> Result<AnswerRelease> {
        self.while_placed(&self.database, || async {
            let (local, admission) = self.node.admit_attached(&self.database, Right::Read, &self.identity, Some(&self.placement()), cancellation).await?;
            admission.release_page(&self.identity, &local, &self.node)
        }).await
    }

    pub(crate) async fn admit_retained_statement(&self, read: &crate::StatementRead, cancellation: &CancellationToken) -> Result<AnswerRelease> {
        self.revalidate().await?;
        self.node.admit_retained_statement(read, &self.identity, cancellation).await
    }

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

    pub(crate) async fn fresh_prepare_basis(
        &self, default_sql_clock: Option<rtdb_value::instant_text::Instant>, await_floor: Option<Basis>, cancellation: &CancellationToken,
    ) -> Result<(TimeBasis, Option<QueryCapture<Database>>)> {
        self.while_placed(&self.database, || self.fresh_prepare_basis_once(default_sql_clock, await_floor, cancellation)).await
    }

    /// A fresh read of a writer-decided database confirms its writer's head, which holds every write it acknowledged.
    pub(crate) fn placed_floor(&self, floor: &ReadFloor) -> Result<Option<Basis>> {
        Ok(floor.basis_for(&self.database()?.database_id()))
    }

    /// Refuses `floor` with the restore that undid it, where the applied head of the session's database shows one.
    pub(crate) async fn check_floor_kept(&self, floor: &ReadFloor, cancellation: &CancellationToken) -> Result<()> {
        let database = self.database()?;
        let Some(floor) = floor.basis_for(&database.database_id()) else { return Ok(()) };
        let head = database.serving().query().applied_head(cancellation).await?;
        head.undone_floor(floor.position()).map_or(Ok(()), Err)
    }

    pub(crate) fn admit_await_floor(&self, floor: Option<&ReadFloor>) -> Result<()> {
        if floor.is_some() { self.database()?; }
        Ok(())
    }
    pub(crate) fn check_submission_basis(&self, database: &str, floor: Option<&ReadFloor>) -> Result<()> {
        if attached_connection_step::submission_basis_checks_attachment(floor.is_some(), database == self.database) {
            self.node.attached_database(database, Some(&self.placement()))?;
        }
        Ok(())
    }
    pub(crate) async fn submit_scheduled(&self, database: &str, operations: SessionWrites<Vec<TxOp>>, options: SubmitOptions, commit: CommitKey, cancellation: &CancellationToken) -> std::result::Result<SubmittedTx, WriteEnd> {
        let placement = match attached_connection_step::scheduled_placement_mode(database == self.database) {
            attached_connection_step::ScheduledPlacementMode::SessionOwn => self.placement(),
            attached_connection_step::ScheduledPlacementMode::AdmitTarget => {
                let (target, _) = self.node.admit_attached(database, Right::Write, &self.identity, None, cancellation).await
                    .map_err(|error| WriteEnd::before(error, unasked(commit.key.is_some())))?;
                Arc::downgrade(&target)
            }
        };
        self.node.submit(database, operations, options, None, commit, self.identity.as_ref(), Some(&placement), cancellation).await
    }
    pub(crate) async fn open_transaction(&self, database: &str, options: SubmitOptions, mode: WriteReadMode, cancellation: &CancellationToken) -> Result<OpenWrite> {
        self.node.open_write(database, options, mode, self.identity.as_ref(), Some(&self.placement()), cancellation).await
    }

    pub(crate) async fn look_key_up(&self, database: &str, key: ClientKey, cancellation: &CancellationToken) -> std::result::Result<Option<TransactionResult>, WriteEnd> {
        self.node.look_key_up(key, database, self.identity.as_ref(), Some(&self.placement()), cancellation).await
    }

    pub(crate) async fn admit_staged_erasure(&self, database: &str, operation: &SessionWrites<TxOp>, cancellation: &CancellationToken) -> Result<()> {
        if operation.row_use(|write| self.node.row_use(std::slice::from_ref(write)))?.erases {
            self.node.admit_write(database, Right::Erase.into(), &self.identity, Some(&self.placement()), cancellation).await?;
        }
        Ok(())
    }
    pub(crate) async fn commit_transaction(&self, database: &str, open: OpenWrite, operations: SessionWrites<Vec<TxOp>>, options: SubmitOptions, commit: CommitKey, cancellation: &CancellationToken) -> std::result::Result<SubmittedTx, WriteEnd> {
        self.node.submit(database, operations, options, Some(open), commit, self.identity.as_ref(), Some(&self.placement()), cancellation).await
    }
}

async fn open_log_sql(
    attachment: &Arc<Database>, at: ReadSelector, now: Timestamp, cancellation: &CancellationToken,
) -> Result<LogQueryCapture<Database>> {
    let read = attachment.serving().query().admit(at, now, cancellation).await.map_err(|error| {
        if attached_connection_step::log_sql_lost_placement(
            at.is_linearizable(),
            error.is(&rtdb_value::error::Kind::Route(rtdb_value::error::RouteRefusal::NoWriter)),
        ) {
            lost_placement(attachment.name())
        } else {
            error
        }
    })?;
    Ok(LogQueryCapture { attachment: Arc::downgrade(attachment), read })
}

fn lost_placement(database: &str) -> Anomaly { rtdb_database::attached::not_held(database) }

fn cancelled() -> Anomaly { Anomaly::from_code(rtdb_database::errors::OPERATION_CANCELLED, "Operation was cancelled") }
