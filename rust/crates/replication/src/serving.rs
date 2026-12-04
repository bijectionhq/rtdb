use std::{collections::{BTreeMap, BTreeSet, VecDeque}, sync::Arc};

use bytes::{Buf, BufMut, Bytes, BytesMut};
use rtdb_columnar::MemoryBudget;
use rtdb_crypt::{DataKey, KeyService, ServiceGeneration, tokens::VerifiedClaims};
use rtdb_format::{envelope::{SourceBody, SourceMessage}, log::proto};
use rtdb_index::{Snapshot, StagedWrite, catalog::{Admission, BoundedCatalog}, fold_meta::RestoreMark};
use rtdb_query::{prefetch, projected_basis};
use rtdb_storage::cache::BufferPool;
use rtdb_tx::transact::{
    COUNT_RANGE_CONSTRAINT, Cut, Decision, Erasure, FoldMeta, Frame, FundingInput, GROUPED_COUNT_CONSTRAINT, HeadState, LINEARIZABLE,
    Lookup, RELATIVE_VALID_TIME, ROW_CUSTODY, ReadKey, ReadSet, Receipt, Resolved, ScopedTransact, TIMED_TRANSACT,
    TRANSACT_REQUIRES, Transact, TransactPipeline, TransactState, TransactionRecord, TrustedCustodyCommand,
};
use rtdb_types::{Anomaly, AnomalyCategory, Result, SourcePosition, Timestamp, kernel::Pos, rtdb_v1::{At, Basis, LabelScope, QUERY_WRITTEN_BASIS}};
use parking_lot::Mutex as ReplyLock;
use serde::{Deserialize, Serialize};
use tokio::sync::{oneshot, watch};
use tokio_util::sync::CancellationToken;

use crate::ReplicationHandle;
use crate::sequencer::Reservation;

mod change_files;
mod source;
use source::SourceAuthority;
pub use change_files::CHANGE_FEED_COMPACTED;
pub(crate) use source::SourceRequest;

const MAX_IN_FLIGHT: usize = 64;
const MAX_CHANGED_BATCHES: usize = 4096;
pub(crate) const TERMINAL_FRAME: u8 = 2;
pub(crate) const SOURCE_DECISION_FRAME: u8 = 3;
pub(crate) const SOURCE_REPLY_FRAME: u8 = 4;
pub(crate) const FUNDED_DECISION_FRAME: u8 = 10;
const TERMINAL_HEADER_BYTES: usize = 9;
const SOURCE_DECISION_HEADER_BYTES: usize = TERMINAL_HEADER_BYTES + 8;
const MAX_SOURCE_REPLIES: usize = 4096;

pub const NATIVE_WRITE_FEATURES: &[&str] = &[
    "query", "query.track", "query.page", "query.linearizable", QUERY_WRITTEN_BASIS, LINEARIZABLE,
    "changes", "changes.progress-only", "transact", TRANSACT_REQUIRES, RELATIVE_VALID_TIME, TIMED_TRANSACT, COUNT_RANGE_CONSTRAINT, GROUPED_COUNT_CONSTRAINT, "row-visibility", "tx-status", "sql.history",
    "sql.search", "sql.search-table", "sql.nearest-table", "sql.cosine-distance",
    rtdb_types::rtdb_v1::CLEAR_RANK_INPUT,
    rtdb_types::rtdb_v1::RANKED_ARTEFACT_READINESS,
    rtdb_types::rtdb_v1::RANKED_INDEX_DECLARATIONS,
];
pub const NATIVE_READ_FEATURES: &[&str] = &[
    "query", "query.track", "query.page", "query.linearizable", QUERY_WRITTEN_BASIS,
    "changes", "changes.progress-only", "tx-status", "sql.history",
    "sql.search", "sql.search-table", "sql.nearest-table", "sql.cosine-distance",
    rtdb_types::rtdb_v1::CLEAR_RANK_INPUT,
    rtdb_types::rtdb_v1::RANKED_ARTEFACT_READINESS,
];
const SCOPED_FEATURES: &[&str] = &[LINEARIZABLE, TRANSACT_REQUIRES, TIMED_TRANSACT, "row-visibility"];

#[derive(Clone, Serialize, Deserialize)]
pub struct NativeServingScope {
    pub labels: LabelScope,
    pub receipt_namespace: [u8; 32],
}

impl NativeServingScope {
    fn authority(&self) -> ScopedTransact<'_> {
        ScopedTransact { labels: &self.labels, receipt_namespace: self.receipt_namespace }
    }
}

pub(crate) struct NativeRequest<C = VerifiedClaims> {
    pub(crate) transaction: Transact,
    pub(crate) funding: Option<FundingInput>,
    claims: C,
    scope: Option<NativeServingScope>,
}

pub(crate) enum ReceiptLookup {
    Status(Option<NativeServingScope>),
    ExactRequest { scope: Option<NativeServingScope>, fingerprint: [u8; 32] },
    InstalledCustody(Basis),
}

#[derive(Clone)]
pub struct NativeServingAuthority {
    pub database_id: [u8; 16],
    pub checkpoints: Option<NativeCheckpointAuthority>,
    /// The key service that seals source admissions where no checkpoint generation is configured, so no admission
    /// secret is ever stored.
    pub admission: Arc<dyn KeyService>,
}

/// The generation of the database's own domain that source admissions are sealed under without a checkpoint one.
const SOURCE_ADMISSION_GENERATION: u64 = 1;

/// The domain-scoped generation an `RootPublish` names and the service that holds it.
#[derive(Clone)]
pub struct NativeCheckpointAuthority {
    pub keys: Arc<dyn KeyService>,
    pub generation: ServiceGeneration,
}

impl NativeServingAuthority {
    /// The generation source admissions are sealed under: the checkpoints', or else [`SOURCE_ADMISSION_GENERATION`] of
    /// the database's own domain in `admission`.
    pub(crate) fn source_admission(&self) -> NativeCheckpointAuthority {
        self.checkpoints.clone().unwrap_or_else(|| NativeCheckpointAuthority {
            keys: Arc::clone(&self.admission),
            generation: ServiceGeneration {
                domain: rtdb_storage::reclaim::names::legacy_database_id(uuid::Uuid::from_bytes(self.database_id)),
                generation: SOURCE_ADMISSION_GENERATION,
            },
        })
    }

    pub async fn check_checkpoint_generation(&self, generation: u64) -> Result<()> {
        let checkpoints = self.checkpoints.as_ref().ok_or_else(unavailable)?;
        let name = ServiceGeneration {
            generation,
            ..checkpoints.generation
        };
        checkpoints
            .keys
            .wrap(name, &DataKey::new([0; 32]), b"rtdb/checkpoint-readiness")
            .await
            .map(drop)
            .map_err(|error| {
                if error.code == "rtdb.crypt/generation-destroyed" {
                    rtdb_crypt::erased_under_view()
                } else {
                    error
                }
            })
    }
}

/// The `rtdb$batches` rows one read from the files may hold.
const CHANGE_FILE_BYTES: u64 = 32 << 20;

/// One applied native decision, for change feeds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ChangedBatch {
    pub cut: Cut,
    pub previous: Cut,
}

/// One read of the change feed from the files: the restore marker its cursor crosses, reported ahead of its batches,
/// the position it read through, and the batches it read.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FileChanges {
    pub restored: Option<RestoreMark>,
    pub through: Pos,
    pub batches: Vec<ChangedBatch>,
}

#[derive(Clone)]
pub struct NativeServingView {
    pub head: HeadState,
    pub batches: Arc<VecDeque<ChangedBatch>>,
    /// The oldest cut `batches` still covers.
    pub floor: Basis,
    pub key_generation: Option<u64>,
}

#[derive(Clone)]
pub struct NativeServingHandle {
    pub(crate) replication: ReplicationHandle,
    pub(crate) view: watch::Receiver<NativeServingView>,
    pub(crate) authority: NativeServingAuthority,
    pub(crate) source_authority: Arc<SourceAuthority>,
    pub(crate) source_replies: Arc<SourceReplies>,
    pub(crate) funded_record_limit: Option<usize>,
    pub(crate) storage: Arc<BufferPool>,
    pub(crate) memory: Arc<MemoryBudget>,
}

impl NativeServingHandle {
    /// The batches of `(from, to]` from the flushed files, for a change-feed cursor older than the log's trim floor,
    /// read through no further than the next restore's position.
    /// Refuses `rtdb/change-feed-compacted` only when `from` is below the history floor.
    pub fn changes_from_files(&self, from: Pos, to: Pos) -> impl std::future::Future<Output = Result<FileChanges>> + Send + 'static {
        let head = self.view.borrow().head.clone();
        change_files::changes(head, Arc::clone(&self.storage), Arc::clone(&self.memory), from, to, CHANGE_FILE_BYTES)
    }

    pub fn supports_funded_transact(&self) -> bool {
        self.funded_record_limit.is_some()
            && matches!(self.replication.watch_status().borrow().role, crate::Role::Leading(_))
    }

    pub fn supports_funded_appointment(&self) -> bool {
        self.funded_record_limit.is_some_and(|limit| limit > 0) && self.supports_funded_transact()
    }

    pub async fn transact_funded(
        &self, transaction: Transact, claims: VerifiedClaims, scope: Option<NativeServingScope>,
        funding: FundingInput, cancellation: &CancellationToken,
    ) -> Result<Receipt> {
        if funding.is_appointment() && !self.supports_funded_appointment() {
            return Err(rtdb_tx::transact::appointment_unavailable());
        }
        if !self.supports_funded_transact() { return Err(rtdb_tx::transact::funding_unsupported()); }
        let request = NativeRequest { transaction, claims, scope: scope.clone(), funding: Some(funding) };
        let bytes = cancellation.run_until_cancelled(self.source_authority.seal(request)).await
            .ok_or_else(interrupted)??;
        self.submit_admitted(bytes, scope, cancellation).await
    }

    pub fn authority(&self) -> &NativeServingAuthority { &self.authority }
    pub fn supports_row_custody(&self) -> bool { self.authority.checkpoints.is_some() }
    pub fn supports_ranked_catalog(&self) -> bool { true }

    /// The head snapshot, when `cut` is the selected view's head: there is one head and no per-cut snapshot.
    pub fn ranked_catalog(&self, selected: &NativeServingView, cut: Cut) -> Option<Snapshot> {
        (selected.head.cut() == cut).then(|| selected.head.snapshot.clone())
    }

    pub async fn check_read_generation(&self, generation: u64) -> Result<()> {
        self.authority.check_checkpoint_generation(generation).await
    }

    pub async fn view(&self, at: At, cancellation: &CancellationToken) -> Result<NativeServingView> {
        if at == At::Linearizable {
            self.replication.serving_barrier(cancellation).await?;
        }
        let mut view = self.view.clone();
        view.has_changed().map_err(|_| unavailable())?;
        if let At::AtLeast(basis) = at {
            if basis.database_id() != self.authority.database_id { return Err(foreign_basis()); }
            cancellation.run_until_cancelled(view.wait_for(|applied| applied.head.cut().basis >= basis))
                .await.ok_or_else(interrupted)?.map_err(|_| unavailable())?;
        }
        Ok(view.borrow().clone())
    }

    pub async fn after(&self, basis: Basis, cancellation: &CancellationToken) -> Result<()> {
        if basis.database_id() != self.authority.database_id { return Err(foreign_basis()); }
        let mut view = self.view.clone();
        cancellation.run_until_cancelled(view.wait_for(|applied| applied.head.cut().basis > basis))
            .await.ok_or_else(interrupted)?.map_err(|_| unavailable())?;
        Ok(())
    }

    pub async fn transact(&self, transaction: Transact, claims: VerifiedClaims, scope: Option<NativeServingScope>, cancellation: &CancellationToken) -> Result<Receipt> {
        let request = NativeRequest { transaction, claims, scope, funding: None };
        if request.is_validation() {
            self.replication.serving_barrier(cancellation).await?;
            return self.replication.serving_validate(request, cancellation).await;
        }
        if let Err(error) = request.check_source_admission(self.supports_row_custody()) {
            if !request.transaction.uses_erasure()
                && let Some(fingerprint) = request.transaction.custody_request_digest
            {
                self.replication.serving_barrier(cancellation).await?;
                return self.replication.serving_status(
                    request.transaction.key, ReceiptLookup::ExactRequest { scope: request.scope, fingerprint }, cancellation,
                ).await.map_err(|status| if status.code == "rtdb/unknown-transaction" { error } else { status });
            }
            return Err(error);
        }
        let scope = request.scope.clone();
        let bytes = cancellation.run_until_cancelled(self.source_authority.seal(request)).await
            .ok_or_else(interrupted)??;
        self.submit_admitted(bytes, scope, cancellation).await
    }

    pub async fn submit_custody_release(&self, command: TrustedCustodyCommand, cancellation: &CancellationToken) -> Result<Receipt> {
        let bytes = cancellation.run_until_cancelled(self.source_authority.seal_release(command)).await
            .ok_or_else(interrupted)??;
        self.submit_admitted(bytes, None, cancellation).await
    }

    async fn submit_admitted(&self, bytes: Bytes, scope: Option<NativeServingScope>, cancellation: &CancellationToken) -> Result<Receipt> {
        let message = SourceMessage::Protobuf(SourceBody::ServingTransact(bytes));
        let position = self.replication.submit_serving_source(&message, cancellation).await?;
        self.replication.await_source(position, cancellation).await.map_err(|error| {
            if error.category == AnomalyCategory::Interrupted { interrupted() } else { error }
        })?;
        let receipt = self.source_replies.get(position).ok_or_else(interrupted)??;
        let head = self.view.borrow().head.clone();
        project_receipt(&head, &self.storage, &self.memory, receipt, scope.as_ref()).await
    }

    pub async fn tx_status(&self, key: Vec<u8>, scope: Option<NativeServingScope>, cancellation: &CancellationToken) -> Result<Receipt> {
        self.replication.serving_barrier(cancellation).await?;
        let receipt = self.replication.serving_status(key, ReceiptLookup::Status(scope.clone()), cancellation).await?;
        let head = self.view.borrow().head.clone();
        project_receipt(&head, &self.storage, &self.memory, receipt, scope.as_ref()).await
    }

    pub async fn original_custody_receipt(&self, key: Vec<u8>, basis: Basis, cancellation: &CancellationToken) -> Result<Receipt> {
        self.replication.serving_barrier(cancellation).await?;
        self.replication.serving_status(key, ReceiptLookup::InstalledCustody(basis), cancellation).await
    }
}

impl<C> NativeRequest<C> {
    /// Prefetches what the funding evidence reads at the durable head, then samples it.
    pub(crate) async fn verify_funding(
        &mut self, serving: &NativeServing, clock: &dyn rtdb_tx::DecisionClock, storage: &Arc<BufferPool>, admission: &mut Admission,
    ) -> Result<()> {
        let Some(funding) = &mut self.funding else { return Ok(()); };
        let scope = self.scope.as_ref().map(NativeServingScope::authority);
        let keys = TransactState::funding_read_keys(&self.transaction, funding, scope.as_ref().map(|scope| scope.receipt_namespace));
        let state = serving.durable();
        let head = state.head();
        let set = prefetch(head, storage, &keys, head.cut(), admission).await?;
        funding.verify(&self.transaction, state, &set, scope, clock).await;
        Ok(())
    }

    fn is_validation(&self) -> bool {
        self.funding.is_none() && self.transaction.validates_only()
    }

    fn check_source_admission(&self, row_custody: bool) -> Result<()> {
        if self.transaction.uses_erasure() && self.scope.is_some() {
            return Err(Anomaly::unsupported("rtdb/erasure-required", "A scoped transaction cannot erase"));
        }
        let row_custody = row_custody && self.scope.is_none();
        if self.transaction.uses_custody() && !self.transaction.is_response_release() && !row_custody {
            return Err(Anomaly::unsupported("rtdb/feature-required", "Default row custody requires a key generation"));
        }
        self.transaction.require_sealed_custody(if row_custody { &[ROW_CUSTODY] } else { &[] })
    }
}

pub(crate) type Completion = oneshot::Sender<Result<Receipt>>;

#[derive(Default)]
pub(crate) struct SourceReplies(ReplyLock<BTreeMap<SourcePosition, Result<Receipt>>>);

impl SourceReplies {
    pub(crate) fn publish(&self, position: SourcePosition, reply: Result<Receipt>) {
        let mut replies = self.0.lock();
        replies.insert(position, reply);
        if replies.len() > MAX_SOURCE_REPLIES { replies.pop_first(); }
    }

    fn get(&self, position: SourcePosition) -> Option<Result<Receipt>> {
        self.0.lock().get(&position).cloned()
    }
}

/// What reading back one serving record yields: the source reply to publish, and the rows the partition absorbs.
pub(crate) struct AppliedRecord {
    pub(crate) reply: Option<(SourcePosition, Result<Receipt>)>,
    pub(crate) staged: Option<Arc<StagedWrite>>,
    /// The fold metadata after a record that published, for the driver's fold to take.
    pub(crate) meta: Option<Arc<FoldMeta>>,
}

/// Native transactions in default mode.
///
/// A reserved terminal position, and whether the original it settles spends a funded offer, whose terminal settles
/// only on a signed stamp drawn after the original is read back.
struct TerminalSlot { at: Reservation, funded: bool }

/// `fold` is every node's read-back state; the leader decides speculatively in `pipeline`, whose durable state
/// follows `fold` through acknowledgements. Both decide over the partition's snapshot, which `rebase` keeps current.
pub(crate) struct NativeServing {
    authority: NativeServingAuthority,
    fold: TransactState,
    pipeline: Option<TransactPipeline>,
    pub(crate) funded_record_limit: Option<usize>,
    pending: BTreeMap<u64, proto::NoOp>,
    /// The position an own timed write reserved for its terminal record, held until the record fills it.
    terminal_slot: Option<TerminalSlot>,
    timed_source: Option<SourcePosition>,
    pending_replies: usize,
    view: watch::Sender<NativeServingView>,
    pub(crate) source_authority: Arc<SourceAuthority>,
    pub(crate) source_replies: Arc<SourceReplies>,
}

impl NativeServing {
    fn source_features<C>(&self, request: &NativeRequest<C>) -> std::borrow::Cow<'static, [&'static str]> {
        use std::borrow::Cow;
        if request.scope.is_some() {
            return Cow::Borrowed(SCOPED_FEATURES);
        }
        if self.authority.checkpoints.is_some()
            && (request.transaction.uses_custody() || request.transaction.require.iter().any(|feature| feature == ROW_CUSTODY))
        {
            return Cow::Owned([NATIVE_WRITE_FEATURES, &[ROW_CUSTODY]].concat());
        }
        Cow::Borrowed(NATIVE_WRITE_FEATURES)
    }

    pub(crate) fn open(authority: NativeServingAuthority, head: HeadState, memory: Arc<MemoryBudget>) -> (Self, watch::Receiver<NativeServingView>) {
        let floor = head.cut().basis;
        let key_generation = authority.checkpoints.as_ref().map(|keys| keys.generation.generation);
        let (view, receiver) = watch::channel(NativeServingView { head: head.clone(), batches: Arc::default(), floor, key_generation });
        let source_authority = Arc::new(SourceAuthority::new(authority.database_id, authority.source_admission(), Arc::clone(&memory)));
        (Self {
            funded_record_limit: None,
            authority, fold: TransactState::new(head, memory), pipeline: None,
            pending: BTreeMap::new(), terminal_slot: None, timed_source: None, pending_replies: 0,
            view, source_authority, source_replies: Arc::default(),
        }, receiver)
    }

    /// The key generation the next `RootPublish` names.
    pub(crate) fn checkpoint_key(&self) -> Option<ServiceGeneration> {
        self.checkpoint_authority().map(|keys| keys.generation)
    }

    pub(crate) fn checkpoint_authority(&self) -> Option<&NativeCheckpointAuthority> {
        self.authority.checkpoints.as_ref()
    }

    pub(crate) fn source_ready(&self) -> bool {
        !self.holds_source() && self.pending.len() + self.pending_replies < MAX_IN_FLIGHT
    }

    pub(crate) fn request_pending<C>(&self, request: &NativeRequest<C>) -> bool {
        self.pipeline.as_ref().is_some_and(|pipeline| {
            pipeline.is_deciding(&request.transaction.key,
                request.transaction.receipt_namespace(request.scope.as_ref().map(|scope| scope.receipt_namespace)))
        })
    }

    pub(crate) fn last_store_reading(&self) -> Option<Timestamp> {
        match &self.pipeline {
            Some(pipeline) => pipeline.last_store_reading(),
            None => self.fold.head().meta.store().last_reading(),
        }
    }

    /// Decides a source request at the speculative head, prefetching what each round reads within `admission`.
    /// Its message goes at `at`, reserved from the term's sequencer; a timed write reserves its terminal position
    /// from `reserve` directly after it, and holds it until [`Self::progress_timed`] fills it.
    pub(crate) async fn decide_source(
        &mut self, at: Reservation, reserve: impl FnOnce() -> Result<Reservation>, source: SourcePosition, now: Timestamp,
        request: Result<SourceRequest>, storage: &Arc<BufferPool>, admission: &mut Admission,
    ) -> Result<(Reservation, proto::NoOp)> {
        if !self.source_ready() { return Err(invalid()); }
        let request = match request {
            Ok(request) => request,
            Err(error) => return Ok((at, self.source_reply(source, Err(error))?)),
        };
        if request.is_validation() { return Ok((at, self.source_reply(source, Err(invalid_source_request()))?)); }
        if let Err(error) = request.check_source_admission(self.authority.checkpoints.is_some()) {
            return Ok((at, self.source_reply(source, Err(error))?));
        }
        if self.request_pending(&request) { return Err(invalid()); }
        let features = self.source_features(&request);
        if self.pipeline.is_none() {
            self.pipeline = Some(TransactPipeline::new(self.fold.clone(), MAX_IN_FLIGHT)?);
        }
        let takes_terminal = match request.funding {
            Some(funding) => funding.takes_terminal(),
            None => request.transaction.takes_terminal(None),
        };
        let terminal = if takes_terminal {
            let terminal = reserve()?;
            if Some(terminal.pos().0) != at.pos().0.checked_add(1) {
                return Err(invalid());
            }
            Some(terminal)
        } else {
            None
        };
        let frame = Frame { position: at.pos().0, terminal: terminal.as_ref().map(|terminal| terminal.pos().0) };
        let limit = self.funded_record_limit;
        let pipeline = self.pipeline.as_mut().expect("initialized serving pipeline");
        let scope = request.scope.as_ref().map(NativeServingScope::authority);
        let decision: Result<Decision> = async {
            let head = pipeline.read_head(&request.transaction)?;
            let keys = pipeline.read_keys(&request.transaction, scope);
            let mut reads = prefetch(&head, storage, &keys, head.cut(), admission).await?;
            loop {
                let decided = match (request.funding, limit) {
                    (Some(input), None | Some(0)) if input.is_appointment() =>
                        Err(rtdb_tx::transact::appointment_unavailable()),
                    (Some(funding), Some(limit)) => pipeline.decide_funded(
                        frame, &request.transaction, &reads, now, &features, &request.claims, scope, funding, limit),
                    (Some(_), None) => Err(rtdb_tx::transact::funding_unsupported()),
                    (None, _) => pipeline.decide_after(frame, &request.transaction, &reads, now, &features, &request.claims, scope),
                }?;
                let Decision::NeedReads(more) = decided else { return Ok(decided); };
                let head = pipeline.read_head(&request.transaction)?;
                reads.merge(prefetch(&head, storage, &more, reads.cut(), admission).await?)?;
            }
        }.await;
        match decision {
            Ok(Decision::Answer(receipt)) => Ok((at, self.source_reply(source, Ok(receipt))?)),
            Ok(Decision::NeedReads(_)) => unreachable!("prefetched until decided"),
            Err(error) if error.is_caller_error()
                || request.funding.is_some() && error.code == "rtdb/window-pending" =>
                Ok((at, self.source_reply(source, Err(error))?)),
            Err(error) => Err(error),
            Ok(Decision::Append { position, record }) => {
                if position != at.pos().0 { return Err(invalid()); }
                if let Some(at) = terminal { self.terminal_slot = Some(TerminalSlot { at, funded: request.funding.is_some() }); }
                let installs_source = request.funding.is_some() || request.transaction.window.before.is_none();
                let funded = request.funding.is_some() && record_funded_guard(&record)?.is_some();
                let frame = if funded { FUNDED_DECISION_FRAME } else { SOURCE_DECISION_FRAME };
                let message = decision_message(frame, position, &record, Some(source), installs_source);
                self.pending.insert(position, message.clone());
                Ok((at, message))
            }
        }
    }

    fn source_reply(&mut self, source: SourcePosition, reply: Result<Receipt>) -> Result<proto::NoOp> {
        let mut record = vec![SOURCE_REPLY_FRAME];
        serde_json::to_writer(&mut record, &reply).map_err(encoding_error)?;
        self.pending_replies += 1;
        Ok(proto::NoOp { src_msg_id: Some(source.0), serving_record: Some(record.into()), ..Default::default() })
    }

    /// Answers a validation at the durable head; it never reveals an unacknowledged decision.
    pub(crate) async fn validate(
        &self, request: NativeRequest, now: Timestamp, storage: &Arc<BufferPool>, admission: &mut Admission,
    ) -> Result<Receipt> {
        if !request.is_validation() { return Err(invalid_source_request()); }
        if self.request_pending(&request) {
            return self.status(&request.transaction.key, request.scope.as_ref(), storage, admission).await;
        }
        let state = self.durable();
        let head = state.head();
        let position = head.cut().basis.position();
        let features = self.source_features(&request);
        let scope = request.scope.as_ref().map(NativeServingScope::authority);
        let mut reads = prefetch(head, storage, &state.read_keys(&request.transaction, scope), head.cut(), admission).await?;
        loop {
            let resolved = match scope {
                Some(scope) => state.resolve_scoped(&request.transaction, &reads, position, now, &features, &request.claims, scope),
                None => state.resolve(&request.transaction, &reads, position, now, &features, &request.claims),
            }?;
            match resolved {
                Resolved::Answered(receipt) => return Ok(receipt),
                Resolved::NeedReads(more) => reads.merge(prefetch(head, storage, &more, reads.cut(), admission).await?)?,
                Resolved::Decided(..) => return Err(invalid()),
            }
        }
    }

    pub(crate) fn holds_terminal_slot(&self) -> bool { self.terminal_slot.is_some() }

    /// Whether the terminal due next settles an own funded original that has been read back, and so needs a fresh
    /// signed stamp rather than the local clock.
    pub(crate) fn settles_funded(&self) -> bool {
        self.terminal_slot.as_ref().is_some_and(|slot| slot.funded) && self.durable().recover_pending().is_some()
    }

    pub(crate) fn holds_source(&self) -> bool {
        self.durable().recover_pending().is_some()
            || self.pipeline.as_ref().is_some_and(|pipeline| pipeline.awaiting_terminal().next().is_some())
    }

    /// The terminal record of the timed write the durable prefix holds, with the position it goes at: the slot an own
    /// decision reserved, or for a write a previous term decided, a `Refuse` at a position taken from `reserve`.
    pub(crate) fn progress_timed(
        &mut self, clock_upper: Timestamp, reserve: impl FnOnce() -> Result<Reservation>,
    ) -> Result<Option<(Reservation, proto::NoOp)>> {
        let Some(refusal @ TransactionRecord::Refuse { tx_lsn }) = self.durable().recover_pending() else {
            return Ok(None);
        };
        let (at, record) = match &mut self.pipeline {
            Some(pipeline) => {
                let Some(TerminalSlot { at, .. }) = self.terminal_slot.take() else { return Ok(None); };
                let terminal = pipeline.terminal(tx_lsn, clock_upper)?;
                if terminal.position != at.pos().0 || !terminal.redecide.is_empty() { return Err(invalid()); }
                (at, terminal.record)
            }
            None => {
                if !self.pending.is_empty() { return Ok(None); }
                (reserve()?, refusal.encode()?)
            }
        };
        let position = at.pos().0;
        let message = decision_message(TERMINAL_FRAME, position, &record, self.timed_source, true);
        self.pending.insert(position, message.clone());
        Ok(Some((at, message)))
    }

    /// Folds one read-back serving record, read back at `at`.
    /// The caller absorbs `staged` into the partition, then calls [`Self::rebase`].
    pub(crate) fn apply_ordered(&mut self, message: &proto::NoOp, own: bool, at: Pos) -> Result<AppliedRecord> {
        let frame = message.serving_record.as_deref().ok_or_else(invalid)?;
        let installed = message.src_msg_id.map(SourcePosition);
        if frame.first() == Some(&SOURCE_REPLY_FRAME) {
            let source = installed.ok_or_else(invalid)?;
            if self.durable().recover_pending().is_some() { return Err(invalid()); }
            let reply = serde_json::from_slice(&frame[1..]).map_err(|_| invalid())?;
            if own { self.pending_replies = self.pending_replies.checked_sub(1).ok_or_else(invalid)?; }
            return Ok(AppliedRecord { reply: Some((source, reply)), staged: None, meta: None });
        }

        let (position, source, bytes) = decode(frame)?;
        if position != at.0 || position <= self.fold.cut().basis.position()
            || own && self.pending.get(&position) != Some(message)
        {
            return Err(invalid());
        }
        let terminal = self.fold.recover_pending().is_some();
        if terminal && source != self.timed_source { return Err(invalid()); }
        let record = TransactionRecord::decode(bytes)?;
        if funded_frame(frame) != transaction_funded_guard(&record)?.is_some() { return Err(invalid()); }
        let previous = self.fold.cut();
        let applied = self.fold.apply_staged(position, record)?;
        match &mut self.pipeline {
            Some(pipeline) if own => { pipeline.acknowledge(position)?; }
            Some(_) => return Err(invalid()),
            None => {}
        }
        if own { self.pending.remove(&position); }
        let Some(receipt) = applied.receipt else {
            if installed.is_some() || terminal || self.fold.recover_pending().is_none() { return Err(invalid()); }
            self.timed_source = source;
            return Ok(AppliedRecord { reply: None, staged: None, meta: None });
        };
        self.timed_source = None;
        if installed != source || receipt.basis.position() != position { return Err(invalid()); }
        self.record_batch(ChangedBatch { cut: self.fold.cut(), previous });
        let meta = Some(Arc::clone(&self.fold.head().meta));
        Ok(AppliedRecord { reply: source.map(|source| (source, Ok(receipt))), staged: applied.staged, meta })
    }

    /// Moves both states onto the partition's current snapshot and catalog and the driver's fold metadata, which is
    /// the durable one; their cut is unchanged.
    pub(crate) fn rebase(&mut self, snapshot: Snapshot, catalog: Arc<BoundedCatalog>, meta: Arc<FoldMeta>) -> Result<()> {
        let head = HeadState { snapshot, catalog, meta };
        if let Some(pipeline) = &mut self.pipeline
            && pipeline.durable().cut() == self.fold.cut()
        {
            pipeline.durable_mut().rebase(head.clone())?;
        }
        self.fold.rebase(head.clone())?;
        self.view.send_modify(|view| view.head = head);
        Ok(())
    }

    fn record_batch(&self, batch: ChangedBatch) {
        self.view.send_modify(|view| {
            let batches = Arc::make_mut(&mut view.batches);
            if batches.len() == MAX_CHANGED_BATCHES {
                let dropped = batches.pop_front().expect("full retained batches");
                view.floor = dropped.cut.basis;
            }
            batches.push_back(batch);
        });
    }

    pub(crate) async fn status(
        &self, key: &[u8], scope: Option<&NativeServingScope>, storage: &Arc<BufferPool>, admission: &mut Admission,
    ) -> Result<Receipt> {
        let namespace = scope.map(|scope| scope.receipt_namespace);
        let keys = BTreeSet::from([TransactState::receipt_read_key(key, namespace)]);
        self.lookup(keys, storage, admission, |reads| match &self.pipeline {
            Some(pipeline) => pipeline.tx_status(reads, key, namespace),
            None => self.fold.tx_status(reads, key, namespace),
        }).await
    }

    pub(crate) async fn installed_custody_receipt(
        &self, key: &[u8], basis: Basis, storage: &Arc<BufferPool>, admission: &mut Admission,
    ) -> Result<Receipt> {
        let keys = BTreeSet::from([TransactState::receipt_read_key(key, None)]);
        self.lookup(keys, storage, admission, |reads| self.durable().original_custody_receipt(reads, key, None, basis)).await
    }

    pub(crate) async fn recover_exact(
        &self, key: &[u8], scope: Option<&NativeServingScope>, fingerprint: [u8; 32], storage: &Arc<BufferPool>, admission: &mut Admission,
    ) -> Result<Receipt> {
        let namespace = scope.map(|scope| scope.receipt_namespace);
        if self.pipeline.as_ref().is_some_and(|pipeline| pipeline.is_deciding(key, namespace)) {
            return self.status(key, scope, storage, admission).await;
        }
        let keys = BTreeSet::from([TransactState::receipt_read_key(key, namespace)]);
        self.lookup(keys, storage, admission, |reads| self.durable().recover_exact(reads, key, namespace, fingerprint)).await
    }

    /// Reads at the durable head until `query` stops asking for keys.
    async fn lookup<T>(
        &self, keys: BTreeSet<ReadKey>, storage: &Arc<BufferPool>, admission: &mut Admission,
        query: impl Fn(&ReadSet) -> Result<Lookup<T>>,
    ) -> Result<T> {
        let head = self.durable().head();
        let mut reads = prefetch(head, storage, &keys, head.cut(), admission).await?;
        loop {
            match query(&reads)? {
                Lookup::Found(found) => return Ok(found),
                Lookup::NeedReads(more) => reads.merge(prefetch(head, storage, &more, reads.cut(), admission).await?)?,
            }
        }
    }

    pub(crate) fn withdraw(&mut self) {
        self.pipeline = None;
        self.terminal_slot = None;
        self.pending.clear();
        self.pending_replies = 0;
    }

    fn durable(&self) -> &TransactState {
        match &self.pipeline {
            Some(pipeline) => pipeline.durable(),
            None => &self.fold,
        }
    }

    pub(crate) fn database_id(&self) -> [u8; 16] { self.authority.database_id }

    /// A native decision is waiting for read-back; a Classic write must not order ahead of it.
    pub(crate) fn main_write_pending(&self) -> bool { !self.pending.is_empty() }
}

async fn project_receipt(
    head: &HeadState, storage: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, receipt: Receipt, scope: Option<&NativeServingScope>,
) -> Result<Receipt> {
    require_armed_erase_receipt(&receipt)?;
    match scope {
        Some(scope) => project_scoped_receipt(head, storage, memory, receipt, &scope.labels).await,
        None => Ok(receipt),
    }
}

/// `receipt` as `labels` sees it: its basis counts the `rtdb$batches` rows at the receipt's exact cut that write a
/// label the scope reads.
pub async fn project_scoped_receipt(
    head: &HeadState, storage: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, mut receipt: Receipt, labels: &LabelScope,
) -> Result<Receipt> {
    let cut = Cut { basis: receipt.basis, system_time: receipt.system_time };
    let position = projected_basis(head, storage, memory, cut, labels).await?;
    receipt.basis = Basis::new(receipt.basis.database_id(), position);
    Ok(receipt)
}

fn require_armed_erase_receipt(receipt: &Receipt) -> Result<()> {
    if receipt.erasure == Some(Erasure::Pending) {
        return Err(Anomaly::new(AnomalyCategory::Busy, "rtdb/erasure-pending", "The erase receipt is waiting for durable key retirement"));
    }
    Ok(())
}

fn decision_message(frame: u8, position: u64, record: &[u8], source: Option<SourcePosition>, installs_source: bool) -> proto::NoOp {
    let mut bytes = BytesMut::with_capacity(SOURCE_DECISION_HEADER_BYTES + record.len());
    bytes.put_u8(frame);
    bytes.put_u64(position);
    if let Some(source) = source { bytes.put_i64(source.0); }
    bytes.extend_from_slice(record);
    proto::NoOp {
        src_msg_id: source.filter(|_| installs_source).map(|source| source.0),
        serving_record: Some(bytes.freeze()),
        ..Default::default()
    }
}

/// A terminal frame carries the timed write's source position only when the timed write had one.
fn decode(frame: &[u8]) -> Result<(u64, Option<SourcePosition>, &[u8])> {
    let header_len = match frame.first().copied() {
        Some(SOURCE_DECISION_FRAME | FUNDED_DECISION_FRAME) => SOURCE_DECISION_HEADER_BYTES,
        Some(TERMINAL_FRAME) if frame.len() >= SOURCE_DECISION_HEADER_BYTES => SOURCE_DECISION_HEADER_BYTES,
        Some(TERMINAL_FRAME) => TERMINAL_HEADER_BYTES,
        _ => return Err(invalid()),
    };
    let (header, record) = frame.split_at_checked(header_len).ok_or_else(invalid)?;
    let mut fields = &header[1..];
    let position = fields.get_u64();
    let source = if header_len == SOURCE_DECISION_HEADER_BYTES {
        let source = fields.get_i64();
        if source < 0 { return Err(invalid()); }
        Some(SourcePosition(source))
    } else { None };
    if position == 0 || record.is_empty() { return Err(invalid()); }
    Ok((position, source, record))
}

fn encoding_error(error: serde_json::Error) -> Anomaly {
    Anomaly::incorrect("rtdb/transaction-encoding", error.to_string())
}

fn invalid_source_request() -> Anomaly {
    Anomaly::incorrect("rtdb/source-admission", "Source intake requires a transaction with operations")
}

pub(crate) fn is_funded_original(message: &proto::NoOp) -> bool {
    message.serving_record.as_deref().is_some_and(funded_frame)
}

fn funded_frame(frame: &[u8]) -> bool {
    frame.first() == Some(&FUNDED_DECISION_FRAME)
}

fn record_funded_guard(bytes: &[u8]) -> Result<Option<(Timestamp, Timestamp, rtdb_types::TimedLogCutoff)>> {
    transaction_funded_guard(&TransactionRecord::decode(bytes)?)
}

fn transaction_funded_guard(record: &TransactionRecord) -> Result<Option<(Timestamp, Timestamp, rtdb_types::TimedLogCutoff)>> {
    match record {
        TransactionRecord::Tx(tx) => tx.funded_guard(),
        _ => Ok(None),
    }
}

pub(crate) fn funded_guard(message: &proto::NoOp) -> Result<Option<(Timestamp, Timestamp, rtdb_types::TimedLogCutoff)>> {
    if !is_funded_original(message) { return Ok(None); }
    let (_, _, record) = decode(message.serving_record.as_deref().ok_or_else(invalid)?)?;
    record_funded_guard(record)?.map(Some).ok_or_else(invalid)
}

pub(crate) fn unavailable() -> Anomaly {
    Anomaly::new(AnomalyCategory::Unavailable, "rtdb/default-serving-unavailable", "Native serving is not attached to this database")
}
pub(crate) fn interrupted() -> Anomaly {
    Anomaly::new(AnomalyCategory::Interrupted, "rtdb/interrupted", "The serving request was interrupted")
}
fn foreign_basis() -> Anomaly {
    Anomaly::new(AnomalyCategory::NotFound, "rtdb/unknown-basis", "The basis belongs to another database id").with_kind(rtdb_types::AnomalyKind::UnknownBasis)
}
fn invalid() -> Anomaly {
    Anomaly::fault("rtdb/default-serving-record", "The serving record does not extend the applied prefix")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn recovery_checkpoint_readiness_requires_the_named_key_domain() {
        use rtdb_crypt::LocalKeyService;
        use rtdb_types::kernel::DatabaseId;

        let keys: Arc<dyn KeyService> = Arc::new(LocalKeyService::default());
        let generation = ServiceGeneration {
            domain: DatabaseId([3; 32]),
            generation: 1,
        };
        keys.create(ServiceGeneration {
            domain: DatabaseId([4; 32]),
            ..generation
        })
        .await
        .unwrap();
        let authority = NativeServingAuthority {
            database_id: [3; 16],
            checkpoints: Some(NativeCheckpointAuthority {
                keys: Arc::clone(&keys),
                generation,
            }),
            admission: Arc::clone(&keys),
        };
        let missing = authority.check_checkpoint_generation(1).await.unwrap_err();
        assert_eq!(missing.code, "rtdb.crypt/unknown-generation");
        keys.create(generation).await.unwrap();
        authority.check_checkpoint_generation(1).await.unwrap();
    }

    #[test]
    fn serving_record_frames_have_distinct_tags() {
        let tags = [TERMINAL_FRAME, SOURCE_DECISION_FRAME, SOURCE_REPLY_FRAME, FUNDED_DECISION_FRAME];
        assert_eq!(tags.iter().collect::<BTreeSet<_>>().len(), tags.len(), "{tags:?}");
    }

    #[test]
    fn a_source_decision_frame_round_trips_its_position_and_source() {
        let message = decision_message(SOURCE_DECISION_FRAME, 7, b"record", Some(SourcePosition(42)), true);
        assert_eq!(message.src_msg_id, Some(42));
        let (position, source, record) = decode(message.serving_record.as_deref().unwrap()).unwrap();
        assert_eq!((position, source, record), (7, Some(SourcePosition(42)), &b"record"[..]));
    }

    #[test]
    fn a_terminal_frame_without_a_source_decodes() {
        let message = decision_message(TERMINAL_FRAME, 9, b"refuse", None, true);
        assert_eq!(message.src_msg_id, None);
        let (position, source, _) = decode(message.serving_record.as_deref().unwrap()).unwrap();
        assert_eq!((position, source), (9, None));
    }

    #[test]
    fn a_zero_position_is_refused() {
        let message = decision_message(SOURCE_DECISION_FRAME, 0, b"record", Some(SourcePosition(1)), true);
        assert!(decode(message.serving_record.as_deref().unwrap()).is_err());
    }
}
