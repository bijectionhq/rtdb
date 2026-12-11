mod ports;
mod publication;
pub mod row_deadlines;

use rtdb_tx::transaction_api::{PHYSICAL_ERASURE, TIMED_TRANSACT, TRANSACT_REQUIRES};
use rtdb_log::no_writer;
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    sync::Arc,
};

use sha2::{Digest, Sha256};
use logkeeper_contract::Lsn;
use rtdb_log::SegmentLogError;
use rtdb_store::register::{Cell, Db, RegisterStore};
use rtdb_value::coord::{DatabaseId, LogId, SpeculativeGeneration, WriterEpoch};
use rtdb_keys::tokens::TokenKeyRing;
use rtdb_unit_store::crypt::tokens::{VerifiedClaims, verify_claims_in};
use rtdb_format::log_record::{Record, shard::{ReservationEvent, ShardRecord}};
use rtdb_fold_persisted::catalog::PublishRecord;
use rtdb_tx::transact::{COUNT_RANGE_CONSTRAINT, Decision, Frame, GROUPED_COUNT_CONSTRAINT, LINEARIZABLE, RELATIVE_VALID_TIME, Receipt, ScopedTransact, GuardedWrite, Lookup, TransactState, TransactionRecord, TxKey, read_until};
use rtdb_fold_persisted::head::HeadState;
use rtdb_fold_persisted::catalog::{Admission, Decision as CatalogDecision, PublicationRequest, UnpublishedBudget};
use rtdb_source_state::{HaltedReason, SourceBinding};
use rtdb_maintenance::CapRewrite;
use rtdb_fold_persisted::persisted::{ReadKey, ReadSet, prefetch};
use rtdb_unit_store::cache::BufferPool;
use logkeeper_contract::Lsn as LogPosition;
use {
    rtdb_value::{labels::{DecisionVisibility, LabelScope}, error::{Anomaly, BusyKind, ConflictKind, Kind, Result}, id::TableRef, timestamp::Timestamp, coord::Version, coord::Cut as Basis},
    rtdb_budget::memory::MemoryReservation,
    rtdb_keys::claims::ClaimVerifier,
};
use tokio::{
    sync::{mpsc, oneshot, watch},
};

use tokio_util::{sync::CancellationToken, task::AbortOnDropHandle};

use rtdb_history::frame_header::FrameCoordinates;
use rtdb_log::append_capacity::AppendKind;
use crate::acknowledged::{self, Acknowledged};
use rtdb_log::segment_log::{AppendFailure, Claim, retained_charge};

use rtdb_tx::log_entry::RecordLog;
use rtdb_tx::request::{FamilyResolution, Request, RequestKind, SourceRetry, SourceStep};
use rtdb_index::generation::{RouterGenerationState, RouterRetirement};
use rtdb_tx::typed::routers::{RouterCalibrationCommit, RouterChange, RouterCommit, decode_generation, router_generations_table, router_models_table, router_row_id};
use crate::speculation::{DecisionSnapshot, SnapshotMark, SpeculationDecision, SpeculativeHead};
use crate::publication::PublicationAdmission;
use super::adapter_submit::{Decided, SpeculativeSubmit, not_seat};

use super::flush::UploadedCut;
use super::ingest::BindSourceRequest;
use rtdb_tx::ingest::{IngestBatch, IngestPort, Ingested, SourceStart};
use super::{
    Entry, LogAppend, LogBudget, AppendAuthority, WriterCore, Parked, Role,
    SegmentLog, Speculation, Uuid, missing_receipt, next,
    sequencer::Sequencer,
};

const SUBMISSION_QUEUE_CAPACITY: usize = 64;

pub const FEATURES: &[&str] = &[LINEARIZABLE, TIMED_TRANSACT, TRANSACT_REQUIRES, RELATIVE_VALID_TIME, PHYSICAL_ERASURE, COUNT_RANGE_CONSTRAINT, GROUPED_COUNT_CONSTRAINT, "row-visibility",
    rtdb_tx::transaction_api::RANKED_INDEX_DECLARATIONS];
pub(super) const SCOPED_FEATURES: &[&str] = &[LINEARIZABLE, TIMED_TRANSACT, TRANSACT_REQUIRES, PHYSICAL_ERASURE, "row-visibility"];
pub type Reply<T> = oneshot::Sender<Result<T>>;

enum Submission {
    Write(Work),
    Control(Box<ports::WriterControl>),
    AfterCut(Box<ports::AfterCutControl>),
    #[cfg(test)]
    Inspect(Box<dyn FnOnce(&WriterCore) + Send>),
    Shutdown(Reply<()>),
    FenceForMove(Reply<Lsn>),
    Flush(Reply<Option<LogPosition>>),
    Park(Reply<Parked>),
    BindSource {
        retry_key: Vec<u8>,
        request: Box<BindSourceRequest>,
        reply: Reply<Receipt>,
    },
    UnbindSource { retry_key: Vec<u8>, reply: Reply<Receipt> },
    RestartSource { bound_at: u64, reply: Reply<SourceStart> },
    HaltSource { bound_at: u64, reason: HaltedReason, reply: Reply<()> },
    LeaseReleased { generation: u64, reply: Reply<()> },
    Ingest(Box<IngestBatch>, Reply<Ingested>),
    Publication(Box<PublicationRequest>, Reply<CatalogDecision>),
    Router { writer_epoch: u64, planned: rtdb_fold_core::erasure::LedgerMark, request: Box<Request>, reply: Reply<Receipt> },
    RetireRouters {
        erased_at: Version, members: BTreeSet<Uuid>, models: BTreeSet<rtdb_value::id::Iid>, reply: Reply<BTreeSet<RouterRetirement>>,
    },
    ConfirmKeptTotals {
        erased_at: Version, members: BTreeSet<Uuid>, carried: BTreeSet<rtdb_index::kept_total::KeptTotalIdentity>,
        reply: Reply<BTreeSet<rtdb_index::kept_total::KeptTotalIdentity>>,
    },
    FenceOwners { erased_at: Version, members: BTreeSet<Uuid>, reply: Reply<BTreeSet<rtdb_fold_persisted::ledger::erase_ledger::OwnerFence>> },
    /// The K11 completions of an erase the owners that run here log and root (R60 RE5(a)).
    LogPurges {
        erased_at: Version, units: BTreeSet<[u8; 32]>, owed: BTreeMap<Uuid, BTreeSet<[u8; 16]>>,
        reply: Reply<BTreeSet<rtdb_fold_persisted::ledger::erase_ledger::PurgeMark>>,
    },
    /// One pass of each shard writer's exact-cosine calibration (SHARD-v2 ix-routers): how many calibrations it published.
    CalibrateRouters { reply: Reply<usize> },
}

/// Bypasses the ordered queue so withdrawal runs before the next group is admitted.
enum Control {
    Shutdown(Reply<()>),
    FenceForMove(Reply<Lsn>),
}

pub struct Scope {
    labels: LabelScope,
    namespace: [u8; 32],
    visibility: DecisionVisibility,
}

impl Scope {
    fn authority(&self) -> ScopedTransact<'_> {
        ScopedTransact {
            labels: &self.labels,
            receipt_namespace: self.namespace,
        }
    }
}

/// Who ordered a queued write and how it is answered: the authority it is decided under travels with the reply it
/// owes, so a typed submit always carries its epoch and the seal it asked for, and every other write a receipt reply.
pub enum Origin {
    Local(Reply<Receipt>),
    Admitted { visibility: DecisionVisibility, reply: Reply<Receipt> },
    Scoped(Scope, Reply<Receipt>),
    /// A serving write under a workload grant that carries no erase rights.
    Serving { epoch: u64, expiry: Timestamp, reply: Reply<Receipt> },
    /// A typed submit under the writer epoch its exchange bound, under `grant` when it names one, answered with its
    /// receipt and the seal it asked for.
    Typed {
        epoch: u64,
        grant: Option<rtdb_typed::submit::SubmitGrant>,
        seal: rtdb_typed::submit::SubmitSeal,
        speculation: SpeculativeSubmit,
        reply: Reply<(Receipt, Option<rtdb_log::sealed_frame::SealedFrame>)>,
    },
}

impl Origin {
    fn basis_generation(&self) -> Option<SpeculativeGeneration> {
        match self {
            Self::Typed { speculation, .. } => speculation.basis_generation,
            Self::Local(_) | Self::Admitted { .. } | Self::Scoped(..) | Self::Serving { .. } => None,
        }
    }

    fn take_decided(&mut self) -> Option<oneshot::Sender<Decided>> {
        match self {
            Self::Typed { speculation, .. } => speculation.decided.take(),
            Self::Local(_) | Self::Admitted { .. } | Self::Scoped(..) | Self::Serving { .. } => None,
        }
    }

    /// Answers the write this origin owes a reply with `error`.
    pub fn refuse(self, error: Anomaly) {
        match self {
            Self::Local(reply) | Self::Admitted { reply, .. } | Self::Scoped(_, reply) | Self::Serving { reply, .. } => drop(reply.send(Err(error))),
            Self::Typed { reply, .. } => drop(reply.send(Err(error))),
        }
    }

    fn scope(&self) -> Option<&Scope> {
        match self {
            Self::Scoped(scope, _) => Some(scope),
            Self::Local(_) | Self::Admitted { .. } | Self::Serving { .. } | Self::Typed { .. } => None,
        }
    }

    fn visibility(&self) -> Option<&DecisionVisibility> {
        match self {
            Self::Admitted { visibility, .. } => Some(visibility),
            Self::Scoped(scope, _) => Some(&scope.visibility),
            Self::Local(_) | Self::Serving { .. } | Self::Typed { .. } => None,
        }
    }

    /// The order the write is decided under, checked at its decision by [`WriterCore::require_transaction_order`].
    fn transaction(&self) -> TransactionOrder<'_> {
        match self {
            Self::Local(_) => TransactionOrder::Local,
            Self::Admitted { visibility, .. } => TransactionOrder::Admitted(visibility),
            Self::Scoped(scope, _) => TransactionOrder::Scoped(scope.authority(), &scope.visibility),
            Self::Serving { epoch, expiry, .. } => TransactionOrder::Granted { epoch: *epoch, expiry: *expiry, erases: false },
            Self::Typed { epoch, grant: Some(grant), .. } => {
                TransactionOrder::Granted { epoch: *epoch, expiry: grant.expiry, erases: grant.erases }
            }
            Self::Typed { epoch, grant: None, .. } => TransactionOrder::Bound { epoch: *epoch },
        }
    }

    /// Answers with `result`, a receipt already projected to the write's scope; a typed submit's reply carries the
    /// seal it asked for, an Exact seal being the original seal of the batch holding its own frame.
    async fn reply(self, database: &WriterCore, result: Result<Receipt>) {
        match self {
            Self::Local(reply) | Self::Admitted { reply, .. } | Self::Scoped(_, reply) | Self::Serving { reply, .. } => drop(reply.send(result)),
            Self::Typed { seal, reply, .. } => {
                let sealed = match result {
                    Ok(receipt) => database.write_view().submit_seal(receipt, seal).await,
                    Err(error) => Err(error),
                };
                drop(reply.send(sealed));
            }
        }
    }

    fn fail(self, error: Anomaly) {
        match self {
            Self::Local(reply) | Self::Admitted { reply, .. } | Self::Scoped(_, reply) | Self::Serving { reply, .. } => drop(reply.send(Err(error))),
            Self::Typed { reply, .. } => drop(reply.send(Err(error))),
        }
    }
}

#[derive(Clone, Copy)]
pub(super) enum TransactionOrder<'a> {
    Local,
    Admitted(&'a DecisionVisibility),
    Scoped(ScopedTransact<'a>, &'a DecisionVisibility),
    /// A typed submit's transaction: it applies only while `epoch`, the writer epoch its exchange bound, is this
    /// database's writer epoch (`WriteView::require_adapter_epoch`); the append is fenced by the keepers under it.
    Bound { epoch: u64 },
    /// A grant's transaction: its scope names `epoch`, it expires at `expiry`, and `erases` is whether the grant
    /// carries erase rights, which a suspended database requires of a granted erasure (`granted_kind`).
    Granted { epoch: u64, expiry: Timestamp, erases: bool },
}

enum StagingRootInstall<'a> {
    Stage { units: &'a BTreeSet<Vec<u8>>, staging_limit: u64, lease_cutoff: Option<Timestamp> },
    Abandon,
}

impl<'a> TransactionOrder<'a> {
    fn visibility(self) -> Option<&'a DecisionVisibility> {
        match self {
            Self::Admitted(visibility) | Self::Scoped(_, visibility) => Some(visibility),
            Self::Local | Self::Bound { .. } | Self::Granted { .. } => None,
        }
    }

    fn scope(self) -> Option<ScopedTransact<'a>> {
        match self {
            Self::Scoped(scope, _) => Some(scope),
            Self::Local | Self::Admitted(_) | Self::Bound { .. } | Self::Granted { .. } => None,
        }
    }
}

impl WriterCore {
    /// Refuses reaction edits where the database settles no row deadlines durably (SHARD-v2 R73): the enrollments and custody
    /// slots they edit live in the durable deadline index, as `Plane::write_reaction` requires of an inline Submit.
    fn require_reaction_index(&self) -> Result<()> {
        if self.options.row_deadline_store.is_none() {
            return Err(Anomaly::from_code(crate::errors::ROW_DEADLINE_TIMER, "Reaction edits require a durable deadline index"));
        }
        Ok(())
    }

    /// Stage one cell-keyed body against the caller's admitted staging stock.
    async fn stage_publication_part(
        &mut self, admission: PublicationAdmission, id: &rtdb_tx::publication::PublicationId,
        key: rtdb_tx::publication::PartKey, expected: Option<[u8; 32]>, part: rtdb_tx::publication::Part,
        staging_limit: u64,
    ) -> Result<crate::publication::StagedPart> {
        use rtdb_tx::publication::StageLease;

        self.begin_publication(admission, id).await?;
        // SHARD-v2 R73, R37, R57 §7: a database of shards stages a part carrying reaction edits at its owner under the admission
        // inline Submit takes at N > 1 (`Plane::write_reaction`); the edits settle at Publish, in the one `Xact` over every custody
        // owner, whose assembled decision judges the publisher's read authority.
        if self.is_sharded() && part.has_reaction_edits() {
            self.require_reaction_index()?;
        }
        // A lease is admitted here, on the keepers' witness, before the part is staged anywhere; a database of shards enforces its
        // cutoff at the owner's own append, judged on home's witnessed grant time (SHARD-v2 R37, R71).
        let part = if let Some(lease) = part.stage_lease() {
            const MAX_LEASE_MICROS: i64 = 30_000_000;
            let until = match lease { StageLease::Requested { until } | StageLease::Admitted { until, .. } => until };
            let witnessed = self.write_state.writer.as_ref().ok_or_else(no_writer)?.keeper_time.bounded().await?;
            if until <= witnessed.upper() || until.0 > witnessed.lower().0.saturating_add(MAX_LEASE_MICROS) {
                return Err(Anomaly::from_code(Kind::Incorrect(rtdb_value::error::IncorrectKind::Invalid).code(),
                    "A stage lease must expire after the keeper witness and within thirty seconds"));
            }
            part.with_stage_lease(Some(StageLease::Admitted { until, witnessed_upper: witnessed.upper() }))
        } else {
            part
        };
        let head = self.head();
        let snapshot = head.snapshot();
        let staged_units = part.validate_stage(snapshot, key.cell).map_err(|error| {
            if error == rtdb_tx::publication::PartError::WriterControl {
                return Anomaly::from_code(rtdb_fold_persisted::errors::INVALID_SECTION, "A staged part cannot carry erasure");
            }
            Anomaly::from_code(rtdb_fold_persisted::errors::PLACEMENT_LOCALITY, "The staged writes are outside their part's cell range")
        })?;
        let registrations: Vec<_> = staged_units.registrations().collect();
        let units = staged_units.into_units();
        self.require_staging_units_open(&units).await?;
        let receipt_key = rtdb_tx::publication::receipt_key(&id.principal, &id.key);
        let read = TransactState::receipt_read_key(&receipt_key, None);
        self.write_view().durable_lookup(BTreeSet::from([read]), |state, reads| {
            state.require_open_publication(reads, &receipt_key)
        }).await?;
        let unchanged_prefix = if part.guards().any(|guard| matches!(guard,
            rtdb_typed::submit::Guard::Absent { .. } | rtdb_typed::submit::Guard::Unchanged { .. })) {
            let (prefix, _) = self.write_view().durable_lookup(TransactState::staged_guard_reads(), |state, reads| {
                state.check_staged_guards(reads, &part)
            }).await?;
            prefix
        } else {
            None
        };
        let pages = self.publication_pages()?;
        // A database of shards stages the part at the owner of its cells, through its shard runtime (SHARD-v2 R37, R57 §7).
        // A protected part attaches its units at their anchors and captures its decision fold set at its owner there (R56 K3, K9);
        // the marks are read after its units were checked open, as at one owner.
        if self.is_sharded() {
            let protected = if units.is_empty() {
                None
            } else {
                let lineage = self.erasure_reader.read_mark().ok_or_else(no_writer)?;
                let database_mark = lineage.newest(*self.options.database.as_bytes());
                Some(crate::publication::ProtectedStage { units, registrations, database_mark, lineage })
            };
            let ground = self.ground_of(pages, staging_limit);
            let op = crate::publication::PublicationOp::Stage { id: id.clone(), key, expected, part, protected };
            return match self.plane().publication(self, ground, op).await? {
                crate::publication::PublicationAnswer::Staged(staged) => Ok(staged),
                _ => Err(misanswered()),
            };
        }
        let directory = crate::publication::Directory::new(&pages, &self.options.memory);
        let meta = &self.state().transactions.head().meta;
        let lease_cutoff = directory.stage_lease_cutoff(meta.staging_root(), id, &key, &part).await?;
        let mut prepared = if units.is_empty() {
            part.into()
        } else {
            let lineage = self.erasure_reader.read_mark().ok_or_else(no_writer)?;
            let mark = lineage.newest(*self.options.database.as_bytes());
            crate::publication::PreparedStagePart::at_attach_grant(part, meta.shard_placement(), mark, lineage)?
        };
        prepared.unchanged_prefix = unchanged_prefix;
        let (staged, edit) = directory.stage(meta.staging_root(), id, key, expected, prepared, staging_limit, meta.witnessed_lo()).await?;
        if let Some(edit) = edit {
            pages.finish().await?;
            self.commit_staging_root(admission, id, edit, StagingRootInstall::Stage { units: &units, staging_limit, lease_cutoff }).await?;
        }
        if expected.is_some() {
            self.retire_staged_payload_keys().await?;
        }
        Ok(staged)
    }

    /// Abandon exactly the named publication manifest and answer the bytes released by its acknowledged edit.
    async fn abandon_publication(
        &mut self, admission: PublicationAdmission, id: &rtdb_tx::publication::PublicationId, manifest: [u8; 32],
    ) -> Result<u64> {
        self.begin_publication(admission, id).await?;
        let pages = self.publication_pages()?;
        let directory = crate::publication::Directory::new(&pages, &self.options.memory);
        let witnessed = self.write_state.writer.as_ref().ok_or_else(no_writer)?.keeper_time.bounded().await?;
        let meta = &self.state().transactions.head().meta;
        let retention = rtdb_tx::transact::adapter_receipt_retention(self.options.adapter_receipt_retention, meta.readable_window());
        let micros = i64::try_from(retention.as_micros()).unwrap_or(i64::MAX);
        let expires_at = Timestamp(witnessed.upper().0.saturating_add(micros));
        // A database of shards releases the parts at every owner that holds them (SHARD-v2 R37, R57 §7).
        if self.is_sharded() {
            let ground = self.ground_of(pages, 0);
            let op = crate::publication::PublicationOp::Abandon { id: id.clone(), manifest, witnessed_lo: witnessed.lower(), expires_at };
            return match self.plane().publication(self, ground, op).await? {
                crate::publication::PublicationAnswer::Abandoned(released) => Ok(released),
                _ => Err(misanswered()),
            };
        }
        let (released, edit) = directory.abandon(meta.staging_root(), id, manifest, witnessed.lower(), expires_at).await?;
        if let Some(edit) = edit {
            pages.finish().await?;
            self.commit_staging_root(admission, id, edit, StagingRootInstall::Abandon).await?;
        }
        self.retire_staged_payload_keys().await?;
        Ok(released)
    }

    async fn require_staging_units_open(&mut self, units: &BTreeSet<Vec<u8>>) -> Result<()> {
        if units.is_empty() { return Ok(()); }
        self.erasure_work().refresh_ledgers_now().await?;
        let reads = self.durable_transactions().staging_unit_reads(units);
        self.write_view().durable_lookup(reads, |state, reads| state.require_staging_units_open(reads, units)).await?;
        Ok(())
    }

    /// Orders all parts as one typed decision and releases their stock only with the applied receipt.
    async fn publish_publication(
        &mut self, admission: PublicationAdmission, id: &rtdb_tx::publication::PublicationId,
        manifest: [u8; 32], tail: Option<&rtdb_tx::publication::Part>, within: Option<rtdb_typed::submit::HistoryWindow>,
        visibility: DecisionVisibility,
    ) -> Result<Receipt> {
        self.publish_publication_ordered(admission, id, manifest, tail, within, visibility, Default::default()).await
    }

    /// [`Self::publish_publication`] under the caller's reservation `turn` (SHARD-v2 R40): the assembled decision, at the single
    /// log or at the owner or coordinator of a database of shards, is ordered by the database's one book like a submission, and
    /// settles the turn with its receipt. A retry within the same incarnation answers a settled receipt without asking the book.
    pub(super) async fn publish_publication_ordered(
        &mut self, admission: PublicationAdmission, id: &rtdb_tx::publication::PublicationId,
        manifest: [u8; 32], tail: Option<&rtdb_tx::publication::Part>, within: Option<rtdb_typed::submit::HistoryWindow>,
        visibility: DecisionVisibility, turn: rtdb_typed::reservation::Turn,
    ) -> Result<Receipt> {
        use rtdb_tx::publication::{publish_intent, receipt_key};

        let order = self.begin_publication(admission, id).await?;
        self.require_current_turn(&turn)?;
        let key = receipt_key(&id.principal, &id.key);
        let intent = visibility.bind_submit_fingerprint(publish_intent(manifest, tail, within));
        let read = TransactState::receipt_read_key(&key, None);
        let (retry, _) = self.write_view().durable_lookup(BTreeSet::from([read]), |state, reads| {
            state.retry_publication(reads, &key, intent)
        }).await?;
        if let Some(receipt) = retry {
            // A database of shards answers a retry of a Publish that erased by unit once the masking mark passed its scoped
            // erase, as it answered the first time (SHARD-v2 §5.1 K8).
            if self.is_sharded() && receipt.erasure.is_some() {
                return self.plane().ledger_erase(self, receipt).await;
            }
            self.erasure_work().finish_owed_erasure().await?;
            self.retire_staged_payload_keys().await?;
            return Ok(receipt);
        }
        let pages = self.publication_pages()?;
        // A database of shards publishes the parts every owner holds as one `Xact` decision, home's receipt, settled at each
        // owner in its share (SHARD-v2 R37, R57 §7).
        if self.is_sharded() {
            if tail.is_some_and(rtdb_tx::publication::Part::has_reaction_edits) {
                self.require_reaction_index()?;
            }
            let ground = self.ground_of(pages, self.options.staging_stock_bytes);
            let expiry = match order {
                TransactionOrder::Granted { expiry, .. } => Some(expiry),
                _ => None,
            };
            let op = crate::publication::PublicationOp::Publish { id: id.clone(), manifest, tail: tail.cloned(), within, visibility, expiry, turn };
            // A Publish whose terminal part erased by unit committed one scoped erase `Xact`: it is acknowledged only once its ledger
            // entry is written and the masking mark passed it, in version order (SHARD-v2 §5.1 K7, K8).
            return match self.plane().publication(self, ground, op).await? {
                crate::publication::PublicationAnswer::Published(receipt) if receipt.erasure.is_some() => {
                    self.plane().ledger_erase(self, receipt).await
                }
                crate::publication::PublicationAnswer::Published(receipt) => Ok(receipt),
                _ => Err(misanswered()),
            };
        }
        let directory = crate::publication::Directory::new(&pages, &self.options.memory);
        let current = self.state().transactions.head();
        let holds = rtdb_unit_store::held_answers::HeldAnswers::new(Arc::clone(self.buffers.object_store()), self.options.database);
        let request = directory.prepare_publish(current.meta.staging_root(), id, manifest, tail, within, visibility, current.snapshot()).await?
            .open_adapter_witnesses(self.options.database, self.tokens.as_ref(), &holds).await
            .with_turn(turn);
        pages.finish().await?;
        let resolved = self.apply_serial_transaction(&request, order, None).await?;
        self.retire_staged_payload_keys().await?;
        Ok(resolved.receipt)
    }

    async fn begin_publication(
        &mut self, admission: PublicationAdmission, id: &rtdb_tx::publication::PublicationId,
    ) -> Result<TransactionOrder<'static>> {
        self.refresh_for_write().await?;
        // A database of shards stages and publishes through its running shard runtime (SHARD-v2 R37); one configured for shards
        // whose runtime has not started has no owner to stage at yet.
        if !self.is_sharded() && self.options.shards.get() != 1 {
            return Err(Anomaly::from_code(crate::errors::SHARD_UNSUPPORTED, "A sharded publication requires its running shard runtime"));
        }
        if !(16..=64).contains(&id.key.len()) {
            return Err(Anomaly::from_code(rtdb_tx::errors::INVALID_IDEMPOTENCY_KEY, "A publication key must contain 16 to 64 bytes"));
        }
        if id.database != admission.writer.db_log || id.database != rtdb_value::coord::LogId::of(self.head().cut().basis.database) {
            return Err(Anomaly::from_code(crate::errors::STAGING_ROOT_MOVED, "The publication belongs to another database"));
        }
        self.require_admitted(RequestKind::Write)?;
        let epoch = admission.writer.epoch;
        match admission.grant {
            Some(rtdb_typed::submit::SubmitGrant { expiry, erases }) => {
                self.require_scope_admitting(epoch, None, RequestKind::Write).await?;
                self.require_grant_unexpired(expiry)?;
                Ok(TransactionOrder::Granted { epoch, expiry, erases })
            }
            None => {
                self.write_view().require_adapter_epoch(admission.writer.epoch)?;
                Ok(TransactionOrder::Bound { epoch })
            }
        }
    }

    /// Commits the directory built by one Stage or Abandon over the current staging stock.
    /// The caller stores the immutable directory before requesting this installation.
    async fn commit_staging_root(
        &mut self, admission: PublicationAdmission, id: &rtdb_tx::publication::PublicationId,
        edit: rtdb_fold_persisted::history::StagingRootEdit, install: StagingRootInstall<'_>,
    ) -> Result<()> {
        let order = self.begin_publication(admission, id).await?;
        let (staging_limit, lease_cutoff) = match install {
            StagingRootInstall::Stage { units, staging_limit, lease_cutoff } => {
                self.require_staging_units_open(units).await?;
                if let TransactionOrder::Granted { expiry: expires_at, .. } = order {
                    self.require_grant_unexpired(expires_at)?;
                }
                (staging_limit, lease_cutoff)
            }
            StagingRootInstall::Abandon => (0, None),
        };
        let epoch = self.authority()?;
        let current = self.state().transactions.head().meta.staging_root();
        if current == &edit.next { return Ok(()); }
        if current != &edit.predecessor {
            return Err(Anomaly::from_code(crate::errors::STAGING_ROOT_MOVED, "The staged-publication directory moved"));
        }
        let charged = current.charged_bytes();
        if edit.next.charged_bytes().saturating_sub(charged) > staging_limit.saturating_sub(charged) {
            return Err(Anomaly::from_code(crate::errors::STAGING_EXHAUSTED, "The staging stock has insufficient bytes"));
        }
        let sections = rtdb_history::Entry::single(&edit)?;
        if let Some(cutoff) = lease_cutoff {
            let witnessed = self.write_state.writer.as_ref().ok_or_else(no_writer)?.keeper_time.bounded().await?;
            if witnessed.upper() >= cutoff {
                return Err(Anomaly::from_code(Kind::Conflict(ConflictKind::PublicationMoved).code(),
                    "The stage owner's append no longer admits the lease"));
            }
        }
        self.writes().append_sections(epoch, sections).await
    }

    /// Applies a transaction inside an operation that already owns this database.
    #[cfg(any(test, feature = "test-support"))]
    pub async fn apply_transaction(&mut self, request: &GuardedWrite) -> Result<Receipt> {
        self.apply_serial_transaction(request, TransactionOrder::Local, None).await.map(|resolved| resolved.receipt)
    }

    pub(super) async fn apply_serial_transaction(
        &mut self, request: &GuardedWrite, order: TransactionOrder<'_>, basis: Option<SpeculativeGeneration>,
    ) -> Result<SerialReceipt> {
        let mut attempts = 0usize;
        let mut resolved = loop {
            match Box::pin(self.resolve_serial_transaction(request, order, basis)).await {
                Ok(resolved) => break resolved,
                Err(error) => {
                    Box::pin(self.writes().recover_after_failure()).await;
                    if error.is(&Kind::Conflict(ConflictKind::ReadFenceAdvanced)) && attempts < 3 {
                        attempts += 1;
                        continue;
                    }
                    return Err(error);
                }
            }
        };
        if !matches!(order, TransactionOrder::Granted { .. }) {
            resolved.receipt = self.write_view().project_receipt(resolved.receipt, order.scope()).await?;
        }
        Ok(resolved)
    }

    /// A granted transaction's scope: the grant's writer epoch, and, unless the transaction is a granted erasure
    /// ([`granted_kind`]), an unsuspended database. A suspension never blocks the right to erasure.
    pub(super) async fn require_granted_scope(&self, request: &GuardedWrite, epoch: u64, erases: bool) -> Result<()> {
        self.require_scope_admitting(epoch, None, granted_kind(request, erases)).await
    }

    async fn require_transaction_order(&self, request: &GuardedWrite, order: TransactionOrder<'_>) -> Result<()> {
        if let TransactionOrder::Granted { epoch, expiry, erases } = order {
            self.require_granted_scope(request, epoch, erases).await?;
            self.require_grant_unexpired(expiry)?;
        }
        if let TransactionOrder::Bound { epoch } = order {
            self.write_view().require_adapter_epoch(epoch)?;
        }
        Ok(())
    }

    fn require_grant_unexpired(&self, expiry: Timestamp) -> Result<()> {
        if Timestamp(self.options.wall.now().as_micros()) >= expiry {
            return Err(Anomaly::from_code(crate::errors::WORKLOAD_GRANT,
                "The workload grant expired before the writer decision"));
        }
        Ok(())
    }

    async fn resolve_serial_transaction(
        &mut self,
        request: &GuardedWrite,
        order: TransactionOrder<'_>, basis: Option<SpeculativeGeneration>,
    ) -> Result<SerialReceipt> {
        self.require_speculative_basis(basis)?;
        if basis.is_some() && request.validates_only() {
            return Err(Anomaly::from_code(Kind::Incorrect(rtdb_value::error::IncorrectKind::Invalid).code(),
                "A speculative basis requires a write decision"));
        }
        let refreshed = if request.validates_only() { self.refresh().await } else { self.refresh_for_write().await };
        self.require_speculative_basis(basis)?;
        refreshed?;
        self.require_transaction_order(request, order).await?;
        let scope = order.scope();
        let claims = verify_claims_in(
            self.options.database,
            self.tokens.as_ref(),
            request.claims(),
            scope.map(|scope| scope.labels),
        )
        .await;
        let planned = match self.writes().decide_one(request, scope, order.visibility(), &claims, None, basis).await {
            Err(error) if error.is(&rtdb_value::error::Kind::Fault(rtdb_value::error::FaultKind::KeyLost)) => {
                self.erasure_work().follow_successors().await?;
                // A key an ancestor's erase or revocation removed while this writer's read of its mark was leased.
                self.erasure_work().refresh_ledgers_now().await?;
                self.writes().decide_one(request, scope, order.visibility(), &claims, None, basis).await?
            }
            planned => planned?,
        };
        if let Err(error) = self.require_transaction_order(request, order).await {
            return Err(match planned {
                Planned::Answer(_) => error,
                Planned::Append(_) => self.writes().begin_write_recovery(AttemptError::BeforeAppend(error)),
            });
        }
        let write = match planned {
            Planned::Answer(receipt) => {
                if !receipt.replayed && let Some(ticket) = request.turn().and_then(|turn| turn.attempt.as_ref()) {
                    if self.reservation_now() >= ticket.lapse() {
                        return Err(rtdb_tx::transact::reservation_refused(rtdb_typed::reservation::Refusal::Expired));
                    }
                    let writer = self.authority()?;
                    self.writes().append_control(writer, Record::Shard(ShardRecord::Reservation {
                        sequence: ticket.sequence(), event: ReservationEvent::Ended,
                    })).await?;
                }
                if receipt.erasure.is_some() {
                    self.erasure_work().finish_owed_erasure().await?;
                }
                return Ok(SerialReceipt { receipt, new_position: None });
            }
            Planned::Append(write) => write,
        };
        let writer_epoch = self.authority()?;
        let original = write.at;
        if request.uses_erasure() {
            self.write_state.writer.as_mut().ok_or_else(no_writer)?.pipeline.next_generation();
        }
        let (_, receipts) = self.writes().commit_one(writer_epoch, write).await?;
        let receipt = receipt_for(receipts, self.state().stream.version(original)?.0, &request.key)?;
        if request.uses_erasure() {
            self.discard_stages_closed_at(receipt.basis.position()).await?;
            self.erasure().write_owed_ledger_entry(receipt.basis.position()).await?;
            // A cut older than the erase hides its rows only through the ledger, so its reads take the entry before
            // the erase is acknowledged.
            self.erasure_work().refresh_ledgers().await?;
            self.publish_exact_mirror();
            self.erasure().report_due().await;
        }
        Ok(SerialReceipt { new_position: Some(receipt.basis.position()), receipt })
    }
}

pub(super) struct SerialReceipt {
    pub(super) receipt: Receipt,
    new_position: Option<u64>,
}

struct Work {
    request: GuardedWrite,
    claims: VerifiedClaims,
    origin: Origin,
    /// The write's reads, prefetched by its caller at the writer's last published snapshot ([`WriterHandle::order`]).
    prefetched: Option<Prefetched>,
}

/// A write's reads as its caller prefetched them on its own task at a [`DecisionSnapshot`] of the speculative head, and
/// the read admission they are charged to until the writer decides the write.
pub(super) struct Prefetched {
    mark: SnapshotMark,
    reads: ReadSet,
    admission: Admission,
}

impl Work {
    fn key(&self) -> TxKey {
        TxKey {
            namespace: self.request.receipt_namespace(self.origin.scope().map(|scope| scope.namespace)),
            key: self.request.key.clone(),
        }
    }

    fn batchable(&self) -> bool {
        !self.request.uses_erasure() && !self.request.validates_only() && self.request.turn().is_none()
            && !self.request.adapter_submit().is_some_and(|(_, submit)| submit.has_reaction_edits())
    }
}

pub struct WriterHandle {
    input: mpsc::Sender<Submission>,
    control: mpsc::Sender<Control>,
    _task: AbortOnDropHandle<()>,
    database_id: [u8; 16],
    monotonic: Arc<dyn rtdb_effects::Monotonic>,
    wall: Arc<dyn rtdb_effects::WallClock>,
    tokens: Arc<dyn TokenKeyRing>,
    answer_holds: std::sync::OnceLock<Arc<dyn rtdb_tx::transact::AnswerHolds>>,
    write_features: &'static [&'static str],
    buffers: Arc<rtdb_unit_store::cache::BufferPool>,
    exact_mirror: Arc<std::sync::RwLock<Option<rtdb_fold_persisted::exact_mirror::VerifiedExactState>>>,
    on_progress: Arc<std::sync::Mutex<Option<Arc<dyn Fn() + Send + Sync>>>>,
    fresh: Arc<std::sync::Mutex<Option<rtdb_log::FreshProbe>>>,
    status: watch::Receiver<WriterStatus>,
    /// The speculative head the writer last published, at which [`Self::order`] prefetches a write's reads.
    snapshot: watch::Receiver<Option<Arc<PublishedSnapshot>>>,
    memory: Arc<rtdb_budget::memory::MemoryBudget>,
    applied: rtdb_log::AppliedWatch,
    restorable_floor: watch::Receiver<u64>,
    /// Whether the database is configured with more than one shard (`MultiOptions::shards`): only then does a read ask
    /// the pipeline for its shard runtime's read side.
    sharded: Arc<std::sync::atomic::AtomicBool>,
}

#[derive(Clone)]
pub struct WriterStatus {
    pub role: Role,
    pub failure: Option<Anomaly>,
    pub retained_log_bytes: u64,
    pub unflushed_bytes: u64,
    pub needs_reseal: bool,
    pub roll_due: Option<tokio::time::Instant>,
    pub handed_off: bool,
}

impl WriterStatus {
    fn of(database: &WriterCore) -> Self {
        let seat = database.seat_status();
        Self {
            role: database.role(),
            failure: database.require_locally_clear().err(),
            retained_log_bytes: database.retained_log_bytes().unwrap_or_default(),
            unflushed_bytes: database.write_view().unflushed_bytes(),
            needs_reseal: seat.needs_reseal(),
            roll_due: seat.roll_due(),
            handed_off: seat.handed_off(),
        }
    }
}

struct Observations {
    status: watch::Sender<WriterStatus>,
    fresh: Arc<std::sync::Mutex<Option<rtdb_log::FreshProbe>>>,
    snapshot: watch::Sender<Option<Arc<PublishedSnapshot>>>,
}

struct PublishedSnapshot {
    decision: DecisionSnapshot,
    seat: rtdb_log::segment_log::SeatedLog,
    admission: super::WriterAdmission,
    erasures: Arc<rtdb_fold_persisted::ledger::erase_ledger::ErasureReader>,
    domain_objects: Arc<rtdb_unit_store::unit_store::UnitStore>,
    erase_ledger_bytes: u64,
}

impl Observations {
    /// Publishes the writer's status and its speculative head as a [`DecisionSnapshot`]: none while it holds no writer,
    /// is recovering, or at more than one shard, where every write is decided by its shard writer.
    fn publish(&self, database: &WriterCore) {
        *self.fresh.lock().unwrap_or_else(|poisoned| poisoned.into_inner()) = database.seat_status().fresh_probe();
        self.status.send_replace(WriterStatus::of(database));
        self.publish_snapshot(database);
    }

    fn publish_snapshot(&self, database: &WriterCore) {
        let snapshot = (|| {
            let writer = database.write_state.writer.as_ref().filter(|writer| !writer.recovering)?;
            if database.is_sharded() || database.require_locally_clear().is_err() { return None; }
            let decision = writer.pipeline.decision_snapshot().ok()?;
            Some(Arc::new(PublishedSnapshot {
                decision,
                seat: database.db_log.seat()?.clone(),
                admission: database.seat.admission.suspension,
                erasures: Arc::clone(&database.erasure_reader),
                domain_objects: Arc::clone(&database.options.domain_objects),
                erase_ledger_bytes: database.options.erase_ledger_bytes,
            }))
        })();
        self.snapshot.send_replace(snapshot);
    }

    fn notify_decided(&self, origin: &mut Origin, position: u64) {
        let Some(reply) = origin.take_decided() else { return };
        let published = self.snapshot.borrow();
        if let Some(snapshot) = published.as_ref()
            && snapshot.decision.is_live()
            && snapshot.decision.mark.position >= position
        {
            drop(reply.send(Decided { generation: snapshot.decision.mark.generation, position }));
        }
    }
}

impl WriterHandle {
    #[cfg(feature = "test-support")]
    pub fn fixture(database: WriterCore) -> Self { Self::new(database) }

    pub fn database_id(&self) -> [u8; 16] { self.database_id }
    pub fn monotonic(&self) -> Arc<dyn rtdb_effects::Monotonic> { Arc::clone(&self.monotonic) }
    pub fn wall(&self) -> Arc<dyn rtdb_effects::WallClock> { Arc::clone(&self.wall) }
    pub fn token_keys(&self) -> Arc<dyn TokenKeyRing> { Arc::clone(&self.tokens) }
    pub fn write_features(&self) -> &'static [&'static str] { self.write_features }
    pub fn buffers(&self) -> Arc<rtdb_unit_store::cache::BufferPool> { Arc::clone(&self.buffers) }

    /// A lock-free mirror of the committed head, for reads that need not confirm the writer's epoch.
    pub fn exact_mirror(&self) -> rtdb_fold_persisted::exact_mirror::ExactQuorumMirror {
        let fresh = self.fresh.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).clone();
        rtdb_fold_persisted::exact_mirror::ExactQuorumMirror::new(fresh, Arc::clone(&self.exact_mirror))
    }

    /// Lets the placement schedule its writer visit on apply or flush pressure without a watch task.
    pub fn on_local_progress(&self, notify: impl Fn() + Send + Sync + 'static) {
        *self.on_progress.lock().unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(Arc::new(notify));
    }

    pub fn status(&self) -> WriterStatus { self.status.borrow().clone() }

    pub fn watch_applied(&self) -> rtdb_log::AppliedWatch {
        let mut applied = self.applied.clone();
        applied.mark_seen();
        applied
    }

    /// Watches the restorable floor position the writer raised the head to ([`WriterCore::watch_restorable_floor`]).
    pub fn watch_restorable_floor(&self) -> watch::Receiver<u64> {
        let mut floor = self.restorable_floor.clone();
        floor.mark_unchanged();
        floor
    }

    pub async fn job_root(&self) -> Option<rtdb_maintenance::jobs::JobRoot> {
        self.request(|reply| Submission::Control(Box::new(ports::WriterControl::JobRoot(reply)))).await.ok().flatten()
    }

    /// The newest root of each shard other than home that runs under this writer, in its own catalog (SHARD-v2 §2, §5.1 K11);
    /// none at N = 1, and none while the writer does not answer.
    pub async fn owner_job_roots(&self) -> Vec<rtdb_maintenance::jobs::JobRoot> {
        self.request(|reply| Submission::Control(Box::new(ports::WriterControl::OwnerJobRoots(reply)))).await.unwrap_or_default()
    }

    /// Publishes a job's output planned at the own root of `owner`, a shard other than home, into that shard's catalog, planned
    /// against the chain's ledgers as `planned` records them (SHARD-v2 §2, §5.1 K11).
    pub async fn publish_owner_job(
        &self, owner: rtdb_format::log_record::shard::ShardId, record: PublishRecord, planned: rtdb_fold_core::erasure::LedgerMark,
    ) -> Result<CatalogDecision> {
        self.request(|reply| Submission::Control(Box::new(ports::WriterControl::OwnerPublication {
            owner, request: Box::new(PublicationRequest::new(record, planned)), reply,
        }))).await
    }

    /// Runs a flush cut between ordered writes if policy calls for one, and reports the position of its `RootPublish`.
    pub async fn flush(&self) -> Result<Option<LogPosition>> {
        self.request(Submission::Flush).await
    }

    /// Parks the database between ordered writes.
    pub async fn park(&self) -> Result<Parked> {
        self.request(Submission::Park).await
    }

    /// Resolves an adapter submission on the writer even if the caller drops the reply.
    /// The submit joins the ordered queue as a write under `epoch`: it is decided in arrival order on the speculative
    /// head and group-committed with the writes beside it, one frame of a shared batch, and keeps its own receipt.
    /// An Exact request returns its own frame with its inclusion proof under the original seal of the batch holding it.
    pub async fn adapter_submit(
        &self, epoch: u64, principal: [u8; 32], submit: rtdb_typed::submit::Submit, seal: rtdb_typed::submit::SubmitSeal,
        grant: Option<rtdb_typed::submit::SubmitGrant>, visibility: rtdb_value::labels::DecisionVisibility,
    ) -> Result<(Receipt, Option<rtdb_log::sealed_frame::SealedFrame>)> {
        self.adapter_submit_ordered(epoch, principal, submit, seal, grant, visibility, Default::default(), None, SpeculativeSubmit::default()).await
    }

    /// Carries the optional attempt and the writer's standing to the owner that decides the submission.
    /// Public writers also use the reservation book because they can overlap a public reservation.
    pub async fn adapter_submit_ordered(
        &self, epoch: u64, principal: [u8; 32], submit: rtdb_typed::submit::Submit, seal: rtdb_typed::submit::SubmitSeal,
        grant: Option<rtdb_typed::submit::SubmitGrant>, visibility: rtdb_value::labels::DecisionVisibility,
        turn: rtdb_typed::reservation::Turn, work: Option<rtdb_typed::submit::SubmitWork>, speculation: SpeculativeSubmit,
    ) -> Result<(Receipt, Option<rtdb_log::sealed_frame::SealedFrame>)> {
        let database = Uuid::from_bytes(self.database_id);
        let local = rtdb_unit_store::held_answers::HeldAnswers::new(Arc::clone(self.buffers.object_store()), database);
        let holds: &dyn rtdb_tx::transact::AnswerHolds = self.answer_holds.get().map_or(&local as &dyn rtdb_tx::transact::AnswerHolds, Arc::as_ref);
        let request = GuardedWrite::adapter_admitted(principal, submit, visibility).with_turn(turn).with_submit_work(work)
            .open_adapter_witnesses(database, self.tokens.as_ref(), holds).await;
        let mut speculation = speculation;
        loop {
            let mut applied = self.watch_applied();
            let (decided, progress) = oneshot::channel();
            let attempt = SpeculativeSubmit { basis_generation: speculation.basis_generation, decided: Some(decided) };
            let claims = self.verify_claims(&request, None).await;
            let submitted = self.order(request.clone(), claims, |reply| Origin::Typed {
                epoch, grant, seal, speculation: attempt, reply,
            });
            let (result, progress) = tokio::join!(submitted, progress);
            match result {
                Err(error) if error.code == rtdb_tx::errors::RESERVATION_DEFERRED => {
                    let Some(until) = error.context.get("until-micros").and_then(|until| until.as_i64()) else {
                        return Err(error);
                    };
                    let micros = until.saturating_sub(self.wall.now().as_micros()).max(1_000) as u64;
                    tokio::select! {
                        result = applied.local_changed() => result?,
                        () = self.monotonic.sleep(std::time::Duration::from_micros(micros)) => {}
                    }
                }
                result => {
                    if let (Ok(progress), Some(decided)) = (progress, speculation.decided.take()) {
                        let _ = decided.send(progress);
                    }
                    return result;
                }
            }
        }
    }

    /// Binds the database's external source between ordered writes.
    pub async fn bind_source(
        &self, retry_key: Vec<u8>, request: BindSourceRequest,
    ) -> Result<Receipt> {
        self.request(|reply| Submission::BindSource { retry_key, request: Box::new(request), reply }).await
    }

    /// Stops the database's external source between ordered writes.
    pub async fn unbind_source(&self, retry_key: Vec<u8>) -> Result<Receipt> {
        self.request(|reply| Submission::UnbindSource { retry_key, reply }).await
    }

    pub(crate) fn new(database: WriterCore) -> Self {
        let database_id = database.database_id();
        let monotonic = database.monotonic();
        let wall = database.wall();
        let tokens = database.token_keys();
        let write_features = database.write_view().write_features();
        let buffers = database.buffers();
        let exact_mirror = Arc::clone(&database.exact_mirror);
        let on_progress = Arc::clone(&database.on_progress);
        let fresh = Arc::new(std::sync::Mutex::new(database.seat_status().fresh_probe()));
        let applied = database.watch_applied();
        let restorable_floor = database.watch_restorable_floor();
        let sharded = Arc::new(std::sync::atomic::AtomicBool::new(database.options.shards.get() > 1));
        let (input, receive) = mpsc::channel(SUBMISSION_QUEUE_CAPACITY);
        let (control, controls) = mpsc::channel(1);
        let (observations, status) = watch::channel(WriterStatus::of(&database));
        let (snapshots, snapshot) = watch::channel(None);
        let memory = Arc::clone(&database.options.memory);
        let observations = Observations { status: observations, fresh: Arc::clone(&fresh), snapshot: snapshots };
        observations.publish(&database);
        let writer = Writer {
            database,
            status: observations,
            input: receive,
            controls,
        };
        let task = tokio::spawn(writer.run());
        Self {
            input,
            control,
            _task: AbortOnDropHandle::new(task),
            database_id,
            monotonic,
            wall,
            tokens,
            answer_holds: Default::default(),
            write_features,
            buffers,
            exact_mirror,
            on_progress,
            fresh,
            status,
            snapshot,
            memory,
            applied,
            restorable_floor,
            sharded,
        }
    }

    /// Installs the read side that issued this database's answer handles, once per attachment.
    pub fn bind_answer_holds(&self, holds: Arc<dyn rtdb_tx::transact::AnswerHolds>) {
        let _ = self.answer_holds.set(holds);
    }

    /// Whether the database runs a shard runtime: the flag the shard runtime's handle sets once it started, which keeps a
    /// read of a database of one shard from a hop through the pipeline.
    pub fn plane_running(&self) -> bool { self.sharded.load(std::sync::atomic::Ordering::Acquire) }

    /// Records whether the shard runtime runs.
    pub fn set_plane_running(&self, running: bool) { self.sharded.store(running, std::sync::atomic::Ordering::Release); }

    /// Carries a request of the shard runtime's handle to the actor task, which hands it to `Plane::call`
    /// between two of the writer's own requests, and brings the answer back. The writer interprets neither.
    pub async fn plane_call(&self, request: super::plane::PlaneRequest) -> Result<super::plane::PlaneAnswer> {
        self.request(|reply| Submission::Control(Box::new(ports::WriterControl::Plane { request, reply }))).await
    }

    pub async fn transact(&self, request: GuardedWrite) -> Result<Receipt> {
        self.submit(request, None).await
    }

    pub async fn transact_admitted(&self, request: GuardedWrite, visibility: DecisionVisibility) -> Result<Receipt> {
        let claims = self.verify_claims(&request, None).await;
        self.order(request, claims, |reply| Origin::Admitted { visibility, reply }).await
    }

    pub async fn transact_at_epoch(&self, request: GuardedWrite, epoch: u64, expiry: Timestamp) -> Result<Receipt> {
        let claims = self.verify_claims(&request, None).await;
        self.order(request, claims, |reply| Origin::Serving { epoch, expiry, reply }).await
    }

    pub async fn transact_scoped(
        &self,
        request: GuardedWrite,
        labels: LabelScope,
        receipt_namespace: [u8; 32],
        visibility: DecisionVisibility,
    ) -> Result<Receipt> {
        self.submit(
            request,
            Some(Scope {
                labels,
                namespace: receipt_namespace,
                visibility,
            }),
        )
        .await
    }

    async fn submit(&self, request: GuardedWrite, scope: Option<Scope>) -> Result<Receipt> {
        let claims = self.verify_claims(&request, scope.as_ref().map(|scope| &scope.labels)).await;
        match scope {
            Some(scope) => self.order(request, claims, |reply| Origin::Scoped(scope, reply)).await,
            None => self.order(request, claims, Origin::Local).await,
        }
    }

    /// The claims `request` carries, verified here, off the writer's task.
    async fn verify_claims(&self, request: &GuardedWrite, labels: Option<&LabelScope>) -> VerifiedClaims {
        verify_claims_in(Uuid::from_bytes(self.database_id), self.tokens.as_ref(), request.claims(), labels).await
    }

    /// Queues `request` in arrival order behind every write before it.
    /// Queues `request` for the writer. A write the writer decides in a group is first read here, on the caller's task,
    /// at the speculative head the writer last published ([`Self::prefetch`]), so the writer's own task reads only what
    /// the writes staged since have touched.
    async fn order<T>(
        &self, request: GuardedWrite, claims: VerifiedClaims, origin: impl FnOnce(Reply<T>) -> Origin,
    ) -> Result<T> {
        let (reply, result) = oneshot::channel();
        let origin = origin(reply);
        let mut work = Work { request, claims, origin, prefetched: None };
        if work.batchable() && work.origin.scope().is_none() {
            work.prefetched = self.prefetch(&work.request, &work.claims, work.origin.visibility()).await;
        }
        self.input
            .send(Submission::Write(work))
            .await
            .map_err(|_| pipeline_closed())?;
        result.await.map_err(|_| pipeline_closed())?
    }

    /// The same published head used by write prefetch, with its generation and position.
    pub fn speculative_head(&self) -> Result<(HeadState, SpeculativeGeneration, u64)> {
        let snapshot = self.snapshot.borrow();
        let snapshot = &snapshot.as_ref().filter(|snapshot| snapshot.decision.is_live())
            .ok_or_else(not_seat)?.decision;
        Ok((snapshot.head().clone(), snapshot.mark.generation, snapshot.mark.position))
    }

    /// Binds a submit to the seat that currently publishes a speculative head.
    pub async fn bind_speculative_writer(
        &self, pool: Option<&str>,
    ) -> Result<rtdb_typed::submit::AdapterWriter> {
        let snapshot = self.snapshot.borrow().clone().filter(|snapshot| snapshot.decision.is_live())
            .ok_or_else(super::adapter_submit::generation_ended)?;
        let current = Self::check_snapshot_scope(&snapshot, None, pool).await.map_err(|error| {
            if error.is(&Kind::Route(rtdb_value::error::RouteRefusal::NotSeat)) {
                super::adapter_submit::generation_ended()
            } else { error }
        })?;
        Ok(rtdb_typed::submit::AdapterWriter { db_log: LogId::of(DatabaseId(self.database_id)), epoch: current })
    }

    /// Reads the live floor and committed family masks on the caller's task, even with appends in flight.
    pub async fn speculative_read_admission(
        &self, generation: SpeculativeGeneration, epoch: Option<u64>, pool: Option<&str>,
    ) -> Result<(u64, Arc<rtdb_fold_core::erasure::LineageErasures>)> {
        let snapshot = self.live_snapshot(generation)?;
        let floor = super::flush::history_floor_in_force(&snapshot.seat.log).await?;
        let ancestors = snapshot.decision.head().meta.ancestors().iter()
            .map(|ancestor| Uuid::from_bytes(ancestor.database_id)).collect();
        let chain = rtdb_maintenance::jobs::lineage_chain(
            snapshot.domain_objects.as_ref(), Uuid::from_bytes(self.database_id), ancestors,
        ).await?;
        let masks = snapshot.erasures.refresh(
            &chain, snapshot.erase_ledger_bytes,
            rtdb_fold_persisted::ledger::erase_ledger::AncestorMarks::Fresh,
        ).await?;
        let snapshot = self.live_snapshot(generation)?;
        Self::check_snapshot_scope(&snapshot, epoch, pool).await?;
        if !snapshot.decision.is_live() { return Err(not_seat()); }
        Ok((floor, masks))
    }

    fn live_snapshot(&self, generation: SpeculativeGeneration) -> Result<Arc<PublishedSnapshot>> {
        self.snapshot.borrow().clone().filter(|snapshot| {
            snapshot.decision.mark.generation == generation && snapshot.decision.is_live()
        }).ok_or_else(not_seat)
    }

    async fn check_snapshot_scope(snapshot: &PublishedSnapshot, epoch: Option<u64>, pool: Option<&str>) -> Result<u64> {
        let seat = &snapshot.seat;
        if pool.is_some_and(|pool| pool != seat.log.db.pool.as_str()) {
            return Err(Anomaly::from_code(crate::errors::WORKLOAD_GRANT, "The workload grant names a different writer pool"));
        }
        let (current, owns_head) = if seat.has_head_lease().is_some() {
            (seat.epoch.0, true)
        } else {
            let (recorded, owns_head) = seat.writer.observe_head(&seat.log).await.map_err(rtdb_log::log_error)?;
            (if owns_head { seat.epoch.0 } else { recorded }, owns_head)
        };
        if !owns_head || seat.stand().fence_seen() { return Err(not_seat()); }
        snapshot.admission.require_scope_for(&seat.log.db, current, epoch.unwrap_or(current), RequestKind::Write)?;
        Ok(current)
    }

    /// Every read a decision of `request` makes, fetched at the writer's last published [`DecisionSnapshot`] under a
    /// read admission. `None` when the writer publishes none, or the read fails: the writer then reads the write at its
    /// own head, where a failing read fails the write.
    async fn prefetch(&self, request: &GuardedWrite, claims: &VerifiedClaims, visibility: Option<&DecisionVisibility>) -> Option<Prefetched> {
        let snapshot = self.snapshot.borrow().clone()?;
        let snapshot = &snapshot.decision;
        let mut admission = Admission::read(&self.memory).ok()?;
        let reads = snapshot.prefetch(request, self.write_features, claims, visibility, &self.buffers, &mut admission).await.ok()?;
        Some(Prefetched { mark: snapshot.mark, reads, admission })
    }

    /// Admits a linearizable read under the seal: its fresh round is shared with every concurrent read and runs
    /// outside the submission queue; the cut it returns is then confirmed between commit groups, and the read returns
    /// only once the database covers every commit (`SeatLifecycle::confirm_cut`). Answers the cut the round answered
    /// at, which the read is at or above ([`rtdb_log::FreshCut::position`]).
    pub async fn confirm_read(&self) -> Result<rtdb_log::FreshCut> {
        let cut = self.fresh_cut().await?;
        self.request(|reply| Submission::Control(Box::new(ports::WriterControl::ConfirmRead { cut, reply }))).await?;
        Ok(cut)
    }

    /// Certifies the exact cut of the shared fresh round under the current writer.
    pub async fn certify_read_index(&self, scope: Option<super::ReadIndexScope>) -> Result<super::ReadIndex> {
        let cut = self.fresh_cut().await?;
        self.request(|reply| Submission::Control(Box::new(ports::WriterControl::CertifyReadIndex { cut, scope, reply }))).await
    }

    /// The cut of a fresh round sent after this call (`FreshProbe::cut`).
    async fn fresh_cut(&self) -> Result<rtdb_log::FreshCut> {
        let probe = self.fresh.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).clone();
        probe.ok_or_else(super::fresh::unprobed)?.cut().await
    }

    /// The applied head, under the same settled append boundary that the log confirms.
    pub async fn confirmed_head(&self) -> Result<HeadState> {
        Ok(self.planned_head().await?.0)
    }

    /// The confirmed head, and a publisher of what is built over it, planned against the chain's ledgers as the head's
    /// masks hold them.
    pub async fn planned_head(&self) -> Result<(HeadState, PlannedPublisher<'_>)> {
        let cut = self.fresh_cut().await?;
        let (head, mark) = self
            .request(|reply| Submission::Control(Box::new(ports::WriterControl::PlannedHead { cut, reply })))
            .await?;
        Ok((head, self.planned(mark)))
    }

    /// Settles and withdraws the writer between append groups; the caller then ends the writer epoch.
    pub async fn shutdown(&self) -> Result<()> {
        self.control(Control::Shutdown).await
    }

    pub async fn fence_for_move(&self) -> Result<Lsn> {
        self.control(Control::FenceForMove).await
    }

    async fn control<T>(&self, control: impl FnOnce(Reply<T>) -> Control) -> Result<T> {
        let (reply, result) = oneshot::channel();
        self.control.send(control(reply)).await.map_err(|_| pipeline_closed())?;
        result.await.map_err(|_| pipeline_closed())?
    }

    #[cfg(test)]
    pub(super) async fn inspect<T: Send + 'static>(
        &self, inspect: impl FnOnce(&WriterCore) -> T + Send + 'static,
    ) -> T {
        let (reply, result) = oneshot::channel();
        self.input
            .send(Submission::Inspect(Box::new(move |database| {
                let _ = reply.send(inspect(database));
            })))
            .await
            .map_err(|_| pipeline_closed())
            .unwrap();
        result.await.unwrap()
    }

    async fn request<T>(&self, submission: impl FnOnce(Reply<T>) -> Submission) -> Result<T> {
        let (reply, result) = oneshot::channel();
        self.input.send(submission(reply)).await.map_err(|_| pipeline_closed())?;
        result.await.map_err(|_| pipeline_closed())?
    }
}

#[async_trait::async_trait]
impl IngestPort for WriterHandle {
    async fn ingest(&self, batch: IngestBatch) -> Result<Ingested> {
        self.request(|reply| Submission::Ingest(Box::new(batch), reply)).await
    }

    async fn restart(&self, bound_at: u64) -> Result<SourceStart> {
        self.request(|reply| Submission::RestartSource { bound_at, reply }).await
    }

    async fn halt(&self, bound_at: u64, reason: HaltedReason) -> Result<()> {
        self.request(|reply| Submission::HaltSource { bound_at, reason, reply }).await
    }

    async fn lease_released(&self, generation: u64) -> Result<()> {
        self.request(|reply| Submission::LeaseReleased { generation, reply }).await
    }
}

impl WriterHandle {
    /// Commits a router change on an unsharded seat under the writer and erase-ledger fences of its plan.
    pub async fn commit_router(
        &self, writer_epoch: u64, planned: rtdb_fold_core::erasure::LedgerMark, request: RouterCommit,
    ) -> Result<Receipt> {
        self.request(|reply| Submission::Router { writer_epoch, planned, request: Box::new(Request::Router(request)), reply }).await
    }

    pub(super) async fn commit_router_calibration(
        &self, writer_epoch: u64, planned: rtdb_fold_core::erasure::LedgerMark, request: RouterCalibrationCommit,
    ) -> Result<Receipt> {
        self.request(|reply| Submission::Router {
            writer_epoch, planned, request: Box::new(Request::RouterCalibration(request)), reply,
        }).await
    }

    /// Commits retirement for the router models the completed erase audit named, on every shard that holds a copy of
    /// them: one witness per model for each database of `members`, the issuer and every shard database the erase's ledger
    /// entry names, which the purge waits on (SHARD-v2 ix-routers).
    pub async fn retire_erased_routers(
        &self, erased_at: Version, members: BTreeSet<Uuid>, models: BTreeSet<rtdb_value::id::Iid>,
    ) -> Result<BTreeSet<RouterRetirement>> {
        self.request(|reply| Submission::RetireRouters { erased_at, members, models, reply }).await
    }

    /// Runs one pass of the exact-cosine calibration of every shard writer that runs here (SHARD-v2 ix-routers): each owner measures
    /// the active generations of the places it owns and publishes the calibration through its own router port, under its own
    /// epoch. A database of one shard has no shard owner; its calibration is scheduled by `maintain_routers`. Answers how many
    /// calibrations it published.
    pub async fn calibrate_shard_routers(&self) -> Result<usize> {
        self.request(|reply| Submission::CalibrateRouters { reply }).await
    }

    /// Confirms, on every shard that runs here, the totals an erase at `erased_at` kept: one confirmation per total for each
    /// shard database of `members` that holds the carries of the places it owns, which the purge receipt lists and waits
    /// for (SHARD-v2 ix-guard, R28). A database of one shard has no shard to confirm and answers nothing.
    pub async fn confirm_kept_totals(
        &self, erased_at: Version, members: BTreeSet<Uuid>, carried: BTreeSet<rtdb_index::kept_total::KeptTotalIdentity>,
    ) -> Result<BTreeSet<rtdb_index::kept_total::KeptTotalIdentity>> {
        self.request(|reply| Submission::ConfirmKeptTotals { erased_at, members, carried, reply }).await
    }

    /// Fences, on every shard that runs here, the writes and flush of each shard database of `members` against the committed
    /// family mask of the erase by unit at `erased_at`, once the shard applied it, and answers each database's witness
    /// (SHARD-v2 R52, R53). A database of one shard has no shard to fence and answers nothing.
    pub async fn fence_owners(&self, erased_at: Version, members: BTreeSet<Uuid>) -> Result<BTreeSet<rtdb_fold_persisted::ledger::erase_ledger::OwnerFence>> {
        self.request(|reply| Submission::FenceOwners { erased_at, members, reply }).await
    }

    /// Logs, on every shard that runs here, the K11 completions `owed` names by owner database, purge passes of the erase by
    /// unit at `erased_at` that closed `units`, into each owner's own head, and writes the roots that record them (R60
    /// RE5(a)); answers one mark per (owner, pass) logged. A database of one shard owes none and answers nothing.
    pub async fn log_purges(
        &self, erased_at: Version, units: BTreeSet<[u8; 32]>, owed: BTreeMap<Uuid, BTreeSet<[u8; 16]>>,
    ) -> Result<BTreeSet<rtdb_fold_persisted::ledger::erase_ledger::PurgeMark>> {
        self.request(|reply| Submission::LogPurges { erased_at, units, owed, reply }).await
    }

    /// Publishes a job's output, planned against the chain's ledgers as `planned` records them, ordered between writes
    /// like a flush cut. Every derived publication of a Multi writer comes this way.
    pub async fn publish_job(&self, record: PublishRecord, planned: rtdb_fold_core::erasure::LedgerMark) -> Result<CatalogDecision> {
        self.request(|reply| Submission::Publication(Box::new(PublicationRequest::new(record, planned)), reply)).await
    }

    /// A publisher of what a builder makes over files it read under `planned`.
    pub fn planned(&self, planned: rtdb_fold_core::erasure::LedgerMark) -> PlannedPublisher<'_> {
        PlannedPublisher { pipeline: self, planned }
    }
}

/// A database's job loop (`rtdb_maintenance::jobs::JobDispatcher`) plans at the writer's newest root and publishes
/// each result through its pipeline.
#[async_trait::async_trait]
impl rtdb_maintenance::jobs::JobWriter for WriterHandle {
    async fn job_root(&self) -> Option<rtdb_maintenance::jobs::JobRoot> {
        WriterHandle::job_root(self).await
    }

    async fn owner_roots(&self) -> Vec<rtdb_maintenance::jobs::JobRoot> {
        WriterHandle::owner_job_roots(self).await
    }

    /// Home's root's jobs through the pipeline; a shard's into its own catalog, by its writer (SHARD-v2 §2, §5.1 K11).
    async fn publish_job(
        &self, root: &rtdb_maintenance::jobs::JobRoot, record: PublishRecord, planned: rtdb_fold_core::erasure::LedgerMark,
    ) -> Result<CatalogDecision> {
        match root.owner {
            None => WriterHandle::publish_job(self, record, planned).await,
            Some(owner) => self.publish_owner_job(rtdb_format::log_record::shard::ShardId(owner), record, planned).await,
        }
    }

    async fn maintain_routers(&self, cancellation: &CancellationToken) -> Result<()> {
        use rtdb_tx::typed::router_maintenance::{RouterMaintenance, plan_router_maintenance};
        if cancellation.is_cancelled() {
            return Ok(());
        }
        // A database of shards: each owner plans, measures and publishes its own places' calibrations through its own router port
        // (SHARD-v2 ix-routers); staging and activation of generations at N > 1 are not scheduled here.
        if self.sharded.load(std::sync::atomic::Ordering::Acquire) {
            return self.calibrate_shard_routers().await.map(drop);
        }
        let Role::Writer(epoch) = self.status().role else { return Ok(()) };
        let mut activation_pin = None;
        loop {
            let (head, publisher) = self.planned_head().await?;
            let action = plan_router_maintenance(&head, &self.buffers, &self.memory, || cancellation.is_cancelled()).await?;
            if cancellation.is_cancelled() { return Ok(()); }
            match action {
                Some(RouterMaintenance::AwaitingFlush) => return self.flush().await.map(drop),
                Some(RouterMaintenance::Commit(request)) => {
                    let activating = matches!(&request.change, RouterChange::Activate { .. });
                    if activating && activation_pin.is_none() {
                        activation_pin = Some(self.pin_read(head.cut().basis.version()).await?.0);
                        self.commit_router(epoch.0, publisher.planned, request).await?;
                        continue;
                    }
                    return self.commit_router(epoch.0, publisher.planned, request).await.map(drop);
                }
                Some(RouterMaintenance::Calibrate(target)) => {
                    let (_pin, held) = self.pin_read(target.activation()).await?;
                    let calibration = target.measure(&held, &self.buffers, &self.memory, &|_| true, || cancellation.is_cancelled()).await?;
                    if let Some(calibration) = calibration {
                        self.commit_router_calibration(epoch.0, publisher.planned, calibration).await?;
                    }
                    return Ok(());
                }
                None => return Ok(()),
            }
        }
    }
}

/// Passive: a builder's derived publications through a writer's pipeline, each planned against the erase ledgers as
/// `planned` records them, so the writer refuses one an erase overtook while it was built.
pub struct PlannedPublisher<'a> {
    pipeline: &'a WriterHandle,
    planned: rtdb_fold_core::erasure::LedgerMark,
}

#[async_trait::async_trait]
impl rtdb_fold_persisted::derived::DerivedPublisher for PlannedPublisher<'_> {
    async fn publish_derived(&self, record: PublishRecord) -> Result<CatalogDecision> {
        self.pipeline.publish_job(record, self.planned.clone()).await
    }
}

struct Staged {
    work: Work,
    write: Append,
}

pub(super) struct Append {
    genesis: Option<rtdb_tx::log_entry::GenesisAppend>,
    /// The version the grant gave the frame, which its entry carries to the append (SHARD-v1 A17).
    pub(super) version: Version,
    /// The log position the frame is appended at: today the stream's position of `version`, checked again at append.
    pub(super) at: Lsn,
    pub(super) entry: Entry<Record>,
    /// Rows removed by this control decision's head transition.
    head_removals: rtdb_fold_persisted::row_deadlines::RowRemovals,
    automatic_expiries: BTreeMap<rtdb_fold_persisted::row_deadlines::ExpiryDeadline, bool>,
    reaction_edits: bool,
    /// An earlier automatic deadline armed by the exact acknowledged record.
    armed_expiry_micros: Option<i64>,
    pub(super) admit_before: Option<Timestamp>,
    /// The unpublished bytes this batch reserved at admission, released once it applies.
    pub(super) _admission: Option<Admission>,
}

pub(super) struct Authority {
    db_log: SegmentLog,
    row_deadline_store: Option<RegisterStore>,
    reaction_head: Option<rtdb_tx::transact::HeadState>,
    owner_reactions: Option<row_deadlines::OwnerReactions>,
    restore: u64,
    census_fence_reader: Option<Arc<dyn crate::CensusFenceReader>>,
    memory: Arc<rtdb_budget::memory::MemoryBudget>,
    due_reporter: Option<Arc<dyn crate::due::DueReporter>>,
    pub(super) writer_epoch: AppendAuthority,
    next: Lsn,
    /// The writer's stream map, which places each frame it appends on the version line.
    stream: FrameCoordinates,
    budget: LogBudget,
}

pub(super) struct Appended {
    /// The `hi` the keepers witnessed at this append: a before-T write's verdict. `MAX` where nothing witnessed it,
    /// which refuses every before-T write.
    upper: Timestamp,
    accepted: Acknowledged<Append>,
    frame_digests: Vec<[u8; 32]>,
    restore_opening: Option<rtdb_history::frame_header::RestoredRecordOpening>,
}

impl Authority {
    /// The newest keeper-witnessed lower bound on now: a before-T write is known late once it reaches T, with no clock
    /// of this node's read. `MIN` before anything was witnessed, which refuses nothing early.
    pub(super) fn witnessed_lower(&self) -> Timestamp {
        self.db_log.seat().and_then(|seat| seat.witnessed.latest()).map_or(Timestamp::MIN, |witness| Timestamp(witness.lo))
    }

    /// One batch with nothing of this authority's in flight: [`Self::prepare`], [`Self::send`] (waiting for room while
    /// the seat is full), then its outcome: the clock bound after the append and the digest of the last record's bytes.
    pub(super) async fn append(
        &mut self,
        writes: Vec<Append>,
        reserve: u64,
    ) -> std::result::Result<Appended, AttemptError> {
        let mut batch = self.prepare(writes, reserve).await?;
        loop {
            match self.send(batch, AppendKind::Other).await {
                Sending::Sent(sent) => return sent.await.map_err(AppendFailed::into_error),
                Sending::Busy(prepared) => {
                    batch = prepared;
                    self.db_log.ready().await;
                }
                Sending::Refused(error, _) => return Err(error),
            }
        }
    }

    /// Resolves once a send would claim (`SegmentLog::ready`): only with nothing of this authority's in flight.
    pub(super) async fn ready(&self) {
        self.db_log.ready().await;
    }

    /// Encodes the next group without claiming positions and checks its clock, byte budget and census fence.
    /// Deadline transitions remain ordered alongside the sealed frames until the exact keeper group is sent.
    pub(super) async fn prepare(
        &mut self,
        writes: Vec<Append>,
        reserve: u64,
    ) -> std::result::Result<Prepared, AttemptError> {
        let expected = writes.last().ok_or_else(|| AttemptError::Local(order_error("The append group is empty")))?.at;
        let mut records = Vec::with_capacity(writes.len());
        let mut frame_digests = Vec::with_capacity(writes.len());
        let mut restore_opening = None;
        let mut tail = [0; 32];
        let mut writes = writes;
        let singleton = writes.len() == 1;
        for (offset, write) in writes.iter_mut().enumerate() {
            if !acknowledged::admits_entry(self.next.0, offset, write.at.0, self.writer_epoch.epoch.0, write.entry.epoch.0) {
                return Err(AttemptError::Local(order_error(
                    "The append group must follow the acknowledged prefix under the active writer epoch",
                )));
            }
            if !places_version(self.stream, write) {
                return Err(AttemptError::Local(order_error("A frame's append position does not hold the version its grant gave it")));
            }
            let frame = if let Some(genesis) = &write.genesis {
                if !singleton {
                    return Err(AttemptError::Local(order_error("Genesis occupies a singleton batch")));
                }
                self.db_log.encode_genesis(write.at, self.stream, &mut write.entry, genesis).await
            } else {
                self.db_log.encode(write.at, self.stream, &mut write.entry).await
            }.map_err(AttemptError::Local)?;
            if let Some(opening) = frame.restore_opening {
                restore_opening = Some(opening);
            }
            frame_digests.push(frame.digest);
            tail = Sha256::digest(&frame.accepted).into();
            records.push((write.at, frame.record));
        }
        let lower = self.witnessed_lower();
        let cutoff = writes.iter().filter_map(|write| write.admit_before).min();
        if cutoff.is_some_and(|cutoff| lower >= cutoff) {
            if writes.iter().any(|write| matches!(write.entry.record, Record::Shard(ShardRecord::Reservation {
                event: ReservationEvent::Ended, ..
            }))) {
                return Err(AttemptError::BeforeAppend(rtdb_tx::transact::reservation_refused(rtdb_typed::reservation::Refusal::Expired)));
            }
            return Err(AttemptError::Local(Anomaly::from_code(crate::errors::SHARD_LATE, "The batch missed its admission deadline")));
        }
        let charges: Vec<_> = records.iter().map(|(_, record)| retained_charge(record.bytes.len())).collect();
        let append = if writes.iter().any(|write| {
            write.entry.sections.section(<rtdb_fold_persisted::sections::TxBatch as rtdb_value::schema::Schema>::NAME).is_some()
        }) {
            LogAppend::Transaction
        } else {
            let sections = &writes[0].entry.sections;
            if sections.section(<rtdb_fold_persisted::sections::CatalogPublish as rtdb_value::schema::Schema>::NAME).is_some()
                || sections.section(<rtdb_fold_persisted::sections::RootPublish as rtdb_value::schema::Schema>::NAME).is_some()
                || sections.section(<rtdb_fold_persisted::sections::Removed as rtdb_value::schema::Schema>::NAME).is_some()
                || sections.section(<rtdb_fold_persisted::sections::FlushCut as rtdb_value::schema::Schema>::NAME).is_some()
                || sections.section(<rtdb_fold_persisted::sections::SketchesDropped as rtdb_value::schema::Schema>::NAME).is_some()
            {
                LogAppend::Flush
            } else if sections.section(<rtdb_history::lineage::ForkReleased as rtdb_value::schema::Schema>::NAME).is_some()
                || sections.section(<rtdb_fold_persisted::sections::HistoryPinReleased as rtdb_value::schema::Schema>::NAME).is_some()
                || sections.section(<rtdb_fold_persisted::sections::LineageMask as rtdb_value::schema::Schema>::NAME).is_some()
            {
                LogAppend::Settlement
            } else {
                LogAppend::Control
            }
        };
        let bytes = charges.iter().sum::<u64>().saturating_add(reserve);
        self.budget.admit(bytes, append).map_err(AttemptError::Local)?;
        self.budget.charged(charges.iter().sum());
        if let Some(seat) = self.db_log.seat() {
            let cell = Cell::new(seat.log.db.cell.as_str());
            let db = Db(self.db_log.database);
            if let Some(reader) = &self.census_fence_reader
                && let Some(fence) = reader.read(&cell, db).await.map_err(AttemptError::BeforeAppend)?
            {
                let fence = Timestamp(fence);
                if writes.iter().any(|write| record_min_commit_ts(&write.entry.record, &write.entry.sections).is_some_and(|ts| ts < fence)) {
                    return Err(AttemptError::BeforeAppend(census_fence_advanced()));
                }
            }
        }
        use rtdb_fold_persisted::sections::TxBatch;
        use rtdb_value::schema::Schema;

        if writes.iter().any(|write| write.entry.sections.section(TxBatch::NAME).is_some()) {
            self.open_owner_reactions().await.map_err(AttemptError::BeforeAppend)?;
        }
        let row_deadlines = row_deadlines::DeadlineBatch::from_writes(
            &mut writes, self.row_deadline_store.as_ref(), self.restore, self.owner_reactions.as_ref(),
        ).map_err(AttemptError::BeforeAppend)?;
        let cut = acknowledged::Cut { log_number: self.db_log.number(), epoch: self.writer_epoch.epoch.0, through: expected.0 };
        self.next = next(expected).map_err(AttemptError::Local)?;
        Ok(Prepared { records, row_deadlines, cut, writes, charges, tail, frame_digests, restore_opening })
    }

    /// Claims the next unguarded group immediately (Logkeeper API-v1 §5.4).
    /// A group carrying deadline transitions holds the send queue while it reserves, appends and settles its packets.
    pub(super) async fn send(&self, batch: Prepared, kind: AppendKind) -> Sending {
        if batch.row_deadlines.is_some() {
            let Some(writer) = self.deadline_writer() else {
                return Sending::Refused(AttemptError::BeforeAppend(no_writer()), batch);
            };
            let landed = async move {
                let deadlines = batch.row_deadlines.as_ref().expect("checked deadline group");
                match writer.append(deadlines, &batch.records, kind).await {
                    Ok((head, upper)) => batch.acknowledge(head, upper),
                    Err(row_deadlines::DeadlineAppendFailure::Unsent(error)) =>
                        Err(AppendFailed::Definite { error, batch: Box::new(batch) }),
                    Err(row_deadlines::DeadlineAppendFailure::Unknown(error)) => Err(AppendFailed::Unknown(error)),
                }
            };
            return Sending::Sent(Sent { holds: true, landed: Box::pin(landed) });
        }
        let pending = match self.db_log.send(batch.records.clone(), kind).await {
            Ok(Claim::Sent(pending)) => pending,
            Ok(Claim::Busy) => return Sending::Busy(batch),
            Err(error) => return Sending::Refused(AttemptError::SegmentLog(error), batch),
        };
        let holds = pending.holds();
        let landed = async move {
            let (head, witnessed) = match pending.await {
                Ok(landed) => landed,
                Err(AppendFailure::Definite(error)) =>
                    return Err(AppendFailed::Definite { error: AttemptError::SegmentLog(error), batch: Box::new(batch) }),
                Err(AppendFailure::Unknown(error)) => return Err(AppendFailed::Unknown(AttemptError::SegmentLog(error))),
            };
            let upper = witnessed.map_or(Timestamp::MAX, |witness| Timestamp(witness.hi));
            batch.acknowledge(head, upper)
        };
        Sending::Sent(Sent { holds, landed: Box::pin(landed) })
    }
}

/// A batch encoded and checked for the log by [`Authority::prepare`], not yet claimed.
pub(super) struct Prepared {
    records: Vec<(Lsn, logkeeper_contract::Record)>,
    row_deadlines: Option<row_deadlines::DeadlineBatch>,
    cut: acknowledged::Cut,
    writes: Vec<Append>,
    charges: Vec<u64>,
    tail: [u8; 32],
    frame_digests: Vec<[u8; 32]>,
    restore_opening: Option<rtdb_history::frame_header::RestoredRecordOpening>,
}

impl Prepared {
    fn acknowledge(self, head: Lsn, upper: Timestamp) -> std::result::Result<Appended, AppendFailed> {
        let Self { cut, writes, charges, tail, frame_digests, restore_opening, .. } = self;
        let accepted = acknowledged::bind(cut, head.0, writes, charges, tail).ok_or_else(|| {
            AppendFailed::Unknown(AttemptError::Local(order_error("The log acknowledged a different group head")))
        })?;
        Ok(Appended { upper, accepted, frame_digests, restore_opening })
    }
}

/// A prepared batch's claim on the log ([`Authority::send`]).
pub(super) enum Sending {
    Sent(Sent),
    /// Nothing claimed: the seat is rolling or its pipeline is full.
    Busy(Prepared),
    /// Nothing claimed: the log refused the claim before sending anything.
    Refused(AttemptError, Prepared),
}

/// A batch in flight: its outcome resolves after every batch sent before it (Logkeeper API-v1 §5.4).
pub(super) struct Sent {
    /// Nothing may be sent behind it until it returns: the rest of it waits for a roll in place, or it settles a
    /// row-deadline reservation on the head.
    holds: bool,
    landed: std::pin::Pin<Box<dyn std::future::Future<Output = std::result::Result<Appended, AppendFailed>> + Send>>,
}

impl std::future::Future for Sent {
    type Output = std::result::Result<Appended, AppendFailed>;

    fn poll(mut self: std::pin::Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> std::task::Poll<Self::Output> {
        self.landed.as_mut().poll(cx)
    }
}

/// How a sent batch failed (Logkeeper API-v1 §5.4).
pub(super) enum AppendFailed {
    /// No member holds any of it: it may be sent again, as prepared, from its first position.
    Definite { error: AttemptError, batch: Box<Prepared> },
    /// It, or part of it, may be held, or it landed and what follows its append failed: only the writer's recovery
    /// settles it. Unknown on any member of a batch is unknown for the whole batch.
    Unknown(AttemptError),
}

impl AppendFailed {
    fn into_error(self) -> AttemptError {
        match self {
            Self::Definite { error, .. } => error,
            Self::Unknown(error) => error,
        }
    }
}

fn census_fence_advanced() -> Anomaly {
    Anomaly::from_code(crate::errors::READ_FENCE, "The census read fence advanced past the batch's commit time; retry")
}

pub fn record_min_commit_ts(record: &Record, sections: &rtdb_history::Entry) -> Option<Timestamp> {
    if let Some(TransactionRecord::Tx(tx)) = TransactionRecord::from_entry(sections).ok().flatten() {
        return Some(tx.commit_ts());
    }
    match record {
        // A cross-shard decision carries the shares it commits (SHARD-v2 §4): the earliest commit time of them.
        Record::Shard(record) => rtdb_tx::log_entry::carried_shares(record).into_iter().filter_map(|share| {
            let TransactionRecord::Tx(tx) = rtdb_tx::log_entry::share_transaction(share).ok()?;
            Some(tx.commit_ts())
        }).min(),
        _ => None,
    }
}

/// The append attempt failure that the deadline port shares with its caller.
pub enum AttemptError {
    BeforeAppend(Anomaly),
    Local(Anomaly),
    SegmentLog(SegmentLogError),
}

struct Writer {
    database: WriterCore,
    status: Observations,
    input: mpsc::Receiver<Submission>,
    controls: mpsc::Receiver<Control>,
}

impl Writer {
    async fn run(self) {
        let Self { mut database, status, mut input, mut controls } = self;
        let mut barrier = None;
        let mut pending = None;
        // The Exact seals of a database of shards: a typed submit's task sends its receipt here once its answer, which
        // follows durability, arrived, and the actor seals it between submissions (SHARD-v2 GroupCommitQueuedWrites).
        let (seal_jobs, mut seals) = mpsc::unbounded_channel::<SealJob>();
        // The flush cut whose files are uploading while groups go on committing, and the derived publications it holds back.
        let mut upload: Option<AbortOnDropHandle<Result<UploadedCut>>> = None;
        let mut waiting = Waiting::default();
        #[cfg(test)]
        {
            waiting.held = Arc::clone(&database.write_state.waiting_held);
        }
        loop {
            // A database of shards starts every writer an operation left at rest again, over the queues it kept, and lets a
            // lane ask a flush; at N = 1 no runtime is running.
            let flush_due = if database.is_sharded() {
                let plane = database.plane();
                Some(plane.tick(&mut database))
            } else {
                None
            };
            let expiry_delay = database.row_expiry_delay();
            let monotonic = database.monotonic();
            let submission = if let Some(control) = pending.take() {
                match control {
                    Control::Shutdown(reply) => Submission::Shutdown(reply),
                    Control::FenceForMove(reply) => Submission::FenceForMove(reply),
                }
            } else if let Some(submission) = barrier.take() {
                submission
            } else {
                tokio::select! {
                    submission = input.recv() => match submission {
                        Some(submission) => submission,
                        None => return,
                    },
                    control = controls.recv() => {
                        if control.is_none() { return; }
                        pending = control;
                        continue;
                    }
                    Some((receipt, reply)) = seals.recv() => {
                        let result = Box::pin(database.plane().seal(&mut database, receipt)).await;
                        let _ = reply.send(result);
                        continue;
                    }
                    uploaded = async { upload.as_mut().expect("guarded by the branch condition").await }, if upload.is_some() => {
                        upload = None;
                        Box::pin(finish_cut(&mut database, &status, uploaded, &mut waiting)).await;
                        continue;
                    }
                    () = async { flush_due.as_ref().expect("guarded by the branch condition").notified().await }, if flush_due.is_some() => {
                        if let Err(error) = Box::pin(database.plane().enforce_flush(&mut database)).await {
                            tracing::warn!(code = %error.code.name, "A shard's flush its own bytes asked did not finish; the next batch asks it again");
                        }
                        status.publish(&database);
                        continue;
                    }
                    () = async { monotonic.sleep(expiry_delay.expect("armed row expiry")).await }, if expiry_delay.is_some() => {
                        match Box::pin(database.sweep_row_expiry_page()).await {
                            Ok(true) if upload.is_none() => upload = start_cut(&mut database).await,
                            Ok(_) => {}
                            Err(error) => {
                                tracing::warn!(code = %error.code.name, "The row expiry sweep will retry");
                                database.defer_row_expiry();
                            }
                        }
                        status.publish(&database);
                        continue;
                    }
                }
            };
            match &submission {
                Submission::Shutdown(_) | Submission::FenceForMove(_) => {
                    // The `FlushCut` stays in the log, and the next writer resumes the cut.
                    if let Some(handle) = upload.take() {
                        handle.abort();
                    }
                    for (_, _, reply) in waiting.drain() {
                        let _ = reply.send(Err(no_writer()));
                    }
                }
                Submission::Flush(_) | Submission::Park(_) | Submission::AfterCut(_) => {
                    if let Some(handle) = upload.take() {
                        Box::pin(finish_cut(&mut database, &status, handle.await, &mut waiting)).await;
                    }
                }
                _ => {}
            }
            // A database of more than one shard routes its writes to the queues of the shard writers, each running as its
            // own task and answering for itself, and flushes and parks through them (SHARD-v1 §3, §8); at N = 1 no runtime
            // is running and every submission takes today's path.
            let submission = if database.is_sharded() {
                match submission {
                    Submission::Write(Work { request, origin, .. }) => {
                        match database.require_speculative_basis(origin.basis_generation()) {
                            Ok(()) if request.adapter_submit().is_some_and(|(_, submit)| submit.has_reaction_edits()) =>
                                Box::pin(database.plane().write_reaction(&mut database, &seal_jobs, request, origin)).await,
                            Ok(()) => Box::pin(database.plane().write(&mut database, &seal_jobs, request, origin)).await,
                            Err(error) => origin.refuse(error),
                        }
                        continue;
                    }
                    Submission::Flush(reply) => {
                        let result = Box::pin(database.plane().flush(&mut database)).await;
                        status.publish(&database);
                        let _ = reply.send(result);
                        continue;
                    }
                    Submission::Park(reply) => {
                        let result = Box::pin(database.plane().park(&mut database)).await;
                        status.publish(&database);
                        let _ = reply.send(result);
                        continue;
                    }
                    submission => submission,
                }
            } else {
                submission
            };
            match submission {
                Submission::Write(work) if work.batchable() => {
                    Box::pin(burst(&mut database, &status, &mut input, &mut barrier, &mut controls, &mut pending, work)).await;
                    if upload.is_none() {
                        upload = start_cut(&mut database).await;
                        status.publish(&database);
                    }
                    status.publish(&database);
                }
                Submission::Write(work) => {
                    let Work { request, mut origin, .. } = work;
                    let resolved = Box::pin(database.apply_serial_transaction(
                        &request, origin.transaction(), origin.basis_generation(),
                    )).await;
                    status.publish(&database);
                    let result = resolved.map(|resolved| {
                        if let Some(position) = resolved.new_position {
                            status.notify_decided(&mut origin, position);
                        }
                        resolved.receipt
                    });
                    Box::pin(origin.reply(&database, result)).await;
                    if upload.is_none() {
                        upload = start_cut(&mut database).await;
                        status.publish(&database);
                    }
                }
                Submission::Shutdown(reply) => {
                    let result = Box::pin(async { database.writes().shutdown_writer().await }).await;
                    status.publish(&database);
                    let _ = reply.send(result);
                }
                Submission::FenceForMove(reply) => {
                    let result = Box::pin(database.seat_lifecycle().fence_for_move()).await;
                    status.publish(&database);
                    let _ = reply.send(result);
                }
                Submission::Control(control) => Box::pin(control.execute(&mut database, &status)).await,
                Submission::AfterCut(control) => Box::pin(control.execute(&mut database, &status)).await,
                #[cfg(test)]
                Submission::Inspect(inspect) => inspect(&database),
                Submission::Flush(reply) => {
                    let result = Box::pin(async { database.flush_writer().flush().await }).await;
                    status.publish(&database);
                    let _ = reply.send(result);
                }
                Submission::Park(reply) => {
                    let result = Box::pin(async { database.flush_writer().park().await }).await;
                    status.publish(&database);
                    let _ = reply.send(result);
                }
                Submission::BindSource { retry_key, request, reply } => {
                    let result = Box::pin(async {
                        database.source_ingest().bind_source(&retry_key, *request).await
                    }).await;
                    status.publish(&database);
                    let _ = reply.send(result);
                }
                Submission::UnbindSource { retry_key, reply } => {
                    let result = Box::pin(async { database.source_ingest().unbind_source(&retry_key).await }).await;
                    status.publish(&database);
                    let _ = reply.send(result);
                }
                Submission::RestartSource { bound_at, reply } => {
                    let result = Box::pin(async { database.source_ingest().restart_source(bound_at).await }).await;
                    status.publish(&database);
                    let _ = reply.send(result);
                }
                Submission::HaltSource { bound_at, reason, reply } => {
                    let result = Box::pin(async { database.source_ingest().halt_source(bound_at, reason).await }).await;
                    status.publish(&database);
                    let _ = reply.send(result);
                }
                Submission::LeaseReleased { generation, reply } => {
                    let result = Box::pin(async { database.source_ingest().lease_released(generation).await }).await;
                    status.publish(&database);
                    let _ = reply.send(result);
                }
                Submission::Ingest(batch, reply) => {
                    let result = Box::pin(async { database.source_ingest().ingest(*batch).await }).await;
                    status.publish(&database);
                    let _ = reply.send(result);
                }
                Submission::Router { writer_epoch, planned, request, reply } => {
                    let result = Box::pin(database.writes().apply_router(writer_epoch, &planned, *request)).await;
                    status.publish(&database);
                    let _ = reply.send(result);
                }
                Submission::RetireRouters { erased_at, members, models, reply } => {
                    let result = Box::pin(database.writes().retire_erased_routers(erased_at, members, models)).await;
                    status.publish(&database);
                    let _ = reply.send(result);
                }
                Submission::CalibrateRouters { reply } => {
                    let result = Box::pin(database.writes().calibrate_shard_routers()).await;
                    status.publish(&database);
                    let _ = reply.send(result);
                }
                Submission::ConfirmKeptTotals { erased_at, members, carried, reply } => {
                    let result = Box::pin(database.writes().confirm_kept_totals(erased_at, members, carried)).await;
                    status.publish(&database);
                    let _ = reply.send(result);
                }
                Submission::FenceOwners { erased_at, members, reply } => {
                    let result = Box::pin(database.writes().fence_owners(erased_at, members)).await;
                    status.publish(&database);
                    let _ = reply.send(result);
                }
                Submission::LogPurges { erased_at, units, owed, reply } => {
                    let result = Box::pin(database.writes().log_purges(erased_at, units, owed)).await;
                    status.publish(&database);
                    let _ = reply.send(result);
                }
                Submission::Publication(record, reply) => {
                    if upload.is_none() {
                        upload = start_cut(&mut database).await;
                        status.publish(&database);
                    }
                    if upload.is_some() {
                        let class = {
                            let head = database.head();
                            let rewrite = rtdb_maintenance::cap_rewrite(head.catalog(), &head.meta, record.record()).await.unwrap_or_else(|error| {
                                tracing::warn!(code = %error.code.name, "A derived publication's cap rewrite could not be classified; it waits as a compaction");
                                None
                            });
                            DerivedClass::of(record.record(), |erase| database.erasure().erasure_deadline(erase), rewrite)
                        };
                        if let Err((_, reply)) = waiting.offer(class, record, reply) {
                            let _ = reply.send(Err(Anomaly::from_code(crate::errors::DERIVED_WAITING_FULL,
                                "Derived publications are waiting for the flush cut in progress")));
                        }
                    } else {
                        let result = Box::pin(database.flush_writer().publish_derived(*record)).await;
                        status.publish(&database);
                        let _ = reply.send(result);
                    }
                }
            }
        }
    }
}

/// A typed submit's durable receipt, waiting for the actor to seal it, and the reply it owes.
pub type SealJob = (Receipt, Reply<(Receipt, Option<rtdb_log::sealed_frame::SealedFrame>)>);

/// Captures a flush cut between append groups, then uploads its files while the actor accepts more work.
async fn start_cut(database: &mut WriterCore) -> Option<AbortOnDropHandle<Result<UploadedCut>>> {
    let begun = Box::pin(async {
        let Ok(writer_epoch) = database.authority() else { return Ok(None) };
        database.flush_writer().begin_cut(writer_epoch, super::flush::Trigger::Policy).await
    }).await;
    match begun {
        Ok(cut) => cut.map(|cut| AbortOnDropHandle::new(tokio::spawn(cut.upload()))),
        Err(error) => {
            tracing::warn!(code = %error.code.name, "A flush cut did not begin; the next group retries it");
            None
        }
    }
}

/// Appends an uploaded cut's publications and its `RootPublish` between append groups, then admits what waited for it:
/// erasure rewrites, then a catalog-only root, then the other derived publications.
async fn finish_cut(
    database: &mut WriterCore,
    status: &Observations,
    uploaded: std::result::Result<Result<UploadedCut>, tokio::task::JoinError>,
    waiting: &mut Waiting,
) {
    let finished = match uploaded {
        Ok(Ok(uploaded)) => match database.authority() {
            Ok(writer_epoch) => Box::pin(database.flush_writer().finish_cut(writer_epoch, uploaded)).await.map(drop),
            Err(error) => Err(error),
        },
        Ok(Err(error)) => Err(error),
        Err(_) => Err(Anomaly::from_code(crate::errors::FLUSH, "The flush cut's upload stopped")),
    };
    if let Err(error) = finished {
        tracing::warn!(code = %error.code.name, "A flush cut did not finish; the next group resumes it");
    }
    let mut resealed = false;
    for (class, record, reply) in waiting.drain() {
        if !matches!(class, DerivedClass::Erasure { .. }) && !std::mem::replace(&mut resealed, true)
            && let Ok(writer_epoch) = database.authority()
            && let Err(error) = Box::pin(database.flush_writer().publish_catalog(writer_epoch)).await
        {
            tracing::warn!(code = %error.code.name, "A catalog-only root after a flush cut was not published; the next gap retries it");
        }
        let result = Box::pin(database.flush_writer().publish_derived(*record)).await;
        status.publish(database);
        let _ = reply.send(result);
    }
    if !resealed
        && let Ok(writer_epoch) = database.authority()
        && let Err(error) = Box::pin(database.flush_writer().publish_catalog(writer_epoch)).await
    {
        tracing::warn!(code = %error.code.name, "A catalog-only root after a flush cut was not published; the next gap retries it");
    }
    status.publish(database);
}

/// Which derived publications a flush cut admits first once it is published: by deadline, so a backlog of compactions
/// never holds an erasure past its δ_e, then the cap rewrites that give a fork's accelerators back.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum DerivedClass {
    /// A rewrite that absorbs an erase, admitted by that erase's δ_e: a fork child has one open for each erase of its
    /// own and each ancestor notice it applied. An erase whose δ_e cannot be read is due now.
    Erasure { deadline: Timestamp },
    /// A cap rewrite of a table whose files carry derived indexes, which its partition's accelerators wait for.
    RestoreIndexes,
    Compaction,
    /// A rewrite that removes one file the compaction horizon emptied, which frees storage and nothing else.
    Horizon,
    /// A cap rewrite of a table no accelerator answers for.
    Materialize,
}

impl DerivedClass {
    /// `rewrite` is what [`rtdb_maintenance::cap_rewrite`] answered for `record`.
    pub(super) fn of(
        record: &PublishRecord, deadline_of: impl Fn(rtdb_value::coord::Version) -> Result<Timestamp>, rewrite: Option<CapRewrite>,
    ) -> Self {
        let publication = record.publication();
        if let Some(erase) = publication.absorbs_erase {
            let deadline = deadline_of(erase).unwrap_or_else(|error| {
                tracing::error!(metric = "rtdb_erasure_deadline_unknown", erase = erase.0, %error,
                    "An erasure rewrite's deadline is unknown; it is admitted as due now");
                Timestamp::MIN
            });
            Self::Erasure { deadline }
        } else if let Some(rewrite) = rewrite {
            match rewrite {
                CapRewrite::Indexed => Self::RestoreIndexes,
                CapRewrite::Unindexed => Self::Materialize,
            }
        } else if publication.horizon.is_some() && publication.tail.is_none() && publication.inputs.len() == 1
            && publication.outputs.is_empty()
        {
            Self::Horizon
        } else {
            Self::Compaction
        }
    }
}

const WAITING_CAPACITY: usize = 16;

/// Passive: the bounded slot of derived publications a flush cut in progress holds back.
#[derive(Default)]
pub(super) struct Waiting {
    entries: Vec<(DerivedClass, u64, Box<PublicationRequest>, Reply<CatalogDecision>)>,
    arrivals: u64,
    #[cfg(test)]
    held: Arc<std::sync::atomic::AtomicUsize>,
}

impl Waiting {
    /// Holds `record` until the cut is published, or hands it back when the slot is full.
    pub(super) fn offer(&mut self, class: DerivedClass, record: Box<PublicationRequest>, reply: Reply<CatalogDecision>)
        -> std::result::Result<(), (Box<PublicationRequest>, Reply<CatalogDecision>)>
    {
        if self.entries.len() >= WAITING_CAPACITY {
            return Err((record, reply));
        }
        self.arrivals += 1;
        self.entries.push((class, self.arrivals, record, reply));
        #[cfg(test)]
        self.held.store(self.entries.len(), std::sync::atomic::Ordering::SeqCst);
        Ok(())
    }

    /// Every waiting publication, in admission order: by class, erasures by deadline, then by arrival.
    pub(super) fn drain(&mut self) -> Vec<(DerivedClass, Box<PublicationRequest>, Reply<CatalogDecision>)> {
        let mut entries = std::mem::take(&mut self.entries);
        #[cfg(test)]
        self.held.store(0, std::sync::atomic::Ordering::SeqCst);
        entries.sort_by_key(|(class, arrival, ..)| (*class, *arrival));
        entries.into_iter().map(|(class, _, record, reply)| (class, record, reply)).collect()
    }
}

/// One batch of a burst in flight (Logkeeper API-v1 §5.4): the writes it carries, in position order, and its outcome.
struct InFlight {
    waiters: Vec<Work>,
    writer_epoch: AppendAuthority,
    sent: Sent,
}

/// Decides the batchable writes queued with `first` and every one that arrives while the burst runs, in arrival order on
/// the speculative head, and keeps several of their batches in flight (Logkeeper API-v1 §5.4): each batch claims its
/// positions when it is sent, in position order, and is published when it lands, oldest first, each write answered
/// with its own receipt.
///
/// - The seat bounds the batches in flight (`LogConfig::pipeline_depth`): a send it refuses `Busy` claims nothing, and
///   the burst sends it again once the oldest batch in flight returned, or, with none in flight, once the seat is ready.
/// - A group carrying row-deadline transitions can reserve a head once older appends have returned, and holds later
///   sends through settlement. A group the seat sends the rest of only after a roll in place also holds later sends.
/// - When a batch fails, every later batch in flight fails behind it. If no member holds any of them, they are sent
///   again, once per burst, as prepared, from the first one's position, where the log rewound its claims; a batch
///   refused `Gap` meanwhile is sent after them. Otherwise each later batch's writes are withdrawn (definite) or unknown,
///   and the writer recovers once, reading the end the reseal settled every batch at, and appends again after it.
async fn burst(
    database: &mut WriterCore,
    status: &Observations,
    input: &mut mpsc::Receiver<Submission>,
    barrier: &mut Option<Submission>,
    controls: &mut mpsc::Receiver<Control>,
    pending: &mut Option<Control>,
    first: Work,
) {
    let capacity = database.write_view().burst_capacity();
    let pipeline_depth = database.db_log.seat().and_then(|seat| seat.log.append_capacity())
        .map_or(0, |capacity| capacity.pipeline_depth().get());
    let clock = database.monotonic();
    let mut queued = vec![first];
    fill(input, barrier, &mut queued, capacity);
    let mut staged = VecDeque::new();
    let mut joined = JoinedRetries::default();
    stage_batch(database, &mut staged, &mut joined, queued).await;
    publish_decided(database, status, &mut staged);
    let mut authority: Option<Authority> = None;
    // Batches prepared and not claimed yet, in position order: refused `Busy` or `Gap`, or sent again after a failure.
    let mut unclaimed: VecDeque<(Vec<Work>, Prepared)> = VecDeque::new();
    let mut flight: VecDeque<InFlight> = VecDeque::new();
    // A send refused with batches in flight: nothing is sent until they return.
    let mut stalled = false;
    // A failure before any claim: nothing more is sent, and once the batches in flight return the writer recovers.
    let mut stopped: Option<(Vec<Work>, AttemptError)> = None;
    let mut resent = false;
    let mut input_open = true;
    let mut controls_open = true;
    loop {
        if flight.is_empty() {
            stalled = false;
        }
        while stopped.is_none() && !stalled && !flight.back().is_some_and(|batch| batch.sent.holds) {
            if authority.is_none() {
                let Some(front) = staged.front() else { break };
                match database.write_view().append_authority(front.write.entry.epoch) {
                    Ok(fresh) => authority = Some(fresh),
                    Err(error) => {
                        stopped = Some((Vec::new(), AttemptError::Local(error)));
                        break;
                    }
                }
            }
            let Some(authority) = authority.as_mut() else { break };
            let (waiters, batch) = match unclaimed.pop_front() {
                Some(unclaimed) => unclaimed,
                None => {
                    let Some(front) = staged.front() else { break };
                    let mut writes: Vec<Append> = Vec::new();
                    let mut waiters: Vec<Work> = Vec::new();
                    let mut position = front.write.at;
                    while writes.len() < capacity
                        && staged.front().is_some_and(|next| next.write.at == position)
                    {
                        let Staged {
                            work,
                            write,
                        } = staged.pop_front().expect("checked queue");
                        position = Lsn(write.at.0.saturating_add(1));
                        writes.push(write);
                        waiters.push(work);
                    }
                    match authority.prepare(writes, 0).await {
                        Ok(batch) => (waiters, batch),
                        Err(error) => {
                            stopped = Some((waiters, error));
                            break;
                        }
                    }
                }
            };
            if batch.row_deadlines.is_some() && !flight.is_empty() {
                unclaimed.push_front((waiters, batch));
                break;
            }
            match authority.send(batch, AppendKind::Submits).await {
                Sending::Sent(sent) => {
                    flight.push_back(InFlight { waiters, writer_epoch: authority.writer_epoch, sent });
                    tracing::debug!(target: "rtdb::writer::burst", database = %database.options.database, batches_in_flight = flight.len(), pipeline_depth);
                }
                Sending::Busy(batch) => {
                    unclaimed.push_front((waiters, batch));
                    break;
                }
                Sending::Refused(error, batch) => {
                    if flight.is_empty() {
                        stopped = Some((waiters, error));
                    } else {
                        unclaimed.push_front((waiters, batch));
                        stalled = true;
                    }
                    break;
                }
            }
        }
        let occupied = staged.len()
            + joined.len()
            + flight.iter().map(|batch| batch.waiters.len()).sum::<usize>()
            + unclaimed.iter().map(|(waiters, _)| waiters.len()).sum::<usize>();
        let Some(front) = flight.front_mut() else {
            if let Some((waiters, error)) = stopped.take() {
                status.snapshot.send_replace(None);
                withdraw_unclaimed(&mut joined, &mut unclaimed);
                fail(database, status, &mut staged, &mut joined, waiters, error).await;
                return;
            }
            if unclaimed.is_empty() && staged.is_empty() {
                return;
            }
            if !unclaimed.is_empty() && let Some(authority) = &authority {
                let waiting = clock.now();
                authority.ready().await;
                tracing::debug!(target: "rtdb::writer::burst", database = %database.options.database,
                    log_wait_us = clock.now().duration_since(waiting).as_secs_f64() * 1_000_000.0);
            }
            continue;
        };
        let waiting = clock.now();
        let landed = tokio::select! {
            landed = &mut front.sent => landed,
            control = controls.recv(), if controls_open && pending.is_none() => {
                controls_open = control.is_some();
                *pending = control;
                continue;
            }
            submission = input.recv(), if input_open && pending.is_none() && barrier.is_none() && stopped.is_none()
                && occupied < capacity && !database.row_expiry_delay().is_some_and(|delay| delay.is_zero()) => {
                match submission {
                    Some(Submission::Write(work)) if work.batchable() => {
                        let mut group = vec![work];
                        fill(input, barrier, &mut group, capacity - occupied);
                        stage_batch(database, &mut staged, &mut joined, group).await;
                        publish_decided(database, status, &mut staged);
                    }
                    Some(submission) => *barrier = Some(submission),
                    None => input_open = false,
                }
                continue;
            }
        };
        let InFlight { waiters, writer_epoch, .. } = flight.pop_front().expect("the batch that landed");
        tracing::debug!(target: "rtdb::writer::burst", database = %database.options.database, batches_in_flight = flight.len(), pipeline_depth,
            log_wait_us = clock.now().duration_since(waiting).as_secs_f64() * 1_000_000.0);
        let Appended { accepted, frame_digests, .. } = match landed {
            Ok(appended) => appended,
            Err(failed) => {
                // Every later batch in flight fails behind it, in position order (API-v1 §5.4).
                let mut failures = vec![(waiters, failed)];
                while let Some(InFlight { waiters, sent, .. }) = flight.pop_front() {
                    let failed = match sent.await {
                        Err(failed) => failed,
                        Ok(_) => AppendFailed::Unknown(AttemptError::Local(order_error("A batch committed behind one that failed"))),
                    };
                    failures.push((waiters, failed));
                }
                if !resent && stopped.is_none() && failures.iter().all(|(_, failed)| matches!(failed, AppendFailed::Definite { .. })) {
                    // No member holds any of them: send them again, as prepared, from the first one's position.
                    resent = true;
                    let again: Vec<_> = failures.into_iter().filter_map(|(waiters, failed)| match failed {
                        AppendFailed::Definite { batch, .. } => Some((waiters, *batch)),
                        AppendFailed::Unknown(_) => None,
                    }).collect();
                    for batch in again.into_iter().rev() {
                        unclaimed.push_front(batch);
                    }
                    continue;
                }
                let mut failures = failures.into_iter();
                let (waiters, failed) = failures.next().expect("the batch that failed first");
                status.snapshot.send_replace(None);
                for (later, failed) in failures {
                    let error = failed_behind(failed);
                    for work in later {
                        joined.fail(work, error.clone());
                    }
                }
                if let Some((waiters, _)) = stopped.take() {
                    for work in waiters {
                        joined.fail(work, withdrawn());
                    }
                }
                withdraw_unclaimed(&mut joined, &mut unclaimed);
                fail(database, status, &mut staged, &mut joined, waiters, failed.into_error()).await;
                return;
            }
        };
        let positions: Vec<_> = accepted.writes().iter().map(|write| write.at).collect();
        let mut receipts = match database.writes().publish_staged(writer_epoch, accepted, frame_digests).await {
            Ok(receipts) => receipts.into_iter(),
            Err(error) => {
                status.snapshot.send_replace(None);
                abandon(&mut joined, &mut flight, &mut unclaimed, stopped.take()).await;
                fail(database, status, &mut staged, &mut joined, waiters, AttemptError::Local(error)).await;
                return;
            }
        };
        status.publish(database);
        if flight.is_empty() && unclaimed.is_empty() {
            // Nothing of this authority's is in flight: the next batch is prepared against the published head.
            authority = None;
        }
        for (work, position) in waiters.into_iter().zip(positions) {
            let result = match receipts.next() {
                Some(receipt)
                    if database.state().stream.lsn(Version(receipt.basis.position())) == Some(position)
                        && receipt.key == work.key().key =>
                {
                    Ok(receipt)
                }
                _ => Err(missing_receipt()),
            };
            joined.answer(database, work, result).await;
        }
    }
}

/// The reply to a write whose batch was in flight behind one that failed (Logkeeper API-v1 §5.4): withdrawn when no
/// member holds its batch, and unknown, never refused, when one may.
fn failed_behind(failed: AppendFailed) -> Anomaly {
    match failed {
        AppendFailed::Definite { .. } => withdrawn(),
        AppendFailed::Unknown(AttemptError::SegmentLog(error)) => interrupted(super::segment_log_error(error)),
        AppendFailed::Unknown(AttemptError::Local(error) | AttemptError::BeforeAppend(error)) => interrupted(error),
    }
}

/// The shard runtime answered a staged-publication verb with another verb's answer.
fn misanswered() -> Anomaly {
    Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, "The shard runtime answered another publication verb")
}

/// A discarded speculative decision whose append definitely did not land.
fn withdrawn() -> Anomaly {
    Anomaly::from_code(
        Kind::Interrupted(rtdb_value::error::InterruptedKind::Withdrawn).code(),
        "The writer discarded the speculative decision before it committed",
    )
}

/// Withdraws every batch prepared and not claimed: none of it was sent.
fn withdraw_unclaimed(joined: &mut JoinedRetries, unclaimed: &mut VecDeque<(Vec<Work>, Prepared)>) {
    for (waiters, _) in unclaimed.drain(..) {
        for work in waiters {
            joined.fail(work, withdrawn());
        }
    }
}

/// Settles every batch still in flight once the writer can no longer publish what lands: a batch no member holds is
/// withdrawn, and one that landed or may have is unknown, which the writer's recovery settles and `TxStatus` reads.
async fn abandon(
    joined: &mut JoinedRetries,
    flight: &mut VecDeque<InFlight>,
    unclaimed: &mut VecDeque<(Vec<Work>, Prepared)>,
    stopped: Option<(Vec<Work>, AttemptError)>,
) {
    while let Some(InFlight { waiters, sent, .. }) = flight.pop_front() {
        let error = match sent.await {
            Err(failed) => failed_behind(failed),
            Ok(_) => interrupted(order_error("The batch landed after the writer stopped publishing")),
        };
        for work in waiters {
            joined.fail(work, error.clone());
        }
    }
    for work in stopped.into_iter().flat_map(|(waiters, _)| waiters) {
        joined.fail(work, withdrawn());
    }
    withdraw_unclaimed(joined, unclaimed);
}

fn fill(
    input: &mut mpsc::Receiver<Submission>,
    barrier: &mut Option<Submission>,
    queued: &mut Vec<Work>,
    limit: usize,
) {
    while barrier.is_none() && queued.len() < limit {
        match input.try_recv() {
            Ok(Submission::Write(work)) if work.batchable() => queued.push(work),
            Ok(submission) => *barrier = Some(submission),
            Err(_) => break,
        }
    }
}

fn publish_decided(database: &WriterCore, status: &Observations, staged: &mut VecDeque<Staged>) {
    status.publish_snapshot(database);
    for Staged { work, write } in staged {
        status.notify_decided(&mut work.origin, write.version.0);
    }
}

async fn stage_batch(
    database: &mut WriterCore, staged: &mut VecDeque<Staged>, joined: &mut JoinedRetries, queued: Vec<Work>,
) {
    let clock = database.monotonic();
    let deciding = clock.now();
    let drained_batch_size = queued.len();
    let mut distinct = Vec::new();
    let mut keys = BTreeSet::new();
    for work in queued {
        if let Err(error) = database.require_speculative_basis(work.origin.basis_generation()) {
            work.origin.refuse(error);
            continue;
        }
        let key = work.key();
        if keys.contains(&key) {
            stage_distinct_batch(database, staged, joined, std::mem::take(&mut distinct)).await;
            keys.clear();
            if let Err(error) = database.require_speculative_basis(work.origin.basis_generation()) {
                work.origin.refuse(error);
                continue;
            }
        }
        if database.write_state.writer.as_ref().is_some_and(|writer| writer.pipeline.is_deciding(&key.key, key.namespace)) {
            joined.0.entry(key).or_default().push(work);
        } else {
            keys.insert(key);
            distinct.push(work);
        }
    }
    if !distinct.is_empty() {
        stage_distinct_batch(database, staged, joined, distinct).await;
    }
    tracing::debug!(target: "rtdb::writer::burst", database = %database.options.database, drained_batch_size,
        decide_us_per_write = clock.now().duration_since(deciding).as_secs_f64() * 1_000_000.0 / drained_batch_size as f64);
}

/// Decides `queued`, writes of distinct keys in arrival order, on the speculative head: each is decided at the head every
/// decision before it staged, so a later write's guards see an earlier one's effects. A write whose order no longer
/// holds (a typed submit's bound epoch, a grant's scope or expiry) is refused before its decision and takes no position.
async fn stage_distinct_batch(
    database: &mut WriterCore, staged: &mut VecDeque<Staged>, joined: &mut JoinedRetries, queued: Vec<Work>,
) {
    let mut ordered = Vec::with_capacity(queued.len());
    for work in queued {
        match database.require_transaction_order(&work.request, work.origin.transaction()).await {
            Ok(()) => ordered.push(work),
            Err(error) => joined.fail(work, error),
        }
    }
    if ordered.len() > 1
        && ordered
            .iter()
            .all(|work| work.origin.scope().is_none())
    {
        let requests: Vec<_> = ordered.iter_mut()
            .map(|work| (work.request.clone(), work.prefetched.take(), work.origin.visibility().cloned(), work.origin.basis_generation()))
            .collect();
        let claims = VerifiedClaims::union(ordered.iter().map(|work| &work.claims));
        let decisions = database.writes().decide_group(requests, &claims).await;
        for (work, decision) in ordered.into_iter().zip(decisions) {
            stage(database, staged, joined, work, decision).await;
        }
    } else {
        for mut work in ordered {
            let prefetched = work.prefetched.take();
            let decision = database.writes().decide_one(
                &work.request,
                work.origin.scope().map(Scope::authority),
                work.origin.visibility(),
                &work.claims,
                prefetched,
                work.origin.basis_generation(),
            ).await;
            stage(database, staged, joined, work, decision).await;
        }
    }
}

async fn stage(
    database: &WriterCore,
    staged: &mut VecDeque<Staged>,
    joined: &mut JoinedRetries,
    work: Work,
    decision: Result<Planned>,
) {
    match decision {
        Ok(Planned::Append(write)) => staged.push_back(Staged {
            work,
            write,
        }),
        Ok(Planned::Answer(receipt)) => joined.answer(database, work, Ok(receipt)).await,
        Err(error) => joined.fail(work, error),
    }
}

#[derive(Default)]
struct JoinedRetries(BTreeMap<TxKey, Vec<Work>>);

impl JoinedRetries {
    fn len(&self) -> usize { self.0.values().map(Vec::len).sum() }

    async fn answer(&mut self, database: &WriterCore, work: Work, result: Result<Receipt>) {
        let receipt = match result {
            Ok(receipt) => receipt,
            Err(error) => return self.fail(work, error),
        };
        if let Some(retries) = self.0.remove(&work.key()) {
            for retry in retries {
                let answer = match receipt.replay_for(&work.request, &retry.request) {
                    Ok(replayed) => database.write_view().project_receipt(replayed, retry.origin.scope().map(Scope::authority)).await,
                    Err(error) => Err(error),
                };
                retry.origin.reply(database, answer).await;
            }
        }
        let answer = database.write_view().project_receipt(receipt, work.origin.scope().map(Scope::authority)).await;
        work.origin.reply(database, answer).await;
    }

    fn fail(&mut self, work: Work, error: Anomaly) {
        if let Some(retries) = self.0.remove(&work.key()) {
            for retry in retries {
                retry.origin.fail(error.clone());
            }
        }
        work.origin.fail(error);
    }
}

async fn fail(
    database: &mut WriterCore,
    status: &Observations,
    staged: &mut VecDeque<Staged>,
    joined: &mut JoinedRetries,
    waiters: Vec<Work>,
    error: AttemptError,
) {
    let error = database.writes().append_failed(error).await;
    status.publish(database);
    for work in waiters {
        joined.fail(work, error.clone());
    }
    for Staged { work, .. } in staged.drain(..) {
        joined.fail(work, withdrawn());
    }
    if database.write_state.writer.is_some() {
        database.writes().recover_after_failure().await;
    } else if let Err(error) = database.refresh().await {
        tracing::warn!(database = %database.options.database, code = %error.code.name, "Refresh after a failed write did not finish; the next read retries it");
    }
    status.publish(database);
}

#[expect(clippy::large_enum_variant, reason = "both variants are large, and a plan moves once from decision to append")]
pub(super) enum Planned {
    Answer(Receipt),
    Append(Append),
}

impl Planned {
    pub(super) fn holding(self, admission: Admission) -> Self {
        match self {
            Self::Append(write) => Self::Append(Append { _admission: Some(admission), ..write }),
            answer @ Self::Answer(_) => answer,
        }
    }
}

/// Prefetches the first-round keys of `request` within its admission and decides; a decision that names more keys prefetches them at the same cut and decides again (§2.5).
pub async fn resolve_rounds(
    pipeline: &mut SpeculativeHead,
    buffers: &Arc<BufferPool>,
    request: &GuardedWrite,
    authority: Option<ScopedTransact<'_>>,
    admission: &mut Admission,
    decide: impl FnMut(&mut SpeculativeHead, &ReadSet) -> Result<Decision>,
) -> Result<Decision> {
    let head = pipeline.read_head(request)?;
    let keys = pipeline.read_keys(request, authority);
    resolve_prefetched(pipeline, head, buffers, keys, admission, decide).await
}

pub async fn resolve_prefetched(
    pipeline: &mut SpeculativeHead,
    head: HeadState,
    buffers: &Arc<BufferPool>,
    keys: BTreeSet<ReadKey>,
    admission: &mut Admission,
    decide: impl FnMut(&mut SpeculativeHead, &ReadSet) -> Result<Decision>,
) -> Result<Decision> {
    let reads = prefetch(&head, buffers, &keys, head.cut(), admission).await?;
    resolve_reads(pipeline, head, buffers, reads, admission, None, None, decide).await
}

/// The first round of a write's reads at `head`, the writer's speculative head: the reads its caller prefetched at a
/// snapshot, brought forward by reading again only the keys the decisions staged since touched
/// ([`ReadSet::touched`], [`ReadSet::rebase`]) and any first-round key the snapshot did not read. Without a usable
/// snapshot read (none was prefetched, or the head is no longer the snapshot plus decisions staged on it) every key is
/// read at `head`. The prefetched reads move from their read admission to `admission`, the write's.
async fn first_reads(
    pipeline: &SpeculativeHead,
    head: &HeadState,
    buffers: &Arc<BufferPool>,
    keys: BTreeSet<ReadKey>,
    prefetched: Option<Prefetched>,
    admission: &mut Admission,
) -> Result<ReadSet> {
    let cut = head.cut();
    let Some(Prefetched { mark, mut reads, admission: snapshot_admission }) = prefetched else {
        return prefetch(head, buffers, &keys, cut, admission).await;
    };
    let Some((written, staged)) = pipeline.staged_since(mark) else {
        return prefetch(head, buffers, &keys, cut, admission).await;
    };
    let touched = reads.touched(mark.position, &written);
    admission.charge(reads.bytes() as u64)?;
    drop(snapshot_admission);
    let mut stale = reads.bring_forward(touched, &staged, cut, head.snapshot().lineage_erasures(), admission)?;
    stale.extend(keys.into_iter().filter(|key| !reads.contains(key)));
    let fresh = prefetch(head, buffers, &stale, cut, admission).await?;
    reads.rebase(cut, fresh)
}

/// Decides with `reads`, read at `head`; a decision that names more keys prefetches them at the same cut and decides
/// again (§2.5).
#[allow(clippy::too_many_arguments)]
async fn resolve_reads(
    pipeline: &mut SpeculativeHead,
    head: HeadState,
    buffers: &Arc<BufferPool>,
    mut reads: ReadSet,
    admission: &mut Admission,
    answer_replays: Option<&rtdb_tx::transact::answer_replay::AnswerReplays>,
    reservation: Option<&rtdb_typed::reservation::Check>,
    mut decide: impl FnMut(&mut SpeculativeHead, &ReadSet) -> Result<Decision>,
) -> Result<Decision> {
    let cut = head.cut();
    loop {
        pipeline.settle_deadline_reads(&head, &mut reads, admission).await?;
        match pipeline.within_room(admission.staging_room(), |pipeline| decide(pipeline, &reads))? {
            Decision::NeedReads(more) => {
                if let Some(replays) = answer_replays { replays.read_at(&head, buffers, admission).await?; }
                reads.merge(prefetch(&head, buffers, &more, cut, admission).await?)?;
            }
            decided @ Decision::Append { position, .. } => {
                if let Some(check) = reservation {
                    let allowed = order_local_candidate(pipeline, position, check, &reads, &head, buffers).await;
                    if let Err(error) = allowed {
                        pipeline.discard_unpublished_from(position);
                        return Err(error);
                    }
                }
                admission.hold_staged(pipeline.newest_staged_bytes())?;
                return Ok(decided);
            }
            decided => return Ok(decided),
        }
    }
}

/// A held candidate is decided over the same read set as its effects, before taking its position.
async fn order_local_candidate(
    pipeline: &SpeculativeHead, position: u64, check: &rtdb_typed::reservation::Check, reads: &ReadSet, base: &HeadState,
    buffers: &BufferPool,
) -> Result<()> {
    if check.lapse.is_some_and(|lapse| pipeline.predecessor().system_time >= lapse) {
        return Err(rtdb_tx::transact::reservation_refused(rtdb_typed::reservation::Refusal::Expired));
    }
    if check.rivals.is_empty() { return Ok(()); }
    let Some((at, write)) = pipeline.newest_staged().filter(|(at, _)| *at == position) else {
        return Err(order_error("A reservation check requires the staged write at its decision version"));
    };
    let changes = rtdb_tx::typed::derive::candidate_changes(write, at, reads, base)?;
    let mut occupied = BTreeSet::new();
    for probe in check.occupancy_probes(write.index()) {
        let mut retained = false;
        rtdb_fold_persisted::index::visit_occupancy_runs(
            base.snapshot(), buffers, probe.table, &probe.range(), base.cut().basis.position(), buffers.read_memory(),
            |entries| {
                retained |= rtdb_index::occupancy::has_retained(entries, probe.generation)?;
                Ok(())
            },
        ).await?;
        if retained { occupied.insert(probe); }
    }
    if let Some(until) = check.defer_with_occupancy(&changes, write.index(), &occupied) {
        return Err(rtdb_tx::transact::reservation_deferred(until));
    }
    Ok(())
}

/// Decides at the proposed versions and time, and takes them if the decision appends.
#[allow(clippy::too_many_arguments)]
pub(super) async fn resolve_at_next(
    writer: &mut Speculation,
    stream: FrameCoordinates,
    grant: super::sequencer::Grant,
    buffers: &Arc<BufferPool>,
    request: &GuardedWrite,
    authority: Option<ScopedTransact<'_>>,
    admission: &mut Admission,
    mut decide: impl FnMut(&mut SpeculativeHead, Frame, &ReadSet) -> Result<Decision>,
) -> Result<Decision> {
    let decision = resolve_rounds(&mut writer.pipeline, buffers, request, authority, admission,
        |pipeline, reads| decide(pipeline, grant.frame(), reads)).await?;
    writer.took(stream, grant, &decision)?;
    Ok(decision)
}


pub(super) struct WriteState {
    pub(super) writer: Option<Speculation>,
    /// Bytes admitted before they are absorbed into a flush.
    pub(super) unpublished: Arc<UnpublishedBudget>,
    #[cfg(test)]
    pub(super) waiting_held: Arc<std::sync::atomic::AtomicUsize>,
}

impl WriteState {
    pub(super) fn new(unpublished: Arc<UnpublishedBudget>) -> Self {
        Self {
            writer: None,
            unpublished,
            #[cfg(test)]
            waiting_held: Arc::default(),
        }
    }
}

pub struct Writes<'a> {
    pub(super) database: &'a mut WriterCore,
}

impl WriterCore {
    pub fn writes(&mut self) -> Writes<'_> {
        Writes { database: self }
    }
}

pub struct WriteView<'a> {
    pub(super) database: &'a WriterCore,
}

impl WriterCore {
    pub fn write_view(&self) -> WriteView<'_> {
        WriteView { database: self }
    }
}

impl WriteView<'_> {
    /// A read-only query at the durable head, its prefetched rows reserved from the read budget.
    pub(super) async fn durable_lookup<T>(
        &self, first: BTreeSet<ReadKey>, mut query: impl FnMut(&TransactState, &ReadSet) -> Result<Lookup<T>>,
    ) -> Result<(T, ReadSet)> {
        let state = self.database.durable_transactions().clone();
        let mut admission = Admission::read(&self.database.options.memory)?;
        read_until(state.head(), &self.database.buffers, &mut admission, first, |set| query(&state, set)).await
    }

    async fn retry_receipt(&self, request: &GuardedWrite, scope: Option<ScopedTransact<'_>>) -> Result<Option<Receipt>> {
        self.database.require_locally_clear()?;
        if request.adapter_submit().is_some() {
            return Ok(None);
        }
        if self.database.seat.health.prefix().is_none() {
            return Err(no_writer());
        }
        let namespace = scope.map(|scope| scope.receipt_namespace);
        let key = TransactState::anchored_receipt_read_key(&request.key, request.receipt_namespace(namespace), request.anchor);
        self.durable_lookup(BTreeSet::from([key]), |state, reads| state.retry_receipt(reads, request, namespace))
            .await.map(|(receipt, _)| receipt)
    }

    pub(super) async fn retry_source(&self, retry: &SourceRetry) -> Result<Option<Receipt>> {
        self.database.require_locally_clear()?;
        if self.database.seat.health.prefix().is_none() {
            return Err(no_writer());
        }
        let key = retry.key();
        let read = TransactState::receipt_read_key(&key.key, key.namespace);
        self.durable_lookup(BTreeSet::from([read]), |state, reads| state.source_retry(reads, retry))
            .await.map(|(receipt, _)| receipt)
    }

    async fn write_witness(&self, request: &GuardedWrite) -> Result<Option<rtdb_log::Witnessed>> {
        let Some(writer) = self.database.write_state.writer.as_ref() else {
            if request.validates_only() {
                return Ok(None);
            }
            return Err(no_writer());
        };
        writer.keeper_time.bounded().await.map(Some)
    }
}

impl Writes<'_> {
    /// One calibration pass of every shard writer that runs in this database's process ([`Sharded::calibrate_routers`]); nothing
    /// to run in a database of one shard. The measurement is bounded by the calibration sample, so the pass holds this writer's
    /// task for a bounded time.
    async fn calibrate_shard_routers(&mut self) -> Result<usize> {
        if !self.database.is_sharded() { return Ok(0); }
        self.database.require_admitted(RequestKind::Write)?;
        let plane = self.database.plane();
        plane.calibrate_routers(self.database).await
    }

    async fn retire_erased_routers(
        &mut self, erased_at: Version, members: BTreeSet<Uuid>, models: BTreeSet<rtdb_value::id::Iid>,
    ) -> Result<BTreeSet<RouterRetirement>> {
        if self.database.is_sharded() { return self.retire_sharded_routers(erased_at, &members, &models).await; }
        self.database.refresh_for_write().await?;
        let Role::Writer(epoch) = self.database.role() else { return Err(no_writer()); };
        let authority = self.database.authority()?;
        self.database.flush_writer().log_punctures(authority).await?;
        self.database.erasure_work().refresh_ledgers_now().await?;
        let head = self.database.head();
        let model_table = router_models_table();
        let table = router_generations_table();
        let mut admission = self.database.write_view().reserve_unpublished([&table].into_iter(), 0, Throttle::Never)?;
        let keys = BTreeSet::from([ReadKey::Range { table: table.clone(), lo: Vec::new(), hi: Vec::new() }]);
        let stored = prefetch(&head, &self.database.buffers, &keys, head.cut(), &mut admission).await?;
        let mut relevant = BTreeMap::new();
        for (_, events) in stored.range(&table, &[], &[])? {
            let Some(rtdb_format::event::StoredOperation::Put(cells)) = events.first().map(|event| &event.operation) else { continue };
            let generation = decode_generation(cells)?;
            let model = head.snapshot().iids(&model_table).of(&router_row_id(generation.id())?);
            if models.contains(&model) { relevant.insert(model, generation); }
        }
        drop((stored, admission));
        if relevant.len() != models.len() {
            return Err(Anomaly::from_code(rtdb_index::errors::SECTION_MISSING, "The erase names a model with no lifecycle row"));
        }
        let mut retired = BTreeSet::new();
        for (model, generation) in relevant {
            let retired_at = match generation.state() {
                RouterGenerationState::Retired { retired_at } if retired_at > erased_at => {
                    self.require_router_purge(erased_at, model).await?;
                    retired_at
                }
                _ => {
                    let request = RouterCommit {
                        basis: self.database.head().cut().basis,
                        change: RouterChange::Retire { id: generation.id().clone(), erased_at },
                    };
                    let mark = self.database.erasure_reader.mark();
                    Version(self.apply_router(epoch.0, &mark, Request::Router(request)).await?.basis.position())
                }
            };
            retired.insert(RouterRetirement { database: self.database.database_id(), model, retired_at });
        }
        Ok(retired)
    }

    /// The carry confirmations of the shards that run here for an erase at `erased_at` that kept `carried` totals (SHARD-v2
    /// ix-guard, R28); none at N = 1, where the issuer's own entry holds them.
    async fn confirm_kept_totals(
        &mut self, erased_at: Version, members: BTreeSet<Uuid>,
        carried: BTreeSet<rtdb_index::kept_total::KeptTotalIdentity>,
    ) -> Result<BTreeSet<rtdb_index::kept_total::KeptTotalIdentity>> {
        if !self.database.is_sharded() { return Ok(BTreeSet::new()); }
        self.database.refresh_for_write().await?;
        let Role::Writer(_) = self.database.role() else { return Err(no_writer()); };
        let issuer = self.database.options.database;
        let plane = self.database.plane();
        plane.confirm_kept_totals(self.database, erased_at, issuer, &members, &carried).await
    }

    /// The mask fences of the shards that run here for the erase by unit at `erased_at` (SHARD-v2 R52, R53); none at N = 1,
    /// where the issuer's own writer holds the mask in its markers.
    async fn fence_owners(&mut self, erased_at: Version, members: BTreeSet<Uuid>) -> Result<BTreeSet<rtdb_fold_persisted::ledger::erase_ledger::OwnerFence>> {
        if !self.database.is_sharded() { return Ok(BTreeSet::new()); }
        self.database.refresh_for_write().await?;
        let Role::Writer(_) = self.database.role() else { return Err(no_writer()); };
        let issuer = self.database.options.database;
        let plane = self.database.plane();
        plane.fence_owners(self.database, erased_at, issuer, &members).await
    }

    /// The K11 completions the shards that run here log and root for the erase by unit at `erased_at` (R60 RE5(a)); none at
    /// N = 1, where no owner awaits a checkpoint.
    async fn log_purges(
        &mut self, erased_at: Version, units: BTreeSet<[u8; 32]>, owed: BTreeMap<Uuid, BTreeSet<[u8; 16]>>,
    ) -> Result<BTreeSet<rtdb_fold_persisted::ledger::erase_ledger::PurgeMark>> {
        if !self.database.is_sharded() { return Ok(BTreeSet::new()); }
        self.database.refresh_for_write().await?;
        let Role::Writer(_) = self.database.role() else { return Err(no_writer()); };
        let issuer = self.database.options.database;
        let plane = self.database.plane();
        plane.log_purges(self.database, erased_at, issuer, &units, &owed).await
    }

    /// [`Self::retire_erased_routers`] on a database of shards: every shard that holds a copy of a model retires it in its
    /// own stream, each behind the purge the erase's ledger entry records for the shard's own database, and the witnesses
    /// name each database the erase reached (SHARD-v2 ix-routers).
    async fn retire_sharded_routers(
        &mut self, erased_at: Version, members: &BTreeSet<Uuid>, models: &BTreeSet<rtdb_value::id::Iid>,
    ) -> Result<BTreeSet<RouterRetirement>> {
        use rtdb_fold_persisted::ledger::erase_ledger;
        self.database.refresh_for_write().await?;
        let Role::Writer(_) = self.database.role() else { return Err(no_writer()); };
        self.database.erasure_work().refresh_ledgers_now().await?;
        let issuer = self.database.options.database;
        for model in models {
            self.require_router_purge(erased_at, *model).await?;
        }
        for member in members.iter().filter(|member| **member != issuer) {
            let unlogged = erase_ledger::unlogged_punctures(
                self.database.store.as_ref(), &self.database.options.domain, issuer, *member,
            ).await?;
            if unlogged.contains(erased_at.0) {
                return Err(Anomaly::from_code(rtdb_index::errors::STAGED_INDEX_UNCOVERED,
                    "The erase has not settled a shard database's stored router model"));
            }
        }
        let plane = self.database.plane();
        plane.retire_routers(self.database, erased_at, issuer, members, models).await
    }

    async fn apply_router(
        &mut self, writer_epoch: u64, planned: &rtdb_fold_core::erasure::LedgerMark, request: Request,
    ) -> Result<Receipt> {
        if let Request::Router(RouterCommit { change: RouterChange::Retire { id, erased_at }, .. }) = &request {
            let table = router_models_table();
            let model = self.database.head().snapshot().iids(&table).of(&router_row_id(id)?);
            self.require_router_purge(*erased_at, model).await?;
        }
        let result = Box::pin(self.apply_router_once(writer_epoch, planned, request)).await;
        if result.is_err() { Box::pin(self.recover_after_failure()).await; }
        result
    }

    async fn require_router_purge(&self, erased_at: Version, model: rtdb_value::id::Iid) -> Result<()> {
        use rtdb_fold_persisted::ledger::erase_ledger;
        let database = self.database.options.database;
        let domain = &self.database.options.domain;
        let store = self.database.store.as_ref();
        let (_, subjects) = erase_ledger::subjects(store, domain, database, erased_at.0).await?;
        let unlogged = erase_ledger::unlogged_punctures(store, domain, database, database).await?;
        if !subjects.versions_of(&router_models_table()).is_some_and(|models| models.contains_key(&model))
            || unlogged.contains(erased_at.0)
        {
            return Err(Anomaly::from_code(rtdb_index::errors::STAGED_INDEX_UNCOVERED, "The erase has not settled the router's stored model"));
        }
        Ok(())
    }

    async fn apply_router_once(
        &mut self, writer_epoch: u64, planned: &rtdb_fold_core::erasure::LedgerMark, kernel: Request,
    ) -> Result<Receipt> {
        self.database.refresh_for_write().await?;
        self.database.write_view().require_adapter_epoch(writer_epoch)?;
        if self.database.is_sharded() {
            // The owner orders lifecycle writes behind its own epoch, seat and planned ledgers.
            self.database.require_admitted(RequestKind::Write)?;
            if let Request::Router(request) = kernel {
                let plane = self.database.plane();
                return plane.commit_router(self.database, planned.clone(), request).await;
            }
            return Err(Anomaly::from_code(crate::errors::SHARD_UNSUPPORTED,
                "Router calibration requires the shard owner's retained activation cut"));
        }
        self.database.erasure_work().hold_family_closure().await?;
        let view = self.database.write_view();
        view.require_available_for_admission()?;
        let (key, scope_table) = match &kernel {
            Request::Router(request) => (request.retry()?, request.scope().table.clone()),
            Request::RouterCalibration(request) => (request.retry()?, request.id.scope.table.clone()),
            _ => unreachable!("router submission only carries router requests"),
        };
        self.database.require_admitted(kernel.kind())?;
        let mut admission = view.reserve_unpublished(kernel.tables().iter(), kernel.admission_bytes()?, Throttle::Never)?;
        let authority = self.database.authority()?;
        let writer = self.database.write_state.writer.as_ref().ok_or_else(no_writer)?;
        let witnessed = writer.keeper_time.bounded().await?;
        let commit_ts = self.database.commit_time_at(witnessed.upper()).await?;
        let stream = self.database.state().stream;
        let writer = self.database.write_state.writer.as_mut().ok_or_else(no_writer)?;
        let grant = writer.grant_witnessed(stream, &witnessed)?;
        let (head, reads) = writer.pipeline.read_keys_for(&kernel, None)?;
        let frame = grant.frame().with_commit_ts(commit_ts.max(writer.pipeline.meta().census_fold().moment_time()));
        let claims = VerifiedClaims::default();
        let context = rtdb_tx::decide::DecisionContext::for_kernel(frame, witnessed.lower(), Timestamp::MIN, &claims);
        let missing = head.unresident([&scope_table]);
        let resident = if missing.is_empty() { head.clone() } else { head.make_resident(&missing).await? };
        let decision = resolve_prefetched(
            &mut writer.pipeline, resident.clone(), &self.database.buffers, reads, &mut admission,
            |pipeline, reads| into_tx_decision(pipeline.decide_router_kernel(&kernel, reads, context, &resident)?),
        ).await?;
        writer.took(stream, grant, &decision)?;
        let write = match plan(decision, authority, stream, writer.pipeline.newest_staged())?.holding(admission) {
            Planned::Answer(receipt) => return Ok(receipt),
            Planned::Append(write) => write,
        };
        let position = stream.version(write.at)?.0;
        self.database.write_view().require_adapter_epoch(writer_epoch)?;
        let ancestors = self.database.state().transactions.head().meta.ancestors().iter()
            .map(|ancestor| Uuid::from_bytes(ancestor.database_id)).collect();
        if self.database.ledger_overtaken(ancestors, planned).await? {
            return Err(rtdb_fold_persisted::ledger::erase_ledger::overtaken_refusal());
        }
        let (_, receipts) = self.commit_one(authority, write).await?;
        receipt_for(receipts, position, &key.key)
    }

    /// Resolves and applies one local transaction in the serial order, as the pipeline's own transactions are.
    pub(super) async fn transact(&mut self, request: &GuardedWrite) -> Result<Receipt> {
        self.database.apply_serial_transaction(request, TransactionOrder::Local, None).await.map(|resolved| resolved.receipt)
    }

    pub(super) async fn apply_source(&mut self, step: &SourceStep) -> Result<Receipt> {
        let retry = step.retry()?;
        let mut retries = 0;
        loop {
            let result = Box::pin(self.apply_source_once(step, &retry)).await;
            if let Err(error) = &result {
                Box::pin(self.recover_after_failure()).await;
                if error.is(&Kind::Conflict(ConflictKind::ReadFenceAdvanced)) && retries < 3 {
                    retries += 1;
                    continue;
                }
            }
            return result;
        }
    }

    async fn apply_source_once(&mut self, step: &SourceStep, retry: &SourceRetry) -> Result<Receipt> {
        if let Some(receipt) = self.database.write_view().retry_source(retry).await? {
            return Ok(receipt);
        }
        self.database.erasure_work().hold_family_closure().await?;
        let mut admission = self.database.write_view().admit_source(step)?;
        let authority = self.database.authority()?;
        let writer = self.database.write_state.writer.as_ref().ok_or_else(no_writer)?;
        let witnessed = writer.keeper_time.bounded().await?;
        let commit_ts = self.database.commit_time_at(witnessed.upper()).await?;
        let stream = self.database.state().stream;
        let writer = self.database.write_state.writer.as_mut().ok_or_else(no_writer)?;
        let grant = writer.grant_witnessed(stream, &witnessed)?;
        let kernel = Request::Source(step.clone());
        let (head, reads) = writer.pipeline.read_keys_for(&kernel, None)?;
        let frame = grant.frame().with_commit_ts(commit_ts.max(writer.pipeline.meta().census_fold().moment_time()));
        let claims = VerifiedClaims::default();
        let context = rtdb_tx::decide::DecisionContext::for_kernel(frame, witnessed.lower(), Timestamp::MIN, &claims);
        let decision = resolve_prefetched(
            &mut writer.pipeline,
            head,
            &self.database.buffers,
            reads,
            &mut admission,
            |pipeline, reads| into_tx_decision(pipeline.decide_kernel(&kernel, reads, context)?),
        ).await?;
        writer.took(stream, grant, &decision)?;
        let planned = plan(decision, authority, stream, writer.pipeline.newest_staged())?.holding(admission);
        match planned {
            Planned::Answer(receipt) => Ok(receipt),
            Planned::Append(write) => {
                let position = stream.version(write.at)?.0;
                let (_, receipts) = self.commit_one(authority, write).await?;
                if matches!(step, SourceStep::Bind { .. } | SourceStep::Unbind { .. } | SourceStep::Restart { .. } | SourceStep::LeaseReleased { .. }) {
                    self.database.erasure().report_due().await;
                }
                receipt_for(receipts, position, &retry.key().key)
            }
        }
    }

    /// Decides and commits this database's resolution of a family erase (`spec/erasure.allium`
    /// `MemberResolvesFamilyEraseInOrder`), answering the receipt of the one it committed before where it did. It holds
    /// no family closure first: holding the closure is what resolves.
    pub(super) async fn apply_resolution(&mut self, resolution: &FamilyResolution) -> Result<Receipt> {
        let result = Box::pin(self.apply_resolution_once(resolution)).await;
        if result.is_err() {
            Box::pin(self.recover_after_failure()).await;
        }
        result
    }

    async fn apply_resolution_once(&mut self, resolution: &FamilyResolution) -> Result<Receipt> {
        let mut admission = self.database.write_view().admit_resolution()?;
        let authority = self.database.authority()?;
        let writer = self.database.write_state.writer.as_ref().ok_or_else(no_writer)?;
        let witnessed = writer.keeper_time.bounded().await?;
        let commit_ts = self.database.commit_time_at(witnessed.upper()).await?;
        let stream = self.database.state().stream;
        let writer = self.database.write_state.writer.as_mut().ok_or_else(no_writer)?;
        let grant = writer.grant_witnessed(stream, &witnessed)?;
        let kernel = Request::Resolve(resolution.clone());
        let (head, reads) = writer.pipeline.read_keys_for(&kernel, None)?;
        let frame = grant.frame().with_commit_ts(commit_ts.max(writer.pipeline.meta().census_fold().moment_time()));
        let claims = VerifiedClaims::default();
        let context = rtdb_tx::decide::DecisionContext::for_kernel(frame, witnessed.lower(), Timestamp::MIN, &claims);
        let decision = resolve_prefetched(
            &mut writer.pipeline,
            head,
            &self.database.buffers,
            reads,
            &mut admission,
            |pipeline, reads| into_tx_decision(pipeline.decide_kernel(&kernel, reads, context)?),
        ).await?;
        writer.took(stream, grant, &decision)?;
        let (key, _) = resolution.retry();
        match plan(decision, authority, stream, writer.pipeline.newest_staged())?.holding(admission) {
            Planned::Answer(receipt) => Ok(receipt),
            Planned::Append(write) => {
                let position = stream.version(write.at)?.0;
                let (_, receipts) = self.commit_one(authority, write).await?;
                receipt_for(receipts, position, &key.key)
            }
        }
    }

    /// Decides `request` alone on the speculative head, from the reads its caller `prefetched` at a snapshot when it
    /// has them ([`first_reads`]).
    pub(super) async fn decide_one(
        &mut self,
        request: &GuardedWrite,
        scope: Option<ScopedTransact<'_>>,
        visibility: Option<&DecisionVisibility>,
        claims: &dyn ClaimVerifier,
        prefetched: Option<Prefetched>, basis: Option<SpeculativeGeneration>,
    ) -> Result<Planned> {
        self.database.require_speculative_basis(basis)?;
        if let Some(turn) = request.turn() {
            self.database.require_current_turn(turn)?;
        }
        if basis.is_none() && let Some(receipt) = self.database.write_view().retry_receipt(request, scope).await? {
            return Ok(Planned::Answer(receipt));
        }
        if request.uses_erasure() {
            self.database.erasure_work().finish_owed_erasure().await?;
        }
        let closure = self.database.erasure_work().hold_family_closure().await;
        self.database.require_speculative_basis(basis)?;
        closure?;
        if basis.is_some() && let Some(receipt) = self.database.write_view().retry_receipt(request, scope).await? {
            return Ok(Planned::Answer(receipt));
        }
        let mut admission = self.database.write_view().admit(request)?;
        let reaction_edits = request.adapter_submit().is_some_and(|(_, submit)| submit.has_reaction_edits());
        if reaction_edits {
            if self.database.options.row_deadline_store.is_none() || self.database.db_log.seat().is_none() {
                return Err(Anomaly::from_code(crate::errors::ROW_DEADLINE_TIMER, "Reaction edits require a durable deadline index"));
            }
            rtdb_typed::submit::reaction::require_read_scope(request.read_scope())?;
        }

        let buffers = Arc::clone(&self.database.buffers);
        let witnessed = self.database.write_view().write_witness(request).await?;
        let features = self.database.write_view().write_features();
        let kernel = Request::Write(Box::new(self.database.erasure().admit_erase_ancestry(request).await?));
        let write_features = if scope.is_some() { SCOPED_FEATURES } else { features };
        let answer_replays = rtdb_tx::transact::answer_replay::AnswerReplays::new(&self.database.options.memory);
        let write_ctx = rtdb_tx::decide::WriteContext::new(write_features, claims, scope).with_visibility(visibility)
            .with_answer_replays(&answer_replays);
        if request.validates_only() {
            let now = match witnessed {
                Some(time) => time.lower(),
                None if request.window.not_before.is_some() || request.window.not_after.is_some() => self.database.keeper_time().await?.lower(),
                None => self.database.durable_transactions().cut().system_time,
            };
            let mut validating = match self.database.write_state.writer.as_ref().filter(|writer| !writer.recovering) {
                Some(_) => None,
                None => Some(self.database.write_view().new_pipeline()?),
            };
            let pipeline = match validating.as_mut() {
                Some(pipeline) => pipeline,
                None => &mut self.database.write_state.writer.as_mut().ok_or_else(no_writer)?.pipeline,
            };
            // A validation answers at the durable head and takes no position.
            let (head, keys) = pipeline.read_keys_for(&kernel, scope)?;
            let reads = prefetch(&head, &buffers, &keys, head.cut(), &mut admission).await?;
            let context = rtdb_tx::decide::DecisionContext::for_write(Frame::at(Version(0)), now, write_ctx);
            return match resolve_reads(
                pipeline,
                head,
                &buffers,
                reads,
                &mut admission,
                Some(&answer_replays),
                None,
                |pipeline, reads| into_tx_decision(pipeline.decide_kernel(&kernel, reads, context)?),
            ).await? {
                Decision::Answer(receipt) => Ok(Planned::Answer(receipt)),
                Decision::NotYet { retry_after } => Err(rtdb_tx::decide::window_pending(retry_after)),
                Decision::Append { .. } | Decision::NeedReads(_) => Err(order_error("Validation allocated a log record")),
            };
        }
        let witnessed = witnessed.ok_or_else(no_writer)?;
        let now = witnessed.lower();
        let writer_epoch = self.database.authority()?;
        let commit_ts = self.database.commit_time_at(witnessed.upper()).await?;
        let checked = self.database.check_local_turn(request, self.database.reservation_now().max(now))?;
        let stream = self.database.state().stream;
        let writer = self.database.write_state.writer.as_mut().ok_or_else(no_writer)?;
        let grant = writer.grant_witnessed(stream, &witnessed)?;
        let (head, keys) = writer.pipeline.read_keys_for(&kernel, scope)?;
        let prefetched = prefetched.filter(|_| scope.is_none());
        let reads = first_reads(&writer.pipeline, &head, &buffers, keys, prefetched, &mut admission).await?;
        let context = rtdb_tx::decide::DecisionContext::for_write(grant.frame().with_commit_ts(commit_ts), now, write_ctx);
        let decision = resolve_reads(
            &mut writer.pipeline,
            head,
            &buffers,
            reads,
            &mut admission,
            Some(&answer_replays),
            checked.as_ref(),
            |pipeline, reads| into_tx_decision(pipeline.decide_kernel(&kernel, reads, context)?),
        ).await?;
        writer.took(stream, grant, &decision)?;
        let mut planned = plan(decision, writer_epoch, stream, writer.pipeline.newest_staged())?.holding(admission);
        if let Planned::Append(write) = &mut planned {
            write.reaction_edits = reaction_edits;
        }
        if let Planned::Append(write) = &mut planned
            && let Some(ticket) = request.turn().and_then(|turn| turn.attempt.as_ref())
        {
            write.admit_before = Some(ticket.lapse());
            write.entry.record = Record::Shard(ShardRecord::Reservation {
                sequence: ticket.sequence(), event: ReservationEvent::Ended,
            });
        }
        Ok(planned)
    }

    /// Decides `requests` in order on the speculative head, each from the reads its caller prefetched at a snapshot
    /// when it has them ([`first_reads`]).
    async fn decide_group(
        &mut self,
        requests: Vec<(GuardedWrite, Option<Prefetched>, Option<DecisionVisibility>, Option<SpeculativeGeneration>)>,
        claims: &dyn ClaimVerifier,
    ) -> Vec<Result<Planned>> {
        let features = self.database.write_view().write_features();
        let buffers = Arc::clone(&self.database.buffers);
        let mut decisions = Vec::with_capacity(requests.len());
        let closure = self.database.erasure_work().hold_family_closure().await;
        let mut group_commit_time = None;
        for (request, prefetched, visibility, basis) in requests {
            let request = &request;
            let decision = async {
                self.database.require_speculative_basis(basis)?;
                closure.as_ref().map_err(Clone::clone)?;
                if let Some(receipt) = self.database.write_view().retry_receipt(request, None).await? {
                    return Ok(Planned::Answer(receipt));
                }
                let mut admission = self.database.write_view().admit(request)?;
                let writer_epoch = self.database.authority()?;
                let witnessed = self.database.write_view().write_witness(request).await?.ok_or_else(no_writer)?;
                let commit_ts = match group_commit_time {
                    Some(time) => time,
                    None => {
                        let time = self.database.commit_time_at(witnessed.upper()).await?;
                        group_commit_time = Some(time);
                        time
                    }
                };
                let now = witnessed.lower();
                if self.database.authority()?.epoch != writer_epoch.epoch { return Err(no_writer()); }
                let stream = self.database.state().stream;
                let writer = self.database.write_state.writer.as_mut().ok_or_else(no_writer)?;
                let commit_ts = commit_ts.max(writer.pipeline.meta().census_fold().moment_time());
                let commit_ts = commit_ts.max(witnessed.upper());
                let grant = writer.grant_witnessed(stream, &witnessed)?;
                let kernel = Request::Write(Box::new(request.clone()));
                let (head, keys) = writer.pipeline.read_keys_for(&kernel, None)?;
                let reads = first_reads(&writer.pipeline, &head, &buffers, keys, prefetched, &mut admission).await?;
                let answer_replays = rtdb_tx::transact::answer_replay::AnswerReplays::new(&self.database.options.memory);
                let context = rtdb_tx::decide::DecisionContext::for_write(
                    grant.frame().with_commit_ts(commit_ts),
                    now,
                    rtdb_tx::decide::WriteContext::new(features, claims, None).with_visibility(visibility.as_ref())
                        .with_answer_replays(&answer_replays),
                );
                let decision = resolve_reads(
                    &mut writer.pipeline,
                    head,
                    &buffers,
                    reads,
                    &mut admission,
                    Some(&answer_replays),
                    None,
                    |pipeline, reads| into_tx_decision(pipeline.decide_kernel(&kernel, reads, context)?),
                ).await?;
                writer.took(stream, grant, &decision)?;
                plan(decision, writer_epoch, stream, writer.pipeline.newest_staged()).map(|planned| planned.holding(admission))
            }.await;
            decisions.push(decision);
        }
        decisions
    }

    pub(super) async fn publish_staged(
        &mut self,
        writer_epoch: AppendAuthority,
        accepted: Acknowledged<Append>,
        frame_digests: Vec<[u8; 32]>,
    ) -> Result<Vec<Receipt>> {
        self.database.require_quarantine_clear().await?;
        let (cut, writes, charges, tail) = accepted.into_parts();
        if frame_digests.len() != writes.len() {
            return Err(order_error("The acknowledged group does not index every frame"));
        }
        if !acknowledged::belongs_to(&cut, self.database.db_log.number(), writer_epoch.epoch.0) {
            return Err(order_error("The acknowledged group belongs to a different database log or writer epoch"));
        }
        let through = Lsn(cut.through);
        let before = writes.first().ok_or_else(|| order_error("The acknowledged group is empty"))?.at.0 - 1;
        let reload = writes.iter().any(|write| reload_writer_fold(&write.entry.sections));
        let armed_expiry = writes.iter().filter_map(|write| write.armed_expiry_micros).min();
        if self.database.seat.health.prefix().is_none() {
            self.database.catch_up(through).await?;
        }
        let stream = self.database.state().stream;
        let mut anchors = Vec::new();
        for write in &writes {
            anchors.extend(write.entry.witnessed.iter().map(|folded| Anchor::Witnessed(Timestamp(folded.witness.lo))));
            let version = stream.version(write.at)?.0;
            anchors.extend(control_anchors(&write.entry.record, &write.entry.sections, version));
        }
        let mut state = self.database.seat.health.take_ready().ok_or_else(no_writer)?;
        // Each admission drops here, once its batch is in the live index.
        for ((Append { at, entry, .. }, charge), exact) in writes.into_iter().zip(charges).zip(frame_digests) {
            if at > state.head {
                // A failed entry may have applied part of itself, so the state is no longer a prefix of the log.
                let applied = match state.make_resident(at, &entry).await {
                    Ok(()) => state.apply(at, entry, charge).await,
                    Err(error) => Err(error),
                };
                #[cfg(test)]
                let applied = match self.database.apply_fault.take() { Some(fault) => Err(fault), None => applied };
                if let Err(error) = applied {
                    self.withdraw_writer();
                    return Err(error);
                }
                if at == through {
                    state.read_back(tail, exact);
                } else {
                    state.index_frame(at, exact);
                }
            }
        }
        self.database.install_committed(state);
        self.database.require_authority(writer_epoch)?;
        if let Some(deadline) = armed_expiry {
            self.database.row_expiry.arm(deadline);
        }
        let segment_base = self.database.db_log.seat().ok_or_else(no_writer)?.segment().genesis.predecessor_end().0;
        if before <= segment_base {
            self.database.write_view().keep_rolled_evidence(writer_epoch).await?;
        }
        let pack_records = super::cut_evidence::PACK_RECORDS;
        if before.saturating_sub(segment_base) / pack_records < through.0.saturating_sub(segment_base) / pack_records {
            self.database.write_view().keep_full_evidence_packs(writer_epoch, through).await?;
        }
        let stream = self.database.state().stream;
        let folded = self.database.state().transactions.head().clone();
        let reloaded = reload.then(|| self.database.write_view().new_pipeline()).transpose()?;
        let writer = self.database.write_state
            .writer
            .as_mut()
            .filter(|writer| !writer.recovering && writer.writer_epoch.epoch == writer_epoch.epoch)
            .ok_or_else(no_writer)?;
        if let Some(pipeline) = reloaded {
            writer.pipeline = pipeline;
            writer.acknowledged = through;
            return Ok(Vec::new());
        }
        for anchor in anchors {
            anchor.apply(&mut writer.pipeline)?;
        }
        match writer.pipeline.acknowledge(stream.version(through)?.0) {
            Ok(receipts) => {
                writer.acknowledged = through;
                // Catalog records fold only through replay; the pipeline adopts the head that absorbed them.
                if writer.pipeline.durable().cut() == folded.cut() {
                    writer.pipeline.rebase_acknowledged(folded)?;
                }
                Ok(receipts)
            }
            Err(error) => {
                self.withdraw_writer();
                Err(error)
            }
        }
    }

    async fn append_failed(&mut self, error: AttemptError) -> Anomaly {
        if let AttemptError::SegmentLog(SegmentLogError::Equivocated { held, sent }) = error {
            let incident = WriterEquivocation { database: self.database.options.database, held, sent };
            let error = incident.raise(self.database.options.incidents.as_ref());
            self.database.quarantine_writer(held, sent).await;
            return error;
        }
        self.begin_write_recovery(error)
    }

    pub(super) fn begin_write_recovery(&mut self, error: AttemptError) -> Anomaly {
        // Logkeeper's contract: "Expired: nothing of this batch was appended; retry on a new segment at the same
        // position."
        let definite = matches!(error, AttemptError::SegmentLog(SegmentLogError::Expired | SegmentLogError::Ended { split: true, .. }) | AttemptError::BeforeAppend(_));
        let expired = matches!(error, AttemptError::SegmentLog(SegmentLogError::Expired));
        let anomaly = match error {
            AttemptError::SegmentLog(
                error @ (SegmentLogError::Fenced | SegmentLogError::Unauthorized | SegmentLogError::Ended { .. }),
            ) => self.mutation_failed(error),
            AttemptError::SegmentLog(error) => super::segment_log_error(error),
            AttemptError::Local(error) | AttemptError::BeforeAppend(error) => error,
        };
        if definite && anomaly.is(&Kind::Conflict(ConflictKind::Quarantined)) {
            self.withdraw_writer();
            return anomaly;
        }
        let pressure = anomaly.is(&Kind::Busy(BusyKind::FlushPressure));
        if pressure || self.database.db_log.quota_bytes().is_some() && anomaly.is(&Kind::Busy(BusyKind::LogFull)) {
            self.note_flush_pressure();
        }
        let local_expired_reset = expired
            && self.database.db_log.seat().is_some_and(|seat| seat.stand().fence_seen())
            && self.database.seat.health.prefix().is_some();
        let stream = local_expired_reset
            .then(|| self.database.seat.health.prefix().map(|state| state.stream))
            .flatten();
        if let Some(writer) = &mut self.database.write_state.writer {
            tracing::debug!(database = %self.database.options.database, epoch = ?writer.writer_epoch.epoch,
                refusal = %anomaly.code.name, "Recovering the log writer after an interrupted write");
            writer.pipeline.withdraw();
            let resumed = stream.and_then(|stream| {
                writer.pipeline.resume().ok()?;
                let acknowledged = writer.acknowledged;
                let decided = Version(writer.pipeline.decided_through()).max(stream.version(acknowledged).ok()?);
                let next_lsn = next(acknowledged).ok()?.max(next(stream.own_lsn(decided).ok()?).ok()?);
                writer.sequencer.resume(decided);
                writer.next = next_lsn;
                Some(())
            });
            writer.recovering = resumed.is_none();
        }
        if pressure || definite { anomaly } else { interrupted(anomaly) }
    }

    /// Recovers a writer that a failed write left recovering. The failed write keeps its own error. A recovery that
    /// does not finish leaves the writer recovering, or withdraws it, so the next write retries it.
    pub(super) async fn recover_after_failure(&mut self) {
        if let Err(error) = self.recover_writer().await {
            tracing::warn!(database = %self.database.options.database, code = %error.code,
                message = error.message.as_deref().unwrap_or(""), "Writer recovery after a failed write did not finish");
        }
    }

    pub(super) async fn recover_writer(&mut self) -> Result<()> {
        Box::pin(async move {
        let Some(writer) = self.database.write_state.writer.as_ref().filter(|writer| writer.recovering) else {
            return Ok(());
        };
        let writer_epoch = writer.writer_epoch;
        let acknowledged = writer.acknowledged;
        self.database.require_authority(writer_epoch)?;
        // A recovering writer reads the head under its own writer epoch: a fenced or ended log refuses it.
        let Some(head) = self.database.db_log.fresh_head().await.and_then(|head| head.held_at(writer_epoch.epoch)).map_err(super::segment_log_error)? else {
            self.database.seat.epoch = None;
            self.withdraw_writer();
            return Err(no_writer());
        };
        self.database.catch_up(head).await?;
        self.database.require_authority(writer_epoch)?;
        if let Some(seat) = self.database.db_log.seat() {
            row_deadlines::settle(&seat.log).await?;
        }
        self.database.open_automatic_expiry().await?;
        self.database.write_view().keep_rolled_evidence(writer_epoch).await?;
        self.database.write_view().keep_full_evidence_packs(writer_epoch, head).await?;
        let state = self.database.seat.health.prefix().ok_or_else(no_writer)?;
        if head < acknowledged {
            // The writer acknowledged commits the log no longer holds.
            self.withdraw_writer();
            return Err(rtdb_log::segment_log::log_head_regressed(head, acknowledged));
        }
        if state.epoch > writer_epoch.epoch || acknowledged.0.saturating_add(1) < state.floor.0 {
            self.withdraw_writer();
            return Err(no_writer());
        }
        let stream = state.stream;
        let reload = state.entry_sections.iter().enumerate().any(|(offset, sections)| {
            state.floor.0 + offset as u64 > acknowledged.0
                && reload_writer_fold(sections)
        });
        if reload {
            let pipeline = self.database.write_view().new_pipeline()?;
            let writer = self.database.write_state.writer.as_mut().ok_or_else(no_writer)?;
            writer.pipeline = pipeline;
            writer.next = next(head)?;
            writer.sequencer.resume(stream.version(head)?);
            writer.acknowledged = head;
            writer.recovering = false;
            return Ok(());
        }
        let writer = self.database.write_state.writer.as_mut().ok_or_else(no_writer)?;
        for (offset, record) in state.records.iter().enumerate() {
            let position = state.floor.0 + offset as u64;
            if position <= acknowledged.0 {
                continue;
            }
            let logical = stream.version(Lsn(position))?.0;
            let sections = &state.entry_sections[offset];
            if let Some(record) = TransactionRecord::from_entry(sections)? {
                writer.pipeline.recover_decoded(logical, record)?;
            } else {
                for anchor in control_anchors(record, sections, logical) {
                    anchor.apply(&mut writer.pipeline)?;
                }
            }
            writer.acknowledged = Lsn(position);
        }
        if let Some(lo) = state.transactions.head().meta.witnessed_lo() {
            writer.pipeline.fold_control(|meta| Ok(meta.witnessed(lo)))?;
        }
        writer.pipeline.resume()?;
        // A durable timed write keeps its terminal slot, which may lie past the log's end: the sequencer resumes after
        // it, and the next log position follows the log's end and the slot's position.
        let decided = Version(writer.pipeline.decided_through()).max(stream.version(head)?);
        writer.sequencer.resume(decided);
        writer.next = next(head)?.max(next(stream.own_lsn(decided)?)?);
        if writer.pipeline.durable().cut() == state.transactions.cut() {
            writer.pipeline.durable_mut().rebase(state.transactions.head().clone())?;
        }
        writer.recovering = false;
        Ok(())
        }).await
    }

    pub(super) async fn commit_one(
        &mut self,
        writer_epoch: AppendAuthority,
        write: Append,
    ) -> Result<(Timestamp, Vec<Receipt>)> {
        self.commit_one_reserving(writer_epoch, write, 0).await
    }

    pub(super) async fn commit_one_reserving(
        &mut self,
        writer_epoch: AppendAuthority,
        write: Append,
        reserve: u64,
    ) -> Result<(Timestamp, Vec<Receipt>)> {
        Box::pin(async move {
        self.database.write_view().require_append_admitted(&write.entry)?;
        let mut authority = self.database.write_view().append_authority(writer_epoch.epoch)?;
        let Appended { upper, accepted, frame_digests, .. } = match authority.append(vec![write], reserve).await {
            Ok(appended) => appended,
            Err(error) => return Err(self.append_failed(error).await),
        };
        let receipts = self
            .publish_staged(writer_epoch, accepted, frame_digests)
            .await
            .map_err(|error| self.begin_write_recovery(AttemptError::Local(error)))?;
        Ok((upper, receipts))
        }).await
    }

    /// Appends one ordered group of control records and applies it on read-back.
    pub(super) async fn commit_group(&mut self, writer_epoch: AppendAuthority, writes: Vec<Append>) -> Result<Vec<Receipt>> {
        Box::pin(async move {
        for write in &writes {
            self.database.write_view().require_append_admitted(&write.entry)?;
        }
        let mut authority = self.database.write_view().append_authority(writer_epoch.epoch)?;
        let Appended { accepted, frame_digests, .. } = match authority.append(writes, 0).await {
            Ok(appended) => appended,
            Err(error) => return Err(self.append_failed(error).await),
        };
        self.publish_staged(writer_epoch, accepted, frame_digests)
            .await
            .map_err(|error| self.begin_write_recovery(AttemptError::Local(error)))
        }).await
    }

    pub(super) fn withdraw_writer(&mut self) {
        if let Some(mut writer) = self.database.write_state.writer.take() {
            writer.pipeline.withdraw();
        }
    }
}

impl WriteView<'_> {
    pub fn write_features(&self) -> &'static [&'static str] {
        FEATURES
    }

    fn burst_capacity(&self) -> usize {
        self.database.db_log.seat().and_then(|seat| seat.log.append_capacity())
            .map_or(rtdb_log::append_capacity::DEFAULT_BURST_CAPACITY, |capacity| capacity.burst_capacity()).get()
    }

    pub(super) fn new_pipeline(&self) -> Result<SpeculativeHead> {
        let state = self.database.state();
        let durable = state.transactions.clone().with_legal_erasure_bound(self.database.options.legal_erasure_bound);
        let mut pipeline = SpeculativeHead::new(durable, self.burst_capacity())?;
        pipeline.set_lineage_erasures(self.database.erasure_reader.current());
        if let (Some(seat), Some(objects)) = (self.database.db_log.seat(), &self.database.options.row_deadline_store) {
            pipeline = pipeline.with_deadline_index(seat.log.clone(), objects.clone());
        }
        Ok(pipeline)
    }

    /// Reserves unpublished room after receipt lookup and before assigning time.
    /// The reservation stays live until the batch applies.
    pub(super) fn admit(&self, request: &GuardedWrite) -> Result<Admission> {
        self.database.require_admitted(transact_kind(request))?;
        self.require_available_for_admission()?;
        self.reserve_unpublished(request.tables().iter(), request.admission_bytes()?, Throttle::unless_erasing(request))
    }

    /// A family erase resolution is an erasure: a suspended database admits it, and an ordered park can resolve
    /// before it publishes its files.
    fn admit_resolution(&self) -> Result<Admission> {
        self.database.require_admitted(RequestKind::Erasure)?;
        if self.database.seat.health.prefix().is_none() {
            return Err(no_writer());
        }
        self.reserve_unpublished(std::iter::empty(), 0, Throttle::Never)
    }

    fn admit_source(&self, step: &SourceStep) -> Result<Admission> {
        self.database.require_admitted(RequestKind::Source)?;
        self.require_available_for_admission()?;
        self.reserve_unpublished(step.tables(), step.admission_bytes()?, Throttle::Always)
    }

    fn reserve_unpublished<'a>(&self, tables: impl Iterator<Item = &'a TableRef>, bytes: u64, throttle: Throttle) -> Result<Admission> {
        let head = self.database.durable_transactions().head();
        let max_l0 = tables.map(|table| head.catalog().l0_count(table)).max().unwrap_or(0);
        match throttle {
            Throttle::Always => self.database.write_state.unpublished.admit(bytes, max_l0),
            Throttle::Never => self.database.write_state.unpublished.admit_erasing(bytes, max_l0),
        }
    }

    fn require_available_for_admission(&self) -> Result<()> {
        if self.database.seat.parking {
            return Err(Anomaly::from_code(crate::errors::PARKING,
                "The database is parking and admits no new batch"));
        }
        if self.database.seat.health.prefix().is_none() {
            return Err(no_writer());
        }
        Ok(())
    }

    pub(super) fn append_authority(&self, epoch: WriterEpoch) -> Result<Authority> {
        let writer_epoch = self.database.authority()?;
        if writer_epoch.epoch != epoch {
            return Err(no_writer());
        }
        let writer = self.database.write_state.writer.as_ref().ok_or_else(no_writer)?;
        Ok(Authority {
            db_log: self.database.db_log.clone(),
            row_deadline_store: self.database.options.row_deadline_store.clone(),
            reaction_head: (!self.database.is_sharded()).then(|| self.database.head()),
            owner_reactions: None,
            restore: self.database.head().meta.restores().last().map_or(0, |mark| mark.at),
            census_fence_reader: self.database.options.census_fence_reader.clone(),
            memory: Arc::clone(&self.database.options.memory),
            due_reporter: self.database.options.due_reporter.clone(),
            writer_epoch,
            next: next(writer.acknowledged)?,
            stream: self.database.state().stream,
            budget: self.log_budget(),
        })
    }
}

impl Writes<'_> {
    pub fn install_writer(&mut self, writer_epoch: AppendAuthority) -> Result<()> {
        let state = self.database.state();
        let sequencer = Sequencer::home(writer_epoch.epoch, state.stream.version(state.head)?);
        let next = next(state.head)?;
        let seat = self.database.db_log.seat().ok_or_else(no_writer)?;
        self.database.write_state.writer = Some(Speculation {
            writer_epoch,
            pipeline: self.database.write_view().new_pipeline()?,
            keeper_time: rtdb_log::KeeperTime::new(&seat.log),
            next,
            sequencer,
            acknowledged: self.database.state().head,
            recovering: false,
            flush_pressure: false,
        });
        Ok(())
    }

    pub async fn tx_status(&mut self, key: &[u8]) -> Result<Receipt> {
        self.tx_status_in(key, None).await
    }

    /// `TxStatus` for a receipt its request anchored at `anchor` (SHARD-v1 §7): a receipt lives at its anchor place,
    /// so across shards it is read where the shard owning that place answers a fresh read on it (§4), and at home, or
    /// at one shard, from home's state at the anchor's place. A receipt anchored at `Home` is read as
    /// [`Writes::tx_status`] reads it.
    pub async fn tx_status_at(&mut self, key: &[u8], anchor: rtdb_value::id::Place) -> Result<Receipt> {
        use rtdb_format::log_record::shard::ShardId;
        if anchor.is_home() {
            return self.tx_status(key).await;
        }
        let owned = if self.database.is_sharded() {
            let plane = self.database.plane();
            plane.tx_status_at(self.database, key, anchor).await?
        } else {
            None
        };
        let receipt = match owned {
            Some(receipt) => receipt,
            None => {
                let first = BTreeSet::from([TransactState::anchored_receipt_read_key(key, None, anchor)]);
                self.database.refresh().await?;
                self.database.write_view()
                    .durable_lookup(first, |state, set| state.anchored_tx_status(set, key, None, anchor)).await?.0
            }
        };
        Ok(receipt)
    }

    pub async fn tx_status_scoped(
        &mut self,
        key: &[u8],
        scope: ScopedTransact<'_>,
    ) -> Result<Receipt> {
        self.tx_status_in(key, Some(scope)).await
    }

    async fn tx_status_in(
        &mut self,
        key: &[u8],
        scope: Option<ScopedTransact<'_>>,
    ) -> Result<Receipt> {
        self.database.refresh().await?;
        let receipt = self.database.write_view().current_tx_status(key, scope).await?;
        self.database.write_view().project_receipt(receipt, scope).await
    }

    pub(super) fn note_flush_pressure(&mut self) {
        if let Some(writer) = &mut self.database.write_state.writer
            && !std::mem::replace(&mut writer.flush_pressure, true)
        {
            self.database.applied.send_modify(|_| {});
            let notify = self.database.on_progress.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).clone();
            if let Some(notify) = notify { notify(); }
        }
    }

    /// Settles what the writer left pending and withdraws it. The control plane ends the writer epoch afterwards; this
    /// database appends nothing more under it.
    pub async fn shutdown_writer(&mut self) -> Result<()> {
        let result = self.settle_on_exit().await;
        self.database.seat.epoch = None;
        self.withdraw_writer();
        result
    }

    pub(super) async fn settle_on_exit(&mut self) -> Result<()> {
        if self.database.authority().is_err() { return Ok(()); }
        self.database.erasure_work().finish_owed_erasure().await
    }

    pub(super) async fn append_genesis(
        &mut self, writer_epoch: AppendAuthority, genesis: rtdb_tx::log_entry::GenesisAppend,
    ) -> Result<()> {
        let mut write = self.reserve_control(writer_epoch, Record::Beacon)?;
        write.genesis = Some(genesis);
        self.commit_one(writer_epoch, write).await.map(drop)
    }

    pub(super) async fn append_sections(
        &mut self, writer_epoch: AppendAuthority, sections: rtdb_history::Entry,
    ) -> Result<()> {
        let mut write = self.reserve_control(writer_epoch, Record::Beacon)?;
        write.entry.sections = sections;
        self.commit_one(writer_epoch, write).await.map(drop)
    }

    pub(super) async fn append_cursor_pin(
        &mut self, writer_epoch: AppendAuthority, pin: rtdb_fold_persisted::sections::HistoryPin, before: Timestamp,
    ) -> Result<Version> {
        let at = self.database.write_state.writer.as_ref().ok_or_else(no_writer)?.next;
        let version = self.database.state().stream.version(at)?;
        let mut meta = self.database.head().meta.as_ref().clone();
        if let Some(lo) = self.database.db_log.seat().and_then(|seat| seat.witnessed.pending_lower()) {
            meta = meta.witnessed(Timestamp(lo));
        }
        let section = rtdb_value::schema::Framed::encode(&pin)?.into_untyped();
        meta.fold_control(&section, version.0)?;
        let sections = rtdb_history::Entry::new(vec![section])?;
        let mut write = self.reserve_control(writer_epoch, Record::Beacon)?;
        write.admit_before = Some(before);
        write.entry.sections = sections;
        self.commit_one(writer_epoch, write).await?;
        Ok(version)
    }

    pub(super) async fn append_lineage_mask(
        &mut self, writer_epoch: AppendAuthority, sections: rtdb_history::Entry,
        removals: rtdb_fold_persisted::row_deadlines::RowRemovals,
    ) -> Result<()> {
        let mut write = self.reserve_control(writer_epoch, Record::Beacon)?;
        write.entry.sections = sections;
        write.head_removals = removals;
        self.commit_one(writer_epoch, write).await.map(drop)
    }

    /// Appends a per-family [`rtdb_history::admission::SchemaAdmitted`] section for every family whose
    /// admitted schema differs from this build's write schema (Pass B §3.3, TB-25).
    pub(super) async fn admit_schemas(&mut self, writer_epoch: AppendAuthority) -> Result<()> {
        let inventory = rtdb_fold_persisted::catalog::roots::host_inventory();
        let Some(admission) = self.database.state().transactions.head().meta.admitted_schemas().admissions(&inventory)? else {
            return Ok(());
        };
        let sections = rtdb_history::Entry::new(vec![
            rtdb_value::schema::Framed::encode(&admission)?.into_untyped(),
        ])?;
        self.append_sections(writer_epoch, sections).await
    }

    pub(super) async fn append_control(&mut self, writer_epoch: AppendAuthority, record: Record) -> Result<()> {
        Box::pin(async move {
        let write = self.reserve_control(writer_epoch, record)?;
        self.commit_one(writer_epoch, write).await?;
        Ok(())
        }).await
    }

    pub(super) async fn append_restore(
        &mut self, writer_epoch: AppendAuthority, sections: rtdb_history::Entry,
    ) -> Result<Option<rtdb_history::frame_header::RestoredRecordOpening>> {
        Box::pin(async move {
            let mut write = self.reserve_control(writer_epoch, Record::Beacon)?;
            write.entry.sections = sections;
            self.database.write_view().require_append_admitted(&write.entry)?;
            let mut authority = self.database.write_view().append_authority(writer_epoch.epoch)?;
            let Appended { accepted, frame_digests, restore_opening, .. } = match authority.append(vec![write], 0).await {
                Ok(appended) => appended,
                Err(error) => return Err(self.append_failed(error).await),
            };
            self.publish_staged(writer_epoch, accepted, frame_digests)
                .await
                .map_err(|error| self.begin_write_recovery(AttemptError::Local(error)))?;
            Ok(restore_opening)
        }).await
    }

    fn reserve_control(&mut self, writer_epoch: AppendAuthority, record: Record) -> Result<Append> {
        self.database.authority()?;
        // Placement changes come from Home (SHARD-v1 §8, §9). The single-log writer also holds its own reservations.
        if let Record::Shard(record) = &record
            && !matches!(record, ShardRecord::Place { .. } | ShardRecord::Adopted { .. } | ShardRecord::Reservation { .. })
        {
            return Err(record.unsupported());
        }
        let writer = self.database.write_state.writer.as_mut().ok_or_else(no_writer)?;
        let at = writer.reserve()?;
        writer.pipeline.next_generation();
        Ok(Append {
            genesis: None,
            version: self.database.state().stream.version(at)?,
            at,
            admit_before: None,
            _admission: None,
            head_removals: Default::default(),
            automatic_expiries: BTreeMap::new(),
            reaction_edits: false,
            armed_expiry_micros: None,
            entry: Entry {
                epoch: writer_epoch.epoch,
                record,
                fork: None,
                sections: Default::default(),
                witnessed: Vec::new(),
                coordinates: Default::default(),
            },
        })
    }

    pub(super) fn mutation_failed(&mut self, error: SegmentLogError) -> Anomaly {
        if matches!(error, SegmentLogError::Fenced | SegmentLogError::Unauthorized | SegmentLogError::Ended { .. }) {
            self.database.seat.epoch = None;
        }
        if matches!(error, SegmentLogError::Fenced | SegmentLogError::Unauthorized | SegmentLogError::Ended { .. }
            | SegmentLogError::Conflict { .. } | SegmentLogError::Unavailable)
        {
            self.withdraw_writer();
        }
        super::segment_log_error(error)
    }

    /// Appends consecutive section entries as one acknowledged group and reports the position of the last.
    pub(super) async fn append_section_group(
        &mut self, writer_epoch: AppendAuthority, entries: Vec<rtdb_history::Entry>,
    ) -> Result<Lsn> {
        let mut writes = Vec::with_capacity(entries.len());
        for sections in entries {
            let mut write = self.reserve_control(writer_epoch, Record::Beacon)?;
            write.entry.sections = sections;
            writes.push(write);
        }
        let last = writes.last().map(|write| write.at).ok_or_else(no_writer)?;
        self.commit_group(writer_epoch, writes).await?;
        Ok(last)
    }

    /// Appends consecutive control records as one acknowledged group and reports the position of the last.
    pub(super) async fn append_group(&mut self, writer_epoch: AppendAuthority, records: Vec<Record>) -> Result<Lsn> {
        if let Some(Record::Shard(record)) = records.iter()
            .find(|record| matches!(record, Record::Shard(shard) if !matches!(shard, ShardRecord::Place { .. } | ShardRecord::Adopted { .. } | ShardRecord::Reservation { .. })))
        {
            return Err(record.unsupported());
        }
        let mut writes = Vec::with_capacity(records.len());
        for record in records {
            writes.push(self.reserve_control(writer_epoch, record)?);
        }
        let last = writes.last().map(|write| write.at).ok_or_else(no_writer)?;
        self.commit_group(writer_epoch, writes).await?;
        Ok(last)
    }

    #[cfg(feature = "test-support")]
    pub async fn fixture_append_group(&mut self, epoch: AppendAuthority, records: Vec<Record>) -> Result<Lsn> {
        self.append_group(epoch, records).await
    }
}

impl WriteView<'_> {
    /// A writer answers through its pipeline, which reports a key it is still deciding as pending.
    pub(crate) async fn current_tx_status(&self, key: &[u8], scope: Option<ScopedTransact<'_>>) -> Result<Receipt> {
        let namespace = scope.map(|scope| scope.receipt_namespace);
        let first = BTreeSet::from([TransactState::receipt_read_key(key, namespace)]);
        let writer = self.database.write_state.writer.as_ref().filter(|writer| !writer.recovering);
        Ok(self.durable_lookup(first, |state, set| match writer {
            Some(writer) => writer.pipeline.tx_status(set, key, namespace),
            None => state.tx_status(set, key, namespace),
        }).await?.0)
    }

    pub(super) async fn project_receipt(
        &self,
        receipt: Receipt,
        scope: Option<ScopedTransact<'_>>,
    ) -> Result<Receipt> {
        match scope {
            Some(scope) => project_scoped_receipt(
                self.database.durable_transactions().head(), &self.database.buffers, &self.database.options.memory, receipt, scope.labels,
            ).await,
            None => Ok(receipt),
        }
    }

    pub(super) fn log_budget(&self) -> LogBudget {
        let state = self.database.state();
        LogBudget {
            byte_limit: self.database.db_log.quota_bytes(),
            retained_bytes: state.retained_bytes(),
        }
    }

    /// The bytes written and not yet in a flushed root: the live set, the frozen set a flush is uploading included,
    /// and what admission reserved for batches still applying. The quantity admission counts against the unpublished
    /// budget.
    pub fn unflushed_bytes(&self) -> u64 {
        self.database.write_state.unpublished.unpublished()
    }
}

pub fn into_tx_decision(decision: SpeculationDecision) -> Result<Decision> {
    match decision {
        SpeculationDecision::Answer(receipt) => Ok(Decision::Answer(receipt)),
        SpeculationDecision::NotYet { retry_after } => Ok(Decision::NotYet { retry_after }),
        SpeculationDecision::Append { position, entry } => Ok(Decision::Append { position, entry }),
        SpeculationDecision::NeedReads(keys) => Ok(Decision::NeedReads(keys)),
        SpeculationDecision::Publication(_) => Err(order_error("A transaction request produced a publication decision")),
    }
}

/// The append a decision plans. The entry carries the version the grant gave it (SHARD-v1 A17); its log position is
/// where the stream holds that version, which at N = 1 is the next one the writer reserved.
fn plan(
    decision: Decision, writer_epoch: AppendAuthority, stream: FrameCoordinates,
    staged: Option<(u64, &rtdb_fold_persisted::live::StagedWrite)>,
) -> Result<Planned> {
    Ok(match decision {
        Decision::Answer(receipt) => Planned::Answer(receipt),
        Decision::NotYet { retry_after } => return Err(rtdb_tx::decide::window_pending(retry_after)),
        Decision::NeedReads(_) => return Err(order_error("A decision asked for reads after its read rounds ended")),
        Decision::Append { position, entry } => Planned::Append(Append {
            genesis: None,
            version: Version(position),
            at: stream.own_lsn(Version(position))?,
            admit_before: None,
            _admission: None,
            head_removals: Default::default(),
            automatic_expiries: staged.filter(|(staged, _)| *staged == position)
                .ok_or_else(|| order_error("The decided append has no staged write at its version"))?.1
                .automatic_expiries().clone(),
            reaction_edits: false,
            armed_expiry_micros: None,
            entry: Entry {
                epoch: writer_epoch.epoch,
                record: Record::Beacon,
                fork: None,
                sections: entry,
                witnessed: Vec::new(),
                coordinates: Default::default(),
            },
        }),
    })
}

/// Whether `write`'s append position holds the version its grant gave it on `stream`.
fn places_version(stream: FrameCoordinates, write: &Append) -> bool {
    stream.version(write.at).is_ok_and(|version| version == write.version)
}

fn reload_writer_fold(sections: &rtdb_history::Entry) -> bool {
    sections.section(<rtdb_history::lineage::Restored as rtdb_value::schema::Schema>::NAME).is_some()
        || sections.section(<rtdb_history::admission::SchemaAdmitted as rtdb_value::schema::Schema>::NAME).is_some()
        || sections.section(<rtdb_fold_persisted::sections::CensusRegisterEdit as rtdb_value::schema::Schema>::NAME).is_some()
        || sections.section(<rtdb_fold_persisted::sections::LineageMask as rtdb_value::schema::Schema>::NAME).is_some()
}

pub fn receipt_for(receipts: Vec<Receipt>, position: u64, key: &[u8]) -> Result<Receipt> {
    receipts
        .into_iter()
        .find(|receipt| receipt.basis.position() == position && receipt.key == key)
        .ok_or_else(missing_receipt)
}

/// A write whose append may or may not have landed: its refusal is kept as the diagnostic `cause`.
fn interrupted(error: Anomaly) -> Anomaly {
    Anomaly::from_code(crate::errors::WRITE_OUTCOME_UNKNOWN, "The write outcome is unknown. Recover it with TxStatus")
        .with_context("cause", error.code.name.into())
}

pub(super) fn order_error(message: &str) -> Anomaly {
    Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, message)
}

pub fn pipeline_closed() -> Anomaly {
    Anomaly::from_code(
        crate::errors::WRITE_PIPELINE_CLOSED,
        "The database write pipeline is closed",
    )
}

/// What a frame that carries no transaction folds into the writer's pipeline once its group is acknowledged: a keeper
/// witness, a control section at the frame's version, or a SHARD-v1 `Place` at it.
enum Anchor {
    Witnessed(Timestamp),
    Control { section: rtdb_history::Section, version: u64 },
    Ordering { record: ShardRecord, version: u64 },
}

impl Anchor {
    fn apply(self, pipeline: &mut SpeculativeHead) -> Result<()> {
        match self {
            Self::Witnessed(lo) => pipeline.fold_witness(lo),
            Self::Control { section, version } => pipeline.fold_control(|meta| meta.fold_control(&section, version)),
            Self::Ordering { record, version } => pipeline.fold_control(|meta| meta.fold_shard_record(&record, version)),
        }
    }
}

/// The anchors of a frame at `version` that changes no rows: its `Place` record and its control sections (fork pins
/// and their release and materialization, history pins and their release, the history window).
fn control_anchors(record: &Record, sections: &rtdb_history::Entry, version: u64) -> Vec<Anchor> {
    use rtdb_value::schema::Schema;
    let ordering = match record {
        Record::Shard(ordering @ (ShardRecord::Place { .. } | ShardRecord::Reservation { .. })) =>
            Some(Anchor::Ordering { record: ordering.clone(), version }),
        _ => None,
    };
    let controls = sections.sections().iter()
        .filter(|section| rtdb_fold_persisted::history::IndexHead::is_control(section.family()))
        .filter(|section| section.family() != rtdb_fold_persisted::history::StagingRootEdit::NAME
            || sections.section(rtdb_fold_persisted::sections::TxBatch::NAME).is_none())
        .map(|section| Anchor::Control { section: section.clone(), version });
    ordering.into_iter().chain(controls).collect()
}

/// `receipt` as `labels` sees it: its basis counts the `rtdb$batches` rows at the receipt's exact cut that write a
/// label the scope reads.
async fn project_scoped_receipt(
    head: &rtdb_fold_persisted::head::HeadState, storage: &Arc<rtdb_unit_store::cache::BufferPool>, memory: &Arc<rtdb_budget::memory::MemoryBudget>, mut receipt: Receipt,
    labels: &LabelScope,
) -> Result<Receipt> {
    let cut = rtdb_value::coord::TimedCut { basis: receipt.basis, system_time: receipt.system_time };
    let position = rtdb_fold_persisted::persisted::projected_basis(head, storage, memory, cut, labels).await?;
    receipt.basis = rtdb_value::coord::Cut::new(receipt.basis.database_id(), position);
    Ok(receipt)
}

#[cfg(test)]
impl Writes<'_> {
    /// `request`'s reads prefetched at a [`DecisionSnapshot`] of the speculative head as it stands now, as
    /// [`WriterHandle::order`] prefetches them on its caller's task: a test stages decisions between the snapshot and the
    /// write's own decision.
    pub(super) async fn prefetch_at_snapshot(&self, request: &GuardedWrite, claims: &(dyn ClaimVerifier + Sync)) -> Result<Prefetched> {
        let writer = self.database.write_state.writer.as_ref().ok_or_else(no_writer)?;
        let snapshot = writer.pipeline.decision_snapshot()?;
        let mut admission = Admission::read(&self.database.options.memory)?;
        let features = self.database.write_view().write_features();
        let reads = snapshot.prefetch(request, features, claims, None, &self.database.buffers, &mut admission).await?;
        Ok(Prefetched { mark: snapshot.mark, reads, admission })
    }
}

/// The request kind a transaction is admitted as, read from its decoded operations and never from a client flag
/// (pass E §141: a suspension admits exactly [`RequestKind::Erasure`]). A typed submit is the erasure kind iff
/// [`rtdb_typed::submit::erases_only`] holds of its branches, the one classification pool ingress also wakes a
/// parked suspended database by; a mixed submit, an erase beside anything else, and every other transaction are
/// [`RequestKind::Write`].
/// Whether an admission is refused while the database's physical removal is behind its deadlines (SHARD-v2 §5.1 K11): a write is,
/// an erase and the maintenance of its removal never are.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Throttle {
    Always,
    Never,
}

impl Throttle {
    /// [`Throttle::Never`] for a request that erases, whether or not it also writes; otherwise [`Throttle::Always`].
    pub(super) fn unless_erasing(request: &GuardedWrite) -> Self {
        if request.adapter_submit().is_some_and(|(_, submit)| submit.erases()) { Self::Never } else { Self::Always }
    }
}

pub(super) fn transact_kind(request: &GuardedWrite) -> RequestKind {
    let Some((_, submit)) = request.adapter_submit() else { return RequestKind::Write };
    let erase_only = request.otherwise.is_empty() && rtdb_typed::submit::erases_only(&submit.ops, submit.alternative.as_ref());
    if erase_only { RequestKind::Erasure } else { RequestKind::Write }
}

/// The request kind a granted transaction's scope is checked as: the erasure kind only for a transaction that is
/// erasure by its own operations ([`transact_kind`]) under a grant that carries erase rights; every other granted
/// transaction is [`RequestKind::Write`], refused while the database is suspended. The epoch is checked either way.
pub fn granted_kind(request: &GuardedWrite, erases: bool) -> RequestKind {
    match transact_kind(request) {
        RequestKind::Erasure if erases => RequestKind::Erasure,
        _ => RequestKind::Write,
    }
}

#[cfg(test)]
mod transact_kind_tests {
    use rtdb_typed::submit::{self as adapter, Alternative, AssertionGroup, BoundedAdd, BoundedAddGroup, Condition, EraseUnits};
    use rtdb_index::total::Overflow;
    use rtdb_typed::{filter::{Predicate, ValidSelect}, model::TableName};

    use super::*;

    pub(super) fn table() -> TableName { TableName { schema: "public".into(), name: "notes".into() } }

    pub(super) fn erase() -> adapter::Mutation {
        adapter::Mutation::Erase(EraseUnits { units: [b"subject".to_vec()].into(), permit: [7; 32], hold: None })
    }

    fn delete() -> adapter::Mutation {
        adapter::Mutation::Delete { table: table(), place: b"tenant".to_vec(), id: b"a".to_vec() }
    }

    pub(super) fn add() -> BoundedAdd {
        BoundedAdd {
            table: table(), place: b"tenant".to_vec(), id: b"a".to_vec(), column: "n".into(),
            delta: 1, min: 0, max: 10, overflow: Overflow::Refuse, expires: None,
            units_on_create: BTreeSet::new(),
        }
    }

    fn submit(ops: Vec<adapter::Mutation>, alternative: Option<Alternative>) -> GuardedWrite {
        GuardedWrite::adapter([4; 32], adapter::Submit {
            database_id: [1; 32], retry_key: vec![9; 16], guards: Vec::new(), ops, alternative, within: None,
        })
    }

    #[test]
    fn a_typed_submit_is_the_erasure_kind_iff_every_operation_of_either_branch_erases() {
        assert_eq!(transact_kind(&submit(vec![erase()], None)), RequestKind::Erasure, "an erase-only submit");
        assert_eq!(transact_kind(&submit(vec![erase(), erase()], None)), RequestKind::Erasure, "several erases");
        assert_eq!(transact_kind(&submit(vec![erase(), delete()], None)), RequestKind::Write, "an erase beside a delete is a write");
        assert_eq!(transact_kind(&submit(vec![delete(), erase()], None)), RequestKind::Write, "whatever the order");
        assert_eq!(transact_kind(&submit(vec![delete()], None)), RequestKind::Write, "a submit without an erase");
        assert_eq!(transact_kind(&submit(Vec::new(), None)), RequestKind::Write, "a submit with no operation erases nothing");
    }

    #[test]
    fn a_suspended_transaction_checks_both_operation_branches_and_the_condition() {
        let guarded = |on_false| Some(Alternative {
            condition: Condition::Guards(AssertionGroup::new(vec![adapter::Guard::Absent { predicate: Predicate {
                table: table(), places: [b"tenant".to_vec()].into(), families: Default::default(), valid: ValidSelect::All, filter: None,
            } }]).unwrap()),
            on_false,
        });
        assert_eq!(transact_kind(&submit(vec![erase()], guarded(vec![erase()]))), RequestKind::Erasure, "both branches erase");
        assert_eq!(transact_kind(&submit(vec![erase()], guarded(vec![delete()]))), RequestKind::Write, "the alternative writes");
        assert_eq!(transact_kind(&submit(vec![delete()], guarded(vec![erase()]))), RequestKind::Write, "the primary writes");
        assert_eq!(transact_kind(&submit(Vec::new(), guarded(vec![erase()]))), RequestKind::Erasure, "an erase-only alternative with no primary operation");
        assert_eq!(transact_kind(&submit(Vec::new(), guarded(vec![delete()]))), RequestKind::Write, "an alternative that writes, with no primary operation");
        let adds = Some(Alternative { condition: Condition::Adds(BoundedAddGroup::new(vec![add()]).unwrap()), on_false: vec![erase()] });
        assert_eq!(transact_kind(&submit(vec![erase()], adds)), RequestKind::Write, "a condition that adds writes");
    }

    #[test]
    fn a_granted_transaction_is_the_erasure_kind_only_when_it_erases_under_a_grant_that_erases() {
        assert_eq!(granted_kind(&submit(vec![erase()], None), true), RequestKind::Erasure, "an erase-only submit under erase rights");
        assert_eq!(granted_kind(&submit(vec![erase()], None), false), RequestKind::Write, "a grant without erase rights");
        assert_eq!(granted_kind(&submit(vec![erase(), delete()], None), true), RequestKind::Write, "a mixed submit");
        assert_eq!(granted_kind(&submit(vec![delete()], None), true), RequestKind::Write, "a write under erase rights");
        assert_eq!(granted_kind(&submit(Vec::new(), None), true), RequestKind::Write, "an empty submit");
    }

    #[test]
    fn a_transaction_that_is_not_one_typed_submit_is_a_write() {
        use rtdb_value::id::EntityId;
        use super::super::tests::{put, request, table as native_table};
        assert_eq!(transact_kind(&put(1, 1, "native")), RequestKind::Write);
        let native_erase = request(2, rtdb_tx::transact::RowEffect::Erase {
            table: native_table(), ids: vec![EntityId::Integer(1)], permit_digest: None,
        });
        assert_eq!(transact_kind(&native_erase), RequestKind::Write, "a native erase goes through the erasure request");
    }
}

#[cfg(test)]
mod waiting_tests {
    use {rtdb_value::object::ObjectName, rtdb_fold_persisted::catalog::publish::Publication, rtdb_value::coord::Version};
    use rtdb_typed::{filter::{Predicate, ValidSelect}, submit::{self as adapter, BoundedAdd}};

    use super::*;
    use super::transact_kind_tests::{add, erase, table};

    /// SHARD-v2 R73, R37: the admission a database of shards stages and publishes reaction edits under, as `Plane::write_reaction`
    /// admits an inline Submit's: a writer with no durable deadline index refuses them. GUESSED: the test cell's writer is unsharded,
    /// and the predicate is exercised directly.
    #[tokio::test]
    async fn reaction_edits_require_a_durable_deadline_index() {
        use crate::test_support::{Cell, DATABASE};

        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut writer = cell.writer(DATABASE, 1).await;
        writer.options.row_deadline_store = None;
        assert_eq!(writer.require_reaction_index().unwrap_err().code, crate::errors::ROW_DEADLINE_TIMER);
    }

    #[tokio::test]
    async fn publish_requires_every_staged_leg_live_at_its_grant() {
        use crate::test_support::{Cell, DATABASE};
        use rtdb_tx::publication::{Part, PartCell, PartKey, PublicationId, StageLease};
        use rtdb_value::coord::{DatabaseId, LogId};

        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut writer = cell.writer(DATABASE, 1).await;
        let admission = PublicationAdmission { writer: writer.writes().adapter_writer().await.unwrap(), grant: None };
        let id = PublicationId { database: LogId::of(DatabaseId(*DATABASE.as_bytes())), principal: [3; 32], key: vec![4; 16] };
        let key = |name| PartKey { cell: PartCell::HOME, name: vec![name] };
        let part = |until| Part::new(Vec::new(), Vec::new(), None).unwrap()
            .with_stage_lease(Some(StageLease::Requested { until: Timestamp(until) }));

        cell.at(10_000);
        let first = writer.stage_publication_part(admission, &id, key(1), None, part(20_000), 4096).await.unwrap();
        let second = writer.stage_publication_part(admission, &id, key(2), None, part(30_000), 4096).await.unwrap();
        cell.at(15_000);
        let renewed = writer.stage_publication_part(admission, &id, key(1), Some(first.part), part(40_000), 4096).await.unwrap();
        assert_eq!(renewed.part, first.part);
        assert_eq!(renewed.manifest, second.manifest);

        cell.at(31_000);
        let root = writer.head().meta.staging_root().clone();
        let refused = writer.publish_publication(admission, &id, renewed.manifest, None, None, DecisionVisibility::unrestricted())
            .await.unwrap_err();
        assert!(refused.is(&Kind::Conflict(ConflictKind::PublicationMoved)));
        assert_eq!(writer.head().meta.staging_root(), &root);
        let late = writer.stage_publication_part(admission, &id, key(2), Some(second.part), part(50_000), 4096).await;
        assert!(late.is_err());
        assert_eq!(writer.head().meta.staging_root(), &root);
    }

    /// SHARD-v2 R40: a staged Publish at a single log carries a reservation turn and is ordered by the writer's own book like any
    /// turn-bearing decision: a ticket the book holds no live turn for is refused before the manifest settles anything (the staged
    /// stock is kept), and the holder's publication takes its turn and ends it in its receipt frame. (Unrun; guessed fixture: the
    /// deadline formula of `local_reservation_defers_a_candidate_until_the_holder_settles_and_replays_its_receipt`.)
    #[tokio::test]
    async fn a_staged_publish_takes_its_turn_and_ends_it_with_its_receipt() {
        use std::num::{NonZeroU32, NonZeroU64};
        use crate::test_support::{Cell, DATABASE};
        use rtdb_tx::publication::{Part, PartCell, PartKey, PublicationId};
        use rtdb_typed::{
            filter::{Predicate, ValidSelect},
            model::TableName,
            reservation::{AfterConflict, Requirement, DecidingConflict, Footprint, Limits, Ticket, Turn},
            submit::Evidence,
        };
        use rtdb_value::coord::{DatabaseId, LogId};

        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut writer = cell.writer(DATABASE, 1).await;
        let admission = PublicationAdmission { writer: writer.writes().adapter_writer().await.unwrap(), grant: None };
        writer.local_turns().set_limits(Limits {
            outstanding: NonZeroU32::new(4).unwrap(), attempt_lease_micros: NonZeroU64::new(1000).unwrap(),
        });
        let head = writer.head();
        let basis = head.cut().basis;
        let predicate = Predicate {
            table: TableName::new("app", "items").unwrap(), places: [b"a".to_vec()].into(), families: Default::default(),
            valid: ValidSelect::All, filter: None,
        };
        let conflict = AfterConflict::admitted(DecidingConflict {
            database: basis.database_id(), principal: [3; 32], scope: [1; 32],
            incarnation: head.meta.incarnation_at(basis.position()), position: basis.position(), attempt: [4; 32], guard: 0,
        }, vec![Footprint::Predicate(predicate)]);
        let deadline = Timestamp(head.cut().system_time.0 + 500);
        let issued = writer.redeem_local_conflict(admission.writer.epoch, conflict, Requirement::clauses(&[[[5; 32]]], |set| set).unwrap(), deadline).await.unwrap();

        let id = PublicationId { database: LogId::of(DatabaseId(*DATABASE.as_bytes())), principal: [3; 32], key: vec![4; 16] };
        let part = Part::new(Vec::new(), Vec::new(), None).unwrap();
        let staged = writer.stage_publication_part(admission, &id, PartKey { cell: PartCell::HOME, name: vec![1] }, None, part, 2).await.unwrap();
        let held = writer.head().meta.staging_root().charged_bytes();
        assert!(held > 0, "the part holds staging stock until its publication settles");

        let unknown = Turn {
            attempt: Some(Ticket::new(basis.database_id(), issued.ticket.sequence() + 9, issued.lapse)), standing: Default::default(),
        };
        let refused = writer.publish_publication_ordered(
            admission, &id, staged.manifest, None, None, DecisionVisibility::unrestricted(), unknown,
        ).await.unwrap_err();
        assert_eq!(refused.code, rtdb_tx::errors::RESERVATION_INVALID, "the book holds no live turn for the ticket");
        assert_eq!(writer.head().meta.staging_root().charged_bytes(), held, "a refused publication settles nothing");

        let own = Turn { attempt: Some(issued.ticket.clone()), standing: Default::default() };
        let receipt = writer.publish_publication_ordered(
            admission, &id, staged.manifest, None, None, DecisionVisibility::unrestricted(), own,
        ).await.unwrap();
        assert!(matches!(receipt.adapter, Some(Evidence::Applied { .. })), "{receipt:?}");
        assert_eq!(writer.head().meta.staging_root().charged_bytes(), 0);
        assert_eq!(writer.head().meta.shard_placement().reservations().count(), 0, "the turn ended in the publication's receipt frame");
    }

    #[tokio::test]
    async fn publish_commits_its_receipt_and_releases_stock_at_one_order_point() {
        use crate::test_support::{Cell, DATABASE};
        use rtdb_tx::publication::{self, Part, PartCell, PartKey, PublicationId};
        use rtdb_typed::submit::{Evidence, HistoryWindow, Refusal};
        use rtdb_value::coord::{DatabaseId, LogId};

        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut writer = cell.writer(DATABASE, 1).await;
        let admission = PublicationAdmission { writer: writer.writes().adapter_writer().await.unwrap(), grant: None };
        let before = writer.head().cut();
        let id = PublicationId { database: LogId::of(DatabaseId(*DATABASE.as_bytes())), principal: [3; 32], key: vec![4; 16] };
        let part = Part::new(Vec::new(), Vec::new(), None).unwrap();
        let part_key = PartKey { cell: PartCell::HOME, name: vec![1] };
        let staged = writer.stage_publication_part(admission, &id, part_key.clone(), None, part.clone(), 2).await.unwrap();
        let receipt = writer.publish_publication(admission, &id, staged.manifest, None, None, DecisionVisibility::unrestricted()).await.unwrap();
        let Some(Evidence::Applied { head, .. }) = receipt.adapter else { panic!("applied receipt") };
        assert_eq!(head.cut.through, receipt.basis.version());
        assert!(receipt.basis.version() > before.basis.version());
        assert_eq!(writer.head().meta.staging_root().charged_bytes(), 0);
        let key = publication::receipt_key(&id.principal, &id.key);
        drop(writer);
        let mut writer = cell.writer(DATABASE, 2).await;
        let admission = PublicationAdmission { writer: writer.writes().adapter_writer().await.unwrap(), grant: None };
        let reopened = writer.writes().tx_status(&key).await.unwrap();
        assert_eq!(reopened.basis, receipt.basis);
        assert_eq!(writer.head().meta.staging_root().charged_bytes(), 0);

        let replayed = writer.publish_publication(admission, &id, staged.manifest, None, None, DecisionVisibility::unrestricted()).await.unwrap();
        assert!(replayed.replayed);
        assert_eq!(replayed, reopened);
        for (manifest, tail, within) in [
            ([0; 32], None, None),
            (staged.manifest, Some(&part), None),
            (staged.manifest, None, Some(HistoryWindow::NotBefore(Timestamp(3)))),
        ] {
            let changed = writer.publish_publication(admission, &id, manifest, tail, within, DecisionVisibility::unrestricted()).await.unwrap();
            assert!(matches!(changed.adapter, Some(Evidence::Unrecorded(Refusal::KeyConflict))));
        }
        let error = writer.stage_publication_part(admission, &id, part_key, None, part, 2).await.unwrap_err();
        assert_eq!(error.code, rtdb_tx::errors::IDEMPOTENCY_KEY);
        assert_eq!(writer.head().cut().basis, receipt.basis);
    }

    #[tokio::test]
    async fn staged_parts_survive_writer_replay_and_abandon_has_no_row_effects() {
        use crate::test_support::{Cell, DATABASE};
        use rtdb_tx::publication::{Part, PartCell, PartKey, PublicationId};
        use rtdb_value::coord::{DatabaseId, LogId};

        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut writer = cell.writer(DATABASE, 1).await;
        let admission = PublicationAdmission { writer: writer.writes().adapter_writer().await.unwrap(), grant: None };
        let before = writer.head().cut();
        let id = PublicationId { database: LogId::of(DatabaseId(*DATABASE.as_bytes())), principal: [2; 32], key: vec![3; 16] };
        let key = PartKey { cell: PartCell::HOME, name: vec![4] };
        let part = Part::new(Vec::new(), Vec::new(), None).unwrap();
        let staged = writer.stage_publication_part(admission, &id, key.clone(), None, part.clone(), 2).await.unwrap();
        drop(writer);
        let mut writer = cell.writer(DATABASE, 2).await;
        let admission = PublicationAdmission { writer: writer.writes().adapter_writer().await.unwrap(), grant: None };
        let pages = rtdb_fold_persisted::history::StagingPageReader::new(&writer.store);
        let protected = writer.head().meta.staging_root().reachable_objects(&pages).await.unwrap();
        let claims = rtdb_unit_store::reclaim_ledger::CollectionRecords::new(&writer.store).log_tail_claims(DATABASE).await.unwrap();
        let tail = claims.into_iter().map(|claim| claim.object).collect::<BTreeSet<_>>();
        assert!(!protected.is_empty());
        assert!(protected.is_subset(&tail));
        assert_eq!(writer.stage_publication_part(admission, &id, key.clone(), None, part.clone(), 2).await.unwrap(), staged);
        assert_eq!(writer.head().meta.staging_root().charged_bytes(), 2);
        assert_eq!(writer.abandon_publication(admission, &id, staged.manifest).await.unwrap(), 2);
        assert_eq!(writer.head().meta.staging_root().charged_bytes(), 0);
        assert_eq!(writer.head().cut(), before);
        drop(writer);
        let mut writer = cell.writer(DATABASE, 3).await;
        let admission = PublicationAdmission { writer: writer.writes().adapter_writer().await.unwrap(), grant: None };
        assert_eq!(writer.abandon_publication(admission, &id, staged.manifest).await.unwrap(), 2);
        assert!(writer.abandon_publication(admission, &id, [0; 32]).await.is_err());
        assert!(writer.stage_publication_part(admission, &id, key, None, part, 2).await.is_err());
        assert_eq!(writer.head().meta.staging_root().charged_bytes(), 0);
        assert_eq!(writer.head().cut(), before);
    }

    #[tokio::test]
    async fn publication_commands_require_the_seated_writer_binding() {
        use crate::test_support::{Cell, DATABASE};
        use rtdb_tx::publication::{Part, PartCell, PartKey, PublicationId};
        use rtdb_typed::submit::{AdapterWriter, Evidence, SubmitGrant, SubmitSeal};

        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut core = cell.writer(DATABASE, 1).await;
        core.options.staging_stock_bytes = 2;
        let handle = WriterHandle::new(core);
        let writer = handle.adapter_writer().await.unwrap();
        let admission = PublicationAdmission { writer, grant: None };
        let stale = PublicationAdmission { writer: AdapterWriter { epoch: writer.epoch + 1, ..writer }, grant: None };
        let expired = PublicationAdmission { writer, grant: Some(SubmitGrant { expiry: Timestamp::MIN, erases: false }) };
        let id = PublicationId { database: writer.db_log, principal: [2; 32], key: vec![3; 16] };
        let key = PartKey { cell: PartCell::HOME, name: vec![4] };
        let part = Part::new(Vec::new(), Vec::new(), None).unwrap();
        let stage = |admission| handle.stage_publication_part(admission, id.clone(), key.clone(), None, part.clone());

        assert_eq!(stage(stale).await.unwrap_err().code, crate::errors::FENCED);
        assert_eq!(stage(expired).await.unwrap_err().code, crate::errors::WORKLOAD_GRANT);
        let overstock = PartKey { cell: PartCell::HOME, name: vec![4, 5] };
        assert_eq!(
            handle.stage_publication_part(admission, id.clone(), overstock, None, part.clone()).await.unwrap_err().code,
            crate::errors::STAGING_EXHAUSTED,
        );
        let staged = stage(admission).await.unwrap();
        let publish = |admission| handle.publish_publication(admission, id.clone(), staged.manifest,
            None, None, DecisionVisibility::unrestricted(), SubmitSeal::ReceiptOnly);
        assert_eq!(handle.abandon_publication(stale, id.clone(), staged.manifest).await.unwrap_err().code, crate::errors::FENCED);
        assert_eq!(publish(stale).await.unwrap_err().code, crate::errors::FENCED);
        assert!(matches!(publish(admission).await.unwrap().0.adapter, Some(Evidence::Applied { .. })));
        assert_eq!(publish(stale).await.unwrap_err().code, crate::errors::FENCED);
    }

    #[tokio::test]
    async fn a_staging_directory_is_charged_at_its_order_point_without_moving_the_row_cut() {
        use crate::test_support::{Cell, DATABASE};
        use rtdb_fold_persisted::history::{StagingRoot, StagingRootEdit};
        use rtdb_format::cow_page::{PageDigest, RootRef};
        use rtdb_value::object::PhysicalObjectName;

        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut writer = cell.writer(DATABASE, 1).await;
        let binding = writer.writes().adapter_writer().await.unwrap();
        let admission = PublicationAdmission { writer: binding, grant: None };
        let id = rtdb_tx::publication::PublicationId {
            database: binding.db_log, principal: [1; 32], key: vec![2; 16],
        };
        let before = writer.head().cut();
        let next = StagingRoot::new(
            Some(RootRef {
                address: PhysicalObjectName { database_id: Uuid::from_u128(0x00000000000040008000000000000002), sequence: 10 },
                digest: PageDigest([1; 32]), length: 1024, height: 0, summary: vec![],
            }),
            2048,
            None,
            None,
        ).unwrap();
        let stage = StagingRootEdit { predecessor: StagingRoot::EMPTY, next: next.clone() };
        let units = BTreeSet::new();
        let install = |staging_limit| StagingRootInstall::Stage { units: &units, staging_limit, lease_cutoff: None };
        let refused = writer.commit_staging_root(admission, &id, stage.clone(), install(2047)).await.unwrap_err();
        assert_eq!(refused.code, crate::errors::STAGING_EXHAUSTED);
        assert_eq!(writer.head().meta.staging_root(), &StagingRoot::EMPTY);
        writer.commit_staging_root(admission, &id, stage.clone(), install(2048)).await.unwrap();
        assert_eq!(writer.head().meta.staging_root(), &next);
        writer.commit_staging_root(admission, &id, stage, install(0)).await.unwrap();
        writer.commit_staging_root(admission, &id, StagingRootEdit { predecessor: next, next: StagingRoot::EMPTY }, StagingRootInstall::Abandon).await.unwrap();
        assert_eq!(writer.head().meta.staging_root(), &StagingRoot::EMPTY);
        assert_eq!(writer.head().cut(), before);
    }

    #[tokio::test]
    async fn a_grant_that_expires_before_staging_root_install_leaves_the_root_and_cut_held() {
        use crate::test_support::{Cell, DATABASE};
        use rtdb_fold_persisted::history::{StagingRoot, StagingRootEdit};
        use rtdb_typed::submit::SubmitGrant;

        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut writer = cell.writer(DATABASE, 1).await;
        let binding = writer.writes().adapter_writer().await.unwrap();
        let id = rtdb_tx::publication::PublicationId {
            database: binding.db_log, principal: [1; 32], key: vec![2; 16],
        };
        let expiry = Timestamp(writer.options.wall.now().as_micros().saturating_add(100));
        let admission = PublicationAdmission { writer: binding, grant: Some(SubmitGrant { expiry, erases: false }) };
        writer.begin_publication(admission, &id).await.unwrap();
        let cut = writer.head().cut();
        cell.time.store(expiry.0, std::sync::atomic::Ordering::SeqCst);
        let edit = StagingRootEdit { predecessor: StagingRoot::EMPTY, next: StagingRoot::EMPTY };
        let error = writer.commit_staging_root(admission, &id, edit, StagingRootInstall::Abandon).await.unwrap_err();
        assert_eq!(error.code, crate::errors::WORKLOAD_GRANT);
        assert_eq!(writer.head().meta.staging_root(), &StagingRoot::EMPTY);
        assert_eq!(writer.head().cut(), cut);
    }

    #[tokio::test]
    async fn protected_staging_abandons_or_erases_only_the_retired_part_keys() {
        use crate::test_support::{Cell, DATABASE};
        use rtdb_blob::{error::Error, key::ObjectKey};
        use rtdb_fold_persisted::history::StagingPageReader;
        use rtdb_tx::publication::{Part, PartCell, PartKey, PublicationId};
        use rtdb_typed::submit::Submit;
        use rtdb_unit_store::reclaim_ledger::CollectionRecords;

        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut writer = cell.writer(DATABASE, 1).await;
        let bind = writer.writes().adapter_writer().await.unwrap();
        let admission = PublicationAdmission { writer: bind, grant: None };
        let publication = |key| PublicationId { database: bind.db_log, principal: [1; 32], key: vec![key; 16] };
        let key = PartKey { cell: PartCell::HOME, name: b"part".to_vec() };
        let protected = |unit: &[u8]| Part::new(Vec::new(), vec![adapter::Mutation::Add(BoundedAdd {
            units_on_create: [unit.to_vec()].into(), ..add()
        })], None).unwrap();
        let store = cell.units();
        let read = StagingPageReader::new(&store);
        let before = writer.head().cut();
        let abandoned = writer.stage_publication_part(admission, &publication(2), key.clone(), None, protected(b"other"), 4096).await.unwrap();
        let first = writer.head().meta.staging_root().protected_payloads(&read).await.unwrap();
        assert_eq!(first.len(), 1);
        let erased = writer.stage_publication_part(admission, &publication(3), key.clone(), None, protected(b"subject"), 4096).await.unwrap();
        assert_ne!(abandoned.manifest, erased.manifest);
        assert_eq!(writer.head().cut(), before);
        let both = writer.head().meta.staging_root().protected_payloads(&read).await.unwrap();
        let abandoned_object = ObjectKey::new(first.first().unwrap().to_string()).unwrap();
        let erased_object = ObjectKey::new(both.difference(&first).next().unwrap().to_string()).unwrap();

        drop(writer);
        let mut writer = cell.writer(DATABASE, 2).await;
        let admission = PublicationAdmission { writer: writer.writes().adapter_writer().await.unwrap(), grant: None };
        let pages = writer.publication_pages().unwrap();
        let directory = crate::publication::Directory::new(&pages, &writer.options.memory);
        let held = directory.held_part(writer.head().meta.staging_root(), &publication(3), &key).await.unwrap().unwrap();
        let fold_set = held.decision_fold_set.unwrap();
        assert_eq!(fold_set.database_mark(), None);
        assert_eq!(fold_set.lineage_mark().entry(*DATABASE.as_bytes()), Some(None));
        let charge = writer.abandon_publication(admission, &publication(2), abandoned.manifest).await.unwrap();
        assert_eq!(writer.abandon_publication(admission, &publication(2), abandoned.manifest).await.unwrap(), charge);
        assert!(matches!(store.read_object(&abandoned_object, rtdb_store::ObjectRead::Fresh).await, Err(Error::KeyPunctured { .. })));
        assert!(store.read_object(&erased_object, rtdb_store::ObjectRead::Fresh).await.is_ok());

        let request = GuardedWrite::adapter([1; 32], Submit {
            database_id: bind.db_log.bytes(), retry_key: vec![6; 16], guards: vec![], ops: vec![erase()],
            alternative: None, within: None,
        });
        assert!(writer.apply_transaction(&request).await.unwrap().erasure.is_some());
        assert_eq!(writer.head().meta.staging_root().charged_bytes(), 0);
        assert!(matches!(store.read_object(&erased_object, rtdb_store::ObjectRead::Fresh).await, Err(Error::KeyPunctured { .. })));
        assert!(CollectionRecords::new(&store).staged_payload_page(DATABASE, None).await.unwrap().0.is_empty());
        let refusal = writer.stage_publication_part(admission, &publication(3), key, None, protected(b"subject"), 4096).await.unwrap_err();
        assert_eq!(refusal.erased_unit(), Some(b"subject".as_slice()));
    }

    /// SHARD-v2 R37, R57 §7: in a database of shards a part lives at the owner of its cells, a handoff installs it at the
    /// receiver before the giver retires it, and a seat appends what home posted it, so custody is judged against every owner's
    /// root. Guessed fixture (unrun): two roots of one writer stand for a split's giver, which kept the second part, and its
    /// receiver, which holds the first.
    #[tokio::test]
    async fn protected_payload_keys_survive_while_any_owner_s_root_names_them() {
        use crate::test_support::{Cell, DATABASE};
        use rtdb_blob::{error::Error, key::ObjectKey};
        use rtdb_fold_persisted::history::StagingPageReader;
        use rtdb_tx::publication::{Part, PartCell, PartKey, PublicationId};

        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut writer = cell.writer(DATABASE, 1).await;
        let bind = writer.writes().adapter_writer().await.unwrap();
        let admission = PublicationAdmission { writer: bind, grant: None };
        let publication = |key| PublicationId { database: bind.db_log, principal: [1; 32], key: vec![key; 16] };
        let key = PartKey { cell: PartCell::HOME, name: b"part".to_vec() };
        let protected = |unit: &[u8]| Part::new(Vec::new(), vec![adapter::Mutation::Add(BoundedAdd {
            units_on_create: [unit.to_vec()].into(), ..add()
        })], None).unwrap();
        let store = cell.units();
        let read = StagingPageReader::new(&store);
        let moved = writer.stage_publication_part(admission, &publication(2), key.clone(), None, protected(b"moved"), 4096).await.unwrap();
        let receiver = writer.head().meta.staging_root().clone();
        writer.stage_publication_part(admission, &publication(3), key, None, protected(b"kept"), 4096).await.unwrap();
        let both = writer.head().meta.staging_root().clone();
        let first = receiver.protected_payloads(&read).await.unwrap();
        let moved_object = ObjectKey::new(first.first().unwrap().to_string()).unwrap();
        let kept_object = ObjectKey::new(both.protected_payloads(&read).await.unwrap().difference(&first).next().unwrap().to_string()).unwrap();

        // The giver's root once it retired the moved part: only the kept one.
        let pages = writer.publication_pages().unwrap();
        let directory = crate::publication::Directory::new(&pages, &writer.options.memory);
        let holding = directory.holding(&both, &publication(2)).await.unwrap();
        let witnessed = rtdb_value::timestamp::Timestamp(0);
        let (_, edit) = directory.abandon_held(&holding, &publication(2), moved.manifest, witnessed, witnessed).await.unwrap();
        let giver = edit.expect("the giver releases the moved part").next;
        pages.finish().await.unwrap();

        let lineage = writer.options.units.lineage();
        super::publication::retire_unheld_payloads(&store, DATABASE, 1, lineage, &[giver.clone(), receiver]).await.unwrap();
        assert!(store.read_object(&moved_object, rtdb_store::ObjectRead::Fresh).await.is_ok(), "the receiver's root keeps the moved key");
        assert!(store.read_object(&kept_object, rtdb_store::ObjectRead::Fresh).await.is_ok(), "the giver's root keeps its own key");
        super::publication::retire_unheld_payloads(&store, DATABASE, 1, lineage, &[giver]).await.unwrap();
        assert!(matches!(store.read_object(&moved_object, rtdb_store::ObjectRead::Fresh).await, Err(Error::KeyPunctured { .. })),
            "a key no owner's root names retires");
        assert!(store.read_object(&kept_object, rtdb_store::ObjectRead::Fresh).await.is_ok());
        // A newer writer's claim is that writer's to retire.
        super::publication::retire_unheld_payloads(&store, DATABASE, 0, lineage, &[]).await.unwrap();
        assert!(store.read_object(&kept_object, rtdb_store::ObjectRead::Fresh).await.is_ok());
    }

    #[tokio::test]
    async fn a_unit_closed_after_stage_preparation_prevents_root_installation() {
        use crate::test_support::{Cell, DATABASE};
        use rtdb_fold_persisted::history::StagingRoot;
        use rtdb_tx::publication::{Part, PartCell, PartKey, PublicationId};
        use rtdb_typed::submit::Submit;

        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut writer = cell.writer(DATABASE, 1).await;
        let binding = writer.writes().adapter_writer().await.unwrap();
        let admission = PublicationAdmission { writer: binding, grant: None };
        let id = PublicationId { database: binding.db_log, principal: [1; 32], key: vec![2; 16] };
        let part_key = PartKey { cell: PartCell::HOME, name: b"part".to_vec() };
        let subject = b"subject".to_vec();
        let part = Part::new(Vec::new(), vec![adapter::Mutation::Add(BoundedAdd {
            units_on_create: [subject.clone()].into(), ..add()
        })], None).unwrap();
        let units = part.new_units();
        writer.require_staging_units_open(&units).await.unwrap();
        let pages = writer.publication_pages().unwrap();
        let directory = crate::publication::Directory::new(&pages, &writer.options.memory);
        let (_, edit) = directory.stage(&StagingRoot::EMPTY, &id, part_key, None, part, 4096, None).await.unwrap();
        pages.finish().await.unwrap();
        let erase = GuardedWrite::adapter(id.principal, Submit {
            database_id: id.database.bytes(), retry_key: vec![6; 16], guards: vec![], ops: vec![erase()],
            alternative: None, within: None,
        });
        let receipt = writer.apply_transaction(&erase).await.unwrap();
        assert!(receipt.erasure.is_some());
        let staging = StagingRootInstall::Stage { units: &units, staging_limit: 4096, lease_cutoff: None };
        let error = writer.commit_staging_root(admission, &id, edit.unwrap(), staging).await.unwrap_err();
        assert_eq!(error.erased_unit(), Some(subject.as_slice()));
        assert_eq!(writer.head().meta.staging_root(), &StagingRoot::EMPTY);
        assert_eq!(writer.head().cut().basis, receipt.basis);
    }

    #[tokio::test]
    async fn staged_unchanged_guards_survive_reopen_and_conflict_only_on_their_covered_rows() {
        use crate::test_support::{Cell, DATABASE};
        use rtdb_tx::publication::{Part, PartCell, PartKey, PublicationId};
        use rtdb_typed::{model::TableDef, submit::{Evidence, PutRow, Refusal, Submit}};

        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut writer = cell.writer(DATABASE, 1).await;
        let binding = writer.writes().adapter_writer().await.unwrap();
        let admission = PublicationAdmission { writer: binding, grant: None };
        let publication = |key| PublicationId { database: binding.db_log, principal: [1; 32], key: vec![key; 16] };
        let write = |key, ops| GuardedWrite::adapter([1; 32], Submit {
            database_id: binding.db_log.bytes(), retry_key: vec![key; 16],
            guards: vec![], ops, alternative: None, within: None,
        });
        let row = |place: &[u8]| adapter::Mutation::Put {
            table: table(), row: PutRow {
                id: b"row".to_vec(), place: place.to_vec(), units: BTreeSet::new(),
                valid_from: None, valid_to: None, expires: None, columns: Default::default(),
            },
        };
        let before = writer.apply_transaction(&write(3, vec![adapter::Mutation::Define(TableDef {
            table: table(), columns: vec![], indexes: vec![], valid_time: false, expires: false, place_by: None,
        })])).await.unwrap().basis.position();
        writer.apply_transaction(&write(4, vec![row(b"earlier-unrelated")])).await.unwrap();
        let part = Part::new(vec![adapter::Guard::Unchanged {
            predicate: Predicate {
                table: table(), places: [b"guarded".to_vec()].into(), families: BTreeSet::new(), valid: ValidSelect::All, filter: None,
            },
            since: before,
        }, adapter::Guard::Absent {
            predicate: Predicate {
                table: table(), places: [b"empty".to_vec()].into(), families: BTreeSet::new(), valid: ValidSelect::All, filter: None,
            },
        }], vec![], None).unwrap();
        let key = PartKey { cell: PartCell::HOME, name: b"part".to_vec() };
        let first = writer.stage_publication_part(admission, &publication(5), key.clone(), None, part.clone(), 4096).await.unwrap();
        let second = writer.stage_publication_part(admission, &publication(6), key.clone(), None, part, 4096).await.unwrap();
        drop(writer);

        let mut writer = cell.writer(DATABASE, 2).await;
        let admission = PublicationAdmission { writer: writer.writes().adapter_writer().await.unwrap(), grant: None };
        let pages = writer.publication_pages().unwrap();
        let directory = crate::publication::Directory::new(&pages, &writer.options.memory);
        let held = directory.held_part(writer.head().meta.staging_root(), &publication(6), &key).await.unwrap().unwrap();
        let prefix = held.unchanged_prefix.unwrap();
        assert_eq!(prefix.guards, [0].into());
        assert_eq!(prefix.absent_guards, [1].into());
        writer.apply_transaction(&write(7, vec![row(b"later-unrelated")])).await.unwrap();
        let applied = writer.publish_publication(admission, &publication(5), first.manifest, None, None, DecisionVisibility::unrestricted()).await.unwrap();
        assert!(matches!(applied.adapter, Some(Evidence::Applied { .. })));
        let charge = writer.head().meta.staging_root().charged_bytes();
        assert!(charge > 0);

        writer.apply_transaction(&write(8, vec![row(b"empty")])).await.unwrap();
        let conflict = writer.publish_publication(admission, &publication(6), second.manifest, None, None, DecisionVisibility::unrestricted()).await.unwrap();
        assert!(matches!(conflict.adapter, Some(Evidence::Unrecorded(Refusal::AssertFailed { guard: 1 }))));
        writer.apply_transaction(&write(9, vec![row(b"guarded")])).await.unwrap();
        let conflict = writer.publish_publication(admission, &publication(6), second.manifest, None, None, DecisionVisibility::unrestricted()).await.unwrap();
        assert!(matches!(conflict.adapter, Some(Evidence::Unrecorded(Refusal::AssertFailed { guard: 0 }))));
        assert_eq!(writer.head().meta.staging_root().charged_bytes(), charge);
    }

    #[tokio::test]
    async fn row_retries_need_an_available_durable_prefix() {
        use crate::test_support::{Cell, DATABASE};
        use super::super::{seat::Health, tests::put};

        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut writer = cell.writer(DATABASE, 1).await;
        writer.seat.health = Health::Unavailable(None);
        let claims = VerifiedClaims::default();
        let request = put(1, 1, "unavailable");

        let single = writer.writes().decide_one(&request, None, None, &claims, None, None).await;
        assert!(matches!(single, Err(error) if error.code.name == "rtdb/no-writer"));
        let group = writer.writes().decide_group(vec![(request, None, None, None), (put(2, 2, "unavailable"), None, None, None)], &claims).await;
        assert_eq!(group.len(), 2);
        assert!(group.into_iter().all(|result| matches!(result, Err(error) if error.code.name == "rtdb/no-writer")));
    }

    #[tokio::test]
    async fn a_durable_row_retry_is_answered_before_parking_refuses_admission() {
        use crate::test_support::{Cell, DATABASE};
        use super::super::tests::put;

        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut writer = cell.writer(DATABASE, 1).await;
        let request = put(1, 1, "original");
        let original = writer.apply_transaction(&request).await.unwrap();
        let before = writer.db_log.head().await.unwrap();
        writer.seat.parking = true;

        let retry = writer.apply_transaction(&request).await.unwrap();
        assert_eq!(retry, Receipt { replayed: true, ..original });

        let claims = VerifiedClaims::default();
        let mut decisions = writer.writes().decide_group(vec![(put(1, 2, "changed"), None, None, None), (put(2, 2, "new"), None, None, None)], &claims).await.into_iter();
        assert!(matches!(decisions.next(), Some(Err(error)) if error.code.name == "rtdb/idempotency-key"));
        assert!(matches!(decisions.next(), Some(Err(error)) if error.code.name == "rtdb/parking"));
        assert_eq!(writer.db_log.head().await.unwrap(), before);
    }

    #[tokio::test]
    async fn a_retry_and_conflicting_body_wait_for_the_original_receipt() {
        use crate::test_support::{Cell, DATABASE};
        use super::super::tests::put;

        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut writer = cell.writer(DATABASE, 1).await;
        let work = |request| {
            let (reply, answer) = oneshot::channel();
            (Work { request, claims: VerifiedClaims::default(), origin: Origin::Local(reply), prefetched: None }, answer)
        };
        let (original, mut original_answer) = work(put(1, 1, "original"));
        let (retry, mut retry_answer) = work(put(1, 1, "original"));
        let (changed, mut changed_answer) = work(put(1, 2, "changed"));
        let mut staged = VecDeque::new();
        let mut joined = JoinedRetries::default();

        stage_batch(&mut writer, &mut staged, &mut joined, vec![original, retry, changed]).await;
        assert_eq!(staged.len(), 1);
        assert!(matches!(original_answer.try_recv(), Err(oneshot::error::TryRecvError::Empty)));
        assert!(matches!(retry_answer.try_recv(), Err(oneshot::error::TryRecvError::Empty)));
        assert!(matches!(changed_answer.try_recv(), Err(oneshot::error::TryRecvError::Empty)));

        let Staged { work, write, .. } = staged.pop_front().unwrap();
        let mut authority = writer.write_view().append_authority(write.entry.epoch).unwrap();
        let Appended { accepted, frame_digests, .. } = authority.append(vec![write], 0).await.ok().unwrap();
        let receipts = writer.writes().publish_staged(authority.writer_epoch, accepted, frame_digests).await.unwrap();
        let [receipt]: [Receipt; 1] = receipts.try_into().unwrap();
        joined.answer(&writer, work, Ok(receipt)).await;

        let original = original_answer.await.unwrap().unwrap();
        let retry = retry_answer.await.unwrap().unwrap();
        assert_eq!(retry, Receipt { replayed: true, ..original });
        assert_eq!(changed_answer.await.unwrap().unwrap_err().code.name, "rtdb/idempotency-key");
    }

    fn record(inputs: u64, absorbs_erase: Option<Version>) -> Box<PublishRecord> {
        let publication = Publication {
            table_oid: 1,
            base: rtdb_value::coord::Lsn(1),
            inputs: (0..inputs).map(|seq| ObjectName { space: rtdb_value::object::ObjectSpace::from_bytes([1; 32]), seq }).collect(),
            tail: None,
            outputs: Vec::new(),
            drop_markers_below: None,
            absorbs_erase, horizon: None,
        };
        Box::new(PublishRecord::new(&publication, Vec::new()).unwrap())
    }

    fn offer(waiting: &mut Waiting, record: Box<PublishRecord>, deadline: Option<Timestamp>) {
        offer_rewrite(waiting, record, deadline, None);
    }

    fn offer_rewrite(waiting: &mut Waiting, record: Box<PublishRecord>, deadline: Option<Timestamp>, rewrite: Option<CapRewrite>) {
        let class = DerivedClass::of(&record, |_| deadline.ok_or_else(|| Anomaly::from_code(rtdb_value::error::Code::new("test/unknown-deadline", rtdb_value::error::Kind::Fault(rtdb_value::error::FaultKind::Internal)), "unknown")), rewrite);
        assert!(waiting.offer(class, Box::new(PublicationRequest::new(*record, rtdb_fold_core::erasure::LedgerMark::empty())), oneshot::channel().0).is_ok());
    }

    #[tokio::test]
    async fn a_planned_entry_carries_its_grants_version_and_the_append_checks_its_position_holds_it() {
        use crate::test_support::{Cell, DATABASE};
        use super::super::tests::put;

        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut writer = cell.writer(DATABASE, 1).await;
        let Planned::Append(sample) = writer.writes().decide_one(&put(1, 1, "planned"), None, None, &VerifiedClaims::default(), None, None).await.unwrap()
        else { panic!("decide_one plans an append") };
        assert!(sample.entry.sections.section(<rtdb_fold_persisted::sections::TxBatch as rtdb_value::schema::Schema>::NAME).is_some());
        let (_, staged) = writer.write_state.writer.as_ref().unwrap().pipeline.newest_staged().unwrap();
        let epoch = AppendAuthority { epoch: rtdb_value::coord::WriterEpoch(4) };
        for offset in [0, 9] {
            let stream = FrameCoordinates::aligned_at(Lsn(7), Version(7 + offset)).unwrap();
            let decided = Decision::Append { position: 7 + offset, entry: sample.entry.sections.clone() };
            let Planned::Append(write) = plan(decided, epoch, stream, Some((7 + offset, staged))).unwrap()
            else { panic!("an append decision plans an append") };
            assert_eq!(write.version, Version(7 + offset));
            assert_eq!(write.at, Lsn(7), "at N = 1 the position is the stream's position of the version");
            assert!(places_version(stream, &write));
            let moved = Append { at: Lsn(8), ..write };
            assert!(!places_version(stream, &moved), "a position that holds another version is refused at append");
        }
    }

    #[test]
    fn an_erasure_rewrite_is_admitted_before_a_compaction_that_waited_longer() {
        let mut waiting = Waiting::default();
        offer(&mut waiting, record(2, None), None);
        offer(&mut waiting, record(0, Some(Version(1))), Some(Timestamp(10)));
        let classes = waiting.drain().into_iter().map(|(class, ..)| class).collect::<Vec<_>>();
        assert_eq!(classes, [DerivedClass::Erasure { deadline: Timestamp(10) }, DerivedClass::Compaction]);
        assert!(waiting.drain().is_empty(), "one gap admits every waiting publication");
    }

    #[test]
    fn the_erasure_rewrite_with_the_earlier_deadline_is_admitted_first_whatever_the_arrival_order() {
        let mut waiting = Waiting::default();
        offer(&mut waiting, record(0, Some(Version(1))), Some(Timestamp(20)));
        offer(&mut waiting, record(0, Some(Version(2))), Some(Timestamp(10)));
        offer(&mut waiting, record(0, Some(Version(3))), None);
        offer(&mut waiting, record(0, Some(Version(4))), Some(Timestamp(10)));
        let admitted = waiting.drain().into_iter()
            .map(|(class, derived, _)| (class, derived.record().publication().absorbs_erase))
            .collect::<Vec<_>>();
        assert_eq!(admitted, [
            (DerivedClass::Erasure { deadline: Timestamp::MIN }, Some(Version(3))),
            (DerivedClass::Erasure { deadline: Timestamp(10) }, Some(Version(2))),
            (DerivedClass::Erasure { deadline: Timestamp(10) }, Some(Version(4))),
            (DerivedClass::Erasure { deadline: Timestamp(20) }, Some(Version(1))),
        ], "an unknown deadline is due now, then earliest deadline first, arrival order within a tie");
    }

    #[test]
    fn a_horizon_rewrite_is_admitted_after_a_compaction() {
        let mut waiting = Waiting::default();
        let expired = Publication { horizon: Some(Timestamp(5)), ..record(1, None).publication().clone() };
        offer(&mut waiting, Box::new(PublishRecord::new(&expired, Vec::new()).unwrap()), None);
        offer(&mut waiting, record(2, None), None);
        let classes = waiting.drain().into_iter().map(|(class, ..)| class).collect::<Vec<_>>();
        assert_eq!(classes, [DerivedClass::Compaction, DerivedClass::Horizon]);
    }

    #[test]
    fn an_indexed_tables_cap_rewrite_is_admitted_after_erasures_and_before_compactions_and_an_unindexed_one_last() {
        let mut waiting = Waiting::default();
        offer_rewrite(&mut waiting, record(1, None), None, Some(CapRewrite::Unindexed));
        offer(&mut waiting, record(2, None), None);
        let expired = Publication { horizon: Some(Timestamp(5)), ..record(1, None).publication().clone() };
        offer(&mut waiting, Box::new(PublishRecord::new(&expired, Vec::new()).unwrap()), None);
        offer_rewrite(&mut waiting, record(1, None), None, Some(CapRewrite::Indexed));
        offer(&mut waiting, record(0, Some(Version(1))), Some(Timestamp(10)));
        let classes = waiting.drain().into_iter().map(|(class, ..)| class).collect::<Vec<_>>();
        assert_eq!(classes, [
            DerivedClass::Erasure { deadline: Timestamp(10) }, DerivedClass::RestoreIndexes,
            DerivedClass::Compaction, DerivedClass::Horizon, DerivedClass::Materialize,
        ]);
    }

    #[test]
    fn a_full_slot_hands_the_publication_back() {
        let mut waiting = Waiting::default();
        for _ in 0..WAITING_CAPACITY {
            offer(&mut waiting, record(2, None), None);
        }
        assert!(waiting.offer(DerivedClass::Compaction, Box::new(PublicationRequest::new(*record(2, None), rtdb_fold_core::erasure::LedgerMark::empty())), oneshot::channel().0).is_err());
    }
}

/// An append a keeper answered as equivocation: the writer's seal and one it holds of the same key cannot lie on one
/// history, so a writer bug or a second process signing with the segment's key signed one of them, which signals key
/// compromise. Paged, counted in `rtdb_writer_equivocated_total`, and never retried: the writer is withdrawn. The write's
/// outcome is unknown and the database enters quarantine pending operator review.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct WriterEquivocation {
    pub(crate) database: uuid::Uuid,
    /// The keeper's seal, where it verified under the segment's key.
    pub(crate) held: Option<logkeeper_contract::BatchSeal>,
    pub(crate) sent: logkeeper_contract::BatchSeal,
}

impl WriterEquivocation {
    /// Counts the incident in `incidents`, logs it with both seals, and answers the anomaly the write fails with.
    pub(crate) fn raise(&self, incidents: &dyn rtdb_observe::IncidentSink) -> Anomaly {
        incidents.record(rtdb_observe::Incident::new(
            crate::incidents::WRITER_EQUIVOCATED_TOTAL,
            rtdb_log::errors::WRITER_EQUIVOCATED.name,
            format!("A keeper answered the append as equivocation: {self:?}"),
        ).with_database(self.database.to_string()));
        let seal = |seal: &logkeeper_contract::BatchSeal| {
            let mut bytes = Vec::new();
            seal.put(&mut bytes);
            bytes.iter().map(|byte| format!("{byte:02x}")).collect::<String>()
        };
        tracing::error!(target: "rtdb::incident", database = %self.database, code = rtdb_log::errors::WRITER_EQUIVOCATED.name,
            held = ?self.held.as_ref().map(seal), sent = %seal(&self.sent), unverified_after = self.sent.previous_last.0,
            "Possible key compromise: a keeper answered this writer's append as equivocation, a writer bug or a second process signing with the segment's key; history after position {} is unverified",
            self.sent.previous_last.0);
        Anomaly::from_code(crate::errors::WRITER_EQUIVOCATED,
            format!("Writer equivocation incident, possible key compromise; the write outcome is unknown: {self:?}"))
    }
}
