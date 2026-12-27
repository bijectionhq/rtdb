#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod asked;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod attempt_error;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod beacon_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod park_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod plan_step;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod publication_turn;
mod confirmed;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod cut_action;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod cut_attempt;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod cut_slot;
mod decisions;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod desk_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod duty_step;
mod erase_hold;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod inquiry;
mod leave;
mod maintenance_authority;
mod ports;
mod publication;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod publication_flow_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod publication_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod publication_told;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod publish_run;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod abandon_run;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod commit_run;
pub(super) mod record_sections;
mod recovery;
mod revocations;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod route_step;
mod stages;
mod submission;
mod submission_time;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod turns;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod upkeep_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod witness_time;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod writer_w31_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod writer_w32_step;

use beacon_step::{HorizonStep, asks_owner_time, horizon_step, moves_witness, reaches_horizon};
use cut_action::{CutAction, CutEvent, CutPhase, CutSubmissionKind};
use cut_attempt::{CheckpointWork, CutIntake, checkpoint_intake};
use cut_slot::cut_phase;
use decisions::resolve_prefetched;
pub(in crate::pipeline) use decisions::fewer_rows;
use duty_step::{Swept, Told};
use maintenance_authority::MaintenancePermit;
use stages::{AppliedGroup, LoggedGroup};
pub(in crate::pipeline) use stages::Unsent;
pub(in crate::pipeline) use stages::answer::{AcknowledgedEnd, Answer};
use submission::burst;
use turns::{CutBar, Gates, Turns, WriterAct, WriterEvent, WriterSource};
use witness_time::WitnessTime;
use record_sections::RecordSections;
use revocations::{Observation, RevocationPoll};
use route_step::Preparation;
use super::fences::{EnrollmentObservation, FenceEnrollmentPoll};
#[cfg(test)]
use submission::{JoinedRetries, Staged, stage_batch};
pub mod admission_roots;
pub mod row_deadlines;

use rtdb_tx_contract::transaction_api::{PHYSICAL_ERASURE, TIMED_TRANSACT, TRANSACT_REQUIRES};
use rtdb_log::no_writer;
use rtdb_erase_ledger::looked_up::OwnAnswers;
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    sync::Arc,
};

use sha2::{Digest, Sha256};
use logkeeper_contract::{Lsn, Predecessor, SegmentId};
use logkeeper_effects::Tick;
use rtdb_reclaim_ledger::{collection::CollectionRecords, collection::SegmentExtent, collection::SegmentRetirementState};
use rtdb_log::SegmentLogError;
use rtdb_row_deadlines::DeadlineStore;
use rtdb_value::coord::{DatabaseId, LogId, SpeculativeGeneration, WriterEpoch};
use rtdb_keys::tokens::TokenKeyRing;
use rtdb_token_issuer::{VerifiedClaims, verify_claims_in};
use rtdb_format::log_record::{ContinuingRecord as Record, reservation::{ReservationEvent, ReservationRecord}};
use rtdb_catalog::PublishRecord;
use rtdb_tx::transact::{COUNT_RANGE_CONSTRAINT, Frame, GROUPED_COUNT_CONSTRAINT, LINEARIZABLE, RELATIVE_VALID_TIME, WriteAuthority,
    GuardedWrite, Lookup, TransactState, read_until};
use rtdb_tx_contract::receipt::Receipt;
use rtdb_tx_contract::identity::TxKey;
use rtdb_fold_persisted::head::HeadState;
use rtdb_fold_persisted::durable_roots::publication::{FileRecords, PublishableNow, Stored};
use rtdb_catalog::{Admission, Decision as CatalogDecision, PublicationRequest, UnpublishedBudget};
use rtdb_maintenance::CapRewrite;
use rtdb_fold_persisted::persisted::{ReadKey, ReadSet, prefetch};
use rtdb_unit_store::cache::BufferPool;
use logkeeper_contract::Lsn as LogPosition;
use {
    rtdb_domain::scope::{DecisionScope, ScopeGrant}, rtdb_value::{error::{Anomaly, BusyKind, ConflictKind, Kind, Result}, id::TableRef, timestamp::Timestamp, coord::{Version, Cut as Basis}},
    rtdb_budget::memory::MemoryReservation,
    rtdb_domain::claim::evidence::ClaimVerifier,
};
use tokio::{
    sync::{mpsc, oneshot, watch},
};

use futures::{FutureExt, future::BoxFuture};
use tokio_util::{sync::CancellationToken, task::AbortOnDropHandle};

use rtdb_effects::actor::{Desk, Sources, drive_exclusive};
use rtdb_lineage::lineage::fork_fence::FenceGate;

use {rtdb_history::SectionFamily, rtdb_frame_evidence::frame_header::FrameCoordinates};
use rtdb_log::append_capacity::AppendKind;
use crate::acknowledged::{self, Acknowledged};
use rtdb_value::error::AfterApply;
use rtdb_log::segment_log::{AppendFailure, Claim};

use rtdb_tx::log_entry::RecordLog;
use rtdb_tx::request::{FamilyResolution, HeldCopies, HeldCopiesWork, Request, RequestKind};
use rtdb_index::generation::{RouterGeneration, RouterGenerationId, RouterGenerationState, RouterRetirement};
use rtdb_tx::typed::routers::{RouterCalibrationCommit, RouterChange, RouterCommit};
use rtdb_fold_persisted::router_rows::{decode_generation, router_row_id};
use rtdb_index::generation::{router_generations_table, router_models_table};
use crate::speculation::{DecisionSnapshot, PreResolved, SnapshotMark, SpeculationDecision, SpeculativeHead, UnpublishedDecision, unread_status};
use crate::publication::PublicationAdmission;
use rtdb_typed_model::submit::Decided;
use super::adapter_submit::not_seat;
use super::grant::scope_step;
use super::receipt_evidence::{ReceiptsNow, Recorded};
use rtdb_tx_contract::adapter::{AdapterSubmitOptions, SubmitScope};

use super::log_pressure::{Relief, ReliefMark, ReliefSchedule};
use publication_turn::{Purpose, TurnLine};
use upkeep_step::{Gap, Shipped, cuts_again, ships_before, takes_write};
use super::bound_seed;
use super::flush::{CheckpointOwner, CutWork, DROP_ATTEMPTS, PreparedCut, PreparedPublication, PreparedRoot, PreparedTables, PublicationBasis, SegmentEvidence, UploadedCut, WRITER_UPLOAD_LEASE};
use super::{
    Entry, LogAppend, LogBudget, AppendAuthority, WriterCore, Parked, Role,
    SegmentLog, Speculation, Uuid, missing_receipt, next,
    sequencer,
};

const SUBMISSION_QUEUE_CAPACITY: usize = 2048;
const MAX_ADAPTIVE_GROUP_SIZE: usize = 1024;

pub const FEATURES: &[&str] = &[LINEARIZABLE, TIMED_TRANSACT, TRANSACT_REQUIRES, RELATIVE_VALID_TIME, PHYSICAL_ERASURE, COUNT_RANGE_CONSTRAINT, GROUPED_COUNT_CONSTRAINT, "row-visibility",
    rtdb_tx_contract::transaction_api::RANKED_INDEX_DECLARATIONS];
pub(super) const SCOPED_FEATURES: &[&str] = &[LINEARIZABLE, TIMED_TRANSACT, TRANSACT_REQUIRES, PHYSICAL_ERASURE, "row-visibility"];
pub type Reply<T> = oneshot::Sender<Result<T>>;

#[derive(Clone, Copy)]
struct AnchoredReceipt<'a> {
    key: &'a rtdb_domain::retry_identity::RetryIdentity,
    namespace: Option<[u8; 32]>,
    anchor: rtdb_value::id::Place,
    wanted: rtdb_tx_contract::receipt::ReceiptMatch,
}

/// Simulation observations of the FIFO head and the first prepared group
/// in that burst. Neither observation is an append acknowledgement.
#[cfg(feature = "test-support")]
pub struct PairArrival {
    pub first: rtdb_domain::retry_identity::RetryIdentity,
    pub prepared: oneshot::Receiver<[PreparedMember; 2]>,
}

#[cfg(feature = "test-support")]
#[derive(Debug)]
pub struct PreparedMember {
    pub key: rtdb_domain::retry_identity::RetryIdentity,
    pub position: Lsn,
    pub commitment: logkeeper_contract::Digest32,
    pub retained_charge: u64,
}

enum Submission {
    #[cfg(feature = "test-support")]
    AwaitPair(Reply<oneshot::Receiver<PairArrival>>),
    RevocationPoll(AppendAuthority, Observation),
    Write(Work),
    Control(Box<ports::WriterControl>),
    AfterCut(Box<ports::AfterCutControl>),
    #[cfg(any(test, feature = "test-support"))]
    Inspect(Box<dyn FnOnce(&WriterCore) + Send>),
    Shutdown(leave::Leaving, Reply<()>),
    End(leave::Leaving, Reply<()>),
    FenceForMove(leave::Leaving, super::MoveBasis, Reply<super::FencedForMove>),
    DrainFenceLineage { namespace: rtdb_typed_model::fence::FenceNamespace, rebuild: Uuid, reply: Reply<Lsn> },
    ResumeFenceLineage { namespace: rtdb_typed_model::fence::FenceNamespace, rebuild: Uuid, reply: Reply<()> },
    Flush(Reply<Option<LogPosition>>),
    IdleOwnerTime { after: Version, through: Version, reply: Reply<Option<IdleMark>> },
    ReceiptWitness { horizon: Timestamp, reply: Reply<ReceiptWitness> },
    Park(Reply<Parked>),
    Publication(Box<PreparedPublication>, Reply<CatalogDecision>),
    Router {
        writer_epoch: u64, planned: rtdb_fold_core::erasure::LedgerMark, request: Box<Request>, looked_up: Arc<OwnAnswers>,
        reply: Reply<Receipt>,
    },
    RetireRouters {
        erased_at: Version, models: BTreeSet<rtdb_value::id::Iid>, reply: Reply<BTreeSet<RouterRetirement>>,
    },
}

/// Has its own channel, so it does not wait behind the queue. Between submissions it is heard before a ready one
/// (`Turns::rank`). A burst takes no further submission once a control waits, and hears the control while it waits for the log.
enum Control {
    Shutdown(leave::Leaving, Reply<()>),
    End(leave::Leaving, Reply<()>),
    FenceForMove(leave::Leaving, super::MoveBasis, Reply<super::FencedForMove>),
    DrainFenceLineage { namespace: rtdb_typed_model::fence::FenceNamespace, rebuild: Uuid, reply: Reply<Lsn> },
}

pub struct Scope {
    labels: ScopeGrant,
    namespace: [u8; 32],
    visibility: DecisionScope,
}

impl Scope {
    fn authority(&self) -> WriteAuthority<'_> {
        WriteAuthority {
            labels: Some(&self.labels),
            receipt_namespace: self.namespace,
        }
    }
}

/// Who ordered a queued write and how it is answered: the authority it is decided under travels with the reply it
/// owes, so a typed submit always carries its epoch and is answered with its own sealed frame, and every other write a receipt reply.
pub enum Origin {
    Local(Reply<Receipt>),
    Admitted { visibility: DecisionScope, namespace: Option<[u8; 32]>, reply: Reply<Receipt> },
    Scoped(Scope, Reply<Receipt>),
    /// A serving write under a workload grant that carries no erase rights.
    Serving { epoch: u64, expiry: Timestamp, reply: Reply<Receipt> },
    /// A typed submit under the writer epoch its exchange bound, under `grant` when it names one, answered with its
    /// receipt and the frame that proves it.
    Typed {
        epoch: u64,
        grant: Option<rtdb_typed_model::submit::SubmitGrant>,
        options: AdapterSubmitOptions,
        reply: Reply<(Receipt, Option<rtdb_log::sealed_frame::SealedFrame>)>,
    },
}

impl Origin {
    fn premises(&self) -> rtdb_tx_contract::premises::FreshPremises<'_> {
        match self {
            Self::Typed { options, .. } => options.premises(),
            Self::Local(_) | Self::Admitted { .. } | Self::Scoped(..) | Self::Serving { .. } => rtdb_tx_contract::premises::FreshPremises::NONE,
        }
    }

    fn take_decided(&mut self) -> Option<rtdb_tx_contract::adapter::DecidedHook> {
        match self {
            Self::Typed { options, .. } => options.decided.take(),
            Self::Local(_) | Self::Admitted { .. } | Self::Scoped(..) | Self::Serving { .. } => None,
        }
    }

    fn scope(&self) -> Option<&Scope> {
        match self {
            Self::Scoped(scope, _) => Some(scope),
            Self::Local(_) | Self::Admitted { .. } | Self::Serving { .. } | Self::Typed { .. } => None,
        }
    }

    fn visibility(&self) -> Option<&DecisionScope> {
        match self {
            Self::Admitted { visibility, .. } => Some(visibility),
            Self::Scoped(scope, _) => Some(&scope.visibility),
            Self::Local(_) | Self::Serving { .. } | Self::Typed { .. } => None,
        }
    }

    /// The ordering authority supplies the namespace. The request supplies the key and anchor.
    fn receipt_namespace(&self) -> Option<[u8; 32]> {
        self.transaction().authority().map(|authority| authority.receipt_namespace)
    }

    /// The order the writer checks when a retained receipt does not settle the request.
    fn transaction(&self) -> TransactionOrder<'_> {
        match self {
            Self::Local(_) => TransactionOrder::Local,
            Self::Admitted { visibility, namespace, .. } => TransactionOrder::Admitted(visibility, *namespace),
            Self::Scoped(scope, _) => TransactionOrder::Scoped(scope.authority(), &scope.visibility),
            Self::Serving { epoch, expiry, .. } => TransactionOrder::Granted { epoch: *epoch, expiry: *expiry, erases: false },
            Self::Typed { epoch, grant, options, .. } => TransactionOrder::Typed {
                epoch: *epoch, grant: grant.as_ref(), scope: options.serving_scope.as_ref(),
                require_dedicated_turn: options.require_dedicated_turn,
            },
        }
    }

    /// Recheck authority after projection and any seal lookup, immediately before sending a success.
    fn send_live<T>(database: &WriterCore, reply: Reply<T>, result: Result<T>) {
        drop(reply.send(result.and_then(|answer| {
            database.require_live_seat().map_err(interrupted)?;
            Ok(answer)
        })));
    }

    fn reply_sync(self, database: &WriterCore, result: Result<Answer>) {
        let result = result.map(Answer::into_receipt);
        match self {
            Self::Local(reply) | Self::Admitted { reply, .. } | Self::Scoped(_, reply) | Self::Serving { reply, .. } => {
                Self::send_live(database, reply, result);
            }
            Self::Typed { reply, .. } => Self::send_live(database, reply, result.map(|receipt| (receipt, None))),
        }
    }

    /// A typed submit's reply carries its own frame under the original seal of the batch holding it.
    async fn reply(self, database: &WriterCore, result: Result<Answer>) {
        let Self::Typed { reply, options, .. } = self else {
            return self.reply_sync(database, result);
        };
        let sealed = match result {
            Ok(answer) => database.write_view().submit_seal(answer.into_receipt(), options.commit_requirement).await.map_err(Anomaly::from),
            Err(error) => Err(error),
        };
        Self::send_live(database, reply, sealed);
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
    Maintenance(&'a MaintenancePermit),
    Admitted(&'a DecisionScope, Option<[u8; 32]>),
    Scoped(WriteAuthority<'a>, &'a DecisionScope),
    /// A typed submit's transaction: it applies only while `epoch`, the writer epoch its exchange bound, is this
    /// database's writer epoch (`WriteView::require_adapter_epoch`); the append is fenced by the keepers under it.
    Bound { epoch: u64 },
    /// A grant's transaction: its scope names `epoch`, it expires at `expiry`, and `erases` is whether the grant
    /// carries erase rights, which a suspended database requires of a granted erasure (`granted_kind`).
    Granted { epoch: u64, expiry: Timestamp, erases: bool },
    Typed {
        epoch: u64,
        grant: Option<&'a rtdb_typed_model::submit::SubmitGrant>,
        scope: Option<&'a SubmitScope>,
        require_dedicated_turn: bool,
    },
}

impl<'a> TransactionOrder<'a> {
    fn visibility(self) -> Option<&'a DecisionScope> {
        match self {
            Self::Admitted(visibility, _) | Self::Scoped(_, visibility) => Some(visibility),
            Self::Local | Self::Maintenance(_) | Self::Bound { .. } | Self::Granted { .. } | Self::Typed { .. } => None,
        }
    }

    fn authority(self) -> Option<WriteAuthority<'a>> {
        match self {
            Self::Scoped(scope, _) => Some(scope),
            Self::Admitted(_, namespace) => namespace.map(WriteAuthority::all_labels),
            Self::Local | Self::Maintenance(_) | Self::Bound { .. } | Self::Granted { .. } | Self::Typed { .. } => None,
        }
    }
}

struct Work {
    force_stamped: bool,
    preparation: Preparation,
    request: GuardedWrite,
    claims: VerifiedClaims,
    origin: Origin,
    /// The write's reads, prefetched by its caller at the writer's last published snapshot ([`WriterHandle::order`]).
    prefetched: Option<Prefetched>,
    /// Monotonic time from channel offer through refreshes and ordered service.
    timing: Option<submission_time::WriteTime>,
}

/// A write's reads as its caller prefetched them on its own task at a [`DecisionSnapshot`] of the speculative head, and
/// the read admission they are charged to until the writer decides the write.
pub(super) struct Prefetched {
    resolved: Option<PreResolved>,
    witness: Option<rtdb_log::time::PreparedWitness>,
    mark: SnapshotMark,
    /// Receipt comparison is always against the acknowledged ledger, even with a staged suffix.
    durable: ReadSet,
    reads: ReadSet,
    admission: Admission,
}

/// A single, closed refresh intake. Only this worker's fixed input can draw subscriptions.
/// OnceCell lets independent reads finish in either order without issuing another challenge.
struct RefreshCohort {
    seat: Option<rtdb_log::segment_log::SeatedLog>,
    members: std::num::NonZeroUsize,
    round: tokio::sync::OnceCell<Option<std::sync::Mutex<rtdb_log::time::PreparedCohort>>>,
}

impl RefreshCohort {
    fn new(seat: Option<rtdb_log::segment_log::SeatedLog>, members: std::num::NonZeroUsize) -> Self {
        Self { seat, members, round: tokio::sync::OnceCell::new() }
    }

    async fn witness(&self) -> Option<rtdb_log::time::PreparedWitness> {
        let seat = self.seat.as_ref()?;
        let round = self.round.get_or_init(|| async {
            tracing::debug!(target: "rtdb::writer::commit", refresh_stamp_requests = 1u64);
            seat.prepare_cohort(self.members).await.ok().map(std::sync::Mutex::new)
        }).await;
        // A stamp serves one read. After a panic the round gives none.
        round.as_ref()?.lock().ok()?.next()
    }
}

impl Work {
    fn can_prepare_open_time(&self, durable: &ReadSet) -> bool {
        use rtdb_tx::time_window::TimeWindow;
        let order = self.origin.transaction();
        let window = TimeWindow::of(&self.request);
        let ordinary = matches!(order, TransactionOrder::Local | TransactionOrder::Admitted(..) | TransactionOrder::Scoped(..)
            | TransactionOrder::Bound { .. } | TransactionOrder::Typed { grant: None, require_dedicated_turn: false, .. });
        if !witness_time::may_probe(
            ordinary, self.request.publication_live_until().is_some(), self.request.fence_read_count().is_some(),
            self.request.window.not_before.is_some(), self.request.window.before.is_some(), window.not_before.is_some(),
        ) {
            return false;
        }
        let namespace = order.authority().map(|authority| authority.receipt_namespace);
        witness_time::receipt_absent(durable.receipt(self.request.anchor, namespace.as_ref(), self.request.key.as_bytes()))
    }

    fn can_prepare_time(&self, durable: &ReadSet) -> bool {
        self.request.retry_horizon().is_none()
            && rtdb_tx::time_window::TimeWindow::of(&self.request) == rtdb_tx::time_window::TimeWindow::OPEN
            && self.can_prepare_open_time(durable)
    }

    fn can_use_append_witness(
        &self, durable: &ReadSet, lower: Timestamp, ceiling: Timestamp, meta: &rtdb_fold_persisted::history::DbHead,
    ) -> bool {
        let needs_round = self.request.adapter_submit().is_some_and(|(_, submit)| submit.all_ops().any(rtdb_typed_model::submit::Mutation::needs_round));
        if !plan_step::allows_append_witness(self.force_stamped, self.batchable(), self.can_prepare_open_time(durable), needs_round) {
            return false;
        }
        let before = rtdb_tx::time_window::TimeWindow::of(&self.request).before.map(|before| before.0);
        let horizon = self.request.retry_horizon().map(|horizon| horizon.0);
        match WitnessTime::of(before, horizon, lower.0, ceiling.0) {
            WitnessTime::Refused => false,
            WitnessTime::Open => true,
            WitnessTime::KeyedAtLower => self.request.admit_key(lower, meta).is_ok(),
        }
    }

    /// Whether the append itself can witness the time of this write, asked before the write is ordered.
    fn append_can_witness(
        &self, durable: &ReadSet, seat: &rtdb_log::segment_log::SeatedLog,
        wall: &dyn logkeeper_effects::WallClock, meta: &rtdb_fold_persisted::history::DbHead,
    ) -> bool {
        // Both `latest_safe_lower()` and `meta.witnessed_lo()` are already widened once.
        let lower = Timestamp(desk_step::later_witness(
            seat.witnessed.latest_safe_lower().map(|witness| witness.as_micros()),
            meta.witnessed_lo().unwrap_or(Timestamp::MIN).0,
        ));
        append_ceiling(seat, wall).is_some_and(|ceiling| self.can_use_append_witness(durable, lower, ceiling, meta))
    }

    /// [`Self::append_can_witness`] at the seat of the writer, if it has one.
    fn seat_can_witness(
        &self, durable: &ReadSet, seat: Option<&rtdb_log::segment_log::SeatedLog>,
        wall: &dyn logkeeper_effects::WallClock, snapshot: &DecisionSnapshot,
    ) -> bool {
        seat.is_some_and(|seat| self.append_can_witness(durable, seat, wall, &snapshot.head().meta))
    }

    async fn prepare(
        &self, snapshot: &DecisionSnapshot, seat: Option<&rtdb_log::segment_log::SeatedLog>,
        wall: &dyn logkeeper_effects::WallClock, features: &'static [&'static str],
        buffers: &Arc<BufferPool>, memory: &Arc<rtdb_budget::memory::MemoryBudget>,
    ) -> Result<Prefetched> {
        let mut admission = Admission::read(memory)?;
        let authority = self.origin.transaction().authority();
        let features = if self.origin.scope().is_some() { SCOPED_FEATURES } else { features };
        let durable = snapshot.receipt_reads(&self.request, authority, buffers, &mut admission).await?;
        let append_witness = self.seat_can_witness(&durable, seat, wall, snapshot);
        let stamp = async {
            let seat = seat.filter(|_| !self.force_stamped && !append_witness && self.can_prepare_time(&durable))?;
            let witness = seat.prepare_witness().await.ok();
            tracing::debug!(target: "rtdb::writer::commit", prepared_witnesses = u64::from(witness.is_some()));
            witness
        };
        let (reads, witness) = logkeeper_effects::join2(
            snapshot.prefetch(&self.request, features, &self.claims, authority,
                self.origin.visibility(), seat.map(|seat| seat.epoch), buffers, &mut admission, None),
            stamp,
        ).await;
        let (reads, resolved) = reads?;
        Ok(Prefetched { mark: snapshot.mark, durable, reads, resolved, admission, witness })
    }

    /// Repairs replace residual keys only at their exact predecessor.
    /// Retained reads and decisions keep their original mark for validation.
    async fn refresh(
        &mut self, snapshot: &DecisionSnapshot, cohort: &RefreshCohort, partial: Option<decisions::Repair>,
        wall: &dyn logkeeper_effects::WallClock, features: &'static [&'static str], buffers: &Arc<BufferPool>,
        memory: &Arc<rtdb_budget::memory::MemoryBudget>,
    ) -> Result<Prefetched> {
        let retained = self.prefetched.take().filter(|p| p.mark.generation == snapshot.mark.generation);
        let authority = self.origin.transaction().authority();
        let features = if self.origin.scope().is_some() { SCOPED_FEATURES } else { features };
        let (mut admission, prior, retained, repair) = match (retained, partial) {
            (Some(p), _) => (p.admission, Some(p.durable), Some((p.mark, p.reads, p.resolved)), None),
            (None, Some(p)) if p.mark == snapshot.mark => (p.admission, None, None, Some((p.reads, p.missing))),
            (None, _) => (Admission::read(memory)?, None, None, None),
        };
        let durable = self.refresh_receipt(snapshot, authority, prior, buffers, &mut admission).await?;
        let append_witness = self.seat_can_witness(&durable, cohort.seat.as_ref(), wall, snapshot);
        let stamp = self.refresh_stamp(cohort, &durable, append_witness);
        let refresh = async {
            if let Some((mark, reads, resolved)) = retained {
                tracing::debug!(target: "rtdb::writer::commit", retained_preparations = 1u64);
                return Ok((mark, reads, resolved));
            }
            let (reads, resolved) = snapshot.prefetch(&self.request, features, &self.claims, authority,
                self.origin.visibility(), cohort.seat.as_ref().map(|seat| seat.epoch), buffers, &mut admission, repair).await?;
            Ok::<_, Anomaly>((snapshot.mark, reads, resolved))
        };
        let (prepared, witness) = logkeeper_effects::join2(refresh, stamp).await;
        let (mark, reads, resolved) = prepared?;
        Ok(Prefetched { mark, durable, reads, resolved, admission, witness })
    }

    async fn refresh_receipt(
        &self, snapshot: &DecisionSnapshot, authority: Option<WriteAuthority<'_>>, prior: Option<ReadSet>,
        buffers: &Arc<BufferPool>, admission: &mut Admission,
    ) -> Result<ReadSet> {
        let namespace = authority.map(|scope| scope.receipt_namespace);
        let key = TransactState::anchored_receipt_read_key(&self.request.key, namespace, self.request.anchor);
        match prior {
            Some(set) if plan_step::reuse_receipt_read(set.cut() == snapshot.acknowledged_cut(), set.contains(&key)) => Ok(set),
            _ => snapshot.receipt_reads(&self.request, authority, buffers, admission).await,
        }
    }

    async fn refresh_stamp(
        &self, cohort: &RefreshCohort, durable: &ReadSet, append_witness: bool,
    ) -> Option<rtdb_log::time::PreparedWitness> {
        if append_witness || !self.can_prepare_time(durable) { return None; }
        let witness = cohort.witness().await;
        tracing::debug!(target: "rtdb::writer::commit", prepared_witnesses = u64::from(witness.is_some()));
        witness
    }

    fn observe_queue(&mut self, now: Tick) {
        if let Some(timing) = &mut self.timing { timing.dequeue(now); }
    }

    fn key(&self) -> TxKey {
        TxKey { namespace: self.origin.receipt_namespace(), key: self.request.key.clone() }
    }

    fn batchable(&self) -> bool {
        !self.request.has_generation_lease() && !self.request.uses_erasure() && !self.request.validates_only() && self.request.ticket().is_none()
            && !self.request.adapter_submit().is_some_and(|(_, submit)| submit.edits_interests()
                || submit.has_issued_fence_writes())
    }
}

/// The latest time that a keeper can stamp an append sent now, if this host's clock may propose one.
fn append_ceiling(
    seat: &rtdb_log::segment_log::SeatedLog, wall: &dyn logkeeper_effects::WallClock,
) -> Option<Timestamp> {
    seat.append_time(wall.now().as_micros(), seat.log.clock_bounds().max_behind_us)
}

/// Owns the serial writer actor task, isolating it onto a dedicated single-thread runtime when the writer's runtime port
/// runs tasks beside its caller, so client connection tasks cannot preempt the Judge loop. A port without an executor
/// (a paused current-thread runtime) keeps the actor on its caller's runtime.
enum WriterActor {
    Shared(AbortOnDropHandle<()>),
    Isolated {
        cancel: CancellationToken,
        thread: Option<std::thread::JoinHandle<()>>,
    },
}

impl WriterActor {
    fn spawn(database_id: [u8; 16], writer: Writer) -> Self {
        // An isolated actor runs on a single-threaded runtime; the port still runs its frame sealing beside it.
        if !writer.database.options.monotonic.parallel() {
            return Self::shared(writer);
        }
        let Ok(runtime) = tokio::runtime::Builder::new_current_thread().enable_all().build() else {
            return Self::shared(writer);
        };
        let name = format!(
            "rtdb-writer-{:02x}{:02x}{:02x}{:02x}",
            database_id[0], database_id[1], database_id[2], database_id[3],
        );
        Self::isolated(runtime, writer, |run| std::thread::Builder::new().name(name).spawn(run))
    }

    fn shared(writer: Writer) -> Self { Self::Shared(AbortOnDropHandle::new(rtdb_effects::task::spawn(Self::run(writer)))) }

    /// Runs the actor on the thread that `start` makes, or on its caller's runtime if the system refuses that thread.
    fn isolated(
        runtime: tokio::runtime::Runtime, writer: Writer,
        start: impl FnOnce(Box<dyn FnOnce() + Send>) -> std::io::Result<std::thread::JoinHandle<()>>,
    ) -> Self {
        let cancel = CancellationToken::new();
        let thread_cancel = cancel.clone();
        let dispatch = tracing::dispatcher::get_default(Clone::clone);
        // The thread takes the writer only once it runs, so a refused thread leaves the writer here.
        let (hand_over, taken) = std::sync::mpsc::sync_channel::<(tokio::runtime::Runtime, Writer)>(1);
        let thread = start(Box::new(move || {
            let Ok((runtime, writer)) = taken.recv() else { return };
            tracing::dispatcher::with_default(&dispatch, || {
                runtime.block_on(async move {
                    tokio::select! {
                        biased;
                        () = thread_cancel.cancelled() => {}
                        () = Self::run(writer) => {}
                    }
                });
                runtime.shutdown_background();
            });
        }));
        let (thread, refused) = match thread {
            Ok(thread) => (Some(thread), hand_over.send((runtime, writer)).err().map(|unsent| unsent.0)),
            Err(error) => {
                tracing::warn!(kind = ?error.kind(), "No thread for the writer; it runs on its caller's runtime");
                (None, Some((runtime, writer)))
            }
        };
        if let Some((runtime, writer)) = refused {
            runtime.shutdown_background();
            return Self::shared(writer);
        }
        Self::Isolated { cancel, thread }
    }

    async fn run(writer: Writer) {
        // Dropped after the writer, so whoever it wakes finds the status channel closed.
        let _death = ActorDeath { on_progress: Arc::clone(&writer.database.on_progress) };
        writer.run().await;
    }
}

/// Wakes the residency when a panic ends the actor. The seat then reads as vacated ([`WriterHandle::status`]), and the
/// residency's next visit releases it.
struct ActorDeath {
    on_progress: Arc<std::sync::Mutex<Option<Arc<dyn Fn() + Send + Sync>>>>,
}

impl Drop for ActorDeath {
    fn drop(&mut self) {
        if !std::thread::panicking() { return; }
        tracing::error!("A database writer panicked; its seat is released and the next request opens another writer");
        let notify = self.on_progress.lock().unwrap_or_else(std::sync::PoisonError::into_inner).clone();
        if let Some(notify) = notify { notify(); }
    }
}

impl Drop for WriterActor {
    fn drop(&mut self) {
        if let Self::Isolated { cancel, thread } = self {
            cancel.cancel();
            if let Some(handle) = thread.take()
                && handle.thread().id() != std::thread::current().id()
            {
                let _ = handle.join();
            }
        }
    }
}

const PREPARE_WIDTH: usize = 8;

pub struct WriterHandle {
    input: mpsc::Sender<Submission>,
    control: mpsc::Sender<Control>,
    leave: leave::LeaveAsks,
    _task: WriterActor,
    prepare_slots: Arc<tokio::sync::Semaphore>,
    database_id: [u8; 16],
    lineage_keys: rtdb_keys::lineage::LineageKeys,
    monotonic: Arc<dyn logkeeper_effects::Monotonic>,
    wall: Arc<dyn logkeeper_effects::WallClock>,
    tokens: Arc<dyn TokenKeyRing>,
    answer_holds: std::sync::OnceLock<Arc<dyn rtdb_tx::transact::AnswerHolds>>,
    answer_floor: rtdb_tx::transact::AnswerFloor,
    write_features: &'static [&'static str],
    record_facts: &'static dyn rtdb_format::log_record::RecordFacts,
    buffers: Arc<rtdb_unit_store::cache::BufferPool>,
    exact_mirror: Arc<std::sync::RwLock<Option<crate::exact_mirror::VerifiedExactState>>>,
    on_progress: Arc<std::sync::Mutex<Option<Arc<dyn Fn() + Send + Sync>>>>,
    fresh: Arc<std::sync::Mutex<Option<rtdb_log::FreshProbe>>>,
    /// The head register the floor in force is read from (`CutView` CV1), published with the seat.
    register: Arc<std::sync::Mutex<Option<rtdb_log::DatabaseLog>>>,
    /// Outlives the actor, so a report is not lost with it.
    equivocation: super::ReportedEquivocation,
    status: watch::Receiver<WriterStatus>,
    /// The speculative head the writer last published, at which [`Self::order`] prefetches a write's reads.
    snapshot: watch::Receiver<Option<Arc<PublishedSnapshot>>>,
    memory: Arc<rtdb_budget::memory::MemoryBudget>,
    prefetch_memory: Arc<rtdb_budget::memory::MemoryBudget>,
    applied: rtdb_log::AppliedWatch,
    restorable_floor: watch::Receiver<u64>,
    /// [`Self::end`] was asked: a request sent since reaches no writer.
    ended: std::sync::atomic::AtomicBool,
    /// Only a maintenance pass uses it.
    router_progress: std::sync::Mutex<rtdb_tx::typed::router_maintenance::RouterProgress>,
}

/// What the loss of the region would cost one database now.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RegionExposure {
    /// The acknowledged versions above the newest certified cut. RTDB's own records take versions too, so at most this
    /// many commits would be lost.
    pub versions: u64,
    /// That cut holds whatever was committed by this time of the keepers. `None` when no certified cut brings the
    /// database back: none holds it, or an open erase of whole rows keeps every import from accepting the image.
    pub census_us: Option<i64>,
}

#[derive(Clone)]
pub struct WriterStatus {
    /// Physical suffix lower bound and catalog digest hydrated at writer open, when serving from a checkpoint.
    pub opened_checkpoint: Option<(u64, [u8; 32])>,
    pub role: Role,
    seated_epoch: Option<u64>,
    seat: Option<rtdb_log::segment_log::SeatedLog>,
    pub failure: Option<Anomaly>,
    recovery: RecoveryWatch,
    space: SpaceWatch,
    pub retained_log_bytes: u64,
    pub unflushed_bytes: u64,
    /// Whether any table's level-0 file count has reached `l0_files_per_table`, so new writes to it
    /// are being refused with `Overload::CompactionBacklog` until compaction rolls them up.
    pub compaction_backlog: bool,
    pub needs_reseal: bool,
    pub roll_due: Option<tokio::time::Instant>,
    /// When the next row of this database expires, in microseconds.
    pub row_expiry_due: Option<i64>,
    /// The due that stands for the case that the writer dies before it sweeps those rows.
    pub expiry_invitation: super::expiry::ExpiryInvitation,
    /// What the seat holds: the one projection of the writer's seat lifecycle every residency verdict reads.
    pub occupancy: super::seat::SeatOccupancy,
}

impl WriterStatus {
    /// Whether the segment of this writer may be closed: a fence of it was sent or seen, or the writer holds no seat.
    pub fn may_be_fenced(&self) -> bool { self.seat.as_ref().is_none_or(|seat| seat.stand().fence_seen()) }

    fn of(database: &WriterCore) -> Self {
        let seat = database.seat_status();
        let l0_limit = database.write_state.unpublished.limits().l0_files_per_table;
        let compaction_backlog = database.seat.phase.prefix().is_some_and(|state| {
            let catalog = state.transactions.head().catalog();
            catalog.tables().any(|table| writer_w32_step::is_crowded(catalog.l0_count(table), l0_limit))
        });
        Self {
            opened_checkpoint: seat.opened_checkpoint(),
            role: database.role(),
            seated_epoch: database.db_log.seat().map(|seat| seat.epoch.0),
            seat: database.db_log.seat().cloned(),
            failure: database.require_locally_clear().err(),
            recovery: database.recovery_watch.clone(),
            space: database.space_watch.clone(),
            retained_log_bytes: database.retained_log_bytes().unwrap_or_default(),
            unflushed_bytes: database.write_view().unflushed_bytes(),
            compaction_backlog,
            needs_reseal: seat.needs_reseal(),
            roll_due: seat.roll_due(),
            row_expiry_due: database.row_expiry_due(),
            expiry_invitation: database.row_expiry.invitation().clone(),
            occupancy: seat.occupancy(),
        }
    }

    /// What is left once the actor is gone and can change nothing more: no writer holds the seat. A handoff that it had
    /// published still redirects.
    fn without_actor(mut self) -> Self {
        self.role = Role::Follower;
        self.seated_epoch = None;
        self.seat = None;
        self.recovery = RecoveryWatch::default();
        self.space = SpaceWatch::default();
        self.compaction_backlog = false;
        self.needs_reseal = false;
        self.roll_due = None;
        self.row_expiry_due = None;
        if let super::seat::SeatOccupancy::Occupied(_) = self.occupancy {
            self.occupancy = super::seat::SeatOccupancy::Vacated;
        }
        self
    }

    /// What stops the recovery of the writer, once an operator was told of it. The database takes no write until it is `None`.
    /// It is read as it stands now, because a writer whose attempt hangs publishes no status.
    pub fn recovery_refused(&self) -> Option<Anomaly> { self.recovery.told() }

    /// What keeps the log from giving space back, once an operator was told of it. Writes go on until the log is full.
    pub fn space_refused(&self) -> Option<Anomaly> { self.space.told() }

    /// The segment that the writer holds.
    pub fn segment(&self) -> Option<logkeeper_contract::SegmentId> { Some(self.seat.as_ref()?.stand().segment.id) }

    /// The segment for which the node should test its keys: a send was refused for want of it, or the writer owes a roll,
    /// which creates a key.
    pub fn key_in_doubt(&self) -> Option<logkeeper_contract::SegmentId> {
        let stand = self.seat.as_ref()?.stand();
        plan_step::key_in_doubt(self.needs_reseal, stand.key_refused()).then_some(stand.segment.id)
    }

    /// The node used its keys for `segment`: a refusal before that says nothing any more.
    pub fn keys_work(&self, segment: logkeeper_contract::SegmentId) {
        if let Some(stand) = self.seat.as_ref().map(|seat| seat.stand()).filter(|stand| stand.segment.id == segment) {
            stand.clear_key_refused();
        }
    }
}

struct Observations {
    status: watch::Sender<WriterStatus>,
    fresh: Arc<std::sync::Mutex<Option<rtdb_log::FreshProbe>>>,
    register: Arc<std::sync::Mutex<Option<rtdb_log::DatabaseLog>>>,
    snapshot: watch::Sender<Option<Arc<PublishedSnapshot>>>,
}

struct PublishedSnapshot {
    committed: Option<confirmed::CommittedPrefix>,
    decision: DecisionSnapshot,
    seat: rtdb_log::segment_log::SeatedLog,
    admission: super::WriterAdmission,
    erasures: Arc<rtdb_erase_ledger::erase_ledger::ErasureReader>,
    domain_objects: Arc<rtdb_unit_store::unit_store::UnitStore>,
}

impl Observations {
    /// Publishes the Home writer's status and, while it can serve, its speculative head.
    fn publish(&self, database: &WriterCore) {
        *self.fresh.lock().unwrap_or_else(|poisoned| poisoned.into_inner()) = database.seat_status().fresh_probe();
        *self.register.lock().unwrap_or_else(|poisoned| poisoned.into_inner()) = database.seat_status().floor_register();
        if database.seat.phase.writer().is_none() {
            database.recovery_watch.over();
            database.space_watch.over();
        }
        database.settle_space();
        let next = WriterStatus::of(database);
        let wake_residency = {
            let prev = self.status.borrow();
            desk_step::wakes_residency(next.needs_reseal, prev.needs_reseal, next.occupancy != prev.occupancy)
                || writer_w31_step::backlog_began(next.compaction_backlog, prev.compaction_backlog)
        };
        self.status.send_replace(next);
        self.publish_snapshot(database);
        if wake_residency {
            database.notify_progress();
        }
    }

    fn publish_snapshot(&self, database: &WriterCore) {
        let snapshot = (|| {
            let writer = database.seat.phase.serving()?;
            // A head whose masks lack an erase it folded would show the erased rows.
            if database.require_locally_clear().is_err() || database.unmasked_erase().is_some() { return None; }
            let decision = writer.pipeline.decision_snapshot().ok()?;
            Some(Arc::new(PublishedSnapshot {
                committed: confirmed::CommittedPrefix::capture(database),
                decision,
                seat: database.db_log.seat()?.clone(),
                admission: database.seat.admission.suspension,
                erasures: Arc::clone(&database.erasure_reader),
                domain_objects: Arc::clone(&database.options.domain_objects),
            }))
        })();
        self.snapshot.send_replace(snapshot);
    }

    fn notify_decided(&self, origin: &mut Origin, position: u64) {
        let Some(hear) = origin.take_decided() else { return };
        let published = self.snapshot.borrow();
        if let Some(snapshot) = published.as_ref()
            && desk_step::decision_visible(snapshot.decision.is_live(), snapshot.decision.mark.position, position)
        {
            hear(Decided { generation: snapshot.decision.mark.generation, position });
        }
    }
}

/// A Beacon that a writer appended with nothing in flight. No batch after `at` is timed before `time`: every grant starts at
/// [`rtdb_fold_persisted::history::DbHead::census_floor`] of the head it follows, in this writer and in each later one.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct IdleMark {
    pub at: Version,
    pub time: Timestamp,
}

/// Result of attempting to advance the keeper-witnessed lower bound for receipt reclamation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReceiptWitness {
    /// A beacon or root publication committed and published a root whose folded `witnessed_lo` covers the horizon (`>= horizon`).
    Advanced(Version),
    /// The horizon falls inside the keeper uncertainty interval `[lower, upper]`, or in-flight policy widening left the sealed bound short of the horizon; retry shortly.
    RetrySoon,
    /// The published root already covers the horizon, or the horizon is strictly in the future (`upper < horizon`).
    NotDue,
}

impl WriterHandle {
    #[cfg(feature = "test-support")]
    pub fn fixture(database: WriterCore) -> Self { Self::new(database) }

    pub fn database_id(&self) -> [u8; 16] { self.database_id }
    pub fn lineage_keys(&self) -> &rtdb_keys::lineage::LineageKeys { &self.lineage_keys }
    pub fn monotonic(&self) -> Arc<dyn logkeeper_effects::Monotonic> { Arc::clone(&self.monotonic) }
    pub fn wall(&self) -> Arc<dyn logkeeper_effects::WallClock> { Arc::clone(&self.wall) }
    pub fn token_keys(&self) -> Arc<dyn TokenKeyRing> { Arc::clone(&self.tokens) }
    pub fn write_features(&self) -> &'static [&'static str] { self.write_features }
    pub fn record_facts(&self) -> &'static dyn rtdb_format::log_record::RecordFacts { self.record_facts }
    pub fn buffers(&self) -> Arc<rtdb_unit_store::cache::BufferPool> { Arc::clone(&self.buffers) }

    /// A lock-free mirror of the committed head, for reads that need not confirm the writer's epoch.
    pub fn exact_mirror(&self) -> crate::exact_mirror::ExactQuorumMirror {
        let fresh = self.fresh.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).clone();
        crate::exact_mirror::ExactQuorumMirror::new(fresh, Arc::clone(&self.exact_mirror))
    }

    /// Lets the placement schedule its writer visit on apply or flush pressure without a watch task.
    pub fn on_local_progress(&self, notify: impl Fn() + Send + Sync + 'static) {
        *self.on_progress.lock().unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(Arc::new(notify));
    }

    /// What the writer last published. A writer whose actor a panic ended holds no seat, whatever it published last.
    pub fn status(&self) -> WriterStatus {
        let status = self.status.borrow().clone();
        let gone = self.actor_gone();
        match duty_step::told(gone, self.ended.load(std::sync::atomic::Ordering::Acquire)) {
            Told::Published => status,
            Told::Vacated => status.without_actor(),
            Told::Failed => {
                let mut status = status.without_actor();
                status.failure.get_or_insert_with(pipeline_closed);
                status
            }
        }
    }

    /// Whether the actor is gone. It alone holds the sender of the status.
    fn actor_gone(&self) -> bool { self.status.has_changed().is_err() }

    /// Evidence that `observed` names a segment owned by this writer's seat in `expected_epoch` (including in-place rolls).
    pub fn owns_observed_head(
        &self, observed: &rtdb_log::scoped_head::HeadObservation, expected_epoch: u64,
    ) -> Option<rtdb_log::scoped_head::Named> {
        if self.actor_gone() { return None; }
        let status = self.status.borrow();
        let seat = status.seat.as_ref().filter(|seat| writer_w32_step::has_epoch(seat.epoch.0, expected_epoch))?;
        seat.names_owned(observed)
    }

    /// Evidence that `observed` names this writer's exact active segment and tenure in `expected_epoch`.
    pub fn matches_observed_head(
        &self, observed: &rtdb_log::scoped_head::HeadObservation, expected_epoch: u64,
    ) -> Option<rtdb_log::scoped_head::Named> {
        if self.actor_gone() { return None; }
        let status = self.status.borrow();
        let seat = status.seat.as_ref().filter(|seat| writer_w32_step::has_epoch(seat.epoch.0, expected_epoch))?;
        seat.names_active(observed)
    }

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

    pub async fn job_root(&self) -> Result<Option<rtdb_maintenance::jobs::JobRoot>> {
        self.request(|reply| Submission::Control(Box::new(ports::WriterControl::JobRoot(reply)))).await
    }

    /// Runs a flush cut between ordered writes if policy calls for one, and reports the position of its `RootPublish`.
    pub async fn flush(&self) -> Result<Option<LogPosition>> {
        self.request(Submission::Flush).await
    }

    /// Asks the current single-log writer for time progress at the open end of an owner page.
    pub async fn advance_idle_owner_time(&self, after: Version, through: Version) -> Result<Option<IdleMark>> {
        self.request(|reply| Submission::IdleOwnerTime { after, through, reply }).await
    }

    /// Advances keeper-witnessed `witnessed_lo` via a checkpointed Beacon when `horizon` has been reached on a quiet database.
    pub async fn advance_receipt_witness(&self, horizon: Timestamp) -> Result<ReceiptWitness> {
        self.request(|reply| Submission::ReceiptWitness { horizon, reply }).await
    }

    /// Parks the database between ordered writes.
    pub async fn park(&self) -> Result<Parked> {
        self.request(Submission::Park).await
    }

    /// Resolves an adapter submission on the writer even if the caller drops the reply.
    /// The submit joins the ordered queue as a write under `epoch`: it is decided in arrival order on the speculative
    /// head and group-committed with the writes beside it, one frame of a shared batch, and keeps its own receipt.
    /// The answer carries its own frame with its inclusion proof under the original seal of the batch holding it.
    pub async fn adapter_submit(
        &self, epoch: u64, principal: [u8; 32], submit: rtdb_typed_model::submit::Submit,
        grant: Option<rtdb_typed_model::submit::SubmitGrant>, visibility: rtdb_domain::scope::DecisionScope,
    ) -> Result<(Receipt, Option<rtdb_log::sealed_frame::SealedFrame>)> {
        self.adapter_submit_with_fences(
            epoch, principal, submit, grant, visibility,
            Default::default(), None, AdapterSubmitOptions::default(),
            Default::default(), None, None, None,
        ).await
    }

    /// Carries the optional attempt and the writer's standing to the owner that decides the submission.
    /// Public writers also use the reservation book because they can overlap a public reservation.
    pub async fn adapter_submit_ordered(
        &self, epoch: u64, principal: [u8; 32], submit: rtdb_typed_model::submit::Submit,
        grant: Option<rtdb_typed_model::submit::SubmitGrant>, visibility: rtdb_domain::scope::DecisionScope,
        turn: rtdb_typed_model::reservation::Turn, work: Option<rtdb_typed_engine::submit::SubmitWork>, options: AdapterSubmitOptions,
    ) -> Result<(Receipt, Option<rtdb_log::sealed_frame::SealedFrame>)> {
        self.adapter_submit_with_fences(epoch, principal, submit, grant, visibility, turn, work, options,
            Default::default(), None, None, None).await
    }

    pub async fn adapter_submit_with_fences(
        &self, epoch: u64, principal: [u8; 32], submit: rtdb_typed_model::submit::Submit,
        grant: Option<rtdb_typed_model::submit::SubmitGrant>, visibility: rtdb_domain::scope::DecisionScope,
        turn: rtdb_typed_model::reservation::Turn, work: Option<rtdb_typed_engine::submit::SubmitWork>, options: AdapterSubmitOptions,
        fences: rtdb_tx_contract::premises::FencePremises, custody_edep: Option<u64>,
        write_admission: Option<rtdb_domain::admission::WriteAdmission>,
        descendant_reader: Option<Arc<dyn rtdb_typed_engine::erase::binding::DescendantBindingReader>>,
    ) -> Result<(Receipt, Option<rtdb_log::sealed_frame::SealedFrame>)> {
        maintenance_authority::require_public_submit(&submit).map_err(Anomaly::with_prior_use_unknown)?;
        let database = Uuid::from_bytes(self.database_id);
        let local = rtdb_reclaim_ledger::held_answers::HeldAnswers::new(
            self.buffers.object_store().ephemeral_custody(), database, self.lineage_keys.object_names().clone(),
        );
        let holds: &dyn rtdb_tx::transact::AnswerHolds = self.answer_holds.get().map_or(&local as &dyn rtdb_tx::transact::AnswerHolds, Arc::as_ref);
        let mut options = options;
        let looked_up = Arc::new(OwnAnswers::new(&self.memory));
        let request = Box::pin(GuardedWrite::adapter_admitted(principal, submit, visibility).with_turn(turn).with_submit_work(work)
            .with_looked_up(Arc::clone(&looked_up))
            .with_span(options.span)
            .with_fence_premises(fences).map_err(|lack| Anomaly::from(lack).with_prior_use_unknown())?
            .with_custody_edep(custody_edep).map_err(|lack| Anomaly::from(lack).with_prior_use_unknown())?
            .with_client_admission_tag(write_admission.as_ref().and_then(|admission| admission.client_tag.clone()))
            .with_permit_provenance(write_admission.map(|admission| admission.provenance)).map_err(Anomaly::with_prior_use_unknown)?
            .with_generation_lease(options.generation_lease.take())
            .with_decision(super::bind_decision(self.buffers.object_store().keys().entropy().as_ref(), options.request).map_err(Anomaly::with_prior_use_unknown)?)
            .with_fence_actor(options.fence_actor.take())
            .with_append_mark(options.append.clone())
            .open_adapter_witnesses(database, self.tokens.as_ref(), holds, &self.answer_floor, options.is_writer_bound)).await;
        self.order_adapter_with_probes(epoch, request, grant, options, looked_up, descendant_reader).await
    }

    async fn order_adapter_with_probes(
        &self, epoch: u64, request: GuardedWrite, grant: Option<rtdb_typed_model::submit::SubmitGrant>,
        mut options: AdapterSubmitOptions, looked_up: Arc<OwnAnswers>,
        descendant_reader: Option<Arc<dyn rtdb_typed_engine::erase::binding::DescendantBindingReader>>,
    ) -> Result<(Receipt, Option<rtdb_log::sealed_frame::SealedFrame>)> {
        use super::erasure::ProbeRound;
        let mut reordering = Reordering::new(binding_caller_end(request.adapter_submit().and_then(|(_, submit)| submit.within), grant));
        let mut probes = ProbeRound::new(descendant_reader);
        loop {
            let mut applied = self.watch_applied();
            let (decided, progress) = oneshot::channel();
            let attempt = AdapterSubmitOptions {
                commit_requirement: options.commit_requirement,
                serving_scope: options.serving_scope.clone(),
                require_dedicated_turn: options.require_dedicated_turn,
                basis_generation: options.basis_generation,
                versions: options.versions.clone(),
                decided: Some(Box::new(move |place| drop(decided.send(place)))),
                ..Default::default()
            };
            let claims = self.verify_claims(&request, None).await;
            let attempt_request = with_probes(request.clone(), &probes);
            let submitted = self.order(attempt_request, claims, |reply| Origin::Typed {
                epoch, grant, options: attempt, reply,
            });
            let (result, progress) = logkeeper_effects::join2(submitted, progress).await;
            if let Attempt::Answered(result) = Box::pin(self.finish_attempt(
                result, &mut reordering, &mut applied, &looked_up, &mut probes,
            )).await? {
                if let (Ok(progress), Some(decided)) = (progress, options.decided.take()) {
                    decided(progress);
                }
                return result;
            }
        }
    }

    async fn finish_attempt<T>(
        &self, result: Result<(Receipt, T)>, reordering: &mut Reordering, applied: &mut rtdb_log::AppliedWatch,
        looked_up: &OwnAnswers, probes: &mut super::erasure::ProbeRound,
    ) -> Result<Attempt<T>> {
        use super::erasure::ProbeProgress;
        use park_step::RefusalAction;
        match result {
            Err(error) => match park_step::refusal_action(Reordering::waits_on(&error), Reordering::looks_up(&error)) {
                RefusalAction::Wait => self.reorder(reordering, applied, error).await?,
                RefusalAction::Lookup => self.look_up(reordering, looked_up, error).await?,
                RefusalAction::Answer => return Ok(Attempt::Answered(Err(error))),
            },
            Ok((receipt, exact)) => match probes.after_refusal(&receipt).await? {
                ProbeProgress::Return => return Ok(Attempt::Answered(Ok((receipt, exact)))),
                ProbeProgress::Retry => reordering.probe_round()?,
            },
        }
        Ok(Attempt::Retry)
    }

    /// Releases the append attempt while waiting to order `refusal`'s submission again: for the local fold to advance,
    /// a remote owner to settle, or the reservation it defers to to lapse, within `reordering`'s deadline. Answers the
    /// refusal the submission ends with once that deadline passes, and `refusal` itself where it is not one to wait on.
    async fn reorder(&self, reordering: &mut Reordering, applied: &mut rtdb_log::AppliedWatch, refusal: Anomaly) -> Result<()> {
        const PARK_POLL: std::time::Duration = std::time::Duration::from_millis(100);
        let now = self.monotonic.now();
        let wall = self.wall.now().as_micros();
        let (wake, expired) = if refusal.code == rtdb_tx::errors::BINDING_REPLAN {
            (now.saturating_add(PARK_POLL), binding_incomplete().in_place_of(&refusal))
        } else if refusal.code == rtdb_tx_contract::errors::RESERVATION_DEFERRED
            && let Some(until) = refusal.context.get("until-micros").and_then(|until| until.as_i64())
        {
            let lapse = std::time::Duration::from_micros(until.saturating_sub(wall).max(1_000) as u64);
            (now.saturating_add(lapse), refusal)
        } else {
            return Err(refusal);
        };
        let end = reordering.deadline(now, wall);
        if now >= end { return Err(expired); }
        tokio::select! {
            biased;
            result = applied.local_changed() => if result.is_err() { return Err(expired) },
            () = self.monotonic.sleep_until(wake.min(end)) => {}
        }
        if self.monotonic.now() >= end { return Err(expired); }
        Ok(())
    }

    /// Reads the pages of the closed units that `refusal`'s submission lacked, outside every turn, so that it is ordered again. Each
    /// round answers at least one unit that it still lacked, and `own` keeps the answers until it is decided. Answers the refusal that
    /// the submission ends with: `refusal` itself where no page could be read or `reordering`'s deadline passes, and another one
    /// where the units are too many for one write.
    async fn look_up(&self, reordering: &mut Reordering, own: &OwnAnswers, refusal: Anomaly) -> Result<()> {
        let end = reordering.deadline(self.monotonic.now(), self.wall.now().as_micros());
        tokio::select! {
            biased;
            () = self.monotonic.sleep_until(end) => Err(refusal),
            read = own.look_up() => match read {
                Ok(true) => Ok(()),
                Ok(false) => Err(refusal),
                Err(ending) => Err(ending.in_place_of(&refusal)),
            },
        }
    }

    pub(crate) fn new(database: WriterCore) -> Self {
        let database_id = database.database_id();
        let lineage_keys = database.options.lineage_keys.clone();
        let monotonic = database.monotonic();
        let wall = database.wall();
        let tokens = database.token_keys();
        let write_features = database.write_view().write_features();
        let record_facts = database.db_log.record_facts();
        let buffers = database.buffers();
        let exact_mirror = Arc::clone(&database.exact_mirror);
        let answer_floor = database.answer_floor.clone();
        let on_progress = Arc::clone(&database.on_progress);
        let fresh = Arc::new(std::sync::Mutex::new(database.seat_status().fresh_probe()));
        let register = Arc::new(std::sync::Mutex::new(database.seat_status().floor_register()));
        let equivocation = database.seat.equivocation.clone();
        let applied = database.watch_applied();
        let restorable_floor = database.watch_restorable_floor();
        let (input, receive) = mpsc::channel(SUBMISSION_QUEUE_CAPACITY);
        let (control, controls) = mpsc::channel(1);
        let (observations, status) = watch::channel(WriterStatus::of(&database));
        let (snapshots, snapshot) = watch::channel(None);
        let memory = Arc::clone(&database.options.memory);
        let prefetch_memory = Arc::clone(&database.write_state.prefetch_memory);
        let leave = database.write_state.leave.clone();
        let observations = Observations {
            status: observations, fresh: Arc::clone(&fresh), register: Arc::clone(&register), snapshot: snapshots,
        };
        observations.publish(&database);
        let writer = Writer {
            database,
            status: observations,
            input: receive,
            controls,
        };
        let task = WriterActor::spawn(database_id, writer);
        Self {
            input,
            control,
            leave,
            _task: task,
            prepare_slots: Arc::new(tokio::sync::Semaphore::new(PREPARE_WIDTH)),
            database_id,
            lineage_keys,
            monotonic,
            wall,
            tokens,
            answer_holds: Default::default(),
            answer_floor,
            write_features,
            record_facts,
            buffers,
            exact_mirror,
            on_progress,
            fresh,
            register,
            equivocation,
            status,
            snapshot,
            memory,
            prefetch_memory,
            applied,
            restorable_floor,
            ended: Default::default(),
            router_progress: Default::default(),
        }
    }

    /// Installs the read side that issued this database's answer handles, once per attachment.
    pub fn bind_answer_holds(&self, holds: Arc<dyn rtdb_tx::transact::AnswerHolds>) {
        let _ = self.answer_holds.set(holds);
    }

    pub async fn transact(&self, request: GuardedWrite) -> Result<Receipt> {
        let claims = self.verify_claims(&request, None).await;
        self.order(request, claims, Origin::Local).await
    }

    pub async fn transact_admitted(
        &self, request: GuardedWrite, visibility: DecisionScope, namespace: Option<[u8; 32]>,
    ) -> Result<Receipt> {
        let claims = self.verify_claims(&request, None).await;
        self.order(request, claims, |reply| Origin::Admitted { visibility, namespace, reply }).await
    }

    pub async fn transact_at_epoch(&self, request: GuardedWrite, epoch: u64, expiry: Timestamp) -> Result<Receipt> {
        let claims = self.verify_claims(&request, None).await;
        self.order(request, claims, |reply| Origin::Serving { epoch, expiry, reply }).await
    }

    pub async fn transact_scoped(
        &self,
        request: GuardedWrite,
        labels: ScopeGrant,
        receipt_namespace: [u8; 32],
        visibility: DecisionScope,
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
    async fn verify_claims(&self, request: &GuardedWrite, labels: Option<&ScopeGrant>) -> VerifiedClaims {
        if request.claims().next().is_none() {
            return VerifiedClaims::default();
        }
        Box::pin(verify_claims_in(Uuid::from_bytes(self.database_id), self.tokens.as_ref(), request.claims(), labels)).await
    }

    /// Queues `request` in arrival order behind every write before it.
    /// The caller prepares batchable writes at the last published prefix before joining the queue.
    async fn order<T>(
        &self, request: GuardedWrite, claims: VerifiedClaims, origin: impl FnOnce(Reply<T>) -> Origin,
    ) -> Result<T> {
        if let Some((_, submit)) = request.adapter_submit() {
            maintenance_authority::require_public_submit(submit).map_err(uncompared)?;
        }
        let started = self.monotonic.now();
        let slot = self.input.reserve().await.map_err(|_| self.unsent(asked::Asked::Write))?;
        let preparing = self.monotonic.now();
        let (reply, result) = oneshot::channel();
        let mut work = Box::new(Work {
            request, claims, origin: origin(reply), prefetched: None, timing: None, force_stamped: false, preparation: Preparation::Initial,
        });
        if work.batchable() {
            work = Box::pin(self.prepare_work(work)).await.map_err(uncompared)?;
        }
        let offered = self.monotonic.now();
        work.timing = submission_time::WriteTime::offered(offered);
        // `Writer::run` can drop `input` while `prepare_work` awaits. Sending through a reserved
        // `tokio::sync::mpsc::Permit` onto a closed channel parks `work` (and its `oneshot::Sender`)
        // inside the channel buffer until the last `Sender` (this `WriterHandle`) is dropped,
        // self-deadlocking `result.await`.
        if self.input.is_closed() {
            return Err(self.unsent(asked::Asked::Write));
        }
        send_boxed_work(slot, work);
        // Ownership crossed the FIFO. Losing the sender can race publication; racing against
        // `self.input.closed()` also breaks a concurrent close right before `send_boxed_work`.
        let reply = tokio::select! {
            biased;
            res = result => res.map_err(|_| lost(asked::Loss::Unanswered(asked::Asked::Write)))?,
            () = self.input.closed() => return Err(lost(asked::Loss::Unanswered(asked::Asked::Write))),
        };
        tracing::debug!(target: "rtdb::writer::commit",
            admission_to_reply_us = self.monotonic.now().saturating_duration_since(started).as_micros() as u64,
            prefetch_us = offered.saturating_duration_since(preparing).as_micros() as u64,
            channel_us = preparing.saturating_duration_since(started).as_micros() as u64,
            offer_to_reply_us = self.monotonic.now().saturating_duration_since(offered).as_micros() as u64);
        self.refused_with_reason(reply)
    }

    /// The answer to a write. A writer that cannot recover or free its log says so, once an operator was told
    /// ([`recovery::told_why`]).
    pub(super) fn refused_with_reason<T>(&self, answer: Result<T>) -> Result<T> {
        answer.map_err(|refused| {
            let (stopped, stuck) = { let status = self.status.borrow(); (status.recovery_refused(), status.space_refused()) };
            recovery::told_why(refused, stopped, stuck)
        })
    }

    /// Admit the published generation before selecting its rows or opening floor and family storage.
    pub async fn speculative_head(&self, epoch: Option<u64>, pool: Option<&str>) -> Result<(HeadState, SpeculativeGeneration, u64)> {
        let snapshot = self.snapshot.borrow().clone().filter(|snapshot| snapshot.decision.is_live()).ok_or_else(not_seat)?;
        let checked = self.check_snapshot_scope(&snapshot, epoch, pool).await?;
        let decision = &checked.decision;
        Ok((decision.head().clone(), decision.mark.generation, decision.mark.position))
    }

    /// Locates the ordered submit port even while there is no speculative head.
    /// Only the writer's ordered decision admits fresh work under this epoch.
    pub fn bind_submit_writer(&self) -> Result<rtdb_typed_model::submit::AdapterWriter> {
        if self.actor_gone() { return Err(self.unsent(asked::Asked::Step)); }
        let epoch = self.status.borrow().seated_epoch.ok_or_else(no_writer)?;
        Ok(rtdb_typed_model::submit::AdapterWriter { db_log: LogId::of(DatabaseId(self.database_id)), epoch })
    }

    /// Reads the live floor and committed family masks on the caller's task, even with appends in flight.
    pub async fn speculative_read_admission(
        &self, generation: SpeculativeGeneration, epoch: Option<u64>, pool: Option<&str>,
    ) -> Result<(u64, Arc<rtdb_fold_core::erasure::LineageErasures>, rtdb_domain::region_answer::RegionServed)> {
        let snapshot = self.live_snapshot(generation)?;
        let floor = super::flush::history_floor_in_force(&snapshot.seat.log).await?;
        let descent = snapshot.decision.head().meta.descent();
        let chain = rtdb_maintenance::jobs::lineage_chain(
            snapshot.domain_objects.as_ref(), Uuid::from_bytes(self.database_id), descent,
        );
        let masks = snapshot.erasures.refresh(chain, rtdb_erase_ledger::erase_ledger::AncestorMarks::Fresh).await?;
        let snapshot = self.live_snapshot(generation)?;
        self.check_snapshot_scope(&snapshot, epoch, pool).await?;
        let region = self.require_region()?;
        Ok((floor, masks, region))
    }

    fn live_snapshot(&self, generation: SpeculativeGeneration) -> Result<Arc<PublishedSnapshot>> {
        self.snapshot.borrow().clone().filter(|snapshot| {
            snapshot.decision.mark.generation == generation && snapshot.decision.is_live()
        }).ok_or_else(not_seat)
    }

    async fn check_snapshot_scope(&self, snapshot: &PublishedSnapshot, epoch: Option<u64>, pool: Option<&str>) -> Result<Arc<PublishedSnapshot>> {
        let seat = &snapshot.seat;
        if !scope_step::pool_allowed(pool.map(|name| name == seat.log.db.pool.name.as_str())) {
            return Err(Anomaly::from_code(crate::errors::WORKLOAD_GRANT, "The workload grant names a different writer pool"));
        }
        let (current, owns_head) = seat.head_epoch().await.map_err(rtdb_log::log_error)?;
        if !scope_step::seat_live(owns_head.then(|| seat.stand().fence_seen())) { return Err(not_seat()); }
        // A restriction can republish the grant while the remote head read is pending.
        // An ordinary append in the same generation need not invalidate the read.
        let latest = self.live_snapshot(snapshot.decision.mark.generation)?;
        latest.admission.require_scope(&seat.log.db, current, scope_step::snapshot_epoch(epoch, current))?;
        Ok(latest)
    }

    /// Every read a decision of `work` makes, fetched at the writer's last published [`DecisionSnapshot`] under a
    /// read admission. The ordered write decides at the current head even if this speculative read failed.
    async fn prepare_work(&self, mut work: Box<Work>) -> Result<Box<Work>> {
        let permit = Arc::clone(&self.prepare_slots).acquire_owned().await.map_err(|_| pipeline_closed())?;
        let Some(snapshot) = self.snapshot.borrow().clone() else { return Ok(work) };
        let wall = Arc::clone(&self.wall);
        let features = self.write_features;
        let buffers = Arc::clone(&self.buffers);
        let memory = Arc::clone(&self.prefetch_memory);
        // Keep the FIFO reservation on the submitting task. A cancelled
        // preparation cannot enqueue a write, even if its child just finished.
        logkeeper_effects::spawn_joined(self.monotonic.as_ref(), async move {
            let _permit = permit;
            match work.prepare(&snapshot.decision, Some(&snapshot.seat), wall.as_ref(), features, &buffers, &memory).await {
                Ok(reads) => work.prefetched = Some(reads),
                Err(error) => tracing::debug!(code = %error.code.name, "Preparation failed; refresh at the ordered predecessor"),
            }
            work
        }).await.ok_or_else(pipeline_closed)
    }

    /// Admits a linearizable read under the seal and answers the log position it is confirmed at.
    ///
    /// A serving writer holding its head lease confirms the read between commit groups at its applied head with no
    /// Logkeeper round (`SeatLifecycle::confirm_leased`). Otherwise, or once the lease lapses before the actor reaches
    /// the read, its fresh round is shared with every concurrent read and runs outside the submission queue; the cut it
    /// returns is then confirmed between commit groups, and the read returns only once the database covers every commit
    /// (`SeatLifecycle::confirm_cut`), at the cut the round answered at ([`rtdb_log::FreshCut::position`]).
    pub async fn confirm_read(&self) -> Result<Lsn> {
        if let Some(position) = self.leased(ports::LeasedRead::Confirm).await? { return Ok(position) }
        let cut = self.fresh_cut().await?;
        self.request(|reply| Submission::Control(Box::new(ports::WriterControl::ConfirmRead { cut, reply }))).await
    }

    /// Certifies the exact cut of the writer's applied head under its head lease, or else of the shared fresh round,
    /// under the current writer.
    pub async fn certify_read_index(&self, scope: Option<rtdb_typed_engine::read::ReadIndexScope>) -> Result<super::ReadIndex> {
        let leased_scope = scope.as_ref().map(|scope| rtdb_typed_engine::read::ReadIndexScope { epoch: scope.epoch, pool: scope.pool.clone() });
        let leased = self.leased(|reply| ports::LeasedRead::CertifyReadIndex { scope: leased_scope, reply }).await?;
        if let Some(index) = leased { return Ok(index) }
        let cut = self.fresh_cut().await?;
        self.request(|reply| Submission::Control(Box::new(ports::WriterControl::CertifyReadIndex { cut, scope, reply }))).await
    }

    /// Whether the serving writer's last published seat holds its clock-bounded head lease now. The actor checks the
    /// lease again as it reaches a leased read; this check only spares a lapsed lease the actor hop.
    fn holds_head_lease(&self) -> bool {
        self.snapshot.borrow().as_ref().is_some_and(|snapshot| snapshot.seat.has_head_lease())
    }

    /// Confirms `read` under the head lease, or answers `None` when the lease does not hold and the caller takes a fresh
    /// round instead.
    async fn leased<T>(&self, read: impl FnOnce(Reply<Option<T>>) -> ports::LeasedRead) -> Result<Option<T>> {
        if !self.holds_head_lease() { return Ok(None) }
        let answer = self.request(|reply| Submission::Control(Box::new(ports::WriterControl::Leased(read(reply))))).await?;
        tracing::debug!(target: "rtdb::writer::commit", lease_reads = u64::from(answer.is_some()),
            lapsed_lease_reads = u64::from(answer.is_none()));
        Ok(answer)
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
        let (head, mark) = match self.leased(ports::LeasedRead::PlannedHead).await? {
            Some(leased) => leased,
            None => self.fresh_planned_head().await?,
        };
        Ok((head, self.planned(mark)))
    }

    /// The head confirmed by a fresh round: the published committed prefix when it covers the round's cut, otherwise
    /// the actor's applied head once it confirms that cut between commit groups.
    async fn fresh_planned_head(&self) -> Result<(HeadState, rtdb_fold_core::erasure::LedgerMark)> {
        let started = self.monotonic.now();
        let cut = self.fresh_cut().await?;
        let confirmed = self.monotonic.now();
        let observed = self.confirmed_prefix(cut).await?;
        let direct = observed.is_some();
        let (head, mark) = match observed {
            Some(pair) => pair,
            None => self.request(|reply| Submission::Control(Box::new(ports::WriterControl::PlannedHead { cut, reply }))).await?,
        };
        tracing::debug!(target: "rtdb::writer::commit", direct,
            fresh_cut_us = confirmed.saturating_duration_since(started).as_micros() as u64,
            head_barrier_us = self.monotonic.now().saturating_duration_since(confirmed).as_micros() as u64);
        Ok((head, mark))
    }

    /// Settles and withdraws the writer between append groups; the caller then ends the writer epoch.
    pub async fn shutdown(&self) -> Result<()> {
        self.control(|reply| Control::Shutdown(self.leave.ask(), reply)).await
    }

    /// [`Self::shutdown`], then drops the database this handle writes: its live rows, the head it published and the
    /// mirror of that head leave memory whoever still holds the handle. A writer that lost its seat applies no later
    /// erase, so it keeps no rows either. A read that already captured a head keeps that head until the read ends
    /// (`rtdb_query::HeldJudgement`). Every later request answers that no writer is here.
    pub async fn end(&self) -> Result<()> {
        self.ended.store(true, std::sync::atomic::Ordering::Release);
        self.control(|reply| Control::End(self.leave.ask(), reply)).await
    }

    /// The refusal of a request the actor never received.
    fn unsent(&self, asked: asked::Asked) -> Anomaly {
        lost(asked::Loss::Unsent { ended: self.ended.load(std::sync::atomic::Ordering::Acquire), asked })
    }

    pub async fn fence_for_move(&self, basis: super::MoveBasis) -> Result<super::FencedForMove> {
        self.control(|reply| Control::FenceForMove(self.leave.ask(), basis, reply)).await
    }

    pub async fn drain_fence_lineage(&self, namespace: rtdb_typed_model::fence::FenceNamespace, rebuild: Uuid) -> Result<Lsn> {
        self.control(|reply| Control::DrainFenceLineage { namespace, rebuild, reply }).await
    }

    /// Captures the applied fence fold and its physical log frontier for declared-loss recovery.
    pub async fn applied_fence_floors(&self) -> Result<(Lsn, rtdb_typed_model::fence::FenceRegister)> {
        self.capture_answer_custody(|core| {
            let state = core.require_prefix()?;
            Ok((state.head, state.transactions.head().meta.fence_floors().clone()))
        }).await
    }

    pub async fn resume_fence_lineage(&self, namespace: rtdb_typed_model::fence::FenceNamespace, rebuild: Uuid) -> Result<()> {
        self.request(|reply| Submission::ResumeFenceLineage { namespace, rebuild, reply }).await
    }

    async fn control<T>(&self, control: impl FnOnce(Reply<T>) -> Control) -> Result<T> {
        let (reply, result) = oneshot::channel();
        self.control.send(asked::handed(reply, control)).await.map_err(|_| self.unsent(asked::Asked::Step))?;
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

    /// Ends the actor by a panic in its own turn, and waits until it is gone.
    #[cfg(any(test, feature = "test-support"))]
    #[allow(clippy::panic, reason = "The panic is what the test asks for.")]
    pub async fn end_by_panic(&self) {
        let _ = self.input.send(Submission::Inspect(Box::new(|_| panic!("a test ends this writer")))).await;
        let mut status = self.status.clone();
        while status.changed().await.is_ok() {}
    }

    /// Pause dispatch before the next FIFO drain. The callers still enter through
    /// order, and only the ordinary burst rules decide what shares a seal.
    #[cfg(feature = "test-support")]
    pub async fn simulated_pair(&self) -> Result<oneshot::Receiver<PairArrival>> {
        self.request(Submission::AwaitPair).await
    }

    /// Prepares fixture writes before placing them together in the actor's FIFO.
    #[cfg(test)]
    pub(super) async fn enqueue_ready_writes(&self, writes: impl IntoIterator<Item = (GuardedWrite, Origin)>) {
        let mut ready = Vec::new();
        for (request, origin) in writes {
            let claims = self.verify_claims(&request, None).await;
            let mut work = Work { request, claims, origin, prefetched: None, timing: None, force_stamped: false, preparation: Preparation::Initial };
            assert!(work.batchable());
            work = *self.prepare_work(Box::new(work)).await.unwrap();
            assert!(work.prefetched.is_some());
            work.timing = Some(submission_time::WriteTime::Queued(self.monotonic.now()));
            ready.push(work);
        }
        for work in ready {
            assert!(self.input.try_send(Submission::Write(work)).is_ok(), "the fixture writes fit in the actor's queue");
        }
    }
    async fn request<T>(&self, submission: impl FnOnce(Reply<T>) -> Submission) -> Result<T> {
        let (reply, result) = oneshot::channel();
        self.answered(asked::step(reply, submission), result).await
    }

    /// Queues a submission and waits for its answer. The submission says what a lost answer leaves unknown.
    async fn answered<T>(&self, queued: asked::Queued<Submission>, result: oneshot::Receiver<Result<T>>) -> Result<T> {
        let (submission, asked) = queued.split();
        self.input.send(submission).await.map_err(|_| self.unsent(asked))?;
        result.await.map_err(|_| lost(asked::Loss::Unanswered(asked)))?
    }
}

impl WriterHandle {
    /// Conservative X-7 keeper clock uncertainty bounds (`policy_floor ∪ observed_clock_bounds`)
    /// governing this database's active log handle, if a seated or fresh-probed log is attached.
    pub fn fleet_clock_bounds(&self) -> Option<rtdb_domain::lapse::ClockBounds> {
        if let Some(seat) = self.status.borrow().seat.as_ref() {
            return Some(seat.log.fleet_clock_bounds());
        }
        self.fresh
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .as_ref()
            .map(|probe| probe.log().fleet_clock_bounds())
    }

    /// Commits a router change on an unsharded seat under the writer and erase-ledger fences of its plan.
    pub async fn commit_router(
        &self, writer_epoch: u64, planned: rtdb_fold_core::erasure::LedgerMark, request: RouterCommit,
    ) -> Result<Receipt> {
        self.order_router(writer_epoch, planned, || Request::Router(request.clone())).await
    }

    /// Orders a router change, and orders it again once it looked up the closed units that it lacked.
    async fn order_router(
        &self, writer_epoch: u64, planned: rtdb_fold_core::erasure::LedgerMark, request: impl Fn() -> Request,
    ) -> Result<Receipt> {
        let looked_up = Arc::new(OwnAnswers::new(&self.memory));
        let mut reordering = Reordering::new(None);
        loop {
            let ordered = self.request(|reply| Submission::Router {
                writer_epoch, planned: planned.clone(), request: Box::new(request()), looked_up: Arc::clone(&looked_up), reply,
            }).await;
            match ordered {
                Err(refusal) if Reordering::looks_up(&refusal) => self.look_up(&mut reordering, &looked_up, refusal).await?,
                ordered => return ordered,
            }
        }
    }

    pub(super) async fn commit_router_calibration(
        &self, writer_epoch: u64, planned: rtdb_fold_core::erasure::LedgerMark, request: RouterCalibrationCommit,
    ) -> Result<Receipt> {
        self.order_router(writer_epoch, planned, || Request::RouterCalibration(request.clone())).await
    }

    /// Commits and witnesses retirement for the erased models in this database.
    pub async fn retire_erased_routers(
        &self, erased_at: Version, models: BTreeSet<rtdb_value::id::Iid>,
    ) -> Result<BTreeSet<RouterRetirement>> {
        self.request(|reply| Submission::RetireRouters { erased_at, models, reply }).await
    }

    /// Publishes a job's output, planned against the chain's ledgers as `planned` records them, ordered between writes
    /// like a flush cut. Every derived publication of a Multi writer comes this way.
    pub async fn publish_job(&self, record: PublishRecord, planned: rtdb_fold_core::erasure::LedgerMark) -> Result<CatalogDecision> {
        self.offer_publication(PublicationRequest::prepare(record, planned)?, None).await
    }

    /// Keep the original, unwitnessed request across retries. A cut may change the
    /// catalog while this caller is preparing an entry or while it is queued.
    /// No caller bounds the wait, so [`prepare_again`] does.
    async fn offer_publication(
        &self, request: PublicationRequest, job: Option<(&rtdb_maintenance::jobs::JobRoot, CheckpointOwner)>,
    ) -> Result<CatalogDecision> {
        let offered = self.monotonic.now();
        loop {
            let mut prepared = self.prefetch_publication(request.clone()).await?;
            if let Some((root, owner)) = job { prepared.bind_job(root, owner, self.buffers.object_store(), Uuid::from_bytes(self.database_id)).await?; }
            match self.request(|reply| Submission::Publication(Box::new(prepared), reply)).await {
                Err(error) => prepare_again(error, self.monotonic.now().saturating_duration_since(offered))?,
                decided => return decided,
            }
        }
    }

    async fn prefetch_publication(
        &self, request: PublicationRequest,
    ) -> Result<PreparedPublication> {
        let basis = self.request(|reply| Submission::Control(Box::new(ports::WriterControl::PublicationBasis(reply)))).await?;
        let started = self.monotonic.now();
        let prepared = basis.prepare(request, &self.buffers).await;
        tracing::debug!(target: "rtdb::writer::commit", prefetch_ok = prepared.is_ok(),
            publication_prefetch_us = self.monotonic.now().saturating_duration_since(started).as_micros() as u64);
        prepared
    }

    /// Publishes an owned root and serves a plan of inherited-file rewrites against it.
    pub async fn rewrite_inherited_files(&self, jobs: &rtdb_maintenance::jobs::DomainJobs) -> Result<()> {
        self.retained_root(None).await?;
        let Some(root) = self.job_root().await? else { return Err(no_writer()); };
        let database = Uuid::from_bytes(self.database_id);
        let cancellation = CancellationToken::new();
        let plan = jobs.compaction_plan(database, root).await?;
        // The rewrites of the other tables run all the same.
        let mut failure = plan.unreadable.into_iter().next().map(|(_, error)| error);
        for request in plan.requests {
            // The other files are rewritten all the same. The one an erase waits for can be among them.
            if let Err(error) = self.rewrite_inherited_file(jobs, &request, &cancellation).await {
                jobs.note_refusal(&request, &error);
                failure.get_or_insert(error);
            }
        }
        self.retained_root(None).await?;
        failure.map_or(Ok(()), Err)
    }

    async fn rewrite_inherited_file(
        &self, jobs: &rtdb_maintenance::jobs::DomainJobs, request: &rtdb_maintenance::jobs::JobRequest, cancellation: &CancellationToken,
    ) -> Result<()> {
        use rtdb_maintenance::jobs::JobReply;

        let (request, reply) = jobs.build_for(self, request, cancellation).await;
        let reply = match reply {
            Err(error) if error.is(&Kind::Conflict(ConflictKind::LedgerOvertaken)) => return Ok(()),
            reply => reply?,
        };
        if !matches!(reply, JobReply::Built(_)) { return Ok(()); }
        self.accept_job(request, reply).await.map(drop)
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
    async fn job_root(&self) -> Result<Option<rtdb_maintenance::jobs::JobRoot>> {
        WriterHandle::job_root(self).await
    }

    async fn upload_deadline(&self) -> Result<u64> {
        self.request(|reply| Submission::Control(Box::new(ports::WriterControl::UploadDeadline(reply)))).await
    }

    async fn renew_uploads(&self, root: &rtdb_maintenance::jobs::JobRoot, planned: &rtdb_fold_core::erasure::LedgerMark) -> Result<u64> {
        let (root, planned) = (*root, planned.clone());
        self.request(|reply| Submission::Control(Box::new(ports::WriterControl::RenewUploads { root, planned, reply }))).await
    }

    async fn uploads_held(&self, expires: u64) -> Result<bool> {
        self.request(|reply| Submission::Control(Box::new(ports::WriterControl::UploadsHeld { expires, reply }))).await
    }

    async fn retirement_owners(&self) -> Result<Vec<rtdb_maintenance::jobs::RetirementOwner>> {
        self.request(|reply| Submission::Control(Box::new(ports::WriterControl::RetirementOwners(reply)))).await
    }

    /// Home's root's jobs through the pipeline; a shard's into its own catalog, by its writer (SHARD-v2 §2, §5.1 K11).
    async fn publish_job(
        &self, root: &rtdb_maintenance::jobs::JobRoot, record: PublishRecord, planned: rtdb_fold_core::erasure::LedgerMark,
    ) -> Result<CatalogDecision> {
        self.offer_publication(PublicationRequest::prepare(record, planned)?, Some((root, CheckpointOwner::Writer))).await
    }

    async fn publish_cold_offload(
        &self,
        root: &rtdb_maintenance::jobs::JobRoot,
        offload: rtdb_maintenance::jobs::ColdOffloadRecord,
        planned: rtdb_fold_core::erasure::LedgerMark,
    ) -> Result<CatalogDecision> {
        offload.check_root(root)?;
        self.offer_publication(PublicationRequest::prepare(offload.publication, planned)?, Some((root, CheckpointOwner::Writer))).await
    }

    async fn maintain_routers(&self, cancellation: &CancellationToken) -> Result<bool> { self.router_pass(cancellation).await }
}

/// Whether a publication first offered `waited` ago is prepared again after `error`, or what its caller reads.
/// A job's upload lease begins before its first offer, so after one lease the writer could not publish its objects.
fn prepare_again(error: Anomaly, waited: std::time::Duration) -> Result<()> {
    let moved = Kind::Conflict(ConflictKind::PublicationMoved { cause: rtdb_value::error::PublicationMoveCause::Root });
    if !error.is(&moved) { return Err(error); }
    if duty_step::offers_again(waited.as_nanos(), WRITER_UPLOAD_LEASE.as_nanos()) { return Ok(()); }
    Err(Anomaly::from_code(crate::errors::ROOT_OVERTAKEN,
        "The ordered prefix moved under the publication for a whole upload lease. Replan at a fresh root"))
}

/// Passive: a builder's derived publications through a writer's pipeline, each planned against the erase ledgers as
/// `planned` records them, so the writer refuses one an erase overtook while it was built.
pub struct PlannedPublisher<'a> {
    pipeline: &'a WriterHandle,
    planned: rtdb_fold_core::erasure::LedgerMark,
}

#[async_trait::async_trait]
impl rtdb_catalog::derived::DerivedPublisher for PlannedPublisher<'_> {
    async fn publish_derived(&self, record: PublishRecord) -> Result<CatalogDecision> {
        self.pipeline.publish_job(record, self.planned.clone()).await
    }
}

#[inline(never)]
fn send_boxed_work(slot: mpsc::Permit<'_, Submission>, work: Box<Work>) {
    slot.send(Submission::Write(*work));
}

mod append;
mod router_pass;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod submitted;
#[cfg(test)]
mod future_size_tests;
pub(super) use recovery::space::SpaceWatch;
use recovery::space::{SpaceAct, act_of};
pub(super) use recovery::{RecoveryWatch, Serving, claim_head, opened_from};
pub(super) use append::{AppendFailed, Appended, Authority, Prepared, Sending, Sent};
pub(crate) use submitted::Append;

/// The append attempt failure that the deadline port shares with its caller.
pub type AttemptError = attempt_error::AttemptError<Anomaly, SegmentLogError>;

impl AttemptError {
    /// What stopped the attempt. It does not say whether the log holds the batch.
    fn into_anomaly(self) -> Anomaly {
        match self {
            Self::SegmentLog(error) | Self::MayHold(error) => super::segment_log_error(error),
            Self::BeforeAppend(error) | Self::Local(error) | Self::Unresolved(error) | Self::Reserving(error) => error,
        }
    }
}

struct Writer {
    database: WriterCore,
    status: Observations,
    input: mpsc::Receiver<Submission>,
    controls: mpsc::Receiver<Control>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RecoveryShipment {
    Settled,
    Failed { due: Tick, pause: std::time::Duration },
}

/// A sealed segment that recovery history does not hold yet, and when to send it.
struct OwedShipment {
    due: Tick,
    shipper: rtdb_log::recovery_history::SegmentShipper,
    segment: logkeeper_contract::SegmentRef,
    successor: logkeeper_contract::SegmentRef,
    end: Lsn,
    verifier: Arc<dyn logkeeper_contract::EvidenceVerifier>,
}

/// Pure sans-IO schedule tracking predecessor segments owed to recovery history and their retry deadlines.
#[derive(Default)]
struct RecoveryShipSchedule {
    stand: Option<Arc<rtdb_log::seat::Stand>>,
    shipments: BTreeMap<SegmentId, RecoveryShipment>,
}

impl RecoveryShipSchedule {
    const FIRST_PAUSE: std::time::Duration = std::time::Duration::from_secs(2);
    const LONGEST_PAUSE: std::time::Duration = std::time::Duration::from_secs(300);

    fn sync_tail(&mut self, retained: &BTreeSet<SegmentId>) {
        self.shipments.retain(|id, _| retained.contains(id));
    }

    fn sync_stand(&mut self, stand: &Arc<rtdb_log::seat::Stand>) {
        if self.stand.as_ref().is_none_or(|previous| !Arc::ptr_eq(previous, stand)) {
            let retained: BTreeSet<_> = stand.tail.iter().map(|segment| segment.id).collect();
            self.sync_tail(&retained);
            self.stand = Some(Arc::clone(stand));
        }
    }

    /// Selects the earliest non-settled candidate index and its wake tick; unattempted segments are due at `now`.
    fn next_due_index(&self, candidates: &[SegmentId], now: Tick) -> Option<(usize, Tick)> {
        let mut chosen: Option<(usize, Shipped, Tick)> = None;
        for (index, id) in candidates.iter().enumerate() {
            let (shipped, due) = match self.shipments.get(id) {
                None => (Shipped::Never, now),
                Some(RecoveryShipment::Settled) => (Shipped::Settled, now),
                Some(RecoveryShipment::Failed { due, .. }) => (Shipped::Failed, *due),
            };
            let earlier = chosen.is_some_and(|(_, _, first)| due < first);
            if ships_before(chosen.map(|(_, before, _)| before), shipped, earlier) { chosen = Some((index, shipped, due)); }
        }
        chosen.map(|(index, _, due)| (index, due))
    }

    fn plan_next(
        &mut self,
        seat: &rtdb_log::segment_log::SeatedLog,
        now: Tick,
    ) -> Option<OwedShipment> {
        let shipper = seat.log.recovery_shipper()?;
        let stand = seat.stand();
        self.sync_stand(&stand);
        let successors = stand.tail.iter().skip(1).chain(std::iter::once(&stand.segment));
        let pairs: Vec<_> = stand
            .tail
            .iter()
            .zip(successors)
            .filter_map(|(segment, successor)| {
                let Predecessor::Segment { id, end, .. } = &successor.genesis.predecessor else {
                    return None;
                };
                writer_w32_step::is_successor(id.0, segment.id.0).then_some((segment, successor, *end))
            })
            .collect();
        let candidate_ids: Vec<SegmentId> = pairs.iter().map(|(segment, ..)| segment.id).collect();
        let (index, due) = self.next_due_index(&candidate_ids, now)?;
        let &(segment, successor, end) = pairs.get(index)?;
        Some(OwedShipment {
            due,
            shipper: shipper.clone(),
            segment: segment.clone(),
            successor: successor.clone(),
            end,
            verifier: Arc::clone(&seat.log.verifier),
        })
    }

    fn record_outcome_if_retained(&mut self, id: SegmentId, retained: bool, ok: bool, now: Tick) {
        let shipment = match writer_w32_step::shipment_end(retained, ok) {
            writer_w32_step::ShipmentEnd::Dropped => return,
            writer_w32_step::ShipmentEnd::Settled => RecoveryShipment::Settled,
            writer_w32_step::ShipmentEnd::Retried => {
                let pause = rtdb_domain::pause::next_pause(self.pause(id), Self::FIRST_PAUSE, Self::LONGEST_PAUSE);
                RecoveryShipment::Failed { due: now.saturating_add(pause), pause }
            }
        };
        self.shipments.insert(id, shipment);
    }

    /// The pause that the last failure of this segment set, if its last shipment failed.
    fn pause(&self, id: SegmentId) -> Option<std::time::Duration> {
        match self.shipments.get(&id)? {
            RecoveryShipment::Settled => None,
            RecoveryShipment::Failed { pause, .. } => Some(*pause),
        }
    }

    /// Whether the segment failed so often that its pause no longer grows.
    fn stalled(&self, id: SegmentId) -> bool { self.pause(id) == Some(Self::LONGEST_PAUSE) }

    fn record_outcome(&mut self, id: SegmentId, result: &Result<()>, now: Tick) {
        let retained = self
            .stand
            .as_ref()
            .is_some_and(|stand| stand.tail.iter().any(|segment| segment.id == id));
        self.record_outcome_if_retained(id, retained, result.is_ok(), now);
        if let Err(error) = result {
            tracing::warn!(segment = ?id, code = %error.code, retry_after = ?self.pause(id),
                "The sealed log segment could not ship to recovery history");
        }
    }
}

/// Pure sans-IO backoff schedule for retrying unfinished writer recovery while the writer holds its seat.
#[derive(Default)]
struct WriterRecoverySchedule(Option<RecoveryWait>);

struct RecoveryWait {
    due: Tick,
    pause: std::time::Duration,
}

impl WriterRecoverySchedule {
    const INITIAL_DELAY: std::time::Duration = std::time::Duration::from_millis(200);
    const MAX_DELAY: std::time::Duration = std::time::Duration::from_secs(2);

    fn wait(previous: Option<&RecoveryWait>, now: Tick) -> RecoveryWait {
        let pause = rtdb_domain::pause::next_pause(previous.map(|wait| wait.pause), Self::INITIAL_DELAY, Self::MAX_DELAY);
        RecoveryWait { due: now.saturating_add(pause), pause }
    }

    fn sync(&mut self, recovering: bool, now: Tick) -> Option<Tick> {
        if !recovering {
            self.0 = None;
            return None;
        }
        Some(self.0.get_or_insert_with(|| Self::wait(None, now)).due)
    }

    fn record_attempt(&mut self, still_recovering: bool, now: Tick) {
        self.0 = still_recovering.then(|| Self::wait(self.0.as_ref(), now));
    }
}

impl CutSubmissionKind {
    fn of(submission: &Submission) -> Self {
        match submission {
            Submission::Shutdown(..) | Submission::End(..) | Submission::FenceForMove(..) => Self::ShutdownOrMove,
            Submission::Flush(_)
            | Submission::Park(_)
            | Submission::AfterCut(_)
            | Submission::IdleOwnerTime { .. }
            | Submission::ReceiptWitness { .. } => Self::BarrierAfterCut,
            Submission::Write(work) if work.request.uses_erasure() => Self::ErasureWrite,
            Submission::Control(control) if edits_checkpoint(control) => Self::CheckpointSensitiveControl,
            _ => Self::Other,
        }
    }
}

/// Whether a control changes what a checkpoint in progress reads.
fn edits_checkpoint(control: &ports::WriterControl) -> bool {
    matches!(
        control,
        ports::WriterControl::RaiseFloor { .. }
            | ports::WriterControl::ReclaimKeys(_)
            | ports::WriterControl::ReplaceDamagedRoot { .. }
            | ports::WriterControl::ApplyLineageMasks(_)
            | ports::WriterControl::FinishErases(_)
            | ports::WriterControl::SettleLeftHold(_)
    )
}

/// Owns the in-flight flush cut and the derived publications waiting for it to finish.
#[derive(Default)]
struct CutLifecycle {
    upload: Option<CutTask>,
    waiting: Waiting,
}

/// A writer run's cut slot that holds no cut. Only [`IdleSlot::of`] makes one, through the verified phase machine
/// ([`CutPhase::next`] at [`CutEvent::Begin`]), and only [`IdleSlot::begin`] fills it, with a cut's files: a cut begins
/// only where none is in flight, so no cut in flight is ever replaced (and so aborted) by a new one.
struct IdleSlot<'a>(&'a mut Option<CutTask>);

impl<'a> IdleSlot<'a> {
    fn of(upload: &'a mut Option<CutTask>) -> Option<Self> {
        cut_phase(upload.as_ref()).next(CutEvent::Begin).map(|_| Self(upload))
    }

    fn begin(self, epoch: AppendAuthority, task: AbortOnDropHandle<Result<UploadedCut>>) {
        *self.0 = Some(CutTask::Files { epoch, task });
    }
}

impl CutLifecycle {
    fn phase(&self) -> CutPhase {
        cut_phase(self.upload.as_ref())
    }

    fn is_active(&self) -> bool {
        self.upload.is_some()
    }

    fn bar(&self) -> CutBar {
        CutBar::of(self.upload.as_ref().map(|cut| cut.blocks_intake(cut.is_finished())))
    }

    fn task(&self) -> Option<&CutTask> {
        self.upload.as_ref()
    }

    fn idle(&mut self) -> Option<IdleSlot<'_>> {
        IdleSlot::of(&mut self.upload)
    }

    fn offer_waiting(
        &mut self,
        class: DerivedClass,
        record: Box<PreparedPublication>,
        reply: Reply<CatalogDecision>,
    ) -> std::result::Result<(), (Box<PreparedPublication>, Reply<CatalogDecision>)> {
        self.waiting.offer(class, record, reply)
    }

    /// Evaluates how `submission` interacts with the current cut, aborting and withdrawing waiters on shutdown/move.
    /// Whether a mask record may be appended now, as [`ports::WriterControl::ApplyLineageMasks`] may.
    fn admits_masks(&self) -> bool {
        CutAction::classify(CutSubmissionKind::CheckpointSensitiveControl, self.phase()) == CutAction::ProceedConcurrently
    }

    fn prepare_for(&mut self, submission: &Submission) -> CutAction {
        let action = CutAction::classify(CutSubmissionKind::of(submission), self.phase());
        if action == CutAction::AbortAndWithdrawWaiting {
            // The FlushCut stays in the log for the next writer.
            drop(self.upload.take());
            for (_, _, reply) in self.waiting.drain() {
                let _ = reply.send(Err(no_writer()));
            }
        }
        action
    }

    async fn drain(&mut self, database: &mut WriterCore, status: &Observations) {
        drain_cut(database, status, &mut self.upload, &mut self.waiting).await;
    }
}

/// A policy decision borrows the applied prefix only until the next mutable writer turn.
pub(super) struct SettledPrefix<'a> {
    pub(super) authority: AppendAuthority,
    state: &'a super::Committed,
    policy: &'a super::flush::FlushCut,
}

impl SettledPrefix<'_> {
    fn bytes_due(&self) -> bool {
        plan_step::settled_bytes_due(self.state.cut.is_none(), self.policy.bytes_due(self.state.transactions.head()))
    }

    fn idle_delay(&self, now: Timestamp) -> Option<std::time::Duration> {
        self.policy.idle_delay(self.state.transactions.head(), now)
    }
}

impl WriterCore {
    fn flush_pressure(&self) -> bool {
        let budget = &self.write_state.unpublished;
        plan_step::flush_window_exhausted(self.flush_cut.flow.window(budget.limits().unpublished_bytes, budget.unpublished(), 1))
    }

    pub(super) fn settled_prefix(&self) -> Result<SettledPrefix<'_>> {
        let epoch = self.flush_read().settled_authority()?.ok_or_else(|| {
            Anomaly::from_code(crate::errors::FLUSH_UNSETTLED, "A flush cut waits for the writes in flight to settle")
        })?;
        Ok(SettledPrefix { authority: epoch, state: self.require_prefix()?, policy: &self.flush_cut })
    }

    /// Whether a burst takes a new group now ([`crate::acknowledged::takes_group`]).
    fn takes_group(&self) -> bool {
        crate::acknowledged::takes_group(
            self.erasure_reader.reading().is_none_or(|read| read.erasures().has_unresolved()), self.settled_prefix().is_ok(),
        )
    }

    fn require_settled_epoch(&self, epoch: AppendAuthority) -> Result<()> {
        if !plan_step::epoch_matches(self.settled_prefix()?.authority.epoch.0, epoch.epoch.0) { return Err(no_writer()); }
        Ok(())
    }

    fn settled_flush(&mut self, epoch: AppendAuthority) -> Result<super::flush::FlushWriter<'_>> {
        self.require_settled_epoch(epoch)?;
        Ok(self.flush_writer())
    }
}

impl Submission {
    /// What an unsettled prefix makes of the submission.
    fn maintenance_class(&self) -> plan_step::MaintenanceClass {
        use ports::{AfterCutControl as After, WriterControl as Control};
        use plan_step::MaintenanceClass;

        match self {
            Self::Flush(_) | Self::Park(_) => MaintenanceClass::SettledRequired,
            Self::Control(control) => match control.as_ref() {
                Control::JobRoot(_) => MaintenanceClass::JobRoot,
                Control::PublicationBasis(_) => MaintenanceClass::SettledRequired,
                _ => MaintenanceClass::Immediate,
            },
            Self::AfterCut(control) => match control.as_ref() {
                After::ParkCold { .. } | After::ForkScan(_) | After::JobCheckpoint(_)
                | After::InstallJobRoot(..) | After::MaterializeFork(..) | After::DropJobSegments(..) => MaintenanceClass::SettledRequired,
                _ => MaintenanceClass::Immediate,
            },
            _ => MaintenanceClass::Immediate,
        }
    }

    /// Draining an earlier cut can lose the prefix. Withdrawal and recovery must still run.
    fn admit_maintenance(self, database: &WriterCore) -> Option<Self> {
        use ports::WriterControl as Control;
        use plan_step::{MaintenanceClass, MaintenanceDecision};

        let class = self.maintenance_class();
        let settled = match class {
            MaintenanceClass::Immediate => Ok(()),
            _ => database.settled_prefix().map(|_| ()),
        };
        match plan_step::admit_maintenance_step(class, settled.is_ok()) {
            MaintenanceDecision::Dispatch => Some(self),
            MaintenanceDecision::ReplyNone => {
                if let Self::Control(control) = self && let Control::JobRoot(reply) = *control {
                    drop(reply.send(Ok(None)));
                }
                None
            }
            MaintenanceDecision::RefuseUnsettled => {
                if let Err(error) = settled { self.refuse_unsettled(error); }
                None
            }
        }
    }

    fn refuse_unsettled(self, error: Anomaly) {
        use ports::WriterControl as Control;
        match self {
            Self::Flush(reply) => drop(reply.send(Err(error))),
            Self::Park(reply) => drop(reply.send(Err(error))),
            Self::Control(control) => if let Control::PublicationBasis(reply) = *control { drop(reply.send(Err(error))); },
            Self::AfterCut(control) => refuse_unsettled_after_cut(*control, error),
            _ => {}
        }
    }
}

fn refuse_unsettled_after_cut(control: ports::AfterCutControl, error: Anomaly) {
    use ports::AfterCutControl as After;
    match control {
        After::ParkCold { reply, .. } => drop(reply.send(Err(error))),
        After::ForkScan(reply) => drop(reply.send(Err(error))),
        After::JobCheckpoint(reply) => drop(reply.send(Err(error))),
        After::InstallJobRoot(_, reply) => drop(reply.send(Err(error))),
        After::MaterializeFork(_, reply) | After::DropJobSegments(_, _, reply) => drop(reply.send(Err(error))),
        _ => {}
    }
}

type RecoveryShip = BoxFuture<'static, (SegmentId, Result<()>)>;

/// When the writer's own upkeep is due, as of the plan of this turn.
#[derive(Default)]
struct Dues {
    idle_cut: Option<Tick>,
    relief: Option<(ReliefMark, Tick)>,
    ship: Option<OwedShipment>,
    recovery: Option<Tick>,
    hold: Option<(Arc<FenceGate>, Tick)>,
    expiry: Option<std::time::Duration>,
    seeding: Option<std::time::Duration>,
    reclaim: Option<std::time::Duration>,
}

/// Work that falls due in the writer itself, with what its source carried.
enum Upkeep {
    Fences(EnrollmentObservation),
    IdleCut,
    Relief(ReliefMark),
    Cut(Result<(AppendAuthority, CutReady)>),
    Shipment(Shipment),
    Recovery,
    HoldLease,
    Page(PageUpkeep),
}

/// The shipment of a segment that a recovery left behind.
enum Shipment {
    Due,
    Ended(SegmentId, Result<()>),
}

/// One page of work over stored rows. Each kind has a source of its own.
enum PageUpkeep {
    /// A seeding page that goes ahead of fresh writes.
    SeedTurn,
    Expiry,
    Seeding,
    Reclaim,
}

enum WriterNews {
    Submission(Submission),
    Control(Control),
    Upkeep(Upkeep),
    Closed,
}

/// Everything the writer holds. [`Turns`] says what it does with it next.
struct WriterDesk {
    database: WriterCore,
    status: Observations,
    input: mpsc::Receiver<Submission>,
    controls: mpsc::Receiver<Control>,
    /// What an earlier turn took from its queue and did not run.
    pending: Option<Control>,
    barrier: Option<Submission>,
    /// What the turn that was heard is about.
    submission: Option<Submission>,
    upkeep: Option<Upkeep>,
    dues: Dues,
    revocations: RevocationPoll,
    fence_enrollment: FenceEnrollmentPoll,
    /// The flush cut whose files are uploading while groups go on committing, and the derived publications it holds back.
    cuts: CutLifecycle,
    retry_cut: Option<Tick>,
    recovery_ship: Option<RecoveryShip>,
    recovery_schedule: RecoveryShipSchedule,
    writer_recovery_schedule: WriterRecoverySchedule,
    relief_schedule: ReliefSchedule,
    /// When a seeding page next goes ahead of fresh writes.
    seed_turn: Tick,
    /// An idle hold lease that failed to end is retried a lease later, while the writer goes on serving.
    hold_retry: Option<Tick>,
    /// The caller that ended the writer, and what it is told.
    ended: Option<(Reply<()>, Result<()>)>,
}

impl From<Control> for Submission {
    fn from(control: Control) -> Self {
        match control {
            Control::Shutdown(leaving, reply) => Self::Shutdown(leaving, reply),
            Control::End(leaving, reply) => Self::End(leaving, reply),
            Control::FenceForMove(leaving, basis, reply) => Self::FenceForMove(leaving, basis, reply),
            Control::DrainFenceLineage { namespace, rebuild, reply } => Self::DrainFenceLineage { namespace, rebuild, reply },
        }
    }
}

impl Writer {
    async fn run(self) {
        let mut desk = WriterDesk::of(self);
        let recovery = desk.database.recovery_watcher();
        recovery.beside(drive_exclusive(Turns::Planning, &mut desk, &mut ())).await;
        let ended = desk.ended.take();
        // Nothing of the database is left when its end is answered.
        drop(desk);
        if let Some((reply, result)) = ended { let _ = reply.send(result); }
    }
}

/// `due`, or the later time to which a failed attempt put it off.
fn not_before(due: Tick, retry: Option<Tick>) -> Tick {
    retry.map_or(due, |retry| due.max(retry))
}

/// The family hold that the writer has, and when it ends for want of use.
async fn hold_due(gate: Option<Arc<FenceGate>>, retry: Option<Tick>) -> Option<(Arc<FenceGate>, Tick)> {
    let gate = gate?;
    let idle = gate.idle_deadline().await?;
    Some((gate, not_before(idle, retry)))
}

/// When the rows in memory are old enough for a flush cut of their own.
fn idle_cut_due(database: &WriterCore, cut_active: bool, retry: Option<Tick>) -> Option<Tick> {
    let prefix = database.settled_prefix().ok();
    if !plan_step::allows_idle_cut(cut_active, database.options.flush_max_age != std::time::Duration::ZERO, prefix.is_some()) {
        return None;
    }
    let now = database.monotonic().now();
    let delay = prefix?.idle_delay(Timestamp(database.options.wall.now().as_micros()))?;
    now.checked_add(delay).map(|deadline| not_before(deadline, retry))
}

impl WriterDesk {
    fn of(writer: Writer) -> Self {
        let Writer { database, status, input, controls } = writer;
        let now = database.monotonic().now();
        let cuts = CutLifecycle::default();
        #[cfg(test)]
        let cuts = {
            let mut cuts = cuts;
            cuts.waiting.held = Arc::clone(&database.write_state.waiting_held);
            cuts
        };
        Self {
            database, status, input, controls,
            pending: None,
            barrier: None,
            submission: None,
            upkeep: None,
            dues: Dues::default(),
            revocations: RevocationPoll::new(now),
            fence_enrollment: FenceEnrollmentPoll::new(now),
            cuts,
            retry_cut: None,
            recovery_ship: None,
            recovery_schedule: RecoveryShipSchedule::default(),
            writer_recovery_schedule: WriterRecoverySchedule::default(),
            relief_schedule: ReliefSchedule::default(),
            seed_turn: now,
            hold_retry: None,
            ended: None,
        }
    }

    /// Reads what is due, unless something waits from an earlier turn.
    async fn plan(&mut self) -> WriterEvent {
        let Self {
            database, cuts, revocations, retry_cut, recovery_schedule, writer_recovery_schedule, relief_schedule, hold_retry, ..
        } = self;
        revocations.bind(database);
        let hold_gate = database.seat.phase.writer().and_then(|writer| writer.hold_gate.clone());
        let hold = hold_due(hold_gate, *hold_retry).await;
        let monotonic = database.monotonic();
        let recovery = writer_recovery_schedule.sync(database.seat.phase.recovering(), monotonic.now())
            .or_else(|| database.unfinished_erase_due(monotonic.now()));
        let ship = database.db_log.seat().and_then(|seat| recovery_schedule.plan_next(seat, monotonic.now()));
        let idle_cut = idle_cut_due(database, cuts.is_active(), *retry_cut);
        // A cut in flight is itself a step. Its end comes back here.
        let relief = if cuts.is_active() { None } else { database.next_relief(relief_schedule, monotonic.now()) };
        let seeding = database.bound_seed_delay();
        self.dues = Dues {
            idle_cut, relief, ship, recovery, hold, seeding,
            expiry: database.row_expiry_delay(),
            reclaim: database.bound_reclaim_delay(),
        };
        if let Some(queued) = self.pending.take().map(Submission::from).or_else(|| self.barrier.take()) {
            self.submission = Some(queued);
            return WriterEvent::Queued;
        }
        WriterEvent::Planned(Gates {
            cut: self.cuts.bar(),
            pressure: self.database.flush_pressure(),
            seed_due: duty_step::is_due(seeding.map(|delay| delay.as_nanos())),
        })
    }

    /// Runs one submission. The Home writer dispatches each one from its ordered queue.
    async fn dispatch(&mut self, submission: Submission) {
        let Self { database, status, input, controls, barrier, pending, revocations, cuts, relief_schedule, ended, .. } = self;
        let monotonic = database.monotonic();
        let submission = match submission {
            Submission::RevocationPoll(epoch, observation) => {
                if let Ok(observed) = observation {
                    if let Err(error) = Box::pin(database.ingest_principal_revocations(epoch, &observed)).await {
                        tracing::warn!(code = %error.code, "The database will retry terminal revocation ingestion");
                        Box::pin(database.writes().recover_after_failure()).await;
                    }
                    status.publish(database);
                }
                return;
            }
            submission => submission,
        };
        // Once the cut has chosen its erase witnesses, order catalog edits after it.
        match cuts.prepare_for(&submission) {
            CutAction::DrainBeforeDispatch => cuts.drain(database, status).await,
            CutAction::AbortAndWithdrawWaiting => database.space_watch.stopped(SpaceAct::Cut),
            CutAction::ProceedConcurrently => {}
        }
        let Some(submission) = submission.admit_maintenance(database) else { return };
        // The Home writer dispatches each submission from its ordered queue.
        match submission {
            #[allow(clippy::unreachable, reason = "The match above returns for each revocation poll, and nothing since makes one.")]
            Submission::RevocationPoll(..) => unreachable!("readiness handled before dispatch"),
            Submission::Write(work) if work.batchable() => {
                Box::pin(burst(database, status, input, barrier, controls, pending,
                    revocations, work, submission::Turn::Foreground(cuts.task()))).await;
                let leaves = matches!(*pending, Some(Control::Shutdown(..) | Control::End(..) | Control::FenceForMove(..)));
                if plan_step::post_burst_mask_allowed(leaves, cuts.admits_masks()) && Box::pin(database.erasure_work().record_inherited_erases()).await {
                    status.publish(database);
                }
                if let Some(slot) = cuts.idle() && !database.log_roll_next(relief_schedule, monotonic.now()) {
                    start_cut(database, slot).await;
                    status.publish(database);
                }
                status.publish(database);
            }
            Submission::Write(mut work) => {
                work.observe_queue(monotonic.now());
                let Work { request, mut origin, .. } = work;
                let mut resolved = Box::pin(database.apply_serial_transaction(
                    &request, origin.transaction(), origin.premises(),
                )).await;
                // Only a flush makes room for the rows of an erase. It runs in this turn, so no later write takes that room.
                if request.uses_erasure() && resolved.as_ref().is_err_and(|error| error.overload() == Some(rtdb_value::error::Overload::UnpublishedBytes)) {
                    cuts.drain(database, status).await;
                    if Box::pin(async { database.flush_writer().flush().await }).await.is_ok() {
                        resolved = Box::pin(database.apply_serial_transaction(
                            &request, origin.transaction(), origin.premises(),
                        )).await;
                    }
                }
                status.publish(database);
                let result = resolved.map(|resolved| {
                    if let Some(position) = resolved.new_position {
                        status.notify_decided(&mut origin, position);
                    }
                    resolved.receipt
                });
                Box::pin(origin.reply(database, result)).await;
                // An erase too large for one record left its versions to later ones. No caller waits for them.
                if Box::pin(database.erasure_work().resolve_after_burst()).await { status.publish(database); }
                if cuts.admits_masks() && Box::pin(database.erasure_work().record_inherited_erases()).await { status.publish(database); }
                if let Some(slot) = cuts.idle() && !database.log_roll_next(relief_schedule, monotonic.now()) {
                    start_cut(database, slot).await;
                    status.publish(database);
                }
            }
            Submission::Shutdown(_leaving, reply) => {
                let result = Box::pin(async { database.writes().shutdown_writer().await }).await;
                status.publish(database);
                let _ = reply.send(result);
            }
            Submission::End(_leaving, reply) => {
                let result = Box::pin(async { database.writes().shutdown_writer().await }).await;
                database.clear_exact_mirror();
                status.publish(database);
                *ended = Some((reply, result));
            }
            Submission::FenceForMove(_leaving, basis, reply) => {
                let result = Box::pin(database.seat_lifecycle().fence_for_move(basis)).await;
                status.publish(database);
                let _ = reply.send(result);
            }
            Submission::DrainFenceLineage { namespace, rebuild, reply } => {
                let result = Box::pin(database.drain_fence_lineage(namespace, rebuild)).await;
                let _ = reply.send(result);
            }
            Submission::ResumeFenceLineage { namespace, rebuild, reply } => {
                let result = Box::pin(database.resume_fence_lineage(namespace, rebuild)).await;
                let _ = reply.send(result);
            }
            Submission::Control(control) => Box::pin(control.execute(database, status)).await,
            Submission::AfterCut(control) => Box::pin(control.execute(database, status)).await,
            #[cfg(any(test, feature = "test-support"))]
            Submission::Inspect(inspect) => inspect(&*database),
            #[cfg(feature = "test-support")]
            Submission::AwaitPair(entered) => {
                let (first, arrival) = oneshot::channel();
                if entered.send(Ok(arrival)).is_ok() {
                    let end = monotonic.now().saturating_add(std::time::Duration::from_secs(2));
                    // Keep the first item in the ordinary dispatch slot. A
                    // different FIFO head or timeout closes the observation.
                    tokio::select! {
                        item = input.recv() => *barrier = item,
                        () = monotonic.sleep_until(end) => {}
                    }
                    if let Some(Submission::Write(work)) = &*barrier
                        && work.batchable()
                    {
                        let (observe, prepared) = oneshot::channel();
                        if first.send(PairArrival { first: work.request.key.clone(), prepared }).is_err() {
                            return;
                        }
                        database.write_state.observe_pair = Some(observe);
                        while input.is_empty() && !input.is_closed() && monotonic.now() < end {
                            let next = monotonic.now().saturating_add(std::time::Duration::from_millis(1));
                            monotonic.sleep_until(next.min(end)).await;
                        }
                    }
                }
            }
            Submission::Flush(reply) => {
                let result = Box::pin(async { database.flush_writer().flush().await }).await;
                status.publish(database);
                let _ = reply.send(result);
            }
            Submission::IdleOwnerTime { after, through, reply } => {
                if !reply.is_closed() {
                    let result = Box::pin(database.writes().advance_idle_owner_time(after, through)).await;
                    status.publish(database);
                    let _ = reply.send(result);
                }
            }
            Submission::ReceiptWitness { horizon, reply } => {
                if !reply.is_closed() {
                    let result = Box::pin(database.writes().advance_receipt_witness(horizon)).await;
                    status.publish(database);
                    let _ = reply.send(result);
                }
            }
            Submission::Park(reply) => {
                let result = Box::pin(async { database.flush_writer().park().await }).await;
                status.publish(database);
                let _ = reply.send(result);
            }
            Submission::Router { writer_epoch, planned, request, looked_up, reply } => {
                let result = Box::pin(database.writes().apply_router(writer_epoch, &planned, *request, Some(&looked_up))).await;
                status.publish(database);
                let _ = reply.send(result);
            }
            Submission::RetireRouters { erased_at, models, reply } => {
                let result = Box::pin(database.writes().retire_erased_routers(erased_at, models)).await;
                status.publish(database);
                let _ = reply.send(result);
            }
            Submission::Publication(record, reply) => {
                if let Some(slot) = cuts.idle() {
                    start_cut(database, slot).await;
                    status.publish(database);
                }
                if let Err(error) = database.settled_prefix() {
                    let _ = reply.send(Err(error));
                } else if cuts.is_active() {
                    let class = DerivedClass::of(record.record(), |erase| database.erasure().erasure_deadline(erase), record.rewrite());
                    if let Err((_, reply)) = cuts.offer_waiting(class, record, reply) {
                        let _ = reply.send(Err(Anomaly::from_code(crate::errors::DERIVED_WAITING_FULL,
                            "Derived publications are waiting for the flush cut in progress")));
                    }
                } else {
                    let started = monotonic.now();
                    let result = Box::pin(database.flush_writer().publish_derived(*record)).await;
                    tracing::debug!(target: "rtdb::writer::commit",
                        publish_derived_us = monotonic.now().saturating_duration_since(started).as_micros() as u64);
                    status.publish(database);
                    let _ = reply.send(result);
                }
            }
        }
    }

    async fn keep(&mut self, upkeep: Upkeep) {
        match upkeep {
            Upkeep::Fences(observed) => self.enroll_fences(observed).await,
            Upkeep::IdleCut => self.cut_idle().await,
            Upkeep::Relief(mark) => self.relieve(mark).await,
            Upkeep::Cut(uploaded) => return self.cut_ended(uploaded).await,
            Upkeep::Shipment(shipment) => return self.hear_shipment(shipment),
            Upkeep::Recovery => self.recover().await,
            Upkeep::HoldLease => return self.end_idle_hold().await,
            Upkeep::Page(page) => self.turn_page(page).await,
        }
        self.status.publish(&self.database);
    }

    async fn enroll_fences(&mut self, observed: EnrollmentObservation) {
        if let Err(error) = Box::pin(self.database.order_fence_enrollment(observed)).await {
            tracing::warn!(code = %error.code, "Home will retry fence enrollment");
            Box::pin(self.database.writes().recover_after_failure()).await;
        }
    }

    async fn cut_idle(&mut self) {
        let monotonic = self.database.monotonic();
        self.begin_cut().await;
        self.retry_cut = Some(monotonic.now().saturating_add(std::time::Duration::from_secs(1)));
    }

    async fn relieve(&mut self, mark: ReliefMark) {
        let monotonic = self.database.monotonic();
        if let Some(slot) = self.cuts.idle() { relieve_log(&mut self.database, slot, mark.step).await; }
        self.relief_schedule.ran(mark, monotonic.now());
    }

    fn hear_shipment(&mut self, shipment: Shipment) {
        match shipment {
            Shipment::Due => self.ship(),
            Shipment::Ended(id, result) => self.shipped(id, &result, self.database.monotonic().now()),
        }
    }

    /// A seat that recovers goes on with its recovery. Any other owes the publication of an erase of its own.
    async fn recover(&mut self) {
        if !self.database.seat.phase.recovering() {
            if let Err(error) = Box::pin(self.database.erasure_work().mask_own_erase()).await {
                tracing::warn!(code = %error.code, "The writer will retry the publication of its erase");
            }
            return;
        }
        let monotonic = self.database.monotonic();
        Box::pin(self.database.writes().recover_after_failure()).await;
        self.writer_recovery_schedule.record_attempt(self.database.seat.phase.recovering(), monotonic.now());
        self.begin_cut().await;
    }

    async fn turn_page(&mut self, page: PageUpkeep) {
        match page {
            PageUpkeep::SeedTurn => {
                let monotonic = self.database.monotonic();
                Box::pin(seed_bound(&mut self.database, &mut self.cuts.upload)).await;
                self.seed_turn = monotonic.now().saturating_add(bound_seed::TURN);
            }
            PageUpkeep::Expiry => match duty_step::swept(self.expire_page().await) {
                Swept::Cut => self.begin_cut().await,
                Swept::Rest => {}
                Swept::Retry => self.database.defer_row_expiry(),
            },
            PageUpkeep::Seeding => Box::pin(seed_bound(&mut self.database, &mut self.cuts.upload)).await,
            PageUpkeep::Reclaim => match duty_step::swept(self.reclaim_page().await) {
                Swept::Cut => self.begin_cut().await,
                Swept::Rest => {}
                Swept::Retry => self.database.defer_bound_reclaim(),
            },
        }
    }

    /// Whether one page of the row expiry sweep appended, or `None` where it failed.
    async fn expire_page(&mut self) -> Option<bool> {
        Box::pin(self.database.sweep_row_expiry_page()).await
            .inspect_err(|error| tracing::warn!(code = %error.code.name, "The row expiry sweep will retry")).ok()
    }

    /// Whether one page of the reclamation of ended bounds appended, or `None` where it failed.
    async fn reclaim_page(&mut self) -> Option<bool> {
        Box::pin(self.database.reclaim_bound_page()).await
            .inspect_err(|error| tracing::warn!(code = %error.code.name, "The reclamation of ended bounds will retry")).ok()
    }

    async fn begin_cut(&mut self) {
        if let Some(slot) = self.cuts.idle() { start_cut(&mut self.database, slot).await; }
    }

    async fn cut_ended(&mut self, uploaded: Result<(AppendAuthority, CutReady)>) {
        let Self { database, status, input, controls, barrier, pending, revocations, cuts, relief_schedule, .. } = self;
        let CutLifecycle { upload, waiting } = cuts;
        let monotonic = database.monotonic();
        // A successor cut would start before this one's drop and hold back a due roll without end.
        let next = Continuation::of(plan_step::next_cut_schedule(database.log_roll_next(relief_schedule, monotonic.now())));
        *upload = Box::pin(finish_cut(database, status, uploaded, waiting, next)).await;
        if upload.is_none() {
            // A finite, frozen schedule: no later publication or policy cut can overtake these replies.
            let mut interleaved = false;
            for turn in waiting.release() {
                hear_control(pending, controls);
                if takes_write(gap_before(&turn, database, pending.is_some(), barrier.is_some())) {
                    match input.try_recv() {
                        Ok(Submission::Write(work)) if work.batchable() => {
                            Box::pin(burst(database, status, input, barrier,
                                controls, pending, revocations, work, submission::Turn::BeforePublication)).await;
                            interleaved = true;
                        }
                        Ok(other) => *barrier = Some(other),
                        Err(mpsc::error::TryRecvError::Empty | mpsc::error::TryRecvError::Disconnected) => {}
                    }
                }
                close_turn(turn, asks_to_leave(pending.as_ref()), database, status).await;
            }
            let rolls = database.log_roll_next(relief_schedule, monotonic.now());
            cut_after_waiting(database, status, upload, pending.is_some(), rolls, interleaved).await;
        }
    }

    fn ship(&mut self) {
        // Each turn plans the dues again, so a shipment that is not here is not owed now.
        let Some(OwedShipment { shipper, segment, successor, end, verifier, .. }) = self.dues.ship.take() else { return };
        let store = Arc::clone(&self.database.store);
        self.recovery_ship = Some(Box::pin(async move {
            let id = segment.id;
            let outcome = async {
                let extent = SegmentExtent::fenced(&segment.genesis, end);
                let records = CollectionRecords::new(store.as_ref());
                let retirement = records.segment_drop(rtdb_log::log_address::database_id(segment.log_ref().log), Uuid::from_u128(id.0), extent).await?;
                if matches!(retirement, Some(SegmentRetirementState::Settled(_))) {
                    return Ok(());
                }
                shipper.ship_predecessor(&segment, &successor, verifier.as_ref()).await
            }.await;
            (id, outcome)
        }));
    }

    fn shipped(&mut self, id: SegmentId, result: &Result<()>, now: Tick) {
        self.recovery_schedule.record_outcome(id, result, now);
        if plan_step::reports_ship_stall(result.is_err(), self.recovery_schedule.stalled(id))
            && let Err(error) = result
        {
            let database = self.database.options.database.to_string();
            self.database.options.incidents.record(rtdb_observe::Incident::new(
                crate::incidents::RECOVERY_SHIP_STALLED_TOTAL, crate::errors::RECOVERY_SHIP_STALLED.name,
                format!("The sealed log segment {id:?} could not ship to recovery history: {error}"),
            ).with_database(database));
        }
    }

    async fn end_idle_hold(&mut self) {
        let Some((gate, _)) = self.dues.hold.take() else { return };
        self.hold_retry = match gate.end_idle().await {
            Ok(()) => None,
            Err(error) => {
                tracing::warn!(code = %error.code, "Could not end the idle family hold lease");
                Some(self.database.monotonic().now().saturating_add(self.database.options.hold_lease))
            }
        };
    }
}

impl Sources<Turns, WriterNews> for WriterDesk {
    fn sources(&mut self, _: &Turns) -> Vec<(WriterSource, BoxFuture<'_, WriterNews>)> {
        let Self { database, input, controls, revocations, fence_enrollment, cuts, recovery_ship, seed_turn, dues, .. } = self;
        let database = &*database;
        let clock = database.monotonic();
        let mut sources: Vec<(WriterSource, BoxFuture<'_, WriterNews>)> = vec![
            (WriterSource::Revocations, async move {
                let (epoch, observation) = revocations.next(database).await;
                WriterNews::Submission(Submission::RevocationPoll(epoch, observation))
            }.boxed()),
            (WriterSource::Fences, async move {
                WriterNews::Upkeep(Upkeep::Fences(fence_enrollment.next(database).await))
            }.boxed()),
            (WriterSource::SeedTurn, wake_at(&clock, *seed_turn, Upkeep::Page(PageUpkeep::SeedTurn))),
            (WriterSource::Input, async move {
                input.recv().await.map_or(WriterNews::Closed, WriterNews::Submission)
            }.boxed()),
            (WriterSource::Controls, async move {
                controls.recv().await.map_or(WriterNews::Closed, WriterNews::Control)
            }.boxed()),
        ];
        if let Some(cut) = &mut cuts.upload {
            sources.push((WriterSource::Cut, async move { WriterNews::Upkeep(Upkeep::Cut(cut.ready().await)) }.boxed()));
        }
        // One segment ships at a time.
        if let Some(shipping) = recovery_ship {
            sources.push((WriterSource::Shipped, async move {
                let (id, result) = shipping.await;
                WriterNews::Upkeep(Upkeep::Shipment(Shipment::Ended(id, result)))
            }.boxed()));
        } else if let Some(owed) = &dues.ship {
            sources.push((WriterSource::Ship, wake_at(&clock, owed.due, Upkeep::Shipment(Shipment::Due))));
        }
        sources.extend(planned_sources(&clock, dues).map(|(source, future)| (source, future as BoxFuture<'_, WriterNews>)));
        sources
    }
}

fn wake_at(clock: &Arc<dyn logkeeper_effects::Monotonic>, due: Tick, upkeep: Upkeep) -> BoxFuture<'static, WriterNews> {
    let clock = Arc::clone(clock);
    async move {
        clock.sleep_until(due).await;
        WriterNews::Upkeep(upkeep)
    }.boxed()
}

fn wake_after(
    clock: &Arc<dyn logkeeper_effects::Monotonic>, delay: std::time::Duration, page: PageUpkeep,
) -> BoxFuture<'static, WriterNews> {
    let clock = Arc::clone(clock);
    async move {
        clock.sleep(delay).await;
        WriterNews::Upkeep(Upkeep::Page(page))
    }.boxed()
}

/// The upkeep that the plan of this turn gave a time to.
fn planned_sources(
    clock: &Arc<dyn logkeeper_effects::Monotonic>, dues: &Dues,
) -> impl Iterator<Item = (WriterSource, BoxFuture<'static, WriterNews>)> {
    [
        dues.idle_cut.map(|due| (WriterSource::IdleCut, wake_at(clock, due, Upkeep::IdleCut))),
        dues.relief.map(|(mark, due)| (WriterSource::Relief, wake_at(clock, due, Upkeep::Relief(mark)))),
        dues.recovery.map(|due| (WriterSource::Recovery, wake_at(clock, due, Upkeep::Recovery))),
        dues.hold.as_ref().map(|(_, due)| (WriterSource::HoldLease, wake_at(clock, *due, Upkeep::HoldLease))),
        dues.expiry.map(|delay| (WriterSource::Expiry, wake_after(clock, delay, PageUpkeep::Expiry))),
        dues.seeding.map(|delay| (WriterSource::Seeding, wake_after(clock, delay, PageUpkeep::Seeding))),
        dues.reclaim.map(|delay| (WriterSource::Reclaim, wake_after(clock, delay, PageUpkeep::Reclaim))),
    ].into_iter().flatten()
}

fn hear_control(pending: &mut Option<Control>, controls: &mut mpsc::Receiver<Control>) {
    if pending.is_none() { *pending = controls.try_recv().ok(); }
}

/// What stands before `turn` when a foreground write could go first.
fn gap_before(turn: &PublicationTurn<PreparedPublication>, database: &WriterCore, control: bool, barrier: bool) -> Gap {
    Gap {
        yields: turn.allows_writes(),
        pressed: database.flush_pressure(),
        control,
        barrier,
        settled: database.settled_prefix().is_ok(),
        expiry: duty_step::is_due(database.row_expiry_delay().map(|delay| delay.as_nanos())),
    }
}

fn asks_to_leave(pending: Option<&Control>) -> bool {
    matches!(pending, Some(Control::Shutdown(..) | Control::End(..) | Control::FenceForMove(..)))
}

/// Commits the publication, or withdraws it where the writer is asked to leave.
async fn close_turn(
    turn: PublicationTurn<PreparedPublication>, leaves: bool, database: &mut WriterCore, status: &Observations,
) {
    if leaves {
        turn.withdraw();
    } else {
        Box::pin(turn.commit(database, status)).await;
    }
}

async fn cut_after_waiting(
    database: &mut WriterCore, status: &Observations, upload: &mut Option<CutTask>, leaves: bool, rolls: bool, wrote: bool,
) {
    let due = database.settled_prefix().ok().map(|prefix| prefix.bytes_due());
    if cuts_again(leaves, rolls, due.is_some(), wrote, writer_w32_step::bytes_due(due))
        && let Some(slot) = IdleSlot::of(upload)
    {
        start_cut(database, slot).await;
        status.publish(database);
    }
}

impl Desk<Turns, WriterNews> for WriterDesk {
    fn hear(&mut self, news: WriterNews) -> WriterEvent {
        match news {
            WriterNews::Submission(submission) => {
                self.submission = Some(submission);
                WriterEvent::Submission
            }
            WriterNews::Control(control) => {
                self.pending = Some(control);
                WriterEvent::Control
            }
            WriterNews::Upkeep(upkeep) => {
                // The shipment has ended, so its future is not polled again.
                if matches!(upkeep, Upkeep::Shipment(Shipment::Ended(..))) { self.recovery_ship = None; }
                self.upkeep = Some(upkeep);
                WriterEvent::Upkeep
            }
            WriterNews::Closed => WriterEvent::Closed,
        }
    }

    async fn carry_out(&mut self, act: WriterAct) -> WriterEvent {
        match act {
            WriterAct::Plan => self.plan().await,
            WriterAct::Dispatch => {
                #[allow(clippy::expect_used, reason = "The turn asks for a dispatch only after it filed the submission. A lost one is a write nobody answers, so the writer must stop.")]
                let submission = self.submission.take().expect("a dispatched submission is filed");
                self.dispatch(submission).await;
                if self.ended.is_some() { WriterEvent::WriterEnded } else { WriterEvent::Done }
            }
            WriterAct::Keep => {
                #[allow(clippy::expect_used, reason = "The turn asks for upkeep only after it filed it. A lost one can be the end of a cut, so the writer must stop.")]
                let upkeep = self.upkeep.take().expect("due upkeep is filed");
                self.keep(upkeep).await;
                WriterEvent::Done
            }
        }
    }
}

/// Only an ordinary actor turn without waiting publications may begin
/// the next upload while the previous published root retires segments.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Continuation {
    IfDue,
    Drain,
}

impl Continuation {
    fn of(schedule: plan_step::CutSchedule) -> Self {
        match schedule {
            plan_step::CutSchedule::Drain => Self::Drain,
            plan_step::CutSchedule::IfDue => Self::IfDue,
        }
    }

    fn schedule(self) -> plan_step::CutSchedule {
        match self {
            Self::Drain => plan_step::CutSchedule::Drain,
            Self::IfDue => plan_step::CutSchedule::IfDue,
        }
    }
}

type CutTask = cut_slot::CutTask<AppendAuthority, AbortOnDropHandle<Result<UploadedCut>>, AbortOnDropHandle<Result<CutReady>>>;
type CutStep = cut_slot::CutStep<CutTask>;

enum CutReady {
    Files(UploadedCut),
    Tables(Box<PreparedTables>),
    Image(Box<PreparedRoot>, usize),
    Checkpoint(Box<PreparedCut>, usize),
    Segments(Box<SegmentEvidence>, Option<AbortOnDropHandle<Result<UploadedCut>>>),
}

impl CutReady {
    /// The phase of the cut whose step finished: its files, or a step of the checkpoint that names them.
    fn phase(&self) -> CutPhase {
        match self {
            Self::Files(_) => CutPhase::Files,
            Self::Tables(_) | Self::Image(..) | Self::Checkpoint(..) | Self::Segments(..) => CutPhase::Checkpoint,
        }
    }
}

impl CutTask {
    fn is_finished(&self) -> bool {
        match self {
            Self::Files { task, .. } => task.is_finished(),
            Self::Checkpoint { task, .. } => task.is_finished(),
        }
    }

    async fn ready(&mut self) -> Result<(AppendAuthority, CutReady)> {
        let stopped = |_| Anomaly::from_code(crate::errors::FLUSH, "Flush preparation stopped");
        match self {
            Self::Files { epoch, task } => Ok((*epoch, CutReady::Files(task.await.map_err(stopped)??))),
            Self::Checkpoint { epoch, task, .. } => Ok((*epoch, task.await.map_err(stopped)??)),
        }
    }

    async fn checkpoint(
        database: &mut WriterCore, epoch: AppendAuthority, work: CutWork, attempt: usize,
        continuation: Continuation,
    ) -> Result<Option<Self>> {
        let step = match &work {
            CutWork::Image(_) => CheckpointWork::Image,
            CutWork::Retention(_) => CheckpointWork::Retention,
            CutWork::Segments(_) => CheckpointWork::Segments,
        };
        let Some(intake) = checkpoint_intake(attempt, DROP_ATTEMPTS, step) else {
            return Err(Anomaly::from_code(crate::errors::ROOT_OVERTAKEN, "The checkpoint was repeatedly overtaken"));
        };
        let task = match work {
            CutWork::Image(cut) => {
                let checkpoint = database.settled_flush(epoch)?.prepare_cut(epoch, &cut).await?;
                rtdb_effects::task::spawn(async move {
                    Ok(CutReady::Image(Box::new(checkpoint.prepare().await?), attempt))
                })
            }
            CutWork::Retention(image) => {
                let Some(plan) = database.settled_flush(epoch)?.prepare_retention(epoch, *image).await? else { return Ok(None) };
                rtdb_effects::task::spawn(async move {
                    Ok(CutReady::Checkpoint(Box::new(plan.prepare().await?), attempt))
                })
            }
            CutWork::Segments(scan) => {
                let successor = if continuation == Continuation::IfDue && database.settled_prefix()?.bytes_due() {
                    database.settled_flush(epoch)?.begin_cut(epoch, super::flush::Trigger::Policy).await?
                        .map(|upload| AbortOnDropHandle::new(rtdb_effects::task::spawn(upload.upload())))
                } else { None };
                let sweep = database.deadline_page_beat();
                rtdb_effects::task::spawn(async move {
                    if let Some(sweep) = sweep { sweep.run().await; }
                    Ok(CutReady::Segments(Box::new(scan.prepare().await?), successor))
                })
            }
        };
        Ok(Some(Self::Checkpoint { epoch, task: AbortOnDropHandle::new(task), intake }))
    }
}

/// Captures a flush cut between append groups, then uploads its files in `slot` while the actor accepts more work.
async fn start_cut(database: &mut WriterCore, slot: IdleSlot<'_>) {
    start_cut_for(database, slot, super::flush::Trigger::Policy).await;
}

/// The retry key of a router's order, and the table that its place is of. An erase of models serves no place.
fn router_order(kernel: &Request) -> Result<(TxKey, Option<TableRef>)> {
    match kernel {
        Request::Router(request) => Ok((request.retry()?, request.scope().map(|scope| scope.table.clone()))),
        Request::RouterCalibration(request) => Ok((request.retry()?, Some(request.id.scope.table.clone()))),
        _ => Err(order_error("A router submission carries another request")),
    }
}

fn admit_router(view: &WriteView<'_>, kernel: &Request, erases: bool) -> Result<Admission> {
    if erases { return view.admit_resolution(); }
    view.reserve_unpublished(kernel.tables().iter(), kernel.admission_bytes()?, Throttle::Never)
}

/// `head` with the table of the router's place resident, asking the erases that the caller looked up.
async fn resident_router_head(head: &HeadState, table: Option<&TableRef>, looked_up: Option<&Arc<OwnAnswers>>) -> Result<HeadState> {
    let missing = head.unresident(table);
    let resident = if missing.is_empty() { head.clone() } else { head.make_resident(&missing).await? };
    Ok(match looked_up {
        Some(own) => resident.asking(own),
        None => resident,
    })
}

/// Runs one step of the log's relief path at a settled prefix; an upload it begins goes to `slot`.
async fn relieve_log(database: &mut WriterCore, slot: IdleSlot<'_>, step: Relief) {
    let Ok(epoch) = database.settled_prefix().map(|prefix| prefix.authority) else { return };
    // Beside every step, so a step that keeps failing cannot hide that collection made room.
    measure_owed_evidence(database);
    if let Some(act) = act_of(step) { database.begin_space(act); }
    let done = match step {
        Relief::Publish => return Box::pin(relieve_by_publishing(database, slot, epoch)).await,
        // The policy's thresholds do not apply: the roll that follows needs these rows in a root.
        Relief::Cut => return Box::pin(start_cut_for(database, slot, super::flush::Trigger::Park)).await,
        Relief::Roll => roll_writer_for_space(database).await,
        Relief::Drop => Box::pin(database.flush_writer().cover_rolled(epoch)).await,
        Relief::Measure => Ok(()),
        Relief::Probe => Box::pin(database.writes().append_control(epoch, Record::Beacon)).await,
    };
    end_relief(database, step, done).await;
}

fn measure_owed_evidence(database: &mut WriterCore) {
    if database.evidence_unmeasured() { database.measure_evidence(); }
}

/// A floor raise the boundary root would absorb unseen finishes first, and may publish that root itself.
async fn relieve_by_publishing(database: &mut WriterCore, slot: IdleSlot<'_>, epoch: AppendAuthority) {
    match Box::pin(database.flush_writer().finish_raised_floor(epoch)).await {
        Ok(None) => {
            database.note_space(SpaceAct::Publish, None);
            Box::pin(start_cut(database, slot)).await;
        }
        published => end_relief(database, Relief::Publish, published.map(drop)).await,
    }
}

/// The seat holds no capability to append with once its segment is lost. Vacating it wakes residency, which opens the next writer. A
/// fenced segment keeps its writer: residency reseals with it.
async fn roll_writer_for_space(database: &mut WriterCore) -> Result<()> {
    let rolled = Box::pin(database.seat_lifecycle().roll_for_space()).await?;
    if rolled == super::Roll::Lost { database.writes().withdraw_writer(); }
    Ok(())
}

/// Says how the act of `step` ended. A writer whose act failed recovers, and tries again later.
async fn end_relief(database: &mut WriterCore, step: Relief, done: Result<()>) {
    if let Some(act) = act_of(step) { database.note_space(act, done.as_ref().err()); }
    if let Err(error) = done {
        tracing::warn!(code = %error.code.name, ?step, "The log could not release space; the writer retries");
        Box::pin(database.writes().recover_after_failure()).await;
    }
}

/// Runs one page of a bound's seeding, and begins a cut where the page appended and none is uploading.
async fn seed_bound(database: &mut WriterCore, upload: &mut Option<CutTask>) {
    let page = Box::pin(database.seed_bound_page()).await;
    if let Err(error) = &page { tracing::warn!(code = %error.code.name, "The seeding of a bound will retry"); }
    match duty_step::swept(page.ok()) {
        Swept::Cut => if let Some(slot) = IdleSlot::of(upload) { start_cut(database, slot).await },
        Swept::Rest => {}
        Swept::Retry => database.defer_bound_seed(),
    }
}

async fn start_cut_for(database: &mut WriterCore, slot: IdleSlot<'_>, trigger: super::flush::Trigger) {
    let Ok(epoch) = database.settled_prefix().map(|prefix| prefix.authority) else { return };
    if database.require_prefix().is_ok_and(|prefix| database.flush_start(prefix, trigger).is_some()) { database.begin_space(SpaceAct::Cut); }
    match Box::pin(database.flush_writer().begin_cut(epoch, trigger)).await {
        Ok(Some(cut)) => {
            let now = database.monotonic().now();
            let used = database.write_state.unpublished.unpublished();
            database.flush_cut.flow.begin(now, used);
            slot.begin(epoch, AbortOnDropHandle::new(rtdb_effects::task::spawn(cut.upload())));
        }
        Ok(None) => database.space_watch.stopped(SpaceAct::Cut),
        Err(error) => {
            tracing::warn!(code = %error.code.name, "A flush cut did not begin; the next group retries it");
            database.note_space(SpaceAct::Cut, Some(&error));
            Box::pin(database.writes().recover_after_failure()).await;
        }
    }
}

async fn drain_cut(database: &mut WriterCore, status: &Observations, upload: &mut Option<CutTask>, waiting: &mut Waiting) {
    while let Some(mut phase) = upload.take() {
        *upload = Box::pin(finish_cut(database, status, phase.ready().await, waiting, Continuation::Drain)).await;
        if upload.is_none() {
            for turn in waiting.release() {
                Box::pin(turn.commit(database, status)).await;
            }
        }
    }
}

/// Takes the step after a finished cut step. A checkpoint step follows its files or another checkpoint step
/// (`Advance`); a successor's files follow only a finished segment drop, a checkpoint step (`Handoff`).
async fn advance_cut(database: &mut WriterCore, ready: Result<(AppendAuthority, CutReady)>, continuation: Continuation) -> Result<CutStep> {
    let (epoch, phase) = ready?;
    let mut flush = database.settled_flush(epoch)?;
    let (work, attempt) = match phase {
        CutReady::Files(uploaded) => {
            let Some(plan) = flush.plan_tables(uploaded).await? else { return Ok(CutStep::Retire) };
            let task = rtdb_effects::task::spawn(async move { Ok(CutReady::Tables(Box::new(plan.prepare().await?))) });
            return Ok(CutStep::Advance(CutTask::Checkpoint { epoch, task: AbortOnDropHandle::new(task), intake: CutIntake::Concurrent }));
        }
        CutReady::Tables(prepared) => {
            let Some(cut) = flush.commit_tables(epoch, *prepared).await? else { return Ok(CutStep::Retire) };
            (CutWork::Image(cut), 0)
        }
        CutReady::Image(image, attempt) => (CutWork::Retention(image), attempt),
        CutReady::Checkpoint(prepared, attempt) => {
            let Some(retry) = flush.commit_cut(epoch, *prepared).await? else { return Ok(CutStep::Retire) };
            (retry, writer_w31_step::next_attempt(attempt))
        }
        CutReady::Segments(evidence, successor) => {
            flush.drop_prepared_segments(epoch, *evidence).await?;
            return Ok(successor.map_or(CutStep::Retire, |task| CutStep::Handoff(CutTask::Files { epoch, task })));
        }
    };
    CutTask::checkpoint(database, epoch, work, attempt, continuation).await.map(CutStep::advance)
}

/// Keep derived publications queued through file, image and retention work and any retries.
/// Then admit erasure rewrites, a catalog-only root and the other derived publications.
async fn finish_cut(
    database: &mut WriterCore,
    status: &Observations,
    ready: Result<(AppendAuthority, CutReady)>,
    waiting: &mut Waiting,
    continuation: Continuation,
) -> Option<CutTask> {
    let clock = database.monotonic();
    let started = clock.now();
    if database.settled_prefix().is_ok() { waiting.hold_publication_pages(database); }
    let (prior, phase) = cut_told(&ready);
    let schedule = Continuation::of(plan_step::step_cut_schedule(waiting.line.entries.is_empty(), continuation.schedule()));
    let stepped = Box::pin(advance_cut(database, ready, schedule)).await;
    let used = database.write_state.unpublished.unpublished();
    let (finished, event) = match stepped {
        Ok(step) => {
            let (task, event) = step.taken(prior);
            (Ok(task), event)
        }
        Err(error) => (Err(error), CutEvent::Retire),
    };
    let effects = plan_step::cut_effects(
        event == CutEvent::Handoff, event == CutEvent::Advance,
        matches!(&finished, Ok(Some(_))), finished.is_ok(),
    );
    let now = clock.now();
    database.flush_cut.flow.advance(now, used, phase, effects.note_space, finished.is_ok());
    if effects.record_overlap {
        database.flush_cut.flow.begin(now, used);
        tracing::debug!(target: "rtdb::writer::flow", overlapping_uploads = 1u64);
    }
    // A step before the last one says nothing yet: the next one can still be refused.
    if event != CutEvent::Advance { database.note_space(SpaceAct::Cut, finished.as_ref().err()); }
    if let Ok(Some(_)) = &finished { database.begin_space(SpaceAct::Cut); }
    settle_cut_step(database, status, finished, effects, started).await
}

/// The phase of the cut whose step ended, and the name that the flow records it under. A step that failed has none.
fn cut_told(ready: &Result<(AppendAuthority, CutReady)>) -> (Option<CutPhase>, &'static str) {
    let Ok((_, step)) = ready else { return (None, "failed") };
    let name = match step {
        CutReady::Files(_) => "files",
        CutReady::Tables(_) => "tables",
        CutReady::Image(..) => "image",
        CutReady::Checkpoint(..) => "checkpoint",
        CutReady::Segments(..) => "segments",
    };
    (Some(step.phase()), name)
}

/// Hands back the step that the cut goes on with. A cut that ended or failed has none, and its writer recovers from what is left.
async fn settle_cut_step(
    database: &mut WriterCore, status: &Observations, finished: Result<Option<CutTask>>, effects: plan_step::CutEffects, started: Tick,
) -> Option<CutTask> {
    let clock = database.monotonic();
    if effects.keep_task && let Ok(Some(task)) = finished {
        status.publish(database);
        tracing::debug!(target: "rtdb::writer::commit",
            schedule_checkpoint_us = clock.now().saturating_duration_since(started).as_micros() as u64);
        return Some(task);
    }
    if let Err(error) = finished {
        tracing::warn!(code = %error.code.name, "A flush cut did not finish; the next group resumes it");
        database.boundary_root_pending(&error);
    }
    if effects.recover_after_failure {
        Box::pin(database.writes().recover_after_failure()).await;
    }
    status.publish(database);
    tracing::debug!(target: "rtdb::writer::commit",
        finish_cut_us = clock.now().saturating_duration_since(started).as_micros() as u64);
    None
}

/// An erasure precedes the catalog seal. Ordinary work yields one bounded intake to foreground writes.
enum PublicationTurn<P> {
    Catalog,
    Derived(DerivedClass, Box<P>, Reply<CatalogDecision>),
}

impl<P> PublicationTurn<P> {
    fn allows_writes(&self) -> bool {
        match self {
            Self::Catalog => false,
            Self::Derived(class, ..) => publication_turn::lets_writes_in(class.purpose()),
        }
    }
}

impl PublicationTurn<PreparedPublication> {
    fn withdraw(self) {
        if let Self::Derived(_, _, reply) = self { let _ = reply.send(Err(no_writer())); }
    }

    async fn commit(self, database: &mut WriterCore, status: &Observations) {
        let clock = database.monotonic();
        let started = clock.now();
        let Ok(prefix) = database.settled_prefix() else {
            self.withdraw();
            return;
        };
        let epoch = prefix.authority;
        match self {
            Self::Catalog => {
                if let Err(error) = Box::pin(database.flush_writer().publish_catalog(epoch)).await
                {
                    tracing::warn!(code = %error.code.name, "A catalog-only root after a flush cut was not published; the next gap retries it");
                }
            }
            Self::Derived(_, record, reply) => {
                let result = Box::pin(database.flush_writer().publish_derived(*record)).await;
                status.publish(database);
                let _ = reply.send(result);
            }
        }
        Box::pin(database.writes().recover_after_failure()).await;
        status.publish(database);
        tracing::debug!(target: "rtdb::writer::commit",
            publication_turn_us = clock.now().saturating_duration_since(started).as_micros() as u64);
    }
}

/// Which derived publications a flush cut admits first once it is published: by deadline, so a backlog of compactions
/// never holds an erasure past its δ_e, then the cap rewrites that give a fork's accelerators back.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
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

/// The deadline of an erase, or the least time where it cannot be read, so that its rewrite is due now.
fn deadline_or_now(erase: rtdb_value::coord::Version, deadline: Result<Timestamp>) -> Timestamp {
    deadline.unwrap_or_else(|error| {
        tracing::error!(metric = "rtdb_erasure_deadline_unknown", erase = erase.0, code = %error.code.name,
            "An erasure rewrite's deadline is unknown; it is admitted as due now");
        Timestamp::MIN
    })
}

/// Where the history that a cursor pin holds was enrolled first, which is `version` for a new one.
fn enrolled_at(pin: &rtdb_fold_persisted::sections::HistoryPin, version: Version) -> Version { pin.original_at.unwrap_or(version) }

impl DerivedClass {
    /// `rewrite` is what [`rtdb_maintenance::cap_rewrite`] answered for `record`.
    pub(super) fn of(
        record: &PublishRecord, deadline_of: impl Fn(rtdb_value::coord::Version) -> Result<Timestamp>, rewrite: Option<CapRewrite>,
    ) -> Self {
        let publication = record.publication();
        let erase = publication.absorbs_erase.filter(|_| !record.is_derived());
        match publication_turn::purpose_of(
            erase.is_some(), rewrite.map(|rewrite| matches!(rewrite, CapRewrite::First)),
            publication.horizon.is_some(), publication.tail.is_some(), publication.inputs.len(), publication.outputs.len(),
        ) {
            Purpose::Erasure => Self::Erasure { deadline: erase.map_or(Timestamp::MIN, |erase| deadline_or_now(erase, deadline_of(erase))) },
            Purpose::RestoreIndexes => Self::RestoreIndexes,
            Purpose::Compaction => Self::Compaction,
            Purpose::Horizon => Self::Horizon,
            Purpose::Materialize => Self::Materialize,
        }
    }

    fn purpose(self) -> Purpose {
        match self {
            Self::Erasure { .. } => Purpose::Erasure,
            Self::RestoreIndexes => Purpose::RestoreIndexes,
            Self::Compaction => Purpose::Compaction,
            Self::Horizon => Purpose::Horizon,
            Self::Materialize => Purpose::Materialize,
        }
    }

    /// When an erase must be complete, for the order among erasures.
    fn deadline(self) -> i64 {
        if let Self::Erasure { deadline } = self { deadline.0 } else { 0 }
    }
}

const WAITING_CAPACITY: usize = 16;

/// Passive: the bounded slot of derived publications a flush cut in progress holds back.
pub(super) struct Waiting<P = PreparedPublication> {
    line: TurnLine<(DerivedClass, Box<P>, Reply<CatalogDecision>)>,
    #[cfg(test)]
    held: Arc<std::sync::atomic::AtomicUsize>,
}

impl<P> Default for Waiting<P> {
    fn default() -> Self {
        Self {
            line: TurnLine::new(),
            #[cfg(test)]
            held: Arc::default(),
        }
    }
}

impl Waiting {
    fn hold_publication_pages(&mut self, database: &WriterCore) {
        for (_, (_, record, _)) in &mut self.line.entries {
            record.hold_publication_page(database);
        }
    }
}

impl<P> Waiting<P> {
    /// Holds `record` until the cut is published, or hands it back when the slot is full.
    pub(super) fn offer(&mut self, class: DerivedClass, record: Box<P>, reply: Reply<CatalogDecision>)
        -> std::result::Result<(), (Box<P>, Reply<CatalogDecision>)>
    {
        let offered = self.line.offer(class.purpose(), class.deadline(), WAITING_CAPACITY, (class, record, reply));
        #[cfg(test)]
        self.held.store(self.line.entries.len(), std::sync::atomic::Ordering::SeqCst);
        offered.map_err(|(_, record, reply)| (record, reply))
    }

    fn release(&mut self) -> Vec<PublicationTurn<P>> {
        let seal = self.line.erasures();
        let mut turns: Vec<_> = self.drain().into_iter()
            .map(|(class, record, reply)| PublicationTurn::Derived(class, record, reply)).collect();
        turns.insert(seal, PublicationTurn::Catalog);
        turns
    }

    /// Every waiting publication, in admission order: by class, erasures by deadline, then by arrival.
    pub(super) fn drain(&mut self) -> Vec<(DerivedClass, Box<P>, Reply<CatalogDecision>)> {
        #[cfg(test)]
        self.held.store(0, std::sync::atomic::Ordering::SeqCst);
        self.line.drain().into_iter().map(|(_, held)| held).collect()
    }
}

fn with_probes(request: GuardedWrite, probes: &super::erasure::ProbeRound) -> GuardedWrite {
    if probes.is_empty() { request } else { request.with_binding_adoption(Arc::new(probes.evidence())) }
}

enum Attempt<T> {
    Retry,
    Answered(Result<(Receipt, T)>),
}

/// One ordered submission's waits before it is ordered again: to re-judge a binding at a later predecessor, behind a
/// reservation it defers to, or with the descendant probes it lacked. Every wait shares the one deadline the first fixed
/// ([`binding_park_end`]), and probe rounds are capped, so no refusal orders a submission again forever.
pub(super) struct Reordering {
    caller_end: Option<Timestamp>,
    deadline: Option<Tick>,
    probe_rounds: u32,
}

impl Reordering {
    /// The descendant probe rounds one submission may take before it is refused incomplete.
    const PROBE_ROUNDS: u32 = 8;

    pub(super) fn new(caller_end: Option<Timestamp>) -> Self {
        Self { caller_end, deadline: None, probe_rounds: 0 }
    }

    /// Whether `refusal` orders its submission again after a wait ([`WriterHandle::reorder`]).
    pub(super) fn waits_on(refusal: &Anomaly) -> bool {
        refusal.code.is_one_of(&[rtdb_tx::errors::BINDING_REPLAN, rtdb_tx_contract::errors::RESERVATION_DEFERRED])
    }

    /// Whether `refusal` orders its submission again after it looked up the units that it lacked ([`WriterHandle::look_up`]).
    pub(super) fn looks_up(refusal: &Anomaly) -> bool { refusal.code == rtdb_erase_ledger::errors::ERASES_NOT_KNOWN }

    fn deadline(&mut self, now: Tick, wall_micros: i64) -> Tick {
        let end = binding_park_end(now, wall_micros, self.caller_end, self.deadline);
        self.deadline = Some(end);
        end
    }

    /// Takes one more descendant probe round, refused incomplete past [`Self::PROBE_ROUNDS`].
    pub(super) fn probe_round(&mut self) -> Result<()> {
        self.probe_rounds = park_step::next_round(self.probe_rounds, Self::PROBE_ROUNDS).ok_or_else(|| {
            Anomaly::from_code(crate::errors::INCOMPLETE, "The descendant probes did not settle the submission")
        })?;
        Ok(())
    }
}

fn binding_incomplete() -> Anomaly {
    Anomaly::from_code(crate::errors::INCOMPLETE, "The ordered predecessor is incomplete")
}

fn binding_caller_end(
    within: Option<rtdb_typed_model::submit::HistoryWindow>, grant: Option<rtdb_typed_model::submit::SubmitGrant>,
) -> Option<Timestamp> {
    rtdb_value::tighter_limit::tighter_limit(within.and_then(|within| within.before()), grant.map(|grant| grant.expiry))
}

fn binding_park_end(
    now: logkeeper_effects::Tick, wall_micros: i64, caller_end: Option<Timestamp>,
    previous_end: Option<logkeeper_effects::Tick>,
) -> logkeeper_effects::Tick {
    use std::time::Duration;

    // X8 plus one owner failover interval.
    const PARK_LIMIT_MICROS: u64 = 15_000_000;
    let room = park_step::park_room(caller_end.map(|end| end.0), wall_micros, PARK_LIMIT_MICROS);
    let end = now.saturating_add(Duration::from_micros(room));
    previous_end.map_or(end, |previous| previous.min(end))
}

pub(super) enum Planned {
    /// Nothing is appended.
    Answer(Unsent),
    Append(Append),
    /// The judgement of a held erase whose copies are not written yet ([`GuardedWrite::plans_held_copies`]). Nothing is
    /// staged. `Some` is what the record adds to the ledger, `None` says that it would record a refusal.
    Rehearsed(Option<usize>),
}

/// Whether an order from SQL only puts rows, whichever branch it takes.
fn puts_only_rows(request: &GuardedWrite) -> bool {
    use rtdb_tx::transact::RowEffect;

    desk_step::edits_only_rows(request.adapter.is_some(), !request.then.catalog.is_empty(), !request.otherwise.catalog.is_empty())
        && request.then.rows.iter().chain(request.otherwise.rows.iter()).all(|row| matches!(row, RowEffect::Put { .. }))
}

/// Whether the adapter submission that `write` applied touched no deadline and removed nothing.
fn applied_plainly(write: &Append) -> bool {
    write.transaction().is_some_and(|tx| {
        tx.row_removals().is_empty()
            && matches!(
                tx.receipt().adapter.as_ref(),
                Some(rtdb_typed_model::submit::Evidence::Applied { row_deadlines, cancelled, erasures, .. })
                    if desk_step::applied_plainly(row_deadlines.len(), cancelled.len(), erasures.len())
            )
    })
}

impl Planned {
    fn mark_plain_put_without_deadlines(mut self, request: &GuardedWrite) -> Self {
        if let Self::Append(write) = &mut self {
            let facts = plan_step::PlainPutFacts {
                no_expiries: write.automatic_expiries.is_empty(),
                no_head_removals: write.head_removals.is_empty(),
                no_interest_edits: !write.interest_edits,
                has_decision: write.decision.is_some(),
                plain_sql: puts_only_rows(request),
                plain_adapter: applied_plainly(write),
            };
            if plan_step::skips_deadline_decode(facts) {
                write.skip_deadline_decode = true;
            }
        }
        self
    }

    fn with_ceiling(mut self, ceiling: Option<i64>, decided_wall_us: Option<i64>) -> Self {
        if let Self::Append(write) = &mut self {
            write.witness_ceiling = ceiling;
            write.decided_wall_us = decided_wall_us;
        }
        self
    }

    pub(super) fn holding(self, admission: Admission) -> Self {
        match self {
            Self::Append(write) => Self::Append(Append { _admission: Some(admission), ..write }),
            unstaged @ (Self::Answer(_) | Self::Rehearsed(_)) => unstaged,
        }
    }
}

pub(super) struct WriteState {
    #[cfg(feature = "test-support")]
    observe_pair: Option<oneshot::Sender<[PreparedMember; 2]>>,
    /// Speculation cannot occupy the entire node budget while publication needs working space.
    prefetch_memory: Arc<rtdb_budget::memory::MemoryBudget>,
    /// Bytes admitted before they are absorbed into a flush.
    pub(super) unpublished: Arc<UnpublishedBudget>,
    /// Whether an erase waits for its stamp, closing the wall-clock append-bound path ([`erase_hold`]).
    erase_hold: erase_hold::EraseHold,
    leave: leave::LeaveAsks,
    #[cfg(test)]
    pub(super) waiting_held: Arc<std::sync::atomic::AtomicUsize>,
    #[cfg(test)]
    pub(super) preparations: Arc<crate::pipeline::test_support::gated::Preparations>,
}

#[cfg(test)]
#[test]
fn flow_control_leaves_node_capacity_outside_speculative_reads() {
    let memory = rtdb_budget::memory::MemoryBudget::new(1024);
    let unpublished = UnpublishedBudget::new(rtdb_catalog::Limits {
        unpublished_bytes: 4096, l0_files_per_table: 64,
    }).unwrap();
    let state = WriteState::new(unpublished, &memory);
    let held = state.prefetch_memory.reserve(512).unwrap();
    assert!(state.prefetch_memory.reserve(1).is_err());
    let progress = memory.reserve(512).unwrap();
    assert_eq!(memory.used_bytes(), 1024);
    drop((progress, held));
    assert_eq!(memory.used_bytes(), 0);
}

impl WriteState {
    pub(super) fn new(unpublished: Arc<UnpublishedBudget>, memory: &Arc<rtdb_budget::memory::MemoryBudget>) -> Self {
        Self {
            #[cfg(feature = "test-support")]
            observe_pair: None,
            prefetch_memory: memory.scope_with_limit(memory.limit_bytes() / 2),
            unpublished,
            erase_hold: erase_hold::EraseHold::default(),
            leave: leave::LeaveAsks::default(),
            #[cfg(test)]
            waiting_held: Arc::default(),
            #[cfg(test)]
            preparations: crate::pipeline::test_support::gated::Preparations::new(),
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
    pub(in crate::pipeline) async fn durable_lookup<T>(
        &self, first: BTreeSet<ReadKey>, mut query: impl FnMut(&TransactState, &ReadSet) -> Result<Lookup<T>>,
    ) -> Result<(T, ReadSet)> {
        let state = self.database.durable_transactions()?.clone();
        let mut admission = Admission::read(&self.database.options.memory)?;
        read_until(state.head(), &self.database.buffers, &mut admission, first, |set| query(&state, set)).await
    }

    /// `None` is a miss in the applied prefix, not an answer: the request goes on to its decision. An append then settles
    /// it, since the log takes it only right after the prefix. A decision that appends nothing answers only through
    /// [`WriterCore::answer_decided`].
    async fn retry_receipt(
        &self, request: &GuardedWrite, scope: Option<WriteAuthority<'_>>, prepared: Option<&Prefetched>,
    ) -> Result<Option<Recorded<rtdb_tx::transact::RetryVerdict>>> {
        self.admit_retry(request).await?;
        let namespace = scope.map(|scope| scope.receipt_namespace);
        let applied = self.database.applied_prefix()?;
        let state = self.database.durable_transactions().map_err(Anomaly::with_prior_use_unknown)?;
        // A failed lookup says nothing of what an earlier send of the key decided. Only a guard-only request has no such send.
        let validates_only = request.validates_only();
        let lookup_error = |error: Anomaly| if validates_only { error } else { error.with_prior_use_unknown() };
        if let (Some(prepared), Some(writer)) = (prepared, self.database.seat.phase.writer())
            && plan_step::retry_ledger_matches(
                writer.pipeline.generation() == prepared.mark.generation,
                std::ptr::eq(state, writer.pipeline.durable()),
                prepared.durable.cut() == state.cut(),
            )
            && let Lookup::Found(verdict) = state.retry_receipt(&prepared.durable, request, namespace).map_err(lookup_error)?
        {
            return Ok(verdict.map(|verdict| Recorded::at(applied, verdict)));
        }
        let state = state.clone();
        let request = request.clone();
        let buffers = Arc::clone(&self.database.buffers);
        let mut admission = Admission::read(&self.database.options.memory).map_err(lookup_error)?;
        Box::pin(decisions::read_task(async move {
            read_until(state.head(), &buffers, &mut admission, BTreeSet::new(),
                |reads| state.retry_receipt(reads, &request, namespace)).await
                .map(|(receipt, _)| receipt.map(|verdict| Recorded::at(applied, verdict)))
        })).await.map_err(lookup_error)
    }

    async fn admit_retry(&self, request: &GuardedWrite) -> Result<()> {
        self.database.require_locally_clear().map_err(Anomaly::with_prior_use_unknown)?;
        if self.database.seat.phase.prefix().is_none() {
            return Err(no_writer().with_prior_use_unknown());
        }
        // A guard-only request records nothing, so its miss keeps the ordinary read of a withdrawn prefix.
        if !request.validates_only() {
            self.database.require_unsucceeded_prefix().await.map_err(Anomaly::with_prior_use_unknown)?;
        }
        Ok(())
    }

    async fn write_witness(&self, request: &GuardedWrite) -> Result<Option<rtdb_log::Witnessed>> {
        let Some(writer) = self.database.seat.phase.writer() else {
            if request.validates_only() {
                return Ok(None);
            }
            return Err(no_writer());
        };
        writer.keeper_time.witness().await.map(Some)
    }
}

/// The generation of each of `models` that has a lifecycle row in `stored`. `model_of` answers the model row of a generation.
fn generations_of(
    stored: &ReadSet, table: &TableRef, models: &BTreeSet<rtdb_value::id::Iid>,
    model_of: impl Fn(&RouterGenerationId) -> Result<rtdb_value::id::Iid>,
) -> Result<BTreeMap<rtdb_value::id::Iid, RouterGeneration>> {
    let mut found = BTreeMap::new();
    for (_, events) in stored.range(table, &[], &[])? {
        let Some(rtdb_format::event::StoredOperation::Put(cells)) = events.first().map(|event| &event.operation) else { continue };
        let generation = decode_generation(cells)?;
        let model = model_of(generation.id())?;
        if models.contains(&model) { found.insert(model, generation); }
    }
    Ok(found)
}

impl Writes<'_> {
    async fn retire_erased_routers(
        &mut self, erased_at: Version, models: BTreeSet<rtdb_value::id::Iid>,
    ) -> Result<BTreeSet<RouterRetirement>> {
        self.database.refresh_for_write().await?;
        let authority = self.database.settled_prefix()?.authority;
        self.database.flush_writer().log_punctures(authority).await?;
        self.database.erasure_work().refresh_ledgers_now().await?;
        let head = self.database.applied_head()?;
        let model_table = router_models_table();
        let table = router_generations_table();
        let mut admission = self.database.write_view().reserve_unpublished([&table].into_iter(), 0, Throttle::Never)?;
        let keys = BTreeSet::from([ReadKey::Range { table: table.clone(), lo: Vec::new(), hi: Vec::new() }]);
        let stored = prefetch(&head, &self.database.buffers, &keys, head.cut(), &mut admission).await?;
        let relevant = generations_of(&stored, &table, &models, |id| Ok(head.snapshot().iids(&model_table).of(&router_row_id(id)?)))?;
        drop((stored, admission));
        if !desk_step::models_found(relevant.len(), models.len()) {
            return Err(Anomaly::from_code(rtdb_index::errors::SECTION_MISSING, "The erase names a model with no lifecycle row"));
        }
        let mut retired = BTreeSet::new();
        for (model, generation) in relevant {
            let retired_at = match generation.state() {
                RouterGenerationState::Retired { retired_at } if desk_step::retirement_stands(retired_at.0, erased_at.0) => {
                    self.require_router_purge(erased_at, model).await?;
                    retired_at
                }
                _ => {
                    let request = RouterCommit {
                        basis: self.database.applied_head()?.cut().basis,
                        change: RouterChange::Retire { id: generation.id().clone(), erased_at },
                    };
                    let mark = self.database.erasure_reader.require_reading()?.mark().clone();
                    Version(self.apply_router(authority.epoch.0, &mark, Request::Router(request), None).await?.basis.position())
                }
            };
            retired.insert(RouterRetirement { database: self.database.database_id(), model, retired_at });
        }
        Ok(retired)
    }

    /// Commits one router change in its order. One that erases models also writes its ledger entry and raises its mark. It never
    /// waits for room under the unpublished limit, as [`WriteView::admit_resolution`] says of a resolution.
    pub(super) async fn apply_router(
        &mut self, writer_epoch: u64, planned: &rtdb_fold_core::erasure::LedgerMark, request: Request, looked_up: Option<&Arc<OwnAnswers>>,
    ) -> Result<Receipt> {
        if let Request::Router(RouterCommit { change: RouterChange::Retire { id, erased_at }, .. }) = &request {
            let table = router_models_table();
            let model = self.database.applied_head()?.snapshot().iids(&table).of(&router_row_id(id)?);
            self.require_router_purge(*erased_at, model).await?;
        }
        let erases = matches!(&request, Request::Router(RouterCommit { change: RouterChange::Taint { .. }, .. }));
        // Every erase finishes the one before it, and its own entry and mark come before the answer.
        if erases { Box::pin(self.database.erasure_work().finish_owed_erasure()).await?; }
        let read = self.database.missed_prefix();
        let receipt = match Box::pin(self.apply_router_once(writer_epoch, planned, request, looked_up)).await {
            Ok(receipt) => receipt,
            Err(refused) => {
                let refused = self.database.refused_after_miss(read, refused).await;
                Box::pin(self.recover_after_failure()).await;
                return Err(refused);
            }
        };
        if erases { Box::pin(self.finish_applied_erase()).await?; }
        Ok(receipt)
    }

    /// Finishes the erase that this writer just applied. The erase stands whether that succeeds or not.
    async fn finish_applied_erase(&mut self) -> AfterApply<()> { Ok(self.database.erasure_work().finish_owed_erasure().await?) }

    async fn require_router_purge(&self, erased_at: Version, model: rtdb_value::id::Iid) -> Result<()> {
        use rtdb_erase_ledger::erase_ledger;
        let database = self.database.options.database;
        let domain = &self.database.options.domain;
        let store = self.database.store.as_ref();
        let (_, subjects) = erase_ledger::subjects(store, domain, database, erased_at.0).await?;
        let unlogged = erase_ledger::unlogged_punctures(store, domain, database, erase_ledger::LoggingDatabase(database)).await?;
        let subject_present = subjects.versions_of(&router_models_table()).is_some_and(|models| models.contains_key(&model));
        if !plan_step::router_purge_settled(subject_present, unlogged.contains(erased_at.0)) {
            return Err(Anomaly::from_code(rtdb_index::errors::STAGED_INDEX_UNCOVERED, "The erase has not settled the router's stored model"));
        }
        Ok(())
    }

    async fn apply_router_once(
        &mut self, writer_epoch: u64, planned: &rtdb_fold_core::erasure::LedgerMark, kernel: Request, looked_up: Option<&Arc<OwnAnswers>>,
    ) -> Result<Receipt> {
        self.database.refresh_for_write().await?;
        self.database.write_view().require_adapter_epoch(writer_epoch)?;
        self.database.erasure_work().hold_family_closure().await?;
        let view = self.database.write_view();
        let erases = matches!(&kernel, Request::Router(RouterCommit { change: RouterChange::Taint { .. }, .. }));
        if !erases { view.require_available_for_admission()?; }
        let (key, scope_table) = router_order(&kernel)?;
        let family_mask_read = self.database.family_hold_mask_read()?;
        self.database.require_admitted(kernel.kind())?;
        let admission = admit_router(&view, &kernel, erases)?;
        let authority = self.database.settled_prefix()?.authority;
        let writer = self.database.seat.phase.writer().ok_or_else(no_writer)?;
        let witnessed = writer.keeper_time.witness().await?;
        let census_moment = self.database.census_moment_at(witnessed.upper())?;
        let stream = self.database.require_prefix()?.stream;
        let writer = self.database.seat.phase.writer_mut().ok_or_else(no_writer)?;
        let grant = writer.grant_witnessed(stream, &witnessed, census_moment, rtdb_tx::time_window::TimeWindow::OPEN)?;
        let (head, reads) = writer.pipeline.read_keys_for(&kernel, None)?;
        let frame = grant.frame().with_census_moment(census_moment.max(writer.pipeline.meta().census_fold().moment_time()))
            .with_witnessed_upper(witnessed.upper());
        let claims = VerifiedClaims::default();
        let context = rtdb_tx::decide::DecisionContext::for_kernel(frame, witnessed.lower(), Timestamp::MIN, &claims);
        let resident = resident_router_head(&head, scope_table.as_ref(), looked_up).await?;
        let (decision, admission) = resolve_prefetched(
            &writer.pipeline, resident.clone(), &self.database.buffers, reads, admission,
            &kernel, context, Some(&resident),
        ).await?;
        let write = match stage_ordered(writer, decision, grant, authority, stream, family_mask_read)?.holding(admission) {
            Planned::Answer(unsent) => return unsent.answer(self.database).await.map(Answer::into_receipt),
            Planned::Append(write) => write,
            Planned::Rehearsed(_) => return Err(order_error("A router order was only rehearsed")),
        };
        let position = write.at;
        self.database.write_view().require_adapter_epoch(writer_epoch)?;
        self.require_router_not_overtaken(erases, planned).await?;
        let receipts = self.commit_one(authority, write).await?;
        submission::applied_receipt(&key.key, position, receipts).map(Answer::into_receipt)
    }

    /// Refuses a router whose plan an erase has overtaken since. A later erase makes no model worth keeping.
    async fn require_router_not_overtaken(&self, erases: bool, planned: &rtdb_fold_core::erasure::LedgerMark) -> Result<()> {
        let descent = self.database.require_prefix()?.transactions.head().meta.descent();
        let overtaken = if erases { false } else { self.database.ledger_overtaken(descent, planned).await? };
        if plan_step::router_overtaken_refused(erases, overtaken) {
            return Err(rtdb_erase_ledger::erase_ledger::overtaken_refusal());
        }
        Ok(())
    }

    /// Resolves and applies one local transaction in the serial order, as the pipeline's own transactions are.
    pub(super) async fn transact(&mut self, request: &GuardedWrite) -> Result<Receipt> {
        self.database.apply_serial_transaction(request, TransactionOrder::Local, rtdb_tx_contract::premises::FreshPremises::NONE).await.map(|resolved| resolved.into_receipt())
    }

    /// Withdraws the writer: the seat stays opened and vacant.
    pub(super) fn withdraw_writer(&mut self) {
        self.database.seat.phase.withdraw();
        self.database.recovery_watch.over();
        self.database.space_watch.over();
    }
}

impl WriteView<'_> {
    pub fn write_features(&self) -> &'static [&'static str] {
        FEATURES
    }

    pub(super) fn burst_capacity(&self) -> usize {
        let default = rtdb_log::append_capacity::DEFAULT_BURST_CAPACITY.get();
        let configured = self.database.db_log.seat().and_then(|seat| seat.log.append_capacity())
            .map_or(default, |capacity| capacity.burst_capacity().get());
        let cap = desk_step::append_records(logkeeper_contract::MAX_APPEND_RECORDS, rtdb_log::seal_pack::MAX_RECORDS as usize);
        plan_step::adaptive_burst_capacity(configured, default, MAX_ADAPTIVE_GROUP_SIZE, cap)
    }

    pub(super) fn new_pipeline(&self) -> Result<SpeculativeHead> {
        self.pipeline_from(self.database.require_prefix()?)
    }

    /// A pipeline whose durable state is `state` captured at its own head, with nothing in flight.
    pub(super) fn pipeline_from(&self, state: &super::Committed) -> Result<SpeculativeHead> {
        let durable = TransactState::captured(state)?.with_legal_erasure_bound(self.database.options.legal_erasure_bound);
        let depth = duty_step::batches_in_flight(self.database.db_log.seat().and_then(|seat| seat.log.append_capacity())
            .map(|capacity| capacity.pipeline_depth().get()));
        let erasures = Arc::clone(self.database.erasure_reader.require_reading()?.erasures());
        let mut pipeline = SpeculativeHead::new(
            durable, erasures, self.burst_capacity().saturating_mul(depth), self.database.store.keys().entropy().as_ref(),
        )?;
        if let (Some(seat), Some(objects)) = (self.database.db_log.seat(), &self.database.options.row_deadline_store) {
            pipeline = pipeline.with_deadline_index(seat.log.clone(), objects.clone());
        }
        Ok(pipeline)
    }

    /// The authority to append records. Its [`Authority::prepare`] asks the seat's admission for each of them.
    pub(super) fn append_authority(&self, epoch: WriterEpoch) -> Result<Authority> {
        let writer_epoch = self.database.authority()?;
        if !writer_w32_step::has_epoch(writer_epoch.epoch.0, epoch.0) {
            return Err(no_writer());
        }
        let writer = self.database.seat.phase.writer().ok_or_else(no_writer)?;
        Ok(Authority {
            db_log: self.database.db_log.clone(),
            admission: self.database.admission(),
            leave: self.database.write_state.leave.clone(),
            hold_gate: writer.hold_gate.clone(),
            row_deadline_store: self.database.options.row_deadline_store.clone(),
            owner_interests: None,
            restore: self.database.applied_head()?.meta.newest_incarnation(),
            memory: Arc::clone(&self.database.options.memory),
            due_reporter: self.database.options.due_reporter.clone(),
            row_expiry: self.database.row_expiry.clone(),
            wall: Arc::clone(&self.database.options.wall),
            writer_epoch,
            next: next(writer.acknowledged)?,
            stream: self.database.require_prefix()?.stream,
            budget: self.log_budget()?,
            erasures_past_limit: self.database.kept_evidence.erasures_past_limit().clone(),
            wal_schemas: Arc::clone(self.database.require_prefix()?.wal_schemas()),
            wal_emitted: Arc::clone(self.database.require_prefix()?.wal_emitted()),
            runtime: Arc::clone(&self.database.options.monotonic),
            #[cfg(test)]
            preparations: Arc::clone(&self.database.write_state.preparations),
        })
    }
}

impl Writes<'_> {
    /// Seats a writer that acknowledges exactly the head `serving` claimed and replayed. The first writer of a seat takes
    /// it from the same token as one that recovers. Lean `RTDB.System.Multi.SuccessionTokens.own_head_serves`.
    pub(in crate::pipeline) fn install_writer(
        &mut self, writer_epoch: AppendAuthority, serving: Serving, census_fence: Timestamp,
    ) -> Result<()> {
        let state = self.database.require_prefix()?;
        let head = Lsn(serving.head());
        let pipeline = self.database.write_view().new_pipeline()?;
        let (decided, next) = recovery::resume_position(state.stream, head, Version(pipeline.decided_through()))?;
        let sequencer = sequencer::home(decided);
        let seat = self.database.db_log.seat().ok_or_else(no_writer)?;
        let writer = Speculation {
            writer_epoch,
            pipeline,
            keeper_time: rtdb_log::KeeperTime::seated(&seat),
            census_fence,
            idle_since: self.database.options.monotonic.now(),
            answered: self.database.options.monotonic.now(),
            hold_gate: self.database.family_hold_gate(self.database.options.database, writer_epoch.epoch.0, head)?,
            next,
            sequencer,
            acknowledged: head,
            outgrown_text: super::outgrown_text::OutgrownText::default(),
        };
        let seat = &mut self.database.seat;
        seat.phase.occupy(writer, serving, &mut seat.epochs)
    }

    pub async fn tx_status(&mut self, key: &rtdb_domain::retry_identity::RetryIdentity) -> Result<Receipt> {
        self.tx_status_in(key, None).await
    }

    pub(super) async fn anchored_receipt(
        &mut self, key: &rtdb_domain::retry_identity::RetryIdentity, namespace: Option<[u8; 32]>, anchor: rtdb_value::id::Place, wanted: rtdb_tx_contract::receipt::ReceiptMatch,
    ) -> Result<Receipt> {
        self.base_anchored_receipt(AnchoredReceipt { key, namespace, anchor, wanted }).await
    }

    async fn base_anchored_receipt(&mut self, query: AnchoredReceipt<'_>) -> Result<Receipt> {
        let AnchoredReceipt { key, namespace, anchor, wanted } = query;
        if anchor.is_home() && matches!(wanted, rtdb_tx_contract::receipt::ReceiptMatch::Key) {
            return self.tx_status_in(key, namespace.map(WriteAuthority::all_labels)).await;
        }
        let current = self.database.refresh_receipts().await.map_err(Anomaly::with_prior_use_unknown)?;
        if self.database.write_view().is_deciding(namespace, key) { return Err(crate::speculation::pending_error()); }
        // Only a live key needs the point read. A failed refresh cannot certify even expiry.
        let applied = self.database.applied_prefix()?;
        let found = self.database.write_view()
            .durable_lookup(BTreeSet::new(), |state, set| state.anchored_tx_status(set, key, namespace, anchor, wanted)).await
            .map(|(receipt, _)| receipt);
        let receipt = Recorded::at(applied, found).answer(&current)?.map_err(unread_status)?;
        Ok(self.tell(receipt).await?)
    }

    /// The receipt as a status may report it. One that names an erase waits until the erase reached its descendants: a
    /// writer that stopped between the commit and the mark left that undone.
    async fn tell(&mut self, receipt: Receipt) -> AfterApply<Receipt> {
        if !self.database.write_view().tells_of_own_erase(&receipt) { return Ok(receipt); }
        if self.database.authority().is_ok() {
            self.database.erasure_work().finish_owed_erasure().await?;
        }
        self.database.erasure().require_told(receipt.basis.position()).await?;
        Ok(receipt)
    }

    pub async fn tx_status_scoped(
        &mut self,
        key: &rtdb_domain::retry_identity::RetryIdentity,
        scope: WriteAuthority<'_>,
    ) -> Result<Receipt> {
        self.tx_status_in(key, Some(scope)).await
    }

    async fn tx_status_in(
        &mut self,
        key: &rtdb_domain::retry_identity::RetryIdentity,
        scope: Option<WriteAuthority<'_>>,
    ) -> Result<Receipt> {
        let current = self.database.refresh_receipts().await.map_err(Anomaly::with_prior_use_unknown)?;
        let receipt = self.database.write_view().current_tx_status(key, scope).await?.answer(&current)?.map_err(unread_status)?;
        let receipt = self.tell(receipt).await?;
        // The write stands, whatever stops its projection.
        self.database.write_view().project_receipt(receipt, scope).await
            .map(rtdb_tx::ledger::ProjectedReceipt::into_receipt).map_err(Anomaly::with_prior_use_unknown)
    }

    pub(super) fn note_flush_pressure(&mut self) {
        if self.database.note_log_pressure() {
            self.database.applied.send_modify(|_| {});
            self.database.notify_progress();
        }
    }

    /// Settles what the writer left pending and withdraws it. The control plane ends the writer epoch afterwards; this
    /// database appends nothing more under it.
    pub async fn shutdown_writer(&mut self) -> Result<()> {
        let result = self.settle_on_exit().await;
        self.withdraw_writer();
        result
    }

    pub(super) async fn settle_on_exit(&mut self) -> Result<()> {
        if self.database.authority().is_err() { return Ok(()); }
        self.database.erasure_work().finish_owed_erasure().await
    }

    fn published_witnessed_lo(&self) -> Result<Option<Timestamp>> {
        if self.database.withheld_root().is_some() { return Ok(None); }
        let Some(catalog) = self.database.require_prefix()?.delta_base() else {
            return Ok(None);
        };
        let head_codec = self.database.options.head_extension;
        Ok(catalog
            .head_image_with(head_codec, &head_codec.inventory()?)?
            .and_then(|head| head.witnessed_lo()))
    }

    fn committed_reaches(&self, horizon: Timestamp) -> Result<bool> {
        let lo = self.database.require_prefix()?.transactions.head().meta.witnessed_lo();
        Ok(reaches_horizon(lo.map(|lo| lo.0), horizon.0))
    }

    fn published_reaches(&self, horizon: Timestamp) -> Result<bool> {
        Ok(reaches_horizon(self.published_witnessed_lo()?.map(|lo| lo.0), horizon.0))
    }

    /// Flushes every live row and publishes a root at the head.
    async fn publish_head(&mut self, epoch: AppendAuthority) -> Result<Lsn> {
        let mut flush = self.database.settled_flush(epoch)?;
        flush.flush_down(epoch).await?;
        flush.publish_current_root(epoch).await
    }

    /// Asks the keepers for the time, and refuses where another writer took the seat before they answered.
    async fn sample_under(&mut self, epoch: AppendAuthority) -> Result<rtdb_log::segment_log::IdleTimeSample> {
        let sample = self.database.db_log.sample_idle_time().await?;
        self.database.require_settled_epoch(epoch)?;
        Ok(sample)
    }

    /// The latest time that the committed head witnesses.
    fn head_floor(&self) -> Result<Timestamp> {
        let head = self.database.require_prefix()?.transactions.head();
        Ok(head.meta.witnessed_lo().unwrap_or(Timestamp::MIN).max(head.cut().system_time))
    }

    /// Appends a Beacon that witnesses a time above `floor` and answers its version, or `None` where a clock bound that
    /// was raised meanwhile superseded the sample.
    async fn append_idle_beacon(
        &mut self, epoch: AppendAuthority, sample: rtdb_log::segment_log::IdleTimeSample, floor: Timestamp,
    ) -> Result<Option<Version>> {
        let mut write = self.reserve_control(epoch, Record::Beacon)?;
        let at = write.version;
        write.idle_time = Some(sample.with_min_strict_floor(floor));
        match self.commit_one(epoch, write).await {
            Ok(_) => {}
            Err(error) if error.code == rtdb_log::errors::IDLE_BEACON_SUPERSEDED => return Ok(None),
            Err(error) => return Err(error),
        }
        self.database.seat.phase.writer_mut().ok_or_else(no_writer)?.idle_since = self.database.options.monotonic.now();
        Ok(Some(at))
    }

    async fn ensure_horizon_published(
        &mut self,
        epoch: AppendAuthority,
        horizon: Timestamp,
    ) -> Result<Option<ReceiptWitness>> {
        if !self.committed_reaches(horizon)? { return Ok(None); }
        if self.published_reaches(horizon)? { return Ok(Some(ReceiptWitness::NotDue)); }
        let published_at = self.publish_head(epoch).await?;
        let at = self.database.require_prefix()?.stream.version(published_at)?;
        Ok(Some(if self.published_reaches(horizon)? { ReceiptWitness::Advanced(at) } else { ReceiptWitness::RetrySoon }))
    }

    /// Whether a reader at `after` that waits for `through` needs one more record on the head.
    fn asks_owner_time(&self, after: Version, through: Version) -> Result<bool> {
        let state = self.database.require_prefix()?;
        Ok(asks_owner_time(after.0, state.stream.version(state.head)?.0, through.0))
    }

    async fn advance_idle_owner_time(&mut self, after: Version, through: Version) -> Result<Option<IdleMark>> {
        self.database.refresh_for_write().await?;
        let epoch = self.database.settled_prefix()?.authority;
        if !self.asks_owner_time(after, through)? { return Ok(None); }
        let writer = self.database.seat.phase.writer().ok_or_else(no_writer)?;
        const IDLE_INTERVAL: std::time::Duration = std::time::Duration::from_secs(1);
        if self.database.options.monotonic.now() - writer.idle_since < IDLE_INTERVAL {
            return Ok(None);
        }
        let sample = self.sample_under(epoch).await?;
        if !self.asks_owner_time(after, through)? { return Ok(None); }
        let floor = self.head_floor()?;
        let projection = self.database.db_log.project_idle_beacon(&sample)?;
        if !moves_witness(floor.0, projection.lower.0) { return Ok(None); }
        let Some(at) = self.append_idle_beacon(epoch, sample, floor).await? else { return Ok(None) };

        // Declared loss starts at a checkpoint even if no keeper can supply the committed log tail.
        self.publish_head(epoch).await?;
        let committed_lo = self.database.require_prefix()?.transactions.head().meta.witnessed_lo();
        Ok(committed_lo.filter(|lo| *lo > floor).map(|time| IdleMark { at, time }))
    }

    async fn advance_receipt_witness(&mut self, horizon: Timestamp) -> Result<ReceiptWitness> {
        self.database.refresh_for_write().await?;
        let epoch = self.database.settled_prefix()?.authority;
        if let Some(outcome) = self.ensure_horizon_published(epoch, horizon).await? {
            return Ok(outcome);
        }
        let sample = self.sample_under(epoch).await?;
        if let Some(outcome) = self.ensure_horizon_published(epoch, horizon).await? {
            return Ok(outcome);
        }
        let floor = self.head_floor()?;
        let projection = self.database.db_log.project_idle_beacon(&sample)?;
        match horizon_step(horizon.0, floor.0, projection.lower.0, projection.upper.0) {
            HorizonStep::Append => {}
            HorizonStep::RetrySoon => return Ok(ReceiptWitness::RetrySoon),
            HorizonStep::NotDue => return Ok(ReceiptWitness::NotDue),
        }
        let Some(at) = self.append_idle_beacon(epoch, sample, floor).await? else { return Ok(ReceiptWitness::RetrySoon) };
        self.publish_head(epoch).await?;
        let (committed_ok, published_ok) = (self.committed_reaches(horizon)?, self.published_reaches(horizon)?);
        Ok(if plan_step::horizon_visible(committed_ok, published_ok) { ReceiptWitness::Advanced(at) } else { ReceiptWitness::RetrySoon })
    }

    pub(super) async fn append_genesis(
        &mut self, writer_epoch: AppendAuthority, genesis: rtdb_tx::log_entry::GenesisAppend,
    ) -> Result<()> {
        let inherited = if matches!(genesis, rtdb_tx::log_entry::GenesisAppend::Forked { .. }) {
            self.database.require_prefix()?.transactions.head().meta.inherited_birth_admission()?
        } else {
            None
        };
        let at = self.database.seat.phase.writer().ok_or_else(no_writer)?.next;
        let census = self.database.persist_birth_census(writer_epoch, at).await?;
        let mut sections = Vec::new();
        if let Some(admission) = inherited {
            sections.push(rtdb_value::schema::Framed::encode(&admission)?);
        }
        if let Some(birth) = &census {
            sections.push(birth.section.clone());
        }
        let sections = RecordSections::plain(rtdb_history::Entry::new(sections)?)?;
        let mut write = self.reserve_control(writer_epoch, Record::Beacon)?;
        write.carry(sections);
        write.genesis = Some(genesis);
        self.commit_one(writer_epoch, write).await?;
        if let Some(birth) = &census {
            self.database.claim_birth_census(at, birth).await?;
        }
        Ok(())
    }

    pub(super) async fn append_sections(
        &mut self, writer_epoch: AppendAuthority, sections: rtdb_history::Entry,
    ) -> Result<()> {
        let sections = RecordSections::plain(sections)?;
        // A decision inside a burst can owe a record of its own (`require_live_publication_time`). Refused here, it takes
        // no position and leaves the writes in flight to land.
        self.database.require_settled_epoch(writer_epoch)?;
        let mut write = self.reserve_control(writer_epoch, Record::Beacon)?;
        write.carry(sections);
        self.commit_one(writer_epoch, write).await.map(drop)
    }

    /// [`Self::append_sections`] for a record that no witness may carry from `before` on. It is refused `SHARD_LATE` unsent
    /// once the newest witness reaches `before`.
    pub(super) async fn append_sections_before(
        &mut self, writer_epoch: AppendAuthority, sections: rtdb_history::Entry, before: Timestamp,
    ) -> Result<()> {
        let sections = RecordSections::plain(sections)?;
        self.database.require_settled_epoch(writer_epoch)?;
        let mut write = self.reserve_control(writer_epoch, Record::Beacon)?;
        write.carry(sections);
        write.admit_before = Some(before);
        self.commit_one(writer_epoch, write).await.map(drop)
    }

    pub(super) async fn order_cursor_pin(
        &mut self, writer_epoch: AppendAuthority, pin: rtdb_fold_persisted::sections::HistoryPin, before: Timestamp,
    ) -> Result<Version> {
        let meta = self.database.head_under_next_witness()?;
        if let Some(enrollment) = pin.original_at {
            let held = meta.pin(&pin.name)
                .filter(|held| held.at == Some(enrollment.0)
                    && held.cursor_started == pin.cursor_started.map(Timestamp)
                    && held.expires == Timestamp(pin.expires))
                .ok_or_else(|| Anomaly::from_code(rtdb_fold_persisted::errors::CUT_RETIRED, "The cursor pin has lapsed"))?;
            if pin.after.is_some_and(|requested| held.covers_acknowledgement(requested)) {
                return Ok(enrollment);
            }
        }
        let at = self.database.seat.phase.writer().ok_or_else(no_writer)?.next;
        let version = self.database.require_prefix()?.stream.version(at)?;
        let section = rtdb_value::schema::Framed::encode(&pin)?;
        meta.fold_control(&section, version.0)?;
        let sections = RecordSections::plain(rtdb_history::Entry::new(vec![section])?)?;
        let mut write = self.reserve_control(writer_epoch, Record::Beacon)?;
        write.carry(sections);
        write.admit_before = Some(before);
        self.commit_one(writer_epoch, write).await?;
        Ok(enrolled_at(&pin, version))
    }

    pub(super) async fn append_lineage_mask(
        &mut self, writer_epoch: AppendAuthority, sections: rtdb_history::Entry,
        removals: rtdb_row_deadlines::RowRemovals, masked: row_deadlines::MaskedPlaces,
    ) -> Result<()> {
        let sections = RecordSections::plain(sections)?;
        let mut write = self.reserve_control(writer_epoch, Record::Beacon)?;
        write.carry(sections);
        write.head_removals = removals;
        write.masked = masked;
        self.commit_one(writer_epoch, write).await.map(drop)
    }

    /// Appends a per-family [`rtdb_history::admission::SchemaAdmitted`] section for every family whose
    /// admitted schema differs from this build's write schema (Pass B §3.3, TB-25).
    pub(super) async fn admit_schemas(&mut self, writer_epoch: AppendAuthority) -> Result<()> {
        let inventory = rtdb_fold_persisted::catalog::roots::base_inventory();
        let Some(admission) = self.database.require_prefix()?.transactions.head().meta.admitted_schemas().admissions(&inventory)? else {
            return Ok(());
        };
        let sections = rtdb_history::Entry::new(vec![
            rtdb_value::schema::Framed::encode(&admission)?,
        ])?;
        self.append_sections(writer_epoch, sections).await
    }

    pub(super) async fn admit_revocation_schemas(&mut self, writer_epoch: AppendAuthority) -> Result<()> {
        use rtdb_fold_persisted::history::PrincipalRevocationCheckpoint;
        use rtdb_value::schema::Schema;

        if self.database.options.principal_revocations.is_none() { return Ok(()); }
        let inventory = rtdb_fold_persisted::catalog::roots::base_inventory();
        let admission = self.database.require_prefix()?.transactions.head().meta.admitted_schemas()
            .lazy_admissions_for(&inventory, |family| family == PrincipalRevocationCheckpoint::NAME)?;
        if let Some(admission) = admission {
            self.append_sections(writer_epoch, rtdb_history::Entry::single(&admission)?).await?;
        }
        Ok(())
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
        rewind: Option<rtdb_row_deadlines::RestoredDeadlines>,
    ) -> Result<Option<rtdb_frame_evidence::frame_header::RestoredRecordOpening>> {
        Box::pin(async move {
            let sections = RecordSections::plain(sections)?;
            let mut write = self.reserve_control(writer_epoch, Record::Beacon)?;
            write.carry(sections);
            write.rewind = rewind.map(Arc::new);
            self.land(writer_epoch, vec![write]).await.map(|(_, restore_opening)| restore_opening)
        }).await
    }

    fn reserve_control(&mut self, writer_epoch: AppendAuthority, record: Record) -> Result<Append> {
        self.database.authority()?;
        if matches!(record, Record::Extension(_)) {
            return Err(rtdb_format::log_record::extension_unsupported());
        }
        let writer = self.database.seat.phase.writer_mut().ok_or_else(no_writer)?;
        let at = writer.reserve()?;
        writer.pipeline.next_generation();
        let version = self.database.require_prefix()?.stream.version(at)?;
        Ok(Append::undecided(version, at, writer_epoch.epoch, record))
    }

    /// A drop that the log refused. A head that moved under it withdraws the writer too.
    pub(super) fn drop_refused(&mut self, error: SegmentLogError) -> Anomaly {
        if plan_step::should_withdraw_on_drop_refusal(recovery::ends_writer(&error), matches!(error, SegmentLogError::Conflict { .. })) {
            self.withdraw_writer();
        }
        super::segment_log_error(error)
    }

    /// Appends consecutive section entries as one acknowledged group and reports the position of the last. It refuses a
    /// file record and a root record, which only [`Self::append_files`] and [`Self::append_root_record`] append.
    pub(super) async fn append_section_group(
        &mut self, writer_epoch: AppendAuthority, entries: Vec<rtdb_history::Entry>,
    ) -> Result<Lsn> {
        let entries = entries.into_iter().map(RecordSections::plain).collect::<Result<Vec<_>>>()?;
        self.append_entries(writer_epoch, entries).await
    }

    /// Appends file records as one acknowledged group and reports the position of the last. Every object they name was
    /// stored when the claim over them was last asked, and the claim then had the commit margin left. The claim must be this
    /// writer's own, and its deadline is the records' last admission time, which the keepers judge too. A deadline that passes
    /// before they take the records is answered as a claim that is too short: the caller uploads again.
    pub(super) async fn append_files(
        &mut self, writer_epoch: AppendAuthority, files: PublishableNow<FileRecords>,
    ) -> Result<Lsn> {
        let files = RecordSections::files(files, self.database.db_log.database_id(), writer_epoch.epoch)?;
        self.append_entries(writer_epoch, files).await.map_err(|error| {
            if error.code != crate::errors::SHARD_LATE { return error; }
            Anomaly::from_code(crate::errors::ROOT_OVERTAKEN, "The claim on the published files ended before their records were ordered")
        })
    }

    /// Appends the record of a stored root and reports its position, or `None` where the claim on its object could end
    /// within the commit margin, or ended before the record was ordered. The applied prefix admits it first as a replay of the log will, so a root it would refuse
    /// is refused before the append. This derives the root's image a second time per root, which can take long, so the
    /// claim is asked after it.
    pub(super) async fn append_root_record(
        &mut self, writer_epoch: AppendAuthority, root: Stored<rtdb_catalog::publish::RootPublish>,
    ) -> Result<Option<Lsn>> {
        self.database.require_settled_epoch(writer_epoch)?;
        let next = self.database.seat.phase.writer().ok_or_else(no_writer)?.next;
        let admitted = self.database.require_prefix()?.admit_publication(next, root.named().clone()).await?;
        let Some(ready) = self.database.flush_read().publishable(root).await? else { return Ok(None) };
        let next = self.database.seat.phase.writer().ok_or_else(no_writer)?.next;
        let record = RecordSections::root(admitted, ready, next, self.database.db_log.database_id(), writer_epoch.epoch)?;
        match self.append_entries(writer_epoch, vec![record]).await {
            Err(error) if error.code == crate::errors::SHARD_LATE => Ok(None),
            appended => appended.map(Some),
        }
    }

    /// No entry is sent once a keeper has shown the end of its claim past, and no keeper takes one from then on.
    async fn append_entries(
        &mut self, writer_epoch: AppendAuthority, entries: Vec<RecordSections>,
    ) -> Result<Lsn> {
        self.database.require_settled_epoch(writer_epoch)?;
        let mut writes = Vec::with_capacity(entries.len());
        for sections in entries {
            let mut write = self.reserve_control(writer_epoch, Record::Beacon)?;
            write.carry(sections);
            writes.push(write);
        }
        self.commit_reserved(writer_epoch, writes).await
    }

    /// Commits a group of control records and reports the position of the last.
    async fn commit_reserved(&mut self, writer_epoch: AppendAuthority, writes: Vec<Append>) -> Result<Lsn> {
        let last = writes.last().map(|write| write.at).ok_or_else(no_writer)?;
        self.commit_group(writer_epoch, writes).await?;
        Ok(last)
    }

    /// Appends consecutive control records as one acknowledged group and reports the position of the last.
    pub(super) async fn append_group(&mut self, writer_epoch: AppendAuthority, records: Vec<Record>) -> Result<Lsn> {
        if records.iter().any(|record| matches!(record, Record::Extension(_))) {
            return Err(rtdb_format::log_record::extension_unsupported());
        }
        let mut writes = Vec::with_capacity(records.len());
        for record in records {
            writes.push(self.reserve_control(writer_epoch, record)?);
        }
        self.commit_reserved(writer_epoch, writes).await
    }
}

impl WriteView<'_> {
    /// The receipt recorded under `namespace`, or its proved absence, both under the evidence `current`.
    pub(crate) async fn original_receipt(
        &self, current: &ReceiptsNow, key: &rtdb_domain::retry_identity::RetryIdentity, namespace: [u8; 32], anchor: rtdb_value::id::Place, labels: Option<&ScopeGrant>,
    ) -> Result<Option<Receipt>> {
        let Some(receipt) = self.recorded_original(current, key, namespace, anchor).await? else { return Ok(None) };
        let scope = WriteAuthority { labels, receipt_namespace: namespace };
        Ok(Some(self.project_receipt(receipt, Some(scope)).await?.into_receipt()))
    }

    /// The receipt that the history lost along `chain` recorded under `namespace` and this database inherited, or `None`
    /// when the surviving history holds none. A receipt this database cannot place on that history is refused.
    pub(crate) async fn inherited_receipt(
        &self, current: &ReceiptsNow, chain: &rtdb_log::lost_end::LossChain, key: &rtdb_domain::retry_identity::RetryIdentity,
        namespace: [u8; 32], anchor: rtdb_value::id::Place, labels: Option<&ScopeGrant>,
    ) -> Result<Option<Receipt>> {
        let unplaced = |detail| Anomaly::from_code(
            rtdb_value::error::Kind::Unavailable(rtdb_value::error::UnavailableKind::Unavailable).code(), detail,
        );
        let head = self.database.applied_head()?;
        if head.cut().basis.database_id() != chain.successor().into_bytes()
            || head.meta.succeeds_loss() != Some(chain.last_lost().into_bytes())
        {
            return Err(unplaced("This database does not continue the lost history"));
        }
        let Some(receipt) = self.recorded_original(current, key, namespace, anchor).await? else { return Ok(None) };
        if !rtdb_fold_core::ancestry::Ancestor::inherits_origin(
            head.meta.ancestors(), chain.successors(), receipt.basis.database_id(), receipt.basis.position(),
        ) {
            return Err(unplaced("The receipt under this key is not on the lost history"));
        }
        let scope = WriteAuthority { labels, receipt_namespace: namespace };
        Ok(Some(self.project_receipt(receipt, Some(scope)).await?.into_receipt()))
    }

    async fn recorded_original(
        &self, current: &ReceiptsNow, key: &rtdb_domain::retry_identity::RetryIdentity, namespace: [u8; 32], anchor: rtdb_value::id::Place,
    ) -> Result<Option<Receipt>> {
        let applied = self.database.applied_prefix()?;
        let (found, _) = self.durable_lookup(BTreeSet::new(), |state, set| state.original_receipt(set, key, namespace, anchor)).await?;
        let found = Recorded::at(applied, found).answer(current)?;
        if let Some(receipt) = &found && self.tells_of_own_erase(receipt) {
            self.database.erasure().require_told(receipt.basis.position()).await?;
        }
        Ok(found)
    }

    /// Whether the receipt says that an erase of this database's own log committed. One of a history before it was
    /// inherited through a root.
    fn tells_of_own_erase(&self, receipt: &Receipt) -> bool {
        plan_step::tells_own_erase(receipt.erasure.is_some(), receipt.basis.database_id() == self.database.options.database.into_bytes())
    }

    /// `TxStatus` from the durable summary under the principal's receipt namespace ([`inquiry::answer`]). A serving
    /// writer reports a key it is still deciding as pending. What the lookup found, a miss included, waits for its evidence.
    pub(super) async fn current_tx_status(&self, key: &rtdb_domain::retry_identity::RetryIdentity, scope: Option<WriteAuthority<'_>>) -> Result<Recorded<Result<Receipt>>> {
        let namespace = scope.map(|scope| scope.receipt_namespace);
        let applied = self.database.applied_prefix()?;
        let deciding = self.is_deciding(namespace, key);
        let found = self.durable_lookup(BTreeSet::new(), |state, set| inquiry::answer(
            deciding, state, &namespace, (set, key),
            |state, namespace, (set, key)| state.tx_status(set, key, *namespace),
            || Err(crate::speculation::pending_error()),
        )).await.map(|(receipt, _)| receipt);
        Ok(Recorded::at(applied, found))
    }

    /// Whether this serving writer is still deciding the key, at any anchor. A lookup of the durable state cannot say.
    fn is_deciding(&self, namespace: Option<[u8; 32]>, key: &rtdb_domain::retry_identity::RetryIdentity) -> bool {
        self.database.seat.phase.serving()
            .is_some_and(|writer| writer.pipeline.is_deciding(&TxKey { namespace, key: key.clone() }))
    }

    /// The answer at the version `scope` can see.
    pub(super) async fn project_answer(&self, answer: Answer, scope: Option<WriteAuthority<'_>>) -> Result<Answer> {
        if scope.and_then(|authority| authority.labels).is_none() { return Ok(answer); }
        let projected = self.project_receipt(Receipt::clone(&answer), scope).await?.into_receipt();
        Ok(answer.projected(projected.basis))
    }

    pub(super) async fn project_receipt(
        &self,
        receipt: Receipt,
        scope: Option<WriteAuthority<'_>>,
    ) -> Result<rtdb_tx::ledger::ProjectedReceipt> {
        self.project_with_labels(receipt, scope.and_then(|authority| authority.labels)).await
    }

    async fn project_with_labels(
        &self, receipt: Receipt, labels: Option<&ScopeGrant>,
    ) -> Result<rtdb_tx::ledger::ProjectedReceipt> {
        let head = self.database.durable_transactions()?.head();
        let buffers = &self.database.buffers;
        let memory = &self.database.options.memory;
        let Some(labels) = labels else {
            return rtdb_tx::ledger::ProjectedReceipt::project(head, buffers, memory, receipt, None).await;
        };
        let head = head.clone();
        let buffers = Arc::clone(buffers);
        let memory = Arc::clone(memory);
        let labels = labels.clone();
        Box::pin(decisions::read_task(async move {
            rtdb_tx::ledger::ProjectedReceipt::project(&head, &buffers, &memory, receipt, Some(&labels)).await
        })).await
    }

    /// The refusal of a request whose key holds the receipt of another one. It tells of that write, so an erase waits for
    /// its masking mark here as in a status.
    pub(super) async fn retry_conflict(&self, receipt: Receipt, scope: Option<WriteAuthority<'_>>, request: &GuardedWrite) -> Anomaly {
        use rtdb_domain::scope::ScopeFilter;

        if self.tells_of_own_erase(&receipt)
            && let Err(pending) = self.database.erasure().require_told(receipt.basis.position()).await
        {
            return pending.into();
        }

        let public = ScopeGrant::default();
        let labels = scope.and_then(|scope| scope.labels).or_else(|| match request.read_scope() {
            Some(ScopeFilter::Scoped { labels }) => Some(labels),
            Some(ScopeFilter::PublicOnly) => Some(&public),
            Some(ScopeFilter::Unrestricted) | None => None,
        });
        let projected = self.project_with_labels(receipt, labels).await;
        match projected {
            Ok(projected) => rtdb_tx::ledger::SubmitRefusal::KeyConflict { receipt: projected }.into(),
            Err(error) => error.with_prior_use_unknown(),
        }
    }

    pub(super) fn log_budget(&self) -> Result<LogBudget> {
        let state = self.database.require_prefix()?;
        Ok(LogBudget {
            byte_limit: self.database.db_log.quota_bytes(),
            retained_bytes: state.retained_bytes(),
            crowded: self.database.log_crowded(),
            evidence_has_room: self.database.evidence_has_room(),
            erasures_past_limit: self.database.kept_evidence.erasures_past_limit().get(),
        })
    }

    /// The bytes written and not yet in a flushed root: the live set, the frozen set a flush is uploading included,
    /// and what admission reserved for batches still applying. The quantity admission counts against the unpublished
    /// budget.
    pub fn unflushed_bytes(&self) -> u64 {
        self.database.write_state.unpublished.unpublished()
    }
}

impl Append {
    /// The append of `record` at `at`, which records no decision and carries nothing beside the record.
    fn undecided(version: Version, at: Lsn, epoch: WriterEpoch, record: Record) -> Self {
        Self {
            genesis: None,
            idle_time: None,
            version,
            at,
            admit_before: None,
            claim_end: None,
            witness_ceiling: None,
            decided_wall_us: None,
            family_mask_read: rtdb_fold_core::erasure::LedgerMark::empty(),
            skip_deadline_decode: false,
            decision: None,
            _admission: None,
            head_removals: Default::default(),
            rewind: None,
            automatic_expiries: BTreeMap::new(),
            interest_edits: false,
            erased_series: Default::default(),
            emptied_rows: Default::default(),
            masked: Default::default(),
            armed_expiry_micros: None,
            entry: Entry {
                epoch,
                record,
                fork: None,
                sections: Default::default(),
                witnessed: Vec::new(),
                coordinates: Default::default(),
            },
        }
    }
}

/// Installs an admitted transaction candidate and takes its grant in the same writer turn.
fn stage_ordered(
    writer: &mut Speculation, decision: SpeculationDecision, grant: super::sequencer::Grant,
    writer_epoch: AppendAuthority, stream: FrameCoordinates,
    family_mask_read: rtdb_fold_core::erasure::LedgerMark,
) -> Result<Planned> {
    let candidate = match decision {
        SpeculationDecision::Answer(receipt) => return Ok(Planned::Answer(Unsent::Judged(receipt))),
        SpeculationDecision::NotYet { retry_after } => return Err(rtdb_tx::time_window::window_pending(retry_after)),
        SpeculationDecision::NeedReads(_) => return Err(order_error("A decision asked for reads after its read rounds ended")),
        SpeculationDecision::Publication(_) => return Err(order_error("A transaction request produced a publication decision")),
        SpeculationDecision::Append(candidate) => candidate,
    };
    let version = Version(candidate.cut().basis.position());
    let next = writer.after_grant(stream, grant, version)?;
    let at = writer.next;
    let automatic_expiries = candidate.write().automatic_expiries().clone();
    let erased_series = candidate.write().erased_series().clone();
    let emptied_rows = candidate.write().emptied_rows().clone();
    let decision = writer.pipeline.stage_decided(candidate)?;
    writer.take_grant(grant, next);
    Ok(Planned::Append(Append {
        family_mask_read,
        erased_series,
        emptied_rows,
        decision: Some(decision),
        automatic_expiries,
        ..Append::undecided(version, at, writer_epoch.epoch, Record::Beacon)
    }))
}

/// Whether `write`'s append position holds the version its grant gave it on `stream`.
fn places_version(stream: FrameCoordinates, write: &Append) -> bool {
    desk_step::version_placed(stream.version(write.at).ok().map(|version| version.0), write.version.0)
}

/// Whether applying `sections` needs the fold read again. An entry whose batch does not decode asks for it as well.
fn reload_writer_fold(sections: &rtdb_history::Entry) -> bool {
    plan_step::needs_writer_fold_reload(
        sections.any_in(SectionFamily::rereads_fold),
        rtdb_tx::transact::is_trust_only_entry(sections).ok(),
    )
}

/// A write whose append may or may not have landed: its refusal is kept as the diagnostic `cause`.
fn interrupted(error: Anomaly) -> Anomaly {
    Anomaly::from_code(crate::errors::WRITE_OUTCOME_UNKNOWN, "The write outcome is unknown. Recover it with TxStatus")
        .with_context("cause", error.code.name.into())
}

pub(super) fn order_error(message: &str) -> Anomaly {
    Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, message)
}

/// The refusal of a write that the writer took and never answered.
fn outcome_unknown() -> Anomaly { interrupted(pipeline_closed()) }

/// What the caller of a request without an answer is told.
fn lost(loss: asked::Loss) -> Anomaly {
    asked::told(loss, no_writer, pipeline_closed, outcome_unknown, Anomaly::with_prior_use_unknown)
}

/// The refusal of a write before the writer compared its key.
fn uncompared(refused: Anomaly) -> Anomaly { refused.with_key(rtdb_value::error::Key::Uncompared) }

pub fn pipeline_closed() -> Anomaly {
    Anomaly::from_code(
        crate::errors::WRITE_PIPELINE_CLOSED,
        "The database write pipeline is closed",
    )
}

/// What a frame that carries no transaction folds into the writer's pipeline once its group is acknowledged: a keeper
/// witness, a control section at the frame's version, or a dedicated turn edit.
enum Anchor {
    Witnessed(Timestamp),
    Control { section: rtdb_history::Section, version: u64 },
    Reservation(ReservationRecord),
}

impl Anchor {
    fn apply(self, pipeline: &mut SpeculativeHead) -> Result<()> {
        match self {
            Self::Witnessed(lo) => pipeline.fold_witness(lo),
            Self::Control { section, version } => pipeline.fold_control(|meta| meta.fold_control(&section, version)),
            Self::Reservation(record) => pipeline.fold_control(|meta| meta.fold_reservation(&record)),
        }
    }
}

/// The anchors of a frame at `version` that changes no rows: its dedicated turn edit and its control sections (fork pins
/// and their release and materialization, history pins and their release, the history window).
fn control_anchors(record: &Record, sections: &rtdb_history::Entry, version: u64) -> Vec<Anchor> {
    use rtdb_value::schema::Schema;
    let ordering = match record {
        Record::Reservation(record) => Some(Anchor::Reservation(record.clone())),
        _ => None,
    };
    let beside_batch = sections.section(rtdb_fold_persisted::sections::TxBatch::NAME).is_some();
    let controls = sections.sections().iter()
        .filter(|section| SectionFamily::of(section.family()).is_some_and(SectionFamily::is_control))
        .filter(|section| desk_step::anchors_alone(
            section.family() == rtdb_fold_persisted::history::StagingRootEdit::NAME, beside_batch))
        .map(|section| Anchor::Control { section: section.clone(), version });
    ordering.into_iter().chain(controls).collect()
}

#[cfg(test)]
impl Writes<'_> {
    /// `request`'s reads prefetched at a [`DecisionSnapshot`] of the speculative head as it stands now, as
    /// [`WriterHandle::order`] prefetches them on its caller's task: a test stages decisions between the snapshot and the
    /// write's own decision.
    pub(super) async fn prefetch_at_snapshot(&self, request: &GuardedWrite, claims: &(dyn ClaimVerifier + Sync)) -> Result<Prefetched> {
        let writer = self.database.seat.phase.writer().ok_or_else(no_writer)?;
        let snapshot = writer.pipeline.decision_snapshot()?;
        let mut admission = Admission::read(&self.database.options.memory)?;
        let features = self.database.write_view().write_features();
        let durable = snapshot.receipt_reads(request, None, &self.database.buffers, &mut admission).await?;
        let (reads, resolved) = snapshot.prefetch(request, features, claims, None, None,
            Some(self.database.authority()?.epoch), &self.database.buffers, &mut admission, None).await?;
        Ok(Prefetched { mark: snapshot.mark, durable, reads, resolved, admission, witness: None })
    }
}

/// The request kind a transaction is admitted as, read from its decoded operations and never from a client flag
/// (pass E §141: a suspension admits exactly [`RequestKind::Erasure`]). A typed submit is the erasure kind iff
/// [`rtdb_typed_engine::submit::erases_only`] holds of its branches, the one classification pool ingress also wakes a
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
        if request.uses_erasure() { Self::Never } else { Self::Always }
    }
}

pub(super) fn transact_kind(request: &GuardedWrite) -> RequestKind {
    let Some((_, submit)) = request.adapter_submit() else { return RequestKind::Write };
    let erase_only = request.otherwise.is_empty() && rtdb_typed_engine::submit::erases_only(&submit.ops);
    if erase_only { RequestKind::Erasure } else { RequestKind::Write }
}

/// A grant that can order this transaction must allow erasure in every possible branch.
fn granted_kind(request: &GuardedWrite, erases: bool) -> Result<RequestKind> {
    if !super::grant::scope_step::grant_covers(request.uses_erasure(), erases) {
        return Err(Anomaly::from_code(crate::errors::WORKLOAD_GRANT, "The workload grant does not authorize erasure"));
    }
    Ok(transact_kind(request))
}

#[cfg(test)]
mod transact_kind_tests;
#[cfg(test)]
mod tests;

#[cfg(test)]
mod run_state_tests {
    use super::*;
    use std::time::Duration;

    #[tokio::test]
    async fn settled_prefix_excludes_recovery_unapplied_writes_and_withdrawal() {
        use crate::pipeline::seat::{Health, RecoveryCause, WriterMode};
        use crate::test_support::{Cell, DATABASE};

        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut writer = cell.writer(DATABASE, 1).await;
        let epoch = writer.settled_prefix().unwrap().authority;
        let head = writer.state().head;
        writer.seat.phase.writer_mut().unwrap().acknowledged = Lsn(head.0 + 1);
        assert_eq!(writer.settled_prefix().err().unwrap().code, crate::errors::FLUSH_UNSETTLED);
        assert!(writer.settled_flush(epoch).is_err());
        writer.seat.phase.writer_mut().unwrap().acknowledged = head;
        // The token leaves the seat while the writer recovers, and only the same token comes back.
        let serving = std::mem::replace(
            &mut writer.seat.phase.occupant_mut().unwrap().mode, WriterMode::Recovering(RecoveryCause::Other),
        );
        for cause in [RecoveryCause::Expired, RecoveryCause::Other] {
            writer.seat.phase.recover(cause);
            assert!(writer.seat.phase.prefix().is_some());
            assert!(writer.settled_prefix().is_err());
            let mut upload = None;
            start_cut(&mut writer, IdleSlot::of(&mut upload).expect("an empty slot is idle")).await;
            assert!(upload.is_none());
            let (send, reply) = oneshot::channel();
            assert!(Submission::Park(send).admit_maintenance(&writer).is_none());
            assert!(reply.await.unwrap().is_err());
            let (send, reply) = oneshot::channel();
            let job = Submission::Control(Box::new(ports::WriterControl::JobRoot(send)));
            assert!(job.admit_maintenance(&writer).is_none());
            assert!(reply.await.unwrap().unwrap().is_none());
            let (send, reply) = oneshot::channel();
            let checkpoint = Submission::AfterCut(Box::new(ports::AfterCutControl::JobCheckpoint(send)));
            assert!(checkpoint.admit_maintenance(&writer).is_none());
            assert!(reply.await.unwrap().is_err());
        }
        writer.seat.phase.occupant_mut().unwrap().mode = serving;
        assert!(writer.settled_flush(epoch).is_ok());
        writer.seat.phase.fail(|_| Health::Unavailable(None));
        assert!(!writer.settled_prefix().is_ok_and(|prefix| prefix.bytes_due()));
        let mut upload = None;
        start_cut(&mut writer, IdleSlot::of(&mut upload).expect("an empty slot is idle")).await;
        assert!(upload.is_none());
        let (send, reply) = oneshot::channel();
        assert!(Submission::Flush(send).admit_maintenance(&writer).is_none());
        assert!(reply.await.unwrap().is_err());
        assert!(Submission::Shutdown(writer.write_state.leave.ask(), oneshot::channel().0).admit_maintenance(&writer).is_some());
    }

    #[test]
    fn recovery_ship_schedule_prioritizes_unattempted_then_earliest_retry_and_prunes_stale_tail() {
        let mut schedule = RecoveryShipSchedule::default();
        let now = Tick::from_std((tokio::time::Instant::now()).into_std());
        let s1 = SegmentId(1);
        let s2 = SegmentId(2);
        let s3 = SegmentId(3);
        let candidates = [s1, s2, s3];

        // Initially unattempted s1 is selected immediately at `now`.
        assert_eq!(schedule.next_due_index(&candidates, now), Some((0, now)));

        // Fail s1 -> retried at now + 2s; unattempted s2 should now run first at `now`.
        schedule.record_outcome_if_retained(s1, true, false, now);
        assert_eq!(schedule.next_due_index(&candidates, now), Some((1, now)));

        // Settle s2, fail s3 at now + 500ms -> s1 (now + 2s) is earlier than s3 (now + 2.5s).
        schedule.record_outcome_if_retained(s2, true, true, now);
        let later = now + Duration::from_millis(500);
        schedule.record_outcome_if_retained(s3, true, false, later);
        assert_eq!(
            schedule.next_due_index(&candidates, later),
            Some((0, now + RecoveryShipSchedule::FIRST_PAUSE))
        );

        // Settle s1 -> s3 is next due.
        schedule.record_outcome_if_retained(s1, true, true, later);
        assert_eq!(
            schedule.next_due_index(&candidates, later),
            Some((2, later + RecoveryShipSchedule::FIRST_PAUSE))
        );

        // Settle s3 -> nothing left to ship.
        schedule.record_outcome_if_retained(s3, true, true, later);
        assert_eq!(schedule.next_due_index(&candidates, later), None);

        // Outcome for non-retained segment is ignored; sync_tail prunes dropped segments.
        let s4 = SegmentId(4);
        schedule.record_outcome_if_retained(s4, false, true, later);
        assert!(!schedule.shipments.contains_key(&s4));
        schedule.sync_tail(&BTreeSet::from([s2]));
        assert!(schedule.shipments.contains_key(&s2));
        assert!(!schedule.shipments.contains_key(&s1));
        assert!(!schedule.shipments.contains_key(&s3));
    }

    #[test]
    fn a_segment_that_always_fails_to_ship_waits_longer_up_to_a_bound_and_holds_up_no_other() {
        let mut schedule = RecoveryShipSchedule::default();
        let (failing, other) = (SegmentId(1), SegmentId(2));
        let mut now = Tick::from_std((tokio::time::Instant::now()).into_std());
        let mut pauses = Vec::new();
        for _ in 0..10 {
            assert!(!schedule.stalled(failing));
            schedule.record_outcome_if_retained(failing, true, false, now);
            let (_, due) = schedule.next_due_index(&[failing], now).unwrap();
            pauses.push((due - now).as_secs());
            assert_eq!(schedule.next_due_index(&[failing, other], now), Some((1, now)));
            now = due;
            if schedule.stalled(failing) { break; }
        }
        assert_eq!(pauses, [2, 4, 8, 16, 32, 64, 128, 256, 300]);
        schedule.record_outcome_if_retained(failing, true, false, now);
        assert_eq!(schedule.next_due_index(&[failing], now), Some((0, now + RecoveryShipSchedule::LONGEST_PAUSE)));
        assert!(schedule.stalled(failing), "each later failure is counted too");
        schedule.record_outcome_if_retained(failing, true, true, now);
        assert!(!schedule.stalled(failing));
    }

    #[test]
    fn cut_lifecycle_starts_idle() {
        let lifecycle = CutLifecycle::default();
        assert_eq!(lifecycle.phase(), CutPhase::Idle);
        assert!(!lifecycle.is_active());
        assert_eq!(lifecycle.bar(), CutBar::Idle);
    }

    #[test]
    fn writer_recovery_schedule_backs_off_and_resets_when_serving() {
        let mut schedule = WriterRecoverySchedule::default();
        let t0 = Tick::from_std((tokio::time::Instant::now()).into_std());

        assert_eq!(schedule.sync(false, t0), None);
        let due1 = schedule.sync(true, t0).expect("arms initial retry");
        assert_eq!(due1, t0.saturating_add(WriterRecoverySchedule::INITIAL_DELAY));
        assert_eq!(schedule.sync(true, t0 + Duration::from_millis(50)), Some(due1));

        schedule.record_attempt(true, due1);
        assert_eq!(schedule.sync(true, due1), Some(due1.saturating_add(Duration::from_millis(400))));

        let t2 = due1.saturating_add(Duration::from_millis(400));
        schedule.record_attempt(true, t2);
        assert_eq!(schedule.sync(true, t2), Some(t2.saturating_add(Duration::from_millis(800))));

        let t3 = t2.saturating_add(Duration::from_millis(800));
        schedule.record_attempt(true, t3);
        assert_eq!(schedule.sync(true, t3), Some(t3.saturating_add(Duration::from_millis(1600))));

        let t4 = t3.saturating_add(Duration::from_millis(1600));
        schedule.record_attempt(true, t4);
        assert_eq!(schedule.sync(true, t4), Some(t4.saturating_add(WriterRecoverySchedule::MAX_DELAY)));

        schedule.record_attempt(false, t4);
        assert_eq!(schedule.sync(false, t4), None);
        assert_eq!(schedule.sync(true, t4), Some(t4.saturating_add(WriterRecoverySchedule::INITIAL_DELAY)));
    }
}
