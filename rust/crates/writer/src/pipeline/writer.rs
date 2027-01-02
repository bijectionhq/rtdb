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
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod entry_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod inquiry;
mod leave;
mod maintenance_authority;
mod ports;
mod publication;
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
pub(super) mod submission;
mod submission_time;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod turns;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod upkeep_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod writer_w31_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod writer_w32_step;

use rtdb_value::error::public;
use beacon_step::{HorizonStep, asks_owner_time, has_rested, horizon_step, raises_witness, reaches_horizon};
use cut_action::{CutAction, CutEvent, CutPhase, CutSubmissionKind};
use cut_attempt::{CheckpointWork, CutIntake, checkpoint_intake};
use cut_slot::cut_phase;
use decisions::resolve_prefetched;
pub(in crate::pipeline) use decisions::fewer_rows;
use duty_step::{PageUpkeep, Swept, Told};
use maintenance_authority::MaintenancePermit;
use stages::LoggedGroup;
pub(in crate::pipeline) use stages::Unsent;
pub(in crate::pipeline) use stages::answer::{AcknowledgedEnd, Answer};
use submission::burst;
use turns::{CutBar, Gates, Turns, WriterAct, WriterEvent, WriterSource};
use record_sections::RecordSections;
use revocations::{Observation, RevocationPoll};
use route_step::Preparation;
#[cfg(test)]
use submission::{JoinedRetries, Staged, stage_batch};

use rtdb_tx_contract::transaction_api::{PHYSICAL_ERASURE, TIMED_TRANSACT, TRANSACT_REQUIRES};
use rtdb_log::errors::no_writer;
use rtdb_erase_ledger::looked_up::OwnAnswers;
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    sync::Arc,
};

use sha2::{Digest, Sha256};
use bijection_effects::Tick;
use rtdb_log::{RtdbLog, StorageRefusal};
use rtdb_storage_encoding::coord::{DatabaseId, LogId, SpeculativeGeneration, WriterEpoch};
use rtdb_keys::tokens::TokenKeyRing;
use rtdb_token_issuer::{VerifiedClaims, verify_claims_in};
use rtdb_format_keys::log_record::{ContinuingRecord as Record, reservation::{ReservationEvent, ReservationRecord}};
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
use rtdb_storage_encoding::coord::Lsn;
use {
    rtdb_domain::scope::{DecisionScope},
    rtdb_storage_encoding::coord::{Version, Cut as Basis},
    rtdb_value::{error::{Anomaly, ConflictKind, Kind, Result}, timestamp::Timestamp},
    rtdb_storage_encoding::id::TableRef,
    rtdb_budget::memory::MemoryReservation,
    rtdb_domain::claim::evidence::ClaimVerifier,
};
use tokio::{
    sync::{mpsc, oneshot, watch},
};

use futures::{FutureExt, future::BoxFuture};
use tokio_util::{sync::CancellationToken, task::AbortOnDropHandle};

use rtdb_effects::actor::{Desk, Sources, drive_exclusive};
use rtdb_unit_store::lineage::fork_fence::FenceGate;

use {rtdb_history::SectionFamily, rtdb_frame_evidence::frame_header::FrameCoordinates};
use crate::acknowledged::{self, Acknowledged};
use rtdb_value::error::AfterApply;

use rtdb_tx::request::{FamilyResolution, Request, RequestKind};
use rtdb_index::generation::{RouterGeneration, RouterGenerationId, RouterGenerationState, RouterRetirement};
use rtdb_tx::typed::routers::{RouterCalibrationCommit, RouterChange, RouterCommit};
use rtdb_fold_persisted::router_rows::{decode_generation, router_row_id};
use rtdb_index::generation::{router_generations_table, router_models_table};
use crate::speculation::{DecisionSnapshot, PreResolved, SnapshotMark, SpeculationDecision, SpeculativeHead, UnpublishedDecision, unread_status};
use rtdb_writer_index::publication::PublicationAdmission;
use rtdb_submit::submit::Decided;
use super::errors::{not_seat, order_error};
use super::grant::scope_step;
use super::receipt_evidence::{ReceiptsNow, Recorded};
use rtdb_tx_contract::adapter::{AdapterSubmitOptions, SubmitScope};

use super::log_pressure::{Release, Relief, ReliefMark, ReliefSchedule, ReliefWork, relief_work};
use publication_turn::{Purpose, TurnLine};
use upkeep_step::{Gap, cuts_again, takes_write};
use super::bound_seed;
use super::flush::{CheckpointOwner, CutUpload, CutWork, PreparedCut, PreparedPublication, PreparedRoot, PreparedTables, PreparedTrim, PublicationBasis, ROOT_ATTEMPTS, RootCut, TrimPlan, UploadedCut, WRITER_UPLOAD_LEASE};
use super::{
    LogAppend, LogBudget, AppendAuthority, WriterCore, Parked, Role,
    Speculation, Uuid, missing_receipt,
    sequencer,
};

const SUBMISSION_QUEUE_CAPACITY: usize = 2048;
/// The records of one group. A group is one append, so it also stays within [`rtdb_log::MAX_APPEND_RECORDS`].
const DEFAULT_GROUP_SIZE: usize = 64;
const MAX_ADAPTIVE_GROUP_SIZE: usize = 1024;

pub const FEATURES: &[&str] = &[LINEARIZABLE, TIMED_TRANSACT, TRANSACT_REQUIRES, RELATIVE_VALID_TIME, PHYSICAL_ERASURE, COUNT_RANGE_CONSTRAINT, GROUPED_COUNT_CONSTRAINT, "row-visibility",
    rtdb_tx_contract::transaction_api::RANKED_INDEX_DECLARATIONS];
pub type Reply<T> = oneshot::Sender<Result<T>>;

#[derive(Clone, Copy)]
struct AnchoredReceipt<'a> {
    key: &'a rtdb_domain::retry_identity::RetryIdentity,
    namespace: Option<[u8; 32]>,
    anchor: rtdb_storage_encoding::id::Place,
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
    pub commitment: [u8; 32],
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
    Flush(Reply<Option<Lsn>>),
    IdleOwnerTime { after: Version, through: Version, reply: Reply<Option<IdleMark>> },
    ReceiptWitness { horizon: Timestamp, reply: Reply<ReceiptWitness> },
    Park(Reply<Parked>),
    Publication(Box<PreparedPublication>, Reply<CatalogDecision>),
    Router {
        writer_epoch: u64, planned: rtdb_fold_core::erasure::LedgerMark, request: Box<Request>, looked_up: Arc<OwnAnswers>,
        reply: Reply<Receipt>,
    },
    RetireRouters {
        erased_at: Version, models: BTreeSet<rtdb_storage_encoding::id::Iid>, reply: Reply<BTreeSet<RouterRetirement>>,
    },
}

/// Has its own channel, so it does not wait behind the queue. Between submissions it is heard before a ready one
/// (`Turns::rank`). A burst takes no further submission once a control waits, and hears the control while it waits for the log.
enum Control {
    Shutdown(leave::Leaving, Reply<()>),
    End(leave::Leaving, Reply<()>),
}

/// Who ordered a queued write and how it is answered: the authority it is decided under travels with the reply it
/// owes, so a typed submit always carries its epoch and is answered with the committed packet of its own frame, and every other write a receipt reply.
pub enum Origin {
    Local(Reply<Receipt>),
    Admitted { visibility: DecisionScope, namespace: Option<[u8; 32]>, reply: Reply<Receipt> },
    /// A serving write under a workload grant that carries no erase rights.
    Serving { epoch: u64, expiry: Timestamp, reply: Reply<Receipt> },
    /// A typed submit under the writer epoch its exchange bound, under `grant` when it names one, answered with its
    /// receipt and the packet that proves its frame.
    Typed {
        epoch: u64,
        grant: Option<rtdb_submit::submit::SubmitGrant>,
        options: AdapterSubmitOptions,
        reply: Reply<(Receipt, Option<rtdb_log::CommittedPacket>)>,
    },
}

impl Origin {
    fn premises(&self) -> rtdb_tx_contract::premises::FreshPremises<'_> {
        match self {
            Self::Typed { options, .. } => options.premises(),
            Self::Local(_) | Self::Admitted { .. } | Self::Serving { .. } => rtdb_tx_contract::premises::FreshPremises::NONE,
        }
    }

    fn take_decided(&mut self) -> Option<rtdb_tx_contract::adapter::DecidedHook> {
        match self {
            Self::Typed { options, .. } => options.decided.take(),
            Self::Local(_) | Self::Admitted { .. } | Self::Serving { .. } => None,
        }
    }

    fn visibility(&self) -> Option<&DecisionScope> {
        match self {
            Self::Admitted { visibility, .. } => Some(visibility),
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
            Self::Local(reply) | Self::Admitted { reply, .. } | Self::Serving { reply, .. } => {
                Self::send_live(database, reply, result);
            }
            Self::Typed { reply, .. } => Self::send_live(database, reply, result.map(|receipt| (receipt, None))),
        }
    }

    /// A typed submit's reply carries the committed packet that holds its own frame.
    async fn reply(self, database: &WriterCore, result: Result<Answer>) {
        let Self::Typed { reply, options, .. } = self else {
            return self.reply_sync(database, result);
        };
        let proven = match result {
            Ok(answer) => database.write_view().submit_packet(answer.into_receipt(), options.commit_requirement).await.map_err(Anomaly::from),
            Err(error) => Err(error),
        };
        Self::send_live(database, reply, proven);
    }

    fn fail(self, error: Anomaly) {
        match self {
            Self::Local(reply) | Self::Admitted { reply, .. } | Self::Serving { reply, .. } => drop(reply.send(Err(error))),
            Self::Typed { reply, .. } => drop(reply.send(Err(error))),
        }
    }
}

#[derive(Clone, Copy)]
pub(super) enum TransactionOrder<'a> {
    Local,
    Maintenance(&'a MaintenancePermit),
    Admitted(&'a DecisionScope, Option<[u8; 32]>),
    /// A typed submit's transaction: it applies only while `epoch`, the writer epoch its exchange bound, is this
    /// database's writer epoch (`WriteView::require_adapter_epoch`); the append is fenced by the keepers under it.
    Bound { epoch: u64 },
    /// A grant's transaction: its scope names `epoch`, it expires at `expiry`, and `erases` is whether the grant
    /// carries erase rights, which a suspended database requires of a granted erasure (`granted_kind`).
    Granted { epoch: u64, expiry: Timestamp, erases: bool },
    Typed {
        epoch: u64,
        grant: Option<&'a rtdb_submit::submit::SubmitGrant>,
        scope: Option<&'a SubmitScope>,
        require_dedicated_turn: bool,
    },
}

impl<'a> TransactionOrder<'a> {
    fn visibility(self) -> Option<&'a DecisionScope> {
        match self {
            Self::Admitted(visibility, _) => Some(visibility),
            Self::Local | Self::Maintenance(_) | Self::Bound { .. } | Self::Granted { .. } | Self::Typed { .. } => None,
        }
    }

    fn authority(self) -> Option<WriteAuthority> {
        match self {
            Self::Admitted(_, namespace) => namespace.map(WriteAuthority::new),
            Self::Local | Self::Maintenance(_) | Self::Bound { .. } | Self::Granted { .. } | Self::Typed { .. } => None,
        }
    }
}

/// The caller allocates each write once. The FIFO, refresh queues, stages and
/// append waiters transfer ownership of this allocation until the reply.
type Work = Box<QueuedWrite>;

struct QueuedWrite {
    preparation: Preparation,
    request: Arc<GuardedWrite>,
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
    mark: SnapshotMark,
    /// Receipt comparison is always against the acknowledged ledger, even with a staged suffix.
    durable: ReadSet,
    reads: ReadSet,
    admission: Admission,
}

/// What a refresh keeps of the reads before it, and the admission that they are charged to.
struct StandingReads {
    admission: Admission,
    prior: Option<ReadSet>,
    retained: Option<(SnapshotMark, ReadSet, Option<PreResolved>)>,
    repair: Option<(ReadSet, BTreeSet<ReadKey>)>,
}

impl StandingReads {
    fn of(
        retained: Option<Prefetched>, partial: Option<decisions::Repair>, mark: SnapshotMark,
        memory: &Arc<rtdb_budget::memory::MemoryBudget>,
    ) -> Result<Self> {
        Ok(match (retained, partial) {
            (Some(p), _) => Self { admission: p.admission, prior: Some(p.durable), retained: Some((p.mark, p.reads, p.resolved)), repair: None },
            (None, Some(p)) if p.mark == mark => Self { admission: p.admission, prior: None, retained: None, repair: Some((p.reads, p.missing)) },
            (None, _) => Self { admission: Admission::read(memory)?, prior: None, retained: None, repair: None },
        })
    }
}

impl QueuedWrite {
    async fn prepare(
        &self, snapshot: &DecisionSnapshot, epoch: Option<WriterEpoch>,
        features: &'static [&'static str],
        buffers: &Arc<BufferPool>, memory: &Arc<rtdb_budget::memory::MemoryBudget>,
    ) -> Result<Prefetched> {
        let mut admission = Admission::read(memory)?;
        let authority = self.origin.transaction().authority();
        let durable = snapshot.receipt_reads(&self.request, authority, buffers, &mut admission).await?;
        let (reads, resolved) = snapshot.prefetch(&self.request, features, &self.claims, authority,
            self.origin.visibility(), epoch, buffers, &mut admission, None).await?;
        Ok(Prefetched { mark: snapshot.mark, durable, reads, resolved, admission })
    }

    /// Repairs replace residual keys only at their exact predecessor.
    /// Retained reads and decisions keep their original mark for validation.
    async fn refresh(
        &mut self, snapshot: &DecisionSnapshot, epoch: Option<WriterEpoch>, partial: Option<decisions::Repair>,
        features: &'static [&'static str], buffers: &Arc<BufferPool>,
        memory: &Arc<rtdb_budget::memory::MemoryBudget>,
    ) -> Result<Prefetched> {
        let retained = self.prefetched.take().filter(|p| p.mark.generation == snapshot.mark.generation);
        let authority = self.origin.transaction().authority();
        let StandingReads { mut admission, prior, retained, repair } = StandingReads::of(retained, partial, snapshot.mark, memory)?;
        let durable = self.refresh_receipt(snapshot, authority, prior, buffers, &mut admission).await?;
        let (mark, reads, resolved) = if let Some(retained) = retained {
            tracing::debug!(target: "rtdb::writer::commit", retained_preparations = 1u64);
            retained
        } else {
            let (reads, resolved) = snapshot.prefetch(&self.request, features, &self.claims, authority,
                self.origin.visibility(), epoch, buffers, &mut admission, repair).await?;
            (snapshot.mark, reads, resolved)
        };
        Ok(Prefetched { mark, durable, reads, resolved, admission })
    }

    async fn refresh_receipt(
        &self, snapshot: &DecisionSnapshot, authority: Option<WriteAuthority>, prior: Option<ReadSet>,
        buffers: &Arc<BufferPool>, admission: &mut Admission,
    ) -> Result<ReadSet> {
        let namespace = authority.map(|scope| scope.receipt_namespace);
        let key = TransactState::anchored_receipt_read_key(&self.request.key, namespace, self.request.anchor);
        match prior {
            Some(set) if plan_step::reuse_receipt_read(set.cut() == snapshot.acknowledged_cut(), set.contains(&key)) => Ok(set),
            _ => snapshot.receipt_reads(&self.request, authority, buffers, admission).await,
        }
    }

    fn observe_queue(&mut self, now: Tick) {
        if let Some(timing) = &mut self.timing { timing.dequeue(now); }
    }

    fn key(&self) -> TxKey {
        TxKey { namespace: self.origin.receipt_namespace(), key: self.request.key.clone() }
    }
}

/// The assembly's executor owns the judge. A port that hands tasks back
/// delegates to the opening task's executor. Either handle aborts on drop.
struct WriterActor {
    // Spawned owns a Send abort closure. Only the dropping owner invokes it.
    _task: std::sync::Mutex<bijection_effects::Spawned>,
}

impl WriterActor {
    fn spawn(writer: Writer) -> Self {
        let executor = Arc::clone(&writer.database.options.monotonic);
        let task = executor.spawn(Box::pin(Self::run(writer))).unwrap_or_else(|local| {
            let running = rtdb_effects::task::spawn(local);
            bijection_effects::Spawned::aborting(move || running.abort())
        });
        Self { _task: std::sync::Mutex::new(task) }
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

const PREPARE_WIDTH: usize = 8;

pub struct WriterHandle {
    input: mpsc::Sender<Submission>,
    control: mpsc::Sender<Control>,
    leave: leave::LeaveAsks,
    _task: WriterActor,
    prepare_slots: Arc<tokio::sync::Semaphore>,
    database_id: [u8; 16],
    lineage_keys: rtdb_keys::lineage::LineageKeys,
    monotonic: Arc<dyn bijection_effects::Monotonic>,
    wall: Arc<dyn bijection_effects::WallClock>,
    tokens: Arc<dyn TokenKeyRing>,
    answer_holds: std::sync::OnceLock<Arc<dyn rtdb_tx::transact::AnswerHolds>>,
    answer_floor: rtdb_tx::transact::AnswerFloor,
    write_features: &'static [&'static str],
    record_facts: &'static dyn rtdb_format_keys::log_record::RecordFacts,
    buffers: Arc<rtdb_unit_store::cache::BufferPool>,
    exact_mirror: Arc<std::sync::RwLock<Option<crate::exact_mirror::VerifiedExactState>>>,
    on_progress: Arc<std::sync::Mutex<Option<Arc<dyn Fn() + Send + Sync>>>>,
    /// The log without a seat: a caller's own rounds go here, whoever writes.
    log: super::HomeLog,
    /// What the cell records about the database. The floor in force is read there.
    standings: Arc<dyn rtdb_writer_retention::standing::Standings>,
    status: watch::Receiver<WriterStatus>,
    /// The speculative head the writer last published, at which [`Self::order`] prefetches a write's reads.
    snapshot: watch::Receiver<Option<Arc<PublishedSnapshot>>>,
    memory: Arc<rtdb_budget::memory::MemoryBudget>,
    prefetch_memory: Arc<rtdb_budget::memory::MemoryBudget>,
    applied: crate::AppliedWatch,
    restorable_floor: watch::Receiver<u64>,
    /// [`Self::end`] was asked: a request sent since reaches no writer.
    ended: std::sync::atomic::AtomicBool,
    /// Only a maintenance pass uses it.
    router_progress: std::sync::Mutex<rtdb_tx::typed::router_maintenance::RouterProgress>,
}

#[derive(Clone)]
pub struct WriterStatus {
    /// Physical suffix lower bound and catalog digest hydrated at writer open, when serving from a checkpoint.
    pub opened_checkpoint: Option<(u64, [u8; 32])>,
    pub role: Role,
    seated_epoch: Option<u64>,
    seat: Option<Arc<super::LogSeat>>,
    pub failure: Option<Anomaly>,
    recovery: RecoveryWatch,
    space: SpaceWatch,
    pub retained_log_bytes: u64,
    pub unflushed_bytes: u64,
    /// Whether any table's level-0 file count has reached `l0_files_per_table`, so new writes to it
    /// are being refused with `Overload::CompactionBacklog` until compaction rolls them up.
    pub compaction_backlog: bool,
    /// When the next row of this database expires, in microseconds.
    pub row_expiry_due: Option<i64>,
    /// The due that stands for the case that the writer dies before it sweeps those rows.
    pub expiry_invitation: super::expiry::ExpiryInvitation,
    /// What the seat holds: the one projection of the writer's seat lifecycle every residency verdict reads.
    pub occupancy: super::seat::SeatOccupancy,
}

fn has_compaction_backlog(database: &WriterCore) -> bool {
    let limit = database.write_state.unpublished.limits().l0_files_per_table;
    database.seat.phase.prefix().is_some_and(|state| {
        let catalog = state.transactions.head().catalog();
        catalog.max_l0_count().is_some_and(|count| writer_w32_step::is_crowded(count, limit))
    })
}

/// Whether the head may be shown. One whose masks lack an erase it folded would show the erased rows.
fn shows_no_erased_row(database: &WriterCore) -> bool {
    let clear = database.require_locally_clear().is_ok();
    desk_step::snapshot_safe(clear, if clear { database.unmasked_erase() } else { None })
}

impl WriterStatus {
    fn of(database: &WriterCore) -> Self {
        let seat = database.seat_status();
        Self {
            opened_checkpoint: seat.opened_checkpoint(),
            role: database.role(),
            seated_epoch: database.db_log.seat().map(|seat| seat.authority().epoch.0),
            seat: database.db_log.seat().cloned(),
            failure: database.require_locally_clear().err(),
            recovery: database.recovery_watch.clone(),
            space: database.space_watch.clone(),
            retained_log_bytes: database.retained_log_bytes().unwrap_or_default(),
            unflushed_bytes: database.write_view().unflushed_bytes(),
            compaction_backlog: has_compaction_backlog(database),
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


    /// The node used its keys: a refusal before that says nothing any more.
    pub fn keys_work(&self) {
        if let Some(seat) = &self.seat { seat.clear_key_refused(); }
    }
}

struct Observations {
    status: watch::Sender<WriterStatus>,
    snapshot: watch::Sender<Option<Arc<PublishedSnapshot>>>,
}

struct PublishedSnapshot {
    committed: Option<confirmed::CommittedPrefix>,
    decision: DecisionSnapshot,
    seat: Arc<super::LogSeat>,
    admission: super::WriterAdmission,
    place: rtdb_domain::placement::DbRef,
    erasures: Arc<rtdb_erase_ledger::erase_ledger::ErasureReader>,
    domain_objects: Arc<rtdb_unit_store::unit_store::UnitStore>,
}

impl Observations {
    /// What the actor publishes through, and what its handle reads. No snapshot stands before the first publication.
    fn channel(database: &WriterCore) -> (Self, watch::Receiver<WriterStatus>, watch::Receiver<Option<Arc<PublishedSnapshot>>>) {
        let (statuses, status) = watch::channel(WriterStatus::of(database));
        let (snapshots, snapshot) = watch::channel(None);
        (Self { status: statuses, snapshot: snapshots }, status, snapshot)
    }

    /// Publishes the Home writer's status and, while it can serve, its speculative head.
    fn publish(&self, database: &WriterCore) {
        if database.seat.phase.writer().is_none() {
            database.recovery_watch.over();
            database.space_watch.over();
        }
        database.settle_space();
        let next = WriterStatus::of(database);
        let wake_residency = {
            let prev = self.status.borrow();
            next.occupancy != prev.occupancy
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
            if !shows_no_erased_row(database) { return None; }
            let decision = writer.pipeline.decision_snapshot().ok()?;
            Some(Arc::new(PublishedSnapshot {
                committed: confirmed::CommittedPrefix::capture(database),
                decision,
                seat: database.db_log.seat()?.clone(),
                admission: database.seat.admission.suspension,
                place: database.options.place.clone(),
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

impl rtdb_tx_contract::writer_ports::ReadWriter for WriterHandle {
    type Masks = rtdb_fold_core::erasure::LineageErasures;
    type Holds = dyn rtdb_tx::transact::AnswerHolds;

    async fn committed_masks(&self) -> Result<Arc<Self::Masks>> {
        Ok(self.read_masks().await?.0)
    }

    async fn speculative_admission(
        &self, generation: SpeculativeGeneration, epoch: Option<u64>, pool: Option<&str>,
    ) -> Result<(u64, Arc<Self::Masks>, rtdb_domain::region_answer::RegionServed)> {
        self.speculative_read_admission(generation, epoch, pool).await
    }

    fn bind_answer_holds(&self, holds: Arc<Self::Holds>) {
        WriterHandle::bind_answer_holds(self, holds);
    }
}

impl WriterHandle {
    #[cfg(feature = "test-support")]
    pub fn fixture(database: WriterCore) -> Self { Self::new(database) }

    pub fn database_id(&self) -> [u8; 16] { self.database_id }
    pub fn lineage_keys(&self) -> &rtdb_keys::lineage::LineageKeys { &self.lineage_keys }
    pub fn monotonic(&self) -> Arc<dyn bijection_effects::Monotonic> { Arc::clone(&self.monotonic) }
    pub fn wall(&self) -> Arc<dyn bijection_effects::WallClock> { Arc::clone(&self.wall) }
    pub fn token_keys(&self) -> Arc<dyn TokenKeyRing> { Arc::clone(&self.tokens) }
    pub fn write_features(&self) -> &'static [&'static str] { self.write_features }
    pub fn record_facts(&self) -> &'static dyn rtdb_format_keys::log_record::RecordFacts { self.record_facts }
    pub fn buffers(&self) -> Arc<rtdb_unit_store::cache::BufferPool> { Arc::clone(&self.buffers) }

    /// A lock-free mirror of the committed head, for reads that need not confirm the writer's epoch.
    pub fn exact_mirror(&self) -> crate::exact_mirror::ExactQuorumMirror {
        crate::exact_mirror::ExactQuorumMirror::new(Arc::clone(self.log.log()), Arc::clone(&self.exact_mirror))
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

    pub fn watch_applied(&self) -> crate::AppliedWatch {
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
    pub async fn flush(&self) -> Result<Option<Lsn>> {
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
    /// The answer carries the committed packet that holds its own frame.
    pub async fn adapter_submit(
        &self, epoch: u64, principal: [u8; 32], submit: rtdb_submit::submit::Submit,
        grant: Option<rtdb_submit::submit::SubmitGrant>, visibility: rtdb_domain::scope::DecisionScope,
    ) -> Result<(Receipt, Option<rtdb_log::CommittedPacket>)> {
        self.adapter_submit_with_premises(
            epoch, principal, submit, grant, visibility,
            Default::default(), None, AdapterSubmitOptions::default(),
            Default::default(),
        ).await
    }

    /// Carries the optional attempt and the writer's standing to the owner that decides the submission.
    /// Public writers also use the reservation book because they can overlap a public reservation.
    pub async fn adapter_submit_ordered(
        &self, epoch: u64, principal: [u8; 32], submit: rtdb_submit::submit::Submit,
        grant: Option<rtdb_submit::submit::SubmitGrant>, visibility: rtdb_domain::scope::DecisionScope,
        turn: rtdb_tx_contract::reservation::Turn, work: Option<rtdb_query::submit::SubmitWork>, options: AdapterSubmitOptions,
    ) -> Result<(Receipt, Option<rtdb_log::CommittedPacket>)> {
        self.adapter_submit_with_premises(epoch, principal, submit, grant, visibility, turn, work, options,
            None).await
    }

    pub async fn adapter_submit_with_premises(
        &self, epoch: u64, principal: [u8; 32], submit: rtdb_submit::submit::Submit,
        grant: Option<rtdb_submit::submit::SubmitGrant>, visibility: rtdb_domain::scope::DecisionScope,
        turn: rtdb_tx_contract::reservation::Turn, work: Option<rtdb_query::submit::SubmitWork>, options: AdapterSubmitOptions,
        expected_incarnation: Option<rtdb_submit::submit::DatabaseIncarnation>,
    ) -> Result<(Receipt, Option<rtdb_log::CommittedPacket>)> {
        maintenance_authority::require_public_submit(&submit).map_err(Anomaly::with_prior_use_unknown)?;
        let database = Uuid::from_bytes(self.database_id);
        let local = rtdb_reclaim_ledger::held_answers::HeldAnswers::new(
            self.buffers.object_store().ephemeral_custody(), database, self.lineage_keys.object_names().clone(),
        );
        let holds: &dyn rtdb_tx::transact::AnswerHolds = plan_step::select_answer_holds(self.answer_holds.get().map(Arc::as_ref), &local);
        let mut options = options;
        let looked_up = Arc::new(OwnAnswers::new(&self.memory));
        let request = GuardedWrite::adapter_admitted(principal, submit, visibility).with_turn(turn).with_submit_work(work)
            .with_looked_up(Arc::clone(&looked_up))
            .with_span(options.span)
            .with_expected_incarnation(expected_incarnation).map_err(|lack| Anomaly::from(lack).with_prior_use_unknown())?
            .with_decision(super::bind_decision(self.buffers.object_store().keys().entropy().as_ref(), options.request).map_err(Anomaly::with_prior_use_unknown)?)
            .with_counter_actor(options.counter_actor.take())
            .with_append_mark(options.append.clone());
        let request = Box::pin(rtdb_tx::transact::open_adapter_witnesses(request, database, self.tokens.as_ref(), holds, &self.answer_floor, options.is_writer_bound)).await;
        self.order_adapter(epoch, request, grant, options, looked_up).await
    }

    async fn order_adapter(
        &self, epoch: u64, request: GuardedWrite, grant: Option<rtdb_submit::submit::SubmitGrant>,
        mut options: AdapterSubmitOptions, looked_up: Arc<OwnAnswers>,
    ) -> Result<(Receipt, Option<rtdb_log::CommittedPacket>)> {
        let request = Arc::new(request);
        let mut reordering = Reordering::new(reorder_caller_end(request.adapter_submit().and_then(|(_, submit)| submit.within), grant));
        loop {
            let attempt = Box::pin(self.attempt_adapter(epoch, &request, grant, &mut options, &mut reordering, &looked_up)).await?;
            if let Attempt::Answered(result) = attempt { return result; }
        }
    }

    /// Orders the submission once, with claims verified anew. Only an attempt that answers passes on where it was decided.
    async fn attempt_adapter(
        &self, epoch: u64, request: &Arc<GuardedWrite>, grant: Option<rtdb_submit::submit::SubmitGrant>,
        options: &mut AdapterSubmitOptions, reordering: &mut Reordering, looked_up: &OwnAnswers,
    ) -> Result<Attempt<Option<rtdb_log::CommittedPacket>>> {
        let mut applied = self.watch_applied();
        let (decided, progress) = oneshot::channel();
        let offered = attempt_options(options, decided);
        let claims = self.verify_claims(request).await;
        let submitted = self.order(Arc::clone(request), claims, |reply| Origin::Typed { epoch, grant, options: offered, reply });
        let (result, progress) = bijection_effects::join2(submitted, progress).await;
        let attempt = Box::pin(self.finish_attempt(result, reordering, &mut applied, looked_up)).await?;
        if let Attempt::Answered(_) = &attempt
            && let (Ok(progress), Some(decided)) = (progress, options.decided.take())
        {
            decided(progress);
        }
        Ok(attempt)
    }

    async fn finish_attempt<T>(
        &self, result: Result<(Receipt, T)>, reordering: &mut Reordering, applied: &mut crate::AppliedWatch,
        looked_up: &OwnAnswers,
    ) -> Result<Attempt<T>> {
        use park_step::RefusalAction;
        match result {
            Err(error) => match park_step::refusal_action(Reordering::waits_on(&error), Reordering::looks_up(&error)) {
                RefusalAction::Wait => self.reorder(reordering, applied, error).await?,
                RefusalAction::Lookup => self.look_up(reordering, looked_up, error).await?,
                RefusalAction::Answer => return Ok(Attempt::Answered(Err(error))),
            },
            Ok(reply) => return Ok(Attempt::Answered(Ok(reply))),
        }
        Ok(Attempt::Retry)
    }

    /// Releases the append attempt while waiting to order `refusal`'s submission again: for the local fold to advance,
    /// a remote owner to settle, or the reservation it defers to to lapse, within `reordering`'s deadline. Answers the
    /// refusal the submission ends with once that deadline passes, and `refusal` itself where it is not one to wait on.
    async fn reorder(&self, reordering: &mut Reordering, applied: &mut crate::AppliedWatch, refusal: Anomaly) -> Result<()> {
        let now = self.monotonic.now();
        let wall = self.wall.now().as_micros();
        let (wake, expired) = if let Some(until) = park_step::deferred_until(
            refusal.code == rtdb_tx_contract::errors::RESERVATION_DEFERRED,
            refusal.context.get("until-micros").and_then(|until| until.as_i64()),
        ) {
            let lapse = std::time::Duration::from_micros(park_step::reservation_wait_micros(until, wall));
            (now.saturating_add(lapse), refusal)
        } else {
            return Err(refusal);
        };
        let end = reordering.deadline(now, wall);
        if now >= end { return Err(expired); }
        self.wait_for_reorder(applied, wake, end, expired).await
    }

    async fn wait_for_reorder(&self, applied: &mut crate::AppliedWatch, wake: Tick, end: Tick, expired: Anomaly) -> Result<()> {
        let heard = tokio::select! {
            biased;
            result = applied.local_changed() => result.is_ok(),
            () = self.monotonic.sleep_until(wake.min(end)) => true,
        };
        park_step::woken(heard, self.monotonic.now() < end, expired)
    }

    /// Reads the pages of the closed units that `refusal`'s submission lacked, outside every turn, so that it is ordered again. Each
    /// round answers at least one unit that it still lacked, and `own` keeps the answers until it is decided. Answers the refusal that
    /// the submission ends with: `refusal` itself where no page could be read or `reordering`'s deadline passes, and another one
    /// where the units are too many for one write.
    async fn look_up(&self, reordering: &mut Reordering, own: &OwnAnswers, refusal: Anomaly) -> Result<()> {
        let end = reordering.deadline(self.monotonic.now(), self.wall.now().as_micros());
        let read = tokio::select! {
            biased;
            () = self.monotonic.sleep_until(end) => Ok(false),
            read = own.look_up() => read.map_err(|ending| ending.in_place_of(&refusal)),
        };
        park_step::after_look_up(read, refusal)
    }

    pub fn new(database: WriterCore) -> Self {
        let database_id = database.database_id();
        let lineage_keys = database.options.lineage_keys.clone();
        let monotonic = database.monotonic();
        let wall = database.wall();
        let tokens = database.token_keys();
        let write_features = database.write_view().write_features();
        let record_facts = database.db_log.codec().record_facts();
        let buffers = database.buffers();
        let exact_mirror = Arc::clone(&database.exact_mirror);
        let answer_floor = database.answer_floor.clone();
        let on_progress = Arc::clone(&database.on_progress);
        let log = database.db_log.unseated();
        let standings = Arc::clone(&database.options.standings);
        let applied = database.watch_applied();
        let restorable_floor = database.watch_restorable_floor();
        let (input, receive) = mpsc::channel(SUBMISSION_QUEUE_CAPACITY);
        let (control, controls) = mpsc::channel(1);
        let (observations, status, snapshot) = Observations::channel(&database);
        let memory = Arc::clone(&database.options.memory);
        let prefetch_memory = Arc::clone(&database.write_state.prefetch_memory);
        let leave = database.write_state.leave.clone();
        observations.publish(&database);
        let task = WriterActor::spawn(Writer { database, status: observations, input: receive, controls });
        Self {
            input, control, leave, _task: task,
            prepare_slots: Arc::new(tokio::sync::Semaphore::new(PREPARE_WIDTH)),
            database_id, lineage_keys, monotonic, wall, tokens,
            answer_holds: Default::default(),
            answer_floor,
            write_features,
            record_facts,
            buffers,
            exact_mirror,
            on_progress,
            log,
            standings,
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
        let claims = self.verify_claims(&request).await;
        self.order(Arc::new(request), claims, Origin::Local).await
    }

    pub async fn transact_admitted(
        &self, request: GuardedWrite, visibility: DecisionScope, namespace: Option<[u8; 32]>,
    ) -> Result<Receipt> {
        let claims = self.verify_claims(&request).await;
        self.order(Arc::new(request), claims, |reply| Origin::Admitted { visibility, namespace, reply }).await
    }

    pub async fn transact_at_epoch(&self, request: GuardedWrite, epoch: u64, expiry: Timestamp) -> Result<Receipt> {
        let claims = self.verify_claims(&request).await;
        self.order(Arc::new(request), claims, |reply| Origin::Serving { epoch, expiry, reply }).await
    }

    /// The claims `request` carries, verified here, off the writer's task.
    async fn verify_claims(&self, request: &GuardedWrite) -> VerifiedClaims {
        if request.claims().next().is_none() {
            return VerifiedClaims::default();
        }
        Box::pin(verify_claims_in(Uuid::from_bytes(self.database_id), self.tokens.as_ref(), request.claims())).await
    }

    /// Queues `request` in arrival order behind every write before it.
    /// The caller prepares batchable writes at the last published prefix before joining the queue.
    async fn order<T>(
        &self, request: Arc<GuardedWrite>, claims: VerifiedClaims, origin: impl FnOnce(Reply<T>) -> Origin,
    ) -> Result<T> {
        if let Some((_, submit)) = request.adapter_submit() {
            maintenance_authority::require_public_submit(submit).map_err(uncompared)?;
        }
        let started = self.monotonic.now();
        let slot = self.input.reserve().await.map_err(|_| self.unsent(asked::Asked::Write))?;
        let preparing = self.monotonic.now();
        let (reply, result) = oneshot::channel();
        let mut work = Box::new(QueuedWrite {
            request, claims, origin: origin(reply), prefetched: None, timing: None, preparation: Preparation::Initial,
        });
        work = Box::pin(self.prepare_batchable(work)).await.map_err(uncompared)?;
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
        let reply = self.hear_reply(result).await?;
        tracing::debug!(target: "rtdb::writer::commit",
            admission_to_reply_us = self.monotonic.now().saturating_duration_since(started).as_micros() as u64,
            prefetch_us = offered.saturating_duration_since(preparing).as_micros() as u64,
            channel_us = preparing.saturating_duration_since(started).as_micros() as u64,
            offer_to_reply_us = self.monotonic.now().saturating_duration_since(offered).as_micros() as u64);
        self.refused_with_reason(reply)
    }

    /// The writer's answer to a write that it was sent, or the loss of that answer.
    async fn hear_reply<T>(&self, result: oneshot::Receiver<Result<T>>) -> Result<Result<T>> {
        // Ownership crossed the FIFO. Losing the sender can race publication; racing against
        // `self.input.closed()` also breaks a concurrent close right before `send_boxed_work`.
        tokio::select! {
            biased;
            res = result => res.map_err(|_| lost(asked::Loss::Unanswered(asked::Asked::Write))),
            () = self.input.closed() => Err(lost(asked::Loss::Unanswered(asked::Asked::Write))),
        }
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
    pub fn bind_submit_writer(&self) -> Result<rtdb_submit::submit::AdapterWriter> {
        if self.actor_gone() { return Err(self.unsent(asked::Asked::Step)); }
        let epoch = self.status.borrow().seated_epoch.ok_or_else(no_writer)?;
        Ok(rtdb_submit::submit::AdapterWriter { db_log: LogId::of(DatabaseId(self.database_id)), epoch })
    }

    /// Reads the live floor and committed family masks on the caller's task, even with appends in flight.
    pub async fn speculative_read_admission(
        &self, generation: SpeculativeGeneration, epoch: Option<u64>, pool: Option<&str>,
    ) -> Result<(u64, Arc<rtdb_fold_core::erasure::LineageErasures>, rtdb_domain::region_answer::RegionServed)> {
        let snapshot = self.live_snapshot(generation)?;
        let floor = self.read_floor_in_force().await?;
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
            let published = snapshot.decision.mark.generation;
            desk_step::snapshot_matches(
                published.incarnation == generation.incarnation, published.generation, generation.generation,
                snapshot.decision.is_live(),
            )
        }).ok_or_else(not_seat)
    }

    async fn check_snapshot_scope(&self, snapshot: &PublishedSnapshot, epoch: Option<u64>, pool: Option<&str>) -> Result<Arc<PublishedSnapshot>> {
        let (seat, place) = (&snapshot.seat, &snapshot.place);
        if !scope_step::pool_allowed(pool.map(|name| name == place.pool.name.as_str())) {
            return Err(Anomaly::from_code(crate::errors::WORKLOAD_GRANT, "The workload grant names a different writer pool"));
        }
        seat.require_current().await.map_err(|_| not_seat())?;
        let current = seat.authority().epoch.0;
        // A restriction can republish the grant while the log is asked. An ordinary append in the same generation need not
        // invalidate the read.
        let latest = self.live_snapshot(snapshot.decision.mark.generation)?;
        latest.admission.require_scope(place, current, scope_step::snapshot_epoch(epoch, current))?;
        Ok(latest)
    }

    /// Prepares a write that can join a burst. Any other reads in its own turn.
    async fn prepare_batchable(&self, work: Work) -> Result<Work> {
        if !work.batchable() { return Ok(work); }
        Box::pin(self.prepare_work(work)).await
    }

    /// Every read a decision of `work` makes, fetched at the writer's last published [`DecisionSnapshot`] under a
    /// read admission. The ordered write decides at the current head even if this speculative read failed.
    async fn prepare_work(&self, mut work: Work) -> Result<Work> {
        let permit = Arc::clone(&self.prepare_slots).acquire_owned().await.map_err(|_| pipeline_closed())?;
        let Some(snapshot) = self.snapshot.borrow().clone() else { return Ok(work) };
        let features = self.write_features;
        let buffers = Arc::clone(&self.buffers);
        let memory = Arc::clone(&self.prefetch_memory);
        // Keep the FIFO reservation on the submitting task. A cancelled
        // preparation cannot enqueue a write, even if its child just finished.
        bijection_effects::spawn_joined(self.monotonic.as_ref(), async move {
            let _permit = permit;
            match work.prepare(&snapshot.decision, Some(snapshot.seat.authority().epoch), features, &buffers, &memory).await {
                Ok(reads) => work.prefetched = Some(reads),
                Err(error) => tracing::debug!(code = error.code.name, "Preparation failed; refresh at the ordered predecessor"),
            }
            work
        }).await.ok_or_else(pipeline_closed)
    }

    /// Admits a linearizable read under the seal and answers the log position it is confirmed at.
    ///
    /// A serving writer whose hold on the log is leased confirms the read between commit groups at its applied head with no
    /// round of the log (`SeatLifecycle::confirm_leased`). Otherwise, or once the lease lapses before the actor reaches the
    /// read, the log is asked for its end on the caller's task. That end is then confirmed between commit groups, and the
    /// read returns only once the database covers it (`SeatLifecycle::confirm_end`).
    pub async fn confirm_read(&self) -> Result<Lsn> {
        if let Some(position) = self.leased(ports::LeasedRead::Confirm).await? { return Ok(position) }
        let end = self.log.fresh_end().await?;
        self.request(|reply| Submission::Control(Box::new(ports::WriterControl::ConfirmRead { end, reply }))).await
    }

    /// Certifies the exact cut of the writer's applied head under its lease, or else of a fresh round of the
    /// log, under the current writer.
    pub async fn certify_read_index(&self, scope: Option<rtdb_query::sections::read::ReadIndexScope>) -> Result<super::ReadIndex> {
        let leased_scope = scope.as_ref().map(|scope| rtdb_query::sections::read::ReadIndexScope { epoch: scope.epoch, pool: scope.pool.clone() });
        let leased = self.leased(|reply| ports::LeasedRead::CertifyReadIndex { scope: leased_scope, reply }).await?;
        if let Some(index) = leased { return Ok(index) }
        let end = self.log.fresh_end().await?;
        self.request(|reply| Submission::Control(Box::new(ports::WriterControl::CertifyReadIndex { end, scope, reply }))).await
    }

    /// Whether the serving writer's last published seat holds the log under a lease now. The actor checks the lease
    /// again as it reaches a leased read; this check only spares a lapsed lease the actor hop.
    fn holds_lease(&self) -> bool {
        self.snapshot.borrow().as_ref().is_some_and(|snapshot| snapshot.seat.leads())
    }

    /// Confirms `read` under the lease, or answers `None` when the lease does not hold and the caller takes a fresh
    /// round instead.
    async fn leased<T>(&self, read: impl FnOnce(Reply<Option<T>>) -> ports::LeasedRead) -> Result<Option<T>> {
        if !self.holds_lease() { return Ok(None) }
        let answer = self.request(|reply| Submission::Control(Box::new(ports::WriterControl::Leased(read(reply))))).await?;
        tracing::debug!(target: "rtdb::writer::commit", lease_reads = u64::from(answer.is_some()),
            lapsed_lease_reads = u64::from(answer.is_none()));
        Ok(answer)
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

    /// The head confirmed by a fresh round: the published committed prefix when it covers the round's end, otherwise
    /// the actor's applied head once it confirms that end between commit groups.
    async fn fresh_planned_head(&self) -> Result<(HeadState, rtdb_fold_core::erasure::LedgerMark)> {
        let started = self.monotonic.now();
        let end = self.log.fresh_end().await?;
        let confirmed = self.monotonic.now();
        let observed = self.confirmed_prefix(end).await?;
        let direct = observed.is_some();
        let (head, mark) = match observed {
            Some(pair) => pair,
            None => self.request(|reply| Submission::Control(Box::new(ports::WriterControl::PlannedHead { end, reply }))).await?,
        };
        tracing::debug!(target: "rtdb::writer::commit", direct,
            fresh_end_us = confirmed.saturating_duration_since(started).as_micros() as u64,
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
            let claims = self.verify_claims(&request).await;
            let mut work = Box::new(QueuedWrite { request: Arc::new(request), claims, origin, prefetched: None, timing: None, preparation: Preparation::Initial });
            assert!(work.batchable());
            work = self.prepare_work(work).await.unwrap();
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
        &self, erased_at: Version, models: BTreeSet<rtdb_storage_encoding::id::Iid>,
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

    /// Publishes an owned root and serves plans of inherited-file rewrites against it until none remain.
    pub async fn rewrite_inherited_files(&self, jobs: &rtdb_maintenance::jobs::DomainJobs) -> Result<()> {
        self.retained_root(None).await?;
        let cancellation = CancellationToken::new();
        let mut failure = None;
        for _ in 0..16 {
            if !self.rewrite_inherited_round(jobs, &cancellation, &mut failure).await? { break; }
        }
        failure.map_or(Ok(()), Err)
    }

    /// Plans the rewrites at the newest root and runs them. Whether one applied, so that another round can find more.
    async fn rewrite_inherited_round(
        &self, jobs: &rtdb_maintenance::jobs::DomainJobs, cancellation: &CancellationToken, failure: &mut Option<Anomaly>,
    ) -> Result<bool> {
        let Some(root) = self.job_root().await? else { return Err(no_writer()); };
        let plan = jobs.compaction_plan(Uuid::from_bytes(self.database_id), root).await?;
        *failure = desk_step::first_failure(failure.take(), plan.unreadable.into_iter().next().map(|(_, error)| error));
        if plan.requests.is_empty() { return Ok(false); }
        let applied = self.rewrite_inherited_batch(jobs, plan.requests, cancellation, failure).await;
        self.retained_root(None).await?;
        Ok(applied)
    }

    async fn rewrite_inherited_batch(
        &self, jobs: &rtdb_maintenance::jobs::DomainJobs, requests: Vec<rtdb_maintenance::jobs::JobRequest>,
        cancellation: &CancellationToken, failure: &mut Option<Anomaly>,
    ) -> bool {
        let mut applied = false;
        for request in requests {
            // The other files are rewritten all the same. The one an erase waits for can be among them.
            match self.rewrite_inherited_file(jobs, &request, cancellation).await {
                Ok(did_apply) => applied |= did_apply,
                Err(error) => {
                    jobs.note_refusal(&request, &error);
                    failure.get_or_insert(error);
                }
            }
        }
        applied
    }

    async fn rewrite_inherited_file(
        &self, jobs: &rtdb_maintenance::jobs::DomainJobs, request: &rtdb_maintenance::jobs::JobRequest, cancellation: &CancellationToken,
    ) -> Result<bool> {
        use rtdb_maintenance::jobs::JobReply;

        let (request, reply) = jobs.build_for(self, request, cancellation).await;
        let reply = match reply {
            Err(error) if error.has_detail(public::LEDGER_OVERTAKEN) => return Ok(false),
            reply => reply?,
        };
        if !matches!(reply, JobReply::Built(_)) { return Ok(false); }
        Ok(self.accept_job(request, reply).await? == Some(rtdb_catalog::Decision::Applied))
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

fn send_boxed_work(slot: mpsc::Permit<'_, Submission>, work: Work) {
    slot.send(Submission::Write(work));
}

mod append;
mod router_pass;
#[cfg(test)]
mod future_size_tests;
pub(super) use recovery::space::SpaceWatch;
use recovery::space::{SpaceAct, act_of};
pub(super) use recovery::{RecoveryWatch, Serving, Tip};
pub(super) use append::{AppendFailed, Appended, Authority, Prepared, Sending, Sent};
pub(crate) type Append = crate::submitted::Append<crate::speculation::HeadDecision>;

/// The append attempt failure that the deadline port shares with its caller.
pub type AttemptError = attempt_error::AttemptError<Anomaly, StorageRefusal>;

impl AttemptError {
    /// What stopped the attempt. It does not say whether the log holds the batch.
    fn into_anomaly(self) -> Anomaly {
        match self {
            Self::Log(refusal) | Self::MayHold(refusal) => refusal.anomaly(),
            Self::BeforeAppend(error) | Self::Local(error) | Self::Unresolved(error) => error,
        }
    }
}

struct Writer {
    database: WriterCore,
    status: Observations,
    input: mpsc::Receiver<Submission>,
    controls: mpsc::Receiver<Control>,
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
            Submission::Shutdown(..) | Submission::End(..) => Self::ShutdownOrMove,
            Submission::Flush(_) | Submission::Park(_) | Submission::AfterCut(_)
            | Submission::IdleOwnerTime { .. } | Submission::ReceiptWitness { .. } => Self::BarrierAfterCut,
            Submission::Write(work) => Self::of_write(work.request.uses_erasure()),
            Submission::Control(control) => Self::of_control(edits_checkpoint(control)),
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
        match self {
            Self::Flush(_) | Self::Park(_) => plan_step::MaintenanceClass::SettledRequired,
            Self::Control(control) => control_class(control),
            Self::AfterCut(control) => after_cut_class(control),
            _ => plan_step::MaintenanceClass::Immediate,
        }
    }

    /// Draining an earlier cut can lose the prefix. Withdrawal and recovery must still run.
    fn admit_maintenance(self, database: &WriterCore) -> Option<Self> {
        use plan_step::{MaintenanceClass, MaintenanceDecision};
        let class = self.maintenance_class();
        let settled = if let MaintenanceClass::Immediate = class { Ok(()) } else { database.settled_prefix().map(drop) };
        match plan_step::admit_maintenance_step(class, settled.is_ok()) {
            MaintenanceDecision::Dispatch => return Some(self),
            MaintenanceDecision::ReplyNone => self.answer_no_root(),
            MaintenanceDecision::RefuseUnsettled => if let Err(error) = settled { self.refuse_unsettled(error); },
        }
        None
    }

    fn answer_no_root(self) {
        if let Self::Control(control) = self && let ports::WriterControl::JobRoot(reply) = *control {
            drop(reply.send(Ok(None)));
        }
    }

    fn refuse_unsettled(self, error: Anomaly) {
        match self {
            Self::Flush(reply) => drop(reply.send(Err(error))),
            Self::Park(reply) => drop(reply.send(Err(error))),
            Self::Control(control) => refuse_unsettled_basis(*control, error),
            Self::AfterCut(control) => refuse_unsettled_after_cut(*control, error),
            _ => {}
        }
    }
}

/// What an unsettled prefix makes of a control.
fn control_class(control: &ports::WriterControl) -> plan_step::MaintenanceClass {
    match control {
        ports::WriterControl::JobRoot(_) => plan_step::MaintenanceClass::JobRoot,
        ports::WriterControl::PublicationBasis(_) => plan_step::MaintenanceClass::SettledRequired,
        _ => plan_step::MaintenanceClass::Immediate,
    }
}

fn after_cut_class(control: &ports::AfterCutControl) -> plan_step::MaintenanceClass {
    use ports::AfterCutControl as After;
    match control {
        After::ParkCold { .. } | After::ForkScan(_) | After::JobCheckpoint(_)
        | After::InstallJobRoot(..) | After::MaterializeFork(..) => plan_step::MaintenanceClass::SettledRequired,
        _ => plan_step::MaintenanceClass::Immediate,
    }
}

fn refuse_unsettled_basis(control: ports::WriterControl, error: Anomaly) {
    if let ports::WriterControl::PublicationBasis(reply) = control { drop(reply.send(Err(error))); }
}

fn refuse_unsettled_after_cut(control: ports::AfterCutControl, error: Anomaly) {
    use ports::AfterCutControl as After;
    match control {
        After::ParkCold(reply) => drop(reply.send(Err(error))),
        After::ForkScan(reply) => drop(reply.send(Err(error))),
        After::JobCheckpoint(reply) => drop(reply.send(Err(error))),
        install => refuse_unsettled_install(install, error),
    }
}

fn refuse_unsettled_install(control: ports::AfterCutControl, error: Anomaly) {
    use ports::AfterCutControl as After;
    match control {
        After::InstallJobRoot(_, reply) => drop(reply.send(Err(error))),
        After::MaterializeFork(_, reply) => drop(reply.send(Err(error))),
        _ => {}
    }
}

/// When the writer's own upkeep is due, as of the plan of this turn.
#[derive(Default)]
struct Dues {
    idle_cut: Option<Tick>,
    relief: Option<(ReliefMark, Tick)>,
    recovery: Option<Tick>,
    hold: Option<(Arc<FenceGate>, Tick)>,
    expiry: Option<std::time::Duration>,
    seeding: Option<std::time::Duration>,
    reclaim: Option<std::time::Duration>,
}

/// Work that falls due in the writer itself, with what its source carried.
enum Upkeep {
    Cut(Result<(AppendAuthority, CutReady)>),
    HoldLease,
    Duty(Duty),
}

/// Upkeep after which the writer publishes its status, whatever came of it.
enum Duty {
    IdleCut,
    Relief(ReliefMark),
    Recovery,
    Page(PageUpkeep),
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
    /// An input inspected while grouping reads. Unlike an admitted barrier
    /// it still competes with controls and upkeep at normal input priority.
    front: Option<Submission>,
    /// What the turn that was heard is about.
    submission: Option<Submission>,
    upkeep: Option<Upkeep>,
    dues: Dues,
    revocations: RevocationPoll,
    /// The flush cut whose files are uploading while groups go on committing, and the derived publications it holds back.
    cuts: CutLifecycle,
    retry_cut: Option<Tick>,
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
            front: None,
            submission: None,
            upkeep: None,
            dues: Dues::default(),
            revocations: RevocationPoll::new(now),
            cuts,
            retry_cut: None,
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
            database, cuts, revocations, retry_cut, writer_recovery_schedule, relief_schedule, hold_retry, ..
        } = self;
        archive_owed_packs(database);
        revocations.bind(database);
        let hold_gate = database.seat.phase.writer().and_then(|writer| writer.hold_gate.clone());
        let hold = hold_due(hold_gate, *hold_retry).await;
        let monotonic = database.monotonic();
        let recovery = writer_recovery_schedule.sync(database.seat.phase.recovering(), monotonic.now())
            .or_else(|| database.unfinished_erase_due(monotonic.now()));
        let idle_cut = idle_cut_due(database, cuts.is_active(), *retry_cut);
        // A cut in flight is itself a step. Its end comes back here.
        let relief = if cuts.is_active() { None } else { database.next_relief(relief_schedule, monotonic.now()) };
        let seeding = database.bound_seed_delay();
        self.dues = Dues {
            idle_cut, relief, recovery, hold, seeding,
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
        if let Submission::RevocationPoll(epoch, observation) = submission {
            self.ingest_poll(epoch, observation).await;
            return;
        }
        if let Some(rest) = self.dispatch_stages(submission).await { self.dispatch_rest(rest).await; }
    }

    /// Cut and maintenance admission precede every dispatch. Each submission
    /// is handled by exactly one arm, with batchable writes offered first.
    async fn dispatch_stages(&mut self, submission: Submission) -> Option<Submission> {
        match self.prepare_dispatch(submission).await? {
            Submission::Write(work) if work.batchable() => self.run_burst(work).await,
            Submission::Write(work) => self.run_serial(work).await,
            Submission::Control(control) => Box::pin(control.execute(self)).await,
            Submission::AfterCut(control) => Box::pin(control.execute(&mut self.database, &self.status)).await,
            other => {
                let submission = self.dispatch_barrier(other).await?;
                let submission = self.dispatch_catalog(submission).await?;
                return self.dispatch_leaving(submission).await;
            }
        }
        None
    }

    async fn ingest_poll(&mut self, epoch: AppendAuthority, observation: Observation) {
        let Self { database, status, .. } = self;
        if let Ok(observed) = observation {
            if let Err(error) = Box::pin(database.ingest_principal_revocations(epoch, &observed)).await {
                tracing::warn!(code = error.code.name, "The database will retry terminal revocation ingestion");
                Box::pin(database.writes().recover_after_failure()).await;
            }
            status.publish(database);
        }
    }

    async fn prepare_dispatch(&mut self, submission: Submission) -> Option<Submission> {
        let Self { database, cuts, status, .. } = self;
        // Once the cut has chosen its erase witnesses, order catalog edits after it.
        match cuts.prepare_for(&submission) {
            CutAction::DrainBeforeDispatch => cuts.drain(database, status).await,
            CutAction::AbortAndWithdrawWaiting => database.space_watch.stopped(SpaceAct::Cut),
            CutAction::ProceedConcurrently => {}
        }
        submission.admit_maintenance(database)
    }

    async fn run_burst(&mut self, work: Work) {
        let Self { database, status, input, controls, barrier, pending, revocations, cuts, .. } = self;
        Box::pin(burst(database, status, input, barrier, controls, pending,
            revocations, work, submission::Turn::Foreground(cuts.task()))).await;
        let leaves = asks_to_leave(pending.as_ref());
        if plan_step::post_burst_mask_allowed(leaves, cuts.admits_masks()) && Box::pin(database.erasure_work().record_inherited_erases()).await {
            status.publish(database);
        }
        self.start_idle_cut().await;
        self.status.publish(&self.database);
    }

    async fn run_serial(&mut self, mut work: Work) {
        work.observe_queue(self.database.monotonic().now());
        let QueuedWrite { request, mut origin, .. } = *work;
        let resolved = Box::pin(self.resolve_serial(&request, origin.transaction(), origin.premises())).await;
        let Self { database, status, .. } = self;
        status.publish(database);
        let result = resolved.map(|resolved| {
            if let Some(position) = resolved.new_position {
                status.notify_decided(&mut origin, position);
            }
            resolved.receipt
        });
        Box::pin(origin.reply(database, result)).await;
        self.finish_serial().await;
    }

    /// Only a flush makes room for the rows of an erase. It runs in this turn, so no later write takes that room.
    async fn resolve_serial(
        &mut self, request: &GuardedWrite, order: TransactionOrder<'_>, premises: rtdb_tx_contract::premises::FreshPremises<'_>,
    ) -> Result<decisions::SerialReceipt> {
        let Self { database, status, cuts, .. } = self;
        let resolved = Box::pin(database.apply_serial_transaction(request, order, premises)).await;
        let full = resolved.as_ref().is_err_and(|error| error.overload() == Some(rtdb_value::error::Overload::UnpublishedBytes));
        if !desk_step::flush_for_erase(request.uses_erasure(), full) { return resolved; }
        cuts.drain(database, status).await;
        if Box::pin(async { database.flush_writer().flush().await }).await.is_err() { return resolved; }
        Box::pin(database.apply_serial_transaction(request, order, premises)).await
    }

    async fn finish_serial(&mut self) {
        let Self { database, status, cuts, .. } = self;
        // An erase too large for one record left its versions to later ones. No caller waits for them.
        if Box::pin(database.erasure_work().resolve_after_burst()).await { status.publish(database); }
        if cuts.admits_masks() && Box::pin(database.erasure_work().record_inherited_erases()).await { status.publish(database); }
        self.start_idle_cut().await;
    }

    async fn dispatch_barrier(&mut self, submission: Submission) -> Option<Submission> {
        match submission {
            Submission::Flush(reply) => self.run_flush(reply).await,
            Submission::Park(reply) => self.run_park(reply).await,
            Submission::IdleOwnerTime { after, through, reply } => self.run_owner_time(after, through, reply).await,
            Submission::ReceiptWitness { horizon, reply } => self.run_receipt_witness(horizon, reply).await,
            other => return Some(other),
        }
        None
    }

    async fn run_flush(&mut self, reply: Reply<Option<Lsn>>) {
        let Self { database, status, .. } = self;
        let result = Box::pin(async { database.flush_writer().flush().await }).await;
        ports::finish(database, status, reply, result);
    }

    async fn run_park(&mut self, reply: Reply<Parked>) {
        let Self { database, status, .. } = self;
        let result = Box::pin(async { database.flush_writer().park().await }).await;
        ports::finish(database, status, reply, result);
    }

    async fn run_owner_time(&mut self, after: Version, through: Version, reply: Reply<Option<IdleMark>>) {
        if reply.is_closed() { return; }
        let Self { database, status, .. } = self;
        let result = Box::pin(database.writes().advance_idle_owner_time(after, through)).await;
        ports::finish(database, status, reply, result);
    }

    async fn run_receipt_witness(&mut self, horizon: Timestamp, reply: Reply<ReceiptWitness>) {
        if reply.is_closed() { return; }
        let Self { database, status, .. } = self;
        let result = Box::pin(database.writes().advance_receipt_witness(horizon)).await;
        ports::finish(database, status, reply, result);
    }

    async fn dispatch_catalog(&mut self, submission: Submission) -> Option<Submission> {
        let Self { database, status, .. } = self;
        match submission {
            Submission::Publication(record, reply) => self.dispatch_publication(record, reply).await,
            Submission::Router { writer_epoch, planned, request, looked_up, reply } => {
                let result = Box::pin(database.writes().apply_router(writer_epoch, &planned, *request, Some(&looked_up))).await;
                ports::finish(database, status, reply, result);
            }
            Submission::RetireRouters { erased_at, models, reply } => {
                let result = Box::pin(database.writes().retire_erased_routers(erased_at, models)).await;
                ports::finish(database, status, reply, result);
            }
            other => return Some(other),
        }
        None
    }

    async fn dispatch_leaving(&mut self, submission: Submission) -> Option<Submission> {
        let Self { database, status, ended, .. } = self;
        match submission {
            Submission::Shutdown(_leaving, reply) => {
                let result = Box::pin(async { database.writes().shutdown_writer().await }).await;
                ports::finish(database, status, reply, result);
            }
            Submission::End(_leaving, reply) => {
                let result = Box::pin(async { database.writes().shutdown_writer().await }).await;
                database.clear_exact_mirror();
                status.publish(database);
                *ended = Some((reply, result));
            }
            other => return Some(other),
        }
        None
    }

    /// Runs the observations of a test. Every other submission was taken by a stage before.
    async fn dispatch_rest(&mut self, submission: Submission) {
        match submission {
            #[cfg(any(test, feature = "test-support"))]
            Submission::Inspect(inspect) => inspect(&self.database),
            #[cfg(feature = "test-support")]
            Submission::AwaitPair(entered) => self.await_pair(entered).await,
            #[allow(clippy::unreachable, reason = "Earlier dispatch stages consume these submissions.")]
            Submission::RevocationPoll(..) | Submission::Write(_) | Submission::Flush(_) | Submission::Park(_)
            | Submission::IdleOwnerTime { .. } | Submission::ReceiptWitness { .. }
            | Submission::Router { .. } | Submission::RetireRouters { .. } | Submission::Publication(..)
            | Submission::Control(_) | Submission::AfterCut(_) | Submission::Shutdown(..) | Submission::End(..) => unreachable!(),
        }
    }

    #[cfg(feature = "test-support")]
    async fn await_pair(&mut self, entered: Reply<oneshot::Receiver<PairArrival>>) {
        let (first, arrival) = oneshot::channel();
        if entered.send(Ok(arrival)).is_ok() {
            let end = self.database.monotonic().now().saturating_add(std::time::Duration::from_secs(2));
            self.hear_first(end).await;
            self.observe_first_write(first, end).await;
        }
    }

    /// Keeps the first item in the ordinary dispatch slot. A different FIFO head or timeout closes the observation.
    #[cfg(feature = "test-support")]
    async fn hear_first(&mut self, end: Tick) {
        let Self { database, input, barrier, .. } = self;
        let monotonic = database.monotonic();
        tokio::select! {
            item = input.recv() => *barrier = item,
            () = monotonic.sleep_until(end) => {}
        }
    }

    #[cfg(feature = "test-support")]
    async fn observe_first_write(&mut self, first: oneshot::Sender<PairArrival>, end: Tick) {
        if let Some(Submission::Write(work)) = &self.barrier
            && work.batchable()
        {
            let (observe, prepared) = oneshot::channel();
            if first.send(PairArrival { first: work.request.key.clone(), prepared }).is_err() {
                return;
            }
            self.database.write_state.observe_pair = Some(observe);
            self.wait_for_second_write(end).await;
        }
    }

    #[cfg(feature = "test-support")]
    async fn wait_for_second_write(&mut self, end: Tick) {
        let monotonic = self.database.monotonic();
        while self.lacks_second_write(monotonic.now(), end) {
            let next = monotonic.now().saturating_add(std::time::Duration::from_millis(1));
            monotonic.sleep_until(next.min(end)).await;
        }
    }

    #[cfg(feature = "test-support")]
    fn lacks_second_write(&self, now: Tick, end: Tick) -> bool {
        self.input.is_empty() && !self.input.is_closed() && now < end
    }

    async fn dispatch_publication(&mut self, record: Box<PreparedPublication>, reply: Reply<CatalogDecision>) {
        self.start_idle_cut().await;
        let Self { database, status, cuts, .. } = self;
        match plan_step::publication_wait(database.settled_prefix().map(|_| ()), cuts.is_active()) {
            Err(error) => drop(reply.send(Err(error))),
            Ok(true) => hold_publication(database, cuts, record, reply),
            Ok(false) => publish_now(database, status, record, reply).await,
        }
    }

    /// Let scheduled maintenance follow one cut without submitting its ordered barriers yet.
    /// If a receipt horizon is supplied, start a cut only for a bound that is already
    /// committed and missing from the published root. A wake says nothing about success.
    async fn maintenance_cut(&mut self, horizon: Option<Timestamp>) -> Result<Option<watch::Receiver<()>>> {
        if let Some(horizon) = horizon {
            if self.database.settled_prefix().is_err() { return Ok(None); }
            let writes = self.database.writes();
            if !writes.committed_reaches(horizon)? || writes.published_reaches(horizon)? {
                return Ok(None);
            }
            if let Some(slot) = self.cuts.idle() {
                start_cut_for(&mut self.database, slot, super::flush::Trigger::Park).await;
                self.status.publish(&self.database);
            }
        }
        Ok(self.cuts.is_active().then(|| self.cuts.waiting.observe()))
    }

    /// Begins a flush cut where none is in flight, and publishes the status that it leaves.
    async fn start_idle_cut(&mut self) {
        let Self { database, status, cuts, .. } = self;
        if let Some(slot) = cuts.idle() {
            start_cut(database, slot).await;
            status.publish(database);
        }
    }

    async fn keep(&mut self, upkeep: Upkeep) {
        match upkeep {
            Upkeep::Cut(uploaded) => self.cut_ended(uploaded).await,
            Upkeep::HoldLease => self.end_idle_hold().await,
            Upkeep::Duty(duty) => self.keep_duty(duty).await,
        }
    }

    async fn keep_duty(&mut self, duty: Duty) {
        match duty {
            Duty::IdleCut => self.cut_idle().await,
            Duty::Relief(mark) => self.relieve(mark).await,
            Duty::Recovery => self.recover().await,
            Duty::Page(page) => self.turn_page(page).await,
        }
        self.status.publish(&self.database);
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

    /// A seat that recovers goes on with its recovery. Any other owes the publication of an erase of its own.
    async fn recover(&mut self) {
        if !self.database.seat.phase.recovering() {
            if let Err(error) = Box::pin(self.database.erasure_work().mask_own_erase()).await {
                tracing::warn!(code = error.code.name, "The writer will retry the publication of its erase");
            }
            return;
        }
        let monotonic = self.database.monotonic();
        Box::pin(self.database.writes().recover_after_failure()).await;
        self.writer_recovery_schedule.record_attempt(self.database.seat.phase.recovering(), monotonic.now());
        self.begin_cut().await;
    }

    async fn turn_page(&mut self, page: PageUpkeep) {
        let (action, reset_turn) = duty_step::page_step(page, self.run_page(page).await);
        self.follow_page(action).await;
        if reset_turn {
            self.seed_turn = self.database.monotonic().now().saturating_add(bound_seed::TURN);
        }
    }

    async fn follow_page(&mut self, action: Swept) {
        match action {
            Swept::Cut => self.begin_cut().await,
            Swept::Rest => {}
            Swept::RetryExpiry => self.database.defer_row_expiry(),
            Swept::RetrySeed => self.database.defer_bound_seed(),
            Swept::RetryReclaim => self.database.defer_bound_reclaim(),
        }
    }

    async fn run_page(&mut self, page: PageUpkeep) -> Result<bool> {
        match page {
            PageUpkeep::Expiry => Box::pin(self.database.sweep_row_expiry_page()).await
                .inspect_err(|error| tracing::warn!(code = error.code.name, "The row expiry sweep will retry")),
            PageUpkeep::SeedTurn | PageUpkeep::Seeding => Box::pin(self.database.seed_bound_page()).await
                .inspect_err(|error| tracing::warn!(code = error.code.name, "The seeding of a bound will retry")),
            PageUpkeep::Reclaim => Box::pin(self.database.reclaim_bound_page()).await
                .inspect_err(|error| tracing::warn!(code = error.code.name, "The reclamation of ended bounds will retry")),
        }
    }

    async fn begin_cut(&mut self) {
        if let Some(slot) = self.cuts.idle() { start_cut(&mut self.database, slot).await; }
    }

    async fn cut_ended(&mut self, uploaded: Result<(AppendAuthority, CutReady)>) {
        let Self { database, status, cuts, .. } = self;
        let CutLifecycle { upload, waiting } = cuts;
        *upload = Box::pin(finish_cut(database, status, uploaded, waiting, Continuation::IfDue)).await;
        if upload.is_none() { self.release_waiting().await; }
    }

    /// Runs the publications that waited for the cut, each behind at most one foreground burst.
    async fn release_waiting(&mut self) {
        // A finite, frozen schedule: no later publication or policy cut can overtake these replies.
        let mut interleaved = false;
        for turn in self.cuts.waiting.release() {
            hear_control(&mut self.pending, &mut self.controls);
            if takes_write(gap_before(&turn, &self.database, self.pending.is_some(), self.barrier.is_some())) {
                interleaved |= self.interleave_write().await;
            }
            close_turn(turn, asks_to_leave(self.pending.as_ref()), &mut self.database, &self.status).await;
        }
        let leaves = self.pending.is_some();
        cut_after_waiting(&mut self.database, &self.status, &mut self.cuts.upload, leaves, interleaved).await;
    }

    /// Whether a burst ran on the next submission. One that cannot join a burst waits as the barrier.
    async fn interleave_write(&mut self) -> bool {
        let Self { database, status, input, controls, barrier, pending, revocations, front, .. } = self;
        match front.take().or_else(|| input.try_recv().ok()) {
            Some(Submission::Write(work)) if work.batchable() => {
                Box::pin(burst(database, status, input, barrier,
                    controls, pending, revocations, work, submission::Turn::BeforePublication)).await;
                return true;
            }
            Some(other) => *barrier = Some(other),
            None => {}
        }
        false
    }

    async fn end_idle_hold(&mut self) {
        let Some((gate, _)) = self.dues.hold.take() else { return };
        self.hold_retry = match gate.end_idle().await {
            Ok(()) => None,
            Err(error) => {
                tracing::warn!(code = error.code.name, "Could not end the idle family hold lease");
                Some(self.database.monotonic().now().saturating_add(self.database.options.hold_lease))
            }
        };
    }
}

/// Holds `record` back until the cut in flight is published, or refuses it where too many wait.
fn hold_publication(
    database: &WriterCore, cuts: &mut CutLifecycle, record: Box<PreparedPublication>, reply: Reply<CatalogDecision>,
) {
    let class = DerivedClass::of(record.record(), |erase| database.erasure().erasure_deadline(erase), record.rewrite());
    if let Err((_, reply)) = cuts.offer_waiting(class, record, reply) {
        drop(reply.send(Err(Anomaly::from_code(crate::errors::DERIVED_WAITING_FULL,
            "Derived publications are waiting for the flush cut in progress"))));
    }
}

async fn publish_now(
    database: &mut WriterCore, status: &Observations, record: Box<PreparedPublication>, reply: Reply<CatalogDecision>,
) {
    let monotonic = database.monotonic();
    let started = monotonic.now();
    let result = Box::pin(database.flush_writer().publish_derived(*record)).await;
    tracing::debug!(target: "rtdb::writer::commit",
        publish_derived_us = monotonic.now().saturating_duration_since(started).as_micros() as u64);
    ports::finish(database, status, reply, result);
}

impl Sources<Turns, WriterNews> for WriterDesk {
    fn sources(&mut self, _: &Turns) -> Vec<(WriterSource, BoxFuture<'_, WriterNews>)> {
        let Self { database, input, controls, revocations, cuts, seed_turn, dues, front, .. } = self;
        let database = &*database;
        let clock = database.monotonic();
        let mut sources: Vec<(WriterSource, BoxFuture<'_, WriterNews>)> = vec![
            (WriterSource::Revocations, async move {
                let (epoch, observation) = revocations.next(database).await;
                WriterNews::Submission(Submission::RevocationPoll(epoch, observation))
            }.boxed()),
            (WriterSource::SeedTurn, wake_at(&clock, *seed_turn, Upkeep::Duty(Duty::Page(PageUpkeep::SeedTurn)))),
            (WriterSource::Input, heard_input(front, input).boxed()),
            (WriterSource::Controls, async move {
                controls.recv().await.map_or(WriterNews::Closed, WriterNews::Control)
            }.boxed()),
        ];
        if let Some(cut) = &mut cuts.upload {
            sources.push((WriterSource::Cut, async move { WriterNews::Upkeep(Upkeep::Cut(cut.ready().await)) }.boxed()));
        }
        sources.extend(planned_sources(&clock, dues).map(|(source, future)| (source, future as BoxFuture<'_, WriterNews>)));
        sources
    }
}

/// Take the inspected input only when the writer polls this source.
async fn heard_input(front: &mut Option<Submission>, input: &mut mpsc::Receiver<Submission>) -> WriterNews {
    if let Some(item) = front.take() { return WriterNews::Submission(item); }
    input.recv().await.map_or(WriterNews::Closed, WriterNews::Submission)
}

fn wake_at(clock: &Arc<dyn bijection_effects::Monotonic>, due: Tick, upkeep: Upkeep) -> BoxFuture<'static, WriterNews> {
    let clock = Arc::clone(clock);
    async move {
        clock.sleep_until(due).await;
        WriterNews::Upkeep(upkeep)
    }.boxed()
}

fn wake_after(
    clock: &Arc<dyn bijection_effects::Monotonic>, delay: std::time::Duration, page: PageUpkeep,
) -> BoxFuture<'static, WriterNews> {
    let clock = Arc::clone(clock);
    async move {
        clock.sleep(delay).await;
        WriterNews::Upkeep(Upkeep::Duty(Duty::Page(page)))
    }.boxed()
}

/// The upkeep that the plan of this turn gave a time to.
fn planned_sources(
    clock: &Arc<dyn bijection_effects::Monotonic>, dues: &Dues,
) -> impl Iterator<Item = (WriterSource, BoxFuture<'static, WriterNews>)> {
    [
        dues.idle_cut.map(|due| (WriterSource::IdleCut, wake_at(clock, due, Upkeep::Duty(Duty::IdleCut)))),
        dues.relief.map(|(mark, due)| (WriterSource::Relief, wake_at(clock, due, Upkeep::Duty(Duty::Relief(mark))))),
        dues.recovery.map(|due| (WriterSource::Recovery, wake_at(clock, due, Upkeep::Duty(Duty::Recovery)))),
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
    matches!(pending, Some(Control::Shutdown(..) | Control::End(..)))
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
    database: &mut WriterCore, status: &Observations, upload: &mut Option<CutTask>, leaves: bool, wrote: bool,
) {
    let due = database.settled_prefix().ok().map(|prefix| prefix.bytes_due());
    if cuts_again(leaves, due.is_some(), wrote, writer_w32_step::bytes_due(due))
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
/// the next upload while the log is trimmed to the previous root.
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
    Trim(Box<PreparedTrim>, Option<AbortOnDropHandle<Result<UploadedCut>>>),
}

impl CutReady {
    /// The phase of the cut whose step finished: its files, or a step of the checkpoint that names them.
    fn phase(&self) -> CutPhase {
        match self {
            Self::Files(_) => CutPhase::Files,
            Self::Tables(_) | Self::Image(..) | Self::Checkpoint(..) | Self::Trim(..) => CutPhase::Checkpoint,
        }
    }

    /// The name that the flow records the step under.
    fn name(&self) -> &'static str {
        match self {
            Self::Files(_) => "files",
            Self::Tables(_) => "tables",
            Self::Image(..) => "image",
            Self::Checkpoint(..) => "checkpoint",
            Self::Trim(..) => "trim",
        }
    }
}

fn checkpoint_work(work: &CutWork) -> CheckpointWork {
    match work {
        CutWork::Image(_) => CheckpointWork::Image,
        CutWork::Retention(_) => CheckpointWork::Retention,
        CutWork::Trim(_) => CheckpointWork::Trim,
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
        let Some(intake) = checkpoint_intake(attempt, ROOT_ATTEMPTS, checkpoint_work(&work)) else {
            return Err(Anomaly::from_code(crate::errors::ROOT_OVERTAKEN, "The checkpoint was repeatedly overtaken"));
        };
        let task = match work {
            CutWork::Image(cut) => Some(image_worker(database, epoch, cut, attempt).await?),
            CutWork::Retention(image) => retention_worker(database, epoch, *image, attempt).await?,
            CutWork::Trim(plan) => Some(trim_worker(database, epoch, plan, continuation).await?),
        };
        Ok(task.map(|task| Self::Checkpoint { epoch, task, intake }))
    }
}

type CutWorker = AbortOnDropHandle<Result<CutReady>>;

async fn image_worker(database: &mut WriterCore, epoch: AppendAuthority, cut: RootCut, attempt: usize) -> Result<CutWorker> {
    let checkpoint = database.settled_flush(epoch)?.prepare_cut(epoch, &cut).await?;
    Ok(AbortOnDropHandle::new(rtdb_effects::task::spawn(async move {
        Ok(CutReady::Image(Box::new(checkpoint.prepare().await?), attempt))
    })))
}

/// `None` where the image no longer has a cut to retain for.
async fn retention_worker(
    database: &mut WriterCore, epoch: AppendAuthority, image: PreparedRoot, attempt: usize,
) -> Result<Option<CutWorker>> {
    let Some(plan) = database.settled_flush(epoch)?.prepare_retention(epoch, image).await? else { return Ok(None) };
    Ok(Some(AbortOnDropHandle::new(rtdb_effects::task::spawn(async move {
        Ok(CutReady::Checkpoint(Box::new(plan.prepare().await?), attempt))
    }))))
}

async fn trim_worker(
    database: &mut WriterCore, epoch: AppendAuthority, plan: Box<TrimPlan>, continuation: Continuation,
) -> Result<CutWorker> {
    let successor = trim_successor(database, epoch, continuation).await?;
    Ok(AbortOnDropHandle::new(rtdb_effects::task::spawn(async move {
        Ok(CutReady::Trim(Box::new(plan.prepare().await?), successor))
    })))
}

/// The upload of the next cut, where its bytes are due already while the log is trimmed for this one.
async fn trim_successor(
    database: &mut WriterCore, epoch: AppendAuthority, continuation: Continuation,
) -> Result<Option<AbortOnDropHandle<Result<UploadedCut>>>> {
    if !plan_step::probe_trim_successor(continuation.schedule()) || !database.settled_prefix()?.bytes_due() { return Ok(None); }
    Ok(database.settled_flush(epoch)?.begin_cut(epoch, super::flush::Trigger::Policy).await?
        .map(|upload| AbortOnDropHandle::new(rtdb_effects::task::spawn(upload.upload()))))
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

/// Whether a router submission erases models. One that retires them only hides what an erase has purged.
fn erases_models(request: &Request) -> bool {
    matches!(request, Request::Router(RouterCommit { change: RouterChange::Taint { .. }, .. }))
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
    match relief_work(step) {
        ReliefWork::Publish => Box::pin(relieve_by_publishing(database, slot, epoch)).await,
        // The policy's thresholds do not apply: the trim that follows needs these rows in a root.
        ReliefWork::Cut => Box::pin(start_cut_for(database, slot, super::flush::Trigger::Park)).await,
        ReliefWork::Release(release) => release_space(database, epoch, step, release).await,
    }
}

/// Runs a relief step that needs no upload, and says how its act ended.
async fn release_space(database: &mut WriterCore, epoch: AppendAuthority, step: Relief, release: Release) {
    let done = match release {
        Release::Root => Box::pin(database.flush_writer().publish_covering_root(epoch)).await,
        Release::Trim => Box::pin(database.flush_writer().release_log(epoch)).await,
        Release::Measure => Ok(()),
    };
    end_relief(database, step, done).await;
}

fn measure_owed_evidence(database: &mut WriterCore) {
    if database.evidence_unmeasured() { database.measure_evidence(); }
}

/// Archives the packs that the last commits filled.
fn archive_owed_packs(database: &mut WriterCore) {
    if let Ok(epoch) = database.settled_prefix().map(|prefix| prefix.authority) { database.archive_full_packs(epoch); }
}

/// A floor raise that the cut's root would absorb unseen finishes first, and may publish that root itself.
async fn relieve_by_publishing(database: &mut WriterCore, slot: IdleSlot<'_>, epoch: AppendAuthority) {
    match Box::pin(database.flush_writer().finish_raised_floor(epoch)).await {
        Ok(None) => {
            database.note_space(SpaceAct::Publish, None);
            Box::pin(start_cut(database, slot)).await;
        }
        published => end_relief(database, Relief::Publish, published.map(drop)).await,
    }
}

/// Says how the act of `step` ended. A writer whose act failed recovers, and tries again later.
async fn end_relief(database: &mut WriterCore, step: Relief, done: Result<()>) {
    if let Some(act) = act_of(step) { database.note_space(act, done.as_ref().err()); }
    if let Err(error) = done {
        tracing::warn!(code = error.code.name, ?step, "The log could not release space; the writer retries");
        Box::pin(database.writes().recover_after_failure()).await;
    }
}

async fn start_cut_for(database: &mut WriterCore, slot: IdleSlot<'_>, trigger: super::flush::Trigger) {
    let Ok(epoch) = database.settled_prefix().map(|prefix| prefix.authority) else { return };
    announce_cut(database, trigger);
    match Box::pin(database.flush_writer().begin_cut(epoch, trigger)).await {
        Ok(Some(cut)) => upload_cut(database, slot, epoch, cut),
        Ok(None) => database.space_watch.stopped(SpaceAct::Cut),
        Err(error) => cut_refused(database, error).await,
    }
}

/// Tells the space watch of a cut that is about to begin.
fn announce_cut(database: &WriterCore, trigger: super::flush::Trigger) {
    if database.require_prefix().is_ok_and(|prefix| database.flush_start(prefix, trigger).is_some()) { database.begin_space(SpaceAct::Cut); }
}

fn upload_cut(database: &mut WriterCore, slot: IdleSlot<'_>, epoch: AppendAuthority, cut: CutUpload) {
    let now = database.monotonic().now();
    let used = database.write_state.unpublished.unpublished();
    database.flush_cut.flow.begin(now, used);
    slot.begin(epoch, AbortOnDropHandle::new(rtdb_effects::task::spawn(cut.upload())));
}

async fn cut_refused(database: &mut WriterCore, error: Anomaly) {
    tracing::warn!(code = error.code.name, "A flush cut did not begin; the next group retries it");
    database.note_space(SpaceAct::Cut, Some(&error));
    Box::pin(database.writes().recover_after_failure()).await;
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

async fn finish_trim(
    flush: &mut super::flush::FlushWriter<'_>, epoch: AppendAuthority, prepared: Box<PreparedTrim>,
    successor: Option<AbortOnDropHandle<Result<UploadedCut>>>,
) -> Result<CutStep> {
    flush.trim_prepared(epoch, *prepared).await?;
    Ok(successor.map_or(CutStep::Retire, |task| CutStep::Handoff(CutTask::Files { epoch, task })))
}

/// Takes the step after a finished cut step. A checkpoint step follows its files or another checkpoint step
/// (`Advance`); a successor's files follow only a finished trim, a checkpoint step (`Handoff`).
async fn advance_cut(database: &mut WriterCore, ready: Result<(AppendAuthority, CutReady)>, continuation: Continuation) -> Result<CutStep> {
    let (epoch, phase) = ready?;
    advance_phase(database, epoch, phase, continuation).await
}

async fn advance_phase(
    database: &mut WriterCore, epoch: AppendAuthority, phase: CutReady, continuation: Continuation,
) -> Result<CutStep> {
    let mut flush = database.settled_flush(epoch)?;
    let next = match phase {
        CutReady::Files(uploaded) => return plan_cut_tables(&mut flush, epoch, uploaded).await,
        CutReady::Tables(prepared) => flush.commit_tables(epoch, *prepared).await?.map(|cut| (CutWork::Image(cut), 0)),
        CutReady::Image(image, attempt) => Some((CutWork::Retention(image), attempt)),
        CutReady::Checkpoint(prepared, attempt) => commit_checkpoint(&mut flush, epoch, *prepared, attempt).await?,
        CutReady::Trim(prepared, successor) => return finish_trim(&mut flush, epoch, prepared, successor).await,
    };
    continue_checkpoint(database, epoch, next, continuation).await
}

/// The step that prepares the tables of the uploaded files. Files of a cut that is no longer pending end it.
async fn plan_cut_tables(
    flush: &mut super::flush::FlushWriter<'_>, epoch: AppendAuthority, uploaded: UploadedCut,
) -> Result<CutStep> {
    let Some(plan) = flush.plan_tables(uploaded).await? else { return Ok(CutStep::Retire) };
    let task = rtdb_effects::task::spawn(async move { Ok(CutReady::Tables(Box::new(plan.prepare().await?))) });
    Ok(CutStep::Advance(CutTask::Checkpoint { epoch, task: AbortOnDropHandle::new(task), intake: CutIntake::Concurrent }))
}

/// Publishes the checkpoint, and answers the work that is left with the attempt that it is counted as.
async fn commit_checkpoint(
    flush: &mut super::flush::FlushWriter<'_>, epoch: AppendAuthority, prepared: PreparedCut, attempt: usize,
) -> Result<Option<(CutWork, usize)>> {
    Ok(flush.commit_cut(epoch, prepared).await?.map(|retry| (retry, writer_w31_step::next_attempt(attempt))))
}

async fn continue_checkpoint(
    database: &mut WriterCore, epoch: AppendAuthority, next: Option<(CutWork, usize)>, continuation: Continuation,
) -> Result<CutStep> {
    let Some((work, attempt)) = next else { return Ok(CutStep::Retire) };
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
    let (finished, event) = cut_taken(stepped, prior);
    let effects = plan_step::cut_effects(
        event == CutEvent::Handoff, event == CutEvent::Advance,
        matches!(&finished, Ok(Some(_))), finished.is_ok(),
    );
    let now = clock.now();
    if event != CutEvent::Advance { waiting.observed = None; }
    database.flush_cut.flow.advance(now, used, phase, effects.note_space, finished.is_ok());
    note_cut(database, finished.as_ref().err(), effects, now, used);
    settle_cut_step(database, status, finished, effects, started).await
}

/// The task that the slot goes on with after a step, and the event of the cut machine. A step that failed retires the cut.
fn cut_taken(stepped: Result<CutStep>, prior: Option<CutPhase>) -> (Result<Option<CutTask>>, CutEvent) {
    match stepped {
        Ok(step) => {
            let (task, event) = step.taken(prior);
            (Ok(task), event)
        }
        Err(error) => (Err(error), CutEvent::Retire),
    }
}

/// Tells the flow and the space watch what [`plan_step::cut_effects`] found due after a step.
fn note_cut(database: &mut WriterCore, refused: Option<&Anomaly>, effects: plan_step::CutEffects, now: Tick, used: u64) {
    if effects.record_overlap {
        database.flush_cut.flow.begin(now, used);
        tracing::debug!(target: "rtdb::writer::flow", overlapping_uploads = 1u64);
    }
    // A step before the last one says nothing yet: the next one can still be refused.
    if effects.note_space { database.note_space(SpaceAct::Cut, refused); }
    if effects.keep_task { database.begin_space(SpaceAct::Cut); }
}

/// The phase of the cut whose step ended, and the name that the flow records it under. A step that failed has none.
fn cut_told(ready: &Result<(AppendAuthority, CutReady)>) -> (Option<CutPhase>, &'static str) {
    let Ok((_, step)) = ready else { return (None, "failed") };
    (Some(step.phase()), step.name())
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
    end_cut(database, status, finished.err(), effects.recover_after_failure, started).await;
    None
}

/// Closes a cut that goes on with no step, and recovers the writer from what it left.
async fn end_cut(database: &mut WriterCore, status: &Observations, refused: Option<Anomaly>, recovers: bool, started: Tick) {
    let clock = database.monotonic();
    if let Some(error) = refused {
        tracing::warn!(code = error.code.name, "A flush cut did not finish; the next group resumes it");
    }
    if recovers {
        Box::pin(database.writes().recover_after_failure()).await;
    }
    status.publish(database);
    tracing::debug!(target: "rtdb::writer::commit",
        finish_cut_us = clock.now().saturating_duration_since(started).as_micros() as u64);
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
            Self::Catalog => publish_catalog_gap(database, epoch).await,
            Self::Derived(_, record, reply) => {
                let result = Box::pin(database.flush_writer().publish_derived(*record)).await;
                ports::finish(database, status, reply, result);
            }
        }
        Box::pin(database.writes().recover_after_failure()).await;
        status.publish(database);
        tracing::debug!(target: "rtdb::writer::commit",
            publication_turn_us = clock.now().saturating_duration_since(started).as_micros() as u64);
    }
}

async fn publish_catalog_gap(database: &mut WriterCore, epoch: AppendAuthority) {
    if let Err(error) = Box::pin(database.flush_writer().publish_catalog(epoch)).await {
        tracing::warn!(code = error.code.name, "A catalog-only root after a flush cut was not published; the next gap retries it");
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
fn deadline_or_now(erase: rtdb_storage_encoding::coord::Version, deadline: Result<Timestamp>) -> Timestamp {
    deadline.unwrap_or_else(|error| {
        tracing::error!(metric = "rtdb_erasure_deadline_unknown", erase = erase.0, code = error.code.name,
            "An erasure rewrite's deadline is unknown; it is admitted as due now");
        Timestamp::MIN
    })
}

/// The sections of a birth record: the schemas that it inherits, and the census that it names.
fn birth_sections(
    inherited: Option<rtdb_history::admission::SchemaAdmitted>, census: Option<&super::StoredBirthCensus>,
) -> Result<RecordSections> {
    let mut sections = Vec::new();
    if let Some(admission) = inherited {
        sections.push(rtdb_storage_encoding::schema::Framed::encode(&admission)?);
    }
    if let Some(birth) = census {
        sections.push(birth.section.clone());
    }
    RecordSections::plain(rtdb_history::Entry::new(sections)?)
}

/// The enrollment that `pin` renews, where the held pin covers all that it acknowledges and no record is owed. A renewal of a
/// pin that is not held is refused.
fn acknowledged_enrollment(
    meta: &rtdb_fold_persisted::history::DbHead, pin: &rtdb_fold_persisted::sections::HistoryPin,
) -> Result<Option<Version>> {
    let Some(enrollment) = pin.original_at else { return Ok(None) };
    let held = meta.pin(&pin.name)
        .filter(|held| desk_step::same_pin(
            held.at, held.cursor_started.map(|time| time.0), held.expires.0,
            enrollment.0, pin.cursor_started, pin.expires,
        ))
        .ok_or_else(|| Anomaly::from_code(rtdb_fold_contract::errors::CUT_RETIRED, "The cursor pin has lapsed"))?;
    Ok(pin.after.filter(|requested| held.covers_acknowledgement(*requested)).map(|_| enrollment))
}

/// Where the history that a cursor pin holds was enrolled first, which is `version` for a new one.
fn enrolled_at(pin: &rtdb_fold_persisted::sections::HistoryPin, version: Version) -> Version {
    Version(desk_step::pin_enrollment(pin.original_at.map(|at| at.0), version.0))
}

impl DerivedClass {
    /// `rewrite` is what [`rtdb_maintenance::cap_rewrite`] answered for `record`.
    pub(super) fn of(
        record: &PublishRecord, deadline_of: impl Fn(rtdb_storage_encoding::coord::Version) -> Result<Timestamp>, rewrite: Option<CapRewrite>,
    ) -> Self {
        let publication = record.publication();
        let erase = publication_turn::absorbed(record.is_derived(), publication.absorbs_erase);
        let purpose = publication_turn::purpose_of(
            erase.is_some(), rewrite.map(|rewrite| matches!(rewrite, CapRewrite::First)),
            publication.horizon.is_some(), publication.tail.is_some(), publication.inputs.len(), publication.outputs.len(),
        );
        Self::serving(purpose, erase.map_or(Timestamp::MIN, |erase| deadline_or_now(erase, deadline_of(erase))))
    }

    /// The class of `purpose`. Only an erasure has a deadline.
    fn serving(purpose: Purpose, deadline: Timestamp) -> Self {
        match purpose {
            Purpose::Erasure => Self::Erasure { deadline },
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

/// Derived publications held by a cut and the shared signal for callers observing its completion.
pub(super) struct Waiting<P = PreparedPublication> {
    line: TurnLine<(DerivedClass, Box<P>, Reply<CatalogDecision>)>,
    observed: Option<watch::Sender<()>>,
    #[cfg(test)]
    held: Arc<std::sync::atomic::AtomicUsize>,
}

impl<P> Default for Waiting<P> {
    fn default() -> Self {
        Self {
            line: TurnLine::new(),
            observed: None,
            #[cfg(test)]
            held: Arc::default(),
        }
    }
}

impl Waiting {
    /// One sender for all observers of this cut. Dropping it wakes even a caller that
    /// has not yet started polling its receiver. No observer holds a publication slot.
    fn observe(&mut self) -> watch::Receiver<()> {
        self.observed.get_or_insert_with(|| watch::Sender::new(())).subscribe()
    }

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
        self.observed = None;
        #[cfg(test)]
        self.held.store(0, std::sync::atomic::Ordering::SeqCst);
        self.line.drain().into_iter().map(|(_, held)| held).collect()
    }
}

/// The options of one attempt. It hears where it was decided through `decided`, not through the caller's hook.
fn attempt_options(options: &AdapterSubmitOptions, decided: oneshot::Sender<Decided>) -> AdapterSubmitOptions {
    AdapterSubmitOptions {
        commit_requirement: options.commit_requirement,
        serving_scope: options.serving_scope.clone(),
        require_dedicated_turn: options.require_dedicated_turn,
        basis_generation: options.basis_generation,
        versions: options.versions.clone(),
        decided: Some(Box::new(move |place| drop(decided.send(place)))),
        ..Default::default()
    }
}

enum Attempt<T> {
    Retry,
    Answered(Result<(Receipt, T)>),
}

pub(super) struct Reordering {
    caller_end: Option<Timestamp>,
    deadline: Option<Tick>,
}

impl Reordering {
    pub(super) fn new(caller_end: Option<Timestamp>) -> Self {
        Self { caller_end, deadline: None }
    }

    /// Whether `refusal` orders its submission again after a wait ([`WriterHandle::reorder`]).
    pub(super) fn waits_on(refusal: &Anomaly) -> bool {
        refusal.code == rtdb_tx_contract::errors::RESERVATION_DEFERRED
    }

    /// Whether `refusal` orders its submission again after it looked up the units that it lacked ([`WriterHandle::look_up`]).
    pub(super) fn looks_up(refusal: &Anomaly) -> bool { refusal.code == rtdb_domain::errors::ERASES_NOT_KNOWN }

    fn deadline(&mut self, now: Tick, wall_micros: i64) -> Tick {
        let end = reorder_park_end(now, wall_micros, self.caller_end, self.deadline);
        self.deadline = Some(end);
        end
    }

}

fn reorder_caller_end(
    within: Option<rtdb_submit::submit::HistoryWindow>, grant: Option<rtdb_submit::submit::SubmitGrant>,
) -> Option<Timestamp> {
    rtdb_storage_encoding::tighter_limit::tighter_limit(within.and_then(|within| within.before()), grant.map(|grant| grant.expiry))
}

fn reorder_park_end(
    now: bijection_effects::Tick, wall_micros: i64, caller_end: Option<Timestamp>,
    previous_end: Option<bijection_effects::Tick>,
) -> bijection_effects::Tick {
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
}

/// Whether an order from SQL only puts rows, whichever branch it takes.
fn puts_only_rows(request: &GuardedWrite) -> bool {
    use rtdb_tx::transact::RowEffect;

    desk_step::edits_only_rows(request.adapter.is_some(), !request.then.catalog.is_empty(), !request.otherwise.catalog.is_empty())
        && request.then.rows.iter().chain(request.otherwise.rows.iter()).all(|row| matches!(row, RowEffect::Put { .. }))
}

impl Planned {
    pub(super) fn holding(self, admission: Admission) -> Self {
        match self {
            Self::Append(write) => Self::Append(Append { _admission: Some(admission), ..write }),
            unstaged @ Self::Answer(_) => unstaged,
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
    leave: leave::LeaveAsks,
    #[cfg(test)]
    pub(super) waiting_held: Arc<std::sync::atomic::AtomicUsize>,
    #[cfg(test)]
    pub(super) preparations: Arc<crate::pipeline::test_support::gated::Preparations>,
    #[cfg(test)]
    pub(super) burst_limit: Option<usize>,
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
            leave: leave::LeaveAsks::default(),
            #[cfg(test)]
            waiting_held: Arc::default(),
            #[cfg(test)]
            preparations: crate::pipeline::test_support::gated::Preparations::new(),
            #[cfg(test)]
            burst_limit: None,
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
        &self, request: &GuardedWrite, scope: Option<WriteAuthority>, prepared: Option<&Prefetched>,
    ) -> Result<Option<Recorded<rtdb_tx::transact::RetryVerdict>>> {
        self.admit_retry(request).await?;
        let namespace = scope.map(|scope| scope.receipt_namespace);
        let applied = self.database.applied_prefix()?;
        let state = self.database.durable_transactions().map_err(Anomaly::with_prior_use_unknown)?;
        if let Some(verdict) = self.prepared_verdict(state, request, namespace, prepared)? {
            return Ok(verdict.map(|verdict| Recorded::at(applied, verdict)));
        }
        let validates_only = request.validates_only();
        let state = state.clone();
        let request = request.clone();
        let buffers = Arc::clone(&self.database.buffers);
        let mut admission = Admission::read(&self.database.options.memory).map_err(|error| unread_retry(validates_only, error))?;
        Box::pin(decisions::read_task(async move {
            read_until(state.head(), &buffers, &mut admission, BTreeSet::new(),
                |reads| state.retry_receipt(reads, &request, namespace)).await
                .map(|(receipt, _)| receipt.map(|verdict| Recorded::at(applied, verdict)))
        })).await.map_err(|error| unread_retry(validates_only, error))
    }

    /// The verdict that the caller's own reads give, where they were read at exactly this ledger.
    fn prepared_verdict(
        &self, state: &TransactState, request: &GuardedWrite, namespace: Option<[u8; 32]>, prepared: Option<&Prefetched>,
    ) -> Result<Option<Option<rtdb_tx::transact::RetryVerdict>>> {
        let (Some(prepared), Some(writer)) = (prepared, self.database.seat.phase.writer()) else { return Ok(None) };
        if !plan_step::retry_ledger_matches(
            writer.pipeline.generation() == prepared.mark.generation,
            std::ptr::eq(state, writer.pipeline.durable()),
            prepared.durable.cut() == state.cut(),
        ) { return Ok(None); }
        let looked_up = state.retry_receipt(&prepared.durable, request, namespace)
            .map_err(|error| unread_retry(request.validates_only(), error))?;
        let Lookup::Found(verdict) = looked_up else { return Ok(None) };
        Ok(Some(verdict))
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

    async fn write_witness(&self, request: &GuardedWrite) -> Result<Option<rtdb_domain::time::TimeWindow>> {
        let Some(writer) = self.database.seat.phase.writer() else {
            if request.validates_only() { return Ok(None); }
            return Err(no_writer());
        };
        let through = writer.acknowledged;
        let window = self.database.log().time_window().await?;
        self.database.seat.witnessed.observe(through, window);
        Ok(Some(window))
    }
}

/// A failed lookup says nothing of what an earlier send of the key decided. Only a guard-only request has no such send.
fn unread_retry(validates_only: bool, error: Anomaly) -> Anomaly {
    if validates_only { error } else { error.with_prior_use_unknown() }
}

/// The generation of each of `models` that has a lifecycle row in `stored`. `model_of` answers the model row of a generation.
fn generations_of(
    stored: &ReadSet, table: &TableRef, models: &BTreeSet<rtdb_storage_encoding::id::Iid>,
    model_of: impl Fn(&RouterGenerationId) -> Result<rtdb_storage_encoding::id::Iid>,
) -> Result<BTreeMap<rtdb_storage_encoding::id::Iid, RouterGeneration>> {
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
        &mut self, erased_at: Version, models: BTreeSet<rtdb_storage_encoding::id::Iid>,
    ) -> Result<BTreeSet<RouterRetirement>> {
        let authority = self.refreshed_authority().await?;
        self.database.flush_writer().log_punctures(authority).await?;
        self.database.erasure_work().refresh_ledgers_now().await?;
        let erased = self.erased_generations(&models).await?;
        let mut retired = BTreeSet::new();
        for (model, generation) in erased {
            retired.insert(self.retire_router(authority, erased_at, model, &generation).await?);
        }
        Ok(retired)
    }

    /// The generation of each model that an erase names. Each of them has a lifecycle row, or the erase is refused.
    async fn erased_generations(
        &self, models: &BTreeSet<rtdb_storage_encoding::id::Iid>,
    ) -> Result<BTreeMap<rtdb_storage_encoding::id::Iid, RouterGeneration>> {
        let head = self.database.applied_head()?;
        let model_table = router_models_table();
        let table = router_generations_table();
        let mut admission = self.database.write_view().reserve_unpublished([&table].into_iter(), 0, Throttle::Never)?;
        let keys = BTreeSet::from([ReadKey::Range { table: table.clone(), lo: Vec::new(), hi: Vec::new() }]);
        let stored = prefetch(&head, &self.database.buffers, &keys, head.cut(), &mut admission).await?;
        let relevant = generations_of(&stored, &table, models, |id| Ok(head.snapshot().iids(&model_table).of(&router_row_id(id)?)))?;
        if !desk_step::models_found(relevant.len(), models.len()) {
            return Err(Anomaly::from_code(rtdb_index::errors::SECTION_MISSING, "The erase names a model with no lifecycle row"));
        }
        Ok(relevant)
    }

    /// Retires the generation of an erased model, unless a retirement after the erase stands already.
    async fn retire_router(
        &mut self, authority: AppendAuthority, erased_at: Version, model: rtdb_storage_encoding::id::Iid, generation: &RouterGeneration,
    ) -> Result<RouterRetirement> {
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
        Ok(RouterRetirement { database: self.database.database_id(), model, retired_at })
    }

    /// Commits one router change in its order. One that erases models also writes its ledger entry and raises its mark. It never
    /// waits for room under the unpublished limit, as [`WriteView::admit_resolution`] says of a resolution.
    pub(super) async fn apply_router(
        &mut self, writer_epoch: u64, planned: &rtdb_fold_core::erasure::LedgerMark, request: Request, looked_up: Option<&Arc<OwnAnswers>>,
    ) -> Result<Receipt> {
        self.require_retired_purge(&request).await?;
        let erases = erases_models(&request);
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

    /// A retirement is logged only once the erase that it names has purged the stored model.
    async fn require_retired_purge(&self, request: &Request) -> Result<()> {
        let Request::Router(RouterCommit { change: RouterChange::Retire { id, erased_at }, .. }) = request else { return Ok(()) };
        let model = self.database.applied_head()?.snapshot().iids(&router_models_table()).of(&router_row_id(id)?);
        self.require_router_purge(*erased_at, model).await
    }

    async fn require_router_purge(&self, erased_at: Version, model: rtdb_storage_encoding::id::Iid) -> Result<()> {
        use rtdb_erase_ledger::erase_ledger;
        let database = self.database.options.database;
        let domain = &self.database.options.domain;
        let store = self.database.store.as_ref();
        let (_, subjects) = erase_ledger::subjects(store, domain, database, erased_at.0).await?;
        let unlogged = erase_ledger::unlogged_punctures(store, domain, database, erase_ledger::LoggingDatabase(database)).await?;
        let subject_present = subjects.versions_of(&router_models_table()).is_some_and(|models| models.contains_key(&model));
        if !plan_step::router_purge_settled(subject_present, unlogged.contains(erased_at.0)) {
            return Err(Anomaly::from_code(rtdb_domain::errors::STAGED_INDEX_UNCOVERED, "The erase has not settled the router's stored model"));
        }
        Ok(())
    }

    async fn apply_router_once(
        &mut self, writer_epoch: u64, planned: &rtdb_fold_core::erasure::LedgerMark, kernel: Request, looked_up: Option<&Arc<OwnAnswers>>,
    ) -> Result<Receipt> {
        let erases = erases_models(&kernel);
        self.open_router_order(writer_epoch, erases).await?;
        let (key, scope_table) = router_order(&kernel)?;
        let family_mask_read = self.database.family_hold_mask_read()?;
        self.database.require_admitted(kernel.kind())?;
        let admission = admit_router(&self.database.write_view(), &kernel, erases)?;
        let authority = self.database.settled_prefix()?.authority;
        let witnessed = self.database.log().time_window().await?;
        let census_moment = self.database.census_moment_at(witnessed.upper())?;
        let stream = self.database.require_prefix()?.stream;
        let writer = self.database.seat.phase.writer_mut().ok_or_else(no_writer)?;
        let grant = writer.grant_witnessed(stream, &witnessed, census_moment, rtdb_tx::time_window::TimeWindow::OPEN)?;
        let (head, reads) = writer.pipeline.read_keys_for(&kernel, None)?;
        let frame = grant.frame().with_census_moment(census_moment.max(writer.pipeline.meta().census_fold().moment_time()))
            .with_witnessed_upper(witnessed.upper());
        let claims = VerifiedClaims::default();
        let context = rtdb_tx::decide::DecisionContext::for_kernel(frame, witnessed.lower().timestamp(), Timestamp::MIN, &claims);
        let resident = resident_router_head(&head, scope_table.as_ref(), looked_up).await?;
        let (decision, admission) = resolve_prefetched(
            &writer.pipeline, resident.clone(), &self.database.buffers, reads, admission,
            &kernel, context, Some(&resident),
        ).await?;
        let write = match stage_ordered(writer, decision, grant, authority, stream, family_mask_read)?.holding(admission) {
            Planned::Answer(unsent) => return unsent.answer(self.database).await.map(Answer::into_receipt),
            Planned::Append(write) => write,
        };
        let position = write.at;
        self.database.write_view().require_adapter_epoch(writer_epoch)?;
        self.require_router_not_overtaken(erases, planned).await?;
        let receipts = self.commit_one(authority, write).await?;
        submission::applied_receipt(&key.key, position, receipts).map(Answer::into_receipt)
    }

    /// Brings the writer up to its log before a router is decided. Only an erase of models runs where writes are refused.
    async fn open_router_order(&mut self, writer_epoch: u64, erases: bool) -> Result<()> {
        self.database.refresh().await?;
        self.database.write_view().require_adapter_epoch(writer_epoch)?;
        self.database.erasure_work().hold_family_closure().await?;
        if !erases { self.database.write_view().require_available_for_admission()?; }
        Ok(())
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
        #[cfg(test)]
        if let Some(limit) = self.database.write_state.burst_limit { return limit; }
        plan_step::adaptive_burst_capacity(DEFAULT_GROUP_SIZE, DEFAULT_GROUP_SIZE, MAX_ADAPTIVE_GROUP_SIZE, rtdb_log::MAX_APPEND_RECORDS)
    }

    pub(super) fn new_pipeline(&self) -> Result<SpeculativeHead> {
        self.pipeline_from(self.database.require_prefix()?)
    }

    /// A pipeline whose durable state is `state` captured at its own head, with nothing in flight.
    pub(super) fn pipeline_from(&self, state: &super::Committed) -> Result<SpeculativeHead> {
        let durable = TransactState::captured(state)?.with_legal_erasure_bound(self.database.options.legal_erasure_bound);
        let erasures = Arc::clone(self.database.erasure_reader.require_reading()?.erasures());
        SpeculativeHead::new(
            durable, erasures, self.burst_capacity().saturating_mul(submission::APPEND_WINDOW.batches),
            self.database.store.keys().entropy().as_ref(),
        )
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
            seat: Arc::clone(self.database.db_log.seat().ok_or_else(no_writer)?),
            admission: self.database.admission(),
            place: self.database.options.place.clone(),
            leave: self.database.write_state.leave.clone(),
            hold_gate: writer.hold_gate.clone(),
            memory: Arc::clone(&self.database.options.memory),
            due_reporter: self.database.options.due_reporter.clone(),
            row_expiry: self.database.row_expiry.clone(),
            wall: Arc::clone(&self.database.options.wall),
            writer_epoch,
            next: writer.acknowledged.next().ok_or_else(rtdb_log::errors::exhausted)?,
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
        &mut self, writer_epoch: AppendAuthority, serving: Serving, restore_time_fence: Timestamp,
    ) -> Result<()> {
        let state = self.database.require_prefix()?;
        let head = Lsn(serving.head());
        let pipeline = self.database.write_view().new_pipeline()?;
        let (decided, next) = recovery::resume_position(state.stream, head, Version(pipeline.decided_through()))?;
        let sequencer = sequencer::home(decided);
        let writer = Speculation {
            writer_epoch,
            pipeline,
            restore_time_fence,
            idle_since: self.database.options.monotonic.now(),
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
        &mut self, key: &rtdb_domain::retry_identity::RetryIdentity, namespace: Option<[u8; 32]>, anchor: rtdb_storage_encoding::id::Place, wanted: rtdb_tx_contract::receipt::ReceiptMatch,
    ) -> Result<Receipt> {
        self.base_anchored_receipt(AnchoredReceipt { key, namespace, anchor, wanted }).await
    }

    async fn base_anchored_receipt(&mut self, query: AnchoredReceipt<'_>) -> Result<Receipt> {
        let AnchoredReceipt { key, namespace, anchor, wanted } = query;
        if desk_step::home_key_lookup(anchor.is_home(), matches!(wanted, rtdb_tx_contract::receipt::ReceiptMatch::Key)) {
            return self.tx_status_in(key, namespace.map(WriteAuthority::new)).await;
        }
        let current = self.database.refresh_receipts().await.map_err(Anomaly::with_prior_use_unknown)?;
        if self.database.write_view().is_deciding(namespace, key) { return Err(crate::speculation::pending_error()); }
        // Only a live key needs the point read. A failed refresh cannot certify even expiry.
        let applied = self.database.applied_prefix()?;
        let found = self.database.write_view()
            .durable_lookup(BTreeSet::new(), |state, set| state.anchored_tx_status(set, key, namespace, anchor, wanted)).await
            .map(|(receipt, _)| receipt);
        let answer = Recorded::at(applied, found).answer(&current)?.map_err(unread_status);
        self.tell_status(answer).await
    }

    async fn tell_status(&mut self, answer: Result<Receipt>) -> Result<Receipt> {
        match answer {
            Ok(receipt) => Ok(self.tell(receipt).await?),
            Err(error) => {
                if let Some(position) = self.awaited_notice(&error)? { self.hear_notice(position).await?; }
                Err(error)
            }
        }
    }

    /// Where the erase was ordered whose notice an unverifiable retry waits for, if it waits for one.
    fn awaited_notice(&self, error: &Anomaly) -> Result<Option<u64>> {
        let rtdb_value::error::Kind::Conflict(rtdb_value::error::ConflictKind::RetryUnverifiable { position }) = error.kind else { return Ok(None) };
        let owed = self.database.require_prefix()?.transactions.owed_notice().map(|owed| owed.at().0);
        Ok(plan_step::retry_waits_for_notice(position, owed).then_some(position))
    }

    async fn hear_notice(&mut self, position: u64) -> Result<()> {
        if self.database.authority().is_ok() {
            self.database.erasure_work().finish_owed_erasure().await.map_err(Anomaly::with_prior_use_unknown)?;
        }
        self.database.erasure().require_told(position).await?;
        Ok(())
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

    async fn tx_status_in(
        &mut self,
        key: &rtdb_domain::retry_identity::RetryIdentity,
        scope: Option<WriteAuthority>,
    ) -> Result<Receipt> {
        let current = self.database.refresh_receipts().await.map_err(Anomaly::with_prior_use_unknown)?;
        let answer = self.database.write_view().current_tx_status(key, scope).await?.answer(&current)?.map_err(unread_status);
        self.tell_status(answer).await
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
        let Ok(epoch) = self.database.authority() else { return Ok(()) };
        let erased = self.database.erasure_work().finish_owed_erasure().await;
        if let Err(error) = self.database.archive_feed(epoch).archive(Lsn(u64::MAX)).await {
            tracing::warn!(database = %self.database.options.database, code = error.code.name,
                "Kept log packets were not archived on writer exit");
        }
        erased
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

    /// Asks the log for the time, and refuses where another writer took the seat before it answered. The reading goes into the
    /// next record.
    pub(super) async fn sample_under(&mut self, epoch: AppendAuthority) -> Result<rtdb_domain::time::TimeWindow> {
        let through = self.database.seat.phase.writer().ok_or_else(no_writer)?.acknowledged;
        let window = self.database.log().time_window().await?;
        let current = self.database.authority()?;
        if !plan_step::epoch_matches(current.epoch.0, epoch.epoch.0) { return Err(no_writer()); }
        self.database.seat.witnessed.observe(through, window);
        Ok(window)
    }

    /// The latest time that the committed head witnesses.
    fn head_floor(&self) -> Result<Timestamp> {
        let head = self.database.require_prefix()?.transactions.head();
        Ok(Timestamp(beacon_step::head_floor(head.meta.witnessed_lo().map(|lo| lo.0), head.cut().system_time.0)))
    }

    /// The bound that the next record folds, if it is above every bound that the log records.
    fn pending_bound(&self) -> Option<i64> { self.database.seat.witnessed.pending_lower().map(|bound| bound.as_micros()) }

    /// Appends a Beacon, which folds the pending bound, and answers its version.
    async fn append_idle_beacon(&mut self, epoch: AppendAuthority) -> Result<Version> {
        let write = self.reserve_control(epoch, Record::Beacon)?;
        let at = write.version;
        self.commit_one(epoch, write).await?;
        self.database.seat.phase.writer_mut().ok_or_else(no_writer)?.idle_since = self.database.options.monotonic.now();
        Ok(at)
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
        let epoch = self.refreshed_authority().await?;
        if !self.samples_idle_time(after, through)? { return Ok(None); }
        self.sample_under(epoch).await?;
        let Some(floor) = self.idle_witness_floor(after, through)? else { return Ok(None) };
        let at = self.append_idle_beacon(epoch).await?;

        // Declared loss starts at a checkpoint even if no keeper can supply the committed log tail.
        self.publish_head(epoch).await?;
        let committed_lo = self.database.require_prefix()?.transactions.head().meta.witnessed_lo();
        Ok(beacon_step::idle_mark(committed_lo.map(|lo| lo.0), floor.0).map(|lo| IdleMark { at, time: Timestamp(lo) }))
    }

    /// The authority of the settled prefix, once the writer has read its log to the end.
    async fn refreshed_authority(&mut self) -> Result<AppendAuthority> {
        self.database.refresh().await?;
        Ok(self.database.settled_prefix()?.authority)
    }

    /// Whether the log is asked for the time on behalf of a reader that waits for `through`.
    fn samples_idle_time(&self, after: Version, through: Version) -> Result<bool> {
        const IDLE_INTERVAL: std::time::Duration = std::time::Duration::from_secs(1);
        if !self.asks_owner_time(after, through)? { return Ok(false); }
        let writer = self.database.seat.phase.writer().ok_or_else(no_writer)?;
        let idle = self.database.options.monotonic.now() - writer.idle_since;
        Ok(has_rested(idle.as_nanos(), IDLE_INTERVAL.as_nanos()))
    }

    /// The time that the head witnesses already, where the reader still waits and a Beacon would witness a later one.
    fn idle_witness_floor(&self, after: Version, through: Version) -> Result<Option<Timestamp>> {
        if !self.asks_owner_time(after, through)? { return Ok(None); }
        let floor = self.head_floor()?;
        Ok(raises_witness(self.pending_bound(), floor.0).then_some(floor))
    }

    async fn advance_receipt_witness(&mut self, horizon: Timestamp) -> Result<ReceiptWitness> {
        let epoch = self.refreshed_authority().await?;
        if let Some(outcome) = self.ensure_horizon_published(epoch, horizon).await? { return Ok(outcome); }
        let window = self.sample_under(epoch).await?;
        if let Some(outcome) = self.ensure_horizon_published(epoch, horizon).await? { return Ok(outcome); }
        match self.judge_horizon(horizon, window.upper())? {
            HorizonStep::Append => self.append_receipt_witness(epoch, horizon).await,
            HorizonStep::RetrySoon => Ok(ReceiptWitness::RetrySoon),
            HorizonStep::NotDue => Ok(ReceiptWitness::NotDue),
        }
    }

    fn judge_horizon(&self, horizon: Timestamp, upper: Timestamp) -> Result<HorizonStep> {
        let floor = self.head_floor()?;
        // Without a pending bound the log records one that is as high as the reading, so no Beacon would raise it.
        Ok(horizon_step(horizon.0, floor.0, self.pending_bound().unwrap_or(floor.0), upper.0))
    }

    async fn append_receipt_witness(&mut self, epoch: AppendAuthority, horizon: Timestamp) -> Result<ReceiptWitness> {
        let at = self.append_idle_beacon(epoch).await?;
        self.publish_head(epoch).await?;
        let (committed_ok, published_ok) = (self.committed_reaches(horizon)?, self.published_reaches(horizon)?);
        Ok(if plan_step::horizon_visible(committed_ok, published_ok) { ReceiptWitness::Advanced(at) } else { ReceiptWitness::RetrySoon })
    }

    /// Appends the birth record and answers the packet that holds it.
    pub(super) async fn append_genesis(
        &mut self, writer_epoch: AppendAuthority, genesis: rtdb_tx::log_entry::GenesisAppend,
    ) -> Result<rtdb_log::CommittedPacket> {
        let inherited = self.inherited_admission(&genesis)?;
        let at = self.database.seat.phase.writer().ok_or_else(no_writer)?.next;
        let census = self.database.persist_birth_census(writer_epoch, at).await?;
        let sections = birth_sections(inherited, census.as_ref())?;
        let mut write = self.reserve_control(writer_epoch, Record::Beacon)?;
        write.carry(sections);
        write.genesis = Some(genesis);
        self.commit_one(writer_epoch, write).await?;
        if let Some(birth) = &census {
            self.database.claim_birth_census(at, birth).await?;
        }
        self.database.kept_packets.holding(at).ok_or_else(|| order_error("The committed birth record was not kept"))
    }

    /// The schemas that a fork's birth admits for its parent. No other birth inherits any.
    fn inherited_admission(
        &self, genesis: &rtdb_tx::log_entry::GenesisAppend,
    ) -> Result<Option<rtdb_history::admission::SchemaAdmitted>> {
        if !matches!(genesis, rtdb_tx::log_entry::GenesisAppend::Forked) { return Ok(None); }
        self.database.require_prefix()?.transactions.head().meta.inherited_birth_admission()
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
        if let Some(enrollment) = acknowledged_enrollment(&meta, &pin)? { return Ok(enrollment); }
        let at = self.database.seat.phase.writer().ok_or_else(no_writer)?.next;
        let version = self.database.require_prefix()?.stream.version(at)?;
        let section = rtdb_storage_encoding::schema::Framed::encode(&pin)?;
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
    ) -> Result<()> {
        let sections = RecordSections::plain(sections)?;
        let mut write = self.reserve_control(writer_epoch, Record::Beacon)?;
        write.carry(sections);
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
            rtdb_storage_encoding::schema::Framed::encode(&admission)?,
        ])?;
        self.append_sections(writer_epoch, sections).await
    }

    pub(super) async fn admit_revocation_schemas(&mut self, writer_epoch: AppendAuthority) -> Result<()> {
        use rtdb_fold_persisted::history::PrincipalRevocationCheckpoint;
        use rtdb_storage_encoding::schema::Schema;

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
    ) -> Result<Option<rtdb_frame_evidence::frame_header::RestoredRecordOpening>> {
        Box::pin(async move {
            let sections = RecordSections::plain(sections)?;
            let mut write = self.reserve_control(writer_epoch, Record::Beacon)?;
            write.carry(sections);
            self.land(writer_epoch, vec![write]).await.map(|(_, restore_opening)| restore_opening)
        }).await
    }

    fn reserve_control(&mut self, writer_epoch: AppendAuthority, record: Record) -> Result<Append> {
        self.database.authority()?;
        if matches!(record, Record::Extension(_)) {
            return Err(rtdb_format_keys::log_record::extension_unsupported());
        }
        let writer = self.database.seat.phase.writer_mut().ok_or_else(no_writer)?;
        let at = writer.reserve()?;
        writer.pipeline.next_generation();
        let version = self.database.require_prefix()?.stream.version(at)?;
        Ok(Append::undecided(version, at, writer_epoch.epoch, record))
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
            return Err(rtdb_format_keys::log_record::extension_unsupported());
        }
        let mut writes = Vec::with_capacity(records.len());
        for record in records {
            writes.push(self.reserve_control(writer_epoch, record)?);
        }
        self.commit_reserved(writer_epoch, writes).await
    }
}

fn unplaced_receipt(detail: &'static str) -> Anomaly {
    Anomaly::from_code(rtdb_value::error::Kind::Unavailable(rtdb_value::error::UnavailableKind::Unavailable).code(), detail)
}

/// Refuses a chain of losses that does not lead, each to the next, to the database of `head`.
fn require_continued_loss(head: &HeadState, chain: &[rtdb_reclaim_ledger::collection::ContinuedLoss]) -> Result<()> {
    let linked = chain.iter().zip(chain.iter().skip(1)).all(|(lost, next)| lost.successor() == next.database());
    let last = chain.last().map(|loss| (loss.database().as_u128(), loss.successor().as_u128()));
    let database = u128::from_be_bytes(head.cut().basis.database_id());
    let predecessor = head.meta.succeeds_loss().map(u128::from_be_bytes);
    if !plan_step::continues_loss_step(linked, last, database, predecessor) {
        return Err(unplaced_receipt("This database does not continue the lost history"));
    }
    Ok(())
}

impl WriteView<'_> {
    /// The receipt recorded under `namespace`, or its proved absence, both under the evidence `current`.
    pub(crate) async fn original_receipt(
        &self, current: &ReceiptsNow, key: &rtdb_domain::retry_identity::RetryIdentity, namespace: [u8; 32], anchor: rtdb_storage_encoding::id::Place,
    ) -> Result<Option<Receipt>> {
        let Some(receipt) = self.recorded_original(current, key, namespace, anchor).await? else { return Ok(None) };
        Ok(Some(receipt))
    }

    /// The receipt that a lost history recorded under `namespace` and this database inherited, or `None` when the surviving
    /// history holds none. `chain` holds the losses from the first lost database to the one that this database continues. A
    /// receipt that this database cannot place on that history is refused.
    pub(crate) async fn inherited_receipt(
        &self, current: &ReceiptsNow, chain: &[rtdb_reclaim_ledger::collection::ContinuedLoss], key: &rtdb_domain::retry_identity::RetryIdentity,
        namespace: [u8; 32], anchor: rtdb_storage_encoding::id::Place,
    ) -> Result<Option<Receipt>> {
        let head = self.database.applied_head()?;
        require_continued_loss(&head, chain)?;
        let Some(receipt) = self.recorded_original(current, key, namespace, anchor).await? else { return Ok(None) };
        let successors: Vec<_> = chain.iter().map(|loss| loss.successor().into_bytes()).collect();
        if !rtdb_fold_core::ancestry::Ancestor::inherits_origin(
            head.meta.ancestors(), &successors, receipt.basis.database_id(), receipt.basis.position(),
        ) {
            return Err(unplaced_receipt("The receipt under this key is not on the lost history"));
        }
        Ok(Some(receipt))
    }

    async fn recorded_original(
        &self, current: &ReceiptsNow, key: &rtdb_domain::retry_identity::RetryIdentity, namespace: [u8; 32], anchor: rtdb_storage_encoding::id::Place,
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
    pub(super) async fn current_tx_status(&self, key: &rtdb_domain::retry_identity::RetryIdentity, scope: Option<WriteAuthority>) -> Result<Recorded<Result<Receipt>>> {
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

    /// The refusal of a request whose key holds the receipt of another one. It tells of that write, so an erase waits for
    /// its masking mark here as in a status.
    pub(super) async fn retry_conflict(&self, receipt: Receipt) -> Anomaly {

        if self.tells_of_own_erase(&receipt)
            && let Err(pending) = self.database.erasure().require_told(receipt.basis.position()).await
        {
            return pending.into();
        }

        rtdb_tx::ledger::SubmitRefusal::KeyConflict { receipt }.into()
    }

    pub(super) fn log_budget(&self) -> Result<LogBudget> {
        let state = self.database.require_prefix()?;
        Ok(LogBudget {
            byte_limit: self.database.options.log_quota_bytes,
            retained_bytes: state.retained_bytes(),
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
            version,
            at,
            admit_before: None,
            claim_end: None,
            family_mask_read: rtdb_fold_core::erasure::LedgerMark::empty(),
            decision: None,
            _admission: None,
            armed_expiry_micros: None,
            entry: entry_step::fresh(epoch, record, Default::default(), Default::default()),
        }
    }
}

/// The candidate that a decision appends, or the answer that it gives without an append.
fn ordered_candidate(decision: SpeculationDecision) -> Result<std::result::Result<UnpublishedDecision, Unsent>> {
    match decision {
        SpeculationDecision::Append(candidate) => Ok(Ok(candidate)),
        SpeculationDecision::Answer(receipt) => Ok(Err(Unsent::Judged(receipt))),
        SpeculationDecision::NotYet { retry_after } => Err(rtdb_tx::time_window::window_pending(retry_after)),
        SpeculationDecision::NeedReads(_) => Err(order_error("A decision asked for reads after its read rounds ended")),
        SpeculationDecision::Publication(_) => Err(order_error("A transaction request produced a publication decision")),
    }
}

fn first_armed_expiry(candidate: &UnpublishedDecision) -> Option<i64> {
    candidate.write().automatic_expiries().iter().fold(None, |held, (entry, armed)| {
        desk_step::earliest_step(held, armed.then_some(entry.at_micros))
    })
}

/// Installs an admitted transaction candidate and takes its grant in the same writer turn.
fn stage_ordered(
    writer: &mut Speculation, decision: SpeculationDecision, grant: super::sequencer::Grant,
    writer_epoch: AppendAuthority, stream: FrameCoordinates,
    family_mask_read: rtdb_fold_core::erasure::LedgerMark,
) -> Result<Planned> {
    let candidate = match ordered_candidate(decision)? {
        Ok(candidate) => candidate,
        Err(unsent) => return Ok(Planned::Answer(unsent)),
    };
    let version = Version(candidate.cut().basis.position());
    let next = writer.after_grant(stream, grant, version)?;
    let at = writer.next;
    let armed_expiry_micros = first_armed_expiry(&candidate);
    let decision = writer.pipeline.stage_decided(candidate)?;
    writer.take_grant(grant, next);
    Ok(Planned::Append(Append {
        family_mask_read,
        decision: Some(decision),
        armed_expiry_micros,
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
    use rtdb_storage_encoding::schema::Schema;
    let beside_batch = sections.section(rtdb_fold_persisted::sections::TxBatch::NAME).is_some();
    let controls = sections.sections().iter()
        .filter(|section| anchors_itself(section, beside_batch))
        .map(|section| Anchor::Control { section: section.clone(), version });
    turn_anchor(record).into_iter().chain(controls).collect()
}

fn turn_anchor(record: &Record) -> Option<Anchor> {
    match record {
        Record::Reservation(record) => Some(Anchor::Reservation(record.clone())),
        _ => None,
    }
}

fn anchors_itself(section: &rtdb_history::Section, beside_batch: bool) -> bool {
    use rtdb_storage_encoding::schema::Schema;
    SectionFamily::of(section.family()).is_some_and(SectionFamily::is_control)
        && desk_step::anchors_alone(section.family() == rtdb_fold_persisted::history::StagingRootEdit::NAME, beside_batch)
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
        let (reads, resolved) = snapshot.prefetch(&Arc::new(request.clone()), features, claims, None, None,
            Some(self.database.authority()?.epoch), &self.database.buffers, &mut admission, None).await?;
        Ok(Prefetched { mark: snapshot.mark, durable, reads, resolved, admission })
    }
}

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

/// A suspension admits only a single typed submit without an alternative whose operations all erase.
/// Pool ingress uses the same [`rtdb_query::submit::erases_only`] check to wake a suspended database.
pub(super) fn transact_kind(request: &GuardedWrite) -> RequestKind {
    let candidate = scope_step::erasure_candidate(request.adapter_submit(), request.otherwise.is_empty());
    let Some((_, submit)) = candidate else { return RequestKind::Write };
    let erase_only = rtdb_query::submit::erases_only(&submit.ops);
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
        use crate::pipeline::seat::{Health, WriterMode};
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
            &mut writer.seat.phase.occupant_mut().unwrap().mode, WriterMode::Recovering,
        );
        {
            writer.seat.phase.recover();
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
