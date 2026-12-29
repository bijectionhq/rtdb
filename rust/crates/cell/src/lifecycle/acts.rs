//! Passive lifecycle executor (`LifecycleActs`) over [`Residency`] and per-database [`Tenancy`]
//! Monitors, running ordered plans from pure `decide` and [`SealPlan`]
//! (Pass C §1.3, §1.6, §2, §3.2, §3.3, T11a-C, T18, and binding Amendment 8).
//!
//! Plan execution order is strictly enforced:
//! 1. Cover report (before seal, omitted only when cover adds nothing)
//! 2. Seal / `Standing` CAS under the database's single [`Tenancy`] turn
//!    (a writer that withdrew over a fault in its log aborts before an `End` seal, and its incident is recorded)
//! 3. Record writes (terminal-seal evidence, drop record, birth binding, the pool name)
//! 4. Exact report (ALWAYS before returning the outcome so it precedes the request's receipt)
//! 5. Hygiene steps (propagating all read errors; I05-07, I05-08).

#[path = "acts_w50_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod acts_w50_step;

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use rtdb_cell_membership::dispatch::DispatchBudget;
use rtdb_cell_registers::standing::errors::STANDING_STATE;
use rtdb_history::{attachment::tenant_access::TenantAccess, lineage::{BirthStatement, BirthTerms}, succession::Succession};
use rtdb_store::register::{Cell, Db, Pool};
use rtdb_log::CommittedPacket;
use rtdb_value::error::{AfterApply, Anomaly, AnomalyCategory, Result};

use rtdb_fold_persisted::obligations::{Disposition, DueReporter};
use rtdb_history::attachment::due::{DueSet, ReportPosition};
use rtdb_cell_registers::name::DatabaseName;
use rtdb_cell_registers::records::{
    ControlRecords, DropRecord, LifecycleOutcome,
    AdmittedRestore, MoveAuthority, MoveGuard, MovePhase, QuarantineEvidenceRecord, Rebuildable, RestoreReceipt, RestoreStatement,
    SuspensionOrder, TerminalSealEvidenceRecord,
};
use crate::decide::{LossEvidence, Place};
use crate::lifecycle::desk::{HeadView, IdClaim, LostErases};
use rtdb_storage_encoding::coord::{Lsn, TerminalCut, Version, WriterEpoch};
use rtdb_cell_records::restore_points::RestorePoints;
use crate::lifecycle::started::StartedActs;
use crate::tenure::Permit;
use crate::peer::node::lifecycle_read::HostLifecycleRead;
use crate::residency::{Residency, Tenancy, TenancyState};
use rtdb_cell_registers::standing::{
    CompletedResume, EvidenceDigest, ExpectedHead, ResumeOrder, ResumeSelection, ResumeTarget, Service, Standing, StandingEvent, SuspensionCut, SuspensionParty,
    SuspensionId, TerminalDecision, quarantined,
};

/// Result of retiring a reserved fork child: either it is fenced unborn with a receipt,
/// or a head already exists for it (so its discard verifies the birth and ends it by drop).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RetireOutcome {
    Unborn(Vec<u8>),
    Occupied,
}

/// The ONLY way to plan a seal (Pass C §1.6, §2, §3.3, T11a-C): every seal is bracketed by an
/// optional pre-seal cover report (`standing ⊔ exact`) and a mandatory post-seal exact report.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SealPlan<S> {
    /// Pre-seal cover report written at `(successor_version, Cover)`. Omitted when it would add
    /// nothing to the standing set (e.g. wake/takeover/resume over the same state, or move-out), and for an adoption, which arms its dues itself.
    pub cover: Option<DueSet>,
    /// The seal transition to apply on the head register.
    pub seal: S,
    /// Mandatory post-seal exact report at the confirmed head version and LSN.
    pub exact: DueSet,
    pub successor_version: u64,
}

impl<S> SealPlan<S> {
    /// Builds a bracketed `SealPlan` whose cover is `standing ⊔ exact`, eliding the cover when
    /// `cover == *standing`.
    pub fn bracketed(
        standing: &DueSet,
        exact: DueSet,
        seal: S,
        successor_version: u64,
    ) -> Self {
        let joined = standing.join(&exact);
        let cover = (joined != *standing).then_some(joined);
        Self { cover, seal, exact, successor_version }
    }

    /// Park always writes BOTH cover and exact (after the serving region has ended and its
    /// supervisors have joined; T11a-C).
    pub fn for_park(parked_set: DueSet, seal: S, successor_version: u64) -> Self {
        Self { cover: Some(parked_set.clone()), seal, exact: parked_set, successor_version }
    }

    /// Drop always writes BOTH cover (`standing ⊔ dropped`) and exact (`dropped`).
    pub fn for_drop(
        standing: &DueSet,
        dropped_set: DueSet,
        seal: S,
        successor_version: u64,
    ) -> Self {
        let cover = standing.join(&dropped_set);
        Self { cover: Some(cover), seal, exact: dropped_set, successor_version }
    }

    /// Unbracketed plan when the cover adds nothing (wake, takeover, resume reseal, move-out).
    pub fn unbracketed(seal: S, exact: DueSet, successor_version: u64) -> Self {
        Self { cover: None, seal, exact, successor_version }
    }

    /// `writer_epoch` is that of the last writer that had the seat before the seal.
    pub const fn cover_position(&self, writer_epoch: u64) -> ReportPosition {
        ReportPosition::cover(writer_epoch, self.successor_version)
    }
}

impl SealOp {
    fn effects(&self) -> acts_w50_step::Effects {
        use acts_w50_step::Seal;
        acts_w50_step::effects(match self {
            Self::Drop { .. } => Seal::Drop,
            Self::Adopt { .. } => Seal::Adopt,
            Self::Park { .. } | Self::Suspend { .. } | Self::End { .. }
            | Self::DeclareLost { .. } | Self::Restore { .. } => Seal::Release,
            Self::BeginResume { .. } | Self::FinishResume { .. }
            | Self::WithdrawResume { .. } | Self::CommitStanding { .. } | Self::Seat { .. }
            | Self::PrepareMove { .. } | Self::RefuseMove { .. } => Seal::Keep,
        })
    }


    /// Whether the seal ends the database.
    fn ends(&self) -> bool {
        match self {
            Self::End { .. } | Self::Drop { .. } | Self::DeclareLost { .. } => true,
            Self::BeginResume { .. } | Self::FinishResume { .. } | Self::WithdrawResume { .. }
            | Self::CommitStanding { .. } | Self::Seat { .. } | Self::Park { .. } | Self::Suspend { .. } | Self::Restore { .. } | Self::PrepareMove { .. }
            | Self::RefuseMove { .. } | Self::Adopt { .. } => false,
        }
    }
}

/// Abstract seal action carried inside [`SealPlan`] and executed by [`HeadAuthority`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SealOp {
    BeginResume { expected_version: u64, next_standing: Standing },
    /// Open the log for the Resume that the standing at `expected_version` selected, and seat and complete it in one write.
    FinishResume { expected_version: u64, permit: Permit },
    /// Give the suspension back from the Resume that the standing at `expected_version` selected.
    WithdrawResume { expected_version: u64, next_standing: Standing },
    /// Replace the `Standing` and touch no log.
    CommitStanding { expected_version: u64, next_standing: Standing },
    /// Open the log and seat its writer. The standing stays as it is, and the outcome says the epoch that the log gave. It is
    /// refused while a Resume is pending.
    Seat { expected_version: u64, permit: Permit },
    /// Park a seated database into `Sealed` carrying `next_standing`.
    Park { expected_version: u64, standing: Standing },
    /// Ends the specified serving epoch and publishes its suspension at the Park seal.
    Suspend { expected_version: u64, identity: SuspensionId },
    /// Seal a Drop using the evidence admitted for this database.
    Drop { expected_version: u64, standing: Standing, evidence: DropEvidence },
    /// Seal a terminal `End` carrying `Standing::Ended(decision)`.
    End { expected_version: u64, decision: TerminalDecision },
    /// Restore the database to `target_position`, `Sealed{R} -> Sealed{R'}` once its writer has parked. `admitted` says that
    /// the order was judged over this head, and whether the restored head ends its suspension. `target_time` is the time
    /// that the order names for the cut. Another recorded time refuses the restore before its record.
    Restore {
        expected_version: u64,
        target_position: Version,
        target_time: Option<i64>,
        admitted: AdmittedRestore,
        retry_digest: [u8; 32],
        source: Rebuildable,
    },
    /// Park the source and verify the owner streams are ready for a destination pull.
    PrepareMove { to_pool: Pool, authority: MoveAuthority },
    /// Refuse the admitted move for good on the source's head, and take its fence off if the destination has not adopted it.
    /// It fails while the move can still be made.
    RefuseMove { to_pool: Pool, authority: MoveAuthority },
    /// Pull the parked head from the expected source placement and version.
    Adopt { expected_version: u64, from_pool: Pool, authority: MoveAuthority },
    /// Declare the `Open` database lost at `end_position` over the operator's `evidence`, with no
    /// quorum fence, naming `successor` (already born from its newest durable root).
    DeclareLost { expected_version: u64, end_position: u64, order: Box<LossOrder> },
}

/// The disposition selected by a Drop seal.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub enum DropEvidence {
    Named { name: DatabaseName, record: DropRecord, scope: crate::lifecycle::desk::DropScope },
    Unbound { record: DropRecord },
}

/// The writer an act on the writer runs on: the one serving `db` here, or one seated only for the act and parked
/// right after it, which runs no serving region (no view or jobs).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WriterSeat {
    Serving,
    Transient,
}


/// The recorded head that a restore is judged over.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RestoreFrontier {
    /// The last applied record on the version line.
    pub version: Version,
    /// The last transaction. A checkpoint or a park moves `version` and leaves this.
    pub last_commit: Version,
    pub writer_epoch: WriterEpoch,
}

/// An order to restore a database in place.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RestoreOrder {
    pub target: TerminalCut,
    pub statement: RestoreStatement,
    pub sender: SuspensionParty,
    /// Names the order, not only what it asks: two orders for the same cut are two restores.
    pub retry_digest: [u8; 32],
}

/// What a birth seals: the database is born `Sealed` with no writer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BirthPlan {
    /// A new empty database, born with its lineage policy.
    Created { founder: rtdb_cell_registers::records::OpenedFounder, window: Duration },
    /// A child of `parent` at its `cut_position`.
    /// It keeps `window`, or its parent's where none was asked.
    Forked {
        parent: Rebuildable, cut_position: u64, window: Option<Duration>,
    },
    /// The successor of a database declared lost under `evidence`, inheriting its newest durable root.
    LossSuccessor { lost: Rebuildable, evidence: LossEvidence, window: Duration },
}

impl BirthPlan {
    /// Only the successor of a lost database continues one. A named fork leaves its parent standing. `None` for a new
    /// database, which goes on from nothing.
    pub fn succession(&self) -> Option<Succession> {
        match self {
            Self::LossSuccessor { .. } => Some(Succession::Loss),
            Self::Forked { .. } => Some(Succession::Branch),
            Self::Created { .. } => None,
        }
    }
}

/// A confirmed birth.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Born {
    pub version: u64,
    pub lsn: u64,
    pub writer_epoch: u64,
    /// The signed birth (created or forked) as Create, Attach and head evidence carry it.
    pub birth_bytes: Vec<u8>,
    /// What the successor of a declared loss shares with the database it continues. `None` for any other birth, and in the
    /// order of a loss that was sealed before this was recorded.
    pub loss_cut: Option<rtdb_cell_registers::records::LossRecord>,
}

/// The parked cut selected by Resume, with the name of the kept seal of the frame holding it. The suspension names the fence's own.
pub struct ResumeCut {
    pub cut: SuspensionCut,
    pub sealed: Option<EvidenceDigest>,
}

/// Evidence admitted for a loss before the standing takes its End.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LossOrder {
    pub name: DatabaseName,
    pub successor_name: DatabaseName,
    pub successor: Db,
    pub window: Duration,
    pub evidence: LossEvidence,
    /// Who made the statement in `evidence`, when, and with what answer about legal holds.
    pub stated: rtdb_cell_registers::records::LossStated,
    pub born: Born,
}

/// Record writes executed after the seal confirms and before the exact report lands.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PostSealRecord {
    DropEvidence(DropRecord),
    /// What the seal makes of the pool name: written after the seal, so a name never binds a database before its
    /// birth or past its `End`.
    Name(NameWrite),
}

/// A pool name transition a plan writes after its seal (Pass C §3.1, §3.2); each is idempotent against the name it
/// finds, so a retried plan finishes it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum NameWrite {
    /// Binds the adopted database without publishing its route.
    Adopt { name: DatabaseName, db: Db, from: Pool, authority: MoveAuthority },
    /// `Bound{db} → Dropped{db}`: the drop's `End` stands.
    Drop { name: DatabaseName, db: Db },
    /// `Bound{lost} → Bound{successor}`: the declared loss's `End` stands.
    Succeed { name: DatabaseName, lost: Db, successor: Db, loss_cut: Option<rtdb_cell_registers::records::LossRecord> },
}

fn drop_projections(db: Db, evidence: DropEvidence) -> Vec<PostSealRecord> {
    match evidence {
        DropEvidence::Named { name, record, .. } => vec![
            PostSealRecord::DropEvidence(record),
            PostSealRecord::Name(NameWrite::Drop { name, db }),
        ],
        DropEvidence::Unbound { record } => vec![PostSealRecord::DropEvidence(record)],
    }
}

/// Result of attempting a seal against [`HeadAuthority`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SealOutcome {
    Sealed { version: u64, lsn: u64, writer_epoch: u64 },
    /// The writer withdrew over a fault in its log during the act: abort before an `End` seal and record the incident
    /// (Pass C §3.2).
    Equivocated(QuarantineEvidenceRecord),
}

/// Why a seal did not answer as sealed. An error that nobody judged converts to [`Self::Unknown`], which is always true.
#[derive(Debug)]
pub enum Unsealed {
    /// The seal was refused or never sent. It wrote nothing and never will.
    NotWritten(Anomaly),
    /// Nothing says whether the seal landed.
    Unknown(Anomaly),
}

impl Unsealed {
    /// What `error` of the one write of a seal says of it.
    pub(crate) fn of(error: rtdb_log::MutationError) -> Self {
        let definite = matches!(error, rtdb_log::MutationError::Refused(_));
        let error = error.anomaly();
        if definite { Self::NotWritten(error) } else { Self::Unknown(error) }
    }
}

impl From<Anomaly> for Unsealed {
    fn from(error: Anomaly) -> Self { Self::Unknown(error) }
}

impl From<Unsealed> for Anomaly {
    fn from(unsealed: Unsealed) -> Self {
        match unsealed { Unsealed::NotWritten(error) | Unsealed::Unknown(error) => error }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum BirthAdmission {
    Fresh,
    Replay,
}

/// Outcome of fencing an abandoned birth whose database was never recorded.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AbandonedUnborn {
    /// The database's head slot is durably fenced `RetiredUnborn`; no delayed birth can succeed.
    Retired,
    /// A live or ended head already occupies the slot (a concurrent birth won the race).
    Occupied,
}

/// Standing of a declared-loss predecessor's head relative to one candidate successor.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LossSuccessorStatus {
    /// The lost database's `Ended{Lost}` accepted this successor; it must never be ended as unbound.
    Accepted,
    /// A seal to this successor can still land ([`loss_can_land`](crate::lifecycle::succession::loss_can_land)), so it
    /// must not end.
    SealPending,
    /// The lost head moved past the version the seal replaces, or ended without accepting this successor.
    Superseded,
}

/// The one injected storage port backing [`LifecycleActs`] (Pass C §4: `seam` deleted, one
/// injected storage port stays). It keeps `LifecycleActs` testable without a log.
#[async_trait]
pub trait HeadAuthority: Send + Sync {
    /// The committed head's version, log position and `Standing`.
    async fn read_standing(&self, db: Db) -> Result<(u64, u64, Standing)>;
    /// The committed head's version and `Standing` without querying a live writer's log tip.
    async fn read_standing_version(&self, db: Db) -> Result<(u64, Standing)> {
        let (version, _, standing) = self.read_standing(db).await?;
        Ok((version, standing))
    }
    /// Makes the incident of a writer that withdrew over a fault in its log durable, and marks its database unless a later
    /// writer read the log back. The caller holds the database's turn.
    async fn record_incident(&self, incident: &QuarantineEvidenceRecord) -> Result<()>;
    /// Ends a restore that another caller left unfinished on the parked `db`, so that the act can use it. The caller holds
    /// the database's turn. A restore whose frame is in the log is finished and never asked for again, so an act that
    /// may refuse a restore refuses before its frame.
    async fn settle_standing_restore(&self, db: Db) -> Result<()>;
    /// Records that the restore `retry_digest` of the parked `db` was refused for good, under the caller's turn. From then on
    /// [`Self::recorded_restore`] refuses it as given up, and no attempt of it is written. `false` when nothing was recorded.
    async fn give_up_refused_restore(&self, db: Db, retry_digest: [u8; 32]) -> Result<bool>;
    /// The logical frontier, last commit and writer epoch of the recorded head at `expected`.
    async fn restore_frontier(&self, db: Db, expected: u64) -> Result<RestoreFrontier>;
    /// The committed head's version and where it is from this node; `None` when `db` does not exist.
    async fn locate(&self, db: Db) -> Result<Option<(u64, Place)>>;
    async fn apply_seal(&self, db: Db, op: SealOp) -> std::result::Result<SealOutcome, Unsealed>;
    /// Notes that an open of `db` was `refused`, or that this node writes it.
    fn woken(&self, _db: Db, _refused: Option<&Anomaly>) {}
    async fn selected_drop(&self, db: Db, version: u64) -> Result<DropEvidence>;
    async fn selected_loss(&self, db: Db, version: u64) -> Result<LossOrder>;
    /// Whether `evidence` shows the log of `db` lost at `version`, judged before the declaration waits,
    /// births a successor or recovers a root, so a refusal leaves nothing behind.
    async fn admit_loss(&self, db: Db, version: u64, successor: Db, evidence: &LossEvidence) -> Result<()>;
    async fn resume_cut(&self, db: Db, expected_version: u64, fence: SuspensionCut, fence_sealed: Option<EvidenceDigest>) -> Result<ResumeCut>;
    /// The committed packet of `db` that ends at `at`, whose receipt the standing names `named`. A missing or altered one is
    /// refused.
    async fn kept_packet(&self, db: Db, named: Option<EvidenceDigest>, at: Lsn) -> Result<Option<CommittedPacket>>;
    /// Births `db` (`Heads::birth` → `Sealed`) under a birth that signs `terms`; create-only, so a retry answers the birth
    /// that stands.
    async fn birth(&self, db: Db, plan: BirthPlan, terms: BirthTerms, admission: BirthAdmission) -> Result<Born>;
    /// Whether no fork exists under `child` and none ever will: its lineage register spent the id, or its create-only head
    /// slot holds an unborn fence or a drop. Each of them lasts. It writes nothing.
    async fn fork_id_spent(&self, child: Db) -> Result<bool>;
    /// Whether the head slot of `db` holds an unborn fence, so that no database ever had this id. It writes nothing.
    async fn is_fenced_unborn(&self, db: Db) -> Result<bool>;
    /// The database that the signed birth of `child` was forked from, and `Some(None)` for a birth that is no fork. `None` when
    /// no signed birth is left to read: nothing was born, or its disposal finished.
    async fn signed_source(&self, child: Db) -> Result<Option<Option<Db>>>;
    /// How `db` ended, as its head says. `None` while it lives, and for an id that nothing was born under. It writes nothing.
    async fn database_end(&self, db: Db) -> Result<Option<rtdb_cell_registers::records::DatabaseEnd>>;
    /// The cut that `successor` shares with the lost database that it continues, the same at every call. `None` when it
    /// continues none, or was disposed of.
    async fn surviving_cut(&self, successor: Db) -> Result<Option<rtdb_cell_registers::records::SurvivingCut>>;
    /// Whether no later attempt can fork `parent` as `child`: the parent opens no fork edge any more, and no birth image of
    /// `child` stands that a retry could still adopt. An attempt whose edge is open can still finish.
    async fn forks_no_more(&self, parent: Db, child: Db) -> Result<bool>;
    /// Refuses an id with a disposal tombstone or pre-existing birth media before recording a genesis claim.
    async fn require_unused_media(&self, db: Db) -> Result<()>;
    /// Pass E's pure `derive` over `db`'s committed state, with or without a writer.
    async fn derive(&self, db: Db, disposition: Disposition) -> Result<DueSet>;
    /// Appends pass B's `Record::HistoryWindow` (an admitted window edit) on the writer this node holds of `db`,
    /// answering its position.
    async fn append_history_window(&self, db: Db, window: Duration) -> Result<u64>;
    /// The readable floor and restorable range, read on the writer this node holds of `db`.
    async fn restore_points(&self, db: Db) -> Result<RestorePoints>;
    /// The erases of dropped relatives that `db` never got, as their disposals flagged them on it. Wakes nothing.
    async fn lost_erases(&self, db: Db) -> Result<LostErases>;
    /// The committed head of `db` and the `Standing` it carries; `None` before its birth.
    async fn head_view(&self, db: Db) -> Result<Option<HeadView>>;
    /// The signed birth of `child`, once it has one.
    async fn fork_birth(&self, child: Db) -> Result<Option<Vec<u8>>>;
    /// Whether `db` was born over another database's history and no writer has opened it yet, so no batch of its own seals
    /// its position.
    async fn is_unopened(&self, db: Db) -> Result<bool>;
    async fn birth_evidence(&self, db: Db) -> Result<Option<Vec<u8>>>;
    /// The store's witnessed time, checked, carrying exact `policy_floor` and `effective_bounds`.
    async fn fork_time(&self, minimum: rtdb_cell_registers::timing::ValidatedClockBounds) -> Result<rtdb_cell_registers::timing::ForkTimeWitness>;
    /// The exact cut `db` restores to as of `as_of_micros`, from a head this node may seal, with that head's writer epoch.
    async fn resolve_restore_time(&self, db: Db, as_of_micros: i64) -> Result<(u64, TerminalCut)>;
    /// Takes the log of the quarantined `db` from the writer of `incident` and reads it back to its end, which is the
    /// answer. A history that still shows the fault is refused.
    async fn verify_quarantine_bound(&self, db: Db, incident: &QuarantineEvidenceRecord) -> Result<u64>;
    /// Verifies terminal evidence and returns the exact parked version it is prepared against.
    async fn prepare_terminal_seal(&self, db: Db, expected_version: u64, evidence: &TerminalSealEvidenceRecord) -> Result<u64>;
    /// The committed packet that holds the final cut of `evidence`, which the receipt of the End carries to its caller.
    async fn terminal_cut_seal(&self, db: Db, evidence: &TerminalSealEvidenceRecord) -> Result<Option<CommittedPacket>>;
    /// Reads the recorded restore receipt (including its cut proof and marker seal) for `retry_digest`,
    /// if storage already recorded that restore for `db`.
    async fn recorded_restore(&self, db: Db, retry_digest: [u8; 32]) -> Result<Option<RestoreReceipt>>;
    /// Durably fences an abandoned unborn birth via `retire_unborn`, or reports `Occupied` if a head already exists.
    async fn retire_abandoned_unborn(&self, db: Db) -> Result<AbandonedUnborn>;
    /// Arms a durable `DueKind::Unbound` timer before a birth begins, paced by the store's time.
    async fn arm_unbound_birth(&self, db: Db) -> Result<Option<crate::maintenance::due_queue::ArmedTimer>>;
    /// Ends when a birth attempt that began with this call has run for its whole bound, and answers why it is given up. A port
    /// without a bound never answers.
    async fn birth_outlived(&self) -> Anomaly;
    /// Clears the `DueKind::Unbound` timer that this attempt armed, once the birth bound its name or completed.
    async fn clear_unbound_birth(&self, armed: &crate::maintenance::due_queue::ArmedTimer) -> Result<()>;
    /// Whether an attempt to bear the headless `db` left anything in storage: a lineage manifest, a birth record of its
    /// secrets or a birth root. It writes nothing.
    async fn birth_began(&self, db: Db) -> Result<bool>;
    /// Arms `DueKind::Dispose` for a database whose head slot is durably fenced `RetiredUnborn`, and `DueKind::LateBirth` for
    /// what an attempt that still runs writes after that disposal.
    async fn arm_unborn_disposal(&self, db: Db) -> Result<()>;
    /// Asks for a collection pass over the lost `db` at once, which frees the fence slot of its family.
    async fn arm_lost_collection(&self, db: Db) -> Result<()>;
    /// The declared-loss predecessor recorded in `db`'s lineage manifest, if any.
    async fn loss_predecessor(&self, db: Db) -> Result<Option<Db>>;
    /// Whether `lost`'s committed head accepted `successor`, can still accept it at the version `seals_at`, or moved on
    /// without it.
    async fn loss_successor_status(&self, lost: Db, successor: Db, seals_at: Option<u64>) -> Result<LossSuccessorStatus>;
    /// The fenced source's head version, position and carried `Live` standing.
    async fn prepared_move_version(&self, db: Db, from_pool: &Pool, authority: &MoveAuthority) -> Result<u64>;
    /// Retires the source copies of a move whose destination has been published.
    async fn retire_moved_dues(&self, guard: &MoveGuard<'_>) -> Result<()>;
    async fn run_hygiene(&self, db: Db) -> Result<()>;
    /// Releases the writer this node holds of `db`, if any, and shuts it down.
    async fn release(&self, db: Db);
    /// Releases the writer this node holds of `db` where it withdrew by itself, and sees that the next one is seated. Answers
    /// whether it did.
    async fn release_withdrawn(&self, db: Db) -> bool;
    /// The old writer's half of a planned move ([`Seats::fence_for_move`](crate::lifecycle::seats::Seats::fence_for_move)):
    /// returns the exact predecessor the local writer successfully fenced. An error leaves the seat held if no fence was sent.
    async fn fence_for_move(&self, db: Db, target: MoveFenceTarget) -> Result<Option<Handed>>;
}

/// Which local writer tenure [`HeadAuthority::fence_for_move`] is permitted to fence.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MoveFenceTarget {
    /// Fence whatever active writer this node currently holds for the database.
    AnyHeld,
    /// Fence ONLY if the held seat and the observed standing still name the writer that opened at this epoch.
    ExpectedTenure { writer_epoch: u64 },
}

impl MoveFenceTarget {
    /// The epoch of the writer that the fence is for, or `None` for whichever writer is held.
    pub fn expected(self) -> Option<u64> {
        match self {
            Self::AnyHeld => None,
            Self::ExpectedTenure { writer_epoch } => Some(writer_epoch),
        }
    }

}

/// Passive executor running pure `decide` / [`SealPlan`] plans under each database's single
/// [`Tenancy`] turn inside [`Residency`] (Pass C §1.3, §3.2).
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod acts_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod report_step;
mod bind_run;
mod birth;
mod clear_run;
mod create_run;
mod drop_run;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod loss_run;
mod movement;
mod parking;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod pending_resume;
mod replay_run;
mod restoration;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod resume_run;
mod on_writer;
mod suspend_run;
mod suspension;
mod terminal;
mod unbound_run;
mod reads;
mod verbs;
mod wake;
mod wake_run;

/// What a create births: its history window and birth statement.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Created {
    pub window: Duration,
    pub access: TenantAccess,
    /// Signed in the birth and kept for the database's life.
    pub statement: BirthStatement,
    pub claim: IdClaim,
}

/// Whether a read of a prepared fork's head says that the fork is on its way to its pool, there already, or ended there.
/// A fork leaves by its attach, which publishes no move, so the pool that it left answers not-held once its route stands.
pub(super) fn left_this_pool(error: &Anomaly) -> bool {
    terminal::terminal_step::left_this_pool_error(
        error.is_gone(),
        error.is_not_here(),
        error.moved_to().is_some(),
        [rtdb_log::errors::MOVING, rtdb_cell_registers::errors::MOVE_IN_FLIGHT].contains(&error.code),
    )
}

pub use terminal::{ImportEnd, UnboundEnd};
pub use super::seat_types::Handed;
pub use wake::WakeBasis;

/// A terminal seal needs its caller's read authority before it can inspect conflicting evidence.
pub(crate) struct TerminalSeal {
    pub(crate) db: Db,
    pub(crate) evidence: TerminalSealEvidenceRecord,
}

pub(crate) enum ActDispatch {
    Completed(LifecycleOutcome),
    SealTerminal(TerminalSeal),
}

pub struct LifecycleActs {
    monotonic: Arc<dyn bijection_effects::Monotonic>,
    cell: Cell,
    pool: Pool,
    residency: Arc<Residency>,
    records: ControlRecords,
    due_reporter: Arc<dyn DueReporter>,
    heads: Arc<dyn HeadAuthority>,
    /// `domainStorage.legalErasureBound` as configured on this node; stamps the drops this node ends itself.
    legal_erasure_bound: Duration,
    started: StartedActs,
}

impl LifecycleActs {
    pub fn new(
        monotonic: Arc<dyn bijection_effects::Monotonic>,
        cell: Cell,
        pool: Pool,
        residency: Arc<Residency>,
        records: ControlRecords,
        due_reporter: Arc<dyn DueReporter>,
        heads: Arc<dyn HeadAuthority>,
        legal_erasure_bound: Duration,
    ) -> Self {
        Self { monotonic, cell, pool, residency, records, due_reporter, heads, legal_erasure_bound, started: StartedActs::default() }
    }

    pub(crate) fn started(&self) -> &StartedActs { &self.started }
    pub fn residency(&self) -> &Arc<Residency> { &self.residency }
    pub fn heads(&self) -> &Arc<dyn HeadAuthority> { &self.heads }
    pub fn records(&self) -> &ControlRecords { &self.records }
    pub fn cell(&self) -> &Cell { &self.cell }
    pub fn pool(&self) -> &Pool { &self.pool }

    pub(crate) async fn seal_peer_terminal(
        self: &Arc<Self>, read: HostLifecycleRead<TerminalSeal>, right: &DispatchBudget,
    ) -> Result<LifecycleOutcome> {
        self.seal_terminal_for_caller(read.into_request(), Some(right)).await
    }

    /// Seals the terminal for a caller that may leave, as [`Self::dispatch_for_caller`] runs every other act.
    pub(crate) async fn seal_terminal_for_caller(
        self: &Arc<Self>, seal: TerminalSeal, right: Option<&DispatchBudget>,
    ) -> Result<LifecycleOutcome> {
        let acts = Arc::clone(self);
        self.started.for_caller(right, async move { acts.seal_terminal(seal.db, seal.evidence).await }).await
    }

    /// Records the incident of this database's last writer, under the turn, before that writer or its tenancy is let go:
    /// from the held seat that it withdrew, or from the tenancy that closed it. Answers whether there was one.
    /// Until the record lands the incident stays owed, a withdrawn seat stays held for the writer tick to retry, and no
    /// writer is seated over it.
    pub(super) async fn settle_incident(&self, db: Db, tenancy: &Tenancy) -> Result<bool> {
        {
            // The seat is let go before the incident is recorded, because that releases the tenancy.
            let held = tenancy.held();
            let handed_off = held.as_ref()
                .map(|seated| crate::residency::occupancy(&seated.seat) == rtdb_writer::SeatOccupancy::HandedOff);
            if acts_step::asks_report(handed_off)
                && let Some(seated) = held
                && let Some(incident) = super::seats::incident_of(db, seated.writer_epoch(), &seated.seat)
            {
                tenancy.owe_incident(incident);
            }
        }
        let Some(incident) = tenancy.owed_incident() else { return Ok(false) };
        self.record_incident(tenancy, &incident).await?;
        Ok(true)
    }

    async fn record_incident(&self, tenancy: &Tenancy, incident: &QuarantineEvidenceRecord) -> Result<()> {
        crate::lifecycle::aside(self.heads.record_incident(incident)).await?;
        // Forgotten before anything else is waited for, so an incident that is recorded is not recorded again.
        tenancy.settle_incident();
        self.release_sealed_tenancy(tenancy).await;
        Ok(())
    }

    /// Closes a local writer before forgetting the sealed tenancy.
    async fn release_sealed_tenancy(&self, tenancy: &Tenancy) {
        if tenancy.held().is_some() {
            self.heads.release(tenancy.db()).await;
        }
        tenancy.swap_state(TenancyState::Released);
    }

    /// Executes one [`SealPlan`] in strict Pass C order under `db`'s single [`Tenancy`] turn:
    /// cover report -> seal -> record writes -> exact report -> hygiene.
    pub async fn execute_seal_plan(
        &self,
        db: Db,
        plan: SealPlan<SealOp>,
        post_seal_records: Vec<PostSealRecord>,
    ) -> Result<SealOutcome> {
        let tenancy = self.residency.tenancy(db);
        let _turn = tenancy.lock_turn().await;
        self.execute_seal_plan_locked(db, &tenancy, plan, post_seal_records).await
    }

    /// [`Self::execute_seal_plan`] for a caller that already holds `tenancy`'s turn.
    async fn execute_seal_plan_locked(
        &self,
        db: Db,
        tenancy: &Tenancy,
        plan: SealPlan<SealOp>,
        post_seal_records: Vec<PostSealRecord>,
    ) -> Result<SealOutcome> {
        let effects = plan.seal.effects();

        // 1. Pre-seal cover report (when needed).
        if let Some(cover) = &plan.cover {
            // Only a step that ends the database writes the dues of an ended one. The head can end after the act judged it. An
            // End that lands after this read stands above the cover: its exact report ranks higher and replaces the set, and an
            // invitation that the cover armed asks the head again when it fires.
            let before = self.heads.head_view(db).await?.ok_or_else(Anomaly::ended)?;
            if !plan.seal.ends() { verbs::require_live(db, &before.standing)?; }
            self.due_reporter.report(db.0, plan.cover_position(before.writer_epoch), cover).await?;
        }

        // 2. Execute seal; abort before End on a fault of the log and record the incident instead.
        let outcome = self.heads.apply_seal(db, plan.seal).await;
        if outcome.is_err() {
            // The seal alone says whether it can have landed.
            self.settle_released_incident(db, tenancy).await;
        }
        let outcome = outcome?;
        // The seal was sent. No failure from here on may tell the caller that its order did nothing.
        let finished: AfterApply<()> = async {
            let exact_position = match &outcome {
                SealOutcome::Sealed { version, lsn, writer_epoch } =>
                    self.report_position(tenancy, effects.release, *writer_epoch, *version, Lsn(*lsn)),
                SealOutcome::Equivocated(incident) => return Ok(self.record_incident(tenancy, incident).await?),
            };

            // Once a Park or End seal has landed, tenancy release is obligatory; exact report and
            // hygiene failures are retried separately without leaving a seat held on Suspended/Ended.
            if effects.release {
                self.release_sealed_tenancy(tenancy).await;
            }
            self.settle_released_incident(db, tenancy).await;

            self.finish_seal(db, exact_position, effects, post_seal_records, &plan.exact).await?;
            Ok(())
        }.await;
        finished?;
        Ok(outcome)
    }

    /// Where an exact report ranks. A writer that serves here goes on to report at its own positions, so a report beside it ranks
    /// among those. Else, and where the seal ended that writer, the database rests as its standing says at `version`.
    fn report_position(&self, tenancy: &Tenancy, released: bool, writer_epoch: u64, version: u64, lsn: Lsn) -> ReportPosition {
        let held = if released { None } else { tenancy.held().map(|held| held.writer_epoch()) };
        if report_step::writer_reports(released, held, writer_epoch) {
            ReportPosition::of_writer(writer_epoch, lsn)
        } else {
            ReportPosition::sealed(writer_epoch, version, lsn)
        }
    }

    async fn finish_seal(
        &self, db: Db, exact_position: ReportPosition, effects: acts_w50_step::Effects,
        mut post_seal_records: Vec<PostSealRecord>, exact: &DueSet,
    ) -> AfterApply<()> {
        // 3. Create-only post-seal record writes.
        if effects.project_drop {
            let evidence = self.heads.selected_drop(db, exact_position.head_version).await?;
            post_seal_records.extend(drop_projections(db, evidence));
        }
        self.write_post_seal_records(db, post_seal_records).await?;

        // 4. Mandatory post-seal exact report (ALWAYS lands before the request's receipt).
        if effects.adopted {
            self.due_reporter.record_adopted(db.0, exact_position, exact).await?;
        } else {
            self.due_reporter.report(db.0, exact_position, exact).await?;
        }

        // 5. Hygiene (read errors propagate; I05-07, I05-08).
        self.heads.run_hygiene(db).await?;
        Ok(())
    }

    /// Records the incident of a writer that an act let go. A failure is told of here and changes nothing of the act's end.
    async fn settle_released_incident(&self, db: Db, tenancy: &Tenancy) {
        if let Err(error) = self.settle_incident(db, tenancy).await {
            tracing::error!(target: "rtdb::incident", %db, code = %error.code.name, "The incident of a released writer is not recorded yet");
        }
    }

    /// Writes the create-only records a confirmed seal carries; a retry finds them written.
    async fn write_post_seal_records(&self, db: Db, records: Vec<PostSealRecord>) -> Result<()> {
        for record in records {
            match record {
                PostSealRecord::DropEvidence(ev) => {
                    if self.records.record_drop(&self.pool, db, &ev).await? != ev {
                        return Err(Anomaly::from_code(rtdb_cell_registers::errors::TERMINAL_EVIDENCE_UNSETTLED,
                            "The Drop projection disagrees with the selected evidence"));
                    }
                }
                PostSealRecord::Name(write) => self.write_name(write).await?,
            }
        }
        Ok(())
    }

    async fn write_name(&self, write: NameWrite) -> Result<()> {
        match write {
            NameWrite::Adopt { name, db, from, authority } => {
                let guard = MoveGuard::new(
                    &self.records, &self.cell, db, &from, &self.pool, &authority, MovePhase::Adopt,
                );
                self.records.bind_adopted_name(name.as_str(), &guard).await
            }
            NameWrite::Drop { name, db } => self.records.drop_name(&self.pool, name.as_str(), db).await,
            NameWrite::Succeed { name, lost, successor, loss_cut } => {
                // Before the name passes, so that no reader takes the successor for a database that only reuses the name.
                // The disposal of the lost database deleted both records, and a late caller writes neither again.
                if let Some(cut) = loss_cut && self.records.named(&self.cell, lost).await?.is_some() {
                    self.records.record_loss_cut(&self.cell, lost, cut).await?;
                }
                self.records.succeed_name(&self.cell, &self.pool, name.as_str(), lost, successor).await
            }
        }
    }
}

#[cfg(test)]
mod tests;
#[cfg(test)]
pub(in crate::lifecycle) use tests::{founder_control, test_birth_access};
