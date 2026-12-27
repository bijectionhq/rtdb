//! Passive lifecycle executor (`LifecycleActs`) over [`Residency`] and per-database [`Tenancy`]
//! Monitors, running ordered plans from pure `decide` and [`SealPlan`]
//! (Pass C §1.3, §1.6, §2, §3.2, §3.3, T11a-C, T18, and binding Amendment 8).
//!
//! Plan execution order is strictly enforced:
//! 1. Cover report (before seal, omitted only when cover adds nothing)
//! 2. Seal / `Standing` head-annex CAS under the database's single [`Tenancy`] turn
//!    (equivocation aborts before an `End` seal and records quarantine in `Standing` + evidence)
//! 3. Record writes (quarantine evidence, terminal-seal evidence, drop record, birth binding, the pool name)
//! 4. Exact report (ALWAYS before returning the outcome so it precedes the request's receipt)
//! 5. Hygiene steps (propagating all read errors; I05-07, I05-08).

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use rtdb_cell_membership::dispatch::DispatchBudget;
use rtdb_cell_records::standing::errors::STANDING_STATE;
use rtdb_value::census::CensusRegister;
use rtdb_history::fork_scope::ForkScopeFilter;
use rtdb_history::{lineage::{BirthTerms, ForkPurpose}, succession::Succession};
use rtdb_store::register::{Cell, Db, Pool};
use rtdb_value::error::{AfterApply, Anomaly, AnomalyCategory, Result};
use rtdb_writer::EquivocationReport;

use rtdb_cell_due::due::{Disposition, DueReporter, DueSet, ReportPosition};
use rtdb_cell_records::name::DatabaseName;
use rtdb_cell_records::records::{
    ControlRecords, DropRecord, ForkDiscard, ForkDiscardTarget, LifecycleOutcome,
    AdmittedRestore, MoveAuthority, MoveGuard, MovePhase, QuarantineEvidenceRecord, Rebuildable, RestoreReceipt, RestoreStatement,
    SuspensionOrder, TerminalSealEvidenceRecord,
};
use crate::decide::{LossEvidence, Place};
use crate::lifecycle::desk::{HeadView, LossHolds, LossHoldsAnswer, LostErases};
use crate::lifecycle::pool_heads::RetireOutcome;
use crate::peer::node::HostLifecycleRead;
use rtdb_value::coord::{Lsn, TerminalCut, Version, WriterEpoch};
use rtdb_cell_records::restore_points::RestorePoints;
use crate::lifecycle::seats::{KeptLook, Reopening, Rolled};
use crate::lifecycle::started::StartedActs;
use crate::lifecycle::tenure::Permit;
use crate::residency::{Residency, Tenancy, TenancyState};
use rtdb_cell_records::standing::{
    CompletedResume, ExpectedHead, KeptSeal, Quarantine, ResumeOrder, ResumeSelection, ResumeTarget, Service, Standing, StandingEvent, SuspensionCut, SuspensionParty,
    SuspensionId, TerminalDecision, quarantined,
};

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

    pub const fn cover_position(&self) -> ReportPosition {
        ReportPosition::cover(self.successor_version)
    }
}

impl SealOp {
    /// Whether the seal ends the database.
    fn ends(&self) -> bool {
        match self {
            Self::End { .. } | Self::Drop { .. } | Self::DropUnderRestore { .. } | Self::DeclareLost { .. } => true,
            Self::RecordQuarantine { .. } | Self::BeginResume { .. } | Self::FinishResume { .. } | Self::WithdrawResume { .. }
            | Self::CommitStanding { .. } | Self::Seat { .. } | Self::Park { .. } | Self::Suspend { .. } | Self::Restore { .. } | Self::PrepareMove { .. }
            | Self::RefuseMove { .. } | Self::Adopt { .. } => false,
        }
    }
}

/// Abstract seal action carried inside [`SealPlan`] and executed by [`HeadAuthority`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SealOp {
    RecordQuarantine { mark: Quarantine },
    BeginResume { expected_version: u64, next_standing: Standing },
    FinishResume { expected_version: u64, next_standing: Standing },
    /// Give the suspension back from a selected Resume over the parked head, if no writer was seated under it.
    WithdrawResume { expected_version: u64, next_standing: Standing },
    /// Update `Standing` in the head annex (with or without a head transition).
    CommitStanding { expected_version: u64, next_standing: Standing },
    /// Seat a successor writer at `writer_epoch` under `next_standing` (e.g. `Resuming` during
    /// Amendment 8 resume, before `CompleteResume` transitions to `Serving`).
    Seat { expected_version: u64, permit: Permit, writer_epoch: u64, next_standing: Standing },
    /// Park a seated database into `Cold` carrying `next_standing`.
    Park { expected_version: u64, standing: Standing },
    /// Ends the specified serving epoch and publishes its suspension at the Park seal.
    Suspend { expected_version: u64, identity: SuspensionId },
    /// Seal a Drop using the evidence admitted for this database.
    Drop { expected_version: u64, standing: Standing, evidence: DropEvidence },
    /// Seal a Drop at the parked base under a restore that no writer can finish
    /// ([`HeadAuthority::base_under_lost_restore`]). The End takes the restore with it.
    /// `lost` is the operator's evidence that the keepers of a stamp's segment are lost.
    DropUnderRestore {
        expected_version: u64, evidence: DropEvidence, lost: Option<LossEvidence>,
        /// The code of the last try to finish the restore, if that says that something is damaged or gone.
        damaged: Option<String>,
    },
    /// Seal a terminal `End` carrying `Standing::Ended(decision)`.
    End { expected_version: u64, decision: TerminalDecision },
    /// Restore the database to `target_position`, `Cold{R} -> Cold{R'}` once its writer has parked. `admitted` says that
    /// the order was judged over this head, and whether the restored head ends its suspension. `target_time` is the time
    /// that the order names for the cut. Another recorded time refuses the restore before its record.
    Restore {
        expected_version: u64,
        target_position: Version,
        target_time: Option<i64>,
        admitted: AdmittedRestore,
        retry_digest: [u8; 32],
        kept: Option<KeptCopy>,
        custody_edep: Option<u64>,
        source: Rebuildable,
    },
    /// Park the source and verify the owner streams are ready for a destination pull.
    PrepareMove { to_pool: Pool, authority: MoveAuthority },
    /// Refuse the admitted move for good on the source's head, and take its fence off if the destination has not adopted it.
    /// It fails while the move can still be made.
    RefuseMove { to_pool: Pool, authority: MoveAuthority },
    /// Pull the parked head from the expected source placement and version.
    Adopt { expected_version: u64, from_pool: Pool, authority: MoveAuthority },
    /// Declare the `Hot` database lost at `end_position` over the operator's `evidence`, with no
    /// quorum fence, naming `successor` (already born from its newest durable root).
    DeclareLost { expected_version: u64, end_position: u64, order: Box<LossOrder> },
}

/// The disposition selected by a Drop seal.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub enum DropEvidence {
    Named { name: DatabaseName, record: DropRecord, scope: crate::lifecycle::desk::DropScope },
    Unbound { record: DropRecord },
    ForkDiscard { order: ForkDiscard, target: Box<ForkDiscardTarget> },
}

/// The writer an act on the writer runs on: the one serving `db` here, or one seated only for the act and parked
/// right after it, which runs no serving region (no view or jobs).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WriterSeat {
    Serving,
    Transient,
}

/// A two-phase fork preparation: signed parent cut evidence, optional key-range filter, birth feed key,
/// child history window and reservation expiry (Pass C §3.2).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PreparedFork {
    /// Identifies the authenticated order that owns this child, even after its receipt expires.
    pub retry_digest: [u8; 32],
    /// What a discard must name, independent of the issuing principal.
    pub reservation: [u8; 32],
    pub custody_edep: Option<u64>,
    pub parent: Db,
    pub cut: TerminalCut,
    pub evidence: Vec<u8>,
    pub filter: Option<ForkScopeFilter>,
    pub feed_key: Vec<u8>,
    /// What the child is born with. Attach later binds only an audience with this digest.
    pub admitted: rtdb_history::lineage::AdmittedTerms,
    /// The seed of the salt under which the child's birth signs that digest.
    pub seed: rtdb_history::lineage::AudienceSeed,
    /// The window the child was asked to keep. `None` keeps its parent's.
    pub window: Option<Duration>,
    pub expires_at: rtdb_store::register::Millis,
    pub purpose: ForkPurpose,
}

impl PreparedFork {
    /// What the child's birth signs.
    pub fn terms(&self) -> rtdb_history::lineage::BirthTerms { self.admitted.signed(self.seed.salt()) }
}

/// The fork that keeps the state that a restore undoes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct KeptCopy {
    pub database: Db,
    /// The version of the parent that it was forked at.
    pub through: Version,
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
    /// The name and the id of the fork that keeps the undone head.
    pub keep_as: Option<(DatabaseName, Db)>,
    /// The window that fork was asked to keep. `None` keeps the one of the restored database.
    pub window: Option<Duration>,
    /// Names the order, not only what it asks: two orders for the same cut are two restores.
    pub retry_digest: [u8; 32],
    pub custody_edep: Option<u64>,
}

/// What a birth seals: the database is born `Cold` with no writer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BirthPlan {
    /// A new empty database, born with its class and census register.
    Created { founder: rtdb_cell_records::records::OpenedFounder, window: Duration, class: rtdb_history::lineage::DatabaseClass, census: CensusRegister, custody_edep: Option<u64> },
    /// A child of `parent` at its `cut_position`, optionally filtered to admitted key ranges.
    /// It keeps `window`, or its parent's where none was asked.
    /// `kept_by` is the restore whose undone head the child keeps. It alone may copy the suspended database it restores.
    Forked {
        parent: Rebuildable, cut_position: u64, filter: Option<ForkScopeFilter>, window: Option<Duration>, custody_edep: Option<u64>,
        kept_by: Option<AdmittedRestore>,
    },
    /// The successor of a database declared lost under `evidence`, inheriting its newest durable root.
    LossSuccessor { lost: Rebuildable, evidence: LossEvidence, window: Duration, custody_edep: Option<u64> },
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
    pub loss_cut: Option<rtdb_cell_records::records::LossRecord>,
}

/// The parked cut selected by Resume, with the exact seal of the batch holding it and its frame. The suspension keeps the fence's own.
pub struct ResumeCut {
    pub cut: SuspensionCut,
    pub sealed: Option<KeptSeal>,
}

/// Evidence admitted for a loss before the keeper decides its End.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LossOrder {
    pub name: DatabaseName,
    pub successor_name: DatabaseName,
    pub successor: Db,
    pub window: Duration,
    pub custody_edep: Option<u64>,
    pub evidence: LossEvidence,
    /// Who made the statement in `evidence`, when, and with what answer about legal holds.
    pub stated: rtdb_cell_records::records::LossStated,
    pub born: Born,
}

/// Birth evidence for an occupied fork that is being discarded.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum VerifiedDiscardBirth {
    Sealed(Vec<u8>),
    Unsealed { root_lsn: Lsn },
}

/// Record writes executed after the seal confirms and before the exact report lands.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PostSealRecord {
    DropEvidence(DropRecord),
    QuarantineEvidence(QuarantineEvidenceRecord),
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
    Succeed { name: DatabaseName, lost: Db, successor: Db, loss_cut: Option<rtdb_cell_records::records::LossRecord> },
}

fn drop_projections(db: Db, evidence: DropEvidence) -> Vec<PostSealRecord> {
    match evidence {
        DropEvidence::Named { name, record, .. } => vec![
            PostSealRecord::DropEvidence(record),
            PostSealRecord::Name(NameWrite::Drop { name, db }),
        ],
        DropEvidence::Unbound { record } => vec![PostSealRecord::DropEvidence(record)],
        DropEvidence::ForkDiscard { .. } => Vec::new(),
    }
}

/// Result of attempting a seal against [`HeadAuthority`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SealOutcome {
    Sealed { version: u64, lsn: u64, writer_epoch: u64 },
    /// Writer equivocation detected during the act: abort before an `End` seal and record
    /// quarantine in `Standing` + create-only `QuarantineEvidenceRecord` (Pass C §3.2).
    Equivocated(EquivocationReport),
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
    pub(crate) fn of(error: logkeeper_contract::WriteError) -> Self {
        let definite = matches!(error, logkeeper_contract::WriteError::Definite(_));
        let error = rtdb_log::write_error(error);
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

/// Outcome of fencing an abandoned birth whose Logkeeper head was never created.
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
    /// The lost database's `End{Lost}` accepted this successor; it must never be ended as unbound.
    Accepted,
    /// A seal to this successor can still land ([`loss_can_land`](crate::lifecycle::succession::loss_can_land)), so it
    /// must not end.
    SealPending,
    /// The lost head moved past the version the seal replaces, or ended without accepting this successor.
    Superseded,
}

/// The one injected storage port backing [`LifecycleActs`] (Pass C §4: `seam` deleted, one
/// injected storage port stays). It keeps `LifecycleActs` testable over in-memory or real
/// Logkeeper heads.
#[async_trait]
pub trait HeadAuthority: Send + Sync {
    /// The committed head's version, log position and `Standing`.
    async fn read_standing(&self, db: Db) -> Result<(u64, u64, Standing)>;
    /// Ends a restore that another caller left pending on `db`'s parked head, so that the act can use the head. The caller
    /// holds the database's turn. A restore whose record is committed is finished and never asked for again, so an act that
    /// may refuse a restore refuses before its record.
    async fn settle_standing_restore(&self, db: Db) -> Result<()>;
    /// Gives up the restore that hides `db`'s parked head when `evidence` shows that the restore's own segment lost its
    /// keepers, under the caller's turn. The head returns to the state before the restore. `false` when that segment is not
    /// lost, so that [`Self::settle_standing_restore`] can end the restore.
    async fn give_up_lost_restore(&self, db: Db, evidence: &LossEvidence) -> Result<bool>;
    /// Records that the restore `retry_digest` of the parked `db` was refused for good, under the caller's turn. From then on
    /// [`Self::recorded_restore`] refuses it as given up, and no attempt of it shows a restored head. `false` when nothing was
    /// recorded.
    async fn give_up_refused_restore(&self, db: Db, retry_digest: [u8; 32]) -> Result<bool>;
    /// The version, position and `Standing` of the parked head under a committed restore that nobody can finish: an erase ledger
    /// that every writer of `db` reads lost an entry, the restore's receipt is proven unreadable, or `lost` shows that a stamp
    /// lost its keepers. `gives_up_counters` is the statement of the order, which ends the database also where an entry or the
    /// receipt can only not be read now, or where `damaged`, the code of the last try to finish the restore, says that a root or
    /// the history is damaged or gone. Only a Drop may go on from it. It writes nothing.
    async fn base_under_lost_restore(&self, db: Db, lost: Option<&LossEvidence>, gives_up_counters: bool, damaged: Option<&str>) -> Result<Option<(u64, u64, Standing)>>;
    /// The logical frontier, last commit and writer epoch of the recorded head at `expected`.
    async fn restore_frontier(&self, db: Db, expected: logkeeper_contract::HeadVersion) -> Result<RestoreFrontier>;
    /// The committed head's version and where it is from this node; `None` when `db` does not exist.
    async fn locate(&self, db: Db) -> Result<Option<(u64, Place)>>;
    async fn apply_seal(&self, db: Db, op: SealOp) -> std::result::Result<SealOutcome, Unsealed>;
    /// [`Self::apply_seal`] for one try of a wake. An authority that looks before it seals keeps the look in `kept` for the
    /// next try.
    async fn apply_seal_again(&self, db: Db, op: SealOp, _kept: &mut KeptLook) -> Result<SealOutcome> {
        Ok(self.apply_seal(db, op).await?)
    }
    /// Notes that an open of `db` was `refused`, or that this node writes it.
    fn woken(&self, _db: Db, _refused: Option<&Anomaly>) {}
    async fn selected_drop(&self, db: Db, version: u64) -> Result<DropEvidence>;
    async fn selected_loss(&self, db: Db, version: u64) -> Result<LossOrder>;
    /// Whether `evidence` shows the hot segment of `db`'s head at `version` lost, judged before the declaration waits,
    /// births a successor or recovers a root, so a refusal leaves nothing behind.
    async fn admit_loss(&self, db: Db, version: u64, successor: Db, evidence: &LossEvidence) -> Result<()>;
    async fn resume_cut(&self, db: Db, expected_version: u64, fence: SuspensionCut, fence_sealed: Option<&KeptSeal>) -> Result<ResumeCut>;
    /// Births `db` (`Heads::birth` → `Cold`) under a birth that signs `terms`; create-only, so a retry answers the birth
    /// that stands.
    async fn birth(&self, db: Db, plan: BirthPlan, terms: BirthTerms, admission: BirthAdmission) -> Result<Born>;
    /// Prepares a two-phase fork child (`PrepareFork` / `PrepareFilteredFork`): verifies parent cut
    /// evidence and time, arms fork expiry and stages the child's `Cold{ForkRoot}` without binding a name. `record` writes the
    /// child's birth record. It is awaited once the timer stands and the parent admits the fork, and before anything of the
    /// child is in storage.
    async fn prepare_fork(
        &self, child: Db, parent: Rebuildable, fork: PreparedFork, record: futures::future::BoxFuture<'_, Result<()>>,
    ) -> Result<Born>;
    /// Whether no fork exists under `child` and none ever will: its lineage register spent the id, or its create-only head
    /// slot holds an unborn fence or a drop. Each of them lasts. It writes nothing.
    async fn fork_id_spent(&self, child: Db) -> Result<bool>;
    /// Whether the head slot of `db` holds an unborn fence, so that no database ever had this id. It writes nothing.
    async fn is_fenced_unborn(&self, db: Db) -> Result<bool>;
    /// The database that the signed birth of `child` was forked from, and `Some(None)` for a birth that is no fork. `None` when
    /// no signed birth is left to read: nothing was born, or its disposal finished.
    async fn signed_source(&self, child: Db) -> Result<Option<Option<Db>>>;
    /// The lost database that `successor` continues, as the signed birth of `successor` says. `None` for a birth that succeeds
    /// no loss, and when no signed birth is left to read.
    async fn signed_predecessor(&self, successor: Db) -> Result<Option<Db>>;
    /// How `db` ended, as its head says. `None` while it lives, and for an id that nothing was born under. It writes nothing.
    async fn database_end(&self, db: Db) -> Result<Option<rtdb_cell_records::records::DatabaseEnd>>;
    /// The cut that `successor` shares with the lost database that it continues, the same at every call. `None` when it
    /// continues none, or was disposed of.
    async fn surviving_cut(&self, successor: Db) -> Result<Option<rtdb_cell_records::records::SurvivingCut>>;
    /// Whether no later attempt can fork `parent` as `child`: the parent opens no fork edge any more, and no birth image of
    /// `child` stands that a retry could still adopt. An attempt whose edge is open can still finish.
    async fn forks_no_more(&self, parent: Db, child: Db) -> Result<bool>;
    /// Whether the lineage registers tell of a fork of `parent` as `child`, whichever pool holds it: one under way, one that was
    /// linked, or one that was refused for good. They outlast every receipt.
    async fn names_fork(&self, parent: Db, child: Db) -> Result<bool>;
    /// Refuses an id with a disposal tombstone or pre-existing birth media before recording a genesis claim.
    async fn require_unused_media(&self, db: Db) -> Result<()>;
    /// Pass E's pure `derive` over `db`'s committed state, with or without a writer.
    async fn derive(&self, db: Db, disposition: Disposition) -> Result<DueSet>;
    /// Appends pass B's `Record::HistoryWindow` (an admitted window edit) on the writer this node holds of `db`,
    /// answering its position.
    async fn append_history_window(&self, db: Db, window: Duration) -> Result<u64>;
    /// Edits the census register on the writer this node holds of `db`.
    async fn edit_census_register(&self, db: Db, declaration: CensusRegister) -> Result<()>;
    /// The readable floor and restorable range, read on the writer this node holds of `db`.
    async fn restore_points(&self, db: Db) -> Result<RestorePoints>;
    /// The erases of dropped relatives that `db` never got, as their disposals flagged them on it. Wakes nothing.
    async fn lost_erases(&self, db: Db) -> Result<LostErases>;
    /// The databases born of `db`, and the attempts to bear one, as its lineage register tells them. Wakes nothing.
    async fn recorded_forks(&self, _db: Db) -> Result<rtdb_lineage::lineage::RecordedForks> {
        Err(Anomaly::from_code(rtdb_cell_records::errors::READ_ANSWER, "These heads have no lineage register"))
    }
    /// The recorded wait or decision about the declared loss of `db`.
    async fn loss_holds(&self, db: Db) -> Result<Option<LossHolds>>;
    /// Records what the custodian of the legal holds decided about exactly the loss `named`.
    async fn decide_loss_holds(&self, admitted: rtdb_reclaim_ledger::collection::AdmittedLossDecision) -> Result<LossHoldsAnswer>;
    /// The committed head of `db` and the `Standing` it carries; `None` before its birth.
    async fn head_view(&self, db: Db) -> Result<Option<HeadView>>;
    /// The head an act on `db` starts from. While a restore is pending that is its parked base, and the act ends the
    /// restore before it writes ([`Self::settle_standing_restore`]). Without one it is [`Self::head_view`].
    async fn basis_view(&self, db: Db) -> Result<Option<HeadView>>;
    /// Reopens an already admitted prepared-fork attachment during its own adoption.
    async fn head_for_attach(&self, db: Db) -> Result<Option<HeadView>>;
    /// The signed birth `child`'s head carries, once it has one.
    /// Checks the original Exact batch at the physical position obtained from the parent's version map.
    async fn verify_fork_log_cut(&self, parent: Db, cut: TerminalCut, seal: &[u8]) -> Result<()>;

    async fn fork_birth(&self, child: Db) -> Result<Option<Vec<u8>>>;
    /// Whether `db` was born over another database's history and no writer has opened it yet, so no batch of its own seals
    /// its position.
    async fn is_unopened(&self, db: Db) -> Result<bool>;
    async fn birth_evidence(&self, db: Db) -> Result<Option<Vec<u8>>>;
    /// The keepers' witnessed time, checked, carrying exact `policy_floor` and `effective_bounds`.
    async fn fork_time(&self, minimum: rtdb_cell_records::timing::ValidatedClockBounds) -> Result<rtdb_cell_records::timing::ForkTimeWitness>;
    /// The exact cut `db` restores to as of `as_of_micros`, from a head this node may seal (a restore's
    /// pending basis first), with that head's writer epoch.
    async fn resolve_restore_time(&self, db: Db, as_of_micros: i64) -> Result<(u64, TerminalCut)>;
    /// The position through which the keepers' recovery reseals the held batch `seal` that `evidence` records
    /// for `db`'s quarantined segment.
    async fn verify_quarantine_bound(&self, db: Db, evidence: &QuarantineEvidenceRecord, seal: &[u8]) -> Result<u64>;
    /// Installs the exact successor of the held batch `seal`, over `expected_version`. Returns the revision of the direct roll
    /// continuing the held batch, sealed now or found sealed by an earlier attempt. No writer is opened.
    async fn install_quarantine_successor(
        &self,
        db: Db,
        evidence: &QuarantineEvidenceRecord,
        seal: &[u8],
        expected_version: u64,
    ) -> Result<u64>;
    /// Verifies terminal evidence and returns the exact Cold head version it is prepared against,
    /// parking a held writer first if necessary. A split is verified over the parked head alone, whose recorded position
    /// can be past the cut of its children.
    async fn prepare_terminal_seal(&self, db: Db, expected_version: u64, evidence: &TerminalSealEvidenceRecord) -> Result<u64>;
    /// The exact seal of the batch holding the final cut of `evidence`, which the receipt of the End carries to its caller.
    /// A split whose seal is not found is refused, because no later call can add it.
    async fn terminal_cut_seal(&self, db: Db, evidence: &TerminalSealEvidenceRecord) -> Result<Option<KeptSeal>>;
    /// Reads the recorded restore receipt (including its cut proof and marker seal) for `retry_digest`,
    /// if storage already recorded that restore for `db`.
    async fn recorded_restore(&self, db: Db, retry_digest: [u8; 32]) -> Result<Option<(Option<Db>, RestoreReceipt)>>;
    /// Checks the occupied child's birth against the discard request and returns its signed birth
    /// or the authenticated physical position where the unsealed child inherited its root.
    async fn verify_discard_birth(&self, child: Db, target: &ForkDiscardTarget) -> Result<VerifiedDiscardBirth>;
    /// Retires an unborn reserved child, answering either the keepers' fence receipt bytes or `Occupied`
    /// when a head already exists for `child`.
    async fn retire_unborn(&self, child: Db, order: ForkDiscard, expected_feed_key: &[u8]) -> Result<RetireOutcome>;
    /// Durably fences an abandoned unborn birth via `retire_unborn`, or reports `Occupied` if a head already exists.
    async fn retire_abandoned_unborn(&self, db: Db) -> Result<AbandonedUnborn>;
    /// Arms a durable `DueKind::Unbound` timer before a birth begins, paced by keeper time.
    async fn arm_unbound_birth(&self, db: Db) -> Result<Option<rtdb_cell_due::due_queue::ArmedTimer>>;
    /// Ends when a birth attempt that began with this call has run for its whole bound, and answers why it is given up. A port
    /// without a bound never answers.
    async fn birth_outlived(&self) -> Anomaly;
    /// Clears the `DueKind::Unbound` timer that this attempt armed, once the birth bound its name or completed.
    async fn clear_unbound_birth(&self, armed: &rtdb_cell_due::due_queue::ArmedTimer) -> Result<()>;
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
    /// Waits out the declared-loss [`QuietWindow`](crate::decide::QuietWindow) built from the keepers'
    /// required limits (never 0 ms).
    async fn await_quiet(&self, db: Db) -> Result<()>;
    /// The fenced source's head version, position and carried `Live` standing.
    async fn prepared_move_version(&self, db: Db, from_pool: &Pool, authority: &MoveAuthority) -> Result<u64>;
    /// Retires the source copies of a move whose destination has been published.
    async fn retire_moved_dues(&self, guard: &MoveGuard<'_>) -> Result<()>;
    async fn run_hygiene(&self, db: Db) -> Result<()>;
    /// The held writer's roll ([`Seats::roll`](crate::lifecycle::seats::Seats::roll)), which hands back what
    /// `reopening` returns when it reseats.
    async fn roll(&self, db: Db, reopening: Reopening) -> Result<Rolled>;
    /// Releases the writer this node holds of `db`, if any, and shuts it down.
    async fn release(&self, db: Db);
    /// The old writer's half of a planned move ([`Seats::fence_for_move`](crate::lifecycle::seats::Seats::fence_for_move)):
    /// returns the exact predecessor the local writer successfully fenced. An error leaves the seat held if no fence was sent.
    async fn fence_for_move(&self, db: Db, target: MoveFenceTarget) -> Result<Option<Handed>>;
}

/// Which local writer tenure [`HeadAuthority::fence_for_move`] is permitted to fence.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MoveFenceTarget {
    /// Fence whatever active writer this node currently holds for the database.
    AnyHeld,
    /// Fence ONLY if the held seat and observed head still match this exact `(writer_epoch, segment)`.
    ExpectedTenure {
        writer_epoch: u64,
        segment: logkeeper_contract::SegmentId,
    },
    /// As `ExpectedTenure`, for a writer whose node cannot read the key of `segment`. A successor has proved that it can.
    UnreadTenure {
        writer_epoch: u64,
        segment: logkeeper_contract::SegmentId,
    },
}

impl MoveFenceTarget {
    /// The writer epoch and segment the fence is for, or `None` for whichever writer is held.
    pub fn expected(self) -> Option<(u64, logkeeper_contract::SegmentId)> {
        match self {
            Self::AnyHeld => None,
            Self::ExpectedTenure { writer_epoch, segment } | Self::UnreadTenure { writer_epoch, segment } => Some((writer_epoch, segment)),
        }
    }

    /// What the writer does before its fence.
    pub fn basis(self) -> rtdb_writer::MoveBasis {
        if acts_step::settles_first(self.fence()) { rtdb_writer::MoveBasis::Settled } else { rtdb_writer::MoveBasis::Unread }
    }

    fn fence(self) -> acts_step::Fence {
        match self {
            Self::AnyHeld => acts_step::Fence::Held,
            Self::ExpectedTenure { .. } => acts_step::Fence::Tenure,
            Self::UnreadTenure { .. } => acts_step::Fence::Unread,
        }
    }
}

/// Passive executor running pure `decide` / [`SealPlan`] plans under each database's single
/// [`Tenancy`] turn inside [`Residency`] (Pass C §1.3, §3.2).
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod acts_step;
mod bind_run;
mod birth;
mod clear_run;
mod create_run;
mod discard_run;
mod drop_run;
mod expire_run;
mod loss_run;
mod movement;
mod parking;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod pending_resume;
mod replay_run;
mod restoration;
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

pub use birth::Created;
pub use terminal::{ImportEnd, UnboundEnd};
pub use wake::{Handed, WakeBasis};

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
        cell: Cell,
        pool: Pool,
        residency: Arc<Residency>,
        records: ControlRecords,
        due_reporter: Arc<dyn DueReporter>,
        heads: Arc<dyn HeadAuthority>,
        legal_erasure_bound: Duration,
    ) -> Self {
        Self { cell, pool, residency, records, due_reporter, heads, legal_erasure_bound, started: StartedActs::default() }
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

    /// Records the equivocation this database's last writer reported, under the turn, before that writer or its tenancy
    /// is let go: from the held seat it withdrew, or from the tenancy that closed it. Answers whether there was one.
    /// Until the record lands the report stays owed, a withdrawn seat stays held for the writer tick to retry, and no
    /// writer is seated over it.
    pub(super) async fn settle_incident(&self, db: Db, tenancy: &Tenancy) -> Result<bool> {
        {
            // The seat is let go before the incident is recorded, because that releases the tenancy.
            let held = tenancy.held();
            let handed_off = held.as_ref()
                .map(|seated| crate::residency::occupancy(&seated.seat) == rtdb_writer::SeatOccupancy::HandedOff);
            if acts_step::asks_report(handed_off)
                && let Some(seated) = held
                && let Some(report) = seated.seat.writer().take_equivocation().await?
            {
                tenancy.owe_incident(report);
            }
        }
        let Some(report) = tenancy.owed_incident() else { return Ok(false) };
        self.record_equivocation_quarantine(db, tenancy, &report).await?;
        Ok(true)
    }

    async fn record_equivocation_quarantine(
        &self,
        db: Db,
        tenancy: &Tenancy,
        report: &EquivocationReport,
    ) -> Result<()> {
        // The writer had it recorded before it answered. An operator may have resolved the incident since, and marking it
        // again would undo that.
        if !report.recorded {
            let evidence = super::equivocation::evidence(db, report);
            let digest = evidence.digest();
            let key = self.records.quarantine_evidence_key(&self.cell, db, &digest)?;
            let _ = self.records.quarantine_evidence().create(&key, &evidence).await?;
            crate::lifecycle::aside(self.heads.apply_seal(db, SealOp::RecordQuarantine {
                mark: Quarantine { evidence_digest: digest, verified_through: None },
            })).await?;
        }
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
        mut post_seal_records: Vec<PostSealRecord>,
    ) -> Result<SealOutcome> {
        let dropped = matches!(plan.seal, SealOp::Drop { .. } | SealOp::DropUnderRestore { .. });
        let adopted = matches!(plan.seal, SealOp::Adopt { .. });
        let releases_tenancy = matches!(plan.seal, SealOp::Park { .. } | SealOp::Suspend { .. } | SealOp::End { .. } | SealOp::Drop { .. } | SealOp::DropUnderRestore { .. } | SealOp::DeclareLost { .. } | SealOp::Restore { .. });

        // 1. Pre-seal cover report (when needed).
        if let Some(cover) = &plan.cover {
            // Only a step that ends the database writes the dues of an ended one. The head can end after the act judged it. An
            // End that lands after this read stands above the cover: its exact report ranks higher and replaces the set, and an
            // invitation that the cover armed asks the head again when it fires.
            if !plan.seal.ends() { verbs::require_live(db, &self.heads.read_standing(db).await?.2)?; }
            self.due_reporter.report(db.0, plan.cover_position(), cover).await?;
        }

        // 2. Execute seal; abort before End on equivocation and record quarantine instead.
        let outcome = self.heads.apply_seal(db, plan.seal).await;
        if outcome.is_err() {
            // The seal alone says whether it can have landed.
            self.settle_released_incident(db, tenancy).await;
        }
        let outcome = outcome?;
        // The seal was sent. No failure from here on may tell the caller that its order did nothing.
        let finished: AfterApply<()> = async {
            let exact_position = match &outcome {
                SealOutcome::Sealed { version, lsn, .. } => ReportPosition::sealed(*version, Lsn(*lsn)),
                SealOutcome::Equivocated(report) => return Ok(self.record_equivocation_quarantine(db, tenancy, report).await?),
            };

            // Once a Park or End seal has landed, tenancy release is obligatory; exact report and
            // hygiene failures are retried separately without leaving a seat held on Suspended/Ended.
            if releases_tenancy {
                self.release_sealed_tenancy(tenancy).await;
            }
            self.settle_released_incident(db, tenancy).await;

            // 3. Create-only post-seal record writes.
            if dropped {
                let evidence = self.heads.selected_drop(db, exact_position.head_version).await?;
                post_seal_records.extend(drop_projections(db, evidence));
            }
            self.write_post_seal_records(db, post_seal_records).await?;

            // 4. Mandatory post-seal exact report (ALWAYS lands before the request's receipt).
            if adopted {
                self.due_reporter.record_adopted(db.0, exact_position, &plan.exact).await?;
            } else {
                self.due_reporter.report(db.0, exact_position, &plan.exact).await?;
            }

            // 5. Hygiene (read errors propagate; I05-07, I05-08).
            self.heads.run_hygiene(db).await?;
            Ok(())
        }.await;
        finished?;
        Ok(outcome)
    }

    /// Records an equivocation of a writer that an act let go. A failure is told of here and changes nothing of the act's end.
    async fn settle_released_incident(&self, db: Db, tenancy: &Tenancy) {
        if let Err(error) = self.settle_incident(db, tenancy).await {
            tracing::error!(target: "rtdb::incident", %db, code = %error.code.name, "A released writer's equivocation is not recorded yet");
        }
    }

    /// Writes the create-only records a confirmed seal carries; a retry finds them written.
    async fn write_post_seal_records(&self, db: Db, records: Vec<PostSealRecord>) -> Result<()> {
        for record in records {
            match record {
                PostSealRecord::DropEvidence(ev) => {
                    if self.records.record_drop(&self.pool, db, &ev).await? != ev {
                        return Err(Anomaly::from_code(rtdb_cell_records::errors::TERMINAL_EVIDENCE_UNSETTLED,
                            "The Drop projection disagrees with the selected keeper evidence"));
                    }
                }
                PostSealRecord::QuarantineEvidence(ev) => {
                    let key = self.records.quarantine_evidence_key(&self.cell, db, &ev.digest())?;
                    let _ = self.records.quarantine_evidence().create(&key, &ev).await?;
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
