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
use rtdb_standing::errors::STANDING_STATE;
use rtdb_format::census::CensusRegister;
use rtdb_history::fork_filter::ForkFilter;
use rtdb_store::register::{Cell, Db, Pool};
use rtdb_value::error::{Anomaly, AnomalyCategory, Result};
use rtdb_writer::EquivocationReport;

use crate::due::{Disposition, DueReporter, DueSet, ReportPosition};
use crate::name::DatabaseName;
use crate::records::{
    ControlFamily, ControlRecords, DropRecord, ForkDiscard, ForkDiscardTarget, LifecycleOutcome,
    MoveAuthority, MoveGuard, MovePhase, QuarantineEvidenceRecord, RestoreReceipt, TerminalSealEvidenceRecord,
};
use crate::decide::{LossEvidence, Place};
use crate::lifecycle::desk::HeadView;
use crate::lifecycle::pool_heads::RetireOutcome;
use rtdb_value::coord::{Lsn, TerminalCut, Version, WriterEpoch};
use crate::lifecycle::restore_points::RestorePoints;
use crate::lifecycle::seats::{Reopening, Rolled};
use crate::residency::{Residency, Tenancy, TenancyState};
use rtdb_standing::{
    CompletedResume, ExpectedHead, Quarantine, ResumeOrder, ResumeSelection, Service, Standing, StandingEvent, SuspensionCut, SuspensionId,
    TerminalDecision, quarantined,
};

/// The ONLY way to plan a seal (Pass C §1.6, §2, §3.3, T11a-C): every seal is bracketed by an
/// optional pre-seal cover report (`standing ⊔ exact`) and a mandatory post-seal exact report.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SealPlan<S> {
    /// Pre-seal cover report written at `(successor_version, Cover)`. Omitted when it would add
    /// nothing to the standing set (e.g. wake/takeover/resume over the same state, or move-out).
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

/// Abstract seal action carried inside [`SealPlan`] and executed by [`HeadAuthority`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SealOp {
    RecordQuarantine { mark: Quarantine },
    BeginResume { expected_version: u64, next_standing: Standing },
    FinishResume { expected_version: u64, next_standing: Standing },
    /// Update `Standing` in the head annex (with or without a head transition).
    CommitStanding { expected_version: u64, next_standing: Standing },
    /// Seat a successor writer at `writer_epoch` under `next_standing` (e.g. `Resuming` during
    /// Amendment 8 resume, before `CompleteResume` transitions to `Serving`).
    Seat { expected_version: u64, writer_epoch: u64, next_standing: Standing },
    /// Park a seated database into `Cold` carrying `next_standing`.
    Park { expected_version: u64, standing: Standing },
    /// Ends the specified serving epoch and publishes its suspension at the Park seal.
    Suspend { expected_version: u64, identity: SuspensionId },
    /// Seal a Drop using the evidence admitted for this database.
    Drop { expected_version: u64, evidence: DropEvidence },
    /// Seal a terminal `End` carrying `Standing::Ended(decision)`.
    End { expected_version: u64, decision: TerminalDecision },
    /// Restore the database to `target_position` under `next_standing`: an append under the seated
    /// writer when hot, `Cold{R} -> Cold{R'}` when parked.
    Restore {
        expected_version: u64,
        target_position: Version,
        next_standing: Standing,
        retry_digest: [u8; 32],
        kept: Option<Db>,
        custody_edep: Option<u64>,
    },
    /// Park the source and verify the owner streams are ready for a destination pull.
    PrepareMove { to_pool: Pool, authority: MoveAuthority },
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

/// The evidence selected by a fork order. A placed proof has a version and no cut anchor in the home log.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(untagged)]
pub enum ForkParentEvidence {
    LogSeal(Vec<u8>),
    }

/// A two-phase fork preparation: signed parent cut evidence, optional key-range filter, birth feed key,
/// child history window and reservation expiry (Pass C §3.2).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PreparedFork {
    pub custody_edep: Option<u64>,
    pub parent: Db,
    pub cut: TerminalCut,
    pub evidence: ForkParentEvidence,
    pub filter: Option<ForkFilter>,
    pub feed_key: Vec<u8>,
    pub window: Duration,
    pub expires_at: rtdb_store::register::Millis,
}

/// What a birth seals: the database is born `Cold` with no writer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BirthPlan {
    /// A new empty database, born with its census register.
    Created { founder: crate::records::OpenedFounder, window: Duration, census: CensusRegister, custody_edep: Option<u64> },
    /// A child of `parent` at its `cut_position`, optionally filtered to admitted key ranges.
    Forked { parent: Db, cut_position: u64, filter: Option<ForkFilter>, window: Duration, custody_edep: Option<u64> },
    /// The successor of a database declared lost, inheriting its newest durable root.
    LossSuccessor { lost: Db, window: Duration, custody_edep: Option<u64> },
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
    pub loss_cut: Option<crate::records::LossRecord>,
}

/// Exact seals for both ends of the erase-only interval selected by Resume.
pub struct ResumeCut {
    pub cut: SuspensionCut,
    pub fence_sealed: Option<Vec<u8>>,
    pub sealed: Option<Vec<u8>>,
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
    Succeed { name: DatabaseName, lost: Db, successor: Db, loss_cut: Option<crate::records::LossRecord> },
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

/// The one injected storage port backing [`LifecycleActs`] (Pass C §4: `seam` deleted, one
/// injected storage port stays). It keeps `LifecycleActs` testable over in-memory or real
/// Logkeeper heads.
#[async_trait]
pub trait HeadAuthority: Send + Sync {
    /// The committed head's version, log position and `Standing`.
    async fn read_standing(&self, db: Db) -> Result<(u64, u64, Standing)>;
    /// The logical frontier and writer epoch of the recorded head at `expected`.
    async fn restore_frontier(&self, db: Db, expected: logkeeper_contract::HeadVersion) -> Result<(Version, WriterEpoch)>;
    /// The committed head's version and where it is from this node; `None` when `db` does not exist.
    async fn locate(&self, db: Db) -> Result<Option<(u64, Place)>>;
    async fn apply_seal(&self, db: Db, op: SealOp) -> Result<SealOutcome>;
    async fn selected_drop(&self, db: Db, version: u64) -> Result<DropEvidence>;
    async fn selected_loss(&self, db: Db, version: u64) -> Result<LossOrder>;
    async fn resume_cut(&self, db: Db, expected_version: u64, fence: SuspensionCut) -> Result<ResumeCut>;
    /// Births `db` (`Heads::birth` → `Cold`); create-only, so a retry answers the birth that stands.
    async fn birth(&self, db: Db, plan: BirthPlan) -> Result<Born>;
    /// Prepares a two-phase fork child (`PrepareFork` / `PrepareFilteredFork`): verifies parent cut
    /// evidence and time, arms fork expiry and stages the child's `Cold{ForkRoot}` without binding a name.
    async fn prepare_fork(&self, child: Db, fork: PreparedFork) -> Result<Born>;
    /// Refuses an id anything ever used, read fresh: a head (an ended one is `crate::errors::PLANNED_ENDED`), a disposal
    /// tombstone, or a birth root no head followed.
    async fn require_unclaimed(&self, db: Db) -> Result<()>;
    /// Pass E's pure `derive` over `db`'s committed state, with or without a writer.
    async fn derive(&self, db: Db, disposition: Disposition) -> Result<DueSet>;
    /// Appends pass B's `Record::HistoryWindow` (an admitted window edit) on the writer this node holds of `db`,
    /// answering its position.
    async fn append_history_window(&self, db: Db, window: Duration) -> Result<u64>;
    /// Edits the census register on the writer this node holds of `db`.
    async fn edit_census_register(&self, db: Db, declaration: CensusRegister) -> Result<()>;
    /// The readable floor and restorable range, read on the writer this node holds of `db`.
    async fn restore_points(&self, db: Db) -> Result<RestorePoints>;
    /// The committed head of `db` and the `Standing` it carries; `None` before its birth.
    async fn head_view(&self, db: Db) -> Result<Option<HeadView>>;
    /// Reopens an already admitted prepared-fork attachment during its own adoption.
    async fn head_for_attach(&self, db: Db) -> Result<Option<HeadView>>;
    /// The signed birth `child`'s head carries, once it has one.
    /// Checks the original Exact batch at the physical position obtained from the parent's version map.
    async fn verify_fork_log_cut(&self, parent: Db, cut: TerminalCut, seal: &[u8]) -> Result<()>;

    async fn fork_birth(&self, child: Db) -> Result<Option<Vec<u8>>>;
    /// The keepers' witnessed time, checked, as its lower and upper bounds in micros.
    async fn fork_time(&self) -> Result<(i64, i64)>;
    /// The exact cut `db` restores to as of `as_of_micros`, from a head this node may seal (a restore's
    /// pending basis first), with that head's writer epoch.
    async fn resolve_restore_time(&self, db: Db, as_of_micros: i64) -> Result<(u64, TerminalCut)>;
    /// The position through which the keepers' recovery reseals the held batch `seal` that `evidence` records
    /// for `db`'s quarantined segment.
    async fn verify_quarantine_bound(&self, db: Db, evidence: &QuarantineEvidenceRecord, seal: &[u8]) -> Result<u64>;
    /// Installs the exact successor of the held batch `seal`, verified through `verified_through`: a direct roll
    /// continuing the held batch, sealed now or found sealed by an earlier attempt. No writer is opened.
    async fn install_quarantine_successor(
        &self,
        db: Db,
        evidence: &QuarantineEvidenceRecord,
        seal: &[u8],
        verified_through: u64,
    ) -> Result<()>;
    /// Verifies terminal evidence and returns the exact Cold head version it is prepared against,
    /// parking a held writer first if necessary.
    async fn prepare_terminal_seal(&self, db: Db, expected_version: u64, evidence: &TerminalSealEvidenceRecord) -> Result<u64>;
    /// Reads the recorded restore receipt (including its cut proof and marker seal) for `retry_digest`,
    /// if storage already recorded that restore for `db`.
    async fn recorded_restore(&self, db: Db, retry_digest: [u8; 32]) -> Result<Option<(Option<Db>, RestoreReceipt)>>;
    /// Checks the occupied child's birth against the discard request and returns its signed birth
    /// or the authenticated physical position where the unsealed child inherited its root.
    async fn verify_discard_birth(&self, child: Db, target: &ForkDiscardTarget) -> Result<VerifiedDiscardBirth>;
    /// Retires an unborn reserved child, answering either the keepers' fence receipt bytes or `Occupied`
    /// when a head already exists for `child`.
    async fn retire_unborn(&self, child: Db, order: ForkDiscard, expected_feed_key: &[u8]) -> Result<RetireOutcome>;
    /// Waits out the declared-loss [`QuietWindow`](crate::decide::QuietWindow) built from the keepers'
    /// required limits (never 0 ms).
    async fn await_quiet(&self, db: Db) -> Result<()>;
    /// The fenced source's head version, position and carried `Live` standing.
    async fn prepared_move_version(&self, db: Db, from_pool: &Pool, authority: &MoveAuthority) -> Result<u64>;
    /// Retires the source copies of a move whose destination has been published.
    async fn retire_moved_dues(&self, guard: &MoveGuard<'_>) -> Result<()>;
    async fn run_hygiene(&self, db: Db) -> Result<()>;
    /// The held writer's roll ([`Seats::roll`](crate::lifecycle::seats::Seats::roll)), holding what `reopening`
    /// returns across a teardown.
    async fn roll(&self, db: Db, reopening: Reopening) -> Result<Rolled>;
    /// Releases the writer this node holds of `db`, if any, and shuts it down.
    async fn release(&self, db: Db);
    /// The old writer's half of a planned move ([`Seats::fence_for_move`](crate::lifecycle::seats::Seats::fence_for_move)):
    /// answers whether this node held a writer of `db` to fence.
    async fn fence_for_move(&self, db: Db) -> Result<bool>;
}

/// Passive executor running pure `decide` / [`SealPlan`] plans under each database's single
/// [`Tenancy`] turn inside [`Residency`] (Pass C §1.3, §3.2).
mod on_writer;
mod reads;
mod verbs;
mod wake;

pub use verbs::Created;
pub use wake::Handed;

pub struct LifecycleActs {
    cell: Cell,
    pool: Pool,
    residency: Arc<Residency>,
    records: ControlRecords,
    due_reporter: Arc<dyn DueReporter>,
    heads: Arc<dyn HeadAuthority>,
    /// `domainStorage.legalErasureBound` as configured on this node; stamps the drops this node ends itself.
    legal_erasure_bound: Duration,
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
        Self { cell, pool, residency, records, due_reporter, heads, legal_erasure_bound }
    }

    pub fn residency(&self) -> &Arc<Residency> { &self.residency }
    pub fn heads(&self) -> &Arc<dyn HeadAuthority> { &self.heads }
    pub fn records(&self) -> &ControlRecords { &self.records }
    pub fn cell(&self) -> &Cell { &self.cell }
    pub fn pool(&self) -> &Pool { &self.pool }

    async fn record_equivocation_quarantine(
        &self,
        db: Db,
        tenancy: &Tenancy,
        report: &EquivocationReport,
    ) -> Result<()> {
        let evidence = QuarantineEvidenceRecord {
            database: db,
            genesis: report.genesis.clone(),
            held: report.held.clone(),
            sent: report.sent.clone(),
        };
        let digest = evidence.digest();
        let key = ControlFamily::QuarantineEvidence.key(self.cell.as_str(), &[&db.to_string()])?;
        let _ = self.records.quarantine_evidence().create(&key, &evidence).await?;
        self.heads.apply_seal(db, SealOp::RecordQuarantine {
            mark: Quarantine { evidence_digest: digest, verified_through: None },
        }).await?;
        tenancy.swap_state(TenancyState::Released);
        self.residency.prune_if_released(db);
        Ok(())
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
        let dropped = matches!(plan.seal, SealOp::Drop { .. });
        let releases_tenancy = matches!(plan.seal, SealOp::Park { .. } | SealOp::Suspend { .. } | SealOp::End { .. } | SealOp::Drop { .. } | SealOp::DeclareLost { .. });

        // 1. Pre-seal cover report (when needed).
        if let Some(cover) = &plan.cover {
            self.due_reporter.report(db.0, plan.cover_position(), cover).await?;
        }

        // 2. Execute seal; abort before End on equivocation and record quarantine instead.
        let outcome = self.heads.apply_seal(db, plan.seal).await?;
        let exact_position = match &outcome {
            SealOutcome::Sealed { version, lsn, .. } => ReportPosition::sealed(*version, Lsn(*lsn)),
            SealOutcome::Equivocated(report) => {
                self.record_equivocation_quarantine(db, tenancy, report).await?;
                return Ok(outcome);
            }
        };

        // Once a Park or End seal has landed, tenancy release is obligatory; exact report and
        // hygiene failures are retried separately without leaving a seat held on Suspended/Ended.
        if releases_tenancy {
            tenancy.swap_state(TenancyState::Released);
            self.residency.prune_if_released(db);
        }

        // 3. Create-only post-seal record writes.
        if dropped {
            let evidence = self.heads.selected_drop(db, exact_position.head_version).await?;
            post_seal_records.extend(drop_projections(db, evidence));
        }
        self.write_post_seal_records(db, post_seal_records).await?;

        // 4. Mandatory post-seal exact report (ALWAYS lands before the request's receipt).
        self.due_reporter.report(db.0, exact_position, &plan.exact).await?;

        // 5. Hygiene (read errors propagate; I05-07, I05-08).
        self.heads.run_hygiene(db).await?;

        Ok(outcome)
    }

    /// Writes the create-only records a confirmed seal carries; a retry finds them written.
    async fn write_post_seal_records(&self, db: Db, records: Vec<PostSealRecord>) -> Result<()> {
        for record in records {
            match record {
                PostSealRecord::DropEvidence(ev) => {
                    if self.records.record_drop(&self.pool, db, &ev).await? != ev {
                        return Err(Anomaly::from_code(crate::errors::TERMINAL_EVIDENCE_UNSETTLED,
                            "The Drop projection disagrees with the selected keeper evidence"));
                    }
                }
                PostSealRecord::QuarantineEvidence(ev) => {
                    let key = ControlFamily::QuarantineEvidence.key(self.cell.as_str(), &[&db.to_string()])?;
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
                let guard = MoveGuard {
                    records: &self.records, cell: &self.cell, database: db, from: &from, to: &self.pool,
                    authority: &authority, phase: MovePhase::Adopt,
                };
                self.records.bind_adopted_name(name.as_str(), &guard).await
            }
            NameWrite::Drop { name, db } => self.records.drop_name(&self.pool, name.as_str(), db).await,
            NameWrite::Succeed { name, lost, successor, loss_cut } => {
                if let Some(cut) = loss_cut {
                    self.records.record_loss_cut(&self.cell, lost, cut).await?;
                }
                self.records.succeed_name(&self.cell, &self.pool, name.as_str(), lost, successor).await
            }
        }
    }

    /// Amendment 8 suspension act: transitions `Standing` -> `Suspending` -> `Suspended`, releases
    /// any held seat/writer so the suspended database holds NO idle seat, and brackets the park
    /// seal with cover and exact reports.
    pub async fn suspend(
        &self,
        db: Db,
        identity: SuspensionId,
        parked_set: DueSet,
    ) -> Result<LifecycleOutcome> {
        let tenancy = self.residency.tenancy(db);
        let _turn = tenancy.lock_turn().await;
        let (version, _, current) = self.heads.read_standing(db).await?;
        if let Standing::Live { service: Service::Suspended { identity: held, fence: cut, .. }, .. } = &current
            && held == &identity
        {
            return Ok(LifecycleOutcome::Suspended { identity, cut: *cut });
        }
        current.require_not_resuming()?;
        self.retain_completed_resume(db, &current).await?;
        let successor = version.checked_add(1).ok_or_else(|| rtdb_log::log_error(logkeeper_contract::Refusal::Exhausted))?;
        let plan = SealPlan::for_park(
            parked_set,
            SealOp::Suspend { expected_version: version, identity: identity.clone() },
            successor,
        );
        match self.execute_seal_plan_locked(db, &tenancy, plan, Vec::new()).await? {
            SealOutcome::Sealed { .. } => {
                let (_, _, standing) = self.heads.read_standing(db).await?;
                if let Standing::Live { service: Service::Suspended { identity: held, fence: cut, .. }, .. } = standing
                    && held == identity
                {
                    return Ok(LifecycleOutcome::Suspended { identity, cut });
                }
                Err(Anomaly::from_code(rtdb_log::errors::LOG_UNKNOWN, "The original suspension seal cannot be confirmed"))
            }
            SealOutcome::Equivocated(_) => Err(Anomaly::from_code(rtdb_writer::errors::WRITER_QUARANTINED, "Writer equivocated during suspend; database quarantined")),
        }
    }

    /// Reopens the selected Resume or records its exact predecessor before seating.
    pub async fn resume(
        &self, db: Db, suspended_epoch: u64, expected_cut: TerminalCut, order: ResumeOrder, serving_set: DueSet,
    ) -> Result<LifecycleOutcome> {
        let tenancy = self.residency.tenancy(db);
        let _turn = tenancy.lock_turn().await;
        let view = self.heads.head_view(db).await?.ok_or_else(Anomaly::ended)?;
        let current = view.standing;
        let exhausted = || rtdb_log::log_error(logkeeper_contract::Refusal::Exhausted);
        let (resuming, pending_version) = match &current {
            Standing::Live { service: Service::Serving { resumed: Some(completed), .. }, .. }
                if completed.selected.order == order => {
                self.report_resume(db, completed).await?;
                return Ok(resume_outcome(completed));
            }
            Standing::Live { service: Service::Resuming { selected, .. }, .. } => {
                if selected.order != order {
                    return Err(rtdb_standing::StandingRefusal::ResumeBusy { fingerprint: selected.order.fingerprint }.into_anomaly());
                }
                current.require_unquarantined(db)?;
                (current, view.version)
            }
            Standing::Live { service: Service::Suspended { identity, fence, verified_through, .. }, .. } => {
                current.require_unquarantined(db)?;
                if identity.database_id != db.0 || identity.writer_epoch != suspended_epoch {
                    return Err(Anomaly::gone("The suspension scope has been replaced"));
                }
                if expected_cut != (TerminalCut { position: view.position, time_micros: view.time_micros }) {
                    return Err(rtdb_standing::StandingRefusal::HeadMismatch {
                        current_head: view.position, current_version: view.version, suspension_identity: identity.clone(),
                    }.into_anomaly());
                }
                let ResumeCut { cut, fence_sealed, sealed } = self.heads.resume_cut(db, view.version, *fence).await?;
                let began = view.version.checked_add(1).ok_or_else(exhausted)?;
                let successor_epoch = began.checked_add(1).ok_or_else(exhausted)?;
                let retired_through = match &current {
                    Standing::Live { service, .. } => service.retired_through(),
                    Standing::Ended(_) => unreachable!(),
                };
                let selected = Box::new(ResumeSelection {
                    order, pool: self.pool.clone(), fence: *fence, cut, verified_through: *verified_through, successor_epoch, fence_sealed, sealed, due: serving_set,
                });
                let resuming = current.step(StandingEvent::BeginResume {
                    expected_head: ExpectedHead { position: view.position, version: view.version },
                    retire_through: retired_through.max(identity.writer_epoch),
                    selected,
                }).map_err(rtdb_standing::StandingRefusal::into_anomaly)?;
                match self.heads.apply_seal(db, SealOp::BeginResume {
                    expected_version: view.version, next_standing: resuming.clone(),
                }).await? {
                    SealOutcome::Sealed { version, .. } if version == began => (resuming, version),
                    _ => return Err(resume_unsettled()),
                }
            }
            Standing::Live { .. } | Standing::Ended(_) => {
                return Err(Anomaly::from_code(STANDING_STATE, "Database is not suspended"));
            }
        };
        let Standing::Live { service: Service::Resuming { selected, .. }, .. } = &resuming else {
            return Err(resume_unsettled());
        };
        let successor_epoch = selected.successor_epoch;
        let predecessor = selected.cut.head_version.checked_add(1).ok_or_else(exhausted)?;
        let seated_version = if pending_version == predecessor {
            match self.heads.apply_seal(db, SealOp::Seat {
                expected_version: predecessor, writer_epoch: successor_epoch, next_standing: resuming.clone(),
            }).await? {
                SealOutcome::Sealed { version, writer_epoch, .. } if writer_epoch == successor_epoch && version == successor_epoch => version,
                SealOutcome::Sealed { .. } => return Err(resume_unsettled()),
                SealOutcome::Equivocated(report) => {
                    self.record_equivocation_quarantine(db, &tenancy, &report).await?;
                    return Err(quarantined(db));
                }
            }
        } else {
            // The keeper installed the original seat before this process lost its reply.
            let (version, place) = self.heads.locate(db).await?.ok_or_else(resume_unsettled)?;
            if version != pending_version || pending_version != successor_epoch || view.writer_epoch != successor_epoch
                || !matches!(place, Place::Here | Place::Writer(_))
            {
                return Err(resume_unsettled());
            }
            version
        };
        let completion_version = seated_version.checked_add(1).ok_or_else(exhausted)?;
        let next_standing = resuming.step(StandingEvent::CompleteResume { successor_epoch, completion_version })
            .map_err(rtdb_standing::StandingRefusal::into_anomaly)?;
        let Standing::Live { service: Service::Serving { resumed: Some(completed), .. }, .. } = &next_standing else {
            return Err(resume_unsettled());
        };
        let outcome = resume_outcome(completed);
        match self.heads.apply_seal(db, SealOp::FinishResume {
            expected_version: seated_version, next_standing: next_standing.clone(),
        }).await? {
            SealOutcome::Sealed { version, writer_epoch, .. } if version == completion_version && writer_epoch == successor_epoch => {
                self.report_resume(db, completed).await?;
                Ok(outcome)
            }
            _ => Err(resume_unsettled()),
        }
    }

    pub(super) async fn retain_completed_resume(&self, db: Db, standing: &Standing) -> Result<()> {
        let Standing::Live { service: Service::Serving { resumed: Some(completed), .. }, .. } = standing else {
            return Ok(());
        };
        use rtdb_store::register::UpdateOutcome;
        let order = &completed.selected.order;
        let pool = &completed.selected.pool;
        let key = self.records.receipt_key(pool, &order.key)?;
        let receipt = self.records.receipts().read(&key).await?;
        if let Some(record) = receipt {
            if record.value.request_fingerprint != order.fingerprint {
                return Err(resume_unsettled());
            }
            let outcome = resume_outcome(completed);
            if let Some(recorded) = record.value.outcome {
                return if recorded == outcome { Ok(()) } else { Err(resume_unsettled()) };
            }
            self.report_resume(db, completed).await?;
            match self.records.finish_receipt(pool, &order.key, order.fingerprint, outcome.clone()).await? {
                UpdateOutcome::Applied(record) | UpdateOutcome::Unchanged(Some(record))
                    if record.value.outcome.as_ref() == Some(&outcome) => return Ok(()),
                _ => {}
            }
        }
        let watermark = self.records.receipt_watermarks()
            .read(&self.records.receipt_watermark_key(pool)?).await?.map_or(i64::MIN, |record| record.value);
        if order.key.issued_at_millis <= watermark { return Ok(()); }
        Err(resume_unsettled())
    }

    async fn report_resume(&self, db: Db, completed: &CompletedResume) -> Result<()> {
        self.due_reporter.report(db.0, ReportPosition::sealed(completed.completion_version, Lsn(completed.selected.cut.head_position)), &completed.selected.due).await?;
        self.heads.run_hygiene(db).await
    }

}

fn resume_outcome(completed: &CompletedResume) -> LifecycleOutcome {
    crate::records::LifecycleOutcome::Resumed {
        identity: completed.identity.clone(),
        successor_epoch: completed.selected.successor_epoch,
        resumed_position: completed.selected.cut.head_position,
        evidence: Box::new(crate::records::ResumeEvidence {
            pool: completed.selected.pool.clone(),
            retry_key: completed.selected.order.retry_key.clone(),
            suspension: completed.selected.fence,
            cut: completed.selected.cut,
            fence_sealed: completed.selected.fence_sealed.clone(),
            sealed: completed.selected.sealed.clone(),
        }),
    }
}

fn resume_unsettled() -> Anomaly {
    Anomaly::from_code(rtdb_log::errors::LOG_UNKNOWN, "The original Resume successor has not been confirmed")
}

#[cfg(test)]
mod tests {
    use std::future::Future;
    use std::pin::Pin;

    use parking_lot::Mutex;
    use tokio::sync::Notify;
    use uuid::Uuid;

    use super::*;
    use crate::due::DuePurpose;
    use crate::lifecycle::desk::{DropScope, IdClaim, LifecycleAct};
    use crate::records::{DatabaseClass, ForkDiscard, ForkDisposition, MoveAdmission, MoveReservation, Relocation, RouteClaim, RouteGeneration};
    use crate::lifecycle::restore_points::RestorePoints;
    use rtdb_standing::Quarantine;
    const UNAVAILABLE: rtdb_value::error::Code = rtdb_value::error::Code::new("rtdb.test/unavailable", rtdb_value::error::Kind::Unavailable(rtdb_value::error::UnavailableKind::Unavailable));

    #[derive(Default)]
    struct TerminalCasGate {
        reached: Notify,
        proceed: Notify,
    }

    #[derive(Default)]
    struct Trace {
        standing_refusal: Mutex<Option<Anomaly>>,
        events: Mutex<Vec<String>>,
        reports: Mutex<Vec<ReportPosition>>,
        standing: Mutex<(u64, u64, Standing)>,
        equivocate_next: Mutex<bool>,
        fail_next_seat: Mutex<bool>,
        lose_seat_reply: Mutex<bool>,
        seat_epoch_override: Mutex<Option<u64>>,
        fail_next_exact_report: Mutex<bool>,
        fail_next_hygiene: Mutex<bool>,
        terminal_cas_gate: Mutex<Option<Arc<TerminalCasGate>>>,
        drop_evidence: Mutex<Option<DropEvidence>>,
        loss_evidence: Mutex<Option<LossOrder>>,
        restore_marker_lsn: Mutex<Option<u64>>,
        restore_frontier: Mutex<Option<Version>>,
        epoch: Mutex<u64>,
        births: Mutex<Vec<(Db, BirthPlan)>>,
        windows: Mutex<Vec<(Db, Duration)>>,
        retired: Mutex<Vec<Db>>,
        quiet_waits: Mutex<usize>,
        derived: Mutex<Vec<(Db, Disposition)>>,
        carried: Mutex<Standing>,
        place: Mutex<Option<Place>>,
        verified_bound: Mutex<Option<u64>>,
        successor_outside_bound: Mutex<bool>,
    }

    impl DueReporter for Trace {
        fn report<'a>(
            &'a self,
            _db: Uuid,
            position: ReportPosition,
            _set: &'a DueSet,
        ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>> {
            if !position.is_cover() && *self.fail_next_exact_report.lock() {
                *self.fail_next_exact_report.lock() = false;
                self.events.lock().push(format!("exact-failed:v{}", position.head_version));
                return Box::pin(async { Err(Anomaly::from_code(UNAVAILABLE, "injected exact report failure")) });
            }
            let label = if position.is_cover() {
                format!("cover:v{}", position.head_version)
            } else {
                format!("exact:v{}", position.head_version)
            };
            self.events.lock().push(label);
            self.reports.lock().push(position);
            Box::pin(async { Ok(()) })
        }
    }

    #[async_trait]
    impl HeadAuthority for Trace {
        async fn read_standing(&self, _db: Db) -> Result<(u64, u64, Standing)> {
            if let Some(error) = self.standing_refusal.lock().clone() { return Err(error); }
            Ok(self.standing.lock().clone())
        }

        async fn restore_frontier(&self, _db: Db, expected: logkeeper_contract::HeadVersion) -> Result<(Version, WriterEpoch)> {
            let standing = self.standing.lock();
            assert_eq!(standing.0, expected.0);
            Ok((self.restore_frontier.lock().unwrap_or(Version(standing.1)), WriterEpoch(*self.epoch.lock())))
        }

        async fn locate(&self, _db: Db) -> Result<Option<(u64, Place)>> {
            let version = self.standing.lock().0;
            let place = self.place.lock().clone().unwrap_or(Place::Parked {
                version: logkeeper_contract::HeadVersion(version),
                root: bytes::Bytes::new(),
            });
            Ok(Some((version, place)))
        }

        async fn roll(&self, _db: Db, _reopening: Reopening) -> Result<Rolled> {
            self.events.lock().push("roll".into());
            Ok(Rolled::Kept)
        }

        async fn release(&self, _db: Db) {
            self.events.lock().push("release".into());
        }

        async fn fence_for_move(&self, _db: Db) -> Result<bool> {
            self.events.lock().push("fence-for-move".into());
            Ok(true)
        }

        async fn selected_drop(&self, _db: Db, version: u64) -> Result<DropEvidence> {
            assert_eq!(self.standing.lock().0, version);
            self.drop_evidence.lock().clone().ok_or_else(Anomaly::ended)
        }

        async fn resume_cut(&self, _: Db, expected_version: u64, _: SuspensionCut) -> Result<ResumeCut> {
            let state = self.standing.lock();
            assert_eq!(state.0, expected_version);
            Ok(ResumeCut {
                cut: SuspensionCut { head_version: state.0, head_position: state.1, time_micros: None, frame_digest: None },
                fence_sealed: None, sealed: None,
            })
        }

        async fn selected_loss(&self, _db: Db, version: u64) -> Result<LossOrder> {
            assert_eq!(self.standing.lock().0, version);
            self.loss_evidence.lock().clone().ok_or_else(Anomaly::ended)
        }

        async fn apply_seal(&self, _db: Db, op: SealOp) -> Result<SealOutcome> {
            if matches!(&op, SealOp::End { .. }) {
                let gate = self.terminal_cas_gate.lock().take();
                if let Some(gate) = gate {
                    gate.reached.notify_one();
                    gate.proceed.notified().await;
                }
            }
            if *self.equivocate_next.lock() {
                *self.equivocate_next.lock() = false;
                self.events.lock().push("equivocated".into());
                return Ok(SealOutcome::Equivocated(EquivocationReport {
                    genesis: vec![1],
                    held: Some(vec![2]),
                    sent: vec![3],
                }));
            }
            let mut state = self.standing.lock();
            match op {
                SealOp::RecordQuarantine { mark } => {
                    state.0 += 1;
                    state.2 = state.2.step(StandingEvent::RecordQuarantine(mark)).map_err(|error| error.into_anomaly())?;
                    self.events.lock().push(format!("seal:v{}", state.0));
                }
                SealOp::Park { expected_version, standing } => {
                    assert_eq!(state.0, expected_version);
                    assert_eq!(state.2, standing);
                    state.0 += 1;
                    self.events.lock().push(format!("seal:v{}", state.0));
                }
                SealOp::CommitStanding { expected_version, next_standing }
                | SealOp::BeginResume { expected_version, next_standing }
                | SealOp::FinishResume { expected_version, next_standing } => {
                    assert_eq!(state.0, expected_version, "seal expected_version mismatch");
                    state.0 += 1;
                    state.2 = next_standing;
                    self.events.lock().push(format!("seal:v{}", state.0));
                }
                SealOp::Suspend { expected_version, identity } => {
                    assert_eq!(state.0, expected_version);
                    state.0 += 1;
                    let cut = SuspensionCut { head_position: state.1, head_version: state.0, time_micros: None, frame_digest: None };
                    state.2 = state.2.suspend_at(identity, cut)?;
                    self.events.lock().push(format!("seal:v{}", state.0));
                }
                SealOp::Seat { expected_version, writer_epoch, next_standing } => {
                    if *self.fail_next_seat.lock() {
                        *self.fail_next_seat.lock() = false;
                        self.events.lock().push(format!("seat-failed:e{writer_epoch}"));
                        return Err(Anomaly::from_code(UNAVAILABLE, "injected seat failure"));
                    }
                    assert_eq!(state.0, expected_version, "seat expected_version mismatch");
                    state.0 += 1;
                    state.2 = next_standing;
                    *self.epoch.lock() = self.seat_epoch_override.lock().take().unwrap_or(writer_epoch);
                    self.events.lock().push(format!("seat:v{}:e{writer_epoch}", state.0));
                    if *self.lose_seat_reply.lock() {
                        *self.lose_seat_reply.lock() = false;
                        *self.place.lock() = Some(Place::Here);
                        return Err(resume_unsettled());
                    }
                }
                SealOp::Drop { expected_version, evidence } => {
                    assert_eq!(state.0, expected_version);
                    state.0 += 1;
                    state.2 = Standing::Ended(TerminalDecision::Dropped { end_position: state.1 });
                    *self.drop_evidence.lock() = Some(evidence);
                    self.events.lock().push(format!("end:v{}", state.0));
                }
                SealOp::End { expected_version, decision } => {
                    if state.0 != expected_version {
                        return Err(Anomaly::from_code(rtdb_log::errors::HEAD_MOVED, "The head moved before End"));
                    }
                    state.0 += 1;
                    state.2 = Standing::Ended(decision);
                    self.events.lock().push(format!("end:v{}", state.0));
                }
                SealOp::Restore { expected_version, target_position, next_standing, .. } => {
                    assert_eq!(state.0, expected_version, "restore expected_version mismatch");
                    state.0 += 1;
                    state.1 = (*self.restore_marker_lsn.lock()).unwrap_or(target_position.0);
                    state.2 = next_standing;
                    self.events.lock().push(format!("restore:v{}:@{target_position}", state.0));
                }
                SealOp::PrepareMove { .. } => {
                    self.events.lock().push(format!("prepare-move:v{}", state.0));
                }
                SealOp::Adopt { from_pool, .. } => {
                    state.0 += 1;
                    state.2 = self.carried.lock().clone();
                    self.events.lock().push(format!("adopt:v{}:{from_pool}", state.0));
                }
                SealOp::DeclareLost { expected_version, end_position, order } => {
                    assert_eq!(state.0, expected_version, "declared-loss expected_version mismatch");
                    assert!(order.evidence.is_complete(), "a declared loss carries complete operator evidence");
                    state.0 += 1;
                    state.2 = Standing::Ended(TerminalDecision::Lost { successor: order.successor.0, end_position });
                    *self.loss_evidence.lock() = Some(*order);
                    self.events.lock().push(format!("lost:v{}", state.0));
                }
            }
            Ok(SealOutcome::Sealed { version: state.0, lsn: state.1, writer_epoch: *self.epoch.lock() })
        }

        async fn birth(&self, db: Db, plan: BirthPlan) -> Result<Born> {
            let mut births = self.births.lock();
            if let Some(index) = births.iter().position(|(born, _)| *born == db) {
                assert_eq!(births[index].1, plan, "a retried birth replays the same plan");
                self.events.lock().push(format!("birth-replayed:{db}"));
            } else {
                births.push((db, plan));
                self.events.lock().push(format!("birth:{db}"));
            }
            Ok(Born { version: 1, lsn: 0, writer_epoch: 1, birth_bytes: db.0.as_bytes().to_vec(), loss_cut: None })
        }

        async fn prepare_fork(&self, child: Db, fork: PreparedFork) -> Result<Born> {
            self.birth(
                child,
                BirthPlan::Forked {
                    parent: fork.parent,
                    cut_position: fork.cut.position,
                    filter: fork.filter,
                    window: fork.window,
                    custody_edep: fork.custody_edep,
                },
            )
            .await
        }

        async fn require_unclaimed(&self, db: Db) -> Result<()> {
            if self.births.lock().iter().any(|(born, _)| *born == db) {
                return Err(Anomaly::from_code(crate::errors::CLAIMED_ID_TAKEN, format!("{db} is used")));
            }
            Ok(())
        }

        async fn derive(&self, db: Db, disposition: Disposition) -> Result<DueSet> {
            self.derived.lock().push((db, disposition));
            Ok(DueSet::empty())
        }

        async fn append_history_window(&self, db: Db, window: Duration) -> Result<u64> {
            self.windows.lock().push((db, window));
            self.events.lock().push(format!("window:{}", window.as_secs()));
            let mut state = self.standing.lock();
            state.1 += 1;
            Ok(state.1)
        }

        async fn edit_census_register(&self, _db: Db, _declaration: CensusRegister) -> Result<()> {
            self.events.lock().push("census".into());
            Ok(())
        }


        async fn restore_points(&self, _db: Db) -> Result<RestorePoints> {
            self.events.lock().push("points".into());
            Ok(RestorePoints {
                readable_floor: crate::lifecycle::restore_points::ReadableFloor { system_time_micros: 5, history_window_secs: 60 },
                restorable: crate::lifecycle::restore_points::RestorableRange { from_micros: 5, through_micros: 9 },
            })
        }

        async fn verify_quarantine_bound(&self, _db: Db, evidence: &QuarantineEvidenceRecord, seal: &[u8]) -> Result<u64> {
            assert_eq!(evidence.held.as_deref(), Some(seal), "only the held seal is verified");
            self.events.lock().push("verify-bound".into());
            self.verified_bound.lock().ok_or_else(|| Anomaly::from_code(crate::errors::QUARANTINE_EVIDENCE, "not resealed"))
        }

        async fn install_quarantine_successor(
            &self,
            _db: Db,
            _evidence: &QuarantineEvidenceRecord,
            _seal: &[u8],
            verified_through: u64,
        ) -> Result<()> {
            if *self.successor_outside_bound.lock() {
                self.events.lock().push("successor-outside-bound".into());
                return Err(Anomaly::from_code(crate::errors::QUARANTINE_OUTSIDE_BOUND, "no exact successor"));
            }
            self.events.lock().push(format!("install-successor:@{verified_through}"));
            Ok(())
        }

        async fn head_view(&self, _db: Db) -> Result<Option<HeadView>> {
            let (version, position, standing) = self.standing.lock().clone();
            Ok(Some(HeadView { version, position, time_micros: None, writer_epoch: *self.epoch.lock(), standing }))
        }

        async fn verify_fork_log_cut(&self, _: Db, _: TerminalCut, _: &[u8]) -> Result<()> { Ok(()) }

        async fn fork_birth(&self, child: Db) -> Result<Option<Vec<u8>>> {
            Ok(self.births.lock().iter().any(|(born, _)| *born == child).then(|| child.0.as_bytes().to_vec()))
        }

        async fn fork_time(&self) -> Result<(i64, i64)> {
            Ok((100, 200))
        }

        async fn resolve_restore_time(&self, _db: Db, as_of_micros: i64) -> Result<(u64, TerminalCut)> {
            self.events.lock().push(format!("restore-time:{as_of_micros}"));
            Ok((*self.epoch.lock(), TerminalCut { position: 7, time_micros: Some(as_of_micros) }))
        }

        async fn prepare_terminal_seal(&self, _db: Db, expected_version: u64, _evidence: &TerminalSealEvidenceRecord) -> Result<u64> {
            Ok(expected_version)
        }

        async fn recorded_restore(&self, _db: Db, _retry_digest: [u8; 32]) -> Result<Option<(Option<Db>, RestoreReceipt)>> {
            Ok(None)
        }

        async fn verify_discard_birth(&self, _child: Db, _target: &ForkDiscardTarget) -> Result<VerifiedDiscardBirth> {
            unreachable!("the trace only retires unborn forks")
        }

        async fn retire_unborn(&self, child: Db, _order: ForkDiscard, _expected_feed_key: &[u8]) -> Result<RetireOutcome> {
            self.retired.lock().push(child);
            self.events.lock().push(format!("retire-unborn:{child}"));
            Ok(RetireOutcome::Unborn(b"fence".to_vec()))
        }

        async fn await_quiet(&self, _db: Db) -> Result<()> {
            *self.quiet_waits.lock() += 1;
            self.events.lock().push("quiet".into());
            Ok(())
        }

        async fn prepared_move_version(&self, _db: Db, _from_pool: &Pool, _: &MoveAuthority) -> Result<u64> { Ok(6) }

        async fn head_for_attach(&self, db: Db) -> Result<Option<HeadView>> { self.head_view(db).await }

        async fn retire_moved_dues(&self, _guard: &MoveGuard<'_>) -> Result<()> { Ok(()) }

        async fn run_hygiene(&self, _db: Db) -> Result<()> {
            if *self.fail_next_hygiene.lock() {
                *self.fail_next_hygiene.lock() = false;
                self.events.lock().push("hygiene-failed".into());
                return Err(Anomaly::from_code(UNAVAILABLE, "injected hygiene failure"));
            }
            self.events.lock().push("hygiene".into());
            Ok(())
        }
    }

    fn test_birth_access(cell: &Cell, subject: &str) -> rtdb_database::attached::TenantAccess {
        let realm = rtdb_value::names::CellName::try_from(cell.to_string()).unwrap();
        rtdb_database::attached::TenantAccess::restricted(
            rtdb_value::tenant::TenantSelectors::for_local(realm, subject, None).unwrap(),
        )
    }

    fn test_resume_order(number: u8) -> ResumeOrder {
        ResumeOrder {
            key: rtdb_standing::ReceiptKey { issued_at_millis: 1, principal: "owner".into(), key: number.to_string() },
            fingerprint: [number; 32], retry_key: vec![number; 16],
        }
    }

    #[tokio::test]
    async fn acts_executes_cover_seal_records_exact_hygiene_and_amendment_8_suspend_resume() {
        let trace = Arc::new(Trace {
            events: Mutex::new(Vec::new()),
            standing: Mutex::new((4, 10, Standing::default())),
            equivocate_next: Mutex::new(false),
            fail_next_seat: Mutex::new(false),
            fail_next_exact_report: Mutex::new(false),
            fail_next_hygiene: Mutex::new(false),
            ..Default::default()
        });
        let records = ControlRecords::on(rtdb_store::register::RegisterStore::in_memory());
        let residency = Arc::new(Residency::new(8, 4));
        let acts = LifecycleActs::new(
            Cell::new("c1"),
            Pool::new("p1"),
            residency.clone(),
            records.clone(),
            trace.clone(),
            trace.clone(),
            rtdb_history::erasure_time::LEGAL_ERASURE_BOUND,
        );
        let db = Db(Uuid::from_u128(1));
        let id = SuspensionId { database_id: db.0, writer_epoch: 4, retry_key: b"k".to_vec() };

        // Suspend runs cover -> seal -> exact -> hygiene and releases any idle seat.
        let outcome = acts.suspend(db, id.clone(), DueSet::empty()).await.unwrap();
        assert!(matches!(outcome, LifecycleOutcome::Suspended { .. }));
        assert!(residency.held_databases().is_empty(), "suspended database holds no idle seat");
        assert_eq!(*trace.events.lock(), vec!["cover:v5", "seal:v5", "exact:v5", "hygiene"]);

        // Resume with wrong expected_head refuses with head-moved carrying suspension identity.
        let err = acts
            .resume(db, 4, TerminalCut { position: 99, time_micros: None }, test_resume_order(1), DueSet::empty())
            .await
            .unwrap_err();
        assert_eq!(err.code.name, "rtdb.multi/head-moved");

        let resumed = acts
            .resume(db, 4, TerminalCut { position: 10, time_micros: None }, test_resume_order(1), DueSet::empty())
            .await
            .unwrap();
        assert!(matches!(resumed, LifecycleOutcome::Resumed { identity, successor_epoch: 7, resumed_position: 10, .. } if identity == id));

        // Equivocation during a drop aborts before End and records quarantine in Standing + evidence.
        *trace.equivocate_next.lock() = true;
        let dropped_set = DueSet::from_iter([DuePurpose::Dispose { at_micros: 10 }]);
        let drop_plan = SealPlan::for_drop(
            &DueSet::empty(),
            dropped_set,
            SealOp::End { expected_version: 8, decision: TerminalDecision::Dropped { end_position: 10 } },
            9,
        );
        let res = acts.execute_seal_plan(db, drop_plan, Vec::new()).await.unwrap();
        assert!(matches!(res, SealOutcome::Equivocated(_)));
        assert!(trace.standing.lock().2.is_quarantined());
        let ev_key = ControlFamily::QuarantineEvidence.key("c1", &[&db.to_string()]).unwrap();
        assert!(records.quarantine_evidence().read(&ev_key).await.unwrap().is_some());
    }

    #[tokio::test]
    async fn resume_keeps_its_order_across_a_seat_failure_and_a_lost_completion() {
        let (trace, acts, _, _) = harness((20, 10, Standing::default()));
        let db = Db(Uuid::from_u128(2));
        let id = SuspensionId { database_id: db.0, writer_epoch: 12, retry_key: b"suspension".to_vec() };
        acts.suspend(db, id.clone(), DueSet::empty()).await.unwrap();
        trace.events.lock().clear();

        let cut = TerminalCut { position: 10, time_micros: None };
        let order = test_resume_order(1);
        *trace.fail_next_seat.lock() = true;
        let error = acts.resume(db, 12, cut, order.clone(), DueSet::empty()).await.unwrap_err();
        assert_eq!(error.category(), AnomalyCategory::Unavailable);
        assert!(matches!(
            trace.standing.lock().2,
            Standing::Live { service: Service::Resuming { retired_through: 12, .. }, quarantine: None }
        ));
        assert_eq!(*trace.events.lock(), vec!["seal:v22", "seat-failed:e23"]);
        let competing = acts.resume(db, 12, cut, test_resume_order(2), DueSet::empty()).await.unwrap_err();
        assert_eq!(competing.code, rtdb_log::errors::RESUMING);

        *trace.fail_next_exact_report.lock() = true;
        assert!(acts.resume(db, 12, cut, order.clone(), DueSet::empty()).await.is_err());
        let replayed = acts.resume(db, 12, cut, order, DueSet::empty()).await.unwrap();
        assert!(matches!(replayed, LifecycleOutcome::Resumed { identity, successor_epoch: 23, resumed_position: 10, .. } if identity == id));
        assert_eq!(trace.events.lock().iter().filter(|event| event.starts_with("seat:v")).count(), 1);
    }

    #[tokio::test]
    async fn resume_reopens_the_keeper_seat_after_losing_its_installation_reply() {
        let (trace, acts, _, _) = harness((20, 10, Standing::default()));
        let db = Db(Uuid::from_u128(2));
        let id = SuspensionId { database_id: db.0, writer_epoch: 12, retry_key: b"suspension".to_vec() };
        acts.suspend(db, id.clone(), DueSet::empty()).await.unwrap();
        trace.events.lock().clear();
        *trace.lose_seat_reply.lock() = true;

        let cut = TerminalCut { position: 10, time_micros: None };
        let order = test_resume_order(1);
        assert!(acts.resume(db, 12, cut, order.clone(), DueSet::empty()).await.is_err());
        let replayed = acts.resume(db, 12, cut, order, DueSet::empty()).await.unwrap();
        assert!(matches!(replayed, LifecycleOutcome::Resumed { identity, successor_epoch: 23, .. } if identity == id));
        assert_eq!(*trace.events.lock(), vec!["seal:v22", "seat:v23:e23", "seal:v24", "exact:v24", "hygiene"]);
    }

    #[tokio::test]
    async fn resume_refuses_a_seat_other_than_its_selected_epoch() {
        let db = Db(Uuid::from_u128(1));
        let (trace, acts, _, _) = harness((10, 10, Standing::default()));
        let identity = SuspensionId { database_id: db.0, writer_epoch: 4, retry_key: b"suspend".to_vec() };
        acts.suspend(db, identity, DueSet::empty()).await.unwrap();
        *trace.seat_epoch_override.lock() = Some(19);
        let refused = acts.resume(
            db, 4, TerminalCut { position: 10, time_micros: None }, test_resume_order(1), DueSet::empty(),
        ).await.unwrap_err();
        assert_eq!(refused.code, rtdb_log::errors::LOG_UNKNOWN);
        assert!(matches!(trace.standing.lock().2, Standing::Live { service: Service::Resuming { .. }, .. }));
    }

    #[tokio::test]
    async fn suspend_releases_tenancy_once_park_lands_even_if_exact_report_or_hygiene_fails() {
        let trace = Arc::new(Trace {
            events: Mutex::new(Vec::new()),
            standing: Mutex::new((4, 10, Standing::default())),
            equivocate_next: Mutex::new(false),
            fail_next_seat: Mutex::new(false),
            fail_next_exact_report: Mutex::new(true),
            fail_next_hygiene: Mutex::new(false),
            ..Default::default()
        });
        let records = ControlRecords::on(rtdb_store::register::RegisterStore::in_memory());
        let residency = Arc::new(Residency::new(8, 4));
        let acts = LifecycleActs::new(
            Cell::new("c1"),
            Pool::new("p1"),
            residency.clone(),
            records,
            trace.clone(),
            trace.clone(),
            rtdb_history::erasure_time::LEGAL_ERASURE_BOUND,
        );
        let db = Db(Uuid::from_u128(3));
        let tenancy = residency.tenancy(db);
        tenancy.swap_state(TenancyState::Parking { seat_version: 4 });
        assert_eq!(residency.held_databases(), vec![db]);

        let id = SuspensionId { database_id: db.0, writer_epoch: 4, retry_key: b"park-report-fail".to_vec() };
        let err = acts.suspend(db, id, DueSet::empty()).await.unwrap_err();
        assert_eq!(err.category(), AnomalyCategory::Unavailable);
        assert!(tenancy.is_released(), "tenancy must be released once park seal lands");
        assert!(residency.held_databases().is_empty(), "suspended database must not remain held");
        assert!(residency.get(db).is_none(), "released tenancy must be pruned from Residency");
        assert!(matches!(
            trace.standing.lock().2,
            Standing::Live { service: Service::Suspended { .. }, quarantine: None }
        ));
        assert_eq!(*trace.events.lock(), vec!["cover:v5", "seal:v5", "exact-failed:v5"]);

        // Same obligation when exact report succeeds and hygiene fails after park.
        let db2 = Db(Uuid::from_u128(4));
        *trace.standing.lock() = (4, 10, Standing::default());
        *trace.fail_next_hygiene.lock() = true;
        trace.events.lock().clear();
        let tenancy2 = residency.tenancy(db2);
        tenancy2.swap_state(TenancyState::Parking { seat_version: 4 });

        let id2 = SuspensionId { database_id: db2.0, writer_epoch: 4, retry_key: b"park-hygiene-fail".to_vec() };
        let err2 = acts.suspend(db2, id2, DueSet::empty()).await.unwrap_err();
        assert_eq!(err2.category(), AnomalyCategory::Unavailable);
        assert!(tenancy2.is_released(), "tenancy must be released even if hygiene fails after park");
        assert!(residency.held_databases().is_empty());
        assert!(residency.get(db2).is_none());
        assert_eq!(*trace.events.lock(), vec!["cover:v5", "seal:v5", "exact:v5", "hygiene-failed"]);
    }

    fn harness(standing: (u64, u64, Standing)) -> (Arc<Trace>, LifecycleActs, ControlRecords, Arc<Residency>) {
        let records = ControlRecords::on(rtdb_store::register::RegisterStore::in_memory());
        let (trace, acts, residency) = harness_for_pool(Pool::new("p1"), &records, standing);
        (trace, acts, records, residency)
    }

    fn harness_for_pool(
        pool: Pool, records: &ControlRecords, standing: (u64, u64, Standing),
    ) -> (Arc<Trace>, LifecycleActs, Arc<Residency>) {
        let trace = Arc::new(Trace { standing: Mutex::new(standing), epoch: Mutex::new(3), ..Default::default() });
        let residency = Arc::new(Residency::new(8, 4));
        let acts = LifecycleActs::new(
            Cell::new("c1"),
            pool,
            residency.clone(),
            records.clone(),
            trace.clone(),
            trace.clone(),
            rtdb_history::erasure_time::LEGAL_ERASURE_BOUND,
        );
        (trace, acts, residency)
    }

    fn name(text: &str) -> crate::name::DatabaseName { crate::name::DatabaseName::parse(text).unwrap() }

    async fn founder_control() -> rtdb_identity::NodeIdentity {
        use rtdb_identity::{NodeIdentity, NodeSubject, PoolAddress, local::LocalAuthority, subject::logkeeper::LogkeeperSubjectCodec};
        let wall = rtdb_effects::system::wall();
        let ca = LocalAuthority::new(wall.clone(), Duration::from_secs(60), LogkeeperSubjectCodec).unwrap();
        let subject = NodeSubject::member(rtdb_value::names::NodeId::new(Uuid::from_u128(1)).unwrap(), PoolAddress::control("c1").unwrap());
        NodeIdentity::obtain(&ca.caller(subject), ca.trust(), wall.now().to_system_time().unwrap()).await.unwrap()
    }

    #[tokio::test]
    async fn a_hosted_create_with_no_committed_founder_cannot_birth_a_database() {
        let (trace, acts, records, _) = harness((0, 0, Standing::default()));
        let db = Db(Uuid::from_u128(20));
        for claim in [IdClaim::First, IdClaim::Again, IdClaim::Genesis] {
            let error = acts.act(LifecycleAct::Create {
                name: name("orders"), db, window: Duration::from_secs(60), class: DatabaseClass::Data,
                census: CensusRegister::ungrouped(), custody_edep: None, access: test_birth_access(&acts.cell, "alice"), claim,
            }).await.unwrap_err();
            assert!(error.is(&rtdb_value::error::Kind::NotFound(rtdb_value::error::NotFoundKind::FounderUndeclared)));
            assert_eq!(error.effect(), rtdb_value::error::OutcomeEffect::NotApplied);
        }
        assert!(trace.events.lock().is_empty());
        assert!(records.named(&acts.cell, db).await.unwrap().is_none());
    }

    #[tokio::test]
    async fn create_births_cold_binds_the_name_and_reports_exact_before_answering_and_replays_on_retry() {
        let (trace, acts, records, residency) = harness((0, 0, Standing::default()));
        let db = Db(Uuid::from_u128(21));
        let window = Duration::from_secs(3600);
        let control = founder_control().await;
        for founder in [db, Db(Uuid::from_u128(23))] {
            records.create_founder_authority(&acts.cell, founder, &acts.pool, rtdb_tx::founder_authority::StaleWorkBound::Undeclared, &control).await.unwrap();
        }

        let created = acts.act(LifecycleAct::Create { access: test_birth_access(&acts.cell, "alice"), custody_edep: None, name: name("orders"), db, window, class: DatabaseClass::Data, census: CensusRegister::ungrouped(), claim: IdClaim::First }).await.unwrap();
        assert_eq!(
            created,
            LifecycleOutcome::Created { database: db, writer_epoch: 1, pool: Pool::new("p1"), birth_bytes: db.0.as_bytes().to_vec() }
        );
        assert_eq!(*trace.events.lock(), vec![format!("birth:{db}"), "exact:v1".into(), "hygiene".into()]);
        let binding = records.binding(&Cell::new("c1"), db).await.unwrap().unwrap();
        assert_eq!(binding.birth.name.as_deref(), Some("orders"));
        assert!(binding.access.admits(Some(rtdb_value::tenant::TenantMember::Local("alice"))));
        assert!(!binding.access.admits(Some(rtdb_value::tenant::TenantMember::Local("bob"))));
        assert_eq!(records.name(&Pool::new("p1"), "orders").await.unwrap().unwrap().value.serving(), Some(db));
        let route = records.read_named_route(&Cell::new("c1"), "orders").await.unwrap().unwrap().value;
        assert_eq!((route.pool, route.database), (Pool::new("p1"), db), "a birth claims the name's route");
        assert!(residency.get(db).is_none(), "a birth leaves no tenancy behind");

        trace.events.lock().clear();
        let replayed = acts.act(LifecycleAct::Create { access: test_birth_access(&acts.cell, "alice"), custody_edep: None, name: name("orders"), db, window, class: DatabaseClass::Data, census: CensusRegister::ungrouped(), claim: IdClaim::First }).await.unwrap();
        assert_eq!(replayed, created);
        assert_eq!(*trace.events.lock(), vec![format!("birth-replayed:{db}"), "exact:v1".into(), "hygiene".into()]);

        let another_creator = acts.act(LifecycleAct::Create {
            access: test_birth_access(&acts.cell, "bob"),
            custody_edep: None, name: name("orders"), db, window, class: DatabaseClass::Data,
            census: CensusRegister::ungrouped(), claim: IdClaim::Again,
        }).await.unwrap_err();
        assert_eq!(another_creator.code, crate::errors::CLAIMED_ID_BOUND);
        assert_eq!(records.binding(&Cell::new("c1"), db).await.unwrap().unwrap().access, binding.access);

        let other = acts.act(LifecycleAct::Create { access: test_birth_access(&acts.cell, "alice"), custody_edep: None, name: name("billing"), db, window, class: DatabaseClass::Data, census: CensusRegister::ungrouped(), claim: IdClaim::First }).await.unwrap_err();
        assert_eq!(other.code, crate::errors::CLAIMED_ID_TAKEN);

        let taken = acts
            .act(LifecycleAct::Create { access: test_birth_access(&acts.cell, "alice"), custody_edep: None, name: name("orders"), db: Db(Uuid::from_u128(23)), window, class: DatabaseClass::Data, census: CensusRegister::ungrouped(), claim: IdClaim::First })
            .await
            .unwrap_err();
        assert_eq!(taken.code.name, "rtdb/name-taken", "a name another database holds is never rebound by a birth");
        assert_eq!(records.name(&Pool::new("p1"), "orders").await.unwrap().unwrap().value.serving(), Some(db));
    }

    #[tokio::test]
    async fn a_first_claim_is_born_only_where_nothing_used_the_id_and_a_retry_finishes_its_attempt() {
        let (_, acts, records, _) = harness((0, 0, Standing::default()));
        let db = Db(Uuid::from_u128(24));
        let window = Duration::from_secs(60);
        let create = |claim| LifecycleAct::Create {
            access: test_birth_access(&acts.cell, "alice"),
            custody_edep: None,
            name: name("orders"),
            db,
            window,
            class: DatabaseClass::Data,
            census: CensusRegister::ungrouped(),
            claim,
        };
        let control = founder_control().await;
        records.create_founder_authority(&acts.cell, db, &acts.pool, rtdb_tx::founder_authority::StaleWorkBound::Undeclared, &control).await.unwrap();
        let founder = records.open_founder_birth(&acts.cell, db, &acts.pool).await.unwrap();
        acts.heads.birth(db, BirthPlan::Created { founder, custody_edep: None, window, census: CensusRegister::ungrouped() }).await.unwrap();

        let refused = acts.act(create(IdClaim::First)).await.unwrap_err();
        assert_eq!(refused.code, crate::errors::CLAIMED_ID_TAKEN);
        assert!(records.name(&Pool::new("p1"), "orders").await.unwrap().is_none(), "a refused claim binds nothing");

        acts.act(create(IdClaim::Again)).await.unwrap();
        assert_eq!(records.name(&Pool::new("p1"), "orders").await.unwrap().unwrap().value.serving(), Some(db));
        acts.act(create(IdClaim::First)).await.unwrap();
    }

    #[tokio::test]
    async fn a_ledger_is_born_with_its_class_and_refuses_fork_restore_and_declared_loss_before_any_effect() {
        let (trace, acts, records, _) = harness((4, 10, Standing::default()));
        let ledger = Db(Uuid::from_u128(25));
        let window = Duration::from_secs(60);
        let control = founder_control().await;
        records.create_founder_authority(&acts.cell, ledger, &acts.pool, rtdb_tx::founder_authority::StaleWorkBound::Undeclared, &control).await.unwrap();
        acts.act(LifecycleAct::Create { access: test_birth_access(&acts.cell, "alice"), custody_edep: None, name: name("journal"), db: ledger, window, class: DatabaseClass::Ledger, census: CensusRegister::ungrouped(), claim: IdClaim::First }).await.unwrap();
        assert_eq!(records.class(&Cell::new("c1"), ledger).await.unwrap(), DatabaseClass::Ledger);
        let reclassed = acts
            .act(LifecycleAct::Create { access: test_birth_access(&acts.cell, "alice"), custody_edep: None, name: name("journal"), db: ledger, window, class: DatabaseClass::Data, census: CensusRegister::ungrouped(), claim: IdClaim::First })
            .await
            .unwrap_err();
        assert_eq!(reclassed.code, crate::errors::CLAIMED_ID_BOUND);
        trace.events.lock().clear();

        let fork = acts
            .act(LifecycleAct::Fork {
                custody_edep: None,
                child: name("journal-copy"),
                db: Db(Uuid::from_u128(26)),
                parent: ledger,
                cut_position: 10,
                filter: None,
                window,
            })
            .await
            .unwrap_err();
        let restore = acts
            .act(LifecycleAct::Restore { custody_edep: None, db: ledger, target_position: 4, keep_as: None, window, retry_digest: [0; 32] })
            .await
            .unwrap_err();
        let kept = acts
            .act(LifecycleAct::Restore {
                custody_edep: None,
                db: ledger,
                target_position: 4,
                keep_as: Some((name("journal-before"), Db(Uuid::from_u128(27)))),
                window,
                retry_digest: [0; 32],
            })
            .await
            .unwrap_err();
        let lost = acts
            .act(LifecycleAct::DeclareLost {
                custody_edep: None,
                name: name("journal"),
                db: ledger,
                successor: (name("journal"), Db(Uuid::from_u128(28))),
                window,
                evidence: crate::decide::LossEvidence {
                    keepers: vec![1, 2],
                    terminated: vec!["i-1".into(), "i-2".into()],
                    statement: "terminated by the operator".into(),
                    confirmed: true,
                },
            })
            .await
            .unwrap_err();
        for refused in [fork, restore, kept, lost] {
            assert_eq!(refused.code, crate::errors::LEDGER_CLASS);
        }
        assert!(trace.events.lock().is_empty(), "a refused rebuild seals, births and reports nothing");
        assert_eq!(*trace.quiet_waits.lock(), 0);
    }

    #[tokio::test]
    async fn fork_records_its_parent_cut_and_a_restore_with_keep_as_forks_before_it_restores() {
        let (trace, acts, records, _) = harness((4, 10, Standing::default()));
        let parent = Db(Uuid::from_u128(30));
        let kept = Db(Uuid::from_u128(31));

        let restored = acts
            .act(LifecycleAct::Restore {
                custody_edep: None,
                db: parent,
                target_position: 6,
                keep_as: Some((name("orders-before"), kept)),
                window: Duration::from_secs(60),
                retry_digest: [1; 32],
            })
            .await
            .unwrap();
        assert_eq!(
            restored,
            LifecycleOutcome::Restored { database: parent, writer_epoch: 3, kept: Some(kept), marker_position: 6, receipt: None }
        );
        let events = trace.events.lock().clone();
        assert_eq!(
            events,
            vec![format!("birth:{kept}"), "exact:v1".into(), "hygiene".into(), "cover:v5".into(), "restore:v5:@6".into(), "exact:v5".into(), "hygiene".into()]
        );
        let bound = records.binding(&Cell::new("c1"), kept).await.unwrap().unwrap();
        assert_eq!(bound.birth.fork_source.map(|source| (source.parent, source.cut.position)), Some((parent, 10)));
        assert_eq!(records.name(&Pool::new("p1"), "orders-before").await.unwrap().unwrap().value.serving(), Some(kept));
        assert!(matches!(trace.births.lock()[0].1, BirthPlan::Forked { parent: p, cut_position: 10, .. } if p == parent));

        let past = acts
            .act(LifecycleAct::Restore { custody_edep: None, db: parent, target_position: 99, keep_as: None, window: Duration::from_secs(60), retry_digest: [2; 32] })
            .await
            .unwrap_err();
        assert_eq!(past.code.name, "rtdb.multi/restore-target");
    }

    #[tokio::test]
    async fn restore_due_report_is_sealed_at_the_confirmed_marker_lsn() {
        let (trace, acts, _, _) = harness((4, 10, Standing::default()));
        let db = Db(Uuid::from_u128(31));
        *trace.restore_marker_lsn.lock() = Some(11);

        acts.restore(db, Version(6), None, Duration::from_secs(60), [1; 32], None).await.unwrap();

        assert_eq!(*trace.reports.lock(), [ReportPosition::cover(5), ReportPosition::sealed(5, Lsn(11))]);
    }

    #[tokio::test]
    async fn restore_judges_the_target_and_kept_fork_on_the_recorded_version_line() {
        let (trace, acts, records, _) = harness((4, 10, Standing::default()));
        let db = Db(Uuid::from_u128(31));
        let kept = Db(Uuid::from_u128(32));
        let window = Duration::from_secs(60);
        *trace.restore_frontier.lock() = Some(Version(50));
        *trace.restore_marker_lsn.lock() = Some(11);

        let unchanged = acts.restore(db, Version(50), None, window, [1; 32], None).await.unwrap();
        assert!(matches!(unchanged, LifecycleOutcome::Restored { marker_position: 10, receipt: Some(_), .. }));
        assert!(trace.events.lock().is_empty());

        let past = acts.restore(db, Version(51), None, window, [2; 32], None).await.unwrap_err();
        assert_eq!(past.code, crate::errors::RESTORE_TARGET);

        let restored = acts.restore(db, Version(40), Some((name("orders-before"), kept)), window, [3; 32], None).await.unwrap();
        assert!(matches!(restored, LifecycleOutcome::Restored { marker_position: 11, kept: Some(kept_db), .. } if kept_db == kept));
        let binding = records.binding(&Cell::new("c1"), kept).await.unwrap().unwrap();
        assert_eq!(binding.birth.fork_source.unwrap().cut.position, 50);
    }

    #[tokio::test]
    async fn drop_brackets_the_end_seal_writes_drop_evidence_and_a_retry_finishes_the_standing_seal() {
        let (trace, acts, records, _) = harness((4, 10, Standing::default()));
        let db = Db(Uuid::from_u128(40));
        let record = DropRecord { unreadable_by_micros: 77, origin: crate::records::DropOrigin::default() };
        records.bind_name(&Cell::new("c1"), &Pool::new("p1"), "orders", db, RouteClaim::Claim).await.unwrap();

        let dropped = acts
            .act(LifecycleAct::Drop { name: name("orders"), db, record: record.clone(), scope: DropScope::Ordinary })
            .await
            .unwrap();
        assert_eq!(dropped, LifecycleOutcome::Dropped { database: db, end_position: 10, record: record.clone() });
        assert_eq!(*trace.events.lock(), vec!["cover:v5", "end:v5", "exact:v5", "hygiene"]);
        assert_eq!(records.dropped(&Pool::new("p1"), db).await.unwrap(), Some(record.clone()));
        assert_eq!(records.name(&Pool::new("p1"), "orders").await.unwrap().unwrap().value, crate::records::NameRecord::Dropped { db });

        trace.events.lock().clear();
        records.forget_drop(&Pool::new("p1"), db).await.unwrap();
        let retry = DropRecord { unreadable_by_micros: 999, origin: crate::records::DropOrigin::default() };
        let retried = acts.act(LifecycleAct::Drop { name: name("orders"), db, record: retry, scope: DropScope::Ordinary }).await.unwrap();
        assert_eq!(records.dropped(&Pool::new("p1"), db).await.unwrap(), Some(record));
        assert_eq!(retried, dropped);
        assert_eq!(*trace.events.lock(), vec!["exact:v5", "hygiene"], "a retry seals nothing and only finishes");
        assert_eq!(records.name(&Pool::new("p1"), "orders").await.unwrap().unwrap().value, crate::records::NameRecord::Dropped { db });
    }

    #[tokio::test]
    async fn a_quarantined_database_is_dropped_only_by_an_explicit_drop_of_the_quarantined_database() {
        let quarantined = Standing::default()
            .step(StandingEvent::RecordQuarantine(Quarantine { evidence_digest: [9; 32], verified_through: None }))
            .unwrap();
        let (trace, acts, records, _) = harness((4, 10, quarantined));
        let db = Db(Uuid::from_u128(41));
        let record = DropRecord { unreadable_by_micros: 77, origin: crate::records::DropOrigin::default() };

        let refused = acts
            .act(LifecycleAct::Drop { name: name("orders"), db, record: record.clone(), scope: DropScope::Ordinary })
            .await
            .unwrap_err();
        assert_eq!(refused.code.name, rtdb_value::error::WRITER_QUARANTINED);
        assert!(trace.events.lock().is_empty(), "a refused drop reports and seals nothing");
        assert_eq!(records.dropped(&Pool::new("p1"), db).await.unwrap(), None);

        let dropped = acts
            .act(LifecycleAct::Drop { name: name("orders"), db, record: record.clone(), scope: DropScope::EvenQuarantined })
            .await
            .unwrap();
        assert_eq!(dropped, LifecycleOutcome::Dropped { database: db, end_position: 10, record: record.clone() });
        assert_eq!(*trace.events.lock(), vec!["cover:v5", "end:v5", "exact:v5", "hygiene"]);
    }

    fn quarantine_evidence(db: Db) -> QuarantineEvidenceRecord {
        QuarantineEvidenceRecord { database: db, genesis: vec![1], held: Some(vec![2]), sent: vec![3] }
    }

    /// A harness over a database quarantined by `evidence`, recorded as the equivocation records it.
    async fn quarantined_harness(evidence: &QuarantineEvidenceRecord) -> (Arc<Trace>, LifecycleActs, ControlRecords) {
        let quarantined = Standing::default()
            .step(StandingEvent::RecordQuarantine(Quarantine { evidence_digest: evidence.digest(), verified_through: None }))
            .unwrap();
        let (trace, acts, records, _) = harness((4, 10, quarantined));
        let key = ControlFamily::QuarantineEvidence.key("c1", &[&evidence.database.to_string()]).unwrap();
        records.quarantine_evidence().create(&key, evidence).await.unwrap();
        (trace, acts, records)
    }

    #[tokio::test]
    async fn accepting_a_quarantine_verifies_the_held_bound_installs_its_successor_then_clears_and_seats() {
        let db = Db(Uuid::from_u128(52));
        let evidence = quarantine_evidence(db);
        let (trace, acts, _) = quarantined_harness(&evidence).await;
        *trace.verified_bound.lock() = Some(10);

        let other = acts.act(LifecycleAct::ClearQuarantine { name: name("orders"), db, seal: vec![9] }).await.unwrap_err();
        assert_eq!(other.code.name, rtdb_value::error::WRITER_QUARANTINED, "only the held batch's seal is accepted");
        assert!(trace.events.lock().is_empty());

        *trace.successor_outside_bound.lock() = true;
        let outside = acts.act(LifecycleAct::ClearQuarantine { name: name("orders"), db, seal: vec![2] }).await.unwrap_err();
        assert_eq!(outside.code.name, "rtdb.multi/quarantine-head-outside-bound");
        assert_eq!(*trace.events.lock(), vec!["verify-bound", "seal:v5", "successor-outside-bound"]);
        let Standing::Live { quarantine: Some(kept), .. } = trace.standing.lock().2 else {
            panic!("a quarantine whose successor is outside the bound stays");
        };
        assert_eq!(kept.verified_through, Some(10));
        trace.events.lock().clear();

        *trace.successor_outside_bound.lock() = false;
        let cleared = acts.act(LifecycleAct::ClearQuarantine { name: name("orders"), db, seal: vec![2] }).await.unwrap();
        assert_eq!(cleared, LifecycleOutcome::QuarantineCleared { database: db });
        assert_eq!(
            *trace.events.lock(),
            vec!["verify-bound", "install-successor:@10", "seal:v6", "exact:v6", "hygiene", "seat:v7:e1", "exact:v7", "hygiene"],
            "a verified bound is recorded once; the quarantine clears only after its successor is installed"
        );
        assert!(!trace.standing.lock().2.is_quarantined());

        trace.events.lock().clear();
        assert_eq!(acts.act(LifecycleAct::ClearQuarantine { name: name("orders"), db, seal: vec![2] }).await.unwrap(), cleared);
        assert!(trace.events.lock().is_empty(), "a retry after the clearance replays it");
    }

    #[tokio::test]
    async fn accepting_a_quarantine_refuses_evidence_its_standing_does_not_reference() {
        let db = Db(Uuid::from_u128(53));
        let (trace, acts, records) = quarantined_harness(&quarantine_evidence(db)).await;
        *trace.verified_bound.lock() = Some(10);
        let key = ControlFamily::QuarantineEvidence.key("c1", &[&db.to_string()]).unwrap();
        let recorded = records.quarantine_evidence().read(&key).await.unwrap().unwrap();
        let forged = QuarantineEvidenceRecord { sent: vec![4], ..quarantine_evidence(db) };
        records.quarantine_evidence().cas(&key, Some(&recorded.tag), &forged).await.unwrap();

        let refused = acts.act(LifecycleAct::ClearQuarantine { name: name("orders"), db, seal: vec![2] }).await.unwrap_err();
        assert_eq!(refused.code, crate::errors::QUARANTINE_EVIDENCE);
        assert!(trace.events.lock().is_empty());
        assert!(trace.standing.lock().2.is_quarantined());
    }

    #[tokio::test]
    async fn terminal_seal_writes_its_evidence_before_the_end_it_references_and_is_refused_while_quarantined() {
        let db = Db(Uuid::from_u128(50));
        let quarantine = quarantine_evidence(db);
        let (trace, acts, records) = quarantined_harness(&quarantine).await;
        *trace.verified_bound.lock() = Some(10);
        let evidence = terminal_evidence(db);
        let cell = Cell::new("c1");
        let prefix = ControlFamily::TerminalSealEvidence.prefix(cell.as_str(), &[&db.to_string()]).unwrap();

        let refused = acts.act(LifecycleAct::SealTerminal { name: name("orders"), db, evidence: evidence.clone() }).await.unwrap_err();
        assert_eq!(refused.code, rtdb_standing::StandingRefusal::Quarantined.into_anomaly().code);
        assert!(records.terminal_evidence().scan_page(&prefix, None, 1).await.unwrap().0.is_empty());
        assert!(trace.events.lock().is_empty());

        acts.act(LifecycleAct::ClearQuarantine { name: name("orders"), db, seal: quarantine.held.clone().unwrap() }).await.unwrap();
        trace.events.lock().clear();
        let predecessor = trace.standing.lock().0;
        let sealed = acts.act(LifecycleAct::SealTerminal { name: name("orders"), db, evidence: evidence.clone() }).await.unwrap();
        assert_eq!(sealed, LifecycleOutcome::TerminalSealed {
            database: db, successor: evidence.successor, end_position: 10, end_version: predecessor + 1,
        });
        assert_eq!(records.read_terminal_evidence(&cell, db, predecessor + 1).await.unwrap(), evidence);
        let Standing::Ended(TerminalDecision::Sealed { evidence_digest, .. }) = trace.standing.lock().2.clone() else {
            panic!("the End carries the terminal decision");
        };
        assert_eq!(evidence_digest, evidence.digest());
    }

    fn terminal_evidence(db: Db) -> TerminalSealEvidenceRecord {
        TerminalSealEvidenceRecord {
            database: db,
            successor: Uuid::from_u128(51),
            cut_position: 10,
            cut_time_micros: None,
            capture_digest: [7; 32],
            sealed_batch: None,
            split_children: Vec::new(),
            split_source: None,
            retain_for: 0,
            retain_until_micros: None,
        }
    }

    #[tokio::test]
    async fn a_lost_terminal_end_does_not_block_a_seal_at_a_later_head() {
        let (trace, acts, records, _) = harness((4, 10, Standing::default()));
        let gate = Arc::new(TerminalCasGate::default());
        *trace.terminal_cas_gate.lock() = Some(Arc::clone(&gate));
        let db = Db(Uuid::from_u128(50));
        let first = terminal_evidence(db);
        let second = TerminalSealEvidenceRecord { cut_position: 11, successor: Uuid::from_u128(52), ..first.clone() };
        let cell = Cell::new("c1");
        let first_key = records.terminal_evidence_key(&cell, db, 4).unwrap();

        let (first_result, ()) = tokio::join!(acts.seal_terminal(db, first.clone()), async {
            gate.reached.notified().await;
            assert_eq!(records.terminal_evidence().read(&first_key).await.unwrap().unwrap().value, first);
            *trace.standing.lock() = (5, 11, Standing::default());
            gate.proceed.notify_one();
        });

        assert_eq!(first_result.unwrap_err().code, rtdb_log::errors::LOG_UNKNOWN);
        assert_eq!(*trace.standing.lock(), (5, 11, Standing::default()));
        let sealed = acts.seal_terminal(db, second.clone()).await.unwrap();
        assert_eq!(sealed, LifecycleOutcome::TerminalSealed {
            database: db, successor: second.successor, end_position: 11, end_version: 6,
        });
        assert_eq!(acts.seal_terminal(db, second.clone()).await.unwrap(), sealed);
        assert_eq!(records.terminal_evidence().read(&first_key).await.unwrap().unwrap().value, first);
        let replayed = acts.read(crate::lifecycle::desk::LifecycleRead::ReplayTerminal { db }).await.unwrap();
        assert_eq!(replayed, crate::lifecycle::desk::LifecycleReadAnswer::Terminal(
            crate::lifecycle::desk::TerminalReplay::Sealed {
                decision: TerminalDecision::Sealed {
                    successor: second.successor, capture_digest: second.capture_digest,
                    end_position: 11, evidence_digest: second.digest(),
                },
                evidence: second,
            },
        ));
    }

    #[tokio::test]
    async fn competing_evidence_at_the_same_predecessor_is_busy() {
        let (trace, acts, records, _) = harness((4, 10, Standing::default()));
        let db = Db(Uuid::from_u128(50));
        let first = terminal_evidence(db);
        let key = records.terminal_evidence_key(&Cell::new("c1"), db, 4).unwrap();
        records.terminal_evidence().create(&key, &first).await.unwrap();
        let competitor = TerminalSealEvidenceRecord { successor: Uuid::from_u128(52), ..first.clone() };

        let busy = acts.seal_terminal(db, competitor).await.unwrap_err();
        assert_eq!(busy.code, rtdb_log::errors::LOG_BUSY);
        assert_eq!(busy.context.get("predecessor").and_then(serde_json::Value::as_u64), Some(4));
        assert_eq!(*trace.standing.lock(), (4, 10, Standing::default()));
        assert_eq!(records.terminal_evidence().read(&key).await.unwrap().unwrap().value, first);
    }

    #[tokio::test]
    async fn a_keeper_move_fence_refuses_fresh_terminal_seal_before_staging_evidence() {
        let (trace, acts, records, _) = harness((4, 10, Standing::default()));
        let db = Db(Uuid::from_u128(50));
        let id = Uuid::from_u128(62);
        *trace.standing_refusal.lock() = Some(rtdb_log::moving(id));
        let refused = acts.seal_terminal(db, terminal_evidence(db)).await.unwrap_err();
        assert_eq!(refused.code, rtdb_log::errors::MOVING);
        let key = records.terminal_evidence_key(&Cell::new("c1"), db, 4).unwrap();
        assert!(records.terminal_evidence().read(&key).await.unwrap().is_none());
    }

    #[tokio::test]
    async fn a_pool_move_preserves_the_sources_suspension_for_the_destination() {
        let id = SuspensionId { database_id: Uuid::from_u128(60), writer_epoch: 4, retry_key: b"move".to_vec() };
        let (source_trace, source, source_records, _) = harness((4, 10, Standing::default()));
        let db = Db(id.database_id);
        let cell = Cell::new("c1");
        let (from, to) = (Pool::new("p1"), Pool::new("p2"));
        source_records.bind_name(&cell, &from, "orders", db, RouteClaim::Claim).await.unwrap();
        let relocation = Relocation::Balance(Uuid::from_u128(61));
        let MoveReservation::Selected(stamp) = source_records.reserve_route_move(
            &cell, &from, &to, db, RouteGeneration::FIRST, &relocation, MoveAdmission::Order { name: None },
        ).await.unwrap() else { panic!("expected a selected move") };
        let authority = MoveAuthority::Route(stamp);
        let early = source.act(LifecycleAct::MarkMoved { name: Some(name("orders")), db, to_pool: to.clone(), authority: authority.clone() }).await.unwrap_err();
        assert_eq!(early.code, crate::errors::MOVE_CONFLICT, "a name says Moved only once its database moved");
        source.suspend(db, id.clone(), DueSet::empty()).await.unwrap();
        let suspended = source_trace.standing.lock().2.clone();
        source_trace.events.lock().clear();

        let moved = source.act(LifecycleAct::MovePool { db, to_pool: to.clone(), authority: authority.clone() }).await.unwrap();
        assert_eq!(moved, LifecycleOutcome::Moved { database: db, to_pool: Pool::new("p2"), end_position: 10 });
        assert_eq!(*source_trace.events.lock(), vec!["prepare-move:v5"]);
        source_trace.events.lock().clear();
        assert_eq!(source.act(LifecycleAct::MovePool { db, to_pool: to.clone(), authority: authority.clone() }).await.unwrap(), moved);
        assert_eq!(*source_trace.events.lock(), vec!["prepare-move:v5"]);
        assert_eq!(
            source_records.name(&Pool::new("p1"), "orders").await.unwrap().unwrap().value.serving(),
            Some(db),
            "the source's name binds the database until the route moves"
        );
        let (destination_trace, destination, _) = harness_for_pool(to.clone(), &source_records, (0, 10, Standing::default()));
        *destination_trace.carried.lock() = suspended;
        destination.act(LifecycleAct::Adopt {
            name: Some(name("orders")), db, from_pool: from.clone(), authority: authority.clone(),
        }).await.unwrap();
        assert_eq!(source_records.name(&to, "orders").await.unwrap().unwrap().value.serving(), Some(db));
        assert_eq!(source_records.read_named_route(&cell, "orders").await.unwrap().unwrap().value.pool, from);
        assert_eq!(source_records.publish_route_move(&cell, &from, db, &relocation).await.unwrap(), Some(stamp));
        let marked = source.act(LifecycleAct::MarkMoved { name: Some(name("orders")), db, to_pool: to.clone(), authority: authority.clone() }).await.unwrap();
        assert_eq!(marked, LifecycleOutcome::MoveMarked { database: db, to_pool: to.clone() });
        assert_eq!(
            source_records.name(&Pool::new("p1"), "orders").await.unwrap().unwrap().value,
            crate::records::NameRecord::Moved { db, pool: Pool::new("p2") }
        );
        source_records.release_route_move(&cell, &from, db, &relocation).await.unwrap();
        source_records.bind_name(&cell, &from, "orders", db, RouteClaim::Keep).await.unwrap();
        let returned = source_records.move_route(&cell, "orders", &to, &from, db).await.unwrap();
        let next = Relocation::Balance(Uuid::from_u128(62));
        assert!(matches!(source_records.reserve_route_move(
            &cell, &from, &to, db, returned.generation, &next, MoveAdmission::Order { name: None },
        ).await.unwrap(), MoveReservation::Selected(_)));
        *source_trace.standing.lock() = (12, 24, Standing::default());
        source_trace.events.lock().clear();
        assert_eq!(source.move_out(db, to, &authority).await.unwrap_err().code, crate::errors::MOVE_CONFLICT);
        assert!(source_trace.events.lock().is_empty());
        let Standing::Live { service: Service::Suspended { identity, .. }, .. } = destination_trace.standing.lock().2.clone() else {
            panic!("a suspended database stays suspended across a pool move");
        };
        assert_eq!(identity, id);
    }

    #[tokio::test]
    async fn declared_loss_waits_the_quiet_window_births_the_successor_then_ends_the_lost_database() {
        let (trace, acts, records, _) = harness((4, 10, Standing::default()));
        let lost = Db(Uuid::from_u128(70));
        let successor = Db(Uuid::from_u128(71));
        records.create_named(acts.cell(), lost, &crate::records::NamedRecord::new("orders")).await.unwrap();
        records.bind_name(&Cell::new("c1"), &Pool::new("p1"), "orders", lost, RouteClaim::Claim).await.unwrap();

        let request = LifecycleAct::DeclareLost {
                custody_edep: None,
                name: name("orders"),
                db: lost,
                successor: (name("orders"), successor),
                window: Duration::from_secs(60),
                evidence: crate::decide::LossEvidence {
                    keepers: vec![1, 2],
                    terminated: vec!["i-1".into(), "i-2".into()],
                    statement: "terminated by the operator".into(),
                    confirmed: true,
                },
        };
        *trace.fail_next_exact_report.lock() = true;
        assert!(acts.act(request.clone()).await.is_err());
        let outcome = acts.act(request).await.unwrap();
        assert_eq!(trace.births.lock().len(), 1);
        assert!(matches!(outcome, LifecycleOutcome::Lost { database, successor: s, end_position: 10, .. } if database == lost && s == successor));
        let events = trace.events.lock().clone();
        assert_eq!(events[0], "quiet");
        assert_eq!(events[1], format!("birth:{successor}"));
        assert!(events.iter().position(|event| event == "lost:v5") > events.iter().position(|event| *event == format!("birth:{successor}")));
        assert_eq!(records.binding(&Cell::new("c1"), successor).await.unwrap().unwrap().birth.succeeds, Some(lost));
        assert_eq!(
            records.name(&Pool::new("p1"), "orders").await.unwrap().unwrap().value.serving(),
            Some(successor),
            "the name passes to the successor once the loss is sealed"
        );
        let route = records.read_named_route(&Cell::new("c1"), "orders").await.unwrap().unwrap().value;
        assert_eq!(
            (route.database, route.generation),
            (successor, crate::records::RouteGeneration::FIRST),
            "the lost database's route is gone once the loss is sealed, and the successor's is claimed in its pool"
        );
    }

    #[tokio::test]
    async fn discard_retires_the_unborn_child_once_and_records_the_fence() {
        let (trace, acts, records, _) = harness((0, 0, Standing::default()));
        let child = Db(Uuid::from_u128(80));
        let order = ForkDiscard { reservation: [1; 32], decision: [2; 32] };

        let target = ForkDiscardTarget {
            parent: Db(Uuid::from_u128(79)),
            cut: TerminalCut { position: 0, time_micros: None },
            filter: None,
            feed_key: Vec::new(),
        };

        let discarded = acts.act(LifecycleAct::DiscardFork { child, order, target: target.clone() }).await.unwrap();
        assert_eq!(discarded, LifecycleOutcome::ForkDiscarded { child, pool: Pool::new("p1"), fence_bytes: b"fence".to_vec() });
        assert_eq!(acts.act(LifecycleAct::DiscardFork { child, order, target }).await.unwrap(), discarded);
        assert_eq!(*trace.retired.lock(), vec![child], "a retry answers the recorded fence");
        assert!(matches!(
            records.fork_disposition(&Pool::new("p1"), child).await.unwrap().unwrap().value,
            ForkDisposition::Discarded { .. }
        ));
    }

    #[tokio::test]
    async fn a_history_window_edit_appends_under_the_turn_and_is_refused_once_ended() {
        let (trace, acts, _, residency) = harness((4, 10, Standing::default()));
        let db = Db(Uuid::from_u128(90));
        let edited = acts.act(LifecycleAct::EditHistoryWindow { name: name("orders"), db, window: Duration::from_secs(120) }).await.unwrap();
        assert_eq!(edited, LifecycleOutcome::HistoryWindowEdited { database: db, window_secs: 120 });
        assert_eq!(*trace.windows.lock(), vec![(db, Duration::from_secs(120))]);
        assert_eq!(
            *trace.events.lock(),
            vec!["seat:v5:e1", "exact:v5", "hygiene", "window:120", "cover:v6", "seal:v6", "exact:v6", "hygiene"],
            "a parked database is seated for the edit and parked again through the park plan"
        );
        assert!(residency.get(db).is_none());

        trace.standing.lock().2 = Standing::Ended(TerminalDecision::Dropped { end_position: 11 });
        let refused = acts.act(LifecycleAct::EditHistoryWindow { name: name("orders"), db, window: Duration::from_secs(60) }).await.unwrap_err();
        assert_eq!(refused.code.name, "rtdb.multi/standing-state");
    }

    #[tokio::test]
    async fn a_census_edit_and_restore_point_read_use_the_parked_databases_writer() {
        let (_, acts, _, _) = harness((4, 10, Standing::default()));
        let db = Db(Uuid::from_u128(91));
        let census = acts
            .act(LifecycleAct::EditCensusRegister {
                name: name("orders"),
                db,
                declaration: rtdb_format::census::CensusRegister::ungrouped(),
            })
            .await
            .unwrap();
        assert_eq!(census, LifecycleOutcome::CensusRegisterEdited { database: db });

        let points = acts.restore_points(db).await.unwrap();
        assert_eq!(points.restorable.through_micros, 9);
    }

    #[tokio::test]
    async fn an_act_on_the_writer_of_an_ended_or_suspended_database_seats_nothing() {
        let (trace, acts, _, _) = harness((4, 10, Standing::Ended(TerminalDecision::Dropped { end_position: 10 })));
        let db = Db(Uuid::from_u128(92));
        let ended = acts.act(LifecycleAct::EditCensusRegister { name: name("orders"), db, declaration: CensusRegister::ungrouped() }).await.unwrap_err();
        assert_eq!(ended.code.name, "rtdb.multi/standing-state");
        assert!(trace.events.lock().is_empty());

        let id = SuspensionId { database_id: db.0, writer_epoch: 4, retry_key: b"s".to_vec() };
        let (trace, acts, _, _) = harness((4, 10, Standing::default()));
        acts.suspend(db, id, DueSet::empty()).await.unwrap();
        trace.events.lock().clear();
        assert!(acts.restore_points(db).await.is_err(), "a suspended database is seated for erasure only");
        assert!(!trace.events.lock().iter().any(|event| event.starts_with("seat:")));
    }

    #[tokio::test]
    async fn a_wake_seats_at_the_standing_floor_and_reports_the_seat_before_hygiene() {
        let (trace, acts, _, _) = harness((4, 10, Standing::default()));
        let db = Db(Uuid::from_u128(100));
        let woken = acts.wake(db, false, crate::lifecycle::seats::SeatKind::Serving).await.unwrap();
        assert_eq!(woken, crate::decide::Outcome::Writing { db });
        assert_eq!(*trace.events.lock(), vec!["seat:v5:e1", "exact:v5", "hygiene"]);
        assert_eq!(*trace.derived.lock(), vec![(db, Disposition::Serving)]);
    }

    #[tokio::test]
    async fn a_wake_of_a_head_another_node_writes_redirects_unless_it_fails_over() {
        let (trace, acts, _, _) = harness((4, 10, Standing::default()));
        let db = Db(Uuid::from_u128(101));
        let other = logkeeper_contract::KeyDigest::from([7; 32]);
        *trace.place.lock() = Some(Place::Writer(other));
        let redirected = acts.wake(db, false, crate::lifecycle::seats::SeatKind::Serving).await.unwrap();
        assert_eq!(redirected, crate::decide::Outcome::Redirect { writer: other });
        assert!(trace.events.lock().is_empty(), "a redirect seals nothing");

        let taken = acts.wake(db, true, crate::lifecycle::seats::SeatKind::Serving).await.unwrap();
        assert_eq!(taken, crate::decide::Outcome::Writing { db });
        assert_eq!(*trace.events.lock(), vec!["seat:v5:e1", "exact:v5", "hygiene"]);
    }

    #[tokio::test]
    async fn a_suspended_database_wakes_only_for_erasure() {
        let (trace, acts, _, _) = harness((4, 10, Standing::default()));
        let db = Db(Uuid::from_u128(102));
        let id = SuspensionId { database_id: db.0, writer_epoch: 4, retry_key: b"k".to_vec() };
        acts.suspend(db, id, DueSet::empty()).await.unwrap();
        trace.events.lock().clear();

        let refused = acts.wake(db, false, crate::lifecycle::seats::SeatKind::Serving).await.unwrap_err();
        assert_eq!(refused.code.name, rtdb_value::error::SUSPENDED);
        assert!(trace.events.lock().is_empty(), "a refused wake seals nothing");

        acts.wake(db, false, crate::lifecycle::seats::SeatKind::Erasure).await.unwrap();
        assert_eq!(*trace.events.lock(), vec!["seat:v6:e1", "exact:v6", "hygiene"]);
        assert_eq!(trace.derived.lock().last(), Some(&(db, Disposition::Parked)));
    }

    #[tokio::test]
    async fn a_wake_whose_seat_report_fails_releases_the_writer_it_seated() {
        let (trace, acts, _, _) = harness((4, 10, Standing::default()));
        let db = Db(Uuid::from_u128(103));
        *trace.fail_next_exact_report.lock() = true;
        acts.wake(db, false, crate::lifecycle::seats::SeatKind::Serving).await.unwrap_err();
        assert_eq!(*trace.events.lock(), vec!["seat:v5:e1", "exact-failed:v5", "release"]);
    }

    #[tokio::test]
    async fn a_handoff_seals_only_the_pinned_head_and_otherwise_follows_it() {
        let (trace, acts, _, _) = harness((4, 10, Standing::default()));
        let db = Db(Uuid::from_u128(104));
        let last_writer = logkeeper_contract::KeyDigest::from([9; 32]);
        *trace.place.lock() = Some(Place::Writer(last_writer));

        let moved_on = acts.handoff(db, Handed { version: 3, last_writer }).await.unwrap();
        assert_eq!(moved_on, crate::decide::Outcome::Redirect { writer: last_writer });
        assert!(trace.events.lock().is_empty());

        let sealed = acts.handoff(db, Handed { version: 4, last_writer }).await.unwrap();
        assert_eq!(sealed, crate::decide::Outcome::Writing { db });
        assert_eq!(*trace.events.lock(), vec!["seat:v5:e1", "exact:v5", "hygiene"]);
    }

    #[tokio::test]
    async fn reads_answer_from_the_committed_head_and_a_suspended_database_resolves_no_restore_time() {
        use crate::lifecycle::desk::{LifecycleRead, LifecycleReadAnswer};
        let (trace, acts, _, _) = harness((4, 10, Standing::default()));
        let db = Db(Uuid::from_u128(110));
        *trace.epoch.lock() = 3;

        let LifecycleReadAnswer::Head(Some(view)) = acts.read(LifecycleRead::Head { db }).await.unwrap() else {
            panic!("a born database answers its head");
        };
        assert_eq!((view.version, view.position, view.writer_epoch, view.standing), (4, 10, 3, Standing::default()));
        assert_eq!(acts.read(LifecycleRead::ForkTime).await.unwrap(), LifecycleReadAnswer::ForkTime { lo_micros: 100, hi_micros: 200 });
        assert_eq!(acts.read(LifecycleRead::ForkBirth { child: db, log_cut: None }).await.unwrap(), LifecycleReadAnswer::ForkBirth(None));
        assert_eq!(
            acts.read(LifecycleRead::RestoreTime { db, as_of_micros: 55 }).await.unwrap(),
            LifecycleReadAnswer::RestoreTime { writer_epoch: 3, cut: TerminalCut { position: 7, time_micros: Some(55) } }
        );
        assert_eq!(*trace.events.lock(), vec!["restore-time:55"], "a read seals and reports nothing");

        let id = SuspensionId { database_id: db.0, writer_epoch: 4, retry_key: b"read".to_vec() };
        acts.suspend(db, id, DueSet::empty()).await.unwrap();
        trace.events.lock().clear();
        let refused = acts.read(LifecycleRead::RestoreTime { db, as_of_micros: 55 }).await.unwrap_err();
        assert_eq!(refused.code.name, rtdb_value::error::SUSPENDED);
        assert!(trace.events.lock().is_empty());
    }

    #[tokio::test]
    async fn a_roll_runs_under_the_turn() {
        let (trace, acts, _, _) = harness((4, 10, Standing::default()));
        assert_eq!(acts.roll(Db(Uuid::from_u128(105)), crate::lifecycle::seats::no_reopening()).await.unwrap(), Rolled::Kept);
        assert_eq!(*trace.events.lock(), vec!["roll"]);
    }
}
