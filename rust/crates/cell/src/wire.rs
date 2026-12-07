//! Lifecycle acts on the wire: what the control process asks a node of a pool to run on its [`CellLifecycle`], and
//! the answer. Every act is idempotent (SPEC r4 §3.3 "Safe by"), so the control process resends one after any
//! unknown outcome, and follows `Redirect` to the writer and `Elsewhere` to another pool.
//!
//! Nodes execute acts using their own pool and register grants. Writer-specific acts can follow a redirect within the pool.

use std::time::Duration;

use rtdb_store::directory::registers::suspension::{HeldSuspension, Resume, ScopeRef, Suspension};
use rtdb_store::directory::registers::terminal::{TerminalCut, TerminalDecision, TerminalEvidence};
use rtdb_store::directory::{Cell, Db, Millis, Pool};
use crate::registers::route::Tier;
use rtdb_store::directory::registers::{dropped::DropOrigin, named::{ForkDiscard, SurvivingCut}};
use logkeeper_contract::KeyDigest;
use rtdb_value::error::{Anomaly, Result};
use serde::{Deserialize, Serialize};

use super::edge::writer_digest;
use super::decide::{LossEvidence, Outcome};
use super::lifecycle::{CellLifecycle, Planned};
use super::seam::{ChildWindow, ForkAt, RestoreMark, RestorePoints, SourceDeclaration};

/// One lifecycle act a node runs on its own pool's lifecycle.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "act", rename_all = "snake_case", deny_unknown_fields)]
pub enum Act {
    /// Create (born `Cold{empty}`) and bind `name`, keeping `window_secs` of history, or the route's tier's default.
    Create {
        name: String,
        #[serde(default)]
        tier: Tier,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        window_secs: Option<u64>,
        /// The new database's id, when the caller planned it ([`CellLifecycle::create_as`]).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        db: Option<Db>,
        /// The source the new database is born bound to, which needs a planned `db`.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        source: Option<SourceDeclaration>,
        /// `db` is the caller's own id, which this attempt is the first to claim ([`Planned::Claimed`]); needs `db`.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        claimed: bool,
    },
    CreateReserved {
        name: String,
        db: Db,
        history: Db,
        census: rtdb_format::census::CensusRegister,
        tier: Tier,
        window_secs: Option<u64>,
        source: Option<SourceDeclaration>,
        claimed: bool,
    },
    CheckUnclaimed { name: String, db: Db },
    PrepareFork {
        parent: Db,
        child: Db,
        cut: TerminalCut,
        evidence: Vec<u8>,
        tier: Tier,
        expires_at: Millis,
    },
    PrepareFilteredFork {
        parent: Db,
        child: Db,
        cut: TerminalCut,
        evidence: Vec<u8>,
        tier: Tier,
        expires_at: Millis,
        filter: rtdb_value::lineage::ForkFilter,
    },
    AttachFork { name: String, db: Db, tier: Tier },
    ReadForkBirth { child: Db },
    DiscardFork { child: Db, order: ForkDiscard },
    ReadForkTime,
    ReadServingScope { name: String, db: Db },
    /// Drop: `dispose` timer, `seal(End)`, then the name `Dropped`.
    Drop { name: String },
    DropBound { name: String, db: Db, origin: DropOrigin },
    DropQuarantined { name: String, db: Db },
    AcceptQuarantine { name: String, db: Db, seal: Vec<u8> },
    /// Fork `parent → child`, as of `as_of_micros` or at the head. The child is born keeping `window_secs` of history,
    /// or the parent's window, at most the child's tier's cap.
    Fork {
        parent: String,
        child: String,
        #[serde(default)]
        tier: Option<Tier>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        as_of_micros: Option<i64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        window_secs: Option<u64>,
        /// Fork exactly at this commit position of the parent instead (the adapter's `ForkRequest.at`).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        at_position: Option<u64>,
        /// The child's id, when the caller planned it ([`CellLifecycle::fork_as`]).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        db: Option<Db>,
    },
    ResolveRestoreTime { name: String, as_of_micros: i64 },
    /// Restore in place to an exact cut; with `keep_as`, the undone head is first forked to a database bound to it.
    Restore {
        name: String,
        scope: ScopeRef,
        to: TerminalCut,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        retry_digest: Option<[u8; 32]>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        keep_as: Option<String>,
        /// The kept fork's id, when the caller planned it.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        kept: Option<Db>,
    },
    /// Pool move steps 1 and 2, in the old pool.
    MoveOut { name: String, to: Pool },
    /// Pool move steps 3 and 4, in the destination pool.
    AdoptMoved { name: String, from: Pool, db: Db },
    /// Pool move step 6, in the old pool, once the route moved.
    MarkMoved { name: String, to: Pool },
    /// Declared loss, on the operator's evidence that the lost keepers' instances are terminated. `keepers` are the
    /// lost members' keeper ids in hex, as the segment's genesis names them. `successor` is the caller's planned `D′`;
    /// `step` is which half of the declaration this act runs.
    DeclareLost {
        name: String,
        keepers: Vec<String>,
        terminated: Vec<String>,
        statement: String,
        confirmed: bool,
        successor: Db,
        step: LossStep,
    },
    /// O7: set the history window to `window_secs`, on the writer (waking a parked database).
    SetHistoryWindow { name: String, window_secs: u64 },
    EditCensusRegister { name: String, declaration: rtdb_format::census::CensusRegister },
    /// O7: the readable floor and restorable range, read on the writer (waking a parked database).
    RestorePoints { name: String },
    /// Bind the external source on the writer (waking a parked database), at `cursor` or from upstream's start, as the
    /// writer's own `BindSource` under `retry_key`.
    BindSource {
        name: String,
        retry_key: Vec<u8>,
        source: SourceDeclaration,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cursor: Option<rtdb_format::source::SourceCursor>,
    },
    /// Stop the external source on the writer (waking a parked database), as its own `UnbindSource` under `retry_key`.
    UnbindSource { name: String, retry_key: Vec<u8> },
    EditDeadline { name: String, db: Db, command: rtdb_store::directory::registers::deadline::DeadlineCommand },
    /// TERM-v1: decide `decision` on the database's terminal register and seal its head terminally with it; with
    /// `replay`, change nothing and answer the decision that stands ([`CellLifecycle::seal_terminal`]).
    SealTerminal { name: String, decision: TerminalDecision, replay: bool },
    ReplayTerminal { name: String, db: Db, decision: TerminalDecision },
    /// Suspend the database under `writer_epoch` on its suspension register and park it ([`CellLifecycle::suspend`]).
    Suspend { name: String, scope: ScopeRef, retry_key: Vec<u8> },
    /// Clear the suspension of the database under `writer_epoch` at `expected_head` and admit a new writer epoch ([`CellLifecycle::resume`]).
    Resume { name: String, scope: ScopeRef, retry_key: Vec<u8>, expected_head: TerminalCut },
}

/// A suspend's or a resume's answer, as [`Acted::suspension`] carries it to the control process.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "outcome", rename_all = "snake_case", deny_unknown_fields)]
pub enum SuspensionAnswer {
    /// This suspension stands.
    Suspended { suspension: Suspension },
    /// This resume stands, under `successor_epoch`.
    Resumed { resume: Resume, successor_epoch: u64 },
    /// Nothing was decided.
    Refused { refusal: SuspensionRefusal },
}

/// Why a suspend or a resume decided nothing.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "refusal", rename_all = "snake_case", deny_unknown_fields)]
pub enum SuspensionRefusal {
    /// Another suspension stands, or is being decided while `fence` is absent.
    Suspended { scope: ScopeRef, fence: Option<TerminalCut> },
    /// The scope's epoch is not the database's writer epoch, nor one it ran under before it parked; `epoch` is the
    /// writer epoch this node holds, when it holds one.
    Fenced { epoch: Option<u64> },
    /// A resume retired the scope's epoch.
    Retired,
    /// Nothing suspends the scope.
    Nothing,
    /// The database's head cut does not match `expected_head`.
    HeadMoved {
        db: Db,
        cut: TerminalCut,
        head_version: u64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        held: Option<HeldSuspension>,
    },
    /// This retry key belongs to another resume request.
    KeyConflict,
}

/// A terminal seal's answer, as [`Acted::terminal`] carries it to the control process.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "terminal", rename_all = "snake_case", deny_unknown_fields)]
pub enum TerminalAnswer {
    /// This decision stands.
    Sealed { decision: TerminalDecision, evidence: Option<TerminalEvidence> },
    /// Another decision stands.
    Terminal(TerminalDecision),
    /// The head is not the expected cut: it is at `position`, whose recorded time is `time_micros` when this node read
    /// one. Nothing was decided.
    HeadMoved { position: u64, time_micros: Option<i64> },
    /// The successor is not a direct fork of the database at the expected cut; `fork_cut` is its actual cut in this
    /// database, when it forks this database at all. Nothing was decided.
    NotForkedAt { fork_cut: Option<TerminalCut> },
    SplitChildRejected { child: Db, cause: SplitChildRefusal },
    Ended,
    /// Dropped, moved or lost before any decision.
    Gone,
    /// A replay found no decision.
    NoDecision,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SplitChildRefusal {
    NotReserved,
    WrongCut,
    WrongFilter,
}

/// The halves of a declared loss, which the control process records the loss between.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LossStep {
    /// Make `D′` and answer the prefix it shares with `D` ([`CellLifecycle::prepare_loss`]); decides nothing.
    Prepare,
    /// Seal `D` lost to `D′` and move the name ([`CellLifecycle::seal_loss`]).
    Seal,
}

impl Act {
    /// The name the act is about: the edge ranks the pool's nodes for its database.
    pub fn name(&self) -> &str {
        match self {
            Self::CreateReserved { name, .. } | Self::CheckUnclaimed { name, .. } | Self::AttachFork { name, .. }
            | Self::Create { name, .. } | Self::ReadServingScope { name, .. } | Self::Drop { name } | Self::DropBound { name, .. } | Self::DropQuarantined { name, .. }
            | Self::AcceptQuarantine { name, .. } | Self::ResolveRestoreTime { name, .. } | Self::Restore { name, .. } | Self::MoveOut { name, .. }
            | Self::AdoptMoved { name, .. } | Self::MarkMoved { name, .. } | Self::DeclareLost { name, .. }
            | Self::SetHistoryWindow { name, .. } | Self::EditCensusRegister { name, .. } | Self::RestorePoints { name } | Self::BindSource { name, .. }
            | Self::UnbindSource { name, .. } | Self::EditDeadline { name, .. } | Self::SealTerminal { name, .. } | Self::ReplayTerminal { name, .. } | Self::Suspend { name, .. } | Self::Resume { name, .. } => name,
            Self::Fork { parent, .. } => parent,
            Self::PrepareFork { .. } | Self::PrepareFilteredFork { .. } | Self::ReadForkBirth { .. } | Self::DiscardFork { .. } | Self::ReadForkTime => "fork",
        }
    }
}

/// [`Outcome`] on the wire: a writer is named by its key digest, as member records advertise it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "outcome", rename_all = "snake_case")]
pub enum Answered {
    Done,
    Created { db: Db },
    Writing { db: Db },
    Redirect { writer: String },
    Elsewhere { pool: Pool },
    Gone,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ServingScope {
    pub r#ref: ScopeRef,
    pub pool: Pool,
    pub cell: Cell,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RestoreReceipt {
    pub predecessor: ServingScope,
    pub successor: ServingScope,
    pub restored: Option<RestoredCut>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RestoredCut {
    pub mark: RestoreMark,
    pub source_through: u64,
    pub source_root: [u8; 32],
    pub proof: rtdb_format::log_record::restore::RestoreCutProof,
    pub marker: rtdb_format::log_record::restore::RestoredCutSeal,
}

/// A node's answer to an [`Act`]: the outcome; for a restore with `keep_as`, the database that keeps the undone head;
/// for `RestorePoints`, the points; for a restore, its marker.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Acted {
    pub outcome: Answered,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fork_time_micros: Option<(i64, i64)>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scope: Option<ServingScope>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kept: Option<Db>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub points: Option<RestorePoints>,
    /// For a successful restore, the scopes and any new marker.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub restored: Option<RestoreReceipt>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub restore_to: Option<TerminalCut>,
    /// For a fork at a position, the system time of the parent's cut there.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cut_time_micros: Option<i64>,
    /// For a declared loss that made a successor, the prefix the lost database and the successor share.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub surviving: Option<SurvivingCut>,
    /// For a source binding, the position of the record that bound it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bound_at: Option<u64>,
    /// For a terminal seal that reached its decision, the answer.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub terminal: Option<TerminalAnswer>,
    /// A named fork's parent cut seal or a prepared fork's sealed child birth, including its genesis.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sealed: Option<Vec<u8>>,
    /// For a suspend or a resume that reached its register, the answer.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub suspension: Option<SuspensionAnswer>,
    /// When a fork's parent cut was undone by an in-place restore, its marker and cap.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub undone: Option<RestoreMark>,
}

impl Acted {
    pub fn require_scope(&self, db: Db) -> Result<&ServingScope> {
        self.scope.as_ref().filter(|scope| scope.r#ref.database_id == db)
            .ok_or_else(|| Anomaly::fault("rtdb.multi/serving-scope", format!("The lifecycle reply has no serving scope for {db}")))
    }
}

impl From<Outcome> for Answered {
    fn from(outcome: Outcome) -> Self {
        match outcome {
            Outcome::Done => Self::Done,
            Outcome::Created { db } => Self::Created { db },
            Outcome::Writing { db } => Self::Writing { db },
            Outcome::Redirect { writer } => Self::Redirect { writer: writer_digest(writer) },
            Outcome::Elsewhere { pool } => Self::Elsewhere { pool },
            Outcome::Gone => Self::Gone,
        }
    }
}

impl Answered {
    /// Back to the lifecycle's [`Outcome`]; a malformed writer digest is refused.
    pub fn outcome(&self) -> Result<Outcome> {
        Ok(match self {
            Self::Done => Outcome::Done,
            Self::Created { db } => Outcome::Created { db: *db },
            Self::Writing { db } => Outcome::Writing { db: *db },
            Self::Redirect { writer } => Outcome::Redirect {
                writer: parse_writer(writer)
                    .ok_or_else(|| Anomaly::incorrect("rtdb.multi/writer-key", format!("{writer} is not a writer key digest")))?,
            },
            Self::Elsewhere { pool } => Outcome::Elsewhere { pool: pool.clone() },
            Self::Gone => Outcome::Gone,
        })
    }
}

/// The writer key a member record's `key_digest` names.
pub fn parse_writer(hex: &str) -> Option<KeyDigest> {
    if hex.len() != 64 { return None; }
    let mut key = [0u8; 32];
    for (index, byte) in key.iter_mut().enumerate() {
        *byte = u8::from_str_radix(hex.get(index * 2..index * 2 + 2)?, 16).ok()?;
    }
    Some(key)
}

/// A keeper id as an operator writes it: the hex of its 128-bit id, with or without hyphens.
pub fn parse_keeper(text: &str) -> Result<u128> {
    u128::from_str_radix(&text.replace('-', ""), 16)
        .map_err(|_| Anomaly::incorrect("rtdb.multi/keeper-id", format!("{text} is not a keeper id")))
}

impl Act {
    pub(crate) fn follows_pool_writer(&self) -> bool {
        matches!(self, Self::DropBound { .. } | Self::PrepareFork { .. } | Self::PrepareFilteredFork { .. } | Self::DiscardFork { .. }
            | Self::Restore { .. } | Self::BindSource { .. } | Self::UnbindSource { .. }
            | Self::EditDeadline { .. } | Self::SealTerminal { .. } | Self::Suspend { .. } | Self::Resume { .. })
    }
}

/// Runs one act on this node's lifecycle.
pub async fn run(lifecycle: &CellLifecycle, act: Act) -> Result<Acted> {
    let plain = |outcome: Outcome| Acted {
        outcome: outcome.into(), kept: None, points: None, restored: None, restore_to: None, cut_time_micros: None, surviving: None, bound_at: None,
        terminal: None, sealed: None, suspension: None, scope: None, fork_time_micros: None, undone: None,
    };
    let mut acted = match act {
        Act::Create { name, tier, window_secs, db, source, claimed } => {
            let planned = match (db, claimed) {
                (Some(db), true) => Some(Planned::Claimed(db)),
                (Some(db), false) => Some(Planned::Recorded(db)),
                (None, false) => None,
                (None, true) => return Err(Anomaly::incorrect("rtdb.multi/create-claim", "A create claims only an id it names")),
            };
            let window = super::decide::create_window(tier, window_secs.map(Duration::from_secs))?;
            let outcome = lifecycle.create_routed_as(&name, window, planned, source, Some(tier), super::lifecycle::create::CreateHistory::SelfId).await?;
            let sealed = if let Outcome::Created { db } = outcome {
                Some(lifecycle.confirm_birth(db).await?.ok_or_else(|| Anomaly::new(
                    rtdb_value::error::AnomalyCategory::Unavailable, "rtdb.multi/create-birth-pending", "The created database has not sealed its birth",
                ))?)
            } else { None };
            Acted { sealed, ..plain(outcome) }
        }
        Act::CreateReserved { name, db, history, census, tier, window_secs, source, claimed } => {
            let window = super::decide::create_window(tier, window_secs.map(Duration::from_secs))?;
            let planned = if claimed { Planned::Claimed(db) } else { Planned::Recorded(db) };
            let birth = super::lifecycle::create::CreateHistory::Explicit { history, census };
            let outcome = lifecycle.create_routed_as(&name, window, Some(planned), source, Some(tier), birth).await?;
            let sealed = if matches!(outcome, Outcome::Created { db: created } if created == db) {
                Some(lifecycle.confirm_birth(db).await?.ok_or_else(|| Anomaly::new(
                    rtdb_value::error::AnomalyCategory::Unavailable, "rtdb.multi/create-birth-pending", "The created database has not sealed its birth",
                ))?)
            } else { None };
            Acted { sealed, ..plain(outcome) }
        }
        Act::CheckUnclaimed { name, db } => {
            lifecycle.check_unclaimed(&name, db).await?;
            plain(Outcome::Done)
        }
        Act::PrepareFork { parent, child, cut, evidence, tier, expires_at } => {
            let window = ChildWindow { asked: None, cap: tier.max_history_window() };
            match lifecycle.prepare_fork(parent, child, cut, &evidence, window, expires_at, None).await {
                Ok(outcome) => {
                    let sealed = if matches!(outcome, Outcome::Created { db } if db == child) {
                        Some(lifecycle.confirm_fork_birth(child).await?.ok_or_else(|| Anomaly::new(
                            rtdb_value::error::AnomalyCategory::Unavailable, "rtdb.multi/fork-birth-pending", "The child has not sealed its birth",
                        ))?)
                    } else { None };
                    Acted { sealed, ..plain(outcome) }
                }
                Err(error) => match undone_mark(&error) {
                    Some(mark) => Acted { undone: Some(mark), ..plain(Outcome::Done) },
                    None => return Err(error),
                },
            }
        }
        Act::PrepareFilteredFork { parent, child, cut, evidence, tier, expires_at, filter } => {
            let window = ChildWindow { asked: None, cap: tier.max_history_window() };
            match lifecycle.prepare_fork(parent, child, cut, &evidence, window, expires_at, Some(filter)).await {
                Ok(outcome) => {
                    let sealed = if matches!(outcome, Outcome::Created { db } if db == child) {
                        Some(lifecycle.confirm_fork_birth(child).await?.ok_or_else(|| Anomaly::new(
                            rtdb_value::error::AnomalyCategory::Unavailable, "rtdb.multi/fork-birth-pending", "The child has not sealed its birth",
                        ))?)
                    } else { None };
                    Acted { sealed, ..plain(outcome) }
                }
                Err(error) => match undone_mark(&error) {
                    Some(mark) => Acted { undone: Some(mark), ..plain(Outcome::Done) },
                    None => return Err(error),
                },
            }
        }
        Act::AttachFork { name, db, tier } => {
            let outcome = lifecycle.attach_fork(&name, db, tier).await?;
            let sealed = if matches!(outcome, Outcome::Created { db: attached } if attached == db) {
                Some(lifecycle.read_fork_birth(db).await?.ok_or_else(|| Anomaly::new(
                    rtdb_value::error::AnomalyCategory::Unavailable, "rtdb.multi/fork-birth-pending", "The child has not sealed its birth",
                ))?)
            } else { None };
            Acted { sealed, ..plain(outcome) }
        }
        Act::ReadForkBirth { child } => match lifecycle.read_fork_birth(child).await? {
            Some(sealed) => Acted { sealed: Some(sealed), ..plain(Outcome::Created { db: child }) },
            None => plain(Outcome::Done),
        },
        Act::DiscardFork { child, order } => {
            let (outcome, fence) = lifecycle.discard_fork(child, order).await?;
            let sealed = fence.map(|value| serde_json::to_vec(&value)).transpose()
                .map_err(|error| Anomaly::fault("rtdb.multi/fork-discard-receipt", error.to_string()))?;
            Acted { sealed, ..plain(outcome) }
        }
        Act::ReadForkTime => {
            Acted { fork_time_micros: Some(lifecycle.fork_time().await?), ..plain(Outcome::Done) }
        }
        Act::ReadServingScope { db, .. } => Acted { scope: Some(lifecycle.serving_scope(db).await?), ..plain(Outcome::Done) },
        Act::Drop { name } => plain(lifecycle.drop_name(&name).await?),
        Act::DropBound { name, db, origin } => plain(lifecycle.drop_bound(&name, db, &origin).await?),
        Act::DropQuarantined { name, db } => plain(lifecycle.drop_quarantined(&name, db).await?),
        Act::AcceptQuarantine { name, db, seal } => plain(lifecycle.accept_quarantine(&name, db, &seal).await?),
        Act::Fork { parent, child, tier, as_of_micros, window_secs, at_position, db } => {
            let from = at_position.map_or_else(|| ForkAt::as_of(as_of_micros), ForkAt::Position);
            let window = window_secs.map(Duration::from_secs);
            let forked = if let Some(tier) = tier {
                if let Some(window) = window { super::decide::check_window(tier, window)?; }
                let window = ChildWindow { asked: window, cap: tier.max_history_window() };
                lifecycle.fork_routed_as(&parent, &child, from, window, db, Some(tier)).await
            } else {
                lifecycle.fork_windowed_as(&parent, &child, from, window, db).await
            };
            match forked {
                Ok(outcome) => {
                    let (cut_time_micros, sealed) = match (&outcome, at_position) {
                        (Outcome::Created { .. }, Some(position)) => (
                            lifecycle.cut_time(&parent, position).await?,
                            lifecycle.cut_seal(&parent, position).await?.and_then(|seal| seal.bytes()),
                        ),
                        _ => (None, None),
                    };
                    Acted { cut_time_micros, sealed, ..plain(outcome) }
                }
                Err(error) => match undone_mark(&error) {
                    Some(mark) => Acted { undone: Some(mark), ..plain(Outcome::Done) },
                    None => return Err(error),
                },
            }
        }
        Act::ResolveRestoreTime { name, as_of_micros } => {
            let (outcome, resolved) = lifecycle.resolve_restore_time(&name, as_of_micros).await?;
            let (scope, restore_to) = resolved.map_or((None, None), |(scope, cut)| (Some(scope), Some(cut)));
            Acted { scope, restore_to, ..plain(outcome) }
        }
        Act::Restore { name, scope, retry_digest, to, keep_as, kept } => {
            match lifecycle.restore(&name, scope, to, keep_as.as_deref(), kept, retry_digest).await {
                Ok((outcome, kept, restored)) => Acted { kept, restored, ..plain(outcome) },
                Err(error) => match undone_mark(&error) {
                    Some(mark) => Acted { undone: Some(mark), ..plain(Outcome::Done) },
                    None => return Err(error),
                },
            }
        }
        Act::MoveOut { name, to } => plain(lifecycle.move_out(&name, &to).await?),
        Act::AdoptMoved { name, from, db } => plain(lifecycle.adopt_moved(&name, &from, db).await?),
        Act::MarkMoved { name, to } => plain(lifecycle.mark_moved(&name, &to).await?),
        Act::DeclareLost { name, keepers, terminated, statement, confirmed, successor, step } => {
            let keepers = keepers.iter().map(|keeper| parse_keeper(keeper)).collect::<Result<Vec<_>>>()?;
            let evidence = LossEvidence { keepers, terminated, statement, confirmed };
            match step {
                LossStep::Prepare => {
                    let (outcome, surviving) = lifecycle.prepare_loss(&name, &evidence, successor).await?;
                    Acted { surviving, ..plain(outcome) }
                }
                LossStep::Seal => plain(lifecycle.seal_loss(&name, &evidence, successor).await?),
            }
        }
        Act::SetHistoryWindow { name, window_secs } => plain(lifecycle.set_history_window(&name, Duration::from_secs(window_secs)).await?),
        Act::EditCensusRegister { name, declaration } => plain(lifecycle.edit_census_register(&name, declaration).await?),
        Act::RestorePoints { name } => {
            let (outcome, points) = lifecycle.restore_points(&name).await?;
            Acted { points, ..plain(outcome) }
        }
        Act::BindSource { name, retry_key, source, cursor } => {
            let (outcome, bound_at) = lifecycle.bind_source(&name, retry_key, source, cursor).await?;
            Acted { bound_at, ..plain(outcome) }
        }
        Act::UnbindSource { name, retry_key } => plain(lifecycle.unbind_source(&name, retry_key).await?),
        Act::EditDeadline { name, db, command } => plain(lifecycle.edit_deadline(&name, db, command).await?),
        Act::SealTerminal { name, decision, replay } => {
            let (outcome, terminal) = lifecycle.seal_terminal(&name, decision, replay).await?;
            Acted { terminal, ..plain(outcome) }
        }
        Act::ReplayTerminal { name, db, decision } => {
            let terminal = lifecycle.replay_terminal(&name, db, decision).await?;
            Acted { terminal: Some(terminal), ..plain(Outcome::Done) }
        }
        Act::Suspend { name, scope, retry_key } => {
            let (outcome, suspension) = lifecycle.suspend(&name, scope, retry_key).await?;
            Acted { suspension, ..plain(outcome) }
        }
        Act::Resume { name, scope, retry_key, expected_head } => {
            let (outcome, suspension) = lifecycle.resume(&name, scope, retry_key, expected_head).await?;
            Acted { suspension, ..plain(outcome) }
        }
    };
    if let Answered::Created { db } = acted.outcome {
        acted.scope = Some(lifecycle.serving_scope(db).await?);
    }
    Ok(acted)
}

fn undone_mark(error: &Anomaly) -> Option<RestoreMark> {
    if error.code != rtdb_value::error::CUT_UNDONE { return None; }
    let at = error.context.get("restored-marker")?.as_u64()?;
    let cap = error.context.get("cap-position")?.as_u64()?;
    let cap_time_micros = (cap > 0)
        .then(|| error.context.get("cap-time").and_then(|time| time.as_i64()))
        .flatten();
    Some(RestoreMark { cap, at, cap_time_micros })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn outcomes_round_trip_with_the_writer_as_its_digest() {
        let writer: KeyDigest = [7; 32];
        for outcome in [
            Outcome::Done, Outcome::Gone, Outcome::Redirect { writer }, Outcome::Elsewhere { pool: Pool::new("b") },
            Outcome::Created { db: Db(uuid::Uuid::from_u128(1)) },
        ] {
            let wire = serde_json::to_string(&Answered::from(outcome.clone())).unwrap();
            assert_eq!(serde_json::from_str::<Answered>(&wire).unwrap().outcome().unwrap(), outcome);
        }
        assert!(Answered::Redirect { writer: "zz".into() }.outcome().is_err());
    }

    #[test]
    fn a_suspended_answer_round_trips_with_its_receipt() {
        let answer = SuspensionAnswer::Suspended {
            suspension: Suspension {
                scope: ScopeRef { database_id: Db(uuid::Uuid::from_u128(1)), writer_epoch: 2 },
                retry_key: vec![3; 16],
                fence: TerminalCut { position: 0, time_micros: None },
                fence_head_version: 3,
                frame_digest: None,
                sealed: None,
            },
        };
        let wire = serde_json::to_value(&answer).unwrap();
        assert_eq!(wire["outcome"], "suspended");
        assert!(wire["suspension"].is_object());
        assert_eq!(serde_json::from_value::<SuspensionAnswer>(wire).unwrap(), answer);
    }

    #[test]
    fn a_create_or_fork_without_a_window_keeps_its_old_wire_shape() {
        let act: Act = serde_json::from_str(r#"{"act":"create","name":"n"}"#).unwrap();
        assert_eq!(act, Act::Create { name: "n".into(), tier: Tier::Standard, window_secs: None, db: None, source: None, claimed: false });
        assert_eq!(serde_json::to_string(&act).unwrap(), r#"{"act":"create","name":"n"}"#);
        let act: Act = serde_json::from_str(r#"{"act":"fork","parent":"p","child":"c","window_secs":3600}"#).unwrap();
        assert_eq!(act, Act::Fork { parent: "p".into(), child: "c".into(), tier: None, as_of_micros: None, window_secs: Some(3_600), at_position: None, db: None });
    }

    #[test]
    fn a_terminal_seal_and_its_answers_round_trip() {
        let decision = TerminalDecision::successor(Db(uuid::Uuid::from_u128(2)),
            TerminalCut { position: 7, time_micros: Some(700) }, [9; 32]);
        let act = Act::SealTerminal { name: "n".into(), decision: decision.clone(), replay: false };
        assert_eq!(serde_json::from_str::<Act>(&serde_json::to_string(&act).unwrap()).unwrap(), act);
        assert_eq!(act.name(), "n");
        for answer in [
            TerminalAnswer::Sealed { decision: decision.clone(), evidence: Some(TerminalEvidence::Exact(vec![4; 8])) },
            TerminalAnswer::Terminal(decision), TerminalAnswer::HeadMoved { position: 9, time_micros: None },
            TerminalAnswer::NotForkedAt { fork_cut: Some(TerminalCut { position: 3, time_micros: Some(300) }) }, TerminalAnswer::Gone,
            TerminalAnswer::NoDecision,
        ] {
            let acted = Acted { terminal: Some(answer), ..Acted {
                outcome: Answered::Done, kept: None, points: None, restored: None, restore_to: None, cut_time_micros: None, surviving: None,
                bound_at: None, terminal: None, sealed: None, suspension: None, scope: None, fork_time_micros: None, undone: None,
            } };
            assert_eq!(serde_json::from_str::<Acted>(&serde_json::to_string(&acted).unwrap()).unwrap(), acted);
        }
        let before: Acted = serde_json::from_str(r#"{"outcome":{"outcome":"done"}}"#).unwrap();
        assert_eq!(before.terminal, None, "an answer from before TERM-v1 carries none");
    }

    #[test]
    fn a_time_based_restore_act_is_refused() {
        assert!(serde_json::from_str::<Act>(r#"{"act":"restore","name":"orders","as_of_micros":10}"#).is_err());
    }

    #[test]
    fn a_resume_act_without_expected_head_is_refused_and_head_moved_round_trips() {
        assert!(serde_json::from_str::<Act>(
            r#"{"act":"resume","name":"orders","scope":{"database_id":"00000000-0000-0000-0000-000000000001","writer_epoch":4},"retry_key":[]}"#
        ).is_err());
        let db = Db(uuid::Uuid::from_u128(1));
        let answer = SuspensionAnswer::Refused {
            refusal: SuspensionRefusal::HeadMoved {
                db,
                cut: TerminalCut { position: 7, time_micros: Some(700) },
                head_version: 9,
                held: Some(HeldSuspension { scope: ScopeRef { database_id: db, writer_epoch: 4 }, retry_key: vec![3; 16] }),
            },
        };
        let wire = serde_json::to_value(&answer).unwrap();
        assert_eq!(serde_json::from_value::<SuspensionAnswer>(wire).unwrap(), answer);
    }
}
