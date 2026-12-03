//! The name lifecycle on a node of the pool (SPEC §5.7 to §5.9, §5.12; OD-SP9;
//! R5; R7).
//!
//! A request writes its whole intent as a name state and arms the lifecycle
//! due item of the incarnation whose fate it decides, in one atomic batch
//! (`names::begin`). Then [`Lifecycle::drive`] runs: read the name item
//! consistently, observe the logs, take the one step `rtdb_lineage::plan`
//! names, and repeat. The last step writes the final state, clears the item
//! and arms the retired incarnation's `dispose` item in one batch
//! (`names::finish`). Every step is idempotent, so a resent request and a
//! fired due item (`Request::Fire`) run the same loop and finish each other's
//! work.
//!
//! Steps on an existing incarnation go through its holder: this node's
//! `activate`. When another node holds it, the answer is `Redirect` and the
//! caller sends the same request there; the recorded intent resumes.
//!
//! A fork child starts from a parent root pinned by content. The parent's
//! holder opens the fork edge and then finds the root with `fork_root`, the
//! intent records it as a [`Basis`] `{parent, at, root}`, and only then does a driver
//! call the parent's `fork(child, at)`. `fork` is idempotent per child and
//! returns its pin, so any driver redoes it and checks the pin against the
//! record before the child's genesis or binding.
//!
//! A fork aborts while it has had no effect that commits it, through the
//! orphan abort, `Creating(inc) → Dropped`, whenever its genesis is absent
//! under a deadline driver or its basis cannot be pinned: a `basis-retired` or
//! `fork-conflict` refusal, or a pin other than the recorded one. The abort
//! arms the retired child's `dispose` item; the parent drops its pin with
//! `ForkReleased{child}` once the child is disposed. `fork` registers the pin
//! in the parent's own root registry; the child's first residence
//! (`DomainStorage::residence`) appends `Forked{parent, at, root, cap}` from its
//! genesis's `ForkBasis` alone (parent = `Uuid::from_u128(fork.parent.0)`).
//!
//! The child's genesis carries the recorded basis as its `ForkBasis{parent
//! log, at, image: root, cap}` (SPEC §5.7), and that basis is part of the log id,
//! so the incarnation id commits to it: two children of the same nonce and
//! different bases are different logs. The genesis is the only record of the
//! basis on the child's side: there is no `forks/` marker.
//!
//! A restore (SPEC §5.9) is in place and writes no intent: the name stays
//! `Live(inc)`, and `inc`'s holder seals its tenure and appends `Restored` to
//! the same journal, with the same keys ([`Holding::restore_to`]). An erase
//! after it therefore reaches every file and key the name ever had, which a
//! successor incarnation could not promise for its ended predecessor before
//! δ_e. Only a declared-loss salvage still replaces the incarnation
//! (`Salvaging`), because a log with no majority cannot take the append.

use std::{sync::Arc, time::Duration};

use rtdb_directory::{
    Basis, Cell, Domain, DueItem, DueKey, DueKind, Incarnation, LossEvidence, NameItem, NameState, Obligation, Pool, Read,
    Table, Transacted, Versioned, names, now_ms,
};
use rtdb_journal_logkeeper::{
    CellId, Durability, ForkBasis, Genesis, JournalError, Keepers, LogSpec, Lsn, PoolId, Scope, StreamConfig, StreamId,
};
use rtdb_lineage::{
    Digest, Driver, Finish, Inc, Log, Seen, Step, fresh_nonce, may_end, plan, validate_deployment_name,
};
use rtdb_types::{Anomaly, AnomalyCategory, Result};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::port::{Activation, Holders, Holding, Restored};

/// Steps one drive takes before it leaves the rest to the due item. Every
/// operation finishes in fewer; the bound stops a livelock under contention.
const STEPS: usize = 16;

/// How long after `retained_root` a recorded basis can still be pinned. The
/// parent holds a retained root for 15 minutes (`rtdb_db`'s `RETAIN_MICROS`)
/// unless a `fork` pins it first; three minutes are left for a slow step and
/// clock skew. An intent that records a basis arms its lifecycle item within
/// this bound, so a deadline driver redoes the `fork` while the root is held.
const BASIS_HOLD: Duration = Duration::from_secs(12 * 60);

/// Lifecycle requests. They arrive over the peer channel, authorized by the
/// sender's certificate role and cell (`install.rs`); none carries a token.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(tag = "operation", rename_all = "snake_case", deny_unknown_fields)]
pub enum Request {
    /// SPEC §5.7: a new name with an empty genesis in `pool`, or in the
    /// receiving node's pool. `history_window_secs` is the database's history
    /// window (O7, at most 35 days); without it the node's default applies.
    Create {
        name: String,
        pool: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        history_window_secs: Option<u64>,
    },
    /// SPEC §5.7: a new name `child`, forked from `parent` at the `Announce` at
    /// `at`, or as of the parent system time `as_of` in microseconds anywhere in
    /// its history window, or at the head. The child is placed in the parent's
    /// pool, and inherits the parent's history window unless
    /// `history_window_secs` is given.
    Fork {
        parent: String,
        child: String,
        at: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        as_of: Option<i64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        history_window_secs: Option<u64>,
    },
    /// SPEC §5.8.
    Drop { name: String },
    /// SPEC §5.9, in place: restore the name's incarnation to the system time
    /// of its newest retained root at or below `cut`, as `RestoreAt` does.
    Restore {
        name: String,
        cut: u64,
        #[serde(default, skip_serializing_if = "is_false")]
        keep_undone: bool,
    },
    /// SPEC §5.9, in place: restore the name's incarnation, on its own
    /// journal, as of its system time `as_of`, in microseconds, anywhere in its
    /// restorable range. The name stays `Live` on the same incarnation. With
    /// `keep_undone`, the pre-restore head is first forked into a new
    /// incarnation, which the answer names. A repeat is idempotent.
    RestoreAt {
        name: String,
        as_of: i64,
        #[serde(default, skip_serializing_if = "is_false")]
        keep_undone: bool,
    },
    /// SPEC §5.9, declared-loss salvage, an owner step: the incarnation lost
    /// its majority, and the owner's salvage built `to` from the archive cut
    /// `cut`, with a `Lineage` record of digest `lineage` in its genesis.
    /// Unlike a restore it moves the name to `to` (`Salvaging`).
    Salvage { name: String, to: Inc, cut: u64, lineage: Digest },
    /// SPEC §5.12: move the writer scope to `to_pool`, in the same storage domain.
    Move { name: String, to_pool: String },
    /// SPEC §5.13: the deadlines class fires `due#…#<inc>#lifecycle` for
    /// `name`. Without `inc`, the subject of the name's intent.
    Fire { name: String, inc: Option<Inc> },
    /// O7: set the history window of the `Live` name `name` to
    /// `history_window_secs` (at most 35 days), or to the node's default when
    /// `None`. A CAS on the name item, then the holder applies it to the log;
    /// the request is done only once it has, and a resend is idempotent.
    SetHistoryWindow {
        name: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        history_window_secs: Option<u64>,
    },
    /// SPEC §5.9, read only: the readable floor of the `Live` name `name` and,
    /// reported apart from it, the system times a `RestoreAt` or a `Fork` with
    /// `as_of` can land on now. Answered by the holder, which this wakes if
    /// parked.
    RestorePoints { name: String },
}

/// The answer to a lifecycle request.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(tag = "outcome", rename_all = "snake_case")]
pub enum Outcome {
    /// Nothing is left for this request; the name is in `state`. Disposal of
    /// a dropped or replaced incarnation continues from its `dispose` item.
    Done { name: String, state: Option<NameState> },
    /// The intent is recorded and its due item is armed; it completes later.
    Pending { name: String, state: Option<NameState> },
    /// Send the same request to this node, which holds the incarnation, or to
    /// another node of the pool when `None`.
    Redirect { node: Option<String> },
    /// Send the same request to a node of this pool.
    Elsewhere { pool: String },
    /// The answer to `RestorePoints`: `inc` is the incarnation that holds
    /// `name`.
    RestorePoints { name: String, inc: Inc, points: RestorePoints },
    /// The answer to `Restore` and `RestoreAt`: `name` is still `Live(inc)`,
    /// and `inc`'s head is `restored`. With `keep_undone`, `restored.kept` is
    /// the incarnation that holds the pre-restore head.
    Restored { name: String, inc: Inc, restored: Restored },
}

/// The liveness parameters of the lifecycle (SPEC §7: none decides anything).
#[derive(Clone, Copy, Debug)]
pub struct Timing {
    /// `T_lifecycle`: how long a request may take before its due item fires.
    pub lifecycle: Duration,
    /// `T_detach`: when a fork child's detach fires.
    pub detach: Duration,
    /// How soon a waiting item fires again.
    pub retry: Duration,
}

impl Default for Timing {
    fn default() -> Self {
        Self { lifecycle: Duration::from_secs(300), detach: Duration::from_secs(3_600), retry: Duration::from_secs(30) }
    }
}

/// `D_fork` by default (SPEC §8 limit 18).
pub const FORK_DEPTH: u32 = 8;

/// The history window of a database whose name item sets none (O7: 7 days by
/// default, 1 day on a free tier, at most [`rtdb_db::MAX_HISTORY_WINDOW`]).
pub const HISTORY_WINDOW: Duration = rtdb_db::DEFAULT_HISTORY_WINDOW;

/// The options of a node's lifecycle handler.
#[derive(Clone, Copy, Debug)]
pub struct Options {
    pub timing: Timing,
    /// `D_fork` (SPEC §8 limit 18): a fork is refused when the
    /// parent's fork depth ([`NameItem::depth`]) reaches it. This bounds the
    /// collection walks and the disposal delay across fork edges.
    pub fork_depth: u32,
    /// The history window a create, fork or `SetHistoryWindow` applies when
    /// its request gives none (O7): `rtdb-multi node --history-window`, 7
    /// days by default. A fork inherits its parent's item's window first.
    pub history_window: Duration,
}

impl Default for Options {
    fn default() -> Self {
        Self { timing: Timing::default(), fork_depth: FORK_DEPTH, history_window: HISTORY_WINDOW }
    }
}

/// The lifecycle handler of one node of `pool`, in `cell` and storage `domain`.
pub struct Lifecycle {
    table: Arc<dyn Table>,
    keepers: Keepers,
    holders: Arc<dyn Holders>,
    domain: Domain,
    cell: Cell,
    pool: Pool,
    timing: Timing,
    fork_depth: u32,
    history_window: Duration,
}

impl Lifecycle {
    pub fn new(table: Arc<dyn Table>, keepers: Keepers, holders: Arc<dyn Holders>, domain: Domain, options: Options) -> Self {
        let cell = Cell::new(keepers.scope().cell.as_str());
        let pool = Pool::new(keepers.scope().pool.as_str());
        Self {
            table, keepers, holders, domain, cell, pool, timing: options.timing, fork_depth: options.fork_depth,
            history_window: options.history_window,
        }
    }

    pub fn cell(&self) -> &Cell {
        &self.cell
    }

    pub async fn handle(&self, request: Request) -> Result<Outcome> {
        match request {
            Request::Create { name, pool, history_window_secs } => {
                self.create(&name, pool.map_or_else(|| self.pool.clone(), Pool::new), history_window_secs).await
            }
            Request::Fork { parent, child, at, as_of, history_window_secs } => {
                let point = match (at, as_of) {
                    (at, None) => ForkAt::Root(at),
                    (None, Some(as_of)) => ForkAt::AsOf(as_of),
                    (Some(_), Some(_)) => return Err(Anomaly::incorrect(
                        "rtdb.multi/fork-point", "A fork names a root position or a system time, not both",
                    )),
                };
                self.fork(&parent, &child, point, history_window_secs).await
            }
            Request::Drop { name } => self.drop_name(&name).await,
            Request::Restore { name, cut, keep_undone } => self.restore(&name, cut, keep_undone).await,
            Request::RestoreAt { name, as_of, keep_undone } => self.restore_at(&name, as_of, keep_undone).await,
            Request::Salvage { name, to, cut, lineage } => self.salvage(&name, to.into(), cut, LossEvidence { lineage }).await,
            Request::Move { name, to_pool } => self.move_pool(&name, Pool::new(to_pool)).await,
            Request::Fire { name, inc } => self.fire(&name, inc.map(Incarnation::from)).await,
            Request::SetHistoryWindow { name, history_window_secs } => self.set_history_window(&name, history_window_secs).await,
            Request::RestorePoints { name } => self.restore_points(&name).await,
        }
    }

    /// SPEC §5.7 create: `Creating(inc)` and its item, then genesis, then `Live`.
    async fn create(&self, name: &str, pool: Pool, history_window_secs: Option<u64>) -> Result<Outcome> {
        validate_deployment_name(name)?;
        within_history_limit(history_window_secs)?;
        if pool != self.pool {
            return Ok(Outcome::Elsewhere { pool: pool.to_string() });
        }
        let observed = self.read(name).await?;
        if let Some(observed) = &observed
            && let NameState::Creating { .. } = observed.value.state
        {
            // Another request chose that genesis; its item binds or aborts it.
            return Ok(pending(name, observed));
        }
        let genesis = self.genesis(fresh_nonce(), &pool, None)?;
        let inc = incarnation(&genesis);
        let next = NameItem::creating(
            observed.as_ref().map(|observed| &observed.value), inc, None, 0, Some(self.resolved_window(history_window_secs)), pool,
            self.cell.clone(),
        )?;
        self.begin(name, observed.as_ref(), next, self.timing.lifecycle).await?;
        self.drive(name, inc, Driver::Request, Some(genesis)).await
    }

    /// SPEC §5.7 fork: the parent's holder finds the root, the intent records
    /// it, then the drive pins it with `fork` and creates the child as a name in
    /// the parent's pool.
    async fn fork(&self, parent: &str, child: &str, point: ForkAt, history_window_secs: Option<u64>) -> Result<Outcome> {
        validate_deployment_name(child)?;
        within_history_limit(history_window_secs)?;
        let parent_item = self.read(parent).await?.ok_or_else(|| unknown(parent))?;
        let NameState::Live { inc: parent_inc } = parent_item.value.state else { return Err(busy(parent)) };
        if parent_item.value.pool != self.pool {
            return Ok(Outcome::Elsewhere { pool: parent_item.value.pool.to_string() });
        }
        let observed = self.read(child).await?;
        if let Some(observed) = &observed
            && let NameState::Creating { .. } = observed.value.state
        {
            return Ok(pending(child, observed));
        }
        // SPEC §8 limit 18, before any intent: the parent's own item carries
        // its depth, so no walk is needed.
        self.within_fork_depth(parent, &parent_item.value)?;
        // Steps 1 and 2 before the intent, the edge and then the root: a
        // refusal closes the edge, and a holder elsewhere leaves nothing to
        // undo. The root stays held although `fork` pins: `fork` pins only a
        // root announced exactly at its `at`, which the holder makes at the
        // head (flushing) or finds at or below `at`, and holds until the
        // intent's `fork` runs (`BASIS_HOLD`).
        let holding = match self.holders.activate(parent_inc.into()).await? {
            Activation::Held(holding) => holding,
            Activation::Redirect(node) => return Ok(Outcome::Redirect { node }),
            Activation::Gone => return Err(unknown(parent)),
        };
        let from = match point {
            ForkAt::Root(at) => rtdb_db::ForkFrom::Root(at),
            ForkAt::AsOf(as_of) => rtdb_db::ForkFrom::AsOf(rtdb_types::Timestamp(as_of)),
        };
        let (at, root, cap) = match holding.fork_root(child, from).await {
            Ok(point) => point,
            Err(error) => {
                if let Err(closing) = holding.close_fork_edge(child).await {
                    tracing::warn!(target: "rtdb_multi::lifecycle", child, code = %closing.code, "A refused fork's edge stays open");
                }
                return Err(error);
            }
        };
        drop(holding);
        // The basis is in the child's genesis and so in its id: the intent
        // records the same basis the genesis carries. Only this request knows
        // the nonce, so only it creates the log; a deadline driver that finds
        // the intent without it takes the orphan abort.
        let basis = Basis { parent: parent_inc, at, root, cap };
        let genesis = self.genesis(fresh_nonce(), &self.pool, Some(&basis))?;
        let inc = incarnation(&genesis);
        let depth = parent_item.value.depth.saturating_add(1);
        // O7: the child inherits the parent's window unless the request sets one.
        let window = Some(self.resolved_window(history_window_secs.or(parent_item.value.history_window_secs)));
        let next = NameItem::creating(
            observed.as_ref().map(|observed| &observed.value), inc, Some(basis), depth, window, self.pool.clone(),
            self.cell.clone(),
        )?;
        self.begin(child, observed.as_ref(), next, self.timing.lifecycle.min(BASIS_HOLD)).await?;
        // Step 3, `fork` on the parent and the child's detach, is the drive's:
        // it runs before the genesis, and again before binding.
        self.drive(child, inc, Driver::Request, Some(genesis)).await
    }

    /// SPEC §5.8: `Dropping(inc)` and its item, then `end(dispose)` through the
    /// holder, then `Dropped` with the `dispose` item.
    async fn drop_name(&self, name: &str) -> Result<Outcome> {
        let observed = self.read(name).await?.ok_or_else(|| unknown(name))?;
        if observed.value.pool != self.pool {
            return Ok(Outcome::Elsewhere { pool: observed.value.pool.to_string() });
        }
        let inc = match observed.value.state {
            NameState::Dropping { inc } => inc,
            NameState::Live { inc } => {
                self.begin(name, Some(&observed), observed.value.dropping()?, self.timing.lifecycle).await?;
                inc
            }
            NameState::Dropped => return Ok(Outcome::Done { name: name.to_owned(), state: Some(NameState::Dropped) }),
            _ => return Err(busy(name)),
        };
        self.drive(name, inc, Driver::Request, None).await
    }

    /// SPEC §5.9 at a cut: the holder maps `cut` to the system time of its
    /// newest retained root at or below it, then restores in place as
    /// `restore_at` does. A retired cut refuses before any effect.
    async fn restore(&self, name: &str, cut: u64, keep_undone: bool) -> Result<Outcome> {
        let inc = match self.live(name).await? {
            Ok(inc) => inc,
            Err(outcome) => return Ok(outcome),
        };
        let holding = match self.holders.activate(inc.into()).await? {
            Activation::Held(holding) => holding,
            Activation::Redirect(node) => return Ok(Outcome::Redirect { node }),
            Activation::Gone => return Err(unknown(name)),
        };
        let as_of = match holding.cut_time(cut).await {
            Err(error) if error.code == "rtdb/basis-retired" => return Err(basis_retired(holding.as_ref(), cut, error).await),
            found => found?,
        };
        self.restore_in_place(name, inc, holding.as_ref(), as_of, keep_undone).await
    }

    /// SPEC §5.9 at a time, in place: no intent and no name transition. The
    /// name must be `Live(inc)` and stays so; `inc`'s holder seals its tenure
    /// and appends `Restored` on the same journal ([`Holding::restore_to`]).
    /// A repeat with the same `as_of` finds that record and answers it again.
    async fn restore_at(&self, name: &str, as_of: i64, keep_undone: bool) -> Result<Outcome> {
        let inc = match self.live(name).await? {
            Ok(inc) => inc,
            Err(outcome) => return Ok(outcome),
        };
        let holding = match self.holders.activate(inc.into()).await? {
            Activation::Held(holding) => holding,
            Activation::Redirect(node) => return Ok(Outcome::Redirect { node }),
            Activation::Gone => return Err(unknown(name)),
        };
        self.restore_in_place(name, inc, holding.as_ref(), as_of, keep_undone).await
    }

    async fn restore_in_place(
        &self, name: &str, inc: Incarnation, holding: &dyn Holding, as_of: i64, keep_undone: bool,
    ) -> Result<Outcome> {
        // Refused until the kept fork can be bound to a name (post-M4, under
        // the feature freeze): an unnamed kept fork has no detach or dispose
        // item and would leak its bytes.
        if keep_undone {
            return Err(Anomaly::new(
                AnomalyCategory::Incorrect,
                "rtdb.multi/keep-undone-unsupported",
                format!("{name}: keep_undone is not available yet; fork the database first, then restore"),
            ));
        }
        let restored = holding.restore_to(as_of, None).await?;
        // TODO(keep_as, post-M4): bind `restored.kept` to a name of the caller's
        // choice through the create path: `Creating{kept, basis}` at this
        // name's depth plus one, then `Finish::Bind` once its log is open.
        // That needs the kept fork's basis `{parent: inc, at, root, cap}` in
        // storage's answer, which round 32 has not fixed yet. Until then the
        // kept incarnation has no name, and only `kept` finds it.
        Ok(Outcome::Restored { name: name.to_owned(), inc: inc.into(), restored })
    }

    /// The incarnation of `name` when it is `Live` in this pool (`Ok`), or the
    /// outcome that sends the request elsewhere (`Err`). Any other state is busy.
    async fn live(&self, name: &str) -> Result<std::result::Result<Incarnation, Outcome>> {
        let observed = self.read(name).await?.ok_or_else(|| unknown(name))?;
        if observed.value.pool != self.pool {
            return Ok(Err(Outcome::Elsewhere { pool: observed.value.pool.to_string() }));
        }
        let NameState::Live { inc } = observed.value.state else { return Err(busy(name)) };
        Ok(Ok(inc))
    }

    /// SPEC §5.9 declared-loss salvage: `Salvaging{from, to, cut, lost}`,
    /// whose precondition is the salvaged successor's log. Salvage differs
    /// from restore because `from` has lost its majority and can take no
    /// `Restored` append: the owner built `to` from the archive, so the name
    /// must move to it and `from` be ended. It is not bounded by `D_fork`:
    /// the successor is built from the archive, not forked, and keeps
    /// `from`'s depth.
    async fn salvage(&self, name: &str, to: Incarnation, cut: u64, lost: LossEvidence) -> Result<Outcome> {
        let observed = self.read(name).await?.ok_or_else(|| unknown(name))?;
        if observed.value.pool != self.pool {
            return Ok(Outcome::Elsewhere { pool: observed.value.pool.to_string() });
        }
        let from = match &observed.value.state {
            NameState::Salvaging { from, to: recorded, .. } if *recorded == to => *from,
            NameState::Live { inc: from } => {
                let from = *from;
                if !matches!(self.observe(to).await, Log::Open { .. }) {
                    return Err(Anomaly::incorrect(
                        "rtdb.multi/salvage-successor",
                        "The salvaged incarnation's log does not exist in this pool",
                    ));
                }
                // The erasure-scope record comes before the decision: if it cannot be written, nothing is salvaged.
                self.holders.declare_lost(from.into(), to.into()).await?;
                self.begin(name, Some(&observed), observed.value.salvaging(to, cut, lost)?, self.timing.lifecycle).await?;
                from
            }
            _ => return Err(busy(name)),
        };
        self.drive(name, from, Driver::Request, None).await
    }

    /// SPEC §5.12 pool move: `Moving{inc, A, B}` and its item, then the
    /// holder's `extend`, then `Live(inc)` in `B`.
    async fn move_pool(&self, name: &str, to_pool: Pool) -> Result<Outcome> {
        let observed = self.read(name).await?.ok_or_else(|| unknown(name))?;
        if observed.value.pool != self.pool {
            return Ok(Outcome::Elsewhere { pool: observed.value.pool.to_string() });
        }
        let inc = match &observed.value.state {
            NameState::Moving { inc, to_pool: recorded, .. } if *recorded == to_pool => *inc,
            NameState::Live { inc } if observed.value.pool == to_pool => {
                return Ok(Outcome::Done { name: name.to_owned(), state: Some(NameState::Live { inc: *inc }) });
            }
            NameState::Live { inc } => {
                let inc = *inc;
                self.begin(name, Some(&observed), observed.value.moving(to_pool)?, self.timing.lifecycle).await?;
                inc
            }
            _ => return Err(busy(name)),
        };
        self.drive(name, inc, Driver::Request, None).await
    }

    /// O7: the window a name item's `history_window_secs` asks for, or this
    /// node's `--history-window` when it asks for none.
    fn effective_window(&self, history_window_secs: Option<u64>) -> Duration {
        history_window_secs.map_or(self.history_window, Duration::from_secs)
    }

    /// O7: the window in seconds a request asks for, or this node's default.
    /// Create, fork and `SetHistoryWindow` record it in the name item, so the
    /// item always says what the log holds; only an item written before the
    /// field reads `None`, and takes the default.
    fn resolved_window(&self, history_window_secs: Option<u64>) -> u64 {
        history_window_secs.unwrap_or(self.history_window.as_secs())
    }

    /// O7: `Live(inc) → Live(inc)` with the new window, by CAS on the name
    /// item, then the holder applies it to the log (`Holding::set_history_window`,
    /// idempotent). The request is done only once the log holds the window:
    /// a redirect or a failure leaves the CAS in place, and the caller resends
    /// the request, which writes the same item again (a no-op) and applies.
    async fn set_history_window(&self, name: &str, history_window_secs: Option<u64>) -> Result<Outcome> {
        within_history_limit(history_window_secs)?;
        let history_window_secs = Some(self.resolved_window(history_window_secs));
        let mut attempts = 0;
        let inc = loop {
            attempts += 1;
            if attempts > STEPS {
                return Err(busy(name));
            }
            let observed = self.read(name).await?.ok_or_else(|| unknown(name))?;
            if observed.value.pool != self.pool {
                return Ok(Outcome::Elsewhere { pool: observed.value.pool.to_string() });
            }
            let NameState::Live { inc } = observed.value.state else { return Err(busy(name)) };
            if observed.value.history_window_secs == history_window_secs {
                break inc;
            }
            let next = observed.value.with_history_window(history_window_secs)?;
            match names::transition(self.table.as_ref(), name, Some(&observed), next).await? {
                rtdb_directory::Written::Applied(_) => break inc,
                // Another writer moved the name: re-read, and refuse unless it is still `Live`.
                rtdb_directory::Written::Conflict(_) => continue,
            }
        };
        let window = self.effective_window(history_window_secs);
        match self.holders.activate(inc.into()).await? {
            Activation::Held(holding) => holding.set_history_window(window).await?,
            Activation::Redirect(node) => return Ok(Outcome::Redirect { node }),
            // Nothing serves `inc` any more; nothing is left to apply.
            Activation::Gone => {}
        }
        let state = self.read(name).await?.map(|observed| observed.value.state);
        Ok(Outcome::Done { name: name.to_owned(), state })
    }

    /// SPEC §5.9, read only: resolve the name, then ask its holder. No write,
    /// no intent: a redirect or a failure needs no undo.
    async fn restore_points(&self, name: &str) -> Result<Outcome> {
        let observed = self.read(name).await?.ok_or_else(|| unknown(name))?;
        if observed.value.pool != self.pool {
            return Ok(Outcome::Elsewhere { pool: observed.value.pool.to_string() });
        }
        let NameState::Live { inc } = observed.value.state else { return Err(busy(name)) };
        match self.holders.activate(inc.into()).await? {
            Activation::Held(holding) => {
                let points = holding.restore_points().await?;
                Ok(Outcome::RestorePoints { name: name.to_owned(), inc: inc.into(), points })
            }
            Activation::Redirect(node) => Ok(Outcome::Redirect { node }),
            Activation::Gone => Err(unknown(name)),
        }
    }

    /// SPEC §5.13: a fired lifecycle item resumes from the recorded state.
    async fn fire(&self, name: &str, inc: Option<Incarnation>) -> Result<Outcome> {
        let subject = match inc {
            Some(inc) => inc,
            None => match self.read(name).await? {
                Some(observed) if observed.value.state.is_intent() => match observed.value.state.subject() {
                    Some(inc) => inc,
                    None => return Ok(Outcome::Done { name: name.to_owned(), state: Some(observed.value.state) }),
                },
                observed => return Ok(Outcome::Done { name: name.to_owned(), state: observed.map(|observed| observed.value.state) }),
            },
        };
        self.drive(name, subject, Driver::Deadline, None).await
    }

    /// Runs the plan for the lifecycle item of `subject` until it is done, must
    /// wait, or must run on another node. `genesis` is the one this request
    /// chose, if it chose one.
    async fn drive(&self, name: &str, subject: Incarnation, driver: Driver, genesis: Option<Genesis>) -> Result<Outcome> {
        let key = DueKey::new(self.domain.clone(), subject, DueKind::Lifecycle);
        for _ in 0..STEPS {
            // The item's version is read before the name, so clearing a stale
            // item never deletes one a later intent armed.
            let due = self.table.due(&key, Read::Consistent).await?;
            let observed = self.read(name).await?;
            let seen = self.seen(observed.as_ref(), subject).await;
            let step = plan(observed.as_ref().map(|observed| &observed.value), subject, driver, &seen);
            // A fork child's recorded basis is pinned before its genesis and
            // again before binding: a driver that finds the intent after a crash
            // redoes `fork` with the same `at`. A pin that differs from the
            // record, or a root no longer retained, aborts the create.
            let step = match (step, creating_basis(observed.as_ref())) {
                (step @ (Step::Genesis { .. } | Step::Finish(Finish::Bind)), Some(basis)) => {
                    match self.pin(subject, &basis).await? {
                        Pinned::Pinned => step,
                        Pinned::Redirect(node) => return Ok(Outcome::Redirect { node }),
                        // The genesis is created only after a pin, so a child
                        // whose log exists was pinned before the parent ended.
                        Pinned::ParentGone if step == Step::Finish(Finish::Bind) => step,
                        Pinned::ParentGone | Pinned::Refused => Step::Finish(Finish::Abort),
                    }
                }
                (step, _) => step,
            };
            tracing::debug!(target: "rtdb_multi::lifecycle", name, inc = %subject, ?step, "Lifecycle step");
            // O7: a name goes `Live` only once its database's log holds its
            // history window. The window is a folded fact of the log
            // (`Record::HistoryWindow`), so every later wake and failover keeps
            // it with no table read; it is written here, before `Creating →
            // Live` and `Salvaging → Live(to)`, and by `SetHistoryWindow`.
            // Until the apply succeeds the binding step is retried like any
            // other: a redirect sends the request to the new database's holder.
            if let Step::Finish(finish @ (Finish::Bind | Finish::Salvaged)) = &step
                && let Some(observed) = observed.as_ref()
            {
                let target = match (finish, &observed.value.state) {
                    (Finish::Bind, NameState::Creating { inc, .. }) => Some(*inc),
                    (Finish::Salvaged, NameState::Salvaging { to, .. }) => Some(*to),
                    _ => None,
                };
                if let Some(target) = target {
                    let window = self.effective_window(observed.value.history_window_secs);
                    match self.holders.activate(target.into()).await? {
                        Activation::Held(holding) => holding.set_history_window(window).await?,
                        Activation::Redirect(node) => return Ok(Outcome::Redirect { node }),
                        Activation::Gone => return self.wait(name, &key, driver, Some(observed)).await,
                    }
                }
            }
            match step {
                Step::Genesis { inc } => {
                    let Some(genesis) = genesis.clone().filter(|genesis| incarnation(genesis) == inc) else {
                        return Ok(self.pending(name, observed.as_ref()));
                    };
                    match self.keepers.create(genesis).await {
                        Ok(_) | Err(JournalError::Ended { .. }) => {}
                        Err(error) => return Err(journal(error)),
                    }
                }
                Step::Finish(finish) => {
                    let observed = observed.ok_or_else(|| unknown(name))?;
                    // On a conflict another driver moved the name: re-read and re-plan.
                    if self.finish(name, &observed, finish).await?
                        && matches!(finish, Finish::Bind | Finish::Abort)
                        && let Some(basis) = creating_basis(Some(&observed))
                    {
                        self.close_edge(basis.parent, name).await;
                    }
                }
                Step::End { inc } => {
                    // R5: the precondition is the consistent read just made.
                    if !may_end(observed.as_ref().map(|observed| &observed.value), inc) {
                        return Err(Anomaly::fault("rtdb.multi/lifecycle-end", "The plan named an incarnation the name still serves"));
                    }
                    match self.holders.activate(inc.into()).await? {
                        Activation::Held(holding) => holding.end().await?,
                        Activation::Redirect(node) => return Ok(Outcome::Redirect { node }),
                        Activation::Gone => {
                            if matches!(seen.subject, Log::Unknown | Log::Elsewhere) {
                                return self.wait(name, &key, driver, observed.as_ref()).await;
                            }
                        }
                    }
                }
                Step::Extend { inc, to_pool } => match self.holders.activate(inc.into()).await? {
                    Activation::Held(holding) => holding.extend(self.cell.as_str(), &to_pool).await?,
                    Activation::Redirect(node) => return Ok(Outcome::Redirect { node }),
                    Activation::Gone => return self.wait(name, &key, driver, observed.as_ref()).await,
                },
                Step::Wait => return self.wait(name, &key, driver, observed.as_ref()).await,
                Step::Done => {
                    if let Some(due) = due
                        && driver == Driver::Deadline
                    {
                        let _ = self.table.delete_if(&rtdb_directory::Key::due(key.clone()), rtdb_directory::Condition::Version(due.version)).await?;
                    }
                    return Ok(Outcome::Done { name: name.to_owned(), state: observed.map(|observed| observed.value.state) });
                }
            }
        }
        self.wait(name, &key, driver, self.read(name).await?.as_ref()).await
    }

    /// Applies `finish` to the observed name, clears its lifecycle item and arms
    /// the retired incarnation's `dispose` item, in one conditional batch.
    /// False when another driver moved the name first.
    async fn finish(&self, name: &str, observed: &Versioned<NameItem>, finish: Finish) -> Result<bool> {
        let next = finish.apply(&observed.value)?;
        let then = finish.retires().then(|| next.lineage.last().copied()).flatten().map(|retired| {
            let pool = observed.value.pool.clone();
            (DueKey::new(self.domain.clone(), retired, DueKind::Dispose), DueItem {
                obligation: Obligation::Dispose { pool },
                due_at: now_ms(),
            })
        });
        Ok(match names::finish(self.table.as_ref(), name, &self.domain, observed, next, then).await? {
            Transacted::Applied => true,
            Transacted::Conflict { .. } => false,
        })
    }

    /// Leaves the rest to the lifecycle item. A fired item is moved `retry`
    /// ahead, so the deadlines class fires it again.
    async fn wait(&self, name: &str, key: &DueKey, driver: Driver, observed: Option<&Versioned<NameItem>>) -> Result<Outcome> {
        if driver == Driver::Deadline && observed.is_some_and(|observed| observed.value.state.is_intent()) {
            let item = DueItem { obligation: Obligation::Lifecycle { name: name.to_owned() }, due_at: now_ms() + millis(self.timing.retry) };
            self.table.arm(key, item).await?;
        }
        Ok(self.pending(name, observed))
    }

    fn pending(&self, name: &str, observed: Option<&Versioned<NameItem>>) -> Outcome {
        Outcome::Pending { name: name.to_owned(), state: observed.map(|observed| observed.value.state.clone()) }
    }

    /// Fork step 3: `fork(child, basis.at)` on the parent through its holder,
    /// then the child's `detach` item (SPEC §5.7). Both are idempotent per
    /// child. False when the parent's pin is not the recorded basis; then no
    /// detach is armed.
    async fn fork_child(&self, holding: &dyn Holding, child: Incarnation, basis: &Basis) -> Result<bool> {
        let pinned = holding.fork(child.into(), basis.at).await?;
        if pinned != (basis.at, basis.root) {
            tracing::warn!(target: "rtdb_multi::lifecycle", child = %child, at = basis.at, pinned = pinned.0,
                "The parent pinned another root than the intent recorded");
            return Ok(false);
        }
        let detach = DueItem { obligation: Obligation::Detach { pool: self.pool.clone() }, due_at: now_ms() + millis(self.timing.detach) };
        self.table.arm(&DueKey::new(self.domain.clone(), child, DueKind::Detach), detach).await?;
        Ok(true)
    }

    /// Closes the parent's fork edge to `child` once the fork is settled; a parent held elsewhere or gone keeps it,
    /// and its disposal sweeps it.
    async fn close_edge(&self, parent: Incarnation, child: &str) {
        let closed = match self.holders.activate(parent.into()).await {
            Ok(Activation::Held(holding)) => holding.close_fork_edge(child).await,
            Ok(Activation::Redirect(_) | Activation::Gone) => Ok(()),
            Err(error) => Err(error),
        };
        if let Err(error) = closed {
            tracing::warn!(target: "rtdb_multi::lifecycle", child, code = %error.code, "A settled fork's edge stays open");
        }
    }

    /// Pins a fork child's recorded basis through the parent's holder.
    async fn pin(&self, child: Incarnation, basis: &Basis) -> Result<Pinned> {
        let holding = match self.holders.activate(basis.parent.into()).await? {
            Activation::Held(holding) => holding,
            Activation::Redirect(node) => return Ok(Pinned::Redirect(node)),
            Activation::Gone => return Ok(Pinned::ParentGone),
        };
        Ok(if self.pinned(holding.as_ref(), child, basis).await? { Pinned::Pinned } else { Pinned::Refused })
    }

    /// `fork_child`, with the refusals that mean the recorded basis can never
    /// be pinned answered as false: the root left retention before the pin
    /// (`basis-retired`), the child was pinned at another position
    /// (`fork-conflict`), or the child was already disposed by an abort that
    /// raced this driver (`fork-child-disposed`).
    async fn pinned(&self, holding: &dyn Holding, child: Incarnation, basis: &Basis) -> Result<bool> {
        match self.fork_child(holding, child, basis).await {
            Ok(pinned) => Ok(pinned),
            Err(error)
                if matches!(error.code.as_str(), "rtdb/basis-retired" | "rtdb/fork-conflict" | "rtdb/fork-child-disposed") =>
            {
                tracing::warn!(target: "rtdb_multi::lifecycle", child = %child, code = %error.code, "The recorded basis cannot be pinned");
                Ok(false)
            }
            Err(error) => Err(error),
        }
    }

    /// `names::begin`: the intent and its lifecycle item, due `within`, in one
    /// batch (R7).
    async fn begin(&self, name: &str, observed: Option<&Versioned<NameItem>>, next: NameItem, within: Duration) -> Result<()> {
        let due_at = now_ms() + millis(within);
        match names::begin(self.table.as_ref(), name, &self.domain, observed, next, due_at).await? {
            Transacted::Applied => Ok(()),
            Transacted::Conflict { .. } => Err(Anomaly::new(
                AnomalyCategory::Conflict,
                "rtdb.multi/lifecycle-conflict",
                format!("{name} changed while the request was being made; retry"),
            )),
        }
    }

    async fn read(&self, name: &str) -> Result<Option<Versioned<NameItem>>> {
        self.table.name(name, Read::Consistent).await
    }

    async fn seen(&self, observed: Option<&Versioned<NameItem>>, subject: Incarnation) -> Seen {
        let successor = match observed.map(|observed| &observed.value.state) {
            Some(NameState::Salvaging { from, to, .. }) if *from == subject => self.observe(*to).await,
            _ => Log::Absent,
        };
        Seen { subject: self.observe(subject).await, successor }
    }

    /// `head_lin` of `inc`'s log, as this node's certificate sees it.
    async fn observe(&self, inc: Incarnation) -> Log {
        match self.keepers.log(StreamId(inc.0.as_u128())).head_lin().await {
            Ok(head) if head.ended => Log::Ended,
            Ok(head) => Log::Open { pool: head.writer_scope.pool.to_string() },
            Err(JournalError::NotFound) => Log::Absent,
            Err(JournalError::Ended { .. }) => Log::Ended,
            Err(JournalError::Unauthorized) => Log::Elsewhere,
            Err(_) => Log::Unknown,
        }
    }

    /// The genesis of a new incarnation written and read by `pool`, with the
    /// fork basis `basis` for a fork child. The incarnation id is
    /// its stream id, known before any I/O, and it commits to the basis.
    fn genesis(&self, nonce: u128, pool: &Pool, basis: Option<&Basis>) -> Result<Genesis> {
        let invalid = || Anomaly::incorrect("rtdb.multi/lifecycle-scope", "Invalid cell or pool name");
        let scope = Scope {
            cell: CellId::new(self.cell.as_str()).ok_or_else(invalid)?,
            pool: PoolId::new(pool.as_str()).ok_or_else(invalid)?,
        };
        self.keepers
            .genesis(LogSpec {
                nonce,
                writer_scope: scope.clone(),
                reader_scope: scope,
                quiet_ms: None,
                config: StreamConfig::default(),
                durability: Durability::default(),
                fork: basis.map(fork_basis),
            })
            .map_err(|error| Anomaly::incorrect("rtdb.multi/lifecycle-genesis", error.to_string()))
    }
}

/// What pinning a recorded basis found.
enum Pinned {
    /// The parent pinned the recorded root for the child.
    Pinned,
    /// Another node holds the parent: run the request there.
    Redirect(Option<String>),
    /// The parent pinned another root, or can no longer pin the recorded one.
    Refused,
    /// The parent's log ended or never existed.
    ParentGone,
}

/// The basis of a fork child's `Creating` intent.
fn creating_basis(observed: Option<&Versioned<NameItem>>) -> Option<Basis> {
    match observed.map(|observed| &observed.value.state) {
        Some(NameState::Creating { basis, .. }) => *basis,
        _ => None,
    }
}

/// Where a fork request starts the child.
#[derive(Clone, Copy, Debug)]
enum ForkAt {
    /// The newest retained root at or below a position, or the head's.
    Root(Option<u64>),
    /// The head's root, read as of a parent system time in microseconds.
    AsOf(i64),
}

/// A recorded basis as the child genesis's `ForkBasis` (SPEC §5.7): the
/// parent incarnation's log, the announced position, the root's top-page
/// digest and the parent system time the child reads that root as of.
fn fork_basis(basis: &Basis) -> ForkBasis {
    ForkBasis { parent: StreamId(basis.parent.0.as_u128()), at: Lsn(basis.at), image: basis.root, cap: basis.cap }
}

/// The incarnation a genesis names: its stream id, which covers the nonce
/// and the fork basis.
fn incarnation(genesis: &Genesis) -> Incarnation {
    Incarnation(Uuid::from_u128(genesis.stream_id().0))
}

fn pending(name: &str, observed: &Versioned<NameItem>) -> Outcome {
    Outcome::Pending { name: name.to_owned(), state: Some(observed.value.state.clone()) }
}

fn millis(duration: Duration) -> i64 {
    i64::try_from(duration.as_millis()).unwrap_or(i64::MAX)
}

impl Lifecycle {
    /// Refuses `rtdb.multi/fork-depth` when `parent`, whose item is `item`,
    /// is already `D_fork` fork edges deep.
    fn within_fork_depth(&self, parent: &str, item: &NameItem) -> Result<()> {
        if item.depth < self.fork_depth {
            return Ok(());
        }
        Err(Anomaly::incorrect(
            "rtdb.multi/fork-depth",
            format!(
                "{parent} is {} fork edges from its root, and a fork is refused at depth {} (D_fork)",
                item.depth, self.fork_depth,
            ),
        ))
    }
}

/// O7: refuses `rtdb.multi/history-window` (category incorrect) for a window
/// over 35 days, before any intent is written. The holder's
/// `set_history_window` refuses the same window with the same code.
fn within_history_limit(history_window_secs: Option<u64>) -> Result<()> {
    match history_window_secs {
        Some(secs) if Duration::from_secs(secs) > rtdb_db::MAX_HISTORY_WINDOW => Err(Anomaly::incorrect(
            "rtdb.multi/history-window",
            format!("A database's history window is at most 35 days ({} s); {secs} s was asked", rtdb_db::MAX_HISTORY_WINDOW.as_secs()),
        )),
        _ => Ok(()),
    }
}

/// A restore's `rtdb/basis-retired` refusal (`retained`), its message
/// naming the restorable range and the readable floor (SPEC §5.9). The code,
/// category and context stay the holder's; a failure to read them keeps its
/// message.
async fn basis_retired(holding: &dyn Holding, cut: u64, mut retained: Anomaly) -> Anomaly {
    let Ok(points) = holding.restore_points().await else { return retained };
    let (floor, range) = (points.readable_floor, points.restorable);
    retained.message = Some(format!(
        "Position {cut} is not restorable. Restorable system times now run from {} µs through {} µs; \
         as-of reads reach back to {} µs (history window {} s)",
        range.from_micros, range.through_micros, floor.system_time_micros, floor.history_window_secs,
    ));
    retained
}

fn is_false(value: &bool) -> bool {
    !*value
}

fn unknown(name: &str) -> Anomaly {
    Anomaly::new(AnomalyCategory::NotFound, "rtdb.multi/unknown-name", format!("{name} does not exist"))
}

fn busy(name: &str) -> Anomaly {
    Anomaly::new(AnomalyCategory::Conflict, "rtdb.multi/lifecycle-busy", format!("{name} is not in a state this operation starts from"))
}

fn journal(error: JournalError) -> Anomaly {
    let category = match error {
        JournalError::Unavailable => AnomalyCategory::Unavailable,
        JournalError::Unauthorized => AnomalyCategory::Forbidden,
        JournalError::NotFound => AnomalyCategory::NotFound,
        _ => AnomalyCategory::Conflict,
    };
    Anomaly::new(category, "rtdb.multi/lifecycle-journal", format!("{error:?}"))
}

#[cfg(test)]
mod request_tests {
    use super::Request;

    #[test]
    fn a_restore_at_a_time_and_a_fork_as_of_one_travel_as_the_control_plane_writes_them() {
        let restore: Request = serde_json::from_value(serde_json::json!({"operation": "restore_at", "name": "orders", "as_of": 150})).unwrap();
        assert_eq!(restore, Request::RestoreAt { name: "orders".into(), as_of: 150, keep_undone: false });
        let kept: Request = serde_json::from_value(serde_json::json!({"operation": "restore", "name": "orders", "cut": 9, "keep_undone": true})).unwrap();
        assert_eq!(kept, Request::Restore { name: "orders".into(), cut: 9, keep_undone: true });
        assert!(serde_json::to_value(&restore).unwrap().get("keep_undone").is_none(), "keep_undone is omitted when false");
        let fork: Request = serde_json::from_value(serde_json::json!({"operation": "fork", "parent": "orders", "child": "copy", "at": null, "as_of": 150})).unwrap();
        assert_eq!(fork, Request::Fork { parent: "orders".into(), child: "copy".into(), at: None, as_of: Some(150), history_window_secs: None });
        let old: Request = serde_json::from_value(serde_json::json!({"operation": "fork", "parent": "orders", "child": "copy", "at": 7})).unwrap();
        assert_eq!(old, Request::Fork { parent: "orders".into(), child: "copy".into(), at: Some(7), as_of: None, history_window_secs: None });
    }
}
