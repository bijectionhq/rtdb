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

use std::{sync::Arc, time::Duration};

use rtdb_directory::{
    Cell, Domain, DueItem, DueKey, DueKind, Incarnation, LossEvidence, NameItem, NameState, Obligation, Pool, Read,
    Table, Transacted, Versioned, names, now_ms,
};
use rtdb_journal_logkeeper::{
    CellId, Durability, Genesis, JournalError, Keepers, LogSpec, PoolId, Scope, StreamConfig, StreamId,
};
use rtdb_lineage::{
    Digest, Driver, Inc, Log, Seen, Step, fresh_nonce, may_end, plan, restore_nonce, validate_deployment_name,
};
use rtdb_types::{Anomaly, AnomalyCategory, Result};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::port::{Activation, Holders, Holding};

/// Steps one drive takes before it leaves the rest to the due item. Every
/// operation finishes in fewer; the bound stops a livelock under contention.
const STEPS: usize = 16;

/// Lifecycle requests. They arrive over the peer channel, authorized by the
/// sender's certificate role and cell (`install.rs`); none carries a token.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(tag = "operation", rename_all = "snake_case", deny_unknown_fields)]
pub enum Request {
    /// SPEC §5.7: a new name with an empty genesis in `pool`, or in the
    /// receiving node's pool.
    Create { name: String, pool: Option<String> },
    /// SPEC §5.7: a new name `child`, forked from `parent` at the `Announce` at
    /// `at`, or at the head. The child is placed in the parent's pool.
    Fork { parent: String, child: String, at: Option<u64> },
    /// SPEC §5.8.
    Drop { name: String },
    /// SPEC §5.9: replace the incarnation by a fork of itself at the retained
    /// root at `cut`.
    Restore { name: String, cut: u64 },
    /// SPEC §5.9, declared-loss salvage, an owner step: the incarnation lost
    /// its majority, and the owner's salvage built `to` from the archive cut
    /// `cut`, with a `Lineage` record of digest `lineage` in its genesis.
    Salvage { name: String, to: Inc, cut: u64, lineage: Digest },
    /// SPEC §5.12: move the writer scope to `to_pool`, in the same storage domain.
    Move { name: String, to_pool: String },
    /// SPEC §5.13: the deadlines class fires `due#…#<inc>#lifecycle` for
    /// `name`. Without `inc`, the subject of the name's intent.
    Fire { name: String, inc: Option<Inc> },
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

/// The lifecycle handler of one node of `pool`, in `cell` and storage `domain`.
pub struct Lifecycle {
    table: Arc<dyn Table>,
    keepers: Keepers,
    holders: Arc<dyn Holders>,
    domain: Domain,
    cell: Cell,
    pool: Pool,
    timing: Timing,
}

impl Lifecycle {
    pub fn new(table: Arc<dyn Table>, keepers: Keepers, holders: Arc<dyn Holders>, domain: Domain, timing: Timing) -> Self {
        let cell = Cell::new(keepers.scope().cell.as_str());
        let pool = Pool::new(keepers.scope().pool.as_str());
        Self { table, keepers, holders, domain, cell, pool, timing }
    }

    pub fn cell(&self) -> &Cell {
        &self.cell
    }

    pub async fn handle(&self, request: Request) -> Result<Outcome> {
        match request {
            Request::Create { name, pool } => self.create(&name, pool.map_or_else(|| self.pool.clone(), Pool::new)).await,
            Request::Fork { parent, child, at } => self.fork(&parent, &child, at).await,
            Request::Drop { name } => self.drop_name(&name).await,
            Request::Restore { name, cut } => self.restore(&name, cut).await,
            Request::Salvage { name, to, cut, lineage } => self.salvage(&name, to.into(), cut, LossEvidence { lineage }).await,
            Request::Move { name, to_pool } => self.move_pool(&name, Pool::new(to_pool)).await,
            Request::Fire { name, inc } => self.fire(&name, inc.map(Incarnation::from)).await,
        }
    }

    /// SPEC §5.7 create: `Creating(inc)` and its item, then genesis, then `Live`.
    async fn create(&self, name: &str, pool: Pool) -> Result<Outcome> {
        validate_deployment_name(name)?;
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
        let genesis = self.genesis(fresh_nonce(), &pool)?;
        let inc = incarnation(&genesis);
        self.begin(name, observed.as_ref(), NameItem::creating(observed.as_ref().map(|observed| &observed.value), inc, pool, self.cell.clone())?)
            .await?;
        self.drive(name, inc, Driver::Request, Some(genesis)).await
    }

    /// SPEC §5.7 fork: the parent's holder ensures the root and appends `Fork`,
    /// then the child is created as a name in the parent's pool.
    async fn fork(&self, parent: &str, child: &str, at: Option<u64>) -> Result<Outcome> {
        validate_deployment_name(child)?;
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
        // Step 1 and 2 before the intent: a basis-retired refusal or a holder
        // elsewhere leaves nothing to undo.
        let holding = match self.holders.activate(parent_inc.into()).await? {
            Activation::Held(holding) => holding,
            Activation::Redirect(node) => return Ok(Outcome::Redirect { node }),
            Activation::Gone => return Err(unknown(parent)),
        };
        let (at, _root) = holding.retained_root(at).await?;
        let genesis = self.genesis(fresh_nonce(), &self.pool)?;
        let inc = incarnation(&genesis);
        let next = NameItem::creating(observed.as_ref().map(|observed| &observed.value), inc, self.pool.clone(), self.cell.clone())?;
        self.begin(child, observed.as_ref(), next).await?;
        // Step 3: `Fork{child, at}` on the parent, and the child's detach.
        self.fork_child(holding.as_ref(), inc, at).await?;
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
                self.begin(name, Some(&observed), observed.value.dropping()?).await?;
                inc
            }
            NameState::Dropped => return Ok(Outcome::Done { name: name.to_owned(), state: Some(NameState::Dropped) }),
            _ => return Err(busy(name)),
        };
        self.drive(name, inc, Driver::Request, None).await
    }

    /// SPEC §5.9 restore: step 0 through the holder, then `Restoring{from, to,
    /// cut}` with `to` fixed by the intent, then the fork, the successor's
    /// genesis, `end` on `from` and `Live(to)`.
    async fn restore(&self, name: &str, cut: u64) -> Result<Outcome> {
        let observed = self.read(name).await?.ok_or_else(|| unknown(name))?;
        if observed.value.pool != self.pool {
            return Ok(Outcome::Elsewhere { pool: observed.value.pool.to_string() });
        }
        let from = match observed.value.state {
            NameState::Restoring { from, cut: recorded, lost: None, .. } if recorded == cut => from,
            NameState::Live { inc: from } => {
                // Step 0: refuse `basis-retired` before any write.
                match self.holders.activate(from.into()).await? {
                    Activation::Held(holding) => {
                        holding.retained_root(Some(cut)).await?;
                    }
                    Activation::Redirect(node) => return Ok(Outcome::Redirect { node }),
                    Activation::Gone => return Err(unknown(name)),
                }
                let to = incarnation(&self.genesis(restore_nonce(from, cut), &observed.value.pool)?);
                self.begin(name, Some(&observed), observed.value.restoring(to, cut, None)?).await?;
                from
            }
            _ => return Err(busy(name)),
        };
        self.drive(name, from, Driver::Request, None).await
    }

    /// SPEC §5.9 declared-loss salvage: the same state with `lost`, whose
    /// precondition is the salvaged successor's log.
    async fn salvage(&self, name: &str, to: Incarnation, cut: u64, lost: LossEvidence) -> Result<Outcome> {
        let observed = self.read(name).await?.ok_or_else(|| unknown(name))?;
        if observed.value.pool != self.pool {
            return Ok(Outcome::Elsewhere { pool: observed.value.pool.to_string() });
        }
        let from = match &observed.value.state {
            NameState::Restoring { from, to: recorded, lost: Some(_), .. } if *recorded == to => *from,
            NameState::Live { inc: from } => {
                let from = *from;
                if !matches!(self.observe(to).await, Log::Open { .. }) {
                    return Err(Anomaly::incorrect(
                        "rtdb.multi/salvage-successor",
                        "The salvaged incarnation's log does not exist in this pool",
                    ));
                }
                self.begin(name, Some(&observed), observed.value.restoring(to, cut, Some(lost))?).await?;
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
                self.begin(name, Some(&observed), observed.value.moving(to_pool)?).await?;
                inc
            }
            _ => return Err(busy(name)),
        };
        self.drive(name, inc, Driver::Request, None).await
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
            tracing::debug!(target: "rtdb_multi::lifecycle", name, inc = %subject, ?step, "Lifecycle step");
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
                Step::Successor { from, to, cut } => {
                    let holding = match self.holders.activate(from.into()).await? {
                        Activation::Held(holding) => holding,
                        Activation::Redirect(node) => return Ok(Outcome::Redirect { node }),
                        Activation::Gone => return self.wait(name, &key, driver, observed.as_ref()).await,
                    };
                    let item = &observed.as_ref().ok_or_else(|| unknown(name))?.value;
                    let genesis = self.genesis(restore_nonce(from, cut), &item.pool)?;
                    if incarnation(&genesis) != to {
                        return Err(Anomaly::fault(
                            "rtdb.multi/restore-successor",
                            "The restore's successor is not the genesis its intent determines",
                        ));
                    }
                    holding.retained_root(Some(cut)).await?;
                    self.fork_child(holding.as_ref(), to, cut).await?;
                    match self.keepers.create(genesis).await {
                        Ok(_) | Err(JournalError::Ended { .. }) => {}
                        Err(error) => return Err(journal(error)),
                    }
                }
                Step::Finish(finish) => {
                    let observed = observed.ok_or_else(|| unknown(name))?;
                    let next = finish.apply(&observed.value)?;
                    let then = finish.retires().then(|| next.lineage.last().copied()).flatten().map(|retired| {
                        let pool = observed.value.pool.clone();
                        (DueKey::new(self.domain.clone(), retired, DueKind::Dispose), DueItem {
                            obligation: Obligation::Dispose { pool },
                            due_at: now_ms(),
                        })
                    });
                    match names::finish(self.table.as_ref(), name, &self.domain, &observed, next, then).await? {
                        Transacted::Applied => {}
                        // Another driver moved the name: re-read and re-plan.
                        Transacted::Conflict { .. } => continue,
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

    /// Fork step 3: `Fork{child, at}` on the parent through its holder, then the
    /// child's `detach` item (SPEC §5.7). Both are idempotent per child.
    async fn fork_child(&self, holding: &dyn Holding, child: Incarnation, at: u64) -> Result<()> {
        holding.fork(child.into(), at).await?;
        let detach = DueItem { obligation: Obligation::Detach { pool: self.pool.clone() }, due_at: now_ms() + millis(self.timing.detach) };
        self.table.arm(&DueKey::new(self.domain.clone(), child, DueKind::Detach), detach).await?;
        Ok(())
    }

    /// `names::begin`: the intent and its lifecycle item in one batch (R7).
    async fn begin(&self, name: &str, observed: Option<&Versioned<NameItem>>, next: NameItem) -> Result<()> {
        let due_at = now_ms() + millis(self.timing.lifecycle);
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
            Some(NameState::Restoring { from, to, .. }) if *from == subject => self.observe(*to).await,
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

    /// The genesis of a new incarnation written and read by `pool`. The
    /// incarnation id is its stream id, known before any I/O.
    fn genesis(&self, nonce: u128, pool: &Pool) -> Result<Genesis> {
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
            })
            .map_err(|error| Anomaly::incorrect("rtdb.multi/lifecycle-genesis", error.to_string()))
    }
}

fn incarnation(genesis: &Genesis) -> Incarnation {
    Incarnation(Uuid::from_u128(genesis.stream_id().0))
}

fn pending(name: &str, observed: &Versioned<NameItem>) -> Outcome {
    Outcome::Pending { name: name.to_owned(), state: Some(observed.value.state.clone()) }
}

fn millis(duration: Duration) -> i64 {
    i64::try_from(duration.as_millis()).unwrap_or(i64::MAX)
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
