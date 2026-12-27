//! Settles the own logs of nodes that ended ([`super::settle_node`] says in which order).
//!
//! Every node of the pool looks at the rows once a minute, and the membership names one of them for each ended node. The
//! name changes every few hours, so a node that can't do the work doesn't keep it. Two that work at once take the log from
//! each other and do no harm. A pool without a node leaves the logs where they are until it has one again.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod ended_nodes_step;

use std::collections::BTreeMap;
use std::convert::Infallible;
use std::sync::Arc;
use std::time::Duration;

use bijection_effects::WallClock;
use rtdb_cell_membership::membership::Membership;
use rtdb_cell_records::records::ControlRecords;
use rtdb_effects::HeldSince;
use rtdb_effects::plan::{drive, lent};
use rtdb_log::PoolLog;
use rtdb_log::ended_node::{Claims, EndedNodeLogs, NodeLog, Standing};
use rtdb_log::served::Revocations;
use rtdb_reclaim_ledger::collection::CollectionRecords;
use rtdb_store::register::{Cell, NodeId, Pool};
use rtdb_unit_store::unit_store::UnitStore;
use rtdb_value::error::{Anomaly, Result, Retry};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::LogkeeperLogs;
use super::settle_node::{Act, Stays, Told, Which, begin};

#[cfg(test)]
mod tests;

const LOOK_EVERY: Duration = Duration::from_secs(60);
/// How long a node has to be seen without a lease. A start writes the row before the node joins its pool, and takes less.
/// A node that comes back later finds its logs ended. It then keeps no claim, and ends itself ([`super::leaving`]).
const GONE_AFTER: Duration = Duration::from_secs(600);
/// How long one step takes at most. Without keepers a log can wait for ever, and nobody knows then whether the step was done.
const STEP_WITHIN: Duration = Duration::from_secs(60);
/// How long the work gets nowhere before an operator is told.
const TOLD_AFTER: Duration = Duration::from_secs(3600);

/// What this node keeps of an ended one between two passes.
struct Ended {
    since: HeldSince,
    /// Opened once, so a pass that only waits rolls no log.
    logs: Option<(EndedNodeLogs, Revocations)>,
    stuck: Option<HeldSince>,
    told: bool,
    /// Reconsider a permanent refusal only under a new assignment or operator decision.
    blocked: Option<Assignment>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct Assignment {
    turn: i64,
    given_up: Option<bool>,
}

/// Active Object: this node's part in settling the logs of ended ones.
pub(crate) struct EndedNodes {
    pub(crate) logs: Arc<LogkeeperLogs>,
    /// The log of the node's own pool, with its keepers.
    pub(crate) own_log: PoolLog,
    pub(crate) store: Arc<UnitStore>,
    pub(crate) records: ControlRecords,
    pub(crate) membership: Arc<Membership>,
    pub(crate) cell: Cell,
    pub(crate) pool: Pool,
    pub(crate) node: NodeId,
    pub(crate) wall: Arc<dyn WallClock>,
    pub(crate) clock: Arc<dyn bijection_effects::Monotonic>,
}

impl EndedNodes {
    /// Looks until `cancellation`. An act that is dropped is done again by a later pass, here or on another node.
    pub(crate) async fn run(self, cancellation: CancellationToken) {
        tokio::select! {
            biased;
            () = cancellation.cancelled() => {}
            () = self.passes() => {}
        }
    }

    async fn passes(&self) {
        let mut seen = BTreeMap::new();
        loop {
            self.clock.sleep(LOOK_EVERY).await;
            if let Err(error) = self.pass(&mut seen).await {
                tracing::warn!(pool = %self.pool, code = %error.code.name, "Could not list the nodes whose own logs are left");
            }
        }
    }

    async fn pass(&self, seen: &mut BTreeMap<String, Ended>) -> Result<()> {
        let nodes = self.records.served_log_nodes(&self.pool).await?;
        seen.retain(|node, _| nodes.iter().any(|listed| listed.as_str() == node));
        for node in nodes.iter().filter(|node| **node != self.node) {
            self.visit(node, seen).await;
        }
        Ok(())
    }

    /// Looks at one other node whose row is there, and works on its logs if it is gone for long enough and this node is named.
    async fn visit(&self, node: &NodeId, seen: &mut BTreeMap<String, Ended>) {
        let now = rtdb_cell_records::timing::wall_millis(self.wall.as_ref());
        // An unread member record shows nothing, so the time starts again.
        if !matches!(self.records.holds_lease(&self.pool, node, now).await, Ok(false)) {
            seen.remove(node.as_str());
            return;
        }
        let ended = seen.entry(node.as_str().to_owned()).or_insert_with(|| Ended {
            since: HeldSince::now(self.clock.as_ref()), logs: None, stuck: None, told: false, blocked: None,
        });
        if !ended_nodes_step::has_lasted(ended.since.elapsed(self.clock.as_ref()).as_nanos(), GONE_AFTER.as_nanos()) {
            return;
        }
        if !self.works_on(node, now) {
            ended.logs = None;
            ended.stuck = None;
            return;
        }
        if self.settled(node, ended, ended_nodes_step::turn_of(now)).await {
            seen.remove(node.as_str());
        }
    }

    /// Whether the membership names this node for the logs of `node`.
    fn works_on(&self, node: &NodeId, now: i64) -> bool {
        let turn = format!("ended-node/{}/{}", node.as_str(), ended_nodes_step::turn_of(now));
        ended_nodes_step::is_named(self.membership.pool(&self.pool).map(|view| view.ranks_first(&self.node, &turn, now)))
    }

    /// Whether the logs of `node` are settled and gone. If not, it notes since when the work gets nowhere.
    async fn settled(&self, node: &NodeId, ended: &mut Ended, turn: i64) -> bool {
        let decision = self.records.node_logs_given_up(&self.cell, &self.pool, node).await;
        let assignment = Assignment { turn, given_up: decision.as_ref().ok().copied() };
        if let Some(blocked) = ended.blocked {
            // An unread decision is no permission to retry a refused act.
            if blocked.turn == turn && (assignment.given_up.is_none() || blocked == assignment) {
                return false;
            }
            ended.blocked = None;
            ended.stuck = None;
            ended.told = false;
        }
        let result = match decision {
            Ok(given_up) => self.settle(node, ended, given_up).await,
            Err(error) => Err(error),
        };
        match result {
            Ok(Ok(())) => {
                tracing::info!(pool = %self.pool, node = %node.as_str(), "The own logs of an ended node are settled and gone");
                return true;
            }
            // Its database still writes the segment. That ends by itself.
            Ok(Err(Stays::Waiting)) => ended.stuck = None,
            Ok(Err(why)) => self.stays(node, ended, &format!("{why:?}")),
            Err(error) if error.retry() == Retry::Never => {
                ended.blocked = Some(assignment);
                ended.logs = None;
                tracing::error!(
                    target: "rtdb::incident", cell = %self.cell, pool = %self.pool, node = %node.as_str(),
                    code = error.code.name, turn, given_up = ?assignment.given_up,
                    "Permanent refusal settling ended node logs. Inspect the retained row before reassignment"
                );
            }
            Err(error) => self.stays(node, ended, error.code.name),
        }
        false
    }

    /// One way through the plan for `node`, which has ended.
    async fn settle(&self, node: &NodeId, ended: &mut Ended, given_up: bool) -> Result<std::result::Result<(), Stays>> {
        if ended.logs.is_none() {
            let logs = self.logs.ended_node_logs(node)?;
            let claims = logs.claims();
            ended.logs = Some((logs, claims));
        }
        let Some((logs, claims)) = &ended.logs else { return Ok(Err(Stays::NotDone)) };
        let plan = lent(begin(given_up), None::<Anomaly>);
        let Ok((end, failure)) = drive(plan, |(act, mut failure)| async move {
            let done = bijection_effects::within(self.clock.as_ref(), STEP_WITHIN, self.carry_out(node, logs, claims, act)).await;
            let told = match done {
                Some(Ok(told)) => told,
                Some(Err(error)) => {
                    tracing::warn!(node = %node.as_str(), ?act, code = error.code.name, "Ended node log step refused");
                    let blocked = error.retry() == Retry::Never;
                    if blocked || failure.is_none() { failure = Some(error); }
                    if blocked { Told::Blocked } else { Told::Not }
                }
                None => {
                    tracing::warn!(node = %node.as_str(), ?act, "No answer to ended node log step");
                    Told::Not
                }
            };
            Ok::<_, Infallible>((told, failure))
        }).await;
        // A permitted give-up can pass a transient miss and still finish the plan.
        match (end, failure) {
            (Err(_), Some(error)) => Err(error),
            (end, _) => Ok(end),
        }
    }

    async fn carry_out(&self, node: &NodeId, logs: &EndedNodeLogs, claims: &Revocations, act: Act) -> Result<Told> {
        Ok(match act {
            Act::Look { log } => found(logs.standing(named(log)).await?),
            Act::Spend { log } => ended_nodes_step::answer(logs.spend(named(log)).await?, Told::Spent, Told::Open),
            Act::Settle => claimed(logs.settle(claims, &self.own_log).await?),
            Act::End { log: Which::Served, given_up } => end_served(node, logs, claims, given_up).await?,
            Act::End { log: Which::Probe, .. } => end_probe(logs).await?,
            Act::Release { log } => self.release(node, logs, log).await?,
            Act::Forget => self.forget(node).await?,
        })
    }

    /// Retires the keys and waits for the pool to settle the keeper journal before forgetting this node.
    async fn release(&self, node: &NodeId, logs: &EndedNodeLogs, log: Which) -> Result<Told> {
        let log = self.own_log.database(Uuid::from_u128(logs.database(named(log)).db.0));
        let ledger = CollectionRecords::new(self.store.as_ref());
        Ok(ended_nodes_step::answer(ledger.release_own_log(&log, log_node(node)?).await?, Told::Released, Told::Not))
    }

    async fn forget(&self, node: &NodeId) -> Result<Told> {
        self.records.forget_served_log(&self.pool, node).await?;
        Ok(Told::Forgotten)
    }

    /// Tells an operator once in this process when the work has got nowhere for [`TOLD_AFTER`].
    fn stays(&self, node: &NodeId, ended: &mut Ended, why: &str) {
        let since = *ended.stuck.get_or_insert_with(|| HeldSince::now(self.clock.as_ref()));
        tracing::warn!(pool = %self.pool, node = %node.as_str(), why, "The own logs of an ended node stay for now");
        if !ended_nodes_step::tells_operator(ended.told, since.elapsed(self.clock.as_ref()).as_nanos(), TOLD_AFTER.as_nanos()) {
            return;
        }
        ended.told = true;
        let open = ended.logs.as_ref().map(|(_, claims)| claims.open_databases()).unwrap_or_default();
        tracing::error!(
            target: "rtdb::incident", cell = %self.cell, pool = %self.pool, node = %node.as_str(), databases = ?open, why,
            "The own logs of an ended node can't be settled, so reads that a declared loss took back may stay untold for these databases. If the keepers of the logs or the history of a database are gone for good, record it with rtdb ended-node-logs",
        );
    }
}

fn found(standing: Standing) -> Told {
    match standing {
        Standing::Unborn => Told::Unborn,
        Standing::Open => Told::Open,
        Standing::Ended => Told::Ended,
        Standing::Spent => Told::Spent,
    }
}

fn claimed(claims: Claims) -> Told {
    match claims {
        Claims::Settled => Told::Settled,
        Claims::Waiting => Told::Waiting,
        Claims::Undecided => Told::Undecided,
    }
}

async fn end_served(node: &NodeId, logs: &EndedNodeLogs, claims: &Revocations, given_up: bool) -> Result<Told> {
    if given_up {
        let open = claims.open_databases();
        tracing::warn!(node = %node.as_str(), databases = ?open, "An operator gave up what the served log of an ended node still held");
    }
    Ok(ended_nodes_step::answer(logs.end_served(claims, given_up).await?, Told::Ended, Told::Not))
}

async fn end_probe(logs: &EndedNodeLogs) -> Result<Told> {
    logs.end_probe().await?;
    Ok(Told::Ended)
}

fn named(log: Which) -> NodeLog {
    match log {
        Which::Served => NodeLog::Served,
        Which::Probe => NodeLog::Probe,
    }
}

/// The node as the logs name it.
pub(super) fn log_node(node: &NodeId) -> Result<logkeeper_contract::NodeId> {
    Uuid::try_parse(node.as_str()).map(|id| logkeeper_contract::NodeId(id.as_u128()))
        .map_err(|_| Anomaly::from_code(rtdb_cell_records::errors::POOL, "A row names a node whose ID is no UUID"))
}
