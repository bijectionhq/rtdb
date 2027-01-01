//! Settles the served logs of nodes that ended ([`super::settle_node`] says in which order).
//!
//! Every node of the pool looks at the rows once a minute, and the membership names one of them for each ended node. The
//! name changes every few hours, so a node that can't do the work doesn't keep it. Two that work at once take the log from
//! each other and do no harm. A pool without a node leaves the logs where they are until it has one again.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod ended_nodes_step;
use ended_nodes_step::Visit;

use std::collections::BTreeMap;
use std::convert::Infallible;
use std::sync::Arc;
use std::time::Duration;

use bijection_effects::WallClock;
use rtdb_cell_membership::membership::Membership;
use rtdb_cell_registers::records::ControlRecords;
use rtdb_effects::HeldSince;
use rtdb_effects::plan::{drive, lent};
use rtdb_log::{MutationError, State, StorageRefusal, root_digest};
use rtdb_served::served::Revocations;
use rtdb_register_schema::register::{Cell, NodeId, Pool};
use rtdb_value::error::{Anomaly, Result, Retry};
use tokio_util::sync::CancellationToken;

use super::PoolCustody;
use super::settle_node::{Act, Journal, Stays, Told, begin, claims_told, looked};

/// The birth root that spends an id: the journal that it names never serves.
const SPENT: &[u8] = b"rtdb/served/spent/v1";
const LOOK_EVERY: Duration = Duration::from_secs(60);
/// How long a node has to be seen without a lease. A start writes the row before the node joins its pool, and takes less.
/// A node that comes back later finds its log ended. It then keeps no claim, and ends itself ([`super::leaving`]).
const GONE_AFTER: Duration = Duration::from_secs(600);
/// How long one step takes at most. Without keepers a log can wait for ever, and nobody knows then whether the step was done.
const STEP_WITHIN: Duration = Duration::from_secs(60);
/// How long the work gets nowhere before an operator is told.
const TOLD_AFTER: Duration = Duration::from_secs(3600);

/// What this node keeps of an ended one between two passes.
struct Ended {
    since: HeldSince,
    /// Opened once, so a pass that only waits rolls no log.
    logs: Option<Revocations>,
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

impl Ended {
    fn accepts_assignment(&mut self, assignment: Assignment) -> bool {
        let Some(blocked) = self.blocked else { return true; };
        if ended_nodes_step::remains_blocked(blocked.turn, blocked.given_up, assignment.turn, assignment.given_up) {
            return false;
        }
        self.blocked = None;
        self.stuck = None;
        self.told = false;
        true
    }
}

/// Active Object: this node's part in settling the logs of ended ones.
pub struct EndedNodes {
    pub logs: Arc<PoolCustody>,
    pub records: ControlRecords,
    pub membership: Arc<Membership>,
    pub cell: Cell,
    pub pool: Pool,
    pub node: NodeId,
    pub wall: Arc<dyn WallClock>,
    pub clock: Arc<dyn bijection_effects::Monotonic>,
}

impl EndedNodes {
    /// Looks until `cancellation`. An act that is dropped is done again by a later pass, here or on another node.
    pub async fn run(self, cancellation: CancellationToken) {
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
                tracing::warn!(pool = %self.pool, code = error.code.name, "Could not list the nodes whose served logs are left");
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
        let now = rtdb_cell_registers::timing::wall_millis(self.wall.as_ref());
        if !ended_nodes_step::lease_ended(&self.records.holds_lease(&self.pool, node, now).await) {
            seen.remove(node.as_str());
            return;
        }
        let ended = seen.entry(node.as_str().to_owned()).or_insert_with(|| Ended {
            since: HeldSince::now(self.clock.as_ref()), logs: None, stuck: None, told: false, blocked: None,
        });
        if self.tend(node, ended, now).await {
            seen.remove(node.as_str());
        }
    }

    /// Takes this node's turn at the logs of `node`. Whether they are settled and gone.
    async fn tend(&self, node: &NodeId, ended: &mut Ended, now: i64) -> bool {
        let gone = ended.since.elapsed(self.clock.as_ref()).as_nanos();
        match ended_nodes_step::visit_step(gone, GONE_AFTER.as_nanos(), self.works_on(node, now)) {
            Visit::Wait => false,
            Visit::Yield => {
                ended.logs = None;
                ended.stuck = None;
                false
            }
            Visit::Work => self.settled(node, ended, ended_nodes_step::turn_of(now)).await,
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
        let assignment = Assignment { turn, given_up: ended_nodes_step::assignment_step(&decision) };
        if !ended.accepts_assignment(assignment) { return false; }
        let result = match decision {
            Ok(given_up) => self.settle(node, ended, given_up).await,
            Err(error) => Err(error),
        };
        self.note_outcome(node, ended, assignment, result)
    }

    fn note_outcome(
        &self, node: &NodeId, ended: &mut Ended, assignment: Assignment, result: Result<std::result::Result<(), Stays>>,
    ) -> bool {
        match result {
            Ok(end) => self.note_end(node, ended, end),
            Err(error) => {
                self.note_refusal(node, ended, assignment, &error);
                false
            }
        }
    }

    fn note_end(&self, node: &NodeId, ended: &mut Ended, end: std::result::Result<(), Stays>) -> bool {
        match end {
            Ok(()) => {
                tracing::info!(pool = %self.pool, node = %node.as_str(), "The served log of an ended node is settled and gone");
                return true;
            }
            // Its database still writes the segment. That ends by itself.
            Err(Stays::Waiting) => ended.stuck = None,
            Err(why) => self.stays(node, ended, &format!("{why:?}")),
        }
        false
    }

    fn note_refusal(&self, node: &NodeId, ended: &mut Ended, assignment: Assignment, error: &Anomaly) {
        if error.retry() != Retry::Never {
            return self.stays(node, ended, error.code.name);
        }
        ended.blocked = Some(assignment);
        ended.logs = None;
        tracing::error!(
            target: "rtdb::incident", cell = %self.cell, pool = %self.pool, node = %node.as_str(),
            code = error.code.name, turn = assignment.turn, given_up = ?assignment.given_up,
            "Permanent refusal settling ended node logs. Inspect the retained row before reassignment"
        );
    }

    /// One way through the plan for `node`, which has ended.
    async fn settle(&self, node: &NodeId, ended: &mut Ended, given_up: bool) -> Result<std::result::Result<(), Stays>> {
        if ended.logs.is_none() {
            ended.logs = Some(self.logs.journal(node)?);
        }
        let Some(claims) = &ended.logs else { return Ok(Err(Stays::NotDone)) };
        let plan = lent(begin(given_up), None::<Anomaly>);
        let Ok((end, failure)) = drive(plan, |(act, failure)| async move {
            let done = bijection_effects::within(self.clock.as_ref(), STEP_WITHIN, self.carry_out(node, claims, act)).await;
            Ok::<_, Infallible>(step_told(node, act, done, failure))
        }).await;
        ended_nodes_step::settled(end, failure)
    }

    async fn carry_out(&self, node: &NodeId, claims: &Revocations, act: Act) -> Result<Told> {
        let db = rtdb_storage_encoding::coord::DatabaseId(claims.database().into_bytes());
        Ok(match act {
            Act::Look => self.look(db).await?,
            Act::Spend => self.spend(db).await?,
            Act::Settle => settle_claims(claims).await?,
            Act::Retire => { self.logs.admin().retire_log(db).await.map_err(MutationError::anomaly)?; Told::Released }
            Act::Forget => self.forget(node).await?,
        })
    }

    async fn look(&self, db: rtdb_storage_encoding::coord::DatabaseId) -> Result<Told> {
        let journal = journal_of(self.logs.own.log.state(db).await.map_err(StorageRefusal::anomaly)?.as_ref());
        let spent = journal == Journal::Standing && self.is_spent(db).await?;
        looked(journal, spent).ok_or_else(|| StorageRefusal::IntegrityFault.anomaly())
    }

    /// Whether a journal that stands was born only to spend its id.
    async fn is_spent(&self, db: rtdb_storage_encoding::coord::DatabaseId) -> Result<bool> {
        let root = self.logs.own.log.durable_root(db).await.map_err(StorageRefusal::anomaly)?;
        Ok(root.is_some_and(|root| root.matches(SPENT)))
    }

    /// Takes the id of a journal that is not there. A delayed creation can then never turn it into a served one.
    async fn spend(&self, db: rtdb_storage_encoding::coord::DatabaseId) -> Result<Told> {
        match self.logs.own.log.birth(db, root_digest(SPENT)).await {
            Ok(()) => Ok(Told::Closed),
            Err(MutationError::Refused(StorageRefusal::AlreadyExists)) => Ok(Told::Not),
            Err(error) => Err(error.anomaly()),
        }
    }

    async fn forget(&self, node: &NodeId) -> Result<Told> {
        self.records.forget_served_log(&self.pool, node).await?;
        Ok(Told::Forgotten)
    }

    /// Tells an operator once in this process when the work has got nowhere for [`TOLD_AFTER`].
    fn stays(&self, node: &NodeId, ended: &mut Ended, why: &str) {
        let since = *ended.stuck.get_or_insert_with(|| HeldSince::now(self.clock.as_ref()));
        tracing::warn!(pool = %self.pool, node = %node.as_str(), why, "The served log of an ended node stays for now");
        if !ended_nodes_step::tells_operator(ended.told, since.elapsed(self.clock.as_ref()).as_nanos(), TOLD_AFTER.as_nanos()) {
            return;
        }
        ended.told = true;
        let open = ended.logs.as_ref().map(Revocations::open_databases).unwrap_or_default();
        tracing::error!(
            target: "rtdb::incident", cell = %self.cell, pool = %self.pool, node = %node.as_str(), databases = ?open, why,
            "The served log of an ended node can't be settled, so reads that a declared loss took back may stay untold for these databases. If the keepers of the logs or the history of a database are gone for good, record it with rtdb ended-node-logs",
        );
    }
}

fn journal_of(state: Option<&State>) -> Journal {
    match state {
        None => Journal::Unborn,
        Some(State::Closed { .. }) => Journal::Closed,
        Some(State::Lost { .. }) => Journal::Lost,
        Some(State::Writing(_) | State::Parked { .. }) => Journal::Standing,
    }
}

async fn settle_claims(claims: &Revocations) -> Result<Told> {
    claims.open().await?;
    claims.settle_owed().await?;
    Ok(claims_told(claims.open_databases().len()))
}

/// What the plan is told of one act, and the failure that the pass keeps. `done` is `None` for an act without an answer in time.
fn step_told(node: &NodeId, act: Act, done: Option<Result<Told>>, failure: Option<Anomaly>) -> (Told, Option<Anomaly>) {
    match done {
        Some(Ok(told)) => (told, failure),
        Some(Err(error)) => {
            tracing::warn!(node = %node.as_str(), ?act, code = error.code.name, "Ended node log step refused");
            let blocked = error.retry() == Retry::Never;
            (ended_nodes_step::answer(blocked, Told::Blocked, Told::Not), Some(ended_nodes_step::remember(failure, error, blocked)))
        }
        None => {
            tracing::warn!(node = %node.as_str(), ?act, "No answer to ended node log step");
            (Told::Not, failure)
        }
    }
}
