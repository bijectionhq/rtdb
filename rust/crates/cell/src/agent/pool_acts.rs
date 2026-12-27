#[path = "pool_acts_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod pool_acts_step;
use pool_acts_step as step;

use std::sync::{Arc, OnceLock, Weak};

use async_trait::async_trait;
use bijection_effects::WallClock;
use rtdb_identity::NodeIdentity;
use rtdb_store::register::{Cell, Db, Pool};
use rtdb_value::error::{Anomaly, Result};

use crate::decide::Place;
use rtdb_cell_membership::dispatch::DispatchBudget;
use crate::lifecycle::dispatch_unavailable;
use crate::lifecycle::acts::LifecycleActs;
use crate::lifecycle::desk::{ActDispatcher, LifecycleAct, LifecycleRead, LifecycleReadAnswer};
use crate::peer::{Answer, Dialer, Request};
use rtdb_cell_registers::records::LifecycleOutcome;

use super::NodePresence;
use rtdb_cell_membership::membership::WriterPeer;
use logkeeper_contract::KeyDigest;
use step::{Reply, Sent};

struct LocalPool {
    acts: Weak<LifecycleActs>,
    presence: Weak<NodePresence>,
}

impl LocalPool {
    fn open(&self, pool: &Pool) -> Result<(Arc<LifecycleActs>, Arc<NodePresence>)> {
        let acts = self.acts.upgrade().ok_or_else(no_node)?;
        let presence = self.presence.upgrade().ok_or_else(no_node)?;
        step::local_pair(acts.pool() == pool, acts, presence).ok_or_else(|| {
            Anomaly::from_code(rtdb_cell_registers::errors::CONTROL_POOL, format!("This node cannot act in {pool}"))
        })
    }
}

fn no_node() -> Anomaly {
    Anomaly::from_code(rtdb_cell_registers::errors::NO_NODE, "The pool node is not serving yet")
}

/// The refusal of a step of a birth: only the control process reserves one.
fn only_control() -> Anomaly {
    Anomaly::from_code(rtdb_cell_registers::errors::CONTROL_POOL, "Create is admitted by Control")
}

/// Dispatches lifecycle acts and reads locally on this pool node and forwards writer-held requests
/// to the holding peer within the same pool.
pub struct PoolActs {
    local: OnceLock<LocalPool>,
    dialer: Dialer,
}

impl PoolActs {
    pub fn new(network: Arc<dyn rtdb_net::Network>, identity: &NodeIdentity, wall: Arc<dyn WallClock>) -> Result<Self> {
        Ok(Self {
            local: OnceLock::new(),
            dialer: Dialer::new(network, identity.clone(), rtdb_cell_registers::timing::ACT_TIMEOUT, wall)?,
        })
    }

    pub(super) fn install(&self, acts: &Arc<LifecycleActs>, presence: &Arc<NodePresence>) {
        let _ = self.local.set(LocalPool {
            acts: Arc::downgrade(acts),
            presence: Arc::downgrade(presence),
        });
    }

    fn local(&self, pool: &Pool) -> Result<(Arc<LifecycleActs>, Arc<NodePresence>)> {
        self.local.get().ok_or_else(no_node)?.open(pool)
    }
}

fn peer_reply(answer: Answer) -> Reply<LifecycleOutcome, LifecycleReadAnswer, Anomaly> {
    match answer {
        Answer::Acted(outcome) => Reply::Acted(outcome),
        Answer::Read(answer) => Reply::Read(answer),
        Answer::Refused(error) => Reply::Refused(error),
        _ => Reply::Other,
    }
}

async fn writer(acts: &LifecycleActs, db: Db, budget: &DispatchBudget) -> Result<Option<KeyDigest>> {
    let head = budget.run(acts.locate(db)).await.ok_or_else(dispatch_unavailable)??;
    Ok(match head {
        Some((_, Place::Writer(key))) => Some(key),
        _ => None,
    })
}

async fn member_at(
    presence: &NodePresence, cell: &Cell, writer: KeyDigest, budget: &DispatchBudget,
) -> Result<WriterPeer> {
    let peer = presence.writer_peer(cell, writer, budget).await;
    let expired = peer.is_none() && budget.expired();
    match step::resolve(peer, expired) {
        Ok(member) => Ok(member),
        Err(step::Missing::Expired) => Err(dispatch_unavailable()),
        Err(step::Missing::Unlisted) => Err(Anomaly::from_code(
            rtdb_cell_registers::errors::WRITER_UNLISTED, "The writing member has no address",
        )),
    }
}

impl PoolActs {
    /// Sends `act` once to the node that the head names as the writer of `db`.
    async fn send_to_writer(
        &self, db: Db, act: &LifecycleAct, acts: &LifecycleActs, presence: &NodePresence, budget: &DispatchBudget,
    ) -> Result<Sent<LifecycleOutcome, Anomaly>> {
        let cell = Cell::new(self.dialer.identity().scope().cell.as_str());
        let Some(writer) = writer(acts, db, budget).await? else { return Ok(Sent::NoWriter); };
        let member = member_at(presence, &cell, writer, budget).await?;
        let answer = self.dialer.request_writer_peer(&member, &Request::Act(act.clone()), budget).await?;
        let reply = peer_reply(answer);
        let not_here = matches!(&reply, Reply::Refused(error) if error.is_not_here());
        step::act_answer(reply, not_here).ok_or_else(|| {
            Anomaly::from_code(rtdb_cell_registers::errors::ACT_ANSWER, "A node answered a lifecycle act with something else")
        })?
    }

    /// Each node marks its own doubt, and no later one takes it back.
    async fn forward_act(
        &self, db: Db, act: &LifecycleAct, (acts, presence): (&LifecycleActs, &NodePresence),
        budget: &DispatchBudget, mut end: Anomaly,
    ) -> Result<LifecycleOutcome> {
        let attempts = step::writer_attempts();
        for _ in 0..attempts {
            let sent = self.send_to_writer(db, act, acts, presence, budget).await;
            match step::forwarded(end, sent) {
                step::Forward::Done(answer) => return answer,
                step::Forward::Refused { prior, cause, again } => {
                    end = prior.then(cause);
                    if !again { break; }
                }
            }
        }
        Err(end)
    }

    async fn read_at_writer(
        &self, read: LifecycleRead, writer: KeyDigest, presence: &NodePresence, budget: &DispatchBudget,
    ) -> Result<LifecycleReadAnswer> {
        let cell = Cell::new(self.dialer.identity().scope().cell.as_str());
        let member = member_at(presence, &cell, writer, budget).await?;
        let answer = self.dialer.request_writer_peer(&member, &Request::Read(read), budget).await?;
        step::read_answer(peer_reply(answer)).ok_or_else(|| {
            Anomaly::from_code(rtdb_cell_registers::errors::READ_ANSWER, "A node answered a lifecycle read with something else")
        })?
    }
}

#[async_trait]
impl ActDispatcher for PoolActs {
    async fn dispatch(&self, pool: &Pool, act: LifecycleAct, budget: &DispatchBudget) -> Result<LifecycleOutcome> {
        if matches!(&act, LifecycleAct::Create { .. }) {
            return Err(only_control());
        }
        if budget.expired() { return Err(dispatch_unavailable()); }
        let (acts, presence) = self.local(pool)?;
        match acts.act_within(act.clone(), Some(budget)).await {
            Ok(outcome) => Ok(outcome),
            Err(error) => {
                let Some(db) = step::forward_target(error.is_not_here(), act.follows_pool_writer(), act.db()) else {
                    return Err(error);
                };
                self.forward_act(db, &act, (&acts, &presence), budget, error).await
            }
        }
    }

    async fn read(&self, pool: &Pool, read: LifecycleRead, budget: &DispatchBudget) -> Result<LifecycleReadAnswer> {
        let (acts, presence) = self.local(pool)?;
        match acts.read_for_caller(read.clone(), budget).await {
            Ok(answer) => Ok(answer),
            Err(error) => {
                let db = step::read_target(error.is_not_here(), read.db().copied());
                let Some(db) = db else { return Err(error); };
                let key = step::read_writer(writer(&acts, db, budget).await?, error)?;
                self.read_at_writer(read, key, &presence, budget).await
            }
        }
    }
    async fn arm_birth(&self, _: &Pool, _: Db, _: &DispatchBudget) -> Result<()> { Err(only_control()) }

    async fn ended_unborn(&self, _: &Pool, _: Db) -> Result<bool> { Err(only_control()) }
}
