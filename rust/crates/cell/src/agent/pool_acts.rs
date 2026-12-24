use std::sync::{Arc, OnceLock, Weak};

use async_trait::async_trait;
use logkeeper_contract::effects::WallClock;
use rtdb_identity::NodeIdentity;
use rtdb_store::register::{Cell, Db, Pool};
use rtdb_value::error::{Anomaly, Result};

use crate::decide::Place;
use rtdb_cell_membership::dispatch::DispatchBudget;
use crate::lifecycle::dispatch_unavailable;
use crate::lifecycle::acts::LifecycleActs;
use crate::lifecycle::desk::{ActDispatcher, LifecycleAct, LifecycleRead, LifecycleReadAnswer};
use crate::peer::{Answer, Dialer, Request};
use rtdb_cell_records::records::LifecycleOutcome;

use super::NodePresence;

struct LocalPool {
    acts: Weak<LifecycleActs>,
    presence: Weak<NodePresence>,
}

impl LocalPool {
    fn open(&self, pool: &Pool) -> Result<(Arc<LifecycleActs>, Arc<NodePresence>)> {
        let acts = self.acts.upgrade().ok_or_else(no_node)?;
        let presence = self.presence.upgrade().ok_or_else(no_node)?;
        if acts.pool() != pool {
            return Err(Anomaly::from_code(rtdb_cell_records::errors::CONTROL_POOL, format!("This node cannot act in {pool}")));
        }
        Ok((acts, presence))
    }
}

fn no_node() -> Anomaly {
    Anomaly::from_code(rtdb_cell_records::errors::NO_NODE, "The pool node is not serving yet")
}

/// The refusal of a step of a birth: only the control process reserves one.
fn only_control() -> Anomaly {
    Anomaly::from_code(rtdb_cell_records::errors::CONTROL_POOL, "Create is admitted by Control")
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
            dialer: Dialer::new(network, identity.clone(), rtdb_cell_records::timing::ACT_TIMEOUT, wall)?,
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

#[async_trait]
impl ActDispatcher for PoolActs {
    async fn dispatch(&self, pool: &Pool, act: LifecycleAct, budget: &DispatchBudget) -> Result<LifecycleOutcome> {
        if matches!(&act, LifecycleAct::Create { .. }) {
            return Err(only_control());
        }
        if budget.expired() { return Err(dispatch_unavailable()); }
        let (acts, presence) = self.local(pool)?;
        match acts.act(act.clone()).await {
            Ok(outcome) => Ok(outcome),
            Err(error) if error.is_not_here() && act.follows_pool_writer() => {
                let Some(db) = act.db() else { return Err(error) };
                let mut last_error = error;
                let cell = Cell::new(self.dialer.identity().scope().cell.as_str());
                for _ in 0..3 {
                    let Some((_, Place::Writer(writer))) = budget.run(acts.locate(db)).await.ok_or_else(dispatch_unavailable)?? else {
                        return Err(last_error);
                    };
                    let Some(member) = presence.writer_peer(&cell, writer, budget).await else {
                        if budget.expired() { return Err(dispatch_unavailable()); }
                        return Err(Anomaly::from_code(rtdb_cell_records::errors::WRITER_UNLISTED, "The writing member has no address"));
                    };
                    let reply = self.dialer.request_writer_peer(&member, &Request::Act(act.clone()), budget).await?;
                    match reply {
                        Answer::Acted(outcome) => return Ok(outcome),
                        Answer::Refused(refusal) if refusal.is_not_here() => last_error = refusal,
                        Answer::Refused(refusal) => return Err(refusal),
                        _ => {
                            return Err(Anomaly::from_code(rtdb_cell_records::errors::ACT_ANSWER, "A node answered a lifecycle act with something else"));
                        }
                    }
                }
                Err(last_error)
            }
            Err(error) => Err(error),
        }
    }

    async fn read(&self, pool: &Pool, read: LifecycleRead, budget: &DispatchBudget) -> Result<LifecycleReadAnswer> {
        let (acts, presence) = self.local(pool)?;
        match budget.run(acts.read(read.clone())).await.ok_or_else(dispatch_unavailable)? {
            Ok(answer) => Ok(answer),
            Err(error) if error.is_not_here() => {
                let Some(db) = read.db().copied() else {
                    return Err(error);
                };
                let Some((_, Place::Writer(writer))) = budget.run(acts.locate(db)).await.ok_or_else(dispatch_unavailable)?? else {
                    return Err(error);
                };
                let cell = Cell::new(self.dialer.identity().scope().cell.as_str());
                let Some(member) = presence.writer_peer(&cell, writer, budget).await else {
                    if budget.expired() { return Err(dispatch_unavailable()); }
                    return Err(Anomaly::from_code(rtdb_cell_records::errors::WRITER_UNLISTED, "The writing member has no address"));
                };
                let reply = self.dialer.request_writer_peer(&member, &Request::Read(read), budget).await?;
                match reply {
                    Answer::Read(answer) => Ok(answer),
                    Answer::Refused(refusal) => Err(refusal),
                    _ => Err(Anomaly::from_code(rtdb_cell_records::errors::READ_ANSWER, "A node answered a lifecycle read with something else")),
                }
            }
            Err(error) => Err(error),
        }
    }
    async fn arm_birth(&self, _: &Pool, _: Db, _: &DispatchBudget) -> Result<()> { Err(only_control()) }

    async fn ended_unborn(&self, _: &Pool, _: Db) -> Result<bool> { Err(only_control()) }
}
