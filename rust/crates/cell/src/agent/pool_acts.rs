use std::sync::{Arc, OnceLock, Weak};

use async_trait::async_trait;
use logkeeper_contract::effects::WallClock;
use rtdb_identity::NodeIdentity;
use rtdb_store::register::{Cell, Db, Pool};
use rtdb_value::error::{Anomaly, Result};
use rtdb_value::outcome::Standing;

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

/// What the attempts of one act left so far. Each went to a node that did not hold the writer when it ended. Such a node can
/// have sent a write of the act before it lost the seat, and what a later one says does not take that back.
struct Sends {
    standing: Standing,
    last: Anomaly,
}

impl Sends {
    fn after(refusal: Anomaly) -> Self {
        let mut sends = Self { standing: Standing::Clean, last: refusal.clone() };
        sends.not_here(refusal);
        sends
    }

    /// One more node refused the act because it does not hold the writer.
    fn not_here(&mut self, refusal: Anomaly) {
        if refusal.prior_use_unknown() { self.standing.mark_uncertain(); }
        self.last = refusal;
    }

    /// The error of a call that ends with `error`.
    fn ended(self, error: Anomaly) -> Anomaly { self.standing.settle(error, Anomaly::with_prior_use_unknown) }
}

impl PoolActs {
    /// Sends `act` to the node that writes `db`, and again to the next one while the head moves on. The caller adds the doubt
    /// that `sends` keeps to every error.
    async fn send_to_writer(
        &self, db: Db, act: &LifecycleAct, acts: &LifecycleActs, presence: &NodePresence, budget: &DispatchBudget, sends: &mut Sends,
    ) -> Result<LifecycleOutcome> {
        let cell = Cell::new(self.dialer.identity().scope().cell.as_str());
        for _ in 0..3 {
            let Some((_, Place::Writer(writer))) = budget.run(acts.locate(db)).await.ok_or_else(dispatch_unavailable)?? else {
                return Err(sends.last.clone());
            };
            let Some(member) = presence.writer_peer(&cell, writer, budget).await else {
                if budget.expired() { return Err(dispatch_unavailable()); }
                return Err(Anomaly::from_code(rtdb_cell_records::errors::WRITER_UNLISTED, "The writing member has no address"));
            };
            match self.dialer.request_writer_peer(&member, &Request::Act(act.clone()), budget).await? {
                Answer::Acted(outcome) => return Ok(outcome),
                Answer::Refused(refusal) if refusal.is_not_here() => sends.not_here(refusal),
                Answer::Refused(refusal) => return Err(refusal),
                _ => return Err(Anomaly::from_code(rtdb_cell_records::errors::ACT_ANSWER, "A node answered a lifecycle act with something else")),
            }
        }
        Err(sends.last.clone())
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
            Err(error) if error.is_not_here() && act.follows_pool_writer() => {
                let Some(db) = act.db() else { return Err(error) };
                let mut sends = Sends::after(error);
                let answer = self.send_to_writer(db, &act, &acts, &presence, budget, &mut sends).await;
                answer.map_err(|error| sends.ended(error))
            }
            Err(error) => Err(error),
        }
    }

    async fn read(&self, pool: &Pool, read: LifecycleRead, budget: &DispatchBudget) -> Result<LifecycleReadAnswer> {
        let (acts, presence) = self.local(pool)?;
        match acts.read_for_caller(read.clone(), budget).await {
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

#[cfg(test)]
mod tests {
    use rtdb_cell_records::errors::ACCESS_DENIED;

    use super::*;
    use crate::agent::residency::not_held;

    /// (Unrun.) The first node sent the seal and then lost the seat, and the writer refuses the act for another reason.
    #[test]
    fn a_refusal_by_the_writer_keeps_the_doubt_of_the_attempts_before_it() {
        let denied = || Anomaly::from_code(ACCESS_DENIED, "refused");
        let doubted = || not_held().with_prior_use_unknown();

        assert!(Sends::after(doubted()).ended(denied()).prior_use_unknown());
        assert!(Sends::after(doubted()).ended(dispatch_unavailable()).prior_use_unknown(), "the time ran out");

        let mut sends = Sends::after(not_held());
        sends.not_here(doubted());
        sends.not_here(not_held());
        let last = sends.last.clone();
        assert!(sends.ended(last).prior_use_unknown(), "a later clean refusal takes nothing back");

        let mut sends = Sends::after(not_held());
        sends.not_here(not_held());
        assert!(!sends.ended(denied()).prior_use_unknown(), "no attempt sent anything");
    }
}
